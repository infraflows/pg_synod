//! `synod preflight`: runs before the postmaster starts (systemd `ExecStartPre`).
//!
//! When the pg_synod worker found that this node's WAL diverged from the primary, it wrote
//! `pg_synod/needs_rewind` with the primary's conninfo and shut the server down. Preflight then
//! rewinds the data directory with pg_rewind and leaves a `standby.signal`, so the server
//! starts as a standby of the primary.
//!
//! pg_rewind copies configuration files and unknown directories from the source server. This
//! node's own configuration and its `pg_synod` directory (Raft identity and log) are saved
//! first and put back afterwards. The saved copy lives next to the data directory and survives
//! an interrupted run, which restores from it on the next attempt.
//!
//! A standby that could not stream for too long (the WAL it needs is gone) leaves
//! `pg_synod/needs_reclone` instead, and a failed pg_rewind falls back to the same when
//! `synod.auto_reclone` is on: the data directory is copied afresh from the source with
//! pg_basebackup, or restored from a backup with `synod.clone_command` when that is set. See
//! [`reclone`] for how the old data stays intact until the copy is whole.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Files and directories that belong to this node and must survive the rewind.
const PRESERVED: [&str; 5] = [
    "postgresql.conf",
    "postgresql.auto.conf",
    "pg_hba.conf",
    "pg_ident.conf",
    "pg_synod",
];

const MARKER: &str = "pg_synod/needs_rewind";
const RECLONE_MARKER: &str = "pg_synod/needs_reclone";
/// The fresh copy, inside the data directory so moving its parts into place is a rename.
const RECLONE_WORK: &str = "pg_synod/reclone";
/// Present once the fresh copy is whole.
const RECLONE_COMPLETE: &str = "pg_synod/reclone.complete";
/// Old parts the fresh copy replaced, removed at the end.
const RECLONE_REPLACED: &str = "pg_synod/replaced";

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    NothingToDo,
    Rewound {
        source: String,
    },
    /// Copied afresh: from the source, or from a backup with the clone command.
    Recloned {
        source: String,
        from_backup: bool,
    },
}

/// Runs a clone command (`synod.clone_command`, `synod clone --clone-command`) that restores
/// a backup into `dir`: `%p` stands for the directory, shell-quoted, and `%%` for `%`; the
/// directory is also in `$PGDATA`.
pub fn run_clone_command(command: &str, dir: &Path) -> Result<(), String> {
    let quoted = format!("'{}'", dir.display().to_string().replace('\'', r"'\''"));
    let mut expanded = String::with_capacity(command.len());
    let mut chars = command.chars();
    while let Some(c) = chars.next() {
        match (c, chars.clone().next()) {
            ('%', Some('p')) => {
                chars.next();
                expanded.push_str(&quoted);
            }
            ('%', Some('%')) => {
                chars.next();
                expanded.push('%');
            }
            _ => expanded.push(c),
        }
    }
    let status = Command::new("/bin/sh")
        .arg("-c")
        .arg(&expanded)
        .env("PGDATA", dir)
        .status()
        .map_err(|e| format!("running the clone command: {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!(
            "the clone command {expanded:?} failed with {status}"
        ))
    }
}

pub struct Options {
    pub pgdata: PathBuf,
    pub pg_rewind: PathBuf,
    pub pg_basebackup: PathBuf,
    /// Whether a failed pg_rewind falls back to copying the data afresh.
    pub auto_reclone: bool,
    /// `synod.clone_command`: restores a backup into `%p`, tried before pg_basebackup.
    pub clone_command: Option<String>,
}

pub fn run(options: &Options) -> Result<Outcome, String> {
    let pgdata = &options.pgdata;
    if pgdata.join(RECLONE_MARKER).exists() {
        return reclone(options);
    }
    let marker = pgdata.join(MARKER);
    let saved = saved_dir(pgdata)?;
    if !marker.exists() && !saved.exists() {
        return Ok(Outcome::NothingToDo);
    }

    if !saved.exists() {
        save(pgdata, &saved)
            .map_err(|e| format!("saving node files to {}: {e}", saved.display()))?;
    }
    // The marker may only survive in the saved copy if an earlier run stopped after the rewind.
    let source = fs::read_to_string(&marker)
        .or_else(|_| fs::read_to_string(saved.join(MARKER)))
        .map_err(|e| format!("reading {MARKER}: {e}"))?
        .trim()
        .to_owned();
    if source.is_empty() {
        return Err(format!("{MARKER} does not name a source server"));
    }

    let status = Command::new(&options.pg_rewind)
        .arg(format!("--target-pgdata={}", pgdata.display()))
        .arg(format!("--source-server={source}"))
        .status()
        .map_err(|e| format!("running {}: {e}", options.pg_rewind.display()))?;
    // Put this node's files back whether or not the rewind succeeded.
    restore(pgdata, &saved).map_err(|e| format!("restoring node files: {e}"))?;
    if !status.success() {
        if !options.auto_reclone {
            return Err(format!(
                "pg_rewind failed with {status}; node files restored, retry later"
            ));
        }
        eprintln!("synod preflight: pg_rewind failed with {status}; copying the data afresh");
        write_marker(&pgdata.join(RECLONE_MARKER), &source)
            .map_err(|e| format!("writing {RECLONE_MARKER}: {e}"))?;
        fs::remove_file(&marker)
            .or_else(ignore_missing)
            .map_err(|e| e.to_string())?;
        fs::remove_dir_all(&saved).map_err(|e| format!("removing {}: {e}", saved.display()))?;
        return reclone(options);
    }

    fs::remove_file(&marker)
        .or_else(ignore_missing)
        .map_err(|e| e.to_string())?;
    fs::File::create(pgdata.join("standby.signal"))
        .and_then(|f| f.sync_all())
        .map_err(|e| format!("creating standby.signal: {e}"))?;
    fs::remove_dir_all(&saved).map_err(|e| format!("removing {}: {e}", saved.display()))?;
    Ok(Outcome::Rewound { source })
}

/// Copies the data directory afresh from the source in `pg_synod/needs_reclone`.
///
/// With `synod.clone_command`, a backup is restored first; if that fails, pg_basebackup copies
/// from the source instead. The restored copy catches up through `restore_command`, which
/// this node's managed.conf keeps from the cluster settings.
///
/// The copy goes into `pg_synod/reclone`, inside the data directory so that
/// every later step is a rename on one filesystem. Until the copy is whole nothing else
/// changes; a failed or interrupted copy is thrown away and the old data stays. Then the copy
/// moves into place one top-level entry at a time: PostgreSQL's data (`base`, `global`, the
/// `pg_*` directories, `PG_VERSION`, `backup_label` and so on) comes from the copy, while this
/// node's own files (configuration, `pg_synod`, certificates, logs and anything else not in
/// the data layout) stay. Each step is a single rename, so a run interrupted while moving
/// picks up where it stopped. Tablespaces outside the data directory are not supported.
fn reclone(options: &Options) -> Result<Outcome, String> {
    let pgdata = &options.pgdata;
    let source = fs::read_to_string(pgdata.join(RECLONE_MARKER))
        .map_err(|e| format!("reading {RECLONE_MARKER}: {e}"))?
        .trim()
        .to_owned();
    if source.is_empty() {
        return Err(format!("{RECLONE_MARKER} does not name a source server"));
    }
    let work = pgdata.join(RECLONE_WORK);
    let complete = pgdata.join(RECLONE_COMPLETE);
    if !complete.exists() {
        if work.exists() {
            fs::remove_dir_all(&work).map_err(|e| format!("removing a partial copy: {e}"))?;
        }
        let from_backup = match &options.clone_command {
            Some(command) => {
                let restored = fs::DirBuilder::new()
                    .recursive(true)
                    .create(&work)
                    .map_err(|e| format!("creating {}: {e}", work.display()))
                    .and_then(|()| run_clone_command(command, &work));
                match restored {
                    Ok(()) => true,
                    Err(e) => {
                        eprintln!("synod preflight: {e}; copying with pg_basebackup instead");
                        fs::remove_dir_all(&work)
                            .map_err(|e| format!("removing a partial copy: {e}"))?;
                        false
                    }
                }
            }
            None => false,
        };
        if !from_backup {
            let status = Command::new(&options.pg_basebackup)
                .arg(format!("--pgdata={}", work.display()))
                .arg(format!("--dbname={source}"))
                .args(["--wal-method=stream", "--checkpoint=fast", "--no-password"])
                .status()
                .map_err(|e| format!("running {}: {e}", options.pg_basebackup.display()))?;
            if !status.success() {
                let _ = fs::remove_dir_all(&work);
                return Err(format!(
                    "pg_basebackup failed with {status}; the data directory is unchanged, retry later"
                ));
            }
        }
        let method = if from_backup { "backup" } else { "" };
        write_marker(&complete, method).map_err(|e| format!("marking the copy complete: {e}"))?;
    }
    // An interrupted run finds how the copy was made in its marker.
    let from_backup = fs::read_to_string(&complete).is_ok_and(|m| m.trim() == "backup");

    let replaced = pgdata.join(RECLONE_REPLACED);
    fs::create_dir_all(&replaced).map_err(|e| e.to_string())?;
    let entries = fs::read_dir(&work).map_err(|e| format!("reading {}: {e}", work.display()))?;
    for entry in entries {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name();
        let from = entry.path();
        let to = pgdata.join(&name);
        let name = name.to_string_lossy();
        if DISCARDED.contains(&&*name) {
            if from.is_dir() {
                fs::remove_dir_all(&from).map_err(|e| e.to_string())?;
            } else {
                fs::remove_file(&from).map_err(|e| e.to_string())?;
            }
        } else if from_copy(&name, from.is_dir()) || !to.exists() {
            if to.exists() {
                fs::rename(&to, replaced.join(&*name))
                    .map_err(|e| format!("moving out {name}: {e}"))?;
            }
            fs::rename(&from, &to).map_err(|e| format!("moving in {name}: {e}"))?;
        } else if from.is_dir() {
            fs::remove_dir_all(&from).map_err(|e| e.to_string())?;
        } else {
            fs::remove_file(&from).map_err(|e| e.to_string())?;
        }
    }

    fs::File::create(pgdata.join("standby.signal"))
        .and_then(|f| f.sync_all())
        .map_err(|e| format!("creating standby.signal: {e}"))?;
    fs::remove_file(pgdata.join(RECLONE_MARKER))
        .or_else(ignore_missing)
        .map_err(|e| e.to_string())?;
    for done in [&work, &replaced] {
        fs::remove_dir_all(done)
            .or_else(ignore_missing)
            .map_err(|e| e.to_string())?;
    }
    fs::remove_file(&complete)
        .or_else(ignore_missing)
        .map_err(|e| e.to_string())?;
    Ok(Outcome::Recloned {
        source,
        from_backup,
    })
}

/// Top-level entries of a copy that never move into place: a restored backup can bring a
/// `recovery.signal`, which would promote the node at the end of the archive, and a server's
/// lock files.
const DISCARDED: [&str; 4] = [
    "recovery.signal",
    "standby.signal",
    "postmaster.pid",
    "postmaster.opts",
];

/// Whether a top-level entry of a fresh copy replaces this node's own: PostgreSQL's data does,
/// this node's files do not.
fn from_copy(name: &str, is_dir: bool) -> bool {
    match name {
        "PG_VERSION" | "backup_label" | "backup_manifest" | "tablespace_map" => true,
        "pg_synod" => false,
        _ => is_dir && (name == "base" || name == "global" || name.starts_with("pg_")),
    }
}

fn write_marker(path: &Path, contents: &str) -> io::Result<()> {
    fs::write(path, contents)?;
    fs::File::open(path)?.sync_all()
}

fn ignore_missing(e: io::Error) -> io::Result<()> {
    if e.kind() == io::ErrorKind::NotFound {
        Ok(())
    } else {
        Err(e)
    }
}

/// `<pgdata>.synod-preflight`, next to the data directory so pg_rewind never touches it.
fn saved_dir(pgdata: &Path) -> Result<PathBuf, String> {
    let name = pgdata
        .file_name()
        .ok_or_else(|| format!("{} has no directory name", pgdata.display()))?;
    Ok(pgdata.with_file_name(format!("{}.synod-preflight", name.to_string_lossy())))
}

fn save(pgdata: &Path, saved: &Path) -> io::Result<()> {
    let staging = saved.with_extension("staging");
    if staging.exists() {
        fs::remove_dir_all(&staging)?;
    }
    fs::create_dir_all(&staging)?;
    for name in PRESERVED {
        let from = pgdata.join(name);
        if from.exists() {
            copy_recursive(&from, &staging.join(name))?;
        }
    }
    // A complete copy appears under its final name in one step.
    fs::rename(&staging, saved)
}

fn restore(pgdata: &Path, saved: &Path) -> io::Result<()> {
    for name in PRESERVED {
        let from = saved.join(name);
        let to = pgdata.join(name);
        if to.is_dir() {
            fs::remove_dir_all(&to)?;
        } else if to.exists() {
            fs::remove_file(&to)?;
        }
        if from.exists() {
            copy_recursive(&from, &to)?;
        }
    }
    Ok(())
}

fn copy_recursive(from: &Path, to: &Path) -> io::Result<()> {
    if from.is_dir() {
        fs::create_dir_all(to)?;
        for entry in fs::read_dir(from)? {
            let entry = entry?;
            copy_recursive(&entry.path(), &to.join(entry.file_name()))?;
        }
        Ok(())
    } else {
        fs::copy(from, to).map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    /// A data directory with this node's files and a rewind request.
    fn pgdata(root: &Path) -> PathBuf {
        let pgdata = root.join("data");
        fs::create_dir_all(pgdata.join("pg_synod")).unwrap();
        fs::write(pgdata.join("postgresql.conf"), "synod.node_id = 2\n").unwrap();
        fs::write(pgdata.join("pg_synod/raft.redb"), "node 2").unwrap();
        fs::write(pgdata.join(MARKER), "host=primary port=5432\n").unwrap();
        pgdata
    }

    /// A stand-in for pg_rewind that clobbers files the way the real one does.
    fn fake_rewind(root: &Path, exit_code: i32) -> PathBuf {
        let script = root.join("pg_rewind");
        fs::write(
            &script,
            format!(
                "#!/bin/sh\nfor a in \"$@\"; do echo \"$a\" >> {args}; done\n\
                 dir=$(echo \"$1\" | sed 's/^--target-pgdata=//')\n\
                 echo 'synod.node_id = 1' > \"$dir/postgresql.conf\"\n\
                 echo 'node 1' > \"$dir/pg_synod/raft.redb\"\n\
                 exit {exit_code}\n",
                args = root.join("args").display()
            ),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        script
    }

    #[test]
    fn nothing_to_do_without_a_marker() {
        let root = tempfile::tempdir().unwrap();
        let pgdata = pgdata(root.path());
        fs::remove_file(pgdata.join(MARKER)).unwrap();
        let options = Options {
            pgdata,
            pg_rewind: "/nonexistent".into(),
            pg_basebackup: "/nonexistent".into(),
            auto_reclone: true,
            clone_command: None,
        };
        assert_eq!(run(&options), Ok(Outcome::NothingToDo));
    }

    #[test]
    fn rewinds_and_keeps_this_nodes_files() {
        let root = tempfile::tempdir().unwrap();
        let pgdata = pgdata(root.path());
        let options = Options {
            pgdata: pgdata.clone(),
            pg_rewind: fake_rewind(root.path(), 0),
            pg_basebackup: "/nonexistent".into(),
            auto_reclone: false,
            clone_command: None,
        };

        let outcome = run(&options).unwrap();
        assert_eq!(
            outcome,
            Outcome::Rewound {
                source: "host=primary port=5432".into()
            }
        );

        let args = fs::read_to_string(root.path().join("args")).unwrap();
        assert!(
            args.contains("--source-server=host=primary port=5432"),
            "{args}"
        );
        assert_eq!(
            fs::read_to_string(pgdata.join("postgresql.conf")).unwrap(),
            "synod.node_id = 2\n"
        );
        assert_eq!(
            fs::read_to_string(pgdata.join("pg_synod/raft.redb")).unwrap(),
            "node 2"
        );
        assert!(!pgdata.join(MARKER).exists());
        assert!(pgdata.join("standby.signal").exists());
        assert!(!saved_dir(&pgdata).unwrap().exists());
    }

    #[test]
    fn failed_rewind_restores_files_and_can_be_retried() {
        let root = tempfile::tempdir().unwrap();
        let pgdata = pgdata(root.path());
        let failing = Options {
            pgdata: pgdata.clone(),
            pg_rewind: fake_rewind(root.path(), 1),
            pg_basebackup: "/nonexistent".into(),
            auto_reclone: false,
            clone_command: None,
        };
        assert!(run(&failing).is_err());
        assert_eq!(
            fs::read_to_string(pgdata.join("pg_synod/raft.redb")).unwrap(),
            "node 2"
        );
        assert!(
            pgdata.join(MARKER).exists(),
            "the request stays for the next attempt"
        );

        let working = Options {
            pgdata: pgdata.clone(),
            pg_rewind: fake_rewind(root.path(), 0),
            pg_basebackup: "/nonexistent".into(),
            auto_reclone: false,
            clone_command: None,
        };
        assert!(matches!(run(&working), Ok(Outcome::Rewound { .. })));
        assert_eq!(
            fs::read_to_string(pgdata.join("postgresql.conf")).unwrap(),
            "synod.node_id = 2\n"
        );
    }

    /// A stand-in for pg_basebackup that writes a source's data directory, or fails.
    fn fake_basebackup(root: &Path, exit_code: i32) -> PathBuf {
        let script = root.join("pg_basebackup");
        fs::write(
            &script,
            format!(
                "#!/bin/sh\nfor a in \"$@\"; do echo \"$a\" >> {args}; done\n\
                 dir=$(echo \"$1\" | sed 's/^--pgdata=//')\n\
                 mkdir -p \"$dir/base/1\" \"$dir/pg_wal\" \"$dir/pg_synod\" \"$dir/log\"\n\
                 echo new > \"$dir/base/1/data\"; echo 18 > \"$dir/PG_VERSION\"\n\
                 echo label > \"$dir/backup_label\"; echo source > \"$dir/postgresql.conf\"\n\
                 echo source > \"$dir/server.key\"; echo source > \"$dir/pg_synod/raft.redb\"\n\
                 echo source > \"$dir/log/source.log\"\n\
                 exit {exit_code}\n",
                args = root.join("basebackup-args").display()
            ),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        script
    }

    /// A standby's data directory with old data, its own files and a reclone request.
    fn stale_standby(root: &Path) -> PathBuf {
        let pgdata = pgdata(root);
        fs::remove_file(pgdata.join(MARKER)).unwrap();
        fs::create_dir_all(pgdata.join("base/1")).unwrap();
        fs::create_dir_all(pgdata.join("log")).unwrap();
        fs::write(pgdata.join("base/1/data"), "old").unwrap();
        fs::write(pgdata.join("server.key"), "mine").unwrap();
        fs::write(pgdata.join("pg2.pem"), "mine").unwrap();
        fs::write(pgdata.join("log/mine.log"), "mine").unwrap();
        fs::write(pgdata.join(RECLONE_MARKER), "host=primary\n").unwrap();
        pgdata
    }

    fn reclone_options(root: &Path, pgdata: &Path, basebackup_exit: i32) -> Options {
        Options {
            pgdata: pgdata.to_owned(),
            pg_rewind: fake_rewind(root, 1),
            pg_basebackup: fake_basebackup(root, basebackup_exit),
            auto_reclone: true,
            clone_command: None,
        }
    }

    fn read(path: PathBuf) -> String {
        fs::read_to_string(path).unwrap().trim().to_owned()
    }

    fn assert_recloned(pgdata: &Path) {
        assert_eq!(read(pgdata.join("base/1/data")), "new");
        assert_eq!(read(pgdata.join("PG_VERSION")), "18");
        assert!(pgdata.join("backup_label").exists());
        assert!(pgdata.join("pg_wal").is_dir());
        // This node's own files stay.
        assert_eq!(read(pgdata.join("postgresql.conf")), "synod.node_id = 2");
        assert_eq!(read(pgdata.join("pg_synod/raft.redb")), "node 2");
        assert_eq!(read(pgdata.join("server.key")), "mine");
        assert_eq!(read(pgdata.join("pg2.pem")), "mine");
        assert!(pgdata.join("log/mine.log").exists());
        assert!(!pgdata.join("log/source.log").exists());
        assert!(pgdata.join("standby.signal").exists());
        for gone in [
            RECLONE_MARKER,
            RECLONE_WORK,
            RECLONE_COMPLETE,
            RECLONE_REPLACED,
        ] {
            assert!(!pgdata.join(gone).exists(), "{gone}");
        }
    }

    #[test]
    fn reclones_and_keeps_this_nodes_files() {
        let root = tempfile::tempdir().unwrap();
        let pgdata = stale_standby(root.path());
        let outcome = run(&reclone_options(root.path(), &pgdata, 0)).unwrap();
        assert_eq!(
            outcome,
            Outcome::Recloned {
                source: "host=primary".into(),
                from_backup: false,
            }
        );
        let args = fs::read_to_string(root.path().join("basebackup-args")).unwrap();
        assert!(args.contains("--dbname=host=primary"), "{args}");
        assert!(args.contains("--wal-method=stream"), "{args}");
        assert_recloned(&pgdata);
    }

    #[test]
    fn reclones_from_a_backup_with_the_clone_command() {
        let root = tempfile::tempdir().unwrap();
        let pgdata = stale_standby(root.path());
        // A backup laid out like a copy, restored with a stray recovery.signal.
        let backup = root.path().join("backup");
        Command::new(fake_basebackup(root.path(), 0))
            .arg(format!("--pgdata={}", backup.display()))
            .status()
            .unwrap();
        fs::remove_file(root.path().join("basebackup-args")).unwrap();
        let mut options = reclone_options(root.path(), &pgdata, 0);
        options.pg_basebackup = "/nonexistent".into();
        options.clone_command = Some(format!(
            "cp -R {}/. %p && touch \"$PGDATA/recovery.signal\"",
            backup.display()
        ));
        assert_eq!(
            run(&options).unwrap(),
            Outcome::Recloned {
                source: "host=primary".into(),
                from_backup: true,
            }
        );
        assert_recloned(&pgdata);
        assert!(!pgdata.join("recovery.signal").exists());

        // A failed restore falls back to pg_basebackup.
        fs::write(pgdata.join(RECLONE_MARKER), "host=primary\n").unwrap();
        let mut options = reclone_options(root.path(), &pgdata, 0);
        options.clone_command = Some("exit 1".into());
        assert_eq!(
            run(&options).unwrap(),
            Outcome::Recloned {
                source: "host=primary".into(),
                from_backup: false,
            }
        );
        assert!(root.path().join("basebackup-args").exists());
        assert_recloned(&pgdata);
    }

    #[test]
    fn failed_copy_leaves_the_data_directory_alone() {
        let root = tempfile::tempdir().unwrap();
        let pgdata = stale_standby(root.path());
        assert!(run(&reclone_options(root.path(), &pgdata, 1)).is_err());
        assert_eq!(read(pgdata.join("base/1/data")), "old");
        assert!(
            !pgdata.join(RECLONE_WORK).exists(),
            "the partial copy is thrown away"
        );
        assert!(
            pgdata.join(RECLONE_MARKER).exists(),
            "the request stays for the next attempt"
        );
        assert!(matches!(
            run(&reclone_options(root.path(), &pgdata, 0)),
            Ok(Outcome::Recloned { .. })
        ));
        assert_recloned(&pgdata);
    }

    #[test]
    fn interrupted_move_picks_up_where_it_stopped() {
        let root = tempfile::tempdir().unwrap();
        let pgdata = stale_standby(root.path());
        // A whole copy, of which `base` was already swapped when the run stopped.
        let work = pgdata.join(RECLONE_WORK);
        let options = reclone_options(root.path(), &pgdata, 0);
        Command::new(&options.pg_basebackup)
            .arg(format!("--pgdata={}", work.display()))
            .status()
            .unwrap();
        write_marker(&pgdata.join(RECLONE_COMPLETE), "").unwrap();
        fs::create_dir_all(pgdata.join(RECLONE_REPLACED)).unwrap();
        fs::rename(
            pgdata.join("base"),
            pgdata.join(RECLONE_REPLACED).join("base"),
        )
        .unwrap();
        fs::rename(work.join("base"), pgdata.join("base")).unwrap();

        let failing_copy = reclone_options(root.path(), &pgdata, 1);
        assert!(
            matches!(run(&failing_copy), Ok(Outcome::Recloned { .. })),
            "no second copy"
        );
        assert_recloned(&pgdata);
    }

    #[test]
    fn failed_rewind_falls_back_to_a_fresh_copy() {
        let root = tempfile::tempdir().unwrap();
        let pgdata = stale_standby(root.path());
        fs::remove_file(pgdata.join(RECLONE_MARKER)).unwrap();
        fs::write(pgdata.join(MARKER), "host=primary\n").unwrap();
        let outcome = run(&reclone_options(root.path(), &pgdata, 0)).unwrap();
        assert_eq!(
            outcome,
            Outcome::Recloned {
                source: "host=primary".into(),
                from_backup: false,
            }
        );
        assert_recloned(&pgdata);
        assert!(!pgdata.join(MARKER).exists());
        assert!(!saved_dir(&pgdata).unwrap().exists());
    }
}
