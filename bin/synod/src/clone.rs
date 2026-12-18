//! `synod clone`: creates the data directory of a new member from an existing one.
//!
//! The copy comes from pg_basebackup, or from a backup through `--clone-command`, and is
//! then made this node's own:
//! - files that belong to the source member are removed: its Raft identity and log, and its
//!   membership and rewind markers;
//! - managed.conf keeps only the cluster-wide settings, from the cluster when `--target` is
//!   given and from the copy otherwise: the server needs them, `restore_command` above all,
//!   before the controller runs and writes the rest;
//! - a `recovery.signal` is removed: it would promote the copy at the end of the archive;
//! - settings the controller manages are removed from `postgresql.auto.conf`, where they
//!   would override managed.conf (`pg_basebackup -R` puts `primary_conninfo` there, which is
//!   why it is not used);
//! - this node's `synod.*` settings, and any `--set` overrides, are written to
//!   `postgresql.auto.conf`, which PostgreSQL reads last;
//! - `standby.signal` is created.
//!
//! pg_basebackup creates the member's replication slot (`synod_pg_<id>`) on the source before
//! it copies anything, so the source keeps every WAL segment the copy needs until the member
//! streams; the primary adopts the slot when the member joins and meanwhile keeps it for an
//! hour. A slot of that name that exists already, when a member is copied again, is used as
//! it is. Copying from the primary is best: a slot on a standby protects that standby's WAL,
//! not the primary's, which the member streams from. With `--target`, clone asks the cluster
//! which member is the primary and copies from it through its replication conninfo.
//!
//! `--clone-command` runs a shell command that restores a backup into the data directory,
//! such as `pgbackrest --stanza=main restore --pg1-path=%p` or `wal-g backup-fetch %p LATEST`
//! (`%p` is the directory, also in `$PGDATA`). The copy then replays WAL from the archive
//! through `restore_command` until it can stream; no slot is created, since the primary
//! creates the member's slot when it joins.
//!
//! The server is not started: start it, then run `SELECT synod.join()` to join the cluster.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use cluster::member::validate_name;
use cluster::render::{quote_guc_string, slot_name};
use cluster::{ManagedConf, NodeId};
use protocol::synod::v1 as pb;

/// Files under `pg_synod/` that belong to the member they were copied from.
pub(crate) const SOURCE_FILES: [&str; 3] = ["raft.redb", "member", "needs_rewind"];

pub(crate) const MANAGED_CONF: &str = "pg_synod/managed.conf";

/// Settings only the controller may set, through managed.conf.
const MANAGED_SETTINGS: [&str; 3] = [
    "primary_conninfo",
    "primary_slot_name",
    "synchronous_standby_names",
];

pub(crate) const AUTO_CONF: &str = "postgresql.auto.conf";

/// Heads the block of settings clone writes; dropped from a copy of a cloned member.
const CLONE_HEADER: &str = "# Set by synod clone for this member.";

pub struct Options {
    pub pgdata: PathBuf,
    /// conninfo of the member to copy from with pg_basebackup; any member works, primary or
    /// standby.
    pub source: Option<String>,
    /// A shell command that restores a backup into `%p`, instead of pg_basebackup.
    pub clone_command: Option<String>,
    /// The cluster-wide settings, when known from the cluster; otherwise the copy's.
    pub cluster_settings: Option<BTreeMap<String, String>>,
    pub node_id: u64,
    pub node_name: String,
    pub local_address: String,
    pub replication_conninfo: String,
    /// Extra settings for this node, such as `port`.
    pub settings: Vec<(String, String)>,
    pub pg_basebackup: PathBuf,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Report {
    /// Problems in the copied configuration that keep pg_synod from working until fixed.
    pub warnings: Vec<String>,
}

pub fn run(options: &Options) -> Result<Report, String> {
    let settings = node_settings(options)?;
    let pgdata = &options.pgdata;
    if fs::read_dir(pgdata).is_ok_and(|mut entries| entries.next().is_some()) {
        return Err(format!("{} exists and is not empty", pgdata.display()));
    }

    match (&options.source, &options.clone_command) {
        (Some(source), None) => {
            let slot = slot_name(NodeId(options.node_id));
            match basebackup(options, source, &slot, true) {
                Err(e) if e.contains("already exists") => {
                    basebackup(options, source, &slot, false)?
                }
                result => result?,
            }
        }
        (None, Some(command)) => {
            create_private_dir(pgdata)
                .map_err(|e| format!("creating {}: {e}", pgdata.display()))?;
            crate::preflight::run_clone_command(command, pgdata)?;
        }
        _ => return Err("copy with pg_basebackup from a source or with a clone command".into()),
    }

    for name in SOURCE_FILES {
        let path = pgdata.join("pg_synod").join(name);
        if let Err(e) = fs::remove_file(&path)
            && e.kind() != io::ErrorKind::NotFound
        {
            return Err(format!("removing {}: {e}", path.display()));
        }
    }
    let cluster_settings = write_cluster_settings(pgdata, options.cluster_settings.as_ref())
        .map_err(|e| format!("writing {MANAGED_CONF}: {e}"))?;
    write_auto_conf(pgdata, &settings).map_err(|e| format!("writing {AUTO_CONF}: {e}"))?;
    if let Err(e) = fs::remove_file(pgdata.join("recovery.signal"))
        && e.kind() != io::ErrorKind::NotFound
    {
        return Err(format!("removing recovery.signal: {e}"));
    }
    fs::File::create(pgdata.join("standby.signal"))
        .and_then(|f| f.sync_all())
        .map_err(|e| format!("creating standby.signal: {e}"))?;

    let mut warnings = check_copied_config(pgdata);
    let restores = cluster_settings.contains_key("restore_command")
        || crate::status::config_setting(pgdata, "restore_command").is_some();
    if options.clone_command.is_some() && !restores {
        warnings.push(
            "restore_command is set neither cluster-wide nor in the copied configuration;              the copy cannot replay the WAL it needs from the archive"
                .into(),
        );
    }
    Ok(Report { warnings })
}

/// Replaces managed.conf with only the cluster-wide settings: `known`, or else those of the
/// copied file. Returns the settings written.
fn write_cluster_settings(
    pgdata: &Path,
    known: Option<&BTreeMap<String, String>>,
) -> io::Result<BTreeMap<String, String>> {
    let path = pgdata.join(MANAGED_CONF);
    let settings = match known {
        Some(settings) => settings.clone(),
        None => fs::read_to_string(&path)
            .ok()
            .and_then(|text| ManagedConf::parse_file(&text))
            .map(|conf| conf.settings)
            .unwrap_or_default(),
    };
    let conf = ManagedConf {
        settings: settings.clone(),
        ..ManagedConf::default()
    };
    fs::create_dir_all(pgdata.join("pg_synod"))?;
    fs::write(&path, conf.render_file())?;
    fs::File::open(&path)?.sync_all()?;
    Ok(settings)
}

/// Creates `dir` readable by its owner only, as PostgreSQL wants its data directory.
pub(crate) fn create_private_dir(dir: &Path) -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    if dir.exists() {
        return Ok(());
    }
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
}

/// The replication conninfo of the cluster's current primary, from a member's status.
pub fn primary_source(status: &pb::GetStatusResponse) -> Result<String, String> {
    if status.transition.is_some() {
        return Err("a primary change is in progress; try again once it settles".into());
    }
    let primary = status
        .epoch
        .as_ref()
        .map(|e| e.primary_id)
        .ok_or("the cluster has no primary")?;
    let member = status
        .members
        .iter()
        .filter_map(|m| m.member.as_ref())
        .find(|m| m.id == primary)
        .ok_or_else(|| format!("primary {primary} is not among the members"))?;
    if member.pg_conninfo.trim().is_empty() {
        return Err(format!(
            "primary {} has no replication conninfo",
            member.name
        ));
    }
    Ok(member.pg_conninfo.clone())
}

/// Runs pg_basebackup streaming WAL through `slot`, which it creates first when `create`.
/// Its error output is passed on; on failure it is also part of the error.
fn basebackup(options: &Options, source: &str, slot: &str, create: bool) -> Result<(), String> {
    let mut command = Command::new(&options.pg_basebackup);
    command
        .arg("--pgdata")
        .arg(&options.pgdata)
        .arg("--dbname")
        .arg(source)
        .args(["--wal-method=stream", "--checkpoint=fast"])
        .arg(format!("--slot={slot}"));
    if create {
        command.arg("--create-slot");
    }
    let output = command
        .stderr(Stdio::piped())
        .output()
        .map_err(|e| format!("running {}: {e}", options.pg_basebackup.display()))?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    eprint!("{stderr}");
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "pg_basebackup failed with {}: {}",
            output.status,
            stderr.trim()
        ))
    }
}

/// The settings to write for this node, validated.
pub(crate) fn node_settings(options: &Options) -> Result<Vec<(String, String)>, String> {
    if options.node_id == 0 {
        return Err("--node-id must be greater than 0".into());
    }
    validate_name(&options.node_name).map_err(|e| e.to_string())?;
    if !options.local_address.contains(':') {
        return Err(format!(
            "--local-address {:?} must be host:port",
            options.local_address
        ));
    }
    if options.replication_conninfo.trim().is_empty() {
        return Err("--replication-conninfo must not be empty".into());
    }
    let mut settings = vec![
        ("synod.node_id".to_owned(), options.node_id.to_string()),
        ("synod.node_name".to_owned(), options.node_name.clone()),
        (
            "synod.local_address".to_owned(),
            options.local_address.clone(),
        ),
        (
            "synod.replication_conninfo".to_owned(),
            options.replication_conninfo.clone(),
        ),
    ];
    for (name, value) in &options.settings {
        let name = name.trim().to_ascii_lowercase();
        let valid = !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'.');
        if !valid {
            return Err(format!("--set {name:?}: not a setting name"));
        }
        if MANAGED_SETTINGS.contains(&name.as_str()) {
            return Err(format!(
                "--set {name}: managed by pg_synod and cannot be set"
            ));
        }
        if settings.iter().any(|(n, _)| *n == name) {
            return Err(format!(
                "--set {name}: given twice or set by another option"
            ));
        }
        settings.push((name, value.clone()));
    }
    Ok(settings)
}

/// Rewrites postgresql.auto.conf without managed settings or the ones about to be written,
/// then appends `settings`.
pub(crate) fn write_auto_conf(pgdata: &Path, settings: &[(String, String)]) -> io::Result<()> {
    let path = pgdata.join(AUTO_CONF);
    let existing = fs::read_to_string(&path).or_else(|e| match e.kind() {
        io::ErrorKind::NotFound => Ok(String::new()),
        _ => Err(e),
    })?;
    let replaced =
        |name: &str| MANAGED_SETTINGS.contains(&name) || settings.iter().any(|(n, _)| n == name);
    let mut out: Vec<String> = existing
        .lines()
        .filter(|line| line.trim() != CLONE_HEADER)
        .filter(|line| setting_name(line).is_none_or(|name| !replaced(&name)))
        .map(str::to_owned)
        .collect();
    out.push(CLONE_HEADER.into());
    out.extend(
        settings
            .iter()
            .map(|(name, value)| format!("{name} = {}", quote_guc_string(value))),
    );
    let tmp = path.with_extension("conf.tmp");
    fs::write(&tmp, out.join("\n") + "\n")?;
    fs::File::open(&tmp)?.sync_all()?;
    fs::rename(&tmp, &path)
}

/// The setting a configuration line assigns, lowercased; `None` for comments and blanks.
pub(crate) fn setting_name(line: &str) -> Option<String> {
    let line = line.trim();
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    let name = line.split(|c: char| c == '=' || c.is_whitespace()).next()?;
    Some(name.to_ascii_lowercase())
}

/// Checks the copied postgresql.conf for what pg_synod needs.
pub(crate) fn check_copied_config(pgdata: &Path) -> Vec<String> {
    let conf = fs::read_to_string(pgdata.join("postgresql.conf")).unwrap_or_default();
    let active = |line: &&str| !line.trim_start().starts_with('#');
    let mut warnings = Vec::new();
    if !conf
        .lines()
        .filter(active)
        .any(|l| l.contains("include_if_exists") && l.contains("pg_synod/managed.conf"))
    {
        warnings.push(
            "postgresql.conf lacks include_if_exists = 'pg_synod/managed.conf'; the controller \
             cannot configure replication until it is added"
                .into(),
        );
    }
    if !conf
        .lines()
        .filter(active)
        .any(|l| l.contains("shared_preload_libraries") && l.contains("pg_synod"))
    {
        warnings.push("shared_preload_libraries does not load pg_synod".into());
    }
    warnings
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    /// A stand-in for pg_basebackup that lays out a copy of a primary that was itself made
    /// with `pg_basebackup -R` once.
    fn fake_basebackup(root: &Path, exit_code: i32) -> PathBuf {
        let script = root.join("pg_basebackup");
        fs::write(
            &script,
            format!(
                "#!/bin/sh\nfor a in \"$@\"; do echo \"$a\" >> {args}; done\n\
                 [ {exit_code} -ne 0 ] && exit {exit_code}\n\
                 dir=$2\nmkdir -p \"$dir/pg_synod\"\n\
                 printf \"shared_preload_libraries = 'pg_synod'\\nsynod.node_id = 1\\n\
                 include_if_exists = 'pg_synod/managed.conf'\\n\" > \"$dir/postgresql.conf\"\n\
                 printf \"# Do not edit this file manually!\\nwork_mem = '8MB'\\n\
                 primary_conninfo = 'host=old'\\n# Set by synod clone for this member.\\nsynod.node_id = 7\\n\" > \"$dir/postgresql.auto.conf\"\n\
                 for f in raft.redb member managed.conf; do echo source > \"$dir/pg_synod/$f\"; done\n",
                args = root.join("args").display()
            ),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        script
    }

    fn options(root: &Path, pg_basebackup: PathBuf) -> Options {
        Options {
            pgdata: root.join("n2"),
            source: Some("host=pg1 port=5432 user=replicator".into()),
            clone_command: None,
            cluster_settings: None,
            node_id: 2,
            node_name: "pg2".into(),
            local_address: "10.0.0.2:7432".into(),
            replication_conninfo: "host=10.0.0.2 port=5432 user=replicator".into(),
            settings: vec![("port".into(), "5433".into())],
            pg_basebackup,
        }
    }

    #[test]
    fn makes_the_copy_this_nodes_own() {
        let root = tempfile::tempdir().unwrap();
        let opts = options(root.path(), fake_basebackup(root.path(), 0));
        let report = run(&opts).unwrap();
        assert_eq!(report, Report { warnings: vec![] });

        let args = fs::read_to_string(root.path().join("args")).unwrap();
        assert!(
            args.contains("host=pg1 port=5432 user=replicator"),
            "{args}"
        );
        assert!(args.contains("--wal-method=stream"), "{args}");
        assert!(args.contains("--slot=synod_pg_2\n--create-slot"), "{args}");

        let pgdata = &opts.pgdata;
        for f in SOURCE_FILES {
            assert!(
                !pgdata.join("pg_synod").join(f).exists(),
                "{f} was copied from the source"
            );
        }
        assert!(pgdata.join("standby.signal").exists());
        let managed = fs::read_to_string(pgdata.join(MANAGED_CONF)).unwrap();
        assert_eq!(
            ManagedConf::parse_file(&managed),
            Some(ManagedConf::default()),
            "{managed}"
        );

        let auto = fs::read_to_string(pgdata.join(AUTO_CONF)).unwrap();
        assert!(
            auto.contains("work_mem = '8MB'"),
            "unrelated settings stay:\n{auto}"
        );
        assert!(
            !auto.contains("primary_conninfo"),
            "managed settings go:\n{auto}"
        );
        assert!(
            !auto.contains("synod.node_id = 7"),
            "old node settings go:\n{auto}"
        );
        assert_eq!(auto.matches(CLONE_HEADER).count(), 1, "{auto}");
        for line in [
            "synod.node_id = '2'",
            "synod.node_name = 'pg2'",
            "synod.local_address = '10.0.0.2:7432'",
            "synod.replication_conninfo = 'host=10.0.0.2 port=5432 user=replicator'",
            "port = '5433'",
        ] {
            assert!(
                auto.lines().any(|l| l == line),
                "missing {line:?} in:\n{auto}"
            );
        }
    }

    type Change = dyn Fn(&mut Options);

    #[test]
    fn refuses_bad_options_before_copying() {
        let root = tempfile::tempdir().unwrap();
        let script = fake_basebackup(root.path(), 0);
        let cases: Vec<(&str, Box<Change>)> = vec![
            ("node id", Box::new(|o| o.node_id = 0)),
            ("name", Box::new(|o| o.node_name = "PG-2".into())),
            ("address", Box::new(|o| o.local_address = "10.0.0.2".into())),
            (
                "managed",
                Box::new(|o| o.settings.push(("primary_conninfo".into(), "x".into()))),
            ),
            (
                "duplicate",
                Box::new(|o| o.settings.push(("synod.node_id".into(), "3".into()))),
            ),
        ];
        for (what, change) in cases {
            let mut opts = options(root.path(), script.clone());
            change(&mut opts);
            assert!(run(&opts).is_err(), "{what} should be refused");
        }
        assert!(
            !root.path().join("args").exists(),
            "pg_basebackup never ran"
        );
    }

    #[test]
    fn refuses_a_non_empty_target_and_reports_basebackup_failure() {
        let root = tempfile::tempdir().unwrap();
        let opts = options(root.path(), fake_basebackup(root.path(), 1));
        assert!(run(&opts).unwrap_err().contains("pg_basebackup failed"));

        fs::create_dir_all(&opts.pgdata).unwrap();
        fs::write(opts.pgdata.join("PG_VERSION"), "18").unwrap();
        assert!(run(&opts).unwrap_err().contains("not empty"));
    }

    #[test]
    fn uses_the_members_slot_when_it_exists_already() {
        let root = tempfile::tempdir().unwrap();
        let real = fake_basebackup(root.path(), 0);
        let script = root.path().join("pg_basebackup_existing");
        fs::write(
            &script,
            format!(
                "#!/bin/sh
for a in \"$@\"; do [ \"$a\" = --create-slot ] && \
                 {{ echo 'pg_basebackup: error: replication slot \"synod_pg_2\" already exists' >&2; exit 1; }}; done\n\
                 exec {} \"$@\"\n",
                real.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        let opts = options(root.path(), script);
        run(&opts).unwrap();
        let args = fs::read_to_string(root.path().join("args")).unwrap();
        assert!(args.contains("--slot=synod_pg_2"), "{args}");
        assert!(!args.contains("--create-slot"), "{args}");
    }

    #[test]
    fn restores_a_backup_with_the_clone_command() {
        let root = tempfile::tempdir().unwrap();
        // A backup of a primary: its managed.conf carries the cluster settings, and the
        // restore leaves a recovery.signal behind.
        let backup = root.path().join("backup");
        fs::create_dir_all(backup.join("pg_synod")).unwrap();
        fs::write(backup.join("PG_VERSION"), "18\n").unwrap();
        fs::write(backup.join("recovery.signal"), "").unwrap();
        let primary = ManagedConf {
            synchronous_standby_names: "ANY 1 (\"pg2\")".into(),
            settings: [("restore_command".to_owned(), "cp /a/%f %p".to_owned())].into(),
            ..ManagedConf::default()
        };
        fs::write(backup.join(MANAGED_CONF), primary.render_file()).unwrap();
        fs::write(backup.join("pg_synod/raft.redb"), "source").unwrap();

        let mut opts = options(root.path(), "/nonexistent".into());
        opts.source = None;
        opts.clone_command = Some(format!(
            "cp -R {}/. %p && test \"$PGDATA\" = %p",
            backup.display()
        ));
        let report = run(&opts).unwrap();
        assert!(report.warnings.len() == 2, "configuration only: {report:?}");

        let pgdata = &opts.pgdata;
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(pgdata).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert!(pgdata.join("PG_VERSION").exists());
        assert!(!pgdata.join("pg_synod/raft.redb").exists());
        assert!(!pgdata.join("recovery.signal").exists());
        assert!(pgdata.join("standby.signal").exists());
        let managed =
            ManagedConf::parse_file(&fs::read_to_string(pgdata.join(MANAGED_CONF)).unwrap())
                .unwrap();
        assert_eq!(managed.settings, primary.settings);
        assert!(managed.synchronous_standby_names.is_empty());

        // Without restore_command anywhere, a warning; settings known from the cluster win.
        let mut opts = options(root.path(), "/nonexistent".into());
        opts.pgdata = root.path().join("n3");
        opts.source = None;
        opts.clone_command = Some(format!("cp -R {}/. %p", backup.display()));
        opts.cluster_settings = Some(BTreeMap::new());
        let report = run(&opts).unwrap();
        assert!(
            report
                .warnings
                .iter()
                .any(|w| w.contains("restore_command")),
            "{report:?}"
        );

        opts.pgdata = root.path().join("n4");
        opts.clone_command = Some("exit 3".into());
        assert!(run(&opts).is_err());
    }

    #[test]
    fn primary_source_is_the_primarys_replication_conninfo() {
        let member = |id: u64, conninfo: &str| pb::MemberStatus {
            member: Some(pb::Member {
                id,
                name: format!("pg{id}"),
                pg_conninfo: conninfo.into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut status = pb::GetStatusResponse {
            members: vec![member(1, "host=pg1"), member(2, "host=pg2")],
            epoch: Some(pb::Epoch {
                primary_id: 2,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(primary_source(&status).unwrap(), "host=pg2");
        status.transition = Some(Default::default());
        assert!(primary_source(&status).unwrap_err().contains("in progress"));
        status.transition = None;
        status.epoch = None;
        assert!(primary_source(&status).is_err());
        status.epoch = Some(pb::Epoch {
            primary_id: 3,
            ..Default::default()
        });
        assert!(primary_source(&status).is_err());
    }

    #[test]
    fn warns_about_missing_pg_synod_configuration() {
        let root = tempfile::tempdir().unwrap();
        let pgdata = root.path().join("data");
        fs::create_dir_all(&pgdata).unwrap();
        fs::write(
            pgdata.join("postgresql.conf"),
            "#include_if_exists = 'pg_synod/managed.conf'\n",
        )
        .unwrap();
        assert_eq!(check_copied_config(&pgdata).len(), 2);
    }
}
