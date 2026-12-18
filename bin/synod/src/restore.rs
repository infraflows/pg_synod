//! `synod restore`: makes a backup the first member of a new cluster, recovered from the
//! archive up to a point in time (or to the end of the archive), for example to go back to
//! just before data was deleted by mistake.
//!
//! The backup is restored with `--clone-command`, as for `synod clone`, or was restored into
//! the data directory beforehand (by pgBackRest, WAL-G or by hand). Then:
//! - this node's identity replaces the old member's: the Raft log, the membership marker and
//!   the other markers of the old member go, and this node's `synod.*` settings (and any
//!   `--set`) are written to `postgresql.auto.conf`;
//! - the recovery target goes into managed.conf, with `recovery_target_action = 'promote'`:
//!   the controller rewrites managed.conf once the node is a member, so the target cannot
//!   outlive the restore and stop a later standby's replay. A target a restore tool wrote to
//!   `postgresql.auto.conf` moves there too, unless the command line names one;
//! - managed.conf keeps the old cluster's settings, `restore_command` above all, with any
//!   `--cluster-set` on top; `SELECT synod.bootstrap()` makes them the new cluster's;
//! - `recovery.signal` replaces any `standby.signal`.
//!
//! The server is not started: start it, wait for it to leave recovery, then run
//! `SELECT synod.bootstrap()`.

use std::collections::BTreeMap;
use std::fs;
use std::io;

use cluster::ManagedConf;

use crate::clone::{self, AUTO_CONF, MANAGED_CONF};

/// Markers of the old member that must not carry over, under `pg_synod/`.
const OLD_MEMBER_FILES: [&str; 3] = ["needs_reclone", "restarted_for", "rearchived"];

/// Where recovery stops.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// The end of the archive.
    Latest,
    Time(String),
    Lsn(String),
    Name(String),
    Xid(String),
}

impl Target {
    fn setting(&self) -> Option<(&'static str, &str)> {
        match self {
            Target::Latest => None,
            Target::Time(v) => Some(("recovery_target_time", v)),
            Target::Lsn(v) => Some(("recovery_target_lsn", v)),
            Target::Name(v) => Some(("recovery_target_name", v)),
            Target::Xid(v) => Some(("recovery_target_xid", v)),
        }
    }
}

pub struct Options {
    /// The data directory, its node settings and the clone command, as for `synod clone`.
    pub node: clone::Options,
    /// `None`: keep a target a restore tool wrote, or else recover to the end of the archive.
    pub target: Option<Target>,
    pub target_timeline: Option<String>,
    /// Cluster-wide settings for the new cluster, over those of the old one.
    pub cluster_settings: Vec<(String, String)>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Report {
    pub warnings: Vec<String>,
}

pub fn run(options: &Options) -> Result<Report, String> {
    let node = &options.node;
    let settings = clone::node_settings(node)?;
    for (name, value) in &options.cluster_settings {
        cluster::settings::validate_setting(name, value)
            .map_err(|e| format!("--cluster-set {e}"))?;
    }
    let pgdata = &node.pgdata;
    let empty = fs::read_dir(pgdata).map_or(true, |mut entries| entries.next().is_none());
    match &node.clone_command {
        Some(command) if empty => {
            clone::create_private_dir(pgdata)
                .map_err(|e| format!("creating {}: {e}", pgdata.display()))?;
            crate::preflight::run_clone_command(command, pgdata)?;
        }
        Some(_) => return Err(format!("{} exists and is not empty", pgdata.display())),
        None if pgdata.join("PG_VERSION").exists() => {}
        None => {
            return Err(format!(
                "{} holds no restored backup; restore one first or give --clone-command",
                pgdata.display()
            ));
        }
    }

    let synod_dir = pgdata.join("pg_synod");
    for name in clone::SOURCE_FILES.iter().chain(&OLD_MEMBER_FILES) {
        if let Err(e) = fs::remove_file(synod_dir.join(name))
            && e.kind() != io::ErrorKind::NotFound
        {
            return Err(format!("removing pg_synod/{name}: {e}"));
        }
    }

    // A restore tool's target, unless the command line names one.
    let auto = fs::read_to_string(pgdata.join(AUTO_CONF)).unwrap_or_default();
    let mut recovery: BTreeMap<String, String> = auto
        .lines()
        .filter_map(crate::status::parse_setting)
        .filter(|(name, _)| name.starts_with("recovery_target") && name != "recovery_target_action")
        .collect();
    if let Some(target) = &options.target {
        recovery.retain(|name, _| name == "recovery_target_timeline");
        if let Some((name, value)) = target.setting() {
            recovery.insert(name.to_owned(), value.to_owned());
        }
    }
    if let Some(timeline) = &options.target_timeline {
        recovery.insert("recovery_target_timeline".into(), timeline.clone());
    }
    recovery
        .entry("recovery_target_timeline".into())
        .or_insert_with(|| "latest".into());
    recovery.insert("recovery_target_action".into(), "promote".into());

    let mut cluster_settings = fs::read_to_string(pgdata.join(MANAGED_CONF))
        .ok()
        .and_then(|text| ManagedConf::parse_file(&text))
        .map(|conf| conf.settings)
        .unwrap_or_default();
    cluster_settings.retain(|name, _| !name.starts_with("recovery_target"));
    let old_archive = cluster_settings.get("archive_command").cloned();
    cluster_settings.extend(options.cluster_settings.iter().cloned());
    let restores = cluster_settings.contains_key("restore_command")
        || crate::status::config_setting(pgdata, "restore_command").is_some();
    let conf = ManagedConf {
        settings: cluster_settings
            .clone()
            .into_iter()
            .chain(recovery)
            .collect(),
        ..ManagedConf::default()
    };
    fs::create_dir_all(&synod_dir).map_err(|e| format!("creating pg_synod: {e}"))?;
    fs::write(pgdata.join(MANAGED_CONF), conf.render_file())
        .map_err(|e| format!("writing {MANAGED_CONF}: {e}"))?;

    // The target lives in managed.conf now; postgresql.auto.conf keeps the node's settings.
    let kept: Vec<&str> = auto
        .lines()
        .filter(|line| clone::setting_name(line).is_none_or(|n| !n.starts_with("recovery_target")))
        .collect();
    fs::write(pgdata.join(AUTO_CONF), kept.join("\n") + "\n")
        .map_err(|e| format!("writing {AUTO_CONF}: {e}"))?;
    clone::write_auto_conf(pgdata, &settings).map_err(|e| format!("writing {AUTO_CONF}: {e}"))?;

    if let Err(e) = fs::remove_file(pgdata.join("standby.signal"))
        && e.kind() != io::ErrorKind::NotFound
    {
        return Err(format!("removing standby.signal: {e}"));
    }
    fs::File::create(pgdata.join("recovery.signal"))
        .and_then(|f| f.sync_all())
        .map_err(|e| format!("creating recovery.signal: {e}"))?;

    let mut warnings = clone::check_copied_config(pgdata);
    if !restores {
        warnings.push(
            "restore_command is set neither in the old cluster's settings nor in the \
             configuration; recovery cannot read the archive (give --cluster-set \
             restore_command=...)"
                .into(),
        );
    }
    if old_archive.is_some() && cluster_settings.get("archive_command") == old_archive.as_ref() {
        warnings.push(
            "archive_command is the old cluster's: once promoted, the new cluster archives \
             into the same archive; give it its own with --cluster-set archive_command=..."
                .into(),
        );
    }
    Ok(Report { warnings })
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    fn options(root: &std::path::Path, backup: &std::path::Path) -> Options {
        Options {
            node: clone::Options {
                pgdata: root.join("r1"),
                source: None,
                clone_command: Some(format!("cp -R {}/. %p", backup.display())),
                cluster_settings: None,
                node_id: 1,
                node_name: "r1".into(),
                local_address: "10.0.1.1:7432".into(),
                replication_conninfo: "host=10.0.1.1 user=replicator".into(),
                settings: vec![("synod.group_name".into(), "restored".into())],
                pg_basebackup: "/nonexistent".into(),
            },
            target: Some(Target::Time("2026-12-18 10:00:00+08".into())),
            target_timeline: None,
            cluster_settings: Vec::new(),
        }
    }

    /// A backup of a standby of the old cluster, with its identity and its settings.
    fn backup(root: &std::path::Path) -> PathBuf {
        let backup = root.join("backup");
        fs::create_dir_all(backup.join("pg_synod")).unwrap();
        fs::write(backup.join("PG_VERSION"), "18\n").unwrap();
        fs::write(backup.join("standby.signal"), "").unwrap();
        for f in ["raft.redb", "member", "rearchived"] {
            fs::write(backup.join("pg_synod").join(f), "old").unwrap();
        }
        let old = ManagedConf {
            primary_conninfo: Some("host=old".into()),
            settings: [
                ("work_mem".to_owned(), "64MB".to_owned()),
                ("restore_command".to_owned(), "cp /a/%f %p".to_owned()),
                ("archive_command".to_owned(), "cp %p /a/%f".to_owned()),
            ]
            .into(),
            ..ManagedConf::default()
        };
        fs::write(backup.join(MANAGED_CONF), old.render_file()).unwrap();
        fs::write(
            backup.join(AUTO_CONF),
            "recovery_target_name = 'tool'\nrecovery_target_action = 'pause'\nport = '5433'\n",
        )
        .unwrap();
        backup
    }

    fn managed(opts: &Options) -> ManagedConf {
        ManagedConf::parse_file(&fs::read_to_string(opts.node.pgdata.join(MANAGED_CONF)).unwrap())
            .unwrap()
    }

    #[test]
    fn makes_a_backup_the_first_member_of_a_new_cluster() {
        let root = tempfile::tempdir().unwrap();
        let backup = backup(root.path());
        let opts = options(root.path(), &backup);
        let report = run(&opts).unwrap();
        assert!(
            report.warnings.iter().any(|w| w.contains("same archive")),
            "{report:?}"
        );

        let pgdata = &opts.node.pgdata;
        for f in ["raft.redb", "member", "rearchived"] {
            assert!(!pgdata.join("pg_synod").join(f).exists(), "{f}");
        }
        assert!(pgdata.join("recovery.signal").exists());
        assert!(!pgdata.join("standby.signal").exists());

        let conf = managed(&opts);
        assert_eq!(conf.primary_conninfo, None, "only settings carry over");
        let get = |name: &str| conf.settings.get(name).map(String::as_str);
        assert_eq!(get("work_mem"), Some("64MB"));
        assert_eq!(get("restore_command"), Some("cp /a/%f %p"));
        assert_eq!(get("recovery_target_time"), Some("2026-12-18 10:00:00+08"));
        assert_eq!(
            get("recovery_target_name"),
            None,
            "the command line's target wins"
        );
        assert_eq!(get("recovery_target_action"), Some("promote"));
        assert_eq!(get("recovery_target_timeline"), Some("latest"));

        let auto = fs::read_to_string(pgdata.join(AUTO_CONF)).unwrap();
        assert!(!auto.contains("recovery_target"), "{auto}");
        assert!(auto.contains("port = '5433'"), "{auto}");
        assert!(auto.contains("synod.node_name = 'r1'"), "{auto}");
        assert!(auto.contains("synod.group_name = 'restored'"), "{auto}");
    }

    #[test]
    fn keeps_a_restore_tools_target_and_takes_new_cluster_settings() {
        let root = tempfile::tempdir().unwrap();
        let backup = backup(root.path());
        let mut opts = options(root.path(), &backup);
        opts.target = None;
        opts.cluster_settings = vec![("archive_command".into(), "cp %p /b/%f".into())];
        let report = run(&opts).unwrap();
        assert!(
            !report.warnings.iter().any(|w| w.contains("archive")),
            "{report:?}"
        );
        let conf = managed(&opts);
        let get = |name: &str| conf.settings.get(name).map(String::as_str);
        assert_eq!(get("recovery_target_name"), Some("tool"));
        assert_eq!(
            get("recovery_target_action"),
            Some("promote"),
            "never pause"
        );
        assert_eq!(get("archive_command"), Some("cp %p /b/%f"));
    }

    #[test]
    fn restores_in_place_and_refuses_what_it_cannot_use() {
        let root = tempfile::tempdir().unwrap();
        let backup = backup(root.path());
        // Restored beforehand: no command needed.
        let mut opts = options(root.path(), &backup);
        opts.node.pgdata = backup.clone();
        opts.node.clone_command = None;
        opts.target = Some(Target::Latest);
        run(&opts).unwrap();
        assert!(
            !managed(&opts)
                .settings
                .keys()
                .any(|n| n == "recovery_target_name")
        );

        // Nothing restored and no command; a command into a non-empty directory; a setting
        // that cannot be cluster-wide.
        let mut opts = options(root.path(), &backup);
        opts.node.clone_command = None;
        assert!(run(&opts).unwrap_err().contains("no restored backup"));
        let mut opts = options(root.path(), &backup);
        opts.node.pgdata = backup.clone();
        assert!(run(&opts).unwrap_err().contains("not empty"));
        let mut opts = options(root.path(), &backup);
        opts.cluster_settings = vec![("recovery_target_lsn".into(), "0/1".into())];
        assert!(run(&opts).is_err());
    }
}
