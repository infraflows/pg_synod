//! pg_synod: Raft-backed single-primary high availability for PostgreSQL.
//!
//! The extension must be loaded through `shared_preload_libraries`. At postmaster start
//! [`_PG_init`] registers the `synod.*` settings, reserves shared memory and registers the
//! pg_synod background worker. Decision logic lives in the `cluster` crate; this crate only
//! observes the local server, executes actions and exposes the `synod.*` SQL API.
//!
//! The worker runs the Raft node and the controller loop, which follows, freezes, promotes and
//! fences this server as the replicated cluster state dictates. A server that belongs to a
//! cluster always starts as a standby (safe boot) and becomes primary only when elected.

use pgrx::prelude::*;

mod admin;
mod api;
mod callback;
mod control;
mod fence;
mod files;
mod flow;
mod guc;
mod managed_conf;
mod observe;
mod read;
mod shmem;
mod spi;
mod worker;

::pgrx::pg_module_magic!(name, version);

/// Prefix of every pg_synod setting.
const GUC_PREFIX: &std::ffi::CStr = c"synod";

#[allow(non_snake_case)]
#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    // SAFETY: a plain read of a postmaster global during library load.
    let preloading = unsafe { pg_sys::process_shared_preload_libraries_in_progress };
    if !preloading {
        error!("pg_synod must be loaded via shared_preload_libraries");
    }

    guc::register();
    // SAFETY: called once from _PG_init, after every synod.* setting has been defined.
    unsafe { pg_sys::MarkGUCPrefixReserved(GUC_PREFIX.as_ptr()) };

    shmem::init();
    fence::init();
    read::init();
    flow::init();
    worker::register();

    if guc::node_id().is_some() {
        match files::safe_boot(&files::data_dir()) {
            Ok(true) => log!("pg_synod: this node belongs to a cluster; starting as a standby"),
            Ok(false) => {}
            Err(e) => warning!("pg_synod: cannot create standby.signal: {e}"),
        }
    }
}

/// Required by `cargo pgrx test`: settings for the temporary test cluster.
#[cfg(test)]
pub mod pg_test {
    pub fn setup(_options: Vec<&str>) {}

    #[must_use]
    pub fn postgresql_conf_options() -> Vec<&'static str> {
        vec![
            "shared_preload_libraries = 'pg_synod'",
            // bootstrap needs what pg_rewind needs.
            "wal_log_hints = on",
            "synod.node_name = 'pg1'",
            "synod.tick_interval = 100",
            "synod.node_id = 1",
            "synod.group_name = 'pgtest'",
            "synod.local_address = '127.0.0.1:47391'",
            "synod.replication_conninfo = 'host=localhost'",
        ]
    }
}

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    use std::time::{Duration, Instant};

    use pgrx::prelude::*;

    #[pg_test]
    fn version_matches_crate() {
        let version = Spi::get_one::<String>("SELECT synod.version()").unwrap();
        assert_eq!(version.as_deref(), Some(env!("CARGO_PKG_VERSION")));
    }

    #[pg_test]
    fn worker_publishes_local_status() {
        // The worker ticks every 100 ms in the test cluster; allow a generous margin.
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let status = crate::shmem::snapshot();
            if status.observed {
                assert!(status.worker_pid > 0);
                assert!(!status.in_recovery, "the test cluster is a primary");
                assert!(status.timeline >= 1);
                assert!(status.flush_lsn > 0);
                assert_eq!(
                    status.replay_lsn, status.flush_lsn,
                    "a primary has nothing to replay"
                );
                break;
            }
            assert!(Instant::now() < deadline, "worker never published status");
            std::thread::sleep(Duration::from_millis(50));
        }

        let node = Spi::get_one::<String>("SELECT node_name FROM synod.local_status()").unwrap();
        assert_eq!(node.as_deref(), Some("pg1"));
        let lsn = Spi::get_one::<String>("SELECT flush_lsn FROM synod.local_status()").unwrap();
        assert!(lsn.unwrap().parse::<cluster::Lsn>().is_ok());
    }

    /// Polls `query` until it returns `want`, failing after 15 seconds.
    fn wait_for_value(query: &str, want: &str) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let got = Spi::get_one::<String>(query).ok().flatten();
            if got.as_deref() == Some(want) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{query} returned {got:?}, expected {want:?}"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// The only test that bootstraps: all pg_tests share one server.
    #[pg_test]
    fn bootstrap_forms_a_single_node_cluster() {
        wait_for_value("SELECT raft_state FROM synod.local_status()", "learner");

        let msg = Spi::get_one::<String>("SELECT synod.bootstrap()")
            .unwrap()
            .unwrap();
        assert!(msg.contains("pgtest"), "{msg}");

        wait_for_value("SELECT raft_state FROM synod.local_status()", "leader");
        wait_for_value("SELECT raft_leader_id::text FROM synod.local_status()", "1");
        let members = Spi::get_one::<String>(
            "SELECT string_agg(format('%s:%s:%s:%s', id, name, role, is_primary), ',') \
             FROM synod.members()",
        );
        assert_eq!(members.unwrap().as_deref(), Some("1:pg1:voter:t"));
        let status = Spi::get_one::<String>(
            "SELECT format('%s|%s|%s|%s|%s', cluster_id, primary_id, term, \
             coalesce(synchronous_standby_names, '<none>'), raft_leader_id) \
             FROM synod.cluster_status()",
        );
        assert_eq!(status.unwrap().as_deref(), Some("pgtest|1|1||1"));
        // Cluster-wide settings and zones.
        let msg = Spi::get_one::<String>("SELECT synod.set_setting('work_mem', '8MB')");
        assert_eq!(
            msg.unwrap().as_deref(),
            Some("work_mem = '8MB' set cluster-wide; members reload it")
        );
        let msg = Spi::get_one::<String>("SELECT synod.set_setting('max_connections', '150')");
        assert!(msg.unwrap().unwrap().contains("when each member restarts"));
        let rows = Spi::get_one::<String>(
            "SELECT string_agg(format('%s=%s:%s', name, value, accepted), ',' ORDER BY name) FROM synod.settings()",
        );
        assert_eq!(
            rows.unwrap().as_deref(),
            Some("max_connections=150:t,work_mem=8MB:t")
        );
        Spi::run("SELECT synod.set_setting('max_connections', NULL)").unwrap();
        Spi::run("SELECT synod.set_zone(1, 'dc-1')").unwrap();
        Spi::run("SELECT synod.set_zone_priority(ARRAY['dc-1', 'dc-2'])").unwrap();
        let zone = Spi::get_one::<String>("SELECT zone FROM synod.members() WHERE id = 1");
        assert_eq!(zone.unwrap().as_deref(), Some("dc-1"));
        let levels = Spi::get_one::<String>(
            "SELECT format('%s/%s', c.level, m.level) FROM synod.cluster_status() c, synod.members() m",
        );
        assert_eq!(levels.unwrap().as_deref(), Some("1/1"));
        // Maintenance mode.
        let paused = "SELECT failover_paused::text FROM synod.cluster_status()";
        assert_eq!(
            Spi::get_one::<String>(paused).unwrap().as_deref(),
            Some("false")
        );
        Spi::run("SELECT synod.pause()").unwrap();
        assert_eq!(
            Spi::get_one::<String>(paused).unwrap().as_deref(),
            Some("true")
        );
        Spi::run("SELECT synod.resume()").unwrap();
        assert_eq!(
            Spi::get_one::<String>(paused).unwrap().as_deref(),
            Some("false")
        );
        // synod.replication_conninfo is 'host=localhost' in the test cluster.
        let conninfo = Spi::get_one::<String>("SELECT synod.conninfo(dbname => 'app')");
        assert_eq!(
            conninfo.unwrap().as_deref(),
            Some("host=localhost dbname=app target_session_attrs=read-write connect_timeout=3")
        );
    }

    #[pg_test]
    fn history_file_gives_the_timeline_chain() {
        use cluster::{Lsn, TimelineId, TimelineSwitch};
        let text = "1\t0/3000148\tno recovery target specified\n\n\
                    2\t0/5000060\tno recovery target specified\n";
        let switch = |from, to, at| TimelineSwitch {
            from: TimelineId(from),
            to: TimelineId(to),
            at: Lsn(at),
        };
        assert_eq!(
            crate::files::parse_history(text, TimelineId(3)),
            vec![switch(1, 2, 0x3000148), switch(2, 3, 0x5000060)]
        );
        assert!(crate::files::parse_history("# comment\n", TimelineId(2)).is_empty());
    }

    #[pg_test]
    fn rearchive_hands_done_segments_back_to_the_archiver() {
        use cluster::{Lsn, TimelineId, WalSegments};
        use std::fs;
        let dir = std::env::temp_dir().join(format!("pg_synod_archive_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let status = dir.join("pg_wal/archive_status");
        fs::create_dir_all(&status).unwrap();
        let size = 16u64 << 20;
        let seg = |tli, segno| crate::files::segment_name(TimelineId(tli), segno, size);
        assert_eq!(seg(1, 0x100), "000000010000000100000000");
        // Timeline 1, segments 2..=5 received as a standby; 4 is gone already, 5 has no
        // status yet. A ready segment of the current timeline is the oldest unarchived one.
        for segno in [2, 3, 5] {
            fs::write(dir.join("pg_wal").join(seg(1, segno)), "").unwrap();
        }
        for segno in [2, 3, 4] {
            fs::write(status.join(format!("{}.done", seg(1, segno))), "").unwrap();
        }
        fs::write(status.join(format!("{}.ready", seg(2, 7))), "").unwrap();
        fs::write(status.join("00000002.history.ready"), "").unwrap();
        fs::write(status.join(format!("{}.partial.ready", seg(1, 6))), "").unwrap();
        assert_eq!(
            crate::files::archive_backlog(&dir, size).unwrap(),
            (Some(Lsn(7 * size)), 1)
        );

        let range = WalSegments {
            timeline: TimelineId(1),
            from: Lsn(3 * size),
            to: Lsn(6 * size),
        };
        let outcome = crate::files::rearchive(&dir, TimelineId(2), &[range], size).unwrap();
        assert_eq!(outcome.marked, 1);
        assert_eq!(outcome.missing, vec![seg(1, 4)]);
        assert!(
            status.join(format!("{}.done", seg(1, 2))).exists(),
            "before the range"
        );
        assert!(status.join(format!("{}.ready", seg(1, 3))).exists());
        assert_eq!(crate::files::rearchived(&dir), Some(TimelineId(2)));
        assert_eq!(
            crate::files::archive_backlog(&dir, size).unwrap(),
            (Some(Lsn(3 * size)), 2)
        );
        fs::remove_dir_all(&dir).unwrap();
    }

    #[pg_test(error = "invalid configuration parameter name \"synod.no_such_setting\"")]
    fn synod_prefix_is_reserved() {
        Spi::run("SET synod.no_such_setting = 1").unwrap();
    }

    #[pg_test]
    fn managed_conf_is_written_atomically_and_only_on_change() {
        let dir = std::env::temp_dir().join(format!("pg_synod_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);

        let conf = cluster::ManagedConf {
            synchronous_standby_names: r#"ANY 1 ("pg2", "pg3")"#.into(),
            ..cluster::ManagedConf::default()
        };
        assert!(crate::managed_conf::write(&dir, &conf).unwrap());
        assert!(
            !crate::managed_conf::write(&dir, &conf).unwrap(),
            "unchanged content"
        );

        let path = crate::managed_conf::path(&dir);
        assert_eq!(std::fs::read_to_string(path).unwrap(), conf.render_file());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[pg_test]
    fn read_consistency_functions_on_a_primary() {
        let types = Spi::get_one::<String>(
            "SELECT pg_typeof(synod.last_commit_lsn())::text || ' ' || \
             pg_typeof(synod.wait_for_primary())::text",
        )
        .unwrap();
        assert_eq!(types.as_deref(), Some("pg_lsn pg_lsn"));
        // A primary has everything it committed, and its flush position is its own.
        let ok = Spi::get_one::<bool>(
            "SELECT synod.wait_for_lsn('0/1', 0) AND synod.wait_for_primary() > '0/0'",
        )
        .unwrap();
        assert_eq!(ok, Some(true));
        // BEFORE does nothing on a primary.
        Spi::run("SET LOCAL synod.read_consistency = before").unwrap();
        assert_eq!(Spi::get_one::<i32>("SELECT 1").unwrap(), Some(1));
    }

    #[pg_test]
    fn flow_control_is_off_without_sync_standbys() {
        // No standby, so no quorum lag: writers are never delayed.
        std::thread::sleep(Duration::from_millis(300));
        let delay =
            Spi::get_one::<f64>("SELECT flow_control_delay_ms FROM synod.local_status()").unwrap();
        assert_eq!(delay, Some(0.0));
        assert_eq!(crate::flow::current(), Duration::ZERO);
    }

    #[pg_test(
        error = "synod.conninfo: unknown target \"leader\"; use primary, standby, prefer-standby or any"
    )]
    fn conninfo_rejects_unknown_targets() {
        Spi::run("SELECT synod.conninfo('leader')").unwrap();
    }

    /// A scratch data directory with a callback script whose body is `body`.
    fn callback_dir(name: &str, body: &str) -> (std::path::PathBuf, std::path::PathBuf) {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("pg_synod_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let script = dir.join("callback.sh");
        std::fs::write(&script, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        (dir, script)
    }

    fn callback_job(
        dir: &std::path::Path,
        script: &std::path::Path,
        timeout_ms: u64,
    ) -> impl Fn(crate::callback::Action, crate::callback::Role) -> Option<crate::callback::Job>
    {
        let (dir, script) = (dir.to_owned(), script.to_owned());
        move |action, role| {
            Some(crate::callback::Job {
                script: script.clone(),
                action,
                role,
                context: crate::callback::Context {
                    cluster: "demo".into(),
                    node: "pg2".into(),
                    node_id: 2,
                    zone: "dc1".into(),
                    primary: "pg1".into(),
                    timeline: 3,
                },
                data_dir: dir.clone(),
                timeout: Duration::from_millis(timeout_ms),
            })
        }
    }

    #[pg_test]
    fn callbacks_get_patroni_arguments_and_their_failures_are_reported() {
        use crate::callback::{Action, Role, run};
        let (dir, script) = callback_dir(
            "callback_args",
            r#"echo "$1 $2 $3 $SYNOD_NODE $SYNOD_ZONE $SYNOD_PRIMARY $SYNOD_TIMELINE" >> "$PGDATA/seen""#,
        );
        let job = callback_job(&dir, &script, 5_000);
        let outcome = run(&job(Action::RoleChange, Role::Primary).unwrap());
        assert!(outcome.ok, "{outcome:?}");
        let seen = std::fs::read_to_string(dir.join("seen")).unwrap();
        assert_eq!(seen, "on_role_change primary demo pg2 dc1 pg1 3\n");

        std::fs::write(&script, "#!/bin/sh\necho broken >&2\nexit 3\n").unwrap();
        let outcome = run(&job(Action::Start, Role::Replica).unwrap());
        assert!(
            !outcome.ok && outcome.message.contains("exited with code 3"),
            "{outcome:?}"
        );
        let log = std::fs::read_to_string(dir.join("pg_synod/callback.log")).unwrap();
        assert!(log.contains("broken"), "{log}");

        std::fs::write(&script, "#!/bin/sh\nsleep 5\n").unwrap();
        let started = Instant::now();
        let outcome = run(&callback_job(&dir, &script, 300)(Action::Stop, Role::Replica).unwrap());
        assert!(
            !outcome.ok && outcome.message.contains("killed after 0.3 s"),
            "{outcome:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(3));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[pg_test]
    fn callbacks_run_in_order_and_fencing_waits_for_them() {
        use crate::callback::{Callbacks, Role};
        let (dir, script) = callback_dir(
            "callback_order",
            r#"sleep 0.2; echo "$1 $2" >> "$PGDATA/events""#,
        );
        let job = callback_job(&dir, &script, 5_000);
        let events = || std::fs::read_to_string(dir.join("events")).unwrap_or_default();
        let mut callbacks = Callbacks::new();
        callbacks.observe(Role::Replica, &job);
        callbacks.observe(Role::Replica, &job); // unchanged: nothing to report
        callbacks.observe(Role::Primary, &job);
        // Fencing returns only once the script ran, after the ones queued before it.
        callbacks.demote(&job);
        assert_eq!(
            events(),
            "on_start replica\non_role_change primary\non_role_change demoted\n"
        );
        callbacks.stop(&job);
        callbacks.stop(&job); // once
        assert!(
            events().ends_with("on_role_change demoted\non_stop demoted\n"),
            "{}",
            events()
        );
        assert_eq!(callbacks.take_outcomes().len(), 4);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[pg_test(error = "invalid value for parameter \"work_mem\": \"lots\"")]
    fn set_setting_checks_values_with_the_server() {
        Spi::run("SELECT synod.set_setting('work_mem', 'lots')").unwrap();
    }

    #[pg_test(error = "synod.set_setting: primary_conninfo is managed by pg_synod")]
    fn set_setting_refuses_managed_settings() {
        Spi::run("SELECT synod.set_setting('primary_conninfo', 'host=x')").unwrap();
    }

    #[pg_test(error = "permission denied for function set_setting")]
    fn administration_is_for_superusers() {
        Spi::run("CREATE ROLE synod_app_user; SET ROLE synod_app_user").unwrap();
        // Reading with consistency is for everyone.
        assert_eq!(
            Spi::get_one::<bool>("SELECT synod.wait_for_lsn('0/1', 0)").unwrap(),
            Some(true)
        );
        Spi::run("SELECT synod.set_setting('work_mem', '1MB')").unwrap();
    }

    #[pg_test(error = "synod.wait_for_lsn: lsn must not be NULL")]
    fn wait_for_lsn_needs_an_lsn() {
        Spi::run("SELECT synod.wait_for_lsn(NULL)").unwrap();
    }

    #[pg_test]
    fn primary_publishes_its_commit_position() {
        let deadline = Instant::now() + Duration::from_secs(10);
        let probe = crate::read::commit_probe();
        while probe.read().is_none() {
            assert!(
                Instant::now() < deadline,
                "the worker seeds the commit position"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        // Asynchronous commits count before their WAL is flushed, so the position may pass the
        // flush position; it never passes WAL that has not been written, read after it.
        let position = probe.read().unwrap();
        let insert = Spi::get_one::<i64>("SELECT (pg_current_wal_insert_lsn() - '0/0')::bigint")
            .unwrap()
            .unwrap();
        assert!(position <= insert as u64, "{position} > {insert}");
    }
}
