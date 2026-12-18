//! Data compatibility across releases.
//!
//! `tests/fixtures/level1/` holds a cluster state and one of every command as feature level 1
//! wrote them. They are frozen: every later release must still read them, with the same
//! meaning, or members on it could not read logs and snapshots written before an upgrade.
//! A failure here means a field was renamed, removed without a default, or changed type.
//!
//! When a release raises `cluster::LEVEL`, add a fixture directory for the new level next to
//! this one. Regenerate a fixture only for the level being developed and not yet released:
//! `SYNOD_WRITE_FIXTURES=1 cargo test -p cluster --test compat`.

use std::path::PathBuf;

use cluster::{
    AdminState, ClusterState, Command, Lsn, Member, NodeId, Role, SyncMode, Term, TimelineId,
    TimelineSwitch, WalPosition, ZonePriority,
};

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/level1")
        .join(name)
}

fn pos(lsn: u64) -> WalPosition {
    WalPosition {
        timeline: TimelineId(1),
        lsn: Lsn(lsn),
    }
}

fn member(id: u64, zone: &str) -> Member {
    let mut m = Member::new(
        id,
        format!("pg{id}"),
        format!("10.0.0.{id}:7432"),
        format!("host=10.0.0.{id}"),
    );
    m.zone = zone.into();
    m
}

/// One of every command.
fn commands() -> Vec<Command> {
    vec![
        Command::Bootstrap {
            cluster_id: "demo".into(),
            member: member(1, "dc1"),
            timeline: TimelineId(1),
            upstream: None,
            settings: [("work_mem".to_owned(), "64MB".to_owned())].into(),
        },
        Command::AddMember(member(2, "dc2").with_role(Role::Learner).with_weight(70)),
        Command::RemoveMember { id: NodeId(4) },
        Command::SetRole {
            id: NodeId(2),
            role: Role::Voter,
        },
        Command::SetAdmin {
            id: NodeId(3),
            admin: AdminState::Maintenance,
        },
        Command::SetWeight {
            id: NodeId(2),
            weight: 90,
        },
        Command::BeginFailover { term: Term(2) },
        Command::BeginSwitchover {
            term: Term(3),
            target: NodeId(2),
        },
        Command::ReportFrozen {
            term: Term(2),
            node: NodeId(2),
            position: pos(0x3000060),
        },
        Command::Elect {
            term: Term(2),
            winner: NodeId(2),
            expected: pos(0x3000060),
        },
        Command::Promoted {
            term: Term(2),
            node: NodeId(2),
            timeline: TimelineId(2),
            history: vec![TimelineSwitch {
                from: TimelineId(1),
                to: TimelineId(2),
                at: Lsn(0x3000060),
            }],
        },
        Command::ConfirmSync { version: 4 },
        Command::SetSyncMode {
            mode: SyncMode::Relaxed,
        },
        Command::SetFailoverPaused { paused: true },
        Command::BeginRestart {
            members: vec![NodeId(2), NodeId(1)],
        },
        Command::RestartNext { id: 1 },
        Command::RestartDone {
            id: 1,
            node: NodeId(2),
        },
        Command::CancelRestart,
        Command::SetUpstream {
            upstream: Some(cluster::Upstream {
                conninfo: "host=upstream port=5432 user=replicator".into(),
                slot: Some("dr".into()),
            }),
        },
        Command::SetExternalSlot {
            name: "dr".into(),
            present: true,
        },
        Command::ReportExternalSlots {
            node: NodeId(3),
            positions: [("dr".to_owned(), Lsn(0x3000000))].into(),
        },
        Command::ReportArchived {
            node: NodeId(3),
            upto: Some(Lsn(0x2000000)),
        },
        Command::SetSyncDegraded { degraded: true },
        Command::SetSetting {
            name: "work_mem".into(),
            value: Some("64MB".into()),
        },
        Command::SetSetting {
            name: "work_mem".into(),
            value: None,
        },
        Command::SetZone {
            id: NodeId(3),
            zone: "dc1".into(),
        },
        Command::SetZonePriority(ZonePriority {
            zones: vec!["dc1".into(), "dc2".into()],
            failback_after_ms: Some(60_000),
        }),
        Command::ReportLevel {
            id: NodeId(2),
            level: 1,
        },
        Command::RaiseLevel { level: 1 },
    ]
}

/// Lists every command variant, so adding one does not compile until this test and the
/// fixtures are considered: commands of a new level go into that level's fixture.
fn variant(command: &Command) -> &'static str {
    match command {
        Command::Bootstrap { .. } => "Bootstrap",
        Command::AddMember(_) => "AddMember",
        Command::RemoveMember { .. } => "RemoveMember",
        Command::SetRole { .. } => "SetRole",
        Command::SetAdmin { .. } => "SetAdmin",
        Command::SetWeight { .. } => "SetWeight",
        Command::BeginFailover { .. } => "BeginFailover",
        Command::BeginSwitchover { .. } => "BeginSwitchover",
        Command::ReportFrozen { .. } => "ReportFrozen",
        Command::Elect { .. } => "Elect",
        Command::Promoted { .. } => "Promoted",
        Command::ConfirmSync { .. } => "ConfirmSync",
        Command::SetSyncMode { .. } => "SetSyncMode",
        Command::SetFailoverPaused { .. } => "SetFailoverPaused",
        Command::BeginRestart { .. } => "BeginRestart",
        Command::RestartNext { .. } => "RestartNext",
        Command::RestartDone { .. } => "RestartDone",
        Command::CancelRestart => "CancelRestart",
        Command::SetUpstream { .. } => "SetUpstream",
        Command::SetExternalSlot { .. } => "SetExternalSlot",
        Command::ReportExternalSlots { .. } => "ReportExternalSlots",
        Command::ReportArchived { .. } => "ReportArchived",
        Command::SetSyncDegraded { .. } => "SetSyncDegraded",
        Command::SetSetting { .. } => "SetSetting",
        Command::SetZone { .. } => "SetZone",
        Command::SetZonePriority(_) => "SetZonePriority",
        Command::ReportLevel { .. } => "ReportLevel",
        Command::RaiseLevel { .. } => "RaiseLevel",
    }
}

/// A state with something in every part: members of each role, zones, settings, a sync
/// config change, timeline history and a failover in progress.
fn state() -> ClusterState {
    let mut s = ClusterState::new();
    let mut apply = |c: Command| {
        // The primary confirms each sync config once its standbys caught up.
        if matches!(c, Command::BeginFailover { term: Term(2) }) {
            let version = s.sync.as_ref().unwrap().current.version;
            s.apply(Command::ConfirmSync { version }).unwrap();
        }
        s.apply(c).unwrap()
    };
    apply(Command::Bootstrap {
        cluster_id: "demo".into(),
        member: member(1, "dc1"),
        timeline: TimelineId(1),
        upstream: None,
        settings: Default::default(),
    });
    apply(Command::AddMember(member(2, "dc2")));
    apply(Command::AddMember(member(3, "dc1").with_weight(80)));
    apply(Command::AddMember(
        member(9, "dc3").with_role(Role::Witness),
    ));
    apply(Command::SetSetting {
        name: "work_mem".into(),
        value: Some("64MB".into()),
    });
    apply(Command::SetZonePriority(ZonePriority {
        zones: vec!["dc1".into(), "dc2".into()],
        failback_after_ms: Some(60_000),
    }));
    apply(Command::SetSyncMode {
        mode: SyncMode::Relaxed,
    });
    apply(Command::SetFailoverPaused { paused: true });
    apply(Command::SetExternalSlot {
        name: "dr".into(),
        present: true,
    });
    apply(Command::ReportArchived {
        node: NodeId(1),
        upto: Some(Lsn(0x2000000)),
    });
    apply(Command::BeginRestart {
        members: vec![NodeId(1), NodeId(2), NodeId(3)],
    });
    apply(Command::RestartNext { id: 1 });
    apply(Command::BeginFailover { term: Term(2) });
    apply(Command::ReportFrozen {
        term: Term(2),
        node: NodeId(2),
        position: pos(0x3000060),
    });
    apply(Command::ReportFrozen {
        term: Term(2),
        node: NodeId(3),
        position: pos(0x3000060),
    });
    apply(Command::Elect {
        term: Term(2),
        winner: NodeId(3),
        expected: pos(0x3000060),
    });
    apply(Command::Promoted {
        term: Term(2),
        node: NodeId(3),
        timeline: TimelineId(2),
        history: vec![TimelineSwitch {
            from: TimelineId(1),
            to: TimelineId(2),
            at: Lsn(0x3000060),
        }],
    });
    apply(Command::BeginFailover { term: Term(3) });
    apply(Command::ReportFrozen {
        term: Term(3),
        node: NodeId(2),
        position: WalPosition {
            timeline: TimelineId(2),
            lsn: Lsn(0x3000100),
        },
    });
    s
}

fn check<T: serde::Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug>(
    name: &str,
    expected: &T,
) {
    let path = fixture(name);
    if std::env::var_os("SYNOD_WRITE_FIXTURES").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            &path,
            serde_json::to_string_pretty(expected).unwrap() + "\n",
        )
        .unwrap();
    }
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let read: T =
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("{name} no longer reads: {e}"));
    assert_eq!(&read, expected, "{name} reads with another meaning");
}

#[test]
fn level1_state_still_reads() {
    let state = state();
    assert!(
        state.transition.is_some() && state.sync.is_some() && !state.timeline_history.is_empty()
    );
    check("state.json", &state);
}

#[test]
fn level1_commands_still_read() {
    let commands = commands();
    let mut names: Vec<&str> = commands.iter().map(variant).collect();
    names.dedup();
    assert_eq!(names.len(), 28, "one of every command, in the order above");
    assert!(commands.iter().all(|c| c.min_level() == 1));
    check("commands.json", &commands);
}

#[test]
fn fields_from_newer_releases_are_ignored() {
    let mut json: serde_json::Value = serde_json::to_value(state()).unwrap();
    json["field_from_the_future"] = serde_json::json!({"x": 1});
    json["members"]["2"]["another_one"] = serde_json::json!(true);
    let read: ClusterState = serde_json::from_value(json).unwrap();
    assert_eq!(read, state());
}
