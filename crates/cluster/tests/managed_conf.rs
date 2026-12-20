//! The managed.conf samples in the repository's conf/ directory are exactly what the
//! controller writes for a primary and a standby of a three-member cluster, with logical slot
//! failover on and one cluster-wide setting, so that every line pg_synod can write appears.
//!
//! When the controller's output changes on purpose, regenerate them with
//! `SYNOD_WRITE_CONF=1 cargo test -p cluster --test managed_conf`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Duration;

use cluster::{
    Action, ClusterState, Command, Controller, LocalObservation, Lsn, ManagedConf, Member, NodeId,
    TimelineId, WalPosition, WalReceiver,
};

fn member(id: u64) -> Member {
    Member::new(
        id,
        format!("pg{id}"),
        format!("10.0.0.{id}:7432"),
        format!("host=10.0.0.{id} port=5432 user=replicator"),
    )
}

fn state() -> ClusterState {
    let mut s = ClusterState::new();
    let mut apply = |c: Command| s.apply(c).unwrap();
    apply(Command::Bootstrap {
        cluster_id: "demo".into(),
        member: member(1),
        timeline: TimelineId(1),
        upstream: None,
        settings: Default::default(),
    });
    apply(Command::AddMember(member(2)));
    apply(Command::AddMember(member(3)));
    apply(Command::SetSetting {
        name: "work_mem".into(),
        value: Some("64MB".into()),
    });
    let version = s.sync.as_ref().unwrap().current.version;
    s.apply(Command::ConfirmSync { version }).unwrap();
    s
}

/// A server that has not written managed.conf yet.
fn observation(in_recovery: bool) -> LocalObservation {
    LocalObservation {
        in_recovery,
        position: WalPosition {
            timeline: TimelineId(1),
            lsn: Lsn(0x3000060),
        },
        replay_lsn: Lsn(0x3000060),
        wal_receiver: if in_recovery {
            WalReceiver::Streaming
        } else {
            WalReceiver::Stopped
        },
        managed: ManagedConf::default(),
        managed_on_disk: None,
        lease_valid: !in_recovery,
        diverged: false,
        timeline_history: Vec::new(),
        replication: BTreeMap::new(),
        stale_logical_slots: BTreeSet::new(),
        no_progress_for: Duration::ZERO,
        rejected_settings: BTreeSet::new(),
        restarted_for: None,
        replay_stalled: false,
        slot_positions: BTreeMap::new(),
        archive_mode: Default::default(),
        unarchived_from: None,
        rearchived: None,
        wal_segment_size: 16 << 20,
        checkpoint_timeline: None,
    }
}

/// The managed.conf member `id` writes first.
fn written_by(id: u64, in_recovery: bool) -> String {
    let actions = Controller::new(NodeId(id))
        .with_failover_slots(Some("postgres".into()))
        .plan(&state(), &observation(in_recovery));
    let conf = actions
        .iter()
        .find_map(|a| match a {
            Action::WriteManagedConf(conf) => Some(conf),
            _ => None,
        })
        .unwrap_or_else(|| panic!("member {id} writes no managed.conf: {actions:?}"));
    conf.render_file()
}

fn check(file: &str, rendered: &str) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../conf")
        .join(file);
    if std::env::var_os("SYNOD_WRITE_CONF").is_some() {
        std::fs::write(&path, rendered).unwrap();
    }
    let sample =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    assert_eq!(
        sample,
        rendered,
        "{} is out of date; regenerate with SYNOD_WRITE_CONF=1",
        path.display()
    );
}

#[test]
fn primary_sample_matches() {
    check("managed.primary.conf", &written_by(1, false));
}

#[test]
fn standby_sample_matches() {
    check("managed.standby.conf", &written_by(2, true));
}
