//! openraft's storage conformance suite against the redb store, plus restart durability.

use std::io;

use consensus::TypeConfig;
use consensus::store::{self, LogStore, StateMachine};
use openraft::StorageError;
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::type_config::TypeConfigExt;
use tempfile::TempDir;

struct RedbStoreBuilder;

fn storage_error(error: io::Error) -> StorageError<TypeConfig> {
    StorageError::read(TypeConfig::err_from_error(&error))
}

impl StoreBuilder<TypeConfig, LogStore, StateMachine, TempDir> for RedbStoreBuilder {
    async fn build(&self) -> Result<(TempDir, LogStore, StateMachine), StorageError<TypeConfig>> {
        let dir = TempDir::new().map_err(storage_error)?;
        let (log, sm) = store::open(&dir.path().join("raft.redb"), 1).map_err(storage_error)?;
        Ok((dir, log, sm))
    }
}

#[test]
fn redb_store_passes_openraft_suite() {
    TypeConfig::run(async {
        Suite::test_all(RedbStoreBuilder).await.unwrap();
    });
}

#[test]
fn store_refuses_a_different_node_id() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("raft.redb");
    drop(store::open(&path, 7).unwrap());
    assert!(store::open(&path, 7).is_ok(), "same node reopens");
    let err = store::open(&path, 8)
        .err()
        .expect("another node is refused");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(err.to_string().contains("belongs to node 7"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_releases_the_storage() {
    use consensus::{NodeConfig, SynodNode};
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("raft.redb");
    for bootstrapped in [false, true] {
        let node = SynodNode::start(NodeConfig::new(
            1,
            "127.0.0.1:0".parse().unwrap(),
            path.clone(),
        ))
        .await
        .unwrap();
        if bootstrapped {
            let member = cluster::Member::new(1, "pg1", node.local_addr().to_string(), "host=x");
            if node.cluster_state().borrow().cluster_id.is_none() {
                node.bootstrap("t".into(), member, cluster::TimelineId(1))
                    .await
                    .unwrap();
            }
        }
        node.shutdown().await.unwrap();
        let reopened = store::open(&path, 1);
        assert!(
            reopened.is_ok(),
            "bootstrapped={bootstrapped}: {:?}",
            reopened.err()
        );
    }
}

#[test]
fn dropping_both_halves_unlocks_the_file() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("raft.redb");
    let (log, sm) = store::open(&path, 1).unwrap();
    let signal = log.closed_signal();
    assert!(!signal.is_closed());
    drop((log, sm));
    assert!(signal.is_closed());
    assert!(store::open(&path, 1).is_ok());
}
