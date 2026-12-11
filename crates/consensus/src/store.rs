//! Durable Raft storage in a single redb database: the log, vote and committed id in the
//! [`LogStore`], the applied cluster state and the latest snapshot in the [`StateMachine`].
//!
//! Every write commits a redb transaction, which is fsynced before it returns, so a write
//! that completed survives a crash. The data is small cluster metadata, so the blocking redb
//! calls are made directly from async code.

use std::fmt::Debug;
use std::io;
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures::{Stream, TryStreamExt};
use openraft::entry::RaftEntry;
use openraft::storage::{
    EntryResponder, IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
    RaftStateMachine,
};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{EntryPayload, OptionalSend};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::codec::{decode, encode};
use crate::types::{Response, TypeConfig};

const LOGS: TableDefinition<u64, &[u8]> = TableDefinition::new("logs");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");

const VOTE: &str = "vote";
const COMMITTED: &str = "committed";
const LAST_PURGED: &str = "last_purged";
const STATE: &str = "state";
const NODE_ID: &str = "node_id";
const FORMAT: &str = "format";

/// Version of this file's layout: which tables and keys exist and how they are encoded. A
/// release that changes it migrates older files on open; a file from a newer release is
/// refused rather than misread.
pub const STORAGE_FORMAT: u32 = 1;
const SNAPSHOT: &str = "snapshot";

fn db_err<E: std::error::Error + Send + Sync + 'static>(e: E) -> io::Error {
    io::Error::other(e)
}

/// Opens (or creates) the database at `path` for node `node_id` and returns both halves of
/// the storage.
///
/// The first open records `node_id`; later opens with a different id fail. This catches a
/// data directory copied from another member, e.g. by pg_basebackup, which would otherwise
/// make two nodes share one Raft identity.
pub fn open(path: &Path, node_id: u64) -> io::Result<(LogStore, StateMachine)> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let db = Arc::new(Db {
        db: Some(Database::create(path).map_err(db_err)?),
        closed: Arc::new(AtomicBool::new(false)),
    });
    let tx = db.begin_write().map_err(db_err)?;
    tx.open_table(LOGS).map_err(db_err)?;
    tx.open_table(META).map_err(db_err)?;
    tx.commit().map_err(db_err)?;

    check_format(&db, path)?;
    match read_meta::<u64>(&db, NODE_ID)? {
        None => write_meta(&db, &[(NODE_ID, encode(&node_id)?)])?,
        Some(owner) if owner == node_id => {}
        Some(owner) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "{} belongs to node {owner}, not node {node_id}; if this data directory was \
                     copied from another member, remove the file",
                    path.display()
                ),
            ));
        }
    }

    let state: StoredState = read_meta(&db, STATE)?.unwrap_or_default();
    let (published, _) = watch::channel(Arc::new(state.cluster.clone()));
    let sm = StateMachine {
        db: db.clone(),
        state: Arc::new(Mutex::new(state)),
        published: Arc::new(published),
    };
    Ok((LogStore { db }, sm))
}

/// Records the format in a new file; refuses files it cannot read.
fn check_format(db: &Database, path: &Path) -> io::Result<()> {
    let invalid = |message: String| io::Error::new(io::ErrorKind::InvalidData, message);
    match read_meta::<u32>(db, FORMAT)? {
        Some(STORAGE_FORMAT) => Ok(()),
        Some(newer) if newer > STORAGE_FORMAT => Err(invalid(format!(
            "{} has storage format {newer}, from a newer pg_synod; this one reads up to \
             format {STORAGE_FORMAT}",
            path.display()
        ))),
        Some(older) => Err(invalid(format!(
            "{} has storage format {older}, which this pg_synod cannot migrate",
            path.display()
        ))),
        None if read_meta::<u64>(db, NODE_ID)?.is_some() => Err(invalid(format!(
            "{} was written by a pre-release pg_synod without a storage format; remove it \
             and add this node to the cluster again",
            path.display()
        ))),
        None => write_meta(db, &[(FORMAT, encode(&STORAGE_FORMAT)?)]),
    }
}

fn read_meta<T: DeserializeOwned>(db: &Database, key: &str) -> io::Result<Option<T>> {
    let tx = db.begin_read().map_err(db_err)?;
    let table = tx.open_table(META).map_err(db_err)?;
    match table.get(key).map_err(db_err)? {
        Some(value) => Ok(Some(decode(value.value())?)),
        None => Ok(None),
    }
}

/// Writes several metadata keys in one durable transaction.
fn write_meta(db: &Database, items: &[(&str, Vec<u8>)]) -> io::Result<()> {
    let tx = db.begin_write().map_err(db_err)?;
    {
        let mut table = tx.open_table(META).map_err(db_err)?;
        for (key, value) in items {
            table.insert(*key, value.as_slice()).map_err(db_err)?;
        }
    }
    tx.commit().map_err(db_err)
}

/// The Raft log, vote and committed log id.
#[derive(Clone)]
pub struct LogStore {
    db: Arc<Db>,
}

impl LogStore {
    /// Tells when the database, shared by both halves of the storage and all their clones,
    /// has been closed and its file unlocked.
    pub fn closed_signal(&self) -> ClosedSignal {
        ClosedSignal(self.db.closed.clone())
    }
}

/// The database, closed when the last holder drops it.
struct Db {
    db: Option<Database>,
    closed: Arc<AtomicBool>,
}

impl std::ops::Deref for Db {
    type Target = Database;

    fn deref(&self) -> &Database {
        self.db
            .as_ref()
            .expect("the database is open until dropped")
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        // Close first, then tell: the last holder may drop it on another thread, and the file
        // stays locked until the close is done.
        drop(self.db.take());
        self.closed.store(true, Ordering::SeqCst);
    }
}

/// See [`LogStore::closed_signal`].
#[derive(Debug, Clone)]
pub struct ClosedSignal(Arc<AtomicBool>);

impl ClosedSignal {
    pub fn is_closed(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<TypeConfig>>, io::Error> {
        let tx = self.db.begin_read().map_err(db_err)?;
        let table = tx.open_table(LOGS).map_err(db_err)?;
        let bounds = (range.start_bound().cloned(), range.end_bound().cloned());
        let mut entries = Vec::new();
        for item in table.range(bounds).map_err(db_err)? {
            let (_, value) = item.map_err(db_err)?;
            entries.push(decode(value.value())?);
        }
        Ok(entries)
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<TypeConfig>>, io::Error> {
        read_meta(&self.db, VOTE)
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        let last_purged: Option<LogIdOf<TypeConfig>> = read_meta(&self.db, LAST_PURGED)?;
        let tx = self.db.begin_read().map_err(db_err)?;
        let table = tx.open_table(LOGS).map_err(db_err)?;
        let last = match table.last().map_err(db_err)? {
            Some((_, value)) => Some(decode::<EntryOf<TypeConfig>>(value.value())?.log_id()),
            None => last_purged,
        };
        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id: last,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> Result<(), io::Error> {
        write_meta(&self.db, &[(VOTE, encode(vote)?)])
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        write_meta(&self.db, &[(COMMITTED, encode(&committed)?)])
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<TypeConfig>>, io::Error> {
        Ok(read_meta::<Option<LogIdOf<TypeConfig>>>(&self.db, COMMITTED)?.flatten())
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<TypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let tx = self.db.begin_write().map_err(db_err)?;
        {
            let mut table = tx.open_table(LOGS).map_err(db_err)?;
            for entry in entries {
                table
                    .insert(entry.index(), encode(&entry)?.as_slice())
                    .map_err(db_err)?;
            }
        }
        tx.commit().map_err(db_err)?;
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        let start = last_log_id.map_or(0, |id| id.index() + 1);
        let tx = self.db.begin_write().map_err(db_err)?;
        {
            let mut table = tx.open_table(LOGS).map_err(db_err)?;
            table.retain_in(start.., |_, _| false).map_err(db_err)?;
        }
        tx.commit().map_err(db_err)
    }

    async fn purge(&mut self, log_id: LogIdOf<TypeConfig>) -> Result<(), io::Error> {
        let tx = self.db.begin_write().map_err(db_err)?;
        {
            let mut meta = tx.open_table(META).map_err(db_err)?;
            meta.insert(LAST_PURGED, encode(&log_id)?.as_slice())
                .map_err(db_err)?;
            let mut logs = tx.open_table(LOGS).map_err(db_err)?;
            logs.retain_in(..=log_id.index(), |_, _| false)
                .map_err(db_err)?;
        }
        tx.commit().map_err(db_err)
    }
}

/// Everything the state machine persists after applying entries.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(bound = "")]
struct StoredState {
    last_applied: Option<LogIdOf<TypeConfig>>,
    last_membership: StoredMembershipOf<TypeConfig>,
    /// JSON inside the postcard encoding; see the `codec` module.
    #[serde(with = "crate::codec::json_bytes")]
    cluster: cluster::ClusterState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(bound = "")]
struct StoredSnapshot {
    meta: SnapshotMetaOf<TypeConfig>,
    data: Vec<u8>,
}

/// Applies committed commands to [`cluster::ClusterState`] and publishes each new state.
#[derive(Clone)]
pub struct StateMachine {
    db: Arc<Db>,
    state: Arc<Mutex<StoredState>>,
    published: Arc<watch::Sender<Arc<cluster::ClusterState>>>,
}

impl StateMachine {
    /// Receives the cluster state after every applied batch, starting with the current one.
    pub fn subscribe(&self) -> watch::Receiver<Arc<cluster::ClusterState>> {
        self.published.subscribe()
    }

    fn snapshot_now(&self) -> StoredState {
        self.state.lock().expect("state lock poisoned").clone()
    }

    /// Persists `next`, then makes it the current state and publishes it.
    fn commit_state(&self, next: StoredState, snapshot: Option<&StoredSnapshot>) -> io::Result<()> {
        let mut items = vec![(STATE, encode(&next)?)];
        if let Some(snapshot) = snapshot {
            items.push((SNAPSHOT, encode(snapshot)?));
        }
        write_meta(&self.db, &items)?;
        let cluster = Arc::new(next.cluster.clone());
        *self.state.lock().expect("state lock poisoned") = next;
        self.published.send_replace(cluster);
        Ok(())
    }
}

impl RaftSnapshotBuilder<TypeConfig> for StateMachine {
    type SnapshotData = Vec<u8>;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf<TypeConfig, Vec<u8>>, io::Error> {
        let state = self.snapshot_now();
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: state.last_applied,
            last_membership: state.last_membership.clone(),
        };
        let snapshot = StoredSnapshot {
            meta: meta.clone(),
            data: encode(&state)?,
        };
        write_meta(&self.db, &[(SNAPSHOT, encode(&snapshot)?)])?;
        Ok(SnapshotOf::<TypeConfig, Vec<u8>> {
            meta,
            snapshot: snapshot.data,
        })
    }
}

impl RaftStateMachine<TypeConfig> for StateMachine {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>), io::Error> {
        let state = self.snapshot_now();
        Ok((state.last_applied, state.last_membership))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>> + Unpin + OptionalSend,
    {
        let mut batch = Vec::new();
        while let Some(item) = entries.try_next().await? {
            batch.push(item);
        }
        if batch.is_empty() {
            return Ok(());
        }

        let mut next = self.snapshot_now();
        let mut replies = Vec::with_capacity(batch.len());
        for (entry, responder) in batch {
            next.last_applied = Some(entry.log_id);
            let rejected = match entry.payload {
                EntryPayload::Blank => None,
                EntryPayload::Normal(request) => {
                    next.cluster.apply(request.0).err().map(|e| e.to_string())
                }
                EntryPayload::Membership(membership) => {
                    next.last_membership =
                        StoredMembershipOf::<TypeConfig>::new(Some(entry.log_id), membership);
                    None
                }
            };
            replies.push((responder, Response { rejected }));
        }

        // Respond only once the new state is durable.
        self.commit_state(next, None)?;
        for (responder, response) in replies {
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        let state: StoredState = decode(&snapshot)?;
        let stored = StoredSnapshot {
            meta: meta.clone(),
            data: snapshot,
        };
        // State and snapshot are replaced in one transaction: a crash keeps either both old
        // or both new.
        self.commit_state(state, Some(&stored))
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<TypeConfig, Self::SnapshotData>>, io::Error> {
        let stored: Option<StoredSnapshot> = read_meta(&self.db, SNAPSHOT)?;
        Ok(stored.map(|s| SnapshotOf::<TypeConfig, Vec<u8>> {
            meta: s.meta,
            snapshot: s.data,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set_meta<T: Serialize>(path: &Path, key: &str, value: &T) {
        let db = Database::create(path).unwrap();
        write_meta(&db, &[(key, encode(value).unwrap())]).unwrap();
    }

    fn open_error(path: &Path) -> String {
        match open(path, 1) {
            Ok(_) => panic!("{} opened", path.display()),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn new_files_record_the_format_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft.redb");
        drop(open(&path, 1).unwrap());
        let db = Database::create(&path).unwrap();
        assert_eq!(read_meta::<u32>(&db, FORMAT).unwrap(), Some(STORAGE_FORMAT));
        drop(db);
        drop(open(&path, 1).unwrap());
    }

    #[test]
    fn files_from_newer_releases_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft.redb");
        drop(open(&path, 1).unwrap());
        set_meta(&path, FORMAT, &(STORAGE_FORMAT + 1));
        assert!(open_error(&path).contains("from a newer pg_synod"));
    }

    #[test]
    fn unversioned_files_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft.redb");
        {
            let db = Database::create(&path).unwrap();
            let tx = db.begin_write().unwrap();
            tx.open_table(META).unwrap();
            tx.commit().unwrap();
            write_meta(&db, &[(NODE_ID, encode(&1u64).unwrap())]).unwrap();
        }
        assert!(open_error(&path).contains("pre-release"));
    }
}
