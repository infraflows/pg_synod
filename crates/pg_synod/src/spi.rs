//! SQL run by the pg_synod worker. Every call runs in its own transaction; an error is logged
//! and reported as `None` instead of ending the worker.

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{RefUnwindSafe, UnwindSafe};

use cluster::{Lsn, ManagedConf, Term, TimelineId};
use pgrx::bgworkers::BackgroundWorker;
use pgrx::pg_sys::panic::CaughtError;
use pgrx::prelude::*;

/// Settings pg_synod manages through managed.conf; the last three only with logical slot
/// failover.
const MANAGED_SETTINGS: [&str; 6] = [
    "primary_conninfo",
    "primary_slot_name",
    "synchronous_standby_names",
    "sync_replication_slots",
    "hot_standby_feedback",
    "synchronized_standby_slots",
];

fn caught_message(e: &CaughtError) -> String {
    match e {
        CaughtError::PostgresError(r) | CaughtError::ErrorReport(r) => r.message().to_owned(),
        CaughtError::RustPanic { ereport, .. } => ereport.message().to_owned(),
    }
}

/// Runs `f` in a transaction; on error rolls back, logs and returns `None`.
fn guarded<R>(what: &str, f: impl FnOnce() -> R + UnwindSafe + RefUnwindSafe) -> Option<R> {
    PgTryBuilder::new(|| Some(BackgroundWorker::transaction(f)))
        .catch_others(|e| {
            // SAFETY: we are on the worker's main thread and the failed transaction, if any,
            // is still open; aborting it is always allowed.
            unsafe { pg_sys::AbortCurrentTransaction() };
            warning!("pg_synod: {what} failed: {}", caught_message(&e));
            None
        })
        .execute()
}

/// Runs a single-row query on the read-only SPI path.
///
/// `Spi::get_one` and `Spi::run` take the writable path, which assigns a transaction id: that
/// fails during recovery, and on a primary it would make every worker cycle commit and wait
/// for synchronous standbys. Nothing the worker runs needs a transaction id, not even the
/// server functions with side effects (`pg_promote`, slot management, logical messages).
pub(crate) fn select_one<T: pgrx::FromDatum + pgrx::IntoDatum>(query: &str) -> Option<T> {
    Spi::connect(|client| client.select(query, Some(1), &[])?.first().get_one::<T>())
        .unwrap_or_else(|e| error!("{query}: {e}"))
}

fn setting(name: &str) -> String {
    select_one::<String>(&format!("SELECT current_setting('{name}')")).unwrap_or_default()
}

/// What the controller needs to know that only SQL can tell.
pub struct SpiObservation {
    pub managed: ManagedConf,
    /// Primary only: flush LSN per standby application_name.
    pub replication: BTreeMap<String, Lsn>,
    /// Primary only: replay LSN per standby application_name.
    pub replay: BTreeMap<String, Lsn>,
    /// Standby only, PostgreSQL 17+: failover logical slots that are not synchronized.
    pub stale_logical_slots: BTreeSet<String>,
    /// Settings that take effect only once the server restarts.
    pub pending_restart: Vec<String>,
    /// restart_lsn of the physical slots kept for external consumers.
    pub slot_positions: BTreeMap<String, Lsn>,
    /// pg_stat_archiver.failed_count.
    pub archive_failed_count: u64,
    /// Primary on PostgreSQL 15 only: the timeline of the latest checkpoint in pg_control,
    /// which that version's pg_rewind takes for the timeline of its source.
    pub checkpoint_timeline: Option<TimelineId>,
}

/// Whether this server's pg_rewind takes a source's timeline from its latest checkpoint alone
/// (PostgreSQL 16 also looks at the minimum recovery point, which a promotion moves at once).
const REWIND_READS_CHECKPOINT_TIMELINE: bool = pg_sys::PG_VERSION_NUM < 160_000;

pub fn observe(primary: bool) -> Option<SpiObservation> {
    guarded("observing the server", move || {
        let optional = |v: String| (!v.is_empty()).then_some(v);
        let on = |name: &str| setting(name) == "on";
        // Older servers do not know the slot synchronization settings; never managed there.
        let slots = crate::guc::SERVER_SYNCS_SLOTS;
        let managed = ManagedConf {
            primary_conninfo: optional(setting("primary_conninfo")),
            primary_slot_name: optional(setting("primary_slot_name")),
            synchronous_standby_names: setting("synchronous_standby_names"),
            sync_replication_slots: slots.then(|| on("sync_replication_slots")),
            hot_standby_feedback: slots.then(|| on("hot_standby_feedback")),
            synchronized_standby_slots: slots.then(|| setting("synchronized_standby_slots")),
            // Cluster settings are compared on disk only.
            settings: BTreeMap::new(),
        };
        let mut replication = BTreeMap::new();
        let mut replay = BTreeMap::new();
        if primary {
            Spi::connect(|client| {
                let rows = client.select(
                    "SELECT application_name::text, flush_lsn::text, replay_lsn::text \
                     FROM pg_stat_replication WHERE flush_lsn IS NOT NULL",
                    None,
                    &[],
                )?;
                for row in rows {
                    if let (Some(name), Some(lsn)) = (row.get::<String>(1)?, row.get::<String>(2)?)
                        && let Ok(lsn) = lsn.parse()
                    {
                        if let Some(Ok(replayed)) = row.get::<String>(3)?.map(|l| l.parse()) {
                            replay.insert(name.clone(), replayed);
                        }
                        replication.insert(name, lsn);
                    }
                }
                Ok::<_, pgrx::spi::Error>(())
            })
            .unwrap_or_else(|e| warning!("pg_synod: reading pg_stat_replication: {e}"));
        }
        let mut stale_logical_slots = BTreeSet::new();
        if !primary && slots {
            Spi::connect(|client| {
                let rows = client.select(
                    "SELECT slot_name::text FROM pg_replication_slots \
                     WHERE slot_type = 'logical' AND failover AND NOT synced",
                    None,
                    &[],
                )?;
                for row in rows {
                    if let Some(name) = row.get::<String>(1)? {
                        stale_logical_slots.insert(name);
                    }
                }
                Ok::<_, pgrx::spi::Error>(())
            })
            .unwrap_or_else(|e| warning!("pg_synod: reading pg_replication_slots: {e}"));
        }
        let mut pending_restart = Vec::new();
        Spi::connect(|client| {
            let rows = client.select(
                // A recovery target only mattered to the recovery of a restored backup.
                "SELECT name::text FROM pg_settings WHERE pending_restart \
                 AND name NOT LIKE 'recovery\\_target%' ORDER BY name",
                None,
                &[],
            )?;
            for row in rows {
                if let Some(name) = row.get::<String>(1)? {
                    pending_restart.push(name);
                }
            }
            Ok::<_, pgrx::spi::Error>(())
        })
        .unwrap_or_else(|e| warning!("pg_synod: reading pg_settings: {e}"));
        let mut slot_positions = BTreeMap::new();
        Spi::connect(|client| {
            let rows = client.select(
                "SELECT slot_name::text, restart_lsn::text FROM pg_replication_slots \
                 WHERE slot_type = 'physical' AND restart_lsn IS NOT NULL \
                 AND (slot_name LIKE 'synod\\_ext\\_%' OR slot_name = 'synod_archive')",
                None,
                &[],
            )?;
            for row in rows {
                if let (Some(name), Some(lsn)) = (row.get::<String>(1)?, row.get::<String>(2)?)
                    && let Ok(lsn) = lsn.parse()
                {
                    slot_positions.insert(name, lsn);
                }
            }
            Ok::<_, pgrx::spi::Error>(())
        })
        .unwrap_or_else(|e| warning!("pg_synod: reading external and archive slots: {e}"));
        let archive_failed_count =
            select_one::<i64>("SELECT failed_count FROM pg_stat_archiver").unwrap_or(0);
        let checkpoint_timeline = (primary && REWIND_READS_CHECKPOINT_TIMELINE)
            .then(|| select_one::<i32>("SELECT timeline_id FROM pg_control_checkpoint()"))
            .flatten()
            .and_then(|tli| u32::try_from(tli).ok())
            .map(TimelineId);
        SpiObservation {
            archive_failed_count: u64::try_from(archive_failed_count).unwrap_or(0),
            checkpoint_timeline,
            managed,
            replication,
            replay,
            stale_logical_slots,
            pending_restart,
            slot_positions,
        }
    })
}

/// Version of the extension's SQL objects in this database, if it is created here.
pub fn extension_version() -> Option<String> {
    guarded("reading the extension version", || {
        select_one::<String>("SELECT extversion::text FROM pg_extension WHERE extname = 'pg_synod'")
    })
    .flatten()
}

/// Explains why managed.conf does not take effect: other files that set the managed settings,
/// or managed.conf not being included at all.
pub fn managed_conf_problem() -> Option<String> {
    guarded("checking pg_file_settings", || {
        let included = select_one::<i64>(
            "SELECT count(*) FROM pg_file_settings WHERE sourcefile LIKE '%/pg_synod/managed.conf'",
        )
        .unwrap_or(0);
        if included == 0 {
            return Some(
                "postgresql.conf must contain include_if_exists = 'pg_synod/managed.conf'".into(),
            );
        }
        let names = MANAGED_SETTINGS.map(|n| format!("'{n}'")).join(", ");
        let overrides = Spi::connect(|client| {
            let rows = client.select(
                &format!(
                    "SELECT format('%s in %s', name, sourcefile) FROM pg_file_settings \
                     WHERE name IN ({names}) AND applied \
                     AND sourcefile NOT LIKE '%/pg_synod/managed.conf'"
                ),
                None,
                &[],
            )?;
            let mut found = Vec::new();
            for row in rows {
                found.extend(row.get::<String>(1)?);
            }
            Ok::<_, pgrx::spi::Error>(found)
        })
        .unwrap_or_default();
        (!overrides.is_empty()).then(|| {
            format!(
                "these settings override pg_synod/managed.conf: {}",
                overrides.join("; ")
            )
        })
    })
    .flatten()
}

/// `pg_promote(wait => true)`; returns whether the promotion completed.
pub fn promote() -> bool {
    guarded("promoting", || {
        select_one::<bool>("SELECT pg_promote(true, 60)")
    })
    .flatten()
    .unwrap_or(false)
}

/// Asks the checkpointer for an immediate checkpoint and returns at once; a checkpoint already
/// under way, such as the spread one a promotion starts, then finishes without delay.
pub fn request_checkpoint() {
    let flags = pg_sys::CHECKPOINT_IMMEDIATE | pg_sys::CHECKPOINT_FORCE;
    // SAFETY: only signals the checkpointer; any backend may call it, in or out of a
    // transaction. Without CHECKPOINT_WAIT it does not wait for the checkpoint.
    unsafe { pg_sys::RequestCheckpoint(flags as std::ffi::c_int) };
}

/// Writes a non-transactional logical message marking the start of `term` in the WAL.
pub fn emit_term_marker(term: Term) -> bool {
    guarded("writing the term marker", move || {
        select_one::<String>(&format!(
            "SELECT pg_logical_emit_message(false, 'pg_synod', 'term={term}')::text"
        ))
    })
    .is_some()
}

/// How long a `synod_` physical slot that no member wants is kept while unused. `synod clone`
/// creates the slot of a member it copies before that member joins, so that the primary keeps
/// the WAL the copy needs; a member that was removed, or a demoted primary's slots, also wait
/// this long.
const UNWANTED_SLOT_GRACE: std::time::Duration = std::time::Duration::from_secs(3600);

thread_local! {
    /// When each unused, unwanted `synod_` slot was first seen; see [`UNWANTED_SLOT_GRACE`].
    static UNWANTED_SINCE: std::cell::RefCell<BTreeMap<String, std::time::Instant>> =
        const { std::cell::RefCell::new(BTreeMap::new()) };
}

/// Makes the `synod_` physical slots `wanted`: creates missing ones and drops the others once
/// they have been unused for [`UNWANTED_SLOT_GRACE`] (at once if they lost their WAL).
pub fn reconcile_slots(wanted: &BTreeSet<String>) {
    let wanted = wanted.clone();
    guarded("reconciling replication slots", move || {
        let mut existing = Spi::connect(|client| {
            let rows = client.select(
                "SELECT slot_name::text, active, coalesce(wal_status = 'lost', false) \
                 FROM pg_replication_slots \
                 WHERE slot_type = 'physical' AND slot_name LIKE 'synod\\_%'",
                None,
                &[],
            )?;
            let mut slots = BTreeMap::new();
            for row in rows {
                if let (Some(name), Some(active), Some(lost)) = (
                    row.get::<String>(1)?,
                    row.get::<bool>(2)?,
                    row.get::<bool>(3)?,
                ) {
                    slots.insert(name, (active, lost));
                }
            }
            Ok::<_, pgrx::spi::Error>(slots)
        })
        .unwrap_or_default();
        // A slot that lost its WAL (max_slot_wal_keep_size) can never serve its standby again:
        // replace it, and the standby, once copied afresh, streams from the new one.
        let lost: Vec<String> = existing
            .iter()
            .filter(|(name, (active, lost))| *lost && !*active && wanted.contains(*name))
            .map(|(name, _)| name.clone())
            .collect();
        for name in lost {
            log!("pg_synod: replication slot {name} lost its WAL; creating it again");
            select_one::<String>(&format!("SELECT pg_drop_replication_slot('{name}')::text"));
            existing.remove(&name);
        }
        // Slot names come from validated member names: [a-z0-9_] only.
        for name in wanted.iter().filter(|n| !existing.contains_key(*n)) {
            log!("pg_synod: creating replication slot {name}");
            select_one::<String>(&format!(
                "SELECT slot_name::text FROM pg_create_physical_replication_slot('{name}', true)"
            ));
        }
        let now = std::time::Instant::now();
        let unused: BTreeMap<&String, bool> = existing
            .iter()
            .filter(|(name, (active, _))| !wanted.contains(*name) && !*active)
            .map(|(name, (_, lost))| (name, *lost))
            .collect();
        let expired: Vec<String> = UNWANTED_SINCE.with(|since| {
            let mut since = since.borrow_mut();
            since.retain(|name, _| unused.contains_key(name));
            unused
                .iter()
                .filter(|(name, lost)| {
                    let first_seen = *since.entry((**name).clone()).or_insert_with(|| {
                        if !**lost {
                            log!(
                                "pg_synod: replication slot {name} belongs to no member; keeping it for {} minutes in case its member is joining",
                                UNWANTED_SLOT_GRACE.as_secs() / 60
                            );
                        }
                        now
                    });
                    **lost || now.duration_since(first_seen) >= UNWANTED_SLOT_GRACE
                })
                .map(|(name, _)| (*name).clone())
                .collect()
        });
        for name in expired {
            log!("pg_synod: dropping replication slot {name}");
            select_one::<String>(&format!("SELECT pg_drop_replication_slot('{name}')::text"));
            UNWANTED_SINCE.with(|since| since.borrow_mut().remove(&name));
        }
    });
}

/// Moves physical slots forward, never past what this server flushed or replayed (the
/// server clamps the target).
pub fn advance_slots(targets: &BTreeMap<String, Lsn>) {
    for (name, lsn) in targets {
        // Slot names are synod_archive, or synod_ext_ and a validated name: [a-z0-9_] only.
        let sql =
            format!("SELECT end_lsn::text FROM pg_replication_slot_advance('{name}', '{lsn}')");
        guarded("advancing a replication slot", move || {
            select_one::<String>(&sql)
        });
    }
}

/// Drops logical slots; an active one fails, is logged and is tried again next cycle.
pub fn drop_logical_slots(slots: &BTreeSet<String>) {
    for name in slots {
        let name = name.clone();
        guarded("dropping a logical replication slot", move || {
            log!(
                "pg_synod: dropping logical replication slot {name}, left from when this node was the primary"
            );
            let literal = format!("'{}'", name.replace('\'', "''"));
            select_one::<String>(&format!("SELECT pg_drop_replication_slot({literal})::text"));
        });
    }
}

/// Terminates every client session; returns how many were signalled.
pub fn terminate_clients() -> i64 {
    guarded("terminating client sessions", || {
        select_one::<i64>(
            "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
             WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()",
        )
    })
    .flatten()
    .unwrap_or(0)
}
