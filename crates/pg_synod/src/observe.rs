//! Observation of the local PostgreSQL server.
//!
//! Everything here reads shared state directly through `pg_sys`; no database connection or
//! transaction is needed, so it works on primaries and hot standbys alike.

use cluster::{Lsn, TimelineId, WalPosition};
use pgrx::pg_sys;

/// One observation of the local server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Observation {
    pub in_recovery: bool,
    /// End of persisted WAL. On a standby the timeline is the timeline of the last flushed
    /// record (received_tli), as required by the election rules.
    pub position: WalPosition,
    pub replay_lsn: Lsn,
    pub wal_receiver_streaming: bool,
}

pub fn observe() -> Observation {
    // SAFETY: these functions only read shared memory and are safe to call from any backend
    // or background worker attached to shared memory.
    unsafe {
        let in_recovery = pg_sys::RecoveryInProgress();
        let mut replay_tli: pg_sys::TimeLineID = 0;
        let replay = pg_sys::GetXLogReplayRecPtr(&mut replay_tli);

        if !in_recovery {
            // A primary has nothing to replay: everything it flushed is applied.
            let mut insert_tli: pg_sys::TimeLineID = 0;
            let flushed = pg_sys::GetFlushRecPtr(&mut insert_tli);
            return Observation {
                in_recovery,
                position: position(insert_tli, flushed),
                replay_lsn: Lsn(flushed),
                wal_receiver_streaming: false,
            };
        }

        let mut receive_tli: pg_sys::TimeLineID = 0;
        let received = pg_sys::GetWalRcvFlushRecPtr(std::ptr::null_mut(), &mut receive_tli);
        // WAL restored from pg_wal or an archive never passes through the wal_receiver, so
        // take whichever source reaches further.
        let position = if received >= replay && receive_tli != 0 {
            position(receive_tli, received)
        } else {
            position(replay_tli, replay)
        };
        Observation {
            in_recovery,
            position,
            replay_lsn: Lsn(replay),
            wal_receiver_streaming: wal_receiver_streaming(),
        }
    }
}

fn position(tli: pg_sys::TimeLineID, lsn: pg_sys::XLogRecPtr) -> WalPosition {
    WalPosition {
        timeline: TimelineId(tli),
        lsn: Lsn(lsn),
    }
}

/// Whether the wal_receiver is currently streaming.
///
/// Reads `walRcvState` without taking the wal_receiver spinlock (a macro unavailable through
/// FFI). The read of a single enum field is atomic in practice; a stale value only delays the
/// controller by one cycle.
unsafe fn wal_receiver_streaming() -> bool {
    // SAFETY: WalRcv points into shared memory set up by the postmaster before any backend or
    // background worker starts; it is never freed.
    unsafe {
        let walrcv = pg_sys::WalRcv;
        !walrcv.is_null()
            && std::ptr::read_volatile(&(*walrcv).walRcvState)
                == pg_sys::WalRcvState::WALRCV_STREAMING
    }
}
