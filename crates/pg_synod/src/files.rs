//! Files pg_synod keeps in the data directory, and safe boot.
//!
//! - `pg_synod/member`: written once the node belongs to a cluster. Its presence makes every
//!   later start a standby start (safe boot): a former primary must not accept writes again
//!   until the cluster elects it.
//! - `pg_synod/needs_rewind`: written before shutting down a node whose WAL diverged from the
//!   primary; holds the conninfo of the rewind source. `synod preflight` acts on it.
//! - `pg_synod/needs_reclone`: written before shutting down a standby that could not stream
//!   for too long; holds the conninfo to copy the data directory from afresh.
//! - `pg_wal/<timeline>.history`: read to learn the chain of timelines leading to this one.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use cluster::{Lsn, TimelineId, TimelineSwitch};
use pgrx::pg_sys;

const MEMBER: &str = "pg_synod/member";
const NEEDS_REWIND: &str = "pg_synod/needs_rewind";
const NEEDS_RECLONE: &str = "pg_synod/needs_reclone";
const RESTARTED_FOR: &str = "pg_synod/restarted_for";

pub fn data_dir() -> PathBuf {
    // SAFETY: DataDir is set by the postmaster before shared libraries are loaded and never
    // changes afterwards.
    let dir = unsafe { std::ffi::CStr::from_ptr(pg_sys::DataDir) };
    PathBuf::from(dir.to_string_lossy().into_owned())
}

/// Called from `_PG_init`: a cluster member always starts as a standby. Returns whether a
/// `standby.signal` was created.
pub fn safe_boot(data_dir: &Path) -> io::Result<bool> {
    let signal = data_dir.join("standby.signal");
    if !data_dir.join(MEMBER).exists() || signal.exists() {
        return Ok(false);
    }
    fs::File::create(&signal)?.sync_all()?;
    Ok(true)
}

/// Records that this node belongs to a cluster, which turns on safe boot.
pub fn mark_member(data_dir: &Path) -> io::Result<()> {
    let marker = data_dir.join(MEMBER);
    if marker.exists() {
        return Ok(());
    }
    fs::create_dir_all(data_dir.join("pg_synod"))?;
    fs::File::create(&marker)?.sync_all()
}

pub fn request_rewind(data_dir: &Path, source_conninfo: &str) -> io::Result<()> {
    write_marker(&data_dir.join(NEEDS_REWIND), source_conninfo)
}

pub fn request_reclone(data_dir: &Path, source_conninfo: &str) -> io::Result<()> {
    write_marker(&data_dir.join(NEEDS_RECLONE), source_conninfo)
}

/// Records that this node shuts down for rolling restart `id`; read back once it runs again.
pub fn mark_restart(data_dir: &Path, id: u64) -> io::Result<()> {
    write_marker(&data_dir.join(RESTARTED_FOR), &id.to_string())
}

/// The rolling restart this node last shut down for, if recorded.
pub fn restarted_for(data_dir: &Path) -> Option<u64> {
    fs::read_to_string(data_dir.join(RESTARTED_FOR))
        .ok()?
        .trim()
        .parse()
        .ok()
}

pub fn clear_restart_mark(data_dir: &Path) -> io::Result<()> {
    match fs::remove_file(data_dir.join(RESTARTED_FOR)) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

fn write_marker(path: &Path, source_conninfo: &str) -> io::Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    fs::write(path, source_conninfo)?;
    fs::File::open(path)?.sync_all()
}

/// The timeline switches leading to `timeline`, from its history file, oldest first; empty
/// on a timeline without one.
pub fn timeline_history(data_dir: &Path, timeline: TimelineId) -> Vec<TimelineSwitch> {
    if timeline.0 <= 1 {
        return Vec::new();
    }
    let path = data_dir
        .join("pg_wal")
        .join(format!("{:08X}.history", timeline.0));
    fs::read_to_string(path)
        .map(|text| parse_history(&text, timeline))
        .unwrap_or_default()
}

/// Parses a timeline history file, one `parentTLI <tab> switchpoint <tab> reason` line per
/// ancestor. Each line ends its timeline at the switch point; the next timeline is the next
/// line's parent, or `timeline` itself for the last line.
pub fn parse_history(text: &str, timeline: TimelineId) -> Vec<TimelineSwitch> {
    let entries: Vec<(TimelineId, Lsn)> = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let parent = fields.next()?.parse().ok()?;
            let at = fields.next()?.parse().ok()?;
            Some((TimelineId(parent), at))
        })
        .collect();
    entries
        .iter()
        .enumerate()
        .map(|(i, &(from, at))| TimelineSwitch {
            from,
            to: entries.get(i + 1).map_or(timeline, |next| next.0),
            at,
        })
        .collect()
}
