//! Writes `$PGDATA/pg_synod/managed.conf`, included from postgresql.conf with
//! `include_if_exists = 'pg_synod/managed.conf'`.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use cluster::ManagedConf;

const DIR: &str = "pg_synod";
const FILE: &str = "managed.conf";

/// Location of managed.conf under `data_dir`.
pub fn path(data_dir: &Path) -> PathBuf {
    data_dir.join(DIR).join(FILE)
}

/// The current contents of managed.conf; `None` if it is missing or not in the expected form.
pub fn read(data_dir: &Path) -> Option<ManagedConf> {
    ManagedConf::parse_file(&fs::read_to_string(path(data_dir)).ok()?)
}

/// Atomically replaces managed.conf with `conf` if its content differs.
///
/// Writes a temporary file, fsyncs it, renames it over the old file and fsyncs the directory,
/// so a crash leaves either the old or the new file, never a torn one. Returns whether the
/// file changed; the caller reloads the configuration only then.
pub fn write(data_dir: &Path, conf: &ManagedConf) -> io::Result<bool> {
    let dir = data_dir.join(DIR);
    let target = dir.join(FILE);
    let content = conf.render_file();
    if fs::read_to_string(&target).is_ok_and(|old| old == content) {
        return Ok(false);
    }

    fs::create_dir_all(&dir)?;
    let tmp = dir.join(format!("{FILE}.tmp"));
    {
        let mut file = File::create(&tmp)?;
        file.write_all(content.as_bytes())?;
        file.sync_all()?;
    }
    fs::rename(&tmp, &target)?;
    File::open(&dir)?.sync_all()?;
    Ok(true)
}
