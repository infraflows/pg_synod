//! `synod.*` settings.

use std::ffi::CString;

use pgrx::{GucContext, GucFlags, GucRegistry, GucSetting, PostgresGucEnum};

/// What a read on a standby waits for before it takes its snapshot.
#[derive(PostgresGucEnum, Clone, Copy, PartialEq, Eq, Debug)]
pub enum ReadConsistency {
    /// Nothing: the standby serves whatever it has replayed.
    #[name = c"eventual"]
    Eventual,
    /// Every transaction the primary acknowledged before the statement started.
    #[name = c"before"]
    Before,
}

/// Whether logical slots created with failover = true survive a failover (PostgreSQL 17+).
pub static FAILOVER_SLOTS: GucSetting<bool> = GucSetting::<bool>::new(false);

/// Replay lag of the sync quorum, in kB, above which writers are slowed down; 0 is off.
pub static FLOW_CONTROL_LAG_KB: GucSetting<i32> = GucSetting::<i32>::new(0);

/// Delay per committing write transaction at twice synod.flow_control_lag, in milliseconds.
pub static FLOW_CONTROL_MAX_DELAY_MS: GucSetting<i32> = GucSetting::<i32>::new(100);

/// Whether a standby that cannot stream for synod.reclone_after copies its data afresh.
pub static AUTO_RECLONE: GucSetting<bool> = GucSetting::<bool>::new(true);

/// How long WAL may wait for the archiver without progress before it counts as stalled, in
/// milliseconds.
pub static ARCHIVE_STALL_TIMEOUT_MS: GucSetting<i32> = GucSetting::<i32>::new(300_000);

/// Shell command that restores a backup into `%p` when a standby is copied afresh; read by
/// `synod preflight`, registered so the server accepts it.
pub static CLONE_COMMAND: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

/// How long a standby may fail to stream before it is copied afresh, in milliseconds.
pub static RECLONE_AFTER_MS: GucSetting<i32> = GucSetting::<i32>::new(300_000);

/// Read consistency of statements on a standby.
pub static READ_CONSISTENCY: GucSetting<ReadConsistency> =
    GucSetting::<ReadConsistency>::new(ReadConsistency::Eventual);

/// How long a read may wait for its consistency before it fails, in milliseconds.
pub static READ_WAIT_TIMEOUT_MS: GucSetting<i32> = GucSetting::<i32>::new(10_000);

/// Database the pg_synod worker connects to for its SQL.
pub static DATABASE: GucSetting<Option<CString>> =
    GucSetting::<Option<CString>>::new(Some(c"postgres"));

/// Raft node id of this member; 0 leaves group communication off.
pub static NODE_ID: GucSetting<i32> = GucSetting::<i32>::new(0);

/// Member name of this node; also its application_name and replication slot suffix.
pub static NODE_NAME: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

/// Cluster identifier shared by every member.
pub static GROUP_NAME: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

/// Address the group communication (Raft/gRPC) server listens on, e.g. `10.0.0.1:7432`.
pub static LOCAL_ADDRESS: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

/// conninfo other members use to replicate from this node, without application_name.
pub static REPLICATION_CONNINFO: GucSetting<Option<CString>> =
    GucSetting::<Option<CString>>::new(None);

/// Comma-separated group communication addresses used to find the cluster.
pub static SEEDS: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

/// Zone (data center, availability zone) of this node, recorded when it joins.
pub static ZONE: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

/// Script run when this node starts, changes role or stops; see the `callback` module.
pub static CALLBACK: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

/// How long a callback may run before it is killed, in milliseconds.
pub static CALLBACK_TIMEOUT_MS: GucSetting<i32> = GucSetting::<i32>::new(30_000);

/// Address of the HTTP health endpoints, e.g. `0.0.0.0:8008`; empty serves none.
pub static HTTP_ADDRESS: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

/// PEM certificate and key for serving the HTTP endpoints over HTTPS; both or neither.
pub static HTTP_CERT_FILE: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
pub static HTTP_KEY_FILE: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

/// Client addresses and CIDR blocks allowed to use the HTTP endpoints; empty allows all.
pub static HTTP_ALLOW: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

/// PEM files for mutual TLS between members; all three or none (plaintext).
pub static TLS_CA_FILE: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
pub static TLS_CERT_FILE: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
pub static TLS_KEY_FILE: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

/// File holding the cluster secret every group communication call must prove; empty for none.
pub static AUTH_SECRET_FILE: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

/// Whether group communication may listen off loopback without TLS or a cluster secret.
pub static ALLOW_INSECURE: GucSetting<bool> = GucSetting::<bool>::new(false);

/// Interval between two worker cycles, in milliseconds.
pub static TICK_INTERVAL_MS: GucSetting<i32> = GucSetting::<i32>::new(500);

/// Primary lease duration, in milliseconds.
pub static LEASE_TIME_MS: GucSetting<i32> = GucSetting::<i32>::new(3_000);

/// How long the primary may be silent before a failover starts, in milliseconds.
pub static FAILOVER_TIMEOUT_MS: GucSetting<i32> = GucSetting::<i32>::new(5_000);

/// Election weight of this node; higher is preferred.
pub static MEMBER_WEIGHT: GucSetting<i32> = GucSetting::<i32>::new(50);

/// Defines every `synod.*` setting. Called once from `_PG_init`.
pub fn register() {
    GucRegistry::define_string_guc(
        c"synod.database",
        c"Database the pg_synod worker connects to.",
        c"The worker only reads settings and statistics and calls server functions there.",
        &DATABASE,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"synod.node_id",
        c"Raft node id of this member; 0 leaves group communication off.",
        c"Must be unique in the cluster and never reused, even after the member is removed.",
        &NODE_ID,
        0,
        i32::MAX,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"synod.replication_conninfo",
        c"conninfo other members use to replicate from this node.",
        c"Without application_name, e.g. host=10.0.0.1 port=5432 user=replicator.",
        &REPLICATION_CONNINFO,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"synod.node_name",
        c"Member name of this node.",
        c"Also used as application_name and replication slot suffix; must match [a-z][a-z0-9_]{0,49}.",
        &NODE_NAME,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"synod.group_name",
        c"Cluster identifier shared by every member.",
        c"",
        &GROUP_NAME,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"synod.local_address",
        c"Address of the group communication server on this node.",
        c"host:port the Raft/gRPC server listens on and other members connect to.",
        &LOCAL_ADDRESS,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    for (name, short, setting) in [
        (
            c"synod.tls_ca_file",
            c"CA certificate that signs every member's certificate (PEM).",
            &TLS_CA_FILE,
        ),
        (
            c"synod.tls_cert_file",
            c"This node's certificate (PEM), signed by synod.tls_ca_file.",
            &TLS_CERT_FILE,
        ),
        (
            c"synod.tls_key_file",
            c"Private key of synod.tls_cert_file (PEM).",
            &TLS_KEY_FILE,
        ),
    ] {
        GucRegistry::define_string_guc(
            name,
            short,
            c"Set all three to require mutual TLS between members; leave all unset for plaintext. Relative paths are taken from the data directory.",
            setting,
            GucContext::Postmaster,
            GucFlags::default(),
        );
    }
    GucRegistry::define_string_guc(
        c"synod.auth_secret_file",
        c"File with the cluster secret that every group communication call must prove.",
        c"One secret of at least 16 bytes per line, the same on every member and for synod; calls are signed with the first and accepted with any, so a secret can be rotated by reloading. The file must not be readable by others (at most 0640). Relative paths are taken from the data directory.",
        &AUTH_SECRET_FILE,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"synod.allow_insecure",
        c"Lets group communication listen off loopback without mutual TLS or a cluster secret.",
        c"Without either, anyone who can reach synod.local_address can take over the cluster, so pg_synod refuses to start group communication there unless this is on.",
        &ALLOW_INSECURE,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"synod.zone",
        c"Zone (data center, availability zone) of this node, recorded when it joins.",
        c"Letters, digits, '_', '-' and '.'. Change it later with synod.set_zone(). See synod.set_zone_priority().",
        &ZONE,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"synod.callback",
        c"Script run when this node starts, changes role or stops, e.g. to move a virtual IP.",
        c"Called like Patroni's callbacks: <script> on_start|on_role_change|on_stop primary|replica|demoted <cluster>, with SYNOD_* variables in the environment. Output goes to pg_synod/callback.log.",
        &CALLBACK,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"synod.callback_timeout",
        c"How long synod.callback may run before it is killed.",
        c"The worker waits this long at most for the callback when this node is fenced or stops.",
        &CALLBACK_TIMEOUT_MS,
        1_000,
        600_000,
        GucContext::Sighup,
        GucFlags::UNIT_MS,
    );
    GucRegistry::define_string_guc(
        c"synod.http_address",
        c"Address of the HTTP health endpoints for load balancers, e.g. 0.0.0.0:8008.",
        c"Serves /primary, /replica, /read-only, /sync, /async, /health, /status and /metrics, named as Patroni's. Empty serves none. Without authentication: limit it with synod.http_allow, and use synod.http_cert_file for HTTPS.",
        &HTTP_ADDRESS,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    for (name, short, setting) in [
        (
            c"synod.http_cert_file",
            c"Certificate chain (PEM) for serving the HTTP endpoints over HTTPS.",
            &HTTP_CERT_FILE,
        ),
        (
            c"synod.http_key_file",
            c"Private key (PEM) of synod.http_cert_file.",
            &HTTP_KEY_FILE,
        ),
    ] {
        GucRegistry::define_string_guc(
            name,
            short,
            c"Set both to serve HTTPS; leave both unset for plain HTTP. Clients are not asked for certificates. Relative paths are taken from the data directory.",
            setting,
            GucContext::Postmaster,
            GucFlags::default(),
        );
    }
    GucRegistry::define_string_guc(
        c"synod.http_allow",
        c"Client addresses allowed to use the HTTP endpoints, e.g. 10.0.0.0/8, 192.168.1.5.",
        c"IP addresses and CIDR blocks separated by commas or spaces. Connections from other addresses are closed without an answer. Empty allows everyone.",
        &HTTP_ALLOW,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"synod.seeds",
        c"Comma-separated group communication addresses used to find the cluster.",
        c"",
        &SEEDS,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"synod.failover_slots",
        c"Keeps logical slots created with failover = true across failovers (PostgreSQL 17+).",
        c"Standbys that can be elected synchronize those slots (sync_replication_slots, hot_standby_feedback, dbname from synod.database), and the primary holds logical walsenders back until those standbys have the WAL (synchronized_standby_slots). Needs wal_level = logical.",
        &FAILOVER_SLOTS,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"synod.flow_control_lag",
        c"Replay lag of the sync quorum above which writers on the primary are slowed down.",
        c"The lag is the k-th smallest replay lag among connected sync standbys. 0 turns flow control off.",
        &FLOW_CONTROL_LAG_KB,
        0,
        i32::MAX,
        GucContext::Sighup,
        GucFlags::UNIT_KB,
    );
    GucRegistry::define_int_guc(
        c"synod.flow_control_max_delay",
        c"Delay each committing write transaction gets at twice synod.flow_control_lag.",
        c"Below that, the delay is proportional to how far the lag exceeds synod.flow_control_lag.",
        &FLOW_CONTROL_MAX_DELAY_MS,
        1,
        10_000,
        GucContext::Sighup,
        GucFlags::UNIT_MS,
    );
    GucRegistry::define_bool_guc(
        c"synod.auto_reclone",
        c"Copies a standby's data directory afresh when it cannot stream from the primary.",
        c"After synod.reclone_after without streaming or replaying while the cluster has a settled primary (typically the WAL it needs is gone), the standby shuts down and synod preflight copies the data from the primary, keeping this node's configuration and identity. synod preflight also falls back to this when pg_rewind fails.",
        &AUTO_RECLONE,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"synod.archive_stall_timeout",
        c"How long WAL may wait for the archiver without progress before archiving counts as stalled.",
        c"A stalled archiver is reported in synod status (as a problem), in the heartbeat and in the metrics; WAL piles up on the primary and, through the synod_archive slot, on the standbys.",
        &ARCHIVE_STALL_TIMEOUT_MS,
        1_000,
        i32::MAX,
        GucContext::Sighup,
        GucFlags::UNIT_MS,
    );
    GucRegistry::define_string_guc(
        c"synod.clone_command",
        c"Shell command that restores a backup when synod preflight copies this node afresh.",
        c"%p is the directory to restore into (also $PGDATA), %% a percent sign; for example pgbackrest --stanza=main restore --pg1-path=%p. The copy catches up from the archive through restore_command. If the command fails, synod preflight copies from the primary with pg_basebackup.",
        &CLONE_COMMAND,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"synod.reclone_after",
        c"How long a standby may make no progress before synod.auto_reclone copies it afresh.",
        c"",
        &RECLONE_AFTER_MS,
        10_000,
        i32::MAX,
        GucContext::Sighup,
        GucFlags::UNIT_MS,
    );
    GucRegistry::define_enum_guc(
        c"synod.read_consistency",
        c"What a read on a standby waits for before it takes its snapshot.",
        c"before: every transaction the primary acknowledged before the statement started, in READ COMMITTED. Under REPEATABLE READ, call synod.wait_for_primary() before the transaction instead.",
        &READ_CONSISTENCY,
        GucContext::Userset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"synod.read_wait_timeout",
        c"How long a read may wait for its consistency before it fails.",
        c"Applies to synod.read_consistency, synod.wait_for_primary() and synod.wait_for_lsn().",
        &READ_WAIT_TIMEOUT_MS,
        1,
        i32::MAX,
        GucContext::Userset,
        GucFlags::UNIT_MS,
    );
    GucRegistry::define_int_guc(
        c"synod.tick_interval",
        c"Interval between two pg_synod worker cycles.",
        c"",
        &TICK_INTERVAL_MS,
        50,
        10_000,
        GucContext::Sighup,
        GucFlags::UNIT_MS,
    );
    GucRegistry::define_int_guc(
        c"synod.lease_time",
        c"Primary lease duration.",
        c"The primary fences itself when its lease expires.",
        &LEASE_TIME_MS,
        500,
        60_000,
        GucContext::Sighup,
        GucFlags::UNIT_MS,
    );
    GucRegistry::define_int_guc(
        c"synod.failover_timeout",
        c"How long the primary may be silent before a failover starts.",
        c"Must be at least synod.lease_time plus the clock drift margin.",
        &FAILOVER_TIMEOUT_MS,
        1_000,
        600_000,
        GucContext::Sighup,
        GucFlags::UNIT_MS,
    );
    GucRegistry::define_int_guc(
        c"synod.member_weight",
        c"Election weight of this node; higher is preferred.",
        c"Only compared between candidates holding the same WAL position.",
        &MEMBER_WEIGHT,
        0,
        255,
        GucContext::Sighup,
        GucFlags::default(),
    );
}

/// Current value of `synod.node_name`, or an empty string when unset.
pub fn node_name() -> String {
    string(&NODE_NAME)
}

fn string(setting: &GucSetting<Option<CString>>) -> String {
    setting
        .get()
        .map(|s| s.to_string_lossy().trim().to_owned())
        .unwrap_or_default()
}

/// `synod.node_id`, or `None` when group communication is off.
pub fn node_id() -> Option<u64> {
    u64::try_from(NODE_ID.get()).ok().filter(|&id| id > 0)
}

pub fn database() -> String {
    match string(&DATABASE) {
        name if name.is_empty() => "postgres".into(),
        name => name,
    }
}

pub fn group_name() -> String {
    string(&GROUP_NAME)
}

/// `synod.http_address`, or `None` when it is empty or not host:port (with a warning).
pub fn http_address() -> Option<std::net::SocketAddr> {
    let text = string(&HTTP_ADDRESS);
    if text.is_empty() {
        return None;
    }
    text.parse()
        .inspect_err(|e| {
            pgrx::warning!(
                "pg_synod: synod.http_address {text:?} is not host:port ({e}); not serving HTTP"
            );
        })
        .ok()
}

/// `synod.callback`, if set; a relative path is taken from the data directory.
pub fn callback() -> Option<std::path::PathBuf> {
    let script = string(&CALLBACK);
    (!script.is_empty()).then(|| crate::files::data_dir().join(script))
}

pub fn callback_timeout() -> std::time::Duration {
    std::time::Duration::from_millis(u64::try_from(CALLBACK_TIMEOUT_MS.get()).unwrap_or(30_000))
}

pub fn local_address() -> String {
    string(&LOCAL_ADDRESS)
}

pub fn replication_conninfo() -> String {
    string(&REPLICATION_CONNINFO)
}

/// HTTPS and the client allow list for the HTTP endpoints, from synod.http_cert_file,
/// synod.http_key_file and synod.http_allow.
pub fn http_security() -> Result<consensus::HttpSecurity, String> {
    let path = |setting: &GucSetting<Option<CString>>| {
        let value = string(setting);
        (!value.is_empty()).then(|| crate::files::data_dir().join(value))
    };
    let tls = match (path(&HTTP_CERT_FILE), path(&HTTP_KEY_FILE)) {
        (None, None) => None,
        (Some(cert), Some(key)) => Some(
            consensus::HttpTls::from_files(&cert, &key)
                .map_err(|e| format!("synod.http_cert_file: {e}"))?,
        ),
        _ => {
            return Err("set both synod.http_cert_file and synod.http_key_file, or neither".into());
        }
    };
    let allow = consensus::AllowList::parse(&string(&HTTP_ALLOW))
        .map_err(|e| format!("synod.http_allow: {e}"))?;
    Ok(consensus::HttpSecurity { tls, allow })
}

/// The cluster secret from synod.auth_secret_file; `None` when it is not set.
pub fn cluster_secret() -> Result<Option<consensus::ClusterSecret>, String> {
    let file = string(&AUTH_SECRET_FILE);
    if file.is_empty() {
        return Ok(None);
    }
    consensus::ClusterSecret::from_file(&crate::files::data_dir().join(file))
        .map(Some)
        .map_err(|e| format!("synod.auth_secret_file: {e}"))
}

/// Plaintext or mutual TLS from the synod.tls_* settings, with the cluster secret from
/// synod.auth_secret_file; relative paths are taken from the data directory.
pub fn transport() -> Result<consensus::Transport, String> {
    let path = |setting: &GucSetting<Option<CString>>| {
        let value = string(setting);
        (!value.is_empty()).then(|| crate::files::data_dir().join(value))
    };
    let (ca, cert, key) = (
        path(&TLS_CA_FILE),
        path(&TLS_CERT_FILE),
        path(&TLS_KEY_FILE),
    );
    let transport =
        consensus::Transport::from_files(ca.as_deref(), cert.as_deref(), key.as_deref())
            .map_err(|e| format!("synod.tls_*: {e}"))?;
    Ok(transport.with_secret(cluster_secret()?))
}

pub fn flow_config() -> cluster::flow::FlowConfig {
    let kb = u64::try_from(FLOW_CONTROL_LAG_KB.get()).unwrap_or(0);
    let ms = u64::try_from(FLOW_CONTROL_MAX_DELAY_MS.get()).unwrap_or(100);
    cluster::flow::FlowConfig {
        max_lag: kb * 1024,
        max_delay: std::time::Duration::from_millis(ms),
    }
}

pub fn archive_stall_timeout() -> std::time::Duration {
    std::time::Duration::from_millis(
        u64::try_from(ARCHIVE_STALL_TIMEOUT_MS.get()).unwrap_or(300_000),
    )
}

pub fn reclone_after() -> Option<std::time::Duration> {
    let ms = u64::try_from(RECLONE_AFTER_MS.get()).unwrap_or(300_000);
    AUTO_RECLONE
        .get()
        .then(|| std::time::Duration::from_millis(ms))
}

/// Whether this server accepts `value` for setting `name` in a configuration file, judged as
/// at server start, so a setting that needs a restart is not mistaken for a bad one. Reports
/// why not at `elevel`: ERROR raises it, LOG writes it to the server log, DEBUG5 stays quiet.
pub fn server_accepts(name: &str, value: &str, elevel: u32) -> bool {
    let (Ok(name), Ok(value)) = (CString::new(name), CString::new(value)) else {
        return false;
    };
    let elevel = std::ffi::c_int::try_from(elevel).unwrap_or(std::ffi::c_int::MAX);
    // SAFETY: both strings outlive the call; with changeVal false nothing is changed, only
    // parsed and checked, as the postmaster does when it reads its configuration.
    unsafe {
        pgrx::pg_sys::set_config_option(
            name.as_ptr(),
            value.as_ptr(),
            pgrx::pg_sys::GucContext::PGC_POSTMASTER,
            pgrx::pg_sys::GucSource::PGC_S_FILE,
            pgrx::pg_sys::GucAction::GUC_ACTION_SET,
            false,
            elevel,
            false,
        ) != 0
    }
}

/// A core setting's current value as SHOW prints it, or "" when the server has none by that
/// name.
fn core_setting(name: &std::ffi::CStr) -> String {
    // SAFETY: the name is a valid C string; GetConfigOption returns NULL or a pointer into the
    // setting's storage, read before anything can change it.
    let value = unsafe { pgrx::pg_sys::GetConfigOption(name.as_ptr(), true, false) };
    if value.is_null() {
        return String::new();
    }
    // SAFETY: non-NULL, a NUL-terminated string owned by the GUC machinery.
    unsafe { std::ffi::CStr::from_ptr(value) }
        .to_string_lossy()
        .into_owned()
}

/// Why pg_rewind could not rewind this server's data directory, if it could not: it needs data
/// checksums or wal_log_hints. Without either, every rewind after a failover would fail and
/// fall back to copying the whole data directory again.
pub fn rewind_blocker() -> Option<&'static str> {
    if core_setting(c"data_checksums") == "on" || core_setting(c"wal_log_hints") == "on" {
        return None;
    }
    Some(
        "pg_rewind needs data checksums or wal_log_hints, and this server has neither, so a \
         member that diverged after a failover could only be copied afresh; set wal_log_hints = \
         on and restart the server (or create the data directory with initdb --data-checksums)",
    )
}

/// Whether this server can synchronize logical slots to standbys.
pub const SERVER_SYNCS_SLOTS: bool = pgrx::pg_sys::PG_VERSION_NUM >= 170_000;

/// The database slot synchronization connects to, when logical slot failover is on and the
/// server supports it.
pub fn failover_slots() -> Option<String> {
    (SERVER_SYNCS_SLOTS && FAILOVER_SLOTS.get()).then(database)
}

/// `synod.seeds` split on commas, without empty entries.
pub fn seeds() -> Vec<String> {
    string(&SEEDS)
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

/// This node as a cluster member, built from the settings.
pub fn self_member(role: cluster::Role) -> Result<cluster::Member, String> {
    let id = node_id().ok_or("synod.node_id is not set")?;
    let name = node_name();
    cluster::member::validate_name(&name).map_err(|e| e.to_string())?;
    let raft_addr = local_address();
    if raft_addr.is_empty() {
        return Err("synod.local_address is not set".into());
    }
    let weight = u8::try_from(MEMBER_WEIGHT.get()).map_err(|e| e.to_string())?;
    let zone = string(&ZONE);
    cluster::member::validate_zone(&zone)
        .map_err(|_| format!("synod.zone {zone:?} is not a zone name"))?;
    let mut member = cluster::Member::new(id, name, raft_addr, replication_conninfo())
        .with_role(role)
        .with_weight(weight);
    member.zone = zone;
    Ok(member)
}

/// Lease and failover timing from the current settings.
pub fn lease_config() -> cluster::lease::LeaseConfig {
    let ms = |v: i32| u64::try_from(v).unwrap_or(0);
    cluster::lease::LeaseConfig {
        lease_ms: ms(LEASE_TIME_MS.get()),
        failover_timeout_ms: ms(FAILOVER_TIMEOUT_MS.get()),
        ..cluster::lease::LeaseConfig::default()
    }
}
