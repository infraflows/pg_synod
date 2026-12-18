//! Cluster-wide PostgreSQL settings: replicated in the cluster state and written by every data
//! member into managed.conf. The state machine checks names and the few values it understands;
//! each member checks values with PostgreSQL itself before writing them, and leaves out what
//! its server rejects, so a bad value never reaches a configuration file.

/// Settings pg_synod writes itself; a cluster value would fight the controller.
const MANAGED: [&str; 6] = [
    "primary_conninfo",
    "primary_slot_name",
    "synchronous_standby_names",
    "sync_replication_slots",
    "hot_standby_feedback",
    "synchronized_standby_slots",
];

/// Settings that are per node, or that would keep a member from starting or replicating.
const REFUSED: [&str; 8] = [
    "data_directory",
    "config_file",
    "hba_file",
    "ident_file",
    "external_pid_file",
    "shared_preload_libraries",
    "hot_standby",
    "cluster_name",
];

/// Longest accepted value, in bytes.
const MAX_VALUE: usize = 4096;

/// Whether `name` may be set cluster-wide to `value`.
pub fn validate_setting(name: &str, value: &str) -> Result<(), String> {
    validate_name(name)?;
    if MANAGED.contains(&name) {
        return Err(format!("{name} is managed by pg_synod"));
    }
    if REFUSED.contains(&name) || name.starts_with("synod.") {
        return Err(format!("{name} cannot be set cluster-wide"));
    }
    // A recovery target would stop every standby's replay there.
    if name.starts_with("recovery_target") {
        return Err(format!(
            "{name} is for one server's recovery, not cluster-wide"
        ));
    }
    if value.len() > MAX_VALUE || value.chars().any(char::is_control) {
        return Err(format!(
            "the value of {name} must be at most {MAX_VALUE} bytes without control characters"
        ));
    }
    // Standbys need WAL fit for replication; anything less stops them at startup.
    if name == "wal_level" && !matches!(value.to_ascii_lowercase().as_str(), "replica" | "logical")
    {
        return Err("wal_level must be replica or logical".into());
    }
    Ok(())
}

/// A setting name as PostgreSQL spells it in configuration files: lowercase, optionally with
/// one dot for an extension's settings.
pub fn validate_name(name: &str) -> Result<(), String> {
    let part = |p: &str| {
        let mut chars = p.chars();
        chars
            .next()
            .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
            && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    };
    let parts: Vec<&str> = name.split('.').collect();
    if name.len() <= 63 && parts.len() <= 2 && parts.iter().all(|p| part(p)) {
        Ok(())
    } else {
        Err(format!("{name:?} is not a setting name"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_ordinary_and_extension_settings() {
        assert!(validate_setting("work_mem", "64MB").is_ok());
        assert!(validate_setting("pg_stat_statements.max", "10000").is_ok());
        assert!(validate_setting("wal_level", "logical").is_ok());
        assert!(validate_setting("log_line_prefix", "%m [%p] ").is_ok());
    }

    #[test]
    fn refuses_what_would_break_members() {
        for (name, value) in [
            ("synchronous_standby_names", "*"),
            ("synod.node_id", "1"),
            ("data_directory", "/x"),
            ("hot_standby", "off"),
            ("recovery_target_time", "2026-01-01 00:00"),
            ("wal_level", "minimal"),
            ("Work_Mem", "1MB"),
            ("a.b.c", "1"),
            ("work_mem", "1MB\n"),
            ("", "1"),
        ] {
            assert!(validate_setting(name, value).is_err(), "{name} = {value:?}");
        }
        assert!(validate_setting("work_mem", &"x".repeat(MAX_VALUE + 1)).is_err());
    }
}
