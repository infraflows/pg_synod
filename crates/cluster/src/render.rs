//! Renders configuration text handed to PostgreSQL.

use std::collections::{BTreeMap, BTreeSet};

use crate::member::Member;
use crate::sync::SyncConfig;
use crate::types::NodeId;

/// A conninfo value: wrapped in single quotes, with `\` and `'` backslash-escaped (libpq rules).
pub fn quote_conninfo_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('\'');
    for c in value.chars() {
        if matches!(c, '\\' | '\'') {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('\'');
    out
}

/// A postgresql.conf string value: wrapped in single quotes, `\` written as `\\` and `'` as `''`.
pub fn quote_guc_string(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

/// Reverses [`quote_guc_string`]; `None` if `quoted` is not a single-quoted GUC string.
pub fn unquote_guc_string(quoted: &str) -> Option<String> {
    let inner = quoted.strip_prefix('\'')?.strip_suffix('\'')?;
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        match c {
            '\'' => {
                if chars.next() != Some('\'') {
                    return None;
                }
                out.push('\'');
            }
            '\\' => out.push(chars.next()?),
            c => out.push(c),
        }
    }
    Some(out)
}

/// Name of the physical replication slot for a member: by id, so that it survives a rename.
pub fn slot_name(id: NodeId) -> String {
    format!("synod_pg_{}", id.0)
}

/// primary_conninfo for this node replicating from `primary`. application_name is this node's
/// member name, which the primary matches against synchronous_standby_names.
///
/// Logical slot synchronization also needs a database in it: `dbname` is appended unless the
/// conninfo already names one (or is a URI, which must then name it itself).
pub fn primary_conninfo(primary: &Member, self_name: &str, dbname: Option<&str>) -> String {
    let base = primary.pg_conninfo.trim();
    let mut conninfo = format!(
        "{base} application_name={}",
        quote_conninfo_value(self_name)
    );
    let is_uri = base.starts_with("postgresql://") || base.starts_with("postgres://");
    let has_dbname = base.split_whitespace().any(|kv| kv.starts_with("dbname="));
    if let Some(dbname) = dbname.filter(|_| !is_uri && !has_dbname) {
        conninfo.push_str(&format!(" dbname={}", quote_conninfo_value(dbname)));
    }
    conninfo
}

/// Physical replication slot that keeps WAL not archived yet; see `ClusterState::archived`.
pub const ARCHIVE_SLOT: &str = "synod_archive";

/// Name of the physical replication slot kept for external consumer `name`.
pub fn external_slot_name(name: &str) -> String {
    format!("synod_ext_{name}")
}

/// primary_conninfo for a standby cluster's leader streaming from its upstream.
pub fn upstream_conninfo(upstream: &crate::Upstream, self_name: &str) -> String {
    format!(
        "{} application_name={}",
        upstream.conninfo.trim(),
        quote_conninfo_value(self_name)
    )
}

/// Renders a comma-separated list of the members' replication slots.
pub fn slot_list(ids: &BTreeSet<NodeId>, members: &BTreeMap<NodeId, Member>) -> String {
    let slots: Vec<String> = ids
        .iter()
        .filter_map(|id| members.get(id))
        .map(|m| slot_name(m.id))
        .collect();
    slots.join(",")
}

/// Renders synchronous_standby_names. Returns an empty string (asynchronous replication) when
/// k = 0 or the list is empty.
pub fn synchronous_standby_names(cfg: &SyncConfig, members: &BTreeMap<NodeId, Member>) -> String {
    let names: Vec<String> = cfg
        .standbys
        .iter()
        .filter_map(|id| members.get(id))
        .map(|m| format!("\"{}\"", m.name))
        .collect();
    if cfg.k == 0 || names.is_empty() {
        return String::new();
    }
    format!("ANY {} ({})", cfg.k, names.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotes_conninfo_values() {
        assert_eq!(quote_conninfo_value("pg2"), "'pg2'");
        assert_eq!(quote_conninfo_value(r"a'b\c"), r"'a\'b\\c'");
    }

    #[test]
    fn unquotes_what_it_quotes() {
        for v in ["", "plain", r"x='a\'b'", "it''s", r"back\slash"] {
            assert_eq!(
                unquote_guc_string(&quote_guc_string(v)).as_deref(),
                Some(v),
                "{v:?}"
            );
        }
        for bad in ["", "'", "noquotes", "'odd'quote'", r"'trailing\'"] {
            assert_eq!(unquote_guc_string(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn quotes_guc_strings() {
        assert_eq!(quote_guc_string(""), "''");
        assert_eq!(quote_guc_string(r"x='a\'b'"), r"'x=''a\\''b'''");
    }

    #[test]
    fn renders_quorum_names() {
        let members: BTreeMap<_, _> = [
            (NodeId(2), Member::new(2, "pg2", "", "")),
            (NodeId(3), Member::new(3, "pg3", "", "")),
        ]
        .into();
        let cfg = SyncConfig {
            version: 1,
            standbys: [NodeId(2), NodeId(3)].into(),
            k: 1,
        };
        assert_eq!(
            synchronous_standby_names(&cfg, &members),
            r#"ANY 1 ("pg2", "pg3")"#
        );
        let async_cfg = SyncConfig { k: 0, ..cfg };
        assert_eq!(synchronous_standby_names(&async_cfg, &members), "");
    }

    #[test]
    fn appends_application_name() {
        let primary = Member::new(1, "pg1", "", " host=10.0.0.1 user=replicator ");
        assert_eq!(
            primary_conninfo(&primary, "pg2", None),
            "host=10.0.0.1 user=replicator application_name='pg2'"
        );
    }

    #[test]
    fn appends_a_database_for_slot_synchronization_unless_named() {
        let primary = Member::new(1, "pg1", "", "host=10.0.0.1");
        assert_eq!(
            primary_conninfo(&primary, "pg2", Some("postgres")),
            "host=10.0.0.1 application_name='pg2' dbname='postgres'"
        );
        let named = Member::new(1, "pg1", "", "host=10.0.0.1 dbname=app");
        assert!(!primary_conninfo(&named, "pg2", Some("postgres")).contains("postgres"));
        let uri = Member::new(1, "pg1", "", "postgresql://10.0.0.1/app");
        assert!(!primary_conninfo(&uri, "pg2", Some("postgres")).contains("dbname"));
    }
}
