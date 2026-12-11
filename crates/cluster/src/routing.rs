//! libpq routing: a multi-host connection string over the cluster's members, so clients find
//! the primary (or a standby) themselves with `target_session_attrs` and move on after a
//! failover without a proxy.
//!
//! Hosts and ports come from each member's `pg_conninfo`, the address other members
//! replicate from; it must name a host clients can reach too.

use std::fmt;
use std::str::FromStr;

use crate::member::{Member, Role};
use crate::types::NodeId;

/// Which server a session should land on; becomes libpq's `target_session_attrs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    /// The primary (`read-write`). Only members that can be elected are listed.
    Primary,
    /// A standby only (`standby`, libpq 14+).
    Standby,
    /// A standby if one is up, else the primary (`prefer-standby`, libpq 14+).
    PreferStandby,
    /// Any member (`any`).
    Any,
}

impl Target {
    fn session_attrs(self) -> &'static str {
        match self {
            Target::Primary => "read-write",
            Target::Standby => "standby",
            Target::PreferStandby => "prefer-standby",
            Target::Any => "any",
        }
    }
}

impl FromStr for Target {
    type Err = RoutingError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "primary" | "read-write" => Ok(Target::Primary),
            "standby" | "replica" => Ok(Target::Standby),
            "prefer-standby" => Ok(Target::PreferStandby),
            "any" => Ok(Target::Any),
            other => Err(RoutingError::UnknownTarget(other.to_owned())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConninfoOptions {
    pub target: Target,
    pub dbname: Option<String>,
    pub user: Option<String>,
    /// Seconds before giving up on one host and trying the next; libpq waits forever by
    /// default, which stalls failover to the next host behind a powered-off one.
    pub connect_timeout: Option<u32>,
    /// `load_balance_hosts=random` (libpq 16+; older libpq rejects the option).
    pub load_balance: bool,
    /// A `postgresql://` URI instead of key=value pairs.
    pub uri: bool,
    /// The client's zone: members there are tried first, after the primary for the primary
    /// target.
    pub zone: Option<String>,
}

impl ConninfoOptions {
    pub fn new(target: Target) -> Self {
        ConninfoOptions {
            target,
            dbname: None,
            user: None,
            connect_timeout: Some(3),
            load_balance: false,
            uri: false,
            zone: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutingError {
    UnknownTarget(String),
    NoMembers,
    NoHost(String),
    SocketInUri(String),
}

impl fmt::Display for RoutingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RoutingError::UnknownTarget(t) => write!(
                f,
                "unknown target {t:?}; use primary, standby, prefer-standby or any"
            ),
            RoutingError::NoMembers => f.write_str("no member serves that target"),
            RoutingError::NoHost(name) => {
                write!(f, "the conninfo of member {name} names no host")
            }
            RoutingError::SocketInUri(host) => write!(
                f,
                "socket directory {host} cannot go in a URI; use the key=value form"
            ),
        }
    }
}

impl std::error::Error for RoutingError {}

/// One host of a member, with its port if the conninfo names one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostPort {
    pub host: String,
    pub port: Option<String>,
}

/// The connection string for `options.target` over `members`, `primary` being the current
/// primary if known. Witnesses are left out, and learners too for the primary.
pub fn client_conninfo<'a>(
    members: impl IntoIterator<Item = &'a Member>,
    primary: Option<NodeId>,
    options: &ConninfoOptions,
) -> Result<String, RoutingError> {
    let mut chosen: Vec<&Member> = members
        .into_iter()
        .filter(|m| match options.target {
            Target::Primary => m.role == Role::Voter,
            _ => m.role.has_data(),
        })
        .collect();
    // libpq tries hosts in order: the likely match first saves a connection attempt.
    let is_primary = |m: &Member| Some(m.id) == primary;
    let elsewhere = |m: &Member| options.zone.as_ref().is_some_and(|z| *z != m.zone);
    chosen.sort_by_key(|m| match options.target {
        Target::Primary => (!is_primary(m), elsewhere(m), m.id),
        _ => (is_primary(m), elsewhere(m), m.id),
    });
    let mut hosts: Vec<HostPort> = Vec::new();
    for member in chosen {
        let found = hosts_of(&member.pg_conninfo);
        if found.is_empty() {
            return Err(RoutingError::NoHost(member.name.clone()));
        }
        for host in found {
            if !hosts.contains(&host) {
                hosts.push(host);
            }
        }
    }
    if hosts.is_empty() {
        return Err(RoutingError::NoMembers);
    }

    let mut params: Vec<(&str, String)> = Vec::new();
    params.push((
        "target_session_attrs",
        options.target.session_attrs().into(),
    ));
    if let Some(timeout) = options.connect_timeout {
        params.push(("connect_timeout", timeout.to_string()));
    }
    if options.load_balance {
        params.push(("load_balance_hosts", "random".into()));
    }
    if options.uri {
        render_uri(&hosts, options, &params)
    } else {
        let mut pairs = vec![
            ("host", join(hosts.iter().map(|h| h.host.as_str()))),
            (
                "port",
                join(hosts.iter().map(|h| h.port.as_deref().unwrap_or(""))),
            ),
        ];
        if hosts.iter().all(|h| h.port.is_none()) {
            pairs.pop();
        }
        if let Some(dbname) = &options.dbname {
            pairs.push(("dbname", dbname.clone()));
        }
        if let Some(user) = &options.user {
            pairs.push(("user", user.clone()));
        }
        pairs.extend(params);
        let rendered: Vec<String> = pairs
            .iter()
            .map(|(k, v)| format!("{k}={}", conninfo_value(v)))
            .collect();
        Ok(rendered.join(" "))
    }
}

fn join<'a>(parts: impl Iterator<Item = &'a str>) -> String {
    parts.collect::<Vec<_>>().join(",")
}

fn render_uri(
    hosts: &[HostPort],
    options: &ConninfoOptions,
    params: &[(&str, String)],
) -> Result<String, RoutingError> {
    let mut authority = Vec::new();
    for h in hosts {
        if h.host.starts_with('/') {
            return Err(RoutingError::SocketInUri(h.host.clone()));
        }
        let host = if h.host.contains(':') {
            format!("[{}]", h.host)
        } else {
            h.host.clone()
        };
        authority.push(match &h.port {
            Some(port) => format!("{host}:{port}"),
            None => host,
        });
    }
    let user = options
        .user
        .as_deref()
        .map(|u| format!("{}@", percent_encode(u)))
        .unwrap_or_default();
    let dbname = options
        .dbname
        .as_deref()
        .map(percent_encode)
        .unwrap_or_default();
    let query: Vec<String> = params
        .iter()
        .map(|(k, v)| format!("{k}={}", percent_encode(v)))
        .collect();
    Ok(format!(
        "postgresql://{user}{}/{dbname}?{}",
        authority.join(","),
        query.join("&")
    ))
}

fn percent_encode(text: &str) -> String {
    let mut out = String::new();
    for b in text.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// A key=value conninfo value, quoted only when it has to be.
fn conninfo_value(value: &str) -> String {
    let plain = !value.is_empty()
        && !value
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '\'' | '\\'));
    if plain {
        value.to_owned()
    } else {
        crate::render::quote_conninfo_value(value)
    }
}

/// The hosts (with ports) a conninfo names, in key=value or URI form.
pub fn hosts_of(conninfo: &str) -> Vec<HostPort> {
    let conninfo = conninfo.trim();
    let (hosts, ports) = match conninfo
        .strip_prefix("postgresql://")
        .or_else(|| conninfo.strip_prefix("postgres://"))
    {
        Some(rest) => uri_hosts(rest),
        None => {
            let pairs = parse_pairs(conninfo);
            let get = |key: &str| {
                pairs
                    .iter()
                    .rev()
                    .find(|(k, _)| k == key)
                    .map(|(_, v)| v.clone())
            };
            let host = get("host")
                .filter(|h| !h.is_empty())
                .or_else(|| get("hostaddr"));
            let split = |v: String| {
                v.split(',')
                    .map(|s| s.trim().to_owned())
                    .collect::<Vec<_>>()
            };
            (
                host.map(split).unwrap_or_default(),
                get("port").map(split).unwrap_or_default(),
            )
        }
    };
    hosts
        .into_iter()
        .enumerate()
        .filter(|(_, h)| !h.is_empty())
        .map(|(i, host)| {
            // libpq: one port applies to every host, otherwise they pair up.
            let port = if ports.len() == 1 {
                ports.first()
            } else {
                ports.get(i)
            };
            HostPort {
                host,
                port: port.filter(|p| !p.is_empty()).cloned(),
            }
        })
        .collect()
}

/// key=value pairs by libpq's rules: values may be single-quoted, and `\` escapes a
/// character in or out of quotes.
fn parse_pairs(conninfo: &str) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    let mut chars = conninfo.chars().peekable();
    loop {
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        let mut key = String::new();
        while let Some(c) = chars.next_if(|c| *c != '=' && !c.is_whitespace()) {
            key.push(c);
        }
        if key.is_empty() {
            break;
        }
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        if chars.next() != Some('=') {
            break;
        }
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        let mut value = String::new();
        if chars.next_if_eq(&'\'').is_some() {
            while let Some(c) = chars.next() {
                match c {
                    '\\' => value.extend(chars.next()),
                    '\'' => break,
                    c => value.push(c),
                }
            }
        } else {
            while let Some(c) = chars.next_if(|c| !c.is_whitespace()) {
                if c == '\\' {
                    value.extend(chars.next());
                } else {
                    value.push(c);
                }
            }
        }
        pairs.push((key, value));
    }
    pairs
}

/// Hosts and ports from the part of a URI after the scheme.
fn uri_hosts(rest: &str) -> (Vec<String>, Vec<String>) {
    let authority = rest.split(['/', '?']).next().unwrap_or("");
    let authority = authority.rsplit_once('@').map_or(authority, |(_, a)| a);
    let mut hosts = Vec::new();
    let mut ports = Vec::new();
    for part in authority.split(',') {
        let (host, port) = match part.strip_prefix('[') {
            // [IPv6]:port
            Some(v6) => match v6.split_once(']') {
                Some((host, tail)) => (host, tail.strip_prefix(':').unwrap_or("")),
                None => (v6, ""),
            },
            None => part.split_once(':').unwrap_or((part, "")),
        };
        hosts.push(host.to_owned());
        ports.push(port.to_owned());
    }
    (hosts, ports)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn members() -> Vec<Member> {
        vec![
            Member::new(1, "pg1", "", "host=10.0.0.1 port=5432 user=replicator"),
            Member::new(2, "pg2", "", "host=10.0.0.2 port=5433"),
            Member::new(3, "pg3", "", "host=10.0.0.3").with_role(Role::Learner),
            Member::new(9, "witness", "", "").with_role(Role::Witness),
        ]
    }

    #[test]
    fn primary_target_lists_electable_members_primary_first() {
        let options = ConninfoOptions {
            dbname: Some("app".into()),
            user: Some("alice".into()),
            ..ConninfoOptions::new(Target::Primary)
        };
        let conninfo = client_conninfo(&members(), Some(NodeId(2)), &options).unwrap();
        assert_eq!(
            conninfo,
            "host=10.0.0.2,10.0.0.1 port=5433,5432 dbname=app user=alice \
             target_session_attrs=read-write connect_timeout=3"
        );
    }

    #[test]
    fn read_targets_include_learners_and_try_the_primary_last() {
        let options = ConninfoOptions {
            load_balance: true,
            connect_timeout: None,
            ..ConninfoOptions::new(Target::PreferStandby)
        };
        let conninfo = client_conninfo(&members(), Some(NodeId(1)), &options).unwrap();
        assert_eq!(
            conninfo,
            "host=10.0.0.2,10.0.0.3,10.0.0.1 port=5433,,5432 \
             target_session_attrs=prefer-standby load_balance_hosts=random"
        );
    }

    #[test]
    fn members_in_the_clients_zone_come_first() {
        let mut all = members();
        all[0].zone = "dc1".into();
        all[1].zone = "dc2".into();
        all[2].zone = "dc1".into();
        let options = ConninfoOptions {
            zone: Some("dc1".into()),
            connect_timeout: None,
            ..ConninfoOptions::new(Target::Any)
        };
        let conninfo = client_conninfo(&all, Some(NodeId(2)), &options).unwrap();
        assert!(
            conninfo.starts_with("host=10.0.0.1,10.0.0.3,10.0.0.2 "),
            "{conninfo}"
        );
    }

    #[test]
    fn renders_uris() {
        let options = ConninfoOptions {
            dbname: Some("my db".into()),
            uri: true,
            ..ConninfoOptions::new(Target::Standby)
        };
        let all = [
            Member::new(1, "pg1", "", "postgresql://rep@10.0.0.1:5432/postgres"),
            Member::new(2, "pg2", "", "host=fe80::2 port=6432"),
        ];
        assert_eq!(
            client_conninfo(&all, None, &options).unwrap(),
            "postgresql://10.0.0.1:5432,[fe80::2]:6432/my%20db\
             ?target_session_attrs=standby&connect_timeout=3"
        );
        let socket = [Member::new(1, "pg1", "", "host=/tmp port=5432")];
        assert_eq!(
            client_conninfo(&socket, None, &options),
            Err(RoutingError::SocketInUri("/tmp".into()))
        );
    }

    #[test]
    fn parses_hosts_like_libpq() {
        let host = |h: &str, p: Option<&str>| HostPort {
            host: h.into(),
            port: p.map(Into::into),
        };
        assert_eq!(
            hosts_of("host = 'my host' port=5433 password='a b\\'c'"),
            vec![host("my host", Some("5433"))]
        );
        assert_eq!(
            hosts_of("host=a,b port=1"),
            vec![host("a", Some("1")), host("b", Some("1"))]
        );
        assert_eq!(hosts_of("hostaddr=10.0.0.9"), vec![host("10.0.0.9", None)]);
        assert_eq!(
            hosts_of("postgres://u:pw@a:1,[::1]:2,b/db?sslmode=require"),
            vec![
                host("a", Some("1")),
                host("::1", Some("2")),
                host("b", None)
            ]
        );
        assert!(hosts_of("user=replicator").is_empty());
    }

    #[test]
    fn errors_name_the_problem() {
        let no_host = [Member::new(1, "pg1", "", "user=x")];
        let options = ConninfoOptions::new(Target::Any);
        assert_eq!(
            client_conninfo(&no_host, None, &options),
            Err(RoutingError::NoHost("pg1".into()))
        );
        let witness_only = [Member::new(9, "w", "", "").with_role(Role::Witness)];
        assert_eq!(
            client_conninfo(&witness_only, None, &options),
            Err(RoutingError::NoMembers)
        );
        assert!("leader".parse::<Target>().is_err());
        assert_eq!("replica".parse::<Target>(), Ok(Target::Standby));
    }
}
