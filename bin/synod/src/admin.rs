//! Administration commands: change the cluster through the AdminService of any member, as the
//! synod.* SQL functions do, without a database connection.

use std::time::{Duration, Instant};

use consensus::{Channel, Transport};
use protocol::synod::v1 as pb;
use protocol::synod::v1::admin_service_client::AdminServiceClient;

/// The commands this module handles; see [`run`].
pub const COMMANDS: [&str; 17] = [
    "switch-over",
    "pause",
    "resume",
    "restart",
    "set",
    "reset",
    "set-sync-mode",
    "set-role",
    "set-weight",
    "set-admin",
    "set-zone",
    "set-zone-priority",
    "remove-member",
    "set-upstream",
    "promote-cluster",
    "add-external-slot",
    "drop-external-slot",
];

/// How a command failed, and the exit code that goes with it.
#[derive(Debug, PartialEq, Eq)]
pub enum Failure {
    /// Bad arguments (exit code 2).
    Usage(String),
    /// The cluster refused, or the change did not complete (exit code 1).
    Rejected(String),
    /// No member could be reached (exit code 3).
    Unreachable(String),
}

impl Failure {
    pub fn exit_code(&self) -> u8 {
        match self {
            Failure::Rejected(_) => 1,
            Failure::Usage(_) => 2,
            Failure::Unreachable(_) => 3,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Failure::Usage(m) | Failure::Rejected(m) | Failure::Unreachable(m) => m,
        }
    }
}

/// The options of an administration command besides how to reach the cluster.
#[derive(Debug, Default)]
pub struct Options {
    /// switch-over: the member to hand over to.
    pub target: Option<String>,
    /// switch-over, restart: return once started instead of waiting for the end.
    pub no_wait: bool,
    /// How long to wait for the end; default 60 s for switch-over, 600 s for restart.
    pub timeout: Option<Duration>,
    /// restart: every data member, not only those with settings waiting for a restart.
    pub all: bool,
    /// restart: stop the rolling restart in progress.
    pub cancel: bool,
    /// set-zone-priority: failback delay in milliseconds; 0 or absent turns failback off.
    pub failback_after_ms: Option<u64>,
    /// set-upstream: a physical replication slot on the upstream.
    pub slot: Option<String>,
    /// Positional arguments.
    pub args: Vec<String>,
}

impl Options {
    /// Takes `arg` (and its value from `next`) if it is a command option; returns whether it
    /// did, or a usage error.
    pub fn take(
        &mut self,
        arg: &str,
        next: &mut dyn Iterator<Item = String>,
    ) -> Result<bool, Failure> {
        let mut value = || {
            next.next()
                .ok_or_else(|| Failure::Usage(format!("{arg} needs a value")))
        };
        match arg {
            "--target" => self.target = Some(value()?),
            "--slot" => self.slot = Some(value()?),
            "--no-wait" => self.no_wait = true,
            "--all" => self.all = true,
            "--cancel" => self.cancel = true,
            "--timeout" => {
                let text = value()?;
                let secs: u64 = text
                    .parse()
                    .map_err(|_| Failure::Usage(format!("--timeout {text:?} is not seconds")))?;
                self.timeout = Some(Duration::from_secs(secs));
            }
            "--failback-after" => {
                let text = value()?;
                self.failback_after_ms = Some(text.parse().map_err(|_| {
                    Failure::Usage(format!("--failback-after {text:?} is not milliseconds"))
                })?);
            }
            other if other.starts_with("--") => return Ok(false),
            positional => self.args.push(positional.to_owned()),
        }
        Ok(true)
    }
}

/// A connection to one member's AdminService.
pub struct Session {
    runtime: tokio::runtime::Runtime,
    client: AdminServiceClient<Channel>,
    address: String,
}

impl Session {
    pub fn connect(address: &str, transport: &Transport) -> Result<Session, Failure> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| Failure::Rejected(format!("cannot create runtime: {e}")))?;
        let channel = runtime.block_on(async {
            let endpoint = transport
                .endpoint(address)
                .map_err(Failure::Usage)?
                .connect_timeout(Duration::from_secs(5))
                // Writes wait for the Raft commit, and adding a member for it to catch up.
                .timeout(Duration::from_secs(60));
            endpoint
                .connect()
                .await
                .map_err(|e| Failure::Unreachable(format!("cannot reach {address}: {e}")))
        })?;
        Ok(Session {
            runtime,
            client: AdminServiceClient::new(transport.authenticated(channel)),
            address: address.to_owned(),
        })
    }

    fn call<T, F, Fut>(&mut self, f: F) -> Result<T, Failure>
    where
        F: FnOnce(AdminServiceClient<Channel>) -> Fut,
        Fut: Future<Output = Result<tonic::Response<T>, tonic::Status>>,
    {
        let client = self.client.clone();
        self.runtime
            .block_on(f(client))
            .map(tonic::Response::into_inner)
            .map_err(|status| match status.code() {
                tonic::Code::Unavailable => {
                    Failure::Unreachable(format!("{}: {}", self.address, status.message()))
                }
                _ => Failure::Rejected(status.message().to_owned()),
            })
    }

    fn status(&mut self) -> Result<pb::GetStatusResponse, Failure> {
        self.call(|mut c| async move { c.get_status(pb::GetStatusRequest {}).await })
    }
}

/// The member a command names, by name or by id.
pub fn member_id(status: &pb::GetStatusResponse, text: &str) -> Result<u64, Failure> {
    let members = || status.members.iter().filter_map(|m| m.member.as_ref());
    members()
        .find(|m| m.name == text)
        .or_else(|| {
            text.parse::<u64>()
                .ok()
                .and_then(|id| members().find(|m| m.id == id))
        })
        .map(|m| m.id)
        .ok_or_else(|| Failure::Usage(format!("no member {text:?}")))
}

fn member_name(status: &pb::GetStatusResponse, id: u64) -> String {
    status
        .members
        .iter()
        .filter_map(|m| m.member.as_ref())
        .find(|m| m.id == id)
        .map_or_else(|| id.to_string(), |m| m.name.clone())
}

fn parse_role(text: &str) -> Result<pb::Role, Failure> {
    match text {
        "voter" => Ok(pb::Role::Voter),
        "learner" => Ok(pb::Role::Learner),
        "witness" => Ok(pb::Role::Witness),
        other => Err(Failure::Usage(format!(
            "unknown role {other:?}; expected voter, learner or witness"
        ))),
    }
}

fn parse_admin(text: &str) -> Result<pb::AdminState, Failure> {
    match text {
        "online" => Ok(pb::AdminState::Online),
        "maintenance" => Ok(pb::AdminState::Maintenance),
        other => Err(Failure::Usage(format!(
            "unknown admin state {other:?}; expected online or maintenance"
        ))),
    }
}

fn parse_sync_mode(text: &str) -> Result<pb::SyncMode, Failure> {
    match text {
        "strict" => Ok(pb::SyncMode::Strict),
        "relaxed" => Ok(pb::SyncMode::Relaxed),
        other => Err(Failure::Usage(format!(
            "unknown sync mode {other:?}; expected strict or relaxed"
        ))),
    }
}

/// Exactly `n` positional arguments.
fn positional<'a>(options: &'a Options, n: usize, what: &str) -> Result<&'a [String], Failure> {
    if options.args.len() == n {
        Ok(&options.args)
    } else {
        Err(Failure::Usage(format!("expected {what}")))
    }
}

/// Checks a command's arguments before connecting, so that usage errors need no cluster.
pub fn check(command: &str, options: &Options) -> Result<(), Failure> {
    match command {
        "switch-over" => {
            positional(options, 0, "no arguments besides --target")?;
            options
                .target
                .as_ref()
                .map(|_| ())
                .ok_or_else(|| Failure::Usage("--target is required".into()))
        }
        "pause" | "resume" | "restart" | "promote-cluster" => {
            positional(options, 0, "no arguments").map(|_| ())
        }
        "set-upstream" => positional(options, 1, "the upstream conninfo").map(|_| ()),
        "add-external-slot" | "drop-external-slot" => {
            positional(options, 1, "the slot's name").map(|_| ())
        }
        "set" => positional(options, 2, "a setting name and a value").map(|_| ()),
        "reset" | "remove-member" => positional(options, 1, "one argument").map(|_| ()),
        "set-sync-mode" => {
            parse_sync_mode(&positional(options, 1, "strict or relaxed")?[0]).map(|_| ())
        }
        "set-role" => parse_role(&positional(options, 2, "a member and a role")?[1]).map(|_| ()),
        "set-admin" => {
            parse_admin(&positional(options, 2, "a member and online or maintenance")?[1])
                .map(|_| ())
        }
        "set-weight" => {
            let args = positional(options, 2, "a member and a weight")?;
            args[1]
                .parse::<u8>()
                .map(|_| ())
                .map_err(|_| Failure::Usage(format!("weight {:?} is not 0..=255", args[1])))
        }
        "set-zone" => positional(options, 2, "a member and a zone ('' for none)").map(|_| ()),
        "set-zone-priority" => {
            positional(options, 1, "zones in order of preference, comma-separated").map(|_| ())
        }
        other => Err(Failure::Usage(format!("unknown command {other}"))),
    }
}

/// Runs an administration command; returns what to print on success.
pub fn run(command: &str, options: &Options, session: &mut Session) -> Result<String, Failure> {
    check(command, options)?;
    let args = &options.args;
    match command {
        "switch-over" => switch_over(options, session),
        "pause" | "resume" => {
            let paused = command == "pause";
            let request = pb::SetFailoverPausedRequest { paused };
            session.call(|mut c| async move { c.set_failover_paused(request).await })?;
            Ok(if paused {
                "automatic failover paused (maintenance mode); `synod resume` ends it".into()
            } else {
                "automatic failover resumed".into()
            })
        }
        "restart" => restart(options, session),
        "add-external-slot" | "drop-external-slot" => {
            let present = command == "add-external-slot";
            let request = pb::SetExternalSlotRequest {
                name: args[0].clone(),
                present,
            };
            let reply = session.call(|mut c| async move { c.set_external_slot(request).await })?;
            Ok(if present {
                format!(
                    "slot {} is kept on the primary and on every standby that can be elected",
                    reply.slot_name
                )
            } else {
                format!("slot {} is no longer kept", reply.slot_name)
            })
        }
        "set-upstream" | "promote-cluster" => {
            let upstream = (command == "set-upstream").then(|| pb::Upstream {
                conninfo: args[0].clone(),
                slot: options.slot.clone(),
            });
            let request = pb::SetUpstreamRequest { upstream };
            session.call(|mut c| async move { c.set_upstream(request).await })?;
            Ok(if command == "set-upstream" {
                format!("the standby leader now replicates from {}", args[0])
            } else {
                "the cluster no longer follows its upstream; a primary is being elected".into()
            })
        }
        "set" | "reset" => {
            let request = pb::SetSettingRequest {
                name: args[0].clone(),
                value: args.get(1).cloned(),
            };
            session.call(|mut c| async move { c.set_setting(request).await })?;
            Ok(match args.get(1) {
                Some(value) => format!("{} = {value:?} set cluster-wide", args[0]),
                None => format!("{} is no longer set cluster-wide", args[0]),
            })
        }
        "set-sync-mode" => {
            let mode = parse_sync_mode(&args[0])?;
            let request = pb::SetSyncModeRequest { mode: mode.into() };
            session.call(|mut c| async move { c.set_sync_mode(request).await })?;
            Ok(format!("sync mode {}", args[0]))
        }
        "set-role" | "set-weight" | "set-admin" | "set-zone" | "remove-member" => {
            let status = session.status()?;
            let id = member_id(&status, &args[0])?;
            let name = member_name(&status, id);
            match command {
                "set-role" => {
                    let role = parse_role(&args[1])?.into();
                    let request = pb::SetRoleRequest { id, role };
                    session.call(|mut c| async move { c.set_role(request).await })?;
                    Ok(format!("{name} is now a {}", args[1]))
                }
                "set-weight" => {
                    let weight = args[1].parse::<u32>().unwrap_or_default();
                    let request = pb::SetWeightRequest { id, weight };
                    session.call(|mut c| async move { c.set_weight(request).await })?;
                    Ok(format!("{name} has weight {weight}"))
                }
                "set-admin" => {
                    let admin = parse_admin(&args[1])?.into();
                    let request = pb::SetAdminStateRequest { id, admin };
                    session.call(|mut c| async move { c.set_admin_state(request).await })?;
                    Ok(format!("{name} is {}", args[1]))
                }
                "set-zone" => {
                    let request = pb::SetZoneRequest {
                        id,
                        zone: args[1].clone(),
                    };
                    session.call(|mut c| async move { c.set_zone(request).await })?;
                    Ok(format!("{name} is in zone {:?}", args[1]))
                }
                _ => {
                    let request = pb::RemoveMemberRequest { id };
                    session.call(|mut c| async move { c.remove_member(request).await })?;
                    Ok(format!("{name} removed"))
                }
            }
        }
        "set-zone-priority" => {
            let zones: Vec<String> = args[0]
                .split(',')
                .map(str::trim)
                .filter(|z| !z.is_empty())
                .map(str::to_owned)
                .collect();
            let request = pb::SetZonePriorityRequest {
                priority: Some(pb::ZonePriority {
                    zones: zones.clone(),
                    failback_after_ms: options.failback_after_ms.unwrap_or(0),
                }),
            };
            session.call(|mut c| async move { c.set_zone_priority(request).await })?;
            Ok(if zones.is_empty() {
                "no zone priority".into()
            } else {
                format!("zone priority {}", zones.join(" > "))
            })
        }
        other => Err(Failure::Usage(format!("unknown command {other}"))),
    }
}

/// Polls the status every half second until `done` says the change is over, or the timeout.
fn wait_for<T>(
    session: &mut Session,
    timeout: Duration,
    mut done: impl FnMut(&pb::GetStatusResponse) -> Option<Result<T, Failure>>,
) -> Result<T, Failure> {
    let deadline = Instant::now() + timeout;
    loop {
        // A member restarting or a leader election may leave one call unanswered.
        if let Ok(status) = session.status()
            && let Some(result) = done(&status)
        {
            return result;
        }
        if Instant::now() >= deadline {
            return Err(Failure::Rejected(format!(
                "not done after {} s; see synod status",
                timeout.as_secs()
            )));
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

fn switch_over(options: &Options, session: &mut Session) -> Result<String, Failure> {
    let status = session.status()?;
    let target = member_id(&status, options.target.as_deref().unwrap_or_default())?;
    let name = member_name(&status, target);
    let request = pb::SwitchoverRequest { target_id: target };
    let reply = session.call(|mut c| async move { c.switchover(request).await })?;
    if options.no_wait {
        return Ok(format!(
            "switch-over to {name} started (term {})",
            reply.term
        ));
    }
    let timeout = options.timeout.unwrap_or(Duration::from_secs(60));
    wait_for(session, timeout, |s| {
        let epoch = s.epoch.filter(|e| e.term >= reply.term)?;
        if s.transition.is_some() {
            return None;
        }
        Some(if epoch.primary_id == target {
            Ok(format!("{name} is the primary (term {})", epoch.term))
        } else {
            // The election hands over to another member when the target lags behind.
            Err(Failure::Rejected(format!(
                "{} became the primary instead of {name}",
                member_name(s, epoch.primary_id)
            )))
        })
    })
}

fn restart(options: &Options, session: &mut Session) -> Result<String, Failure> {
    if options.cancel {
        session.call(|mut c| async move { c.cancel_restart(pb::CancelRestartRequest {}).await })?;
        return Ok("rolling restart cancelled; a member restarting now still finishes".into());
    }
    let status = session.status()?;
    let members: Vec<u64> = status
        .members
        .iter()
        .filter(|entry| {
            let data = entry
                .member
                .as_ref()
                .is_some_and(|m| m.role != pb::Role::Witness as i32);
            let pending = entry
                .status
                .as_ref()
                .is_some_and(|s| !s.pending_restart.is_empty());
            data && (pending || options.all)
        })
        .filter_map(|entry| entry.member.as_ref().map(|m| m.id))
        .collect();
    if members.is_empty() {
        return Ok("no member needs a restart; --all restarts every data member".into());
    }
    let request = pb::BeginRestartRequest {
        member_ids: members,
    };
    let reply = session.call(|mut c| async move { c.begin_restart(request).await })?;
    let order: Vec<String> = reply
        .member_ids
        .iter()
        .map(|id| member_name(&status, *id))
        .collect();
    let started = format!("restarting {}", order.join(", then "));
    if options.no_wait {
        return Ok(started);
    }
    eprintln!("synod restart: {started}");
    let timeout = options.timeout.unwrap_or(Duration::from_secs(600));
    wait_for(session, timeout, |s| s.restart.is_none().then_some(Ok(())))?;
    // The last member's heartbeat may still carry what it reported before its restart.
    let pending = |s: &pb::GetStatusResponse| -> Vec<String> {
        s.members
            .iter()
            .filter(|e| {
                e.status
                    .as_ref()
                    .is_some_and(|st| !st.pending_restart.is_empty())
            })
            .filter_map(|e| e.member.as_ref().map(|m| m.name.clone()))
            .filter(|name| order.contains(name))
            .collect()
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let still = session.status().map(|s| pending(&s)).unwrap_or_default();
        if still.is_empty() {
            return Ok(format!("restarted {}", order.join(", ")));
        }
        if Instant::now() >= deadline {
            return Err(Failure::Rejected(format!(
                "restarted {}, but {} still report settings waiting for a restart",
                order.join(", "),
                still.join(", ")
            )));
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(args: &[&str]) -> Result<Options, Failure> {
        let mut options = Options::default();
        let mut rest = args.iter().map(|s| s.to_string());
        while let Some(arg) = rest.next() {
            if !options.take(&arg, &mut rest)? {
                return Err(Failure::Usage(format!("unknown option {arg}")));
            }
        }
        Ok(options)
    }

    #[test]
    fn checks_arguments_before_connecting() {
        let ok = |command: &str, args: &[&str]| check(command, &options(args).unwrap());
        assert_eq!(ok("switch-over", &["--target", "pg2"]), Ok(()));
        assert!(ok("switch-over", &[]).is_err(), "needs --target");
        assert_eq!(ok("set", &["work_mem", "64MB"]), Ok(()));
        assert!(ok("set", &["work_mem"]).is_err());
        assert_eq!(ok("set-role", &["pg3", "learner"]), Ok(()));
        assert!(ok("set-role", &["pg3", "boss"]).is_err());
        assert_eq!(ok("set-weight", &["pg3", "200"]), Ok(()));
        assert!(ok("set-weight", &["pg3", "300"]).is_err());
        assert!(ok("set-sync-mode", &["fast"]).is_err());
        assert_eq!(ok("set-zone", &["pg3", ""]), Ok(()));
        assert_eq!(ok("restart", &["--all", "--no-wait"]), Ok(()));
        assert!(ok("pause", &["now"]).is_err());
        assert!(matches!(
            options(&["--timeout", "soon"]),
            Err(Failure::Usage(_))
        ));
        assert_eq!(
            options(&["--failback-after", "5000"])
                .unwrap()
                .failback_after_ms,
            Some(5000)
        );
    }

    #[test]
    fn members_by_name_or_id() {
        let member = |id: u64, name: &str| pb::MemberStatus {
            member: Some(pb::Member {
                id,
                name: name.into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let status = pb::GetStatusResponse {
            members: vec![member(1, "pg1"), member(2, "east")],
            ..Default::default()
        };
        assert_eq!(member_id(&status, "east"), Ok(2));
        assert_eq!(member_id(&status, "1"), Ok(1));
        assert!(member_id(&status, "3").is_err());
        assert_eq!(member_name(&status, 2), "east");
    }

    #[test]
    fn failures_map_to_exit_codes() {
        assert_eq!(Failure::Rejected("x".into()).exit_code(), 1);
        assert_eq!(Failure::Usage("x".into()).exit_code(), 2);
        assert_eq!(Failure::Unreachable("x".into()).exit_code(), 3);
    }
}
