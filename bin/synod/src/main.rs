//! synod: the pg_synod command-line tool.
//!
//! All decision logic lives in the pg_synod extension. synod only does what cannot run
//! inside the postmaster:
//! - `preflight`: runs as systemd `ExecStartPre`; when the worker asked for a rewind it runs
//!   pg_rewind against the primary and leaves the node ready to start as a standby;
//! - `clone`: creates the data directory of a new member from an existing one;
//! - `restore`: makes a backup the first member of a new cluster, recovered to a point in time;
//! - `witness`: runs a vote-only Raft member that has no PostgreSQL;
//! - `status`: shows the cluster as one member sees it, with a health verdict;
//! - `conninfo`: prints a multi-host libpq connection string over the members.

mod admin;
mod clone;
mod preflight;
mod restore;
mod status;
mod witness;

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

const USAGE: &str = "\
usage: synod <command> [options]

commands:
  version     print the version of synod (also --version)
  preflight -D <pgdata> [--pg-rewind <path>] [--pg-basebackup <path>]
              run before the postmaster starts: rewind the data directory, or copy it
              afresh from the primary, if the pg_synod worker asked for it; a failed
              rewind falls back to a fresh copy unless synod.auto_reclone is off; with
              synod.clone_command the copy is restored from a backup first
              (pgdata defaults to $PGDATA)
  clone -D <pgdata> (--source <conninfo> | --target <host:port> [SECURITY])
        [--clone-command <command>] --node-id <id> --node-name <name>
        --local-address <host:port> --replication-conninfo <conninfo>
        [--set <name>=<value>]... [--pg-basebackup <path>]
              create a new member's data directory from an existing member; then start
              the server and run SELECT synod.join(). --target asks the member at that
              group communication address for the primary and copies from it, so the
              primary keeps the WAL the copy needs (best); --source copies from the
              server that conninfo names. --clone-command restores a backup instead of
              pg_basebackup (%p is the data directory), and the copy catches up from the
              archive through restore_command; --target then only supplies the cluster
              settings
  restore -D <pgdata> [--clone-command <command>]
          [--target-time <time> | --target-lsn <lsn> | --target-name <name> |
           --target-xid <xid> | --target-latest] [--target-timeline <timeline>]
          --node-id <id> --node-name <name> --local-address <host:port>
          --replication-conninfo <conninfo> [--set <name>=<value>]...
          [--cluster-set <name>=<value>]...
              make a backup the first member of a new cluster: restore it with the
              clone command (or restore it into pgdata beforehand), recover from the
              archive up to the target (by default one the restore tool set, or else
              the end of the archive) and promote; then start the server and, once it
              left recovery, run SELECT synod.bootstrap(). The old cluster's settings
              carry over; --cluster-set changes them for the new cluster (give it its
              own archive_command); --set takes this node's own, such as
              synod.group_name and synod.seeds
  witness --node-id <id> --node-name <name> --listen <host:port> --data-dir <dir>
          [--advertise <host:port>] [--seed <host:port>]... [--http <host:port>]
          [--http-cert <file> --http-key <file>] [--http-allow <addresses>]
          [--lease-time <ms>] [--failover-timeout <ms>] [--allow-insecure] [SECURITY]
              run a vote-only Raft member without PostgreSQL until SIGINT/SIGTERM; joins
              through a seed on its first start. Lease and failover timing must match the
              data members' synod.lease_time and synod.failover_timeout. Off loopback it
              needs TLS or a cluster secret unless --allow-insecure is given; SIGHUP
              re-reads the secret file
  status [--address <host:port> | -D <pgdata>] [--json] [SECURITY]
              show cluster status as seen by the member at host:port, or by the one
              whose synod.local_address is set in pgdata (default $PGDATA); exit code
              0 healthy, 1 degraded, 2 bad usage, 3 unreachable
  conninfo [--address <host:port> | -D <pgdata>] [SECURITY]
           [--target primary|standby|prefer-standby|any] [--dbname <db>] [--user <user>]
           [--connect-timeout <s>] [--load-balance] [--uri] [--zone <zone>]
              print a multi-host libpq connection string over the data members, with
              target_session_attrs for the target (default primary) and connect_timeout
              (default 3, 0 for none); --load-balance adds load_balance_hosts=random
              (libpq 16+); --zone tries members in the client's zone first

Administration, through the member at --address or the one configured in -D (default $PGDATA),
with [SECURITY]; members are named by name or id. Exit code 0 done, 1 refused or not done in
time, 2 bad usage, 3 unreachable:
  switch-over --target <member> [--no-wait] [--timeout <s>]
              hand the primary role over; waits until the target is the primary (60 s)
  pause | resume
              maintenance mode: no automatic failover or failback while paused
  restart [--all] [--no-wait] [--timeout <s>] | restart --cancel
              rolling restart of the members with settings waiting for a restart (all data
              members with --all): standbys one at a time, then the primary after a
              switch-over; waits until done (600 s)
  set <name> <value> | reset <name>
              set or remove a cluster-wide PostgreSQL setting
  set-sync-mode strict|relaxed
  set-role <member> voter|learner|witness
  set-weight <member> <0-255>
  set-admin <member> online|maintenance
  set-zone <member> <zone>    ('' for none)
  set-zone-priority <zone>[,<zone>...] [--failback-after <ms>]    ('' for none)
  remove-member <member>
  set-upstream <conninfo> [--slot <slot>]
              standby cluster: replicate from another upstream
  promote-cluster
              standby cluster: stop following the upstream and elect a primary (disaster
              recovery; the upstream cluster is not told)
  add-external-slot <name> | drop-external-slot <name>
              keep physical slot synod_ext_<name> for a consumer outside the cluster, such
              as a standby cluster, on the primary and every standby that can be elected

SECURITY: [--tls-ca <file> --tls-cert <file> --tls-key <file>] [--auth-secret-file <file>]
              mutual TLS with the cluster, and the cluster secret file; with -D,
              synod.tls_* and synod.auth_secret_file are read from pgdata for what
              these do not give";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None | Some("-h" | "--help") => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        Some("version" | "-V" | "--version") => {
            println!("synod {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Some("preflight") => preflight_command(&args[1..]),
        Some("clone") => clone_command(&args[1..]),
        Some("restore") => restore_cmd(&args[1..]),
        Some("status") => status_command(&args[1..]),
        Some("conninfo") => conninfo_command(&args[1..]),
        Some("witness") => witness_command(&args[1..]),
        Some(command) if admin::COMMANDS.contains(&command) => admin_command(command, &args[1..]),
        Some(other) => {
            eprintln!("unknown command: {other}\n\n{USAGE}");
            ExitCode::from(2)
        }
    }
}

fn preflight_command(args: &[String]) -> ExitCode {
    let mut pgdata = std::env::var_os("PGDATA").map(PathBuf::from);
    let mut pg_rewind = PathBuf::from("pg_rewind");
    let mut pg_basebackup = PathBuf::from("pg_basebackup");
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match (arg.as_str(), args.next()) {
            ("-D" | "--pgdata", Some(value)) => pgdata = Some(value.into()),
            ("--pg-rewind", Some(value)) => pg_rewind = value.into(),
            ("--pg-basebackup", Some(value)) => pg_basebackup = value.into(),
            _ => {
                eprintln!("synod preflight: bad arguments\n\n{USAGE}");
                return ExitCode::from(2);
            }
        }
    }
    let Some(pgdata) = pgdata else {
        eprintln!("synod preflight: no data directory; pass -D or set PGDATA");
        return ExitCode::from(2);
    };
    let auto_reclone = status::config_setting(&pgdata, "synod.auto_reclone")
        .is_none_or(|v| matches!(v.to_ascii_lowercase().as_str(), "on" | "true" | "yes" | "1"));
    let clone_command = status::config_setting(&pgdata, "synod.clone_command");
    let options = preflight::Options {
        pgdata,
        pg_rewind,
        pg_basebackup,
        auto_reclone,
        clone_command,
    };
    match preflight::run(&options) {
        Ok(preflight::Outcome::NothingToDo) => ExitCode::SUCCESS,
        Ok(preflight::Outcome::Rewound { source }) => {
            println!("synod preflight: rewound from {source}; the node will start as a standby");
            ExitCode::SUCCESS
        }
        Ok(preflight::Outcome::Recloned {
            source,
            from_backup,
        }) => {
            if from_backup {
                println!(
                    "synod preflight: restored the data from a backup with synod.clone_command; the node will start as a standby and catch up from the archive"
                );
            } else {
                println!(
                    "synod preflight: copied the data afresh from {source}; the node will start as a standby"
                );
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("synod preflight: {e}");
            ExitCode::FAILURE
        }
    }
}

fn clone_command(args: &[String]) -> ExitCode {
    let usage_error = |message: &str| {
        eprintln!("synod clone: {message}\n\n{USAGE}");
        ExitCode::from(2)
    };
    let mut pgdata = std::env::var_os("PGDATA").map(PathBuf::from);
    let (mut source, mut node_id, mut node_name) = (None, None, None);
    let (mut local_address, mut replication_conninfo) = (None, None);
    let mut settings = Vec::new();
    let mut pg_basebackup = PathBuf::from("pg_basebackup");
    let mut target = None;
    let mut clone_command = None;
    let mut security = SecurityFlags::default();
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        let Some(value) = args.next() else {
            return usage_error(&format!("{arg} needs a value"));
        };
        match arg.as_str() {
            "-D" | "--pgdata" => pgdata = Some(value.into()),
            "--source" => source = Some(value.clone()),
            "--target" => target = Some(value.clone()),
            flag if security.take(flag, value) => {}
            "--node-id" => match value.parse() {
                Ok(id) => node_id = Some(id),
                Err(_) => return usage_error(&format!("--node-id {value:?} is not a number")),
            },
            "--node-name" => node_name = Some(value.clone()),
            "--local-address" => local_address = Some(value.clone()),
            "--replication-conninfo" => replication_conninfo = Some(value.clone()),
            "--set" => match value.split_once('=') {
                Some((name, v)) => settings.push((name.to_owned(), v.to_owned())),
                None => return usage_error(&format!("--set {value:?} is not name=value")),
            },
            "--pg-basebackup" => pg_basebackup = value.into(),
            "--clone-command" => clone_command = Some(value.clone()),
            other => return usage_error(&format!("unknown option {other}")),
        }
    }
    if source.is_some() && target.is_some() {
        return usage_error("give --source or --target, not both");
    }
    if source.is_some() && clone_command.is_some() {
        return usage_error("--source copies with pg_basebackup; --clone-command does not");
    }
    // With --target, the cluster tells the primary to copy from and its settings.
    let mut cluster_settings = None;
    if let Some(target) = &target {
        let status = security
            .transport(None)
            .and_then(|transport| status::fetch(target, &transport, Duration::from_secs(5)));
        let found = status.and_then(|status| {
            cluster_settings = Some(status.settings.clone().into_iter().collect());
            if clone_command.is_some() {
                Ok(None)
            } else {
                clone::primary_source(&status).map(Some)
            }
        });
        match found {
            Ok(found) => source = found,
            Err(e) => {
                eprintln!("synod clone: cannot find the primary through {target}: {e}");
                return ExitCode::FAILURE;
            }
        }
    }
    if source.is_none() && clone_command.is_none() {
        return usage_error("give --source, --target or --clone-command");
    }
    let (
        Some(pgdata),
        Some(node_id),
        Some(node_name),
        Some(local_address),
        Some(replication_conninfo),
    ) = (
        pgdata,
        node_id,
        node_name,
        local_address,
        replication_conninfo,
    )
    else {
        return usage_error(
            "-D, --node-id, --node-name, --local-address and --replication-conninfo are required",
        );
    };
    let options = clone::Options {
        pgdata,
        source,
        clone_command,
        cluster_settings,
        node_id,
        node_name,
        local_address,
        replication_conninfo,
        settings,
        pg_basebackup,
    };
    match clone::run(&options) {
        Ok(report) => {
            for warning in &report.warnings {
                eprintln!("synod clone: warning: {warning}");
            }
            println!(
                "synod clone: created {} for member {} ({}); start the server, then run \
                 SELECT synod.join()",
                options.pgdata.display(),
                options.node_id,
                options.node_name
            );
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("synod clone: {e}");
            ExitCode::FAILURE
        }
    }
}

fn restore_cmd(args: &[String]) -> ExitCode {
    let usage_error = |message: &str| {
        eprintln!("synod restore: {message}\n\n{USAGE}");
        ExitCode::from(2)
    };
    let mut pgdata = std::env::var_os("PGDATA").map(PathBuf::from);
    let (mut node_id, mut node_name, mut local_address, mut replication_conninfo) =
        (None, None, None, None);
    let (mut clone_command, mut target, mut target_timeline) = (None, None, None);
    let (mut settings, mut cluster_settings) = (Vec::new(), Vec::new());
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if arg == "--target-latest" {
            if target.replace(restore::Target::Latest).is_some() {
                return usage_error("give one recovery target");
            }
            continue;
        }
        let Some(value) = args.next() else {
            return usage_error(&format!("{arg} needs a value"));
        };
        let pair = |value: &str| {
            value
                .split_once('=')
                .map(|(n, v)| (n.to_owned(), v.to_owned()))
        };
        let new_target = match arg.as_str() {
            "--target-time" => Some(restore::Target::Time(value.clone())),
            "--target-lsn" => Some(restore::Target::Lsn(value.clone())),
            "--target-name" => Some(restore::Target::Name(value.clone())),
            "--target-xid" => Some(restore::Target::Xid(value.clone())),
            _ => None,
        };
        if let Some(new_target) = new_target {
            if target.replace(new_target).is_some() {
                return usage_error("give one recovery target");
            }
            continue;
        }
        match arg.as_str() {
            "-D" | "--pgdata" => pgdata = Some(value.into()),
            "--clone-command" => clone_command = Some(value.clone()),
            "--target-timeline" => target_timeline = Some(value.clone()),
            "--node-id" => match value.parse() {
                Ok(id) => node_id = Some(id),
                Err(_) => return usage_error(&format!("--node-id {value:?} is not a number")),
            },
            "--node-name" => node_name = Some(value.clone()),
            "--local-address" => local_address = Some(value.clone()),
            "--replication-conninfo" => replication_conninfo = Some(value.clone()),
            "--set" => match pair(value) {
                Some(setting) => settings.push(setting),
                None => return usage_error(&format!("--set {value:?} is not name=value")),
            },
            "--cluster-set" => match pair(value) {
                Some(setting) => cluster_settings.push(setting),
                None => return usage_error(&format!("--cluster-set {value:?} is not name=value")),
            },
            other => return usage_error(&format!("unknown option {other}")),
        }
    }
    let (
        Some(pgdata),
        Some(node_id),
        Some(node_name),
        Some(local_address),
        Some(replication_conninfo),
    ) = (
        pgdata,
        node_id,
        node_name,
        local_address,
        replication_conninfo,
    )
    else {
        return usage_error(
            "-D, --node-id, --node-name, --local-address and --replication-conninfo are required",
        );
    };
    let options = restore::Options {
        node: clone::Options {
            pgdata,
            source: None,
            clone_command,
            cluster_settings: None,
            node_id,
            node_name,
            local_address,
            replication_conninfo,
            settings,
            pg_basebackup: PathBuf::from("pg_basebackup"),
        },
        target,
        target_timeline,
        cluster_settings,
    };
    match restore::run(&options) {
        Ok(report) => {
            for warning in &report.warnings {
                eprintln!("synod restore: warning: {warning}");
            }
            println!(
                "synod restore: {} is ready to recover as member {} ({}) of a new cluster; start \
                 the server and, once it left recovery, run SELECT synod.bootstrap()",
                options.node.pgdata.display(),
                options.node.node_id,
                options.node.node_name
            );
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("synod restore: {e}");
            ExitCode::FAILURE
        }
    }
}

/// `--tls-ca`, `--tls-cert`, `--tls-key` and `--auth-secret-file`, when given.
#[derive(Default)]
struct SecurityFlags {
    ca: Option<PathBuf>,
    cert: Option<PathBuf>,
    key: Option<PathBuf>,
    secret: Option<PathBuf>,
}

impl SecurityFlags {
    const NAMES: [&str; 4] = ["--tls-ca", "--tls-cert", "--tls-key", "--auth-secret-file"];

    /// Takes `arg` if it is a security flag; returns whether it did.
    fn take(&mut self, arg: &str, value: &str) -> bool {
        let slot = match arg {
            "--tls-ca" => &mut self.ca,
            "--tls-cert" => &mut self.cert,
            "--tls-key" => &mut self.key,
            "--auth-secret-file" => &mut self.secret,
            _ => return false,
        };
        *slot = Some(value.into());
        true
    }

    /// The transport the flags describe. TLS flags and the secret flag each win over what the
    /// configuration in `pgdata`, when given, sets for its member.
    fn transport(&self, pgdata: Option<&Path>) -> Result<consensus::Transport, String> {
        let tls_given = self.ca.is_some() || self.cert.is_some() || self.key.is_some();
        let tls = match pgdata {
            Some(pgdata) if !tls_given => status::tls_from_config(pgdata)?,
            _ => consensus::Transport::from_files(
                self.ca.as_deref(),
                self.cert.as_deref(),
                self.key.as_deref(),
            )?,
        };
        let secret = match (&self.secret, pgdata) {
            (Some(file), _) => Some(consensus::ClusterSecret::from_file(file)?),
            (None, Some(pgdata)) => status::secret_from_config(pgdata)?,
            (None, None) => None,
        };
        Ok(tls.with_secret(secret))
    }
}

/// How to reach a member: `--address`, or `-D` (default $PGDATA) naming a data directory whose
/// configuration has synod.local_address, the synod.tls_* files and synod.auth_secret_file,
/// plus security flags.
struct Contact {
    address: Option<String>,
    pgdata: Option<PathBuf>,
    security: SecurityFlags,
}

impl Contact {
    fn new() -> Self {
        Contact {
            address: None,
            pgdata: std::env::var_os("PGDATA").map(PathBuf::from),
            security: SecurityFlags::default(),
        }
    }

    /// Takes `arg` and its value if it is a contact option; returns whether it did.
    fn take(&mut self, arg: &str, value: &str) -> bool {
        match arg {
            "--address" => self.address = Some(value.to_owned()),
            "-D" | "--pgdata" => self.pgdata = Some(value.into()),
            _ => return self.security.take(arg, value),
        }
        true
    }

    fn takes_value(arg: &str) -> bool {
        matches!(arg, "--address" | "-D" | "--pgdata") || SecurityFlags::NAMES.contains(&arg)
    }

    /// The member's status; on failure prints why and returns the exit code to use.
    fn fetch(&self, command: &str) -> Result<protocol::synod::v1::GetStatusResponse, ExitCode> {
        let (address, transport) = self.resolve(command)?;
        status::fetch(&address, &transport, Duration::from_secs(5)).map_err(|e| {
            eprintln!("synod {command}: {e}");
            ExitCode::from(3)
        })
    }

    /// The member's address and how to talk to it; on failure prints why and returns the
    /// exit code to use.
    fn resolve(&self, command: &str) -> Result<(String, consensus::Transport), ExitCode> {
        let fail = |e: &str| {
            eprintln!("synod {command}: {e}");
            ExitCode::from(2)
        };
        // Flags win; otherwise a data directory names the files its member uses.
        let transport = self
            .security
            .transport(self.pgdata.as_deref())
            .map_err(|e| fail(&e))?;
        let address = match (&self.address, &self.pgdata) {
            (Some(address), _) => address.clone(),
            (None, Some(pgdata)) => status::address_from_config(pgdata)
                .map_err(|e| fail(&format!("{e}; pass --address")))?,
            (None, None) => return Err(fail("pass --address or -D, or set PGDATA")),
        };
        Ok((address, transport))
    }
}

fn conninfo_command(args: &[String]) -> ExitCode {
    use cluster::routing::{ConninfoOptions, Target};
    let usage = |e: &str| {
        eprintln!("synod conninfo: {e}\n\n{USAGE}");
        ExitCode::from(2)
    };
    let mut contact = Contact::new();
    let mut options = ConninfoOptions::new(Target::Primary);
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--load-balance" => options.load_balance = true,
            "--uri" => options.uri = true,
            flag => {
                let Some(value) = args.next() else {
                    return usage(&format!("{flag} needs a value or is unknown"));
                };
                match flag {
                    "--target" => match value.parse() {
                        Ok(target) => options.target = target,
                        Err(e) => return usage(&e.to_string()),
                    },
                    "--dbname" => options.dbname = Some(value.clone()),
                    "--user" => options.user = Some(value.clone()),
                    "--zone" => options.zone = Some(value.clone()),
                    "--connect-timeout" => match value.parse::<u32>() {
                        Ok(0) => options.connect_timeout = None,
                        Ok(seconds) => options.connect_timeout = Some(seconds),
                        Err(_) => return usage("--connect-timeout takes seconds"),
                    },
                    flag if Contact::takes_value(flag) => {
                        contact.take(flag, value);
                    }
                    other => return usage(&format!("unknown option {other}")),
                }
            }
        }
    }
    let response = match contact.fetch("conninfo") {
        Ok(response) => response,
        Err(code) => return code,
    };
    let members: Vec<cluster::Member> = response
        .members
        .into_iter()
        .filter_map(|m| m.member)
        .filter_map(|m| cluster::Member::try_from(m).ok())
        .collect();
    let primary = response.epoch.map(|e| cluster::NodeId(e.primary_id));
    match cluster::routing::client_conninfo(&members, primary, &options) {
        Ok(conninfo) => {
            println!("{conninfo}");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("synod conninfo: {e}");
            ExitCode::FAILURE
        }
    }
}

fn admin_command(command: &str, args: &[String]) -> ExitCode {
    let fail = |failure: admin::Failure| {
        let usage = if failure.exit_code() == 2 {
            format!("\n\n{USAGE}")
        } else {
            String::new()
        };
        eprintln!("synod {command}: {}{usage}", failure.message());
        ExitCode::from(failure.exit_code())
    };
    let mut contact = Contact::new();
    let mut options = admin::Options::default();
    let mut rest = args.iter().cloned();
    while let Some(arg) = rest.next() {
        if Contact::takes_value(&arg) {
            let Some(value) = rest.next() else {
                return fail(admin::Failure::Usage(format!("{arg} needs a value")));
            };
            contact.take(&arg, &value);
            continue;
        }
        match options.take(&arg, &mut rest) {
            Ok(true) => {}
            Ok(false) => return fail(admin::Failure::Usage(format!("unknown option {arg}"))),
            Err(failure) => return fail(failure),
        }
    }
    if let Err(failure) = admin::check(command, &options) {
        return fail(failure);
    }
    let (address, transport) = match contact.resolve(command) {
        Ok(found) => found,
        Err(code) => return code,
    };
    let result = admin::Session::connect(&address, &transport)
        .and_then(|mut session| admin::run(command, &options, &mut session));
    match result {
        Ok(message) => {
            println!("{message}");
            ExitCode::SUCCESS
        }
        Err(failure) => fail(failure),
    }
}

fn status_command(args: &[String]) -> ExitCode {
    let mut contact = Contact::new();
    let mut json = false;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--json" => json = true,
            flag if Contact::takes_value(flag) => {
                let Some(value) = args.next() else {
                    eprintln!("synod status: {arg} needs a value\n\n{USAGE}");
                    return ExitCode::from(2);
                };
                contact.take(flag, value);
            }
            other => {
                eprintln!("synod status: unknown option {other}\n\n{USAGE}");
                return ExitCode::from(2);
            }
        }
    }
    let response = match contact.fetch("status") {
        Ok(response) => response,
        Err(code) => return code,
    };
    let view = status::view(&response);
    if json {
        match serde_json::to_string_pretty(&view) {
            Ok(text) => println!("{text}"),
            Err(e) => {
                eprintln!("synod status: {e}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        print!("{}", status::render_text(&view));
    }
    if view.health.healthy {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    }
}

fn witness_command(args: &[String]) -> ExitCode {
    let usage_error = |message: &str| {
        eprintln!("synod witness: {message}\n\n{USAGE}");
        ExitCode::from(2)
    };
    let (mut node_id, mut node_name, mut listen, mut data_dir) = (None, None, None, None);
    let mut advertise = None;
    let mut http = None;
    let (mut http_cert, mut http_key, mut http_allow) = (None, None, String::new());
    let mut seeds = Vec::new();
    let mut lease = cluster::lease::LeaseConfig::default();
    let mut security = SecurityFlags::default();
    let mut allow_insecure = false;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if arg == "--allow-insecure" {
            allow_insecure = true;
            continue;
        }
        let Some(value) = args.next() else {
            return usage_error(&format!("{arg} needs a value"));
        };
        let number = || {
            value
                .parse::<u64>()
                .map_err(|_| format!("{arg} {value:?} is not a number"))
        };
        match arg.as_str() {
            "--node-id" => match number() {
                Ok(id) => node_id = Some(id),
                Err(e) => return usage_error(&e),
            },
            "--node-name" => node_name = Some(value.clone()),
            "--listen" => match value.parse::<std::net::SocketAddr>() {
                Ok(addr) => listen = Some(addr),
                Err(_) => return usage_error(&format!("--listen {value:?} is not ip:port")),
            },
            "--data-dir" => data_dir = Some(PathBuf::from(value)),
            "--advertise" => advertise = Some(value.clone()),
            "--http" => match value.parse::<std::net::SocketAddr>() {
                Ok(addr) => http = Some(addr),
                Err(_) => return usage_error(&format!("--http {value:?} is not ip:port")),
            },
            "--http-cert" => http_cert = Some(PathBuf::from(value)),
            "--http-key" => http_key = Some(PathBuf::from(value)),
            "--http-allow" => http_allow = value.clone(),
            "--seed" => seeds.push(value.clone()),
            "--lease-time" => match number() {
                Ok(ms) => lease.lease_ms = ms,
                Err(e) => return usage_error(&e),
            },
            "--failover-timeout" => match number() {
                Ok(ms) => lease.failover_timeout_ms = ms,
                Err(e) => return usage_error(&e),
            },
            flag if security.take(flag, value) => {}
            other => return usage_error(&format!("unknown option {other}")),
        }
    }
    let (Some(node_id), Some(node_name), Some(listen), Some(data_dir)) =
        (node_id, node_name, listen, data_dir)
    else {
        return usage_error("--node-id, --node-name, --listen and --data-dir are required");
    };
    let transport = match security.transport(None) {
        Ok(transport) => transport,
        Err(e) => return usage_error(&e),
    };
    let http_tls = match (http_cert, http_key) {
        (None, None) => None,
        (Some(cert), Some(key)) => match consensus::HttpTls::from_files(&cert, &key) {
            Ok(tls) => Some(tls),
            Err(e) => return usage_error(&format!("--http-cert: {e}")),
        },
        _ => return usage_error("give both --http-cert and --http-key, or neither"),
    };
    let http_allow = match consensus::AllowList::parse(&http_allow) {
        Ok(allow) => allow,
        Err(e) => return usage_error(&format!("--http-allow: {e}")),
    };
    let options = witness::Options {
        node_id,
        node_name,
        listen,
        advertise,
        http,
        http_security: consensus::HttpSecurity {
            tls: http_tls,
            allow: http_allow,
        },
        data_dir,
        seeds,
        lease,
        transport,
        allow_insecure,
        secret_file: security.secret,
    };
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("synod witness: cannot create runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let result = runtime.block_on(witness::run(options, shutdown_signal(), |line| {
        println!("synod witness: {line}");
    }));
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("synod witness: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Completes on SIGINT or SIGTERM.
async fn shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    match signal(SignalKind::terminate()) {
        Ok(mut terminate) => {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = terminate.recv() => {}
            }
        }
        Err(_) => {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}
