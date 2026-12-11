//! User callbacks (`synod.callback`): a script run when this node starts, changes role or
//! stops, to move a virtual IP, update service discovery or alert.
//!
//! The call is Patroni's, so its scripts work unchanged: `<script> <action> <role> <cluster>`
//! with action `on_start`, `on_role_change` or `on_stop` and role `primary`, `replica` or
//! `demoted`. More comes in the environment: `SYNOD_ACTION`, `SYNOD_ROLE`, `SYNOD_CLUSTER`,
//! `SYNOD_NODE`, `SYNOD_NODE_ID`, `SYNOD_ZONE`, `SYNOD_PRIMARY`, `SYNOD_TIMELINE` and `PGDATA`.
//!
//! Scripts run one at a time, in order, on a thread of their own, each for at most
//! `synod.callback_timeout`; their output goes to `$PGDATA/pg_synod/callback.log`, so a script
//! that leaves a background process behind holding its output does not hold anything up.
//! When this node is fenced or stops, the worker waits for that callback before it goes on,
//! so a virtual IP is released before the server shuts down.

use std::fs::{self, File, OpenOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// callback.log is moved to callback.log.1 once it is larger than this.
const LOG_LIMIT: u64 = 1 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Primary,
    Replica,
    /// Fenced, about to shut down and come back as a standby.
    Demoted,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Primary => "primary",
            Role::Replica => "replica",
            Role::Demoted => "demoted",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Start,
    RoleChange,
    Stop,
}

impl Action {
    pub fn as_str(self) -> &'static str {
        match self {
            Action::Start => "on_start",
            Action::RoleChange => "on_role_change",
            Action::Stop => "on_stop",
        }
    }
}

/// What a callback is told about the cluster besides its role.
#[derive(Debug, Clone, Default)]
pub struct Context {
    pub cluster: String,
    pub node: String,
    pub node_id: u64,
    pub zone: String,
    /// Name of the cluster's primary, if any.
    pub primary: String,
    pub timeline: u32,
}

/// One run of the script.
#[derive(Debug, Clone)]
pub struct Job {
    pub script: PathBuf,
    pub action: Action,
    pub role: Role,
    pub context: Context,
    pub data_dir: PathBuf,
    pub timeout: Duration,
}

/// How a run went, for the server log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    pub ok: bool,
    pub message: String,
}

/// Runs `job` and waits for it, killing it at its timeout.
pub fn run(job: &Job) -> Outcome {
    let what = format!(
        "callback {} {} {}",
        job.script.display(),
        job.action.as_str(),
        job.role.as_str()
    );
    let started = Instant::now();
    let mut log = match open_log(&job.data_dir) {
        Ok(log) => log,
        Err(e) => return failed(format!("{what}: cannot open pg_synod/callback.log: {e}")),
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let _ = writeln!(
        log,
        "-- {now} {} {}",
        job.action.as_str(),
        job.role.as_str()
    );
    let output = |log: &File| log.try_clone().map(Stdio::from);
    let (Ok(stdout), Ok(stderr)) = (output(&log), output(&log)) else {
        return failed(format!("{what}: cannot share pg_synod/callback.log"));
    };
    let c = &job.context;
    let spawned = Command::new(&job.script)
        .args([job.action.as_str(), job.role.as_str(), c.cluster.as_str()])
        .env("SYNOD_ACTION", job.action.as_str())
        .env("SYNOD_ROLE", job.role.as_str())
        .env("SYNOD_CLUSTER", &c.cluster)
        .env("SYNOD_NODE", &c.node)
        .env("SYNOD_NODE_ID", c.node_id.to_string())
        .env("SYNOD_ZONE", &c.zone)
        .env("SYNOD_PRIMARY", &c.primary)
        .env("SYNOD_TIMELINE", c.timeline.to_string())
        .env("PGDATA", &job.data_dir)
        .current_dir(&job.data_dir)
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(stderr)
        .spawn();
    let mut child = match spawned {
        Ok(child) => child,
        Err(e) => return failed(format!("{what}: cannot run it: {e}")),
    };
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Ok(status),
            Ok(None) if started.elapsed() >= job.timeout => {
                let _ = child.kill();
                let _ = child.wait();
                break Err(format!("killed after {} s", job.timeout.as_secs_f64()));
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(20)),
            Err(e) => break Err(e.to_string()),
        }
    };
    let took = started.elapsed().as_secs_f64();
    match status {
        Ok(status) if status.success() => Outcome {
            ok: true,
            message: format!("{what} finished in {took:.1} s"),
        },
        Ok(status) => failed(format!(
            "{what} {} after {took:.1} s; its output is in pg_synod/callback.log",
            describe(status)
        )),
        Err(e) => failed(format!(
            "{what} {e}; its output is in pg_synod/callback.log"
        )),
    }
}

fn failed(message: String) -> Outcome {
    Outcome { ok: false, message }
}

fn describe(status: ExitStatus) -> String {
    match status.code() {
        Some(code) => format!("exited with code {code}"),
        None => format!("ended by {status}"),
    }
}

/// Opens callback.log for appending, rotating it when large, with a header for this run.
fn open_log(data_dir: &Path) -> std::io::Result<File> {
    let dir = data_dir.join("pg_synod");
    fs::create_dir_all(&dir)?;
    let path = dir.join("callback.log");
    if fs::metadata(&path).is_ok_and(|m| m.len() > LOG_LIMIT) {
        fs::rename(&path, dir.join("callback.log.1"))?;
    }
    OpenOptions::new().create(true).append(true).open(path)
}

/// The script runner: a thread that runs jobs in order, and what the worker knows about the
/// role it last reported.
pub struct Callbacks {
    jobs: Sender<(Job, Option<Sender<()>>)>,
    outcomes: Arc<Mutex<Vec<Outcome>>>,
    /// The role last reported, or the one this node had when the script was unset.
    role: Option<Role>,
    stopped: bool,
}

impl Callbacks {
    pub fn new() -> Callbacks {
        let (jobs, queue) = mpsc::channel();
        let outcomes = Arc::new(Mutex::new(Vec::new()));
        let shared = outcomes.clone();
        std::thread::Builder::new()
            .name("pg_synod-callbacks".into())
            .spawn(move || runner(&queue, &shared))
            .expect("cannot start the callback thread");
        Callbacks {
            jobs,
            outcomes,
            role: None,
            stopped: false,
        }
    }

    /// Reports this node's current role: `on_start` the first time, `on_role_change` when it
    /// differs from the last one reported.
    pub fn observe(&mut self, role: Role, job: impl FnOnce(Action, Role) -> Option<Job>) {
        let action = match self.role {
            None => Action::Start,
            Some(last) if last == role => return,
            Some(_) => Action::RoleChange,
        };
        self.role = Some(role);
        if let Some(job) = job(action, role) {
            let _ = self.jobs.send((job, None));
        }
    }

    /// This node is fenced: reports `demoted` and waits until the script has run, at most
    /// its timeout.
    pub fn demote(&mut self, job: impl FnOnce(Action, Role) -> Option<Job>) {
        if self.role == Some(Role::Demoted) || self.stopped {
            return;
        }
        self.role = Some(Role::Demoted);
        if let Some(job) = job(Action::RoleChange, Role::Demoted) {
            self.run_and_wait(job);
        }
    }

    /// The server is about to stop: reports `on_stop` with the current role, once, and waits
    /// until the script has run, at most its timeout.
    pub fn stop(&mut self, job: impl FnOnce(Action, Role) -> Option<Job>) {
        let Some(role) = self.role.filter(|_| !self.stopped) else {
            return;
        };
        self.stopped = true;
        if let Some(job) = job(Action::Stop, role) {
            self.run_and_wait(job);
        }
    }

    fn run_and_wait(&self, job: Job) {
        // Earlier jobs run first; allow for the queue ahead of this one too.
        let wait = job.timeout * 2;
        let (done, finished) = mpsc::channel();
        if self.jobs.send((job, Some(done))).is_ok() {
            let _ = finished.recv_timeout(wait);
        }
    }

    /// Outcomes since the last call, for the worker to log from its main thread.
    pub fn take_outcomes(&self) -> Vec<Outcome> {
        std::mem::take(&mut *self.outcomes.lock().expect("callback outcomes lock"))
    }
}

fn runner(queue: &Receiver<(Job, Option<Sender<()>>)>, outcomes: &Mutex<Vec<Outcome>>) {
    // PostgreSQL's signal handlers must only run on the worker's main thread.
    crate::worker::block_signals();
    while let Ok((job, done)) = queue.recv() {
        let outcome = run(&job);
        if let Ok(mut log) = open_log(&job.data_dir) {
            let _ = writeln!(log, "-- {}", outcome.message);
        }
        outcomes
            .lock()
            .expect("callback outcomes lock")
            .push(outcome);
        if let Some(done) = done {
            let _ = done.send(());
        }
    }
}
