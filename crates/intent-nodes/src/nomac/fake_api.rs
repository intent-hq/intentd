//! The one model of the NoMac API that every fake uses: the unit fake
//! server ([`super::fake_server`]) and the e2e fake in intentd's tests. It
//! answers REST calls and the release download check, and checks command
//! calls; the caller runs a command.
//!
//! Behaviour it copies from the real API (seen 2026-12-20): a wrong key is
//! `401` `invalid_api_key`; a start answers `202` with a `queued` Mac,
//! which a read later finds `ready`; a start on a drive that is on a
//! running Mac is `409` `drive_in_use`, or that Mac with `reuse: true`
//! (`reused: true`); a start makes a named drive the first time; no
//! credit is `402` `insufficient_credit`; too many Macs at once is `409`
//! `session_limit_reached`; a stop answers `202` and the drive saves; a
//! drive answers `in_use` with its Mac's id and state; deleting a drive
//! no Mac holds answers `reset: true`, a missing one `reset: false`; a
//! missing drive is `404` `drive_not_found`, a missing Mac `404`
//! `session_not_found`; an unknown member is `400` `invalid_request`.

use std::collections::HashMap;

use serde_json::{json, Value};

/// The key a fake accepts unless a test sets another.
pub const FIXTURE_KEY: &str = "nmk_fixture0000000000000000000000";

/// One answer: an HTTP status and a JSON body (`Null` for none).
#[derive(Debug, Clone, PartialEq)]
pub struct Reply {
    pub status: u16,
    pub body: Value,
}

impl Reply {
    #[must_use]
    pub fn ok(body: Value) -> Self {
        Self { status: 200, body }
    }

    /// The REST error envelope.
    #[must_use]
    pub fn error(status: u16, code: &str, message: &str) -> Self {
        Self {
            status,
            body: json!({ "error": { "code": code, "message": message } }),
        }
    }

    #[must_use]
    pub fn empty(status: u16) -> Self {
        Self {
            status,
            body: Value::Null,
        }
    }
}

/// What happened to a drive, for a harness that runs its processes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// A new, empty drive.
    Created(String),
    /// A Mac started with the drive: no processes yet, the drive's files.
    Started(String),
    /// Its Mac stopped: processes end, the drive saves.
    Stopped(String),
    Deleted(String),
}

#[derive(Debug, Clone)]
pub struct Drive {
    pub name: String,
    pub created_at: String,
    /// The Mac it is on.
    pub in_use: Option<String>,
    /// Saves so far.
    pub version: u32,
}

#[derive(Debug, Clone)]
pub struct Session {
    pub id: String,
    pub drive: String,
    pub state: String,
    pub created_at: String,
    /// Epoch milliseconds of the Mac's time limit.
    pub hard_deadline_at: u64,
    pub limits: Value,
    /// Commands run on it.
    pub commands: usize,
}

impl Session {
    fn json(&self) -> Value {
        json!({
            "id": self.id,
            "generation": 1,
            "state": self.state,
            "profile": "standard",
            "limits": self.limits,
            "activity": {
                "hard_deadline_at": self.hard_deadline_at,
                "idle_deadline_at": null,
                "idle_policy": "stop_when_idle",
                "state": "idle",
            },
            "created_at": self.created_at,
            "ready_at": (self.state == "ready").then(|| self.created_at.clone()),
            "cleanup_confirmed": self.state == "stopped",
            "failure_code": null,
            "end_reason": null,
            "access": { "drive": self.drive, "prompts": "auto", "gatekeeper": "off" },
            "drive": { "name": self.drive, "path": "/Users/agent/drive", "state": "mounted" },
        })
    }

    fn live(&self) -> bool {
        matches!(self.state.as_str(), "queued" | "starting" | "ready")
    }
}

/// A command the server should run, as checked here.
#[derive(Debug, Clone)]
pub struct JobStart {
    pub session: String,
    pub drive: String,
    pub argv: Vec<String>,
    pub env: Vec<(String, String)>,
    pub cwd: Option<String>,
}

/// The model of one NoMac account.
pub struct NomacApi {
    pub key: String,
    pub drives: Vec<Drive>,
    pub sessions: Vec<Session>,
    /// intentd versions with a macOS release asset.
    pub releases: Vec<String>,
    /// Whether the account has credit.
    pub credit: bool,
    /// Most Macs at once.
    pub max_macs: usize,
    /// Every call to `/me`.
    pub key_checks: usize,
    jobs: HashMap<String, Value>,
    replies: HashMap<String, Reply>,
    events: Vec<Event>,
    next_id: usize,
}

fn now_iso() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default()
}

fn now_ms() -> u64 {
    u64::try_from(time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000)
        .unwrap_or_default()
}

fn valid_drive(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'@' | b'-'))
}

fn not_found_session() -> Reply {
    Reply::error(404, "session_not_found", "Session not found")
}

impl NomacApi {
    #[must_use]
    pub fn new(key: &str) -> Self {
        Self {
            key: key.to_owned(),
            drives: Vec::new(),
            sessions: Vec::new(),
            releases: vec![env!("CARGO_PKG_VERSION").to_owned()],
            credit: true,
            max_macs: 2,
            key_checks: 0,
            jobs: HashMap::new(),
            replies: HashMap::new(),
            events: Vec::new(),
            next_id: 0,
        }
    }

    pub fn drain_events(&mut self) -> Vec<Event> {
        std::mem::take(&mut self.events)
    }

    fn id(&mut self, prefix: &str) -> String {
        self.next_id += 1;
        format!("{prefix}_fx{:030}", self.next_id)
    }

    #[must_use]
    pub fn drive(&self, name: &str) -> Option<&Drive> {
        self.drives.iter().find(|d| d.name == name)
    }

    #[must_use]
    pub fn session(&self, id: &str) -> Option<&Session> {
        self.sessions.iter().find(|s| s.id == id)
    }

    pub fn session_mut(&mut self, id: &str) -> Option<&mut Session> {
        self.sessions.iter_mut().find(|s| s.id == id)
    }

    /// The Mac drive `name` is on.
    #[must_use]
    pub fn session_of(&self, name: &str) -> Option<&Session> {
        let id = self.drive(name)?.in_use.as_deref()?;
        self.session(id)
    }

    /// Stop drive `name`'s Mac, as NoMac does at its idle or time limit.
    pub fn time_out(&mut self, name: &str) {
        if let Some(id) = self.drive(name).and_then(|d| d.in_use.clone()) {
            self.stop(&id);
        }
    }

    fn stop(&mut self, id: &str) {
        let Some(session) = self.sessions.iter_mut().find(|s| s.id == id) else {
            return;
        };
        if !session.live() {
            return;
        }
        session.state = "stopped".into();
        let drive = session.drive.clone();
        if let Some(d) = self.drives.iter_mut().find(|d| d.name == drive) {
            d.in_use = None;
            d.version += 1;
        }
        self.events.push(Event::Stopped(drive));
    }

    fn drive_json(&self, drive: &Drive) -> Value {
        let in_use = drive.in_use.as_ref().and_then(|id| {
            self.session(id)
                .map(|s| json!({ "session_id": s.id, "state": s.state }))
        });
        json!({
            "id": format!("drv_{}", drive.name.len()),
            "name": drive.name,
            "default": false,
            "kind": "named",
            "path": "/Users/agent/drive",
            "size_bytes": 21_474_836_480_u64,
            "used_bytes": 0,
            "version": drive.version,
            "in_use": in_use,
            "saving": null,
            "created_at": drive.created_at,
        })
    }

    /// Answer a REST call: `path` is after the API base, with its query.
    pub fn handle(
        &mut self,
        method: &str,
        path: &str,
        bearer: Option<&str>,
        key: Option<&str>,
        body: Option<&Value>,
    ) -> Reply {
        if bearer != Some(self.key.as_str()) {
            return Reply::error(401, "invalid_api_key", "API key is malformed");
        }
        let route = path.split('?').next().unwrap_or_default();
        let parts: Vec<&str> = route.trim_matches('/').split('/').collect();
        let cache = key.map(|k| format!("{method} {route} {k}"));
        if let Some(reply) = cache.as_ref().and_then(|k| self.replies.get(k)) {
            return reply.clone();
        }
        let reply = match (method, parts.as_slice()) {
            ("GET", ["me"]) => {
                self.key_checks += 1;
                Reply::ok(json!({ "org": { "id": "org_fixture", "name": "Personal" } }))
            }
            ("POST", ["mac", "sessions"]) => self.start(body.unwrap_or(&Value::Null)),
            ("GET", ["mac", "sessions", id]) => self.read_session(id),
            ("DELETE", ["mac", "sessions", id]) => {
                if self.session(id).is_none() {
                    not_found_session()
                } else {
                    self.stop(id);
                    Reply {
                        status: 202,
                        body: json!({ "session": self.session(id).map(Session::json) }),
                    }
                }
            }
            ("POST", ["mac", "sessions", id, "extend"]) => {
                self.extend(id, body.unwrap_or(&Value::Null))
            }
            ("GET", ["mac", "sessions", _, "jobs", job]) => match self.jobs.get(*job) {
                Some(job) => Reply::ok(job.clone()),
                None => Reply::error(404, "job_not_found", "Job not found"),
            },
            ("GET", ["mac", "drives"]) => {
                let drives: Vec<Value> = self.drives.iter().map(|d| self.drive_json(d)).collect();
                Reply::ok(json!({ "drives": drives, "limit": 10, "available": true }))
            }
            ("GET", ["mac", "drives", name]) => match self.drive(name) {
                Some(drive) => Reply::ok(json!({ "drive": self.drive_json(drive) })),
                None => Reply::error(
                    404,
                    "drive_not_found",
                    &format!("This account has no drive {name}."),
                ),
            },
            ("DELETE", ["mac", "drives", name]) => self.delete_drive(name),
            _ => Reply::error(404, "not_found", "Not found"),
        };
        if let Some(k) = cache {
            if reply.status < 400 {
                self.replies.insert(k, reply.clone());
            }
        }
        reply
    }

    fn start(&mut self, body: &Value) -> Reply {
        let known = [
            "access",
            "limits",
            "queue_seconds",
            "reuse",
            "label",
            "public_key",
        ];
        if let Some(extra) = body
            .as_object()
            .and_then(|o| o.keys().find(|k| !known.contains(&k.as_str())))
        {
            return Reply::error(
                400,
                "invalid_request",
                &format!("Check the request fields. Unrecognized key: \"{extra}\"."),
            );
        }
        if body["limits"]["idle_timeout_seconds"]
            .as_u64()
            .is_some_and(|s| s > 3600)
        {
            return Reply::error(
                400,
                "invalid_request",
                "Check the request fields. limits.idle_timeout_seconds: Too big: expected number to be <=3600.",
            );
        }
        if body["queue_seconds"].as_u64().is_some_and(|s| s < 300) {
            return Reply::error(
                400,
                "invalid_request",
                "Check the request fields. queue_seconds: Too small: expected number to be >=300.",
            );
        }
        if body["limits"]["spend_cap_microunits"].is_number() {
            return Reply::error(
                400,
                "invalid_request",
                "Check the request fields. limits.spend_cap_microunits: Invalid input: expected string, received number.",
            );
        }
        let Some(name) = body["access"]["drive"].as_str().map(str::to_owned) else {
            return Reply::error(400, "invalid_request", "this fake needs access.drive");
        };
        if !valid_drive(&name) {
            return Reply::error(
                400,
                "invalid_request",
                "Check the request fields. access.drive: a drive name is 1 to 64 of A-Z a-z 0-9 . _ : @ -, starting with a letter or digit, or account, or none.",
            );
        }
        if let Some(on) = self.session_of(&name).filter(|s| s.live()) {
            if body["reuse"] == json!(true) {
                return Reply::ok(json!({ "session": on.json(), "reused": true }));
            }
            return Reply::error(
                409,
                "drive_in_use",
                &format!("Drive {name} is on Mac {}", on.id),
            );
        }
        if !self.credit {
            return Reply::error(402, "insufficient_credit", "No Mac credit yet.");
        }
        if self.sessions.iter().filter(|s| s.live()).count() >= self.max_macs {
            return Reply::error(
                409,
                "session_limit_reached",
                "The account's Macs at once are all in use.",
            );
        }
        if self.drive(&name).is_none() {
            self.drives.push(Drive {
                name: name.clone(),
                created_at: now_iso(),
                in_use: None,
                version: 0,
            });
            self.events.push(Event::Created(name.clone()));
        }
        let id = self.id("ses");
        let max = body["limits"]["max_duration_seconds"]
            .as_u64()
            .unwrap_or(7200);
        let session = Session {
            id: id.clone(),
            drive: name.clone(),
            state: "queued".into(),
            created_at: now_iso(),
            hard_deadline_at: now_ms() + max * 1000,
            limits: body["limits"].clone(),
            commands: 0,
        };
        let json = session.json();
        self.sessions.push(session);
        if let Some(d) = self.drives.iter_mut().find(|d| d.name == name) {
            d.in_use = Some(id);
        }
        self.events.push(Event::Started(name));
        Reply {
            status: 202,
            body: json!({ "session": json, "replayed": false }),
        }
    }

    /// A queued Mac is ready by its next read.
    fn read_session(&mut self, id: &str) -> Reply {
        let Some(session) = self.session_mut(id) else {
            return not_found_session();
        };
        if session.state == "queued" {
            session.state = "ready".into();
        }
        Reply::ok(json!({ "session": session.json() }))
    }

    fn extend(&mut self, id: &str, body: &Value) -> Reply {
        if let Some(extra) = body
            .as_object()
            .and_then(|o| o.keys().find(|k| k.as_str() != "minutes"))
        {
            return Reply::error(
                400,
                "invalid_request",
                &format!("Check the request fields. Unrecognized key: \"{extra}\"."),
            );
        }
        let minutes = body["minutes"].as_u64().unwrap_or(60);
        let Some(session) = self.session_mut(id) else {
            return not_found_session();
        };
        if !session.live() {
            return Reply::error(409, "session_stopped", "The Mac has stopped.");
        }
        session.hard_deadline_at += minutes * 60_000;
        Reply::ok(json!({ "session": session.json() }))
    }

    fn delete_drive(&mut self, name: &str) -> Reply {
        let Some(drive) = self.drive(name) else {
            return Reply::ok(json!({
                "reset": false,
                "message": format!("The account has no drive {name}."),
            }));
        };
        if drive.in_use.is_some() {
            return Reply::error(409, "drive_in_use", &format!("Drive {name} is on a Mac."));
        }
        self.drives.retain(|d| d.name != name);
        self.events.push(Event::Deleted(name.to_owned()));
        Reply::ok(json!({ "reset": true, "name": name }))
    }

    /// Check a command for Mac `id`: the job to run, or the answer to give
    /// now.
    ///
    /// # Errors
    ///
    /// The first answer to a resend with the same `key`, or the refusal of
    /// a wrong key, an unknown Mac, one not ready, or a body without
    /// `argv`.
    pub fn job_start(
        &mut self,
        id: &str,
        bearer: Option<&str>,
        key: Option<&str>,
        body: &Value,
    ) -> Result<JobStart, Reply> {
        if bearer != Some(self.key.as_str()) {
            return Err(Reply::error(401, "invalid_api_key", "API key is malformed"));
        }
        if let Some(reply) = key.and_then(|k| self.replies.get(&format!("job {k}"))) {
            return Err(reply.clone());
        }
        let Some(session) = self.session_mut(id) else {
            return Err(not_found_session());
        };
        if session.state != "ready" {
            return Err(Reply::error(
                409,
                "session_not_ready",
                &format!("The Mac is {}.", session.state),
            ));
        }
        session.commands += 1;
        let drive = session.drive.clone();
        let argv: Vec<String> = body["argv"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        if argv.is_empty() {
            return Err(Reply::error(400, "invalid_request", "argv is required"));
        }
        let env = body["env"]
            .as_object()
            .map(|o| {
                o.iter()
                    .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned())))
                    .collect()
            })
            .unwrap_or_default();
        Ok(JobStart {
            session: id.to_owned(),
            drive,
            argv,
            env,
            cwd: body["cwd"].as_str().map(str::to_owned),
        })
    }

    /// Record a finished command (sent with `key`) and answer it.
    pub fn job_done(&mut self, key: Option<&str>, exit: i32, stdout: &str, stderr: &str) -> Reply {
        let id = self.id("job");
        let job = json!({
            "id": id,
            "state": "exited",
            "exit_code": exit,
            "signal": null,
            "reason": null,
            "stdout": stdout,
            "stderr": stderr,
            "output_truncated": false,
        });
        self.jobs.insert(id, job.clone());
        let reply = Reply::ok(job);
        if let Some(key) = key {
            self.replies.insert(format!("job {key}"), reply.clone());
        }
        reply
    }

    /// The release download check: `path` is after the release base.
    #[must_use]
    pub fn release(&self, path: &str) -> Reply {
        let found = path
            .trim_matches('/')
            .split('/')
            .next()
            .and_then(|tag| tag.strip_prefix('v'))
            .is_some_and(|version| self.releases.iter().any(|r| r == version));
        Reply::empty(if found { 200 } else { 404 })
    }
}
