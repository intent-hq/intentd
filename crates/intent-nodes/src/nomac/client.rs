use std::time::Duration;

use reqwest::{Method, Response, StatusCode};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::cloud::{
    CloudError, CloudErrorKind, ProcessExit, ProcessOutput, ProcessSpec, QuotaLimit, SecretString,
};

pub const DEFAULT_API_URL: &str = "https://nomac.app/api/v1";
/// Where intentd's release assets are downloaded from.
pub const DEFAULT_RELEASE_URL: &str = "https://github.com/intent-hq/intentd/releases/download";

/// Longest error message kept from a NoMac response.
const MAX_ERROR_MESSAGE: usize = 512;
/// Wait after a 429 that says nothing about when to come back.
const DEFAULT_RETRY_WAIT: Duration = Duration::from_secs(1);
/// Longest wait between two retries of a transient refusal.
const MAX_BACKOFF: Duration = Duration::from_secs(8);
/// NoMac holds a `?wait=` read at most this long.
const MAX_WAIT_SECS: u64 = 50;
/// A command NoMac runs for at most this long.
const MAX_JOB_SECS: u64 = 3600;

#[derive(Debug, Clone)]
pub struct NomacConfig {
    pub api_url: String,
    /// The base of intentd's release downloads, for the install and the
    /// image check.
    pub release_url: String,
    /// Budget for one quick REST call.
    pub request_timeout: Duration,
    pub connect_timeout: Duration,
    /// Budget for one command without its own timeout.
    pub command_timeout: Duration,
    /// How long transient refusals are retried before the call fails.
    pub retry_window: Duration,
    /// The first wait between two such retries; it doubles up to 8 s.
    pub retry_interval: Duration,
    /// Budget for a Mac to be ready, its wait for a free Mac included.
    pub ready_timeout: Duration,
    /// How long NoMac holds one `?wait=` read (at most 50 s).
    pub poll_wait: Duration,
    /// Seconds a start may wait in NoMac's line for a free Mac.
    pub queue_secs: u32,
    /// The most one Mac may cost before NoMac stops it, in USD
    /// micro-units.
    pub spend_cap_micro: u64,
}

impl Default for NomacConfig {
    fn default() -> Self {
        Self {
            api_url: DEFAULT_API_URL.into(),
            release_url: DEFAULT_RELEASE_URL.into(),
            request_timeout: Duration::from_secs(60),
            connect_timeout: Duration::from_secs(10),
            command_timeout: Duration::from_secs(900),
            retry_window: Duration::from_secs(120),
            retry_interval: Duration::from_secs(1),
            ready_timeout: Duration::from_secs(600),
            poll_wait: Duration::from_secs(20),
            queue_secs: 600,
            spend_cap_micro: 50_000_000,
        }
    }
}

/// Client for one NoMac account, authenticated with an API key.
#[derive(Debug)]
pub struct NomacClient {
    pub(super) http: reqwest::Client,
    pub(super) key: SecretString,
    pub(super) config: NomacConfig,
}

/// What a call is, for its error: the action a 403 names, and whether a
/// transient refusal may be sent again.
#[derive(Debug, Clone, Copy)]
pub(super) struct Call {
    pub action: &'static str,
    pub retry: bool,
}

impl Call {
    pub const fn new(action: &'static str) -> Self {
        Self {
            action,
            retry: true,
        }
    }

    pub const fn once(self) -> Self {
        Self {
            retry: false,
            ..self
        }
    }
}

/// The Mac a drive is on.
#[derive(Debug, Clone, Deserialize)]
pub(super) struct InUse {
    pub session_id: String,
    #[serde(default)]
    pub state: String,
}

/// The fields of a drive this adapter reads.
#[derive(Debug, Clone, Deserialize)]
pub(super) struct DriveBody {
    pub name: String,
    #[serde(default)]
    pub in_use: Option<InUse>,
    #[serde(default)]
    pub created_at: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct DriveReply {
    pub drive: DriveBody,
}

#[derive(Debug, Deserialize)]
pub(super) struct DriveList {
    #[serde(default)]
    pub drives: Vec<DriveBody>,
}

#[derive(Debug, Deserialize)]
pub(super) struct DriveDeleted {
    #[serde(default)]
    pub reset: bool,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(super) struct Activity {
    /// Epoch milliseconds when NoMac stops the Mac for its time limit.
    #[serde(default)]
    pub hard_deadline_at: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
pub(super) struct SessionDrive {
    pub name: String,
}

/// The fields of a session (a Mac) this adapter reads.
#[derive(Debug, Clone, Deserialize)]
pub(super) struct SessionBody {
    pub id: String,
    pub state: String,
    #[serde(default)]
    pub drive: Option<SessionDrive>,
    #[serde(default)]
    pub activity: Activity,
    #[serde(default)]
    pub failure_code: Option<String>,
    #[serde(default)]
    pub end_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct SessionReply {
    pub session: SessionBody,
}

/// A command NoMac ran or is running.
#[derive(Debug, Deserialize)]
pub(super) struct JobBody {
    pub id: String,
    #[serde(default)]
    pub state: String,
    #[serde(default)]
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub signal: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub stdout: Option<String>,
    #[serde(default)]
    pub stderr: Option<String>,
    #[serde(default)]
    pub output_truncated: bool,
}

impl JobBody {
    fn finished(&self) -> bool {
        self.exit_code.is_some()
            || self.signal.is_some()
            || matches!(
                self.state.as_str(),
                "exited" | "failed" | "cancelled" | "canceled" | "killed" | "timed_out" | "lost"
            )
    }
}

/// Whether a session's Mac is gone or going (its drive saves).
pub(super) fn ended(state: &str) -> bool {
    matches!(
        state,
        "stopping" | "stopped" | "failed" | "expired" | "ended"
    )
}

/// A refusal.
struct Refusal {
    status: u16,
    code: String,
    message: String,
    retry_after: Option<Duration>,
}

/// How a refusal is handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Handling {
    /// Wait and send the same call again, within the retry window.
    Retry,
    Fail(CloudErrorKind, bool),
}

fn handling(refusal: &Refusal) -> Handling {
    use CloudErrorKind as K;
    match (refusal.status, refusal.code.as_str()) {
        (_, "insufficient_credit" | "drive_limit_reached") | (402, _) => {
            Handling::Fail(K::Quota(QuotaLimit::Plan), false)
        }
        (_, "session_limit_reached") => Handling::Fail(K::Quota(QuotaLimit::Concurrency), false),
        (_, "capacity_unavailable") => Handling::Fail(K::NoCapacity, true),
        (401, _) => Handling::Fail(K::Unauthorized, false),
        (403, _) => Handling::Fail(K::PermissionDenied, false),
        (404 | 410, _) => Handling::Fail(K::NotFound, false),
        (400 | 422, _) => Handling::Fail(K::InvalidArgument, false),
        (409, _) => Handling::Fail(K::Conflict, true),
        (429, _) => Handling::Fail(K::Quota(QuotaLimit::Rate), true),
        (502..=504, _) => Handling::Retry,
        (500..=599, _) => Handling::Fail(K::Api, true),
        _ => Handling::Fail(K::Api, false),
    }
}

/// The current time, in epoch milliseconds.
pub(super) fn now_ms() -> u64 {
    u64::try_from(time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000)
        .unwrap_or_default()
}

impl NomacClient {
    /// # Errors
    ///
    /// [`CloudErrorKind::NotConfigured`] for an empty key,
    /// [`CloudErrorKind::Other`] when the HTTP client cannot be built.
    pub fn new(key: SecretString, config: NomacConfig) -> Result<Self, CloudError> {
        if key.is_empty() {
            return Err(CloudError::new(
                CloudErrorKind::NotConfigured,
                "the NoMac API key is not configured",
            ));
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "fixed cloud provider host (NoMac API); overrides are operator env or test-only"
        )]
        let http = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .tcp_keepalive(Duration::from_secs(15))
            .build()
            .map_err(|e| CloudError::new(CloudErrorKind::Other, e.to_string()))?;
        Ok(Self { http, key, config })
    }

    fn backoff(&self, attempt: u32) -> Duration {
        self.config
            .retry_interval
            .saturating_mul(1 << attempt.min(4))
            .min(MAX_BACKOFF)
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.config.api_url.trim_end_matches('/'))
    }

    /// The seconds one `?wait=` read is held.
    pub(super) fn wait_secs(&self) -> u64 {
        self.config.poll_wait.as_secs().clamp(0, MAX_WAIT_SECS)
    }

    /// Send a REST call with the bearer key, retrying transient refusals
    /// within the retry window, and map any other failure. `key` is the
    /// call's `Idempotency-Key`: a resend with it is answered with the
    /// first result.
    pub(super) async fn request(
        &self,
        call: Call,
        method: Method,
        path: &str,
        body: Option<&Value>,
        key: Option<&str>,
    ) -> Result<Response, CloudError> {
        let url = self.url(path);
        // A held read answers after its wait: give it that much more.
        let held = path
            .split_once("wait=")
            .and_then(|(_, rest)| rest.split('&').next()?.parse::<u64>().ok())
            .map_or(Duration::ZERO, Duration::from_secs);
        let timeout = self.config.request_timeout + held;
        let started = Instant::now();
        let mut attempt = 0;
        loop {
            let mut request = self
                .http
                .request(method.clone(), &url)
                .bearer_auth(self.key.expose())
                .timeout(timeout);
            if let Some(body) = body {
                request = request
                    .header("Content-Type", "application/json")
                    .body(body.to_string());
            }
            if let Some(key) = key {
                request = request.header("Idempotency-Key", key);
            }
            let response = match request.send().await {
                Ok(response) => response,
                Err(e) => {
                    let error = self.transport(&e);
                    let next = self.backoff(attempt);
                    if call.retry
                        && error.is_retryable()
                        && started.elapsed() + next <= self.config.retry_window
                    {
                        attempt += 1;
                        tokio::time::sleep(next).await;
                        continue;
                    }
                    return Err(error);
                }
            };
            if response.status().is_success() {
                return Ok(response);
            }
            let refusal = self.refusal(response).await;
            if let Some(wait) = self
                .retry_wait(&refusal, started, attempt)
                .filter(|_| call.retry)
            {
                attempt += 1;
                tokio::time::sleep(wait).await;
                continue;
            }
            return Err(Self::error(call, &refusal));
        }
    }

    /// How long to wait before sending a refused call again, or `None`
    /// when it fails now.
    fn retry_wait(&self, refusal: &Refusal, started: Instant, attempt: u32) -> Option<Duration> {
        let wait = match handling(refusal) {
            Handling::Retry | Handling::Fail(CloudErrorKind::Api, true) => self.backoff(attempt),
            Handling::Fail(CloudErrorKind::Quota(QuotaLimit::Rate), _) if attempt < 3 => {
                refusal.retry_after.unwrap_or(DEFAULT_RETRY_WAIT)
            }
            Handling::Fail(..) => return None,
        };
        (started.elapsed() + wait <= self.config.retry_window).then_some(wait)
    }

    pub(super) async fn get_json<T: DeserializeOwned>(
        &self,
        call: Call,
        path: &str,
    ) -> Result<T, CloudError> {
        let response = self.request(call, Method::GET, path, None, None).await?;
        parse(response, call.action).await
    }

    pub(super) async fn send_json<T: DeserializeOwned>(
        &self,
        call: Call,
        method: Method,
        path: &str,
        body: Option<&Value>,
        key: Option<&str>,
    ) -> Result<T, CloudError> {
        let response = self.request(call, method, path, body, key).await?;
        parse(response, call.action).await
    }

    /// Drive `name`, or `None` when the account has none of that name.
    pub(super) async fn drive(&self, name: &str) -> Result<Option<DriveBody>, CloudError> {
        validate_name(name)?;
        match self
            .get_json::<DriveReply>(Call::new("read-drive"), &format!("/mac/drives/{name}"))
            .await
        {
            Ok(reply) => Ok(Some(reply.drive)),
            Err(e) if e.is_not_found() => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub(super) async fn session(&self, id: &str, wait: u64) -> Result<SessionBody, CloudError> {
        validate_id(id)?;
        let path = if wait == 0 {
            format!("/mac/sessions/{id}")
        } else {
            format!("/mac/sessions/{id}?wait={wait}")
        };
        self.get_json::<SessionReply>(Call::new("read-session"), &path)
            .await
            .map(|reply| reply.session)
    }

    /// The ready Mac drive `name` is on.
    ///
    /// # Errors
    ///
    /// [`CloudErrorKind::NotFound`] when the drive is gone or on no ready
    /// Mac.
    pub(super) async fn ready_session(&self, name: &str) -> Result<String, CloudError> {
        let drive = self.drive(name).await?.ok_or_else(|| gone(name, "gone"))?;
        match drive.in_use {
            Some(on) if on.state == "ready" => Ok(on.session_id),
            Some(on) => Err(gone(name, &format!("on a Mac that is {}", on.state))),
            None => Err(gone(name, "on no Mac")),
        }
    }

    /// Wait until session `id` is ready.
    pub(super) async fn wait_ready(&self, id: &str) -> Result<SessionBody, CloudError> {
        let deadline = Instant::now() + self.config.ready_timeout;
        let mut wait = 0;
        loop {
            let session = self.session(id, wait).await?;
            match session.state.as_str() {
                "ready" => return Ok(session),
                state if ended(state) => {
                    let why = session
                        .failure_code
                        .or(session.end_reason)
                        .unwrap_or_else(|| state.to_owned());
                    return Err(CloudError::new(
                        CloudErrorKind::Other,
                        format!("the NoMac Mac {id} ended before it was ready: {why}"),
                    ));
                }
                _ => {}
            }
            if Instant::now() >= deadline {
                return Err(CloudError::new(
                    CloudErrorKind::Other,
                    format!(
                        "the NoMac Mac was not ready after {} s",
                        self.config.ready_timeout.as_secs()
                    ),
                )
                .retryable(true));
            }
            wait = self.wait_secs().max(1);
        }
    }

    /// Run `spec` on Mac `session`, with intentd's folders on the drive,
    /// and wait for it to end.
    ///
    /// # Errors
    ///
    /// [`CloudErrorKind::InvalidArgument`] for a user other than the Mac's
    /// own; [`CloudErrorKind::NotFound`] when the Mac is gone.
    pub(super) async fn job(
        &self,
        session: &str,
        spec: &ProcessSpec,
    ) -> Result<ProcessOutput, CloudError> {
        if let Some(user) = spec
            .user
            .as_deref()
            .filter(|u| *u != super::provider::RUN_AS)
        {
            return Err(CloudError::new(
                CloudErrorKind::InvalidArgument,
                format!("NoMac runs commands as the Mac's user only, not {user:?}"),
            ));
        }
        validate_id(session)?;
        let secs = spec
            .timeout
            .unwrap_or(self.config.command_timeout)
            .as_secs()
            .clamp(1, MAX_JOB_SECS);
        let mut argv = vec!["/bin/zsh".to_owned(), "-lc".to_owned(), WRAPPER.to_owned()];
        argv.push(spec.cmd.clone());
        argv.extend(spec.args.iter().cloned());
        let env: serde_json::Map<String, Value> = spec
            .envs
            .iter()
            .map(|(k, v)| (k.clone(), json!(v.expose())))
            .collect();
        let mut body = json!({ "argv": argv, "env": env, "timeout_seconds": secs });
        if let Some(cwd) = &spec.cwd {
            body["cwd"] = json!(cwd);
        }
        // The key makes a resend after a lost answer return the first run.
        let key = uuid::Uuid::new_v4().to_string();
        let wait = self.wait_secs();
        let path = format!("/mac/sessions/{session}/jobs?wait={wait}");
        let mut job: JobBody = self
            .send_json(
                Call::new("run-command"),
                Method::POST,
                &path,
                Some(&body),
                Some(&key),
            )
            .await?;
        let deadline = Instant::now() + Duration::from_secs(secs) + self.config.request_timeout;
        while !job.finished() {
            if Instant::now() >= deadline {
                return Err(CloudError::new(
                    CloudErrorKind::Other,
                    format!("the NoMac command did not end within {secs} s"),
                )
                .retryable(true));
            }
            validate_id(&job.id)?;
            let path = format!(
                "/mac/sessions/{session}/jobs/{}?wait={}",
                job.id,
                wait.max(1)
            );
            job = self.get_json(Call::new("read-command"), &path).await?;
        }
        Ok(output(job))
    }

    async fn refusal(&self, response: Response) -> Refusal {
        let status = response.status().as_u16();
        let retry_after = retry_after(&response);
        let bytes = response.bytes().await.unwrap_or_default();
        let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        let error = value.get("error").cloned().unwrap_or(Value::Null);
        let text = |key: &str| {
            error
                .get(key)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned()
        };
        let message = match text("message") {
            m if m.is_empty() && error.is_null() => {
                String::from_utf8_lossy(&bytes).trim().to_owned()
            }
            m => m,
        };
        Refusal {
            status,
            code: text("code"),
            message: self.scrub(&message),
            retry_after,
        }
    }

    fn error(call: Call, refusal: &Refusal) -> CloudError {
        let status = refusal.status;
        let action = call.action;
        let detail = if refusal.code.is_empty() {
            refusal.message.clone()
        } else {
            format!("{}: {}", refusal.code, refusal.message)
        };
        let (kind, retryable) = match handling(refusal) {
            Handling::Fail(kind, r) => (kind, r),
            Handling::Retry => (CloudErrorKind::Api, true),
        };
        let text = match kind {
            CloudErrorKind::Unauthorized => {
                format!("NoMac rejected the API key (HTTP {status}): {detail}")
            }
            _ => format!("NoMac refused {action} (HTTP {status}): {detail}"),
        };
        let mut error = CloudError::new(kind, text)
            .with_status(status)
            .with_retry_after(refusal.retry_after)
            .retryable(retryable);
        if kind == CloudErrorKind::PermissionDenied {
            error = error.with_action(action);
        }
        error
    }

    pub(super) fn transport(&self, error: &reqwest::Error) -> CloudError {
        let message = self.scrub(&error.to_string());
        if error.is_connect() || error.is_timeout() {
            CloudError::new(
                CloudErrorKind::Other,
                format!("NoMac is unreachable: {message}"),
            )
            .retryable(true)
        } else {
            CloudError::new(
                CloudErrorKind::Other,
                format!("the NoMac request failed: {message}"),
            )
        }
    }

    /// Remove the key from a server-supplied message, then bound its
    /// length.
    pub(super) fn scrub(&self, message: &str) -> String {
        scrub(message, self.key.expose())
    }
}

/// Runs a command with the machine's intentd first on `PATH` and its data
/// dir on the drive, so both survive a stop: `zsh -lc WRAPPER cmd args…`.
pub(super) const WRAPPER: &str = r#"export PATH="$HOME/drive/bin:$PATH"
export INTENTD_DATA_DIR="${INTENTD_DATA_DIR:-$HOME/drive/.intent}"
exec "$0" "$@""#;

fn output(job: JobBody) -> ProcessOutput {
    let (exit_code, exited, status) = match (job.exit_code, &job.signal) {
        (Some(code), _) => (code, true, format!("exit status {code}")),
        (None, Some(signal)) => (-1, false, format!("signal: {signal}")),
        (None, None) => (-1, false, job.state.clone()),
    };
    let error = (!exited).then(|| {
        job.reason
            .clone()
            .unwrap_or_else(|| format!("the NoMac command ended: {status}"))
    });
    ProcessOutput {
        pid: None,
        exit: ProcessExit {
            exit_code,
            exited,
            status,
            error,
        },
        stdout: job.stdout.unwrap_or_default().into_bytes(),
        stderr: job.stderr.unwrap_or_default().into_bytes(),
        truncated: job.output_truncated,
    }
}

pub(super) fn gone(name: &str, what: &str) -> CloudError {
    CloudError::new(
        CloudErrorKind::NotFound,
        format!("the NoMac drive {name} is {what}"),
    )
}

pub(super) fn scrub(message: &str, key: &str) -> String {
    let out = if key.is_empty() {
        message.to_owned()
    } else {
        message.replace(key, "<redacted>")
    };
    out.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(MAX_ERROR_MESSAGE)
        .collect()
}

fn retry_after(response: &Response) -> Option<Duration> {
    if response.status() != StatusCode::TOO_MANY_REQUESTS {
        return None;
    }
    response
        .headers()
        .get("retry-after")?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

pub(super) async fn parse<T: DeserializeOwned>(
    response: Response,
    what: &str,
) -> Result<T, CloudError> {
    let bytes = response.bytes().await.map_err(|e| {
        CloudError::new(
            CloudErrorKind::Other,
            format!("the NoMac response broke off: {}", e.without_url()),
        )
    })?;
    serde_json::from_slice(&bytes).map_err(|e| {
        CloudError::new(
            CloudErrorKind::Other,
            format!(
                "unexpected NoMac {what} response: malformed at line {} column {}",
                e.line(),
                e.column()
            ),
        )
    })
}

/// A session or job id, safe in a path.
fn validate_id(id: &str) -> Result<(), CloudError> {
    let ok = !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'));
    if ok {
        Ok(())
    } else {
        Err(CloudError::new(
            CloudErrorKind::Other,
            format!("NoMac returned a bad id {id:?}"),
        ))
    }
}

/// A drive name as NoMac takes it: 1-64 of `A-Z a-z 0-9 . _ : @ -`,
/// starting with a letter or digit.
pub(super) fn validate_name(name: &str) -> Result<(), CloudError> {
    let ok = (1..=64).contains(&name.len())
        && name
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'@' | b'-'));
    if ok {
        Ok(())
    } else {
        Err(CloudError::new(
            CloudErrorKind::InvalidArgument,
            format!("bad NoMac drive name {name:?}"),
        ))
    }
}
