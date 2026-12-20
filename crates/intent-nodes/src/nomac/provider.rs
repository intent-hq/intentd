//! [`NomacClient`] as a [`CloudProvider`]: a machine is a named drive, a
//! running machine is a ready Mac (session) with that drive, pause stops
//! the Mac (the drive saves), and a resume starts a new Mac on the drive.

use std::collections::BTreeMap;

use reqwest::Method;
use serde_json::{json, Value};
use tokio::time::Instant;

use super::client::{ended, gone, now_ms, Call, DriveDeleted, DriveList, SessionReply};
use super::{
    drive_name, parse_drive_name, release_asset_url, NomacClient, BACKEND_ID_TAG,
    CLOUD_PROVIDER_NOMAC, ENTRY_ID_TAG,
};
use crate::cloud::{
    CloudError, CloudErrorKind, CloudFuture, CloudInstance, CloudProvider, Connected,
    CreateInstance, InstanceState, ListInstances, ListedInstance, ProcessOutput, ProcessSpec,
    SecretString,
};

/// The Mac's only account.
pub const RUN_AS: &str = "agent";

/// NoMac's longest idle time; the backend's renewal keeps a used Mac
/// from it.
const IDLE_SECS: u32 = 3600;

/// The time limit of a new Mac unless the request sets one.
const DEFAULT_TIMEOUT_SECS: u32 = 30 * 60;

/// Installs intentd `$INTENT_VERSION` (with tailcat beside it) in the
/// drive's `bin` from `$INTENT_RELEASE_URL`, unless the `intentd` first on
/// `PATH` is already that version.
const INSTALL_SCRIPT: &str = r#"set -eu
want="intentd $INTENT_VERSION"
if command -v intentd >/dev/null 2>&1 && [ "$(intentd --version 2>/dev/null)" = "$want" ]; then
  exit 0
fi
bin="$HOME/drive/bin"
mkdir -p "$bin"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL --retry 3 "$INTENT_RELEASE_URL" | tar -xJ -C "$tmp"
src="$tmp/intentd-aarch64-apple-darwin"
cp "$src/intentd" "$src/libexec/tailcat" "$bin/"
[ "$("$bin/intentd" --version)" = "$want" ]
"#;

/// A Mac that ended or vanished while the drive still exists: retryable,
/// never [`CloudErrorKind::NotFound`], which would make the backend drop
/// the machine and the reaper delete its drive.
fn not_lost(error: CloudError) -> CloudError {
    if !error.is_not_found() {
        return error;
    }
    CloudError::new(
        CloudErrorKind::Other,
        format!("the NoMac Mac stopped while it started: {error}"),
    )
    .retryable(true)
}

fn invalid(message: impl Into<String>) -> CloudError {
    CloudError::new(CloudErrorKind::InvalidArgument, message)
}

fn random_hex8() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..8].to_owned()
}

impl NomacClient {
    /// The body of a start on drive `name`.
    fn start_body(&self, name: &str, timeout_secs: u32, reuse: bool) -> Value {
        let mut body = json!({
            "access": { "drive": name },
            "limits": {
                "max_duration_seconds": timeout_secs.max(60),
                "idle_timeout_seconds": IDLE_SECS,
                "spend_cap_microunits": self.config.spend_cap_micro.to_string(),
            },
            "queue_seconds": self.config.queue_secs.max(300),
        });
        if reuse {
            body["reuse"] = json!(true);
        }
        body
    }

    async fn create_machine(&self, request: &CreateInstance) -> Result<CloudInstance, CloudError> {
        let tag = |key: &str| {
            request
                .tags
                .get(key)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid(format!("a NoMac machine needs the {key} tag")))
        };
        let name = drive_name(tag(BACKEND_ID_TAG)?, tag(ENTRY_ID_TAG)?, &random_hex8())
            .ok_or_else(|| {
                invalid("a NoMac machine needs a UUID backend id and a nomac-<12 hex> entry id")
            })?;
        let body = self.start_body(
            &name,
            request.timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS),
            false,
        );
        // A retry with the same key answers the first Mac, with the first
        // drive: its name is the machine's id.
        let key = request
            .idempotency_key
            .clone()
            .unwrap_or_else(|| name.clone());
        let started: SessionReply = self
            .send_json(
                Call::new("start-mac"),
                Method::POST,
                "/mac/sessions",
                Some(&body),
                Some(&key),
            )
            .await?;
        let name = started
            .session
            .drive
            .as_ref()
            .map_or(name, |drive| drive.name.clone());
        let ready = async {
            self.wait_ready(&started.session.id)
                .await
                .map_err(not_lost)?;
            self.install(&started.session.id, &request.image).await
        };
        if let Err(error) = ready.await {
            let _ = self.delete_machine(&name).await;
            return Err(error);
        }
        Ok(CloudInstance {
            id: name,
            image: request.image.clone(),
            access_token: None,
            volume_id: None,
        })
    }

    /// Put intentd `version` in the drive of Mac `session`.
    async fn install(&self, session: &str, version: &str) -> Result<(), CloudError> {
        let mut spec = ProcessSpec::new("/bin/sh");
        spec.args = vec!["-c".into(), INSTALL_SCRIPT.into()];
        spec.envs = BTreeMap::from([
            ("INTENT_VERSION".to_owned(), SecretString::new(version)),
            (
                "INTENT_RELEASE_URL".to_owned(),
                SecretString::new(release_asset_url(&self.config.release_url, version)),
            ),
        ]);
        spec.timeout = Some(std::time::Duration::from_secs(300));
        let out = self.job(session, &spec).await.map_err(not_lost)?;
        if out.success() {
            return Ok(());
        }
        // Only a missing release is the template's fault; a download or
        // disk failure may pass on a retry.
        let missing = !self.image_ready_now(version).await.unwrap_or(true);
        let kind = if missing {
            CloudErrorKind::NotFound
        } else {
            CloudErrorKind::Other
        };
        let stderr = String::from_utf8_lossy(&out.stderr);
        Err(CloudError::new(
            kind,
            format!(
                "intentd {version} could not be installed on the NoMac Mac ({}): {}",
                out.exit.status,
                self.scrub(stderr.trim())
            ),
        )
        .retryable(!missing))
    }

    async fn connect_machine(
        &self,
        name: &str,
        timeout_secs: u32,
    ) -> Result<Connected, CloudError> {
        // A start on a drive the account no longer has would make a new,
        // empty one: the machine is gone instead.
        let drive = self.drive(name).await?.ok_or_else(|| gone(name, "gone"))?;
        let running = drive.in_use.as_ref().is_some_and(|on| !ended(&on.state));
        self.resume_on(
            name,
            drive.in_use.map(|on| on.session_id),
            running,
            timeout_secs,
        )
        .await
        .map_err(not_lost)
    }

    /// The rest of a connect, once drive `name` is known to exist: a Mac
    /// that ends or vanishes meanwhile is no lost drive.
    async fn resume_on(
        &self,
        name: &str,
        on: Option<String>,
        running: bool,
        timeout_secs: u32,
    ) -> Result<Connected, CloudError> {
        let session = if running {
            on.unwrap_or_default()
        } else {
            let body = self.start_body(name, timeout_secs, true);
            let key = uuid::Uuid::new_v4().to_string();
            let started: SessionReply = self
                .send_json(
                    Call::new("start-mac"),
                    Method::POST,
                    "/mac/sessions",
                    Some(&body),
                    Some(&key),
                )
                .await?;
            started.session.id
        };
        self.wait_ready(&session).await?;
        self.renew(&session, timeout_secs).await?;
        Ok(Connected {
            instance: CloudInstance {
                id: name.to_owned(),
                image: String::new(),
                access_token: None,
                volume_id: None,
            },
            resumed: !running,
        })
    }

    /// Mark Mac `session` used (NoMac's idle stop ignores a quiet daemon)
    /// and keep it at least `timeout_secs` from its time limit.
    async fn renew(&self, session: &str, timeout_secs: u32) -> Result<(), CloudError> {
        let out = self.job(session, &ProcessSpec::new("true")).await?;
        if !out.success() {
            return Err(CloudError::new(
                CloudErrorKind::Other,
                format!("the NoMac keep-alive command failed: {}", out.exit.status),
            )
            .retryable(true));
        }
        let current = self.session(session, 0).await?;
        if ended(&current.state) {
            return Err(gone(session, &current.state));
        }
        let wanted = u64::from(timeout_secs) * 1000;
        let left = current
            .activity
            .hard_deadline_at
            .map_or(0, |at| at.saturating_sub(now_ms()));
        if current.activity.hard_deadline_at.is_none() || left >= wanted {
            return Ok(());
        }
        let minutes = (wanted - left).div_ceil(60_000);
        let path = format!("/mac/sessions/{session}/extend");
        self.send_json::<SessionReply>(
            Call::new("extend-mac").once(),
            Method::POST,
            &path,
            Some(&json!({ "minutes": minutes })),
            None,
        )
        .await
        .map(drop)
    }

    async fn keep_alive_machine(&self, name: &str, timeout_secs: u32) -> Result<(), CloudError> {
        let session = self.ready_session(name).await?;
        self.renew(&session, timeout_secs).await
    }

    /// Stop Mac `session`; its drive saves as it stops.
    async fn stop(&self, session: &str) -> Result<(), CloudError> {
        let path = format!("/mac/sessions/{session}?confirm=true");
        match self
            .request(Call::new("stop-mac"), Method::DELETE, &path, None, None)
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if e.is_not_found() => Ok(()),
            Err(e) => Err(e),
        }
    }

    async fn pause_machine(&self, name: &str) -> Result<(), CloudError> {
        let Some(drive) = self.drive(name).await? else {
            return Err(gone(name, "gone"));
        };
        match drive.in_use {
            Some(on) if !ended(&on.state) => self.stop(&on.session_id).await,
            _ => Ok(()),
        }
    }

    /// `true` when it deleted the drive. Its Mac is stopped first: NoMac
    /// empties a drive only once no Mac holds it.
    async fn delete_machine(&self, name: &str) -> Result<bool, CloudError> {
        let deadline = Instant::now() + self.config.ready_timeout;
        loop {
            let Some(drive) = self.drive(name).await? else {
                return Ok(false);
            };
            if let Some(on) = drive.in_use {
                if !ended(&on.state) {
                    self.stop(&on.session_id).await?;
                }
                if Instant::now() >= deadline {
                    return Err(CloudError::new(
                        CloudErrorKind::Conflict,
                        format!("the NoMac drive {name} is still on a Mac"),
                    )
                    .retryable(true));
                }
                let _ = self.session(&on.session_id, self.wait_secs().max(1)).await;
                continue;
            }
            let path = format!("/mac/drives/{name}");
            match self
                .send_json::<DriveDeleted>(
                    Call::new("delete-drive"),
                    Method::DELETE,
                    &path,
                    None,
                    None,
                )
                .await
            {
                Ok(deleted) => return Ok(deleted.reset),
                Err(e) if e.is_not_found() => return Ok(false),
                Err(e) if e.kind() == CloudErrorKind::Conflict && Instant::now() < deadline => {
                    tokio::time::sleep(self.config.retry_interval).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn list_machines(
        &self,
        filter: &ListInstances,
    ) -> Result<Vec<ListedInstance>, CloudError> {
        let list: DriveList = self
            .get_json(Call::new("list-drives"), "/mac/drives")
            .await?;
        let wants =
            |state: InstanceState| filter.states.is_empty() || filter.states.contains(&state);
        let mut found = Vec::new();
        for drive in list.drives {
            let Some((backend, entry)) = parse_drive_name(&drive.name) else {
                continue;
            };
            let tags = BTreeMap::from([
                (BACKEND_ID_TAG.to_owned(), backend),
                (ENTRY_ID_TAG.to_owned(), entry),
            ]);
            // A drive name holds only these two tags: a filter tag it
            // cannot hold (`agentId`) does not exclude it, and the caller
            // picks its drive by id.
            let mismatch = filter
                .tags
                .iter()
                .any(|(k, v)| tags.get(k).is_some_and(|have| have != v));
            if mismatch {
                continue;
            }
            let state = match &drive.in_use {
                Some(on) if !ended(&on.state) => InstanceState::Running,
                _ => InstanceState::Paused,
            };
            if wants(state) {
                found.push(ListedInstance {
                    id: drive.name,
                    state,
                    tags,
                    started_at: drive.created_at.unwrap_or_default(),
                });
            }
        }
        Ok(found)
    }

    /// Whether intentd `version`'s macOS release asset exists.
    async fn image_ready_now(&self, version: &str) -> Result<bool, CloudError> {
        let url = release_asset_url(&self.config.release_url, version);
        let response = self
            .http
            .head(url)
            .timeout(self.config.request_timeout)
            .send()
            .await
            .map_err(|e| self.transport(&e))?;
        match response.status().as_u16() {
            200..=399 => Ok(true),
            404 => Ok(false),
            status => Err(CloudError::new(
                CloudErrorKind::Api,
                format!("the intentd release download answered HTTP {status} for {version}"),
            )
            .with_status(status)
            .retryable(status >= 500)),
        }
    }
}

impl CloudProvider for NomacClient {
    fn kind(&self) -> &'static str {
        CLOUD_PROVIDER_NOMAC
    }

    fn create<'a>(&'a self, request: &'a CreateInstance) -> CloudFuture<'a, CloudInstance> {
        Box::pin(self.create_machine(request))
    }

    fn connect<'a>(&'a self, id: &'a str, timeout_secs: u32) -> CloudFuture<'a, Connected> {
        Box::pin(self.connect_machine(id, timeout_secs))
    }

    fn run_command<'a>(
        &'a self,
        instance: &'a CloudInstance,
        spec: &'a ProcessSpec,
    ) -> CloudFuture<'a, ProcessOutput> {
        Box::pin(async move {
            let session = self.ready_session(&instance.id).await?;
            self.job(&session, spec).await
        })
    }

    fn pause<'a>(&'a self, id: &'a str) -> CloudFuture<'a, ()> {
        Box::pin(self.pause_machine(id))
    }

    fn keep_alive<'a>(&'a self, id: &'a str, timeout_secs: u32) -> CloudFuture<'a, ()> {
        Box::pin(self.keep_alive_machine(id, timeout_secs))
    }

    fn delete<'a>(&'a self, id: &'a str) -> CloudFuture<'a, bool> {
        Box::pin(self.delete_machine(id))
    }

    fn list<'a>(&'a self, filter: &'a ListInstances) -> CloudFuture<'a, Vec<ListedInstance>> {
        Box::pin(self.list_machines(filter))
    }

    fn check_key(&self) -> CloudFuture<'_, ()> {
        Box::pin(async move {
            self.get_json::<Value>(Call::new("read-account"), "/me")
                .await?;
            self.get_json::<DriveList>(Call::new("list-drives"), "/mac/drives")
                .await
                .map(drop)
        })
    }

    fn image_ready<'a>(&'a self, image: &'a str) -> CloudFuture<'a, bool> {
        Box::pin(self.image_ready_now(image))
    }

    fn caps_run(&self) -> bool {
        false
    }

    fn keeps_memory(&self) -> bool {
        false
    }
}
