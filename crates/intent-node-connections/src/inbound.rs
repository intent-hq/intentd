//! What the node-connection service asks of the head's domain: the calls a
//! machine link makes back into the head (forwarded `workspace_api`
//! requests, home events, machine script frames, journal projections and
//! change notices). The domain implements [`NodeInbound`] once; the service
//! never names the domain's types.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use intent_core::node_link::{
    HomeEvents, HomeRef, HomeStopAck, HomeStopRecord, JournalRecord, LeaseBinding, LinkFrame,
    WorkerStop, WorkerStopReply,
};
use intent_core::{AgentId, BoxFuture, HomeId, Result, WorkspaceId};
use intent_git::node_git::{
    self, forge, AgentRemote, GitService, GitServiceSession, ReceiveRefPolicy,
};
use intent_git::ref_storage::GitStorage;
use intent_node_link::IncomingRequest;
use tokio::time::Instant;

/// What the domain may read about one machine's link while it answers.
pub trait LinkView: Send + Sync {
    /// The exposed machine this link reaches.
    fn machine_id(&self) -> String;

    /// Whether a link is up now.
    fn is_connected(&self) -> bool;

    /// How many of this backend's agents run on the machine now.
    fn live_agents(&self) -> usize;

    /// The protocol the current (or last) link negotiated.
    fn protocol(&self) -> u32;

    /// The binding of the link that is up now, if any.
    fn current_binding(&self) -> Option<LeaseBinding>;

    /// The lease the link binds.
    fn lease_id(&self) -> String;

    /// Whether the machine holds a home of this backend: its link is kept
    /// up.
    fn set_holds_homes(&self, holds: bool);

    /// A backup of `home_id` arrived: its backup-warning wait ends.
    fn home_backed_up(&self, home_id: &HomeId);

    /// Send `stop` on the current link if it speaks nodeProtocol 19;
    /// otherwise it goes after the next bind.
    fn send_home_stop<'a>(&'a self, stop: &'a HomeStopRecord) -> BoxFuture<'a, ()>;

    /// Make sure the machine's pending home stops are resent on a timer
    /// while it is linked.
    fn resend_home_stops(&self);

    /// Hold `wait`, the wait for `home_id`'s backup warning, until it ends,
    /// the home backs up, or the machine's connector goes away. One wait
    /// per home: while one is pending, `wait` is dropped unstarted.
    fn watch_backup_warning(&self, home_id: &HomeId, wait: BoxFuture<'static, ()>);

    /// Ask the machine to stop one remote agent's §5.5b background worker
    /// (nodeProtocol 26).
    fn worker_stop(
        &self,
        stop: WorkerStop,
        wait: std::time::Duration,
    ) -> BoxFuture<'_, Result<WorkerStopReply>>;
}

/// The head's domain, as the node-connection service calls it.
pub trait NodeInbound: Send + Sync + 'static {
    /// Answer a forwarded request that arrived on `link`, on its own task.
    fn link_request(&self, link: Arc<dyn LinkView>, request: IncomingRequest);

    /// The machine's home events, in order.
    fn home_events<'a>(&'a self, machine_id: &'a str, events: HomeEvents) -> BoxFuture<'a, ()>;

    /// A script-channel frame of one of the machine's agent runs.
    fn machine_script_frame<'a>(
        &'a self,
        machine_id: &'a str,
        frame: LinkFrame,
    ) -> BoxFuture<'a, ()>;

    /// Whether one of the machine's script runs is live.
    fn machine_runs_live(&self, machine_id: &str) -> bool;

    /// End `agents`' machine runs by `deadline`; the agents whose script
    /// stop was not acknowledged.
    fn end_agents_machine_runs<'a>(
        &'a self,
        agents: &'a [AgentId],
        deadline: Instant,
        reason: &'a str,
    ) -> BoxFuture<'a, Vec<AgentId>>;

    /// Every live script run on the machine is lost with `reason`.
    fn machine_runs_lost<'a>(&'a self, machine_id: &'a str, reason: &'a str) -> BoxFuture<'a, ()>;

    /// A final stop began for `agent_id`: none of its runs may start.
    fn final_stop_begun(&self, agent_id: &AgentId);

    /// `agent_id`'s final stop settled: its runs end with `reason`.
    fn final_stop_settled<'a>(
        &'a self,
        agent_id: &'a AgentId,
        reason: &'a str,
    ) -> BoxFuture<'a, ()>;

    /// A link to the machine behind `link` bound on nodeProtocol 19: open
    /// its homes again and send its pending home stops, on a task.
    fn homes_after_bind(&self, link: Arc<dyn LinkView>);

    /// Whether the machine has remote agents interrupted by a node shutdown
    /// waiting for it to reconnect so the connector keeps redialing.
    fn has_pending_node_resumes(&self, machine_id: &str) -> bool {
        let _ = machine_id;
        false
    }

    /// Drop any pending node-restart resumes tracked for `machine_id` (e.g.
    /// after credential revocation or orchestrator transition).
    fn clear_pending_node_resumes_for_machine(&self, machine_id: &str) {
        let _ = machine_id;
    }

    /// A link to the machine behind `link` finished replay after binding:
    /// resume any remote agents interrupted by its prior shutdown.
    fn node_after_bind(&self, link: Arc<dyn LinkView>) {
        let _ = link;
    }

    /// A journal record of one of the machine's homes, in order.
    fn home_record<'a>(
        &'a self,
        link: &'a dyn LinkView,
        record: JournalRecord,
    ) -> BoxFuture<'a, ()>;

    /// The machine acknowledged a home stop.
    fn home_stop_acked(&self, link: Arc<dyn LinkView>, ack: HomeStopAck) -> BoxFuture<'_, ()>;

    /// The machine behind `link` stayed unlinked for the link-loss grace,
    /// lost at `lost_at`: its homes are detached.
    fn homes_link_lost<'a>(&'a self, link: &'a dyn LinkView, lost_at: &'a str)
        -> BoxFuture<'a, ()>;

    /// The machine behind `link` changed: announce it as it is now.
    fn machine_changed<'a>(&'a self, link: &'a dyn LinkView) -> BoxFuture<'a, ()>;

    /// Checkout and setup output of a home's open.
    fn home_setup_output<'a>(
        &'a self,
        home: &'a HomeRef,
        seq: u64,
        data: &'a str,
    ) -> BoxFuture<'a, ()>;

    /// An agent's projected placement changed.
    fn agent_placement_changed<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, ()>;

    /// The skills a machine reported for an agent changed.
    fn agent_skills_changed<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, ()>;

    /// A remote agent's provider session initialized for §5.5b worker
    /// observations (nodeProtocol 26).
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors JournalBody::WorkerSession fields"
    )]
    fn agent_worker_session<'a>(
        &'a self,
        link: Arc<dyn LinkView>,
        agent_id: &'a AgentId,
        connection_generation: String,
        acp_session_id: String,
        adapter_name: Option<String>,
        adapter_version: Option<String>,
        negotiated: bool,
    ) -> BoxFuture<'a, ()>;

    /// One diverted §5.5b worker frame from a remote agent (nodeProtocol 26).
    fn agent_worker_event<'a>(
        &'a self,
        agent_id: &'a AgentId,
        connection_generation: &'a str,
        session_id: Option<String>,
        update: serde_json::Value,
        received_at_ms: u64,
    ) -> BoxFuture<'a, ()>;

    /// A remote agent's provider exited: mark its §5.5b worker generation
    /// disconnected.
    fn agent_worker_exited(&self, agent_id: &AgentId);

    /// Whether a remote agent's provider session takes a steer
    /// (nodeProtocol 27): `true`/`false` from the machine's `steering`
    /// record, `false` when the provider exited.
    fn agent_steering<'a>(&'a self, agent_id: &'a AgentId, supported: bool) -> BoxFuture<'a, ()>;

    /// A remote agent's provider ended with no exit record coming
    /// (nodeProtocol 27): capture its current steer route now and return the
    /// clean-up that clears only that route, so a relaunch keeps its own.
    fn agent_steering_lost(&self, agent_id: &AgentId) -> BoxFuture<'static, ()>;

    /// The machine now runs as an orchestrator and refused `refused_token`.
    fn machine_became_orchestrator(&self, machine_id: String, refused_token: String);

    /// Whether this backend serves workspace homes.
    fn homes_enabled(&self) -> bool;

    /// The backend's GitHub token for a machine's forge fetch, if it has
    /// a usable one.
    fn forge_token(&self) -> BoxFuture<'_, Option<String>>;

    /// Where the head keeps the refs machines push.
    fn git_storage(&self) -> Arc<dyn GitStorage>;

    /// Create a disposable bare repository sink for a discarded home push.
    ///
    /// # Errors
    ///
    /// When the sink cannot be created.
    fn create_home_push_sink(&self) -> Result<PathBuf> {
        let dir = std::env::temp_dir().join(format!("intentd-home-sink-{}", uuid::Uuid::new_v4()));
        git2::Repository::init_bare(&dir).map_err(|e| {
            intent_core::Error::Internal(format!(
                "node-git-unavailable: could not make a sink: {e}"
            ))
        })?;
        Ok(dir)
    }

    /// Refresh `repository`'s forge namespace from `url`.
    fn forge_fetch<'a>(
        &'a self,
        repository: &'a Path,
        url: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            if forge::refresh(repository, url, token).await.is_ok() {
                true
            } else {
                if !forge::has_refs(repository).await {
                    let _ = forge::seed_from_origin(repository).await;
                }
                false
            }
        })
    }

    /// Move the server's read-only mirror worktree at `checkout` to `head`.
    ///
    /// # Errors
    ///
    /// When the mirror cannot be opened or reset.
    fn follow_mirror(&self, checkout: &Path, head: git2::Oid) -> Result<()> {
        let repo = git2::Repository::open(checkout).map_err(|e| {
            intent_core::Error::Internal(format!("open the workspace repository: {e}"))
        })?;
        let at = repo.head().ok().and_then(|h| h.target());
        if at != Some(head) {
            let commit = repo
                .find_object(head, Some(git2::ObjectType::Commit))
                .map_err(|e| intent_core::Error::Internal(format!("read the home's head: {e}")))?;
            repo.reset(&commit, git2::ResetType::Hard, None)
                .map_err(|e| {
                    intent_core::Error::Internal(format!("move the mirror to the home's head: {e}"))
                })?;
        }
        Ok(())
    }

    /// Read the URL of `remote_name` in `repo_path`.
    ///
    /// # Errors
    ///
    /// When the repository cannot be opened or the remote read fails.
    fn remote_url(&self, repo_path: &Path, remote_name: &str) -> Result<Option<String>> {
        intent_git::remote::remote_url(repo_path, remote_name)
    }

    /// Build a `git upload-pack` command for `remote` against `repository`.
    ///
    /// # Errors
    ///
    /// When the session command cannot be prepared.
    fn upload_pack_command(
        &self,
        repository: &Path,
        remote: &AgentRemote,
    ) -> Result<tokio::process::Command> {
        node_git::service_command(GitService::UploadPack, repository, remote)
    }

    /// Build a `git receive-pack` command for `remote` against `repository`
    /// under `policy`.
    ///
    /// # Errors
    ///
    /// When the session command cannot be prepared.
    fn receive_pack_command(
        &self,
        repository: &Path,
        remote: &AgentRemote,
        policy: &ReceiveRefPolicy,
    ) -> Result<tokio::process::Command> {
        let _ = policy;
        node_git::service_command(GitService::ReceivePack, repository, remote)
    }

    /// Build a `git upload-pack` command serving a forge session.
    fn forge_upload_pack_command(&self, repository: &Path) -> tokio::process::Command {
        forge::upload_pack_command(repository)
    }

    /// Whether `repository` currently holds any fetched forge refs.
    fn forge_has_refs<'a>(&'a self, repository: &'a Path) -> BoxFuture<'a, bool> {
        Box::pin(async move { forge::has_refs(repository).await })
    }

    /// Open a `git upload-pack` session (local command or remote stream) for
    /// `remote` against `repository`.
    fn open_upload_pack_session<'a>(
        &'a self,
        repository: &'a Path,
        remote: &'a AgentRemote,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        let res = self
            .upload_pack_command(repository, remote)
            .map(GitServiceSession::Command);
        Box::pin(async move { res })
    }

    /// Open a `git receive-pack` session (local command or remote stream) for
    /// `remote` against `repository` under `policy`.
    fn open_receive_pack_session<'a>(
        &'a self,
        repository: &'a Path,
        remote: &'a AgentRemote,
        policy: &'a ReceiveRefPolicy,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        let res = self
            .receive_pack_command(repository, remote, policy)
            .map(GitServiceSession::Command);
        Box::pin(async move { res })
    }

    /// Open a `git upload-pack` session serving a forge session.
    fn open_forge_upload_pack_session<'a>(
        &'a self,
        repository: &'a Path,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        let cmd = self.forge_upload_pack_command(repository);
        Box::pin(async move { Ok(GitServiceSession::Command(cmd)) })
    }
}
