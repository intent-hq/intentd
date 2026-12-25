//! The head's domain as the node-connection service calls it: every call a
//! machine link makes back into [`Services`].

use std::path::{Path, PathBuf};
use std::sync::Arc;

use intent_core::node_link::{HomeEvents, HomeRef, HomeStopAck, JournalRecord, LinkFrame};
use intent_core::{AgentId, BoxFuture, Result, WorkspaceId};
use intent_git::node_git::{AgentRemote, GitServiceSession, ReceiveRefPolicy};
use intent_git::ref_storage::GitStorage;
use intent_node_connections::{LinkView, NodeInbound};
use intent_services::feature_api::Services;
use intent_transport::node_link::IncomingRequest;
use tokio::time::Instant;

use crate::rpc::HeadCalls;
use crate::RemoteServicesExt as _;

/// [`NodeInbound`] answered with the backend's [`Services`].
pub(crate) struct ServicesInbound {
    services: Services,
    calls: HeadCalls,
}

impl ServicesInbound {
    pub(crate) fn shared(services: Services) -> Arc<dyn NodeInbound> {
        Arc::new(Self {
            calls: HeadCalls::new(services.clone()),
            services,
        })
    }
}

impl NodeInbound for ServicesInbound {
    fn link_request(&self, link: Arc<dyn LinkView>, request: IncomingRequest) {
        self.calls.answer(link, request);
    }

    fn home_events<'a>(&'a self, machine_id: &'a str, events: HomeEvents) -> BoxFuture<'a, ()> {
        Box::pin(self.services.publish_home_events(machine_id, events))
    }

    fn machine_script_frame<'a>(
        &'a self,
        machine_id: &'a str,
        frame: LinkFrame,
    ) -> BoxFuture<'a, ()> {
        let svc = &self.services;
        svc.feature_runtime()
            .machine_script_frame(svc, machine_id, frame)
    }

    fn machine_runs_live(&self, machine_id: &str) -> bool {
        let svc = &self.services;
        svc.feature_runtime().machine_runs_live(svc, machine_id)
    }

    fn end_agents_machine_runs<'a>(
        &'a self,
        agents: &'a [AgentId],
        deadline: Instant,
        reason: &'a str,
    ) -> BoxFuture<'a, Vec<AgentId>> {
        let svc = &self.services;
        svc.feature_runtime()
            .end_agents_machine_runs(svc, agents, deadline, reason)
    }

    fn machine_runs_lost<'a>(&'a self, machine_id: &'a str, reason: &'a str) -> BoxFuture<'a, ()> {
        let svc = &self.services;
        svc.invalidate_attached_attachments_for_node(machine_id);
        svc.feature_runtime()
            .machine_link_lost(svc, machine_id, reason)
    }

    fn final_stop_begun(&self, agent_id: &AgentId) {
        let svc = &self.services;
        svc.feature_runtime()
            .machine_runs_final_stop_begun(svc, agent_id);
    }

    fn final_stop_settled<'a>(
        &'a self,
        agent_id: &'a AgentId,
        reason: &'a str,
    ) -> BoxFuture<'a, ()> {
        let svc = &self.services;
        svc.feature_runtime()
            .machine_runs_final_stop_acked(svc, agent_id, reason)
    }

    fn homes_after_bind(&self, link: Arc<dyn LinkView>) {
        crate::homes::after_bind(self.services.clone(), link);
    }

    fn has_pending_node_resumes(&self, machine_id: &str) -> bool {
        self.services
            .remote_feature()
            .is_some_and(|feature| feature.has_pending_node_resumes(machine_id))
    }

    fn clear_pending_node_resumes_for_machine(&self, machine_id: &str) {
        if let Some(feature) = self.services.remote_feature() {
            feature.clear_pending_node_resumes_for_machine(machine_id);
        }
    }

    fn node_after_bind(&self, link: Arc<dyn LinkView>) {
        self.services.notify_job_runner();
        let svc = self.services.clone();
        let machine_id = link.machine_id();
        crate::spawn_until_closed(self.services.clone(), async move {
            svc.resume_node_interrupted_agents(&machine_id).await;
        });
    }

    fn home_record<'a>(
        &'a self,
        link: &'a dyn LinkView,
        record: JournalRecord,
    ) -> BoxFuture<'a, ()> {
        Box::pin(crate::homes::ingest(&self.services, link, record))
    }

    fn home_stop_acked(&self, link: Arc<dyn LinkView>, ack: HomeStopAck) -> BoxFuture<'_, ()> {
        Box::pin(crate::homes::stop_acked(&self.services, link, ack))
    }

    fn homes_link_lost<'a>(
        &'a self,
        link: &'a dyn LinkView,
        lost_at: &'a str,
    ) -> BoxFuture<'a, ()> {
        Box::pin(crate::home_state::detach_homes(
            &self.services,
            link,
            lost_at,
        ))
    }

    fn machine_changed<'a>(&'a self, link: &'a dyn LinkView) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            match self
                .services
                .store()
                .get_exposed_machine(&link.machine_id())
                .await
            {
                Ok(Some(row)) => {
                    crate::methods::publish_machine(&self.services, &row, Some(link)).await;
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(%error, "remote machine: could not read it to announce a change");
                }
            }
        })
    }

    fn home_setup_output<'a>(
        &'a self,
        home: &'a HomeRef,
        seq: u64,
        data: &'a str,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let services = &self.services;
            match services.home_setups().output(
                &home.workspace_id,
                &home.home_id,
                seq,
                data,
                std::time::Instant::now(),
            ) {
                intent_services::home_setup::OutputAnnounce::Now => {
                    services
                        .publish_workspace_home_changed(&home.workspace_id)
                        .await;
                }
                intent_services::home_setup::OutputAnnounce::After(delay) => {
                    // One trailing announcement, so the last output is not
                    // left unannounced until the next state change.
                    let services = services.clone();
                    let home = home.clone();
                    intent_core::spawn_daemon(async move {
                        tokio::time::sleep(delay).await;
                        if services.home_setups().flush_output(
                            &home.workspace_id,
                            &home.home_id,
                            std::time::Instant::now(),
                        ) {
                            services
                                .publish_workspace_home_changed(&home.workspace_id)
                                .await;
                        }
                    });
                }
                intent_services::home_setup::OutputAnnounce::No => {}
            }
        })
    }

    fn agent_placement_changed<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, ()> {
        Box::pin(
            self.services
                .publish_agent_placement_changed(workspace_id, agent_id),
        )
    }

    fn agent_skills_changed<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, ()> {
        Box::pin(
            self.services
                .publish_agent_skills_changed(workspace_id, agent_id),
        )
    }

    fn agent_worker_session<'a>(
        &'a self,
        link: Arc<dyn LinkView>,
        agent_id: &'a AgentId,
        connection_generation: String,
        acp_session_id: String,
        adapter_name: Option<String>,
        adapter_version: Option<String>,
        negotiated: bool,
    ) -> BoxFuture<'a, ()> {
        let services = self.services.clone();
        let agent = agent_id.clone();
        let stop_agent = agent_id.clone();
        let stopper: intent_services::feature_api::RemoteWorkerStopper =
            Arc::new(move |generation, session_id, async_task_id| {
                let link = Arc::clone(&link);
                let agent_id = stop_agent.clone();
                Box::pin(async move {
                    let stop = intent_core::node_link::WorkerStop {
                        request_id: intent_core::node_link::LinkId::new_v4(),
                        agent_id,
                        connection_generation: generation,
                        session_id,
                        async_task_id,
                    };
                    let reply = link
                        .worker_stop(stop, std::time::Duration::from_secs(30))
                        .await?;
                    if let Some(error) = reply.error {
                        return Err(intent_core::Error::Internal(error));
                    }
                    Ok(reply.stopped)
                })
            });
        Box::pin(async move {
            services
                .remote_worker_session(
                    &agent,
                    connection_generation,
                    acp_session_id,
                    adapter_name,
                    adapter_version,
                    negotiated,
                    stopper,
                )
                .await;
        })
    }

    fn agent_worker_event<'a>(
        &'a self,
        agent_id: &'a AgentId,
        connection_generation: &'a str,
        session_id: Option<String>,
        update: serde_json::Value,
        received_at_ms: u64,
    ) -> BoxFuture<'a, ()> {
        self.services.remote_worker_event(
            agent_id,
            connection_generation,
            session_id,
            update,
            received_at_ms,
        );
        Box::pin(async {})
    }

    fn agent_steering<'a>(&'a self, agent_id: &'a AgentId, supported: bool) -> BoxFuture<'a, ()> {
        Box::pin(self.services.remote_agent_steering(agent_id, supported))
    }

    fn agent_steering_lost(&self, agent_id: &AgentId) -> BoxFuture<'static, ()> {
        Box::pin(self.services.remote_agent_steering_lost(agent_id))
    }

    fn agent_worker_exited(&self, agent_id: &AgentId) {
        self.services.remote_worker_disconnect(agent_id);
    }

    fn machine_became_orchestrator(&self, machine_id: String, refused_token: String) {
        crate::methods::forget_orchestrator(self.services.clone(), machine_id, refused_token);
    }

    fn homes_enabled(&self) -> bool {
        self.services.workspace_homes()
    }

    fn forge_token(&self) -> BoxFuture<'_, Option<String>> {
        Box::pin(async move {
            let registry = self.services.settings_registry();
            intent_services::github_backend_token(
                registry.as_deref(),
                &self.services.secret_source(),
            )
            .await
        })
    }

    fn git_storage(&self) -> Arc<dyn GitStorage> {
        self.services.repository_host().git_storage()
    }

    fn create_home_push_sink(&self) -> Result<PathBuf> {
        self.services.repository_host().create_home_push_sink()
    }

    fn forge_fetch<'a>(
        &'a self,
        repository: &'a Path,
        url: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, bool> {
        let host = self.services.repository_host();
        let egress_policy = self.services.egress_policy();
        Box::pin(async move {
            host.forge_fetch_with_egress(repository, url, token, &egress_policy)
                .await
        })
    }

    fn follow_mirror(&self, checkout: &Path, head: git2::Oid) -> Result<()> {
        self.services
            .repository_host()
            .follow_mirror(checkout, head)
    }

    fn remote_url(&self, repo_path: &Path, remote_name: &str) -> Result<Option<String>> {
        self.services
            .repository_host()
            .remote_url(repo_path, remote_name)
    }

    fn upload_pack_command(
        &self,
        repository: &Path,
        remote: &AgentRemote,
    ) -> Result<tokio::process::Command> {
        self.services
            .repository_host()
            .upload_pack_session(repository, remote)
    }

    fn receive_pack_command(
        &self,
        repository: &Path,
        remote: &AgentRemote,
        policy: &ReceiveRefPolicy,
    ) -> Result<tokio::process::Command> {
        self.services
            .repository_host()
            .receive_pack_session(repository, remote, policy)
    }

    fn forge_upload_pack_command(&self, repository: &Path) -> tokio::process::Command {
        self.services
            .repository_host()
            .forge_upload_pack_session(repository)
    }

    fn forge_has_refs<'a>(&'a self, repository: &'a Path) -> BoxFuture<'a, bool> {
        let host = self.services.repository_host();
        Box::pin(async move { host.forge_has_refs(repository).await })
    }

    fn open_upload_pack_session<'a>(
        &'a self,
        repository: &'a Path,
        remote: &'a AgentRemote,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        let host = self.services.repository_host();
        Box::pin(async move { host.open_upload_pack_session(repository, remote).await })
    }

    fn open_receive_pack_session<'a>(
        &'a self,
        repository: &'a Path,
        remote: &'a AgentRemote,
        policy: &'a ReceiveRefPolicy,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        let host = self.services.repository_host();
        Box::pin(async move {
            host.open_receive_pack_session(repository, remote, policy)
                .await
        })
    }

    fn open_forge_upload_pack_session<'a>(
        &'a self,
        repository: &'a Path,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        let host = self.services.repository_host();
        Box::pin(async move { host.open_forge_upload_pack_session(repository).await })
    }
}
