//! A short-lived provider adapter with no agent behind it, for importing
//! existing provider sessions (`agent.importableSessions.list` /
//! `agent.importSession`): it spawns the provider exactly as an agent turn
//! would ([`crate::provider_launch`]), runs the handshake, and is killed when
//! done.
//!
//! No MCP bridge, rules file or permission handler is attached: the adapter
//! only answers `session/list`, `session/fork` and `session/load`.

use std::path::Path;
use std::sync::Arc;

use intent_acp::session_import::ImportCapabilities;
use intent_acp::transport::{Connection, IncomingNotification};
use intent_core::{Error, Result};
use tokio::sync::mpsc;

use super::AgentManager;
use crate::provider_launch::{LaunchRequest, ProcessGuard};

/// A live adapter process with its handshake done.
pub(crate) struct ScratchAdapter {
    process: ProcessGuard,
    /// Every `session/update` (and other notification) the adapter sends,
    /// in order — the replay of a `session/load`.
    pub(crate) notifications: mpsc::UnboundedReceiver<IncomingNotification>,
    /// What the adapter advertised for listing, loading and forking.
    pub(crate) capabilities: ImportCapabilities,
    /// The Default configuration's settings fingerprint the process runs
    /// under (`None`: the provider has no overlay seam).
    pub(crate) fingerprint: Option<String>,
    /// The environment overlay the process runs under.
    pub(crate) overlay: Option<Arc<intent_acp::ProfileEnv>>,
}

impl ScratchAdapter {
    pub(crate) fn connection(&self) -> &Connection {
        self.process.connection()
    }

    /// Kill the adapter's process group and reap it. Dropping the adapter
    /// instead does the same in the background.
    pub(crate) async fn close(self) {
        self.process.kill().await;
    }
}

impl AgentManager {
    /// Spawn `provider_id` (a bare provider id; its Default configuration)
    /// in `cwd` and run the handshake. A failed handshake kills the process.
    pub(crate) async fn open_scratch_adapter(
        &self,
        provider_id: &str,
        cwd: &Path,
    ) -> Result<ScratchAdapter> {
        self.services
            .refuse_in_node_mode("starting a provider adapter")?;
        if !self.services.may_spawn_provider_locally() {
            return Err(Error::OrchestratorMode(
                "starting a provider adapter".into(),
            ));
        }
        let launched = self
            .services
            .launch_adapter(&LaunchRequest {
                selection: provider_id,
                model: None,
                cwd,
                slot_wait: std::time::Duration::from_secs(30),
                isolate_codex_home: false,
                serve_requests: false,
                overlay: crate::provider_launch::Overlay::Resolve,
            })
            .await
            .map_err(|error| error.into_error(provider_id))?;
        let selection = crate::provider_profiles::canonical_selection(provider_id);
        let fingerprint = crate::provider_profiles::may_have_overlay(&selection).then(|| {
            launched
                .overlay
                .as_ref()
                .map(|o| o.fingerprint().to_owned())
                .unwrap_or_default()
        });
        let process = launched.process;
        let handshake =
            intent_acp::handshake::handshake_raw(process.connection(), &launched.provider).await;
        let (_, initialize) = match handshake {
            Ok(done) => done,
            Err(error) => {
                process.kill().await;
                return Err(Error::Internal(format!("{provider_id}: {error}")));
            }
        };
        Ok(ScratchAdapter {
            process,
            notifications: launched.notifications,
            capabilities: ImportCapabilities::from_initialize(&initialize),
            fingerprint,
            overlay: launched.overlay,
        })
    }
}
