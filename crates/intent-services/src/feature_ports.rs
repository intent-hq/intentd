//! Feature ports: the seams through which core code (`WorkspaceApi`
//! forwarders, shared helpers) reaches a feature domain without naming its
//! types.
//!
//! A port is a `Send + Sync` trait defined here and implemented by the
//! feature. Its methods take `&Services` as an explicit context argument, so
//! the feature object never holds a `Services` handle (no `Arc` cycle).
//! Feature state (for example in-flight transfer sessions) lives in the
//! feature's own object, which the feature reads back through the typed
//! [`FeatureSet`] ([`Services::feature`]), not in `Services` fields.
//!
//! The ports are declared once, in the `feature_port_registry!` call below.
//! [`Services::new`] starts each with its "unavailable" default (for
//! transfer, [`UnavailableTransfer`], which fails every RPC with the same
//! error as the `WorkspaceApi` default). The composition root
//! (`intent_app::compose`) registers the real implementations
//! ([`Services::with_transfer_port`]) and then runs the startup check
//! [`Services::ensure_feature_ports_registered`], so a missing registration
//! fails at boot rather than at the first call. `port_forwarders!` writes
//! the one-line `WorkspaceApi` forwarders.

use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(any(test, feature = "test-hooks"))]
use std::sync::Mutex;

use intent_core::agent_runtime::AgentRuntime;
use intent_core::placement::AgentPlacement;
use intent_core::placement::PlatformAvailability;
use intent_core::remote_launch::{RemoteLaunchNeeds, RemoteLaunchRequest, RemotePlacementView};
use intent_core::transfer::TransferPlan;

use intent_core::execution::HostExecutionContext;
use intent_core::{
    AgentId, AgentStatus, BoxFuture, BrowserTab, BrowserTabInput, ClientId, Error, HookId, Result,
    ScriptCreateParams, WorkspaceApi, WorkspaceId,
};

use crate::repository_host::{LocalRepositoryHost, RepositoryHost};
use crate::storage_ports::{
    AppBundles, AssetBlobs, AttachmentBlobs, LocalAppBundles, LocalAssetBlobs,
    LocalAttachmentBlobs, LocalScriptOutputArchive, ScriptOutputArchive,
};
use crate::Services;

pub use intent_core::machine_calls::{MachineSecretAnswer, MachineSecretOp, MachineSkills};
pub use intent_pty::home::{
    HomeExec, HomeExecControl, HomeExecEvent, HomeExecOpen, HomeScriptOpen, HomeTerminalOpen,
};

/// Maximum DECODED bytes per transfer chunk (`workspace.import.chunk`, and
/// `workspace.export.read`). Base64 inflates this by 4/3 on the wire
/// (~21.4 MiB), keeping the full JSON-RPC frame comfortably under the
/// 40 MiB inbound cap (PROTOCOL §1.3). Core's file reads share the cap.
pub const IMPORT_MAX_CHUNK_BYTES: usize = 16 * 1024 * 1024;

/// The workspace transfer feature (`workspace.transferPlan`,
/// `workspace.import.*`, `workspace.export.*`). Each method performs the
/// full RPC, authorization included, exactly as the `WorkspaceApi` method it
/// backs.
pub trait TransferPort: Send + Sync + 'static {
    fn transfer_plan<'a>(
        &'a self,
        svc: &'a Services,
        id: WorkspaceId,
    ) -> BoxFuture<'a, Result<TransferPlan>>;

    fn import_begin<'a>(
        &'a self,
        svc: &'a Services,
        manifest: serde_json::Value,
        archive_size_bytes: u64,
        archive_sha256: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn import_chunk<'a>(
        &'a self,
        svc: &'a Services,
        import_id: String,
        seq: u64,
        data: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn import_commit<'a>(
        &'a self,
        svc: &'a Services,
        import_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn import_abort<'a>(
        &'a self,
        svc: &'a Services,
        import_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn export_start<'a>(
        &'a self,
        svc: &'a Services,
        id: WorkspaceId,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn export_read<'a>(
        &'a self,
        svc: &'a Services,
        export_id: String,
        seq: u64,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn export_finalize<'a>(
        &'a self,
        svc: &'a Services,
        export_id: String,
        archive_source: bool,
        final_status_message: Option<String>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn export_abort<'a>(
        &'a self,
        svc: &'a Services,
        export_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// True while an export of `workspace_id` is in flight (between
    /// `workspace.export.start` and `finalize`/`abort`/a failed build).
    fn export_in_progress(&self, workspace_id: &str) -> bool;

    /// Test seam: register an export of `workspace_id` whose archive is
    /// still building, owned by `initiator`, under `export_id`. Core tests
    /// use it to hold an export open without running a build.
    ///
    /// The test seams have panicking defaults: whether they exist depends on
    /// this crate's `test-hooks` feature, which an implementing crate cannot
    /// observe, so it implements them only under its own `cfg(test)`.
    #[cfg(any(test, feature = "test-hooks"))]
    fn park_building_export_for_test(
        &self,
        export_id: &str,
        workspace_id: &WorkspaceId,
        initiator: Option<intent_core::PrincipalId>,
        staging_dir: std::path::PathBuf,
    ) {
        let _ = (export_id, workspace_id, initiator, staging_dir);
        unimplemented!("this transfer port has no test seams");
    }

    /// Test seam: drop the export registered under `export_id`, if any.
    #[cfg(any(test, feature = "test-hooks"))]
    fn remove_export_for_test(&self, export_id: &str) {
        let _ = export_id;
        unimplemented!("this transfer port has no test seams");
    }

    /// Test seam: how many exports are registered.
    #[cfg(any(test, feature = "test-hooks"))]
    fn export_count_for_test(&self) -> usize {
        unimplemented!("this transfer port has no test seams");
    }
}

/// The transfer port of a `Services` no transfer feature was registered on:
/// every RPC fails with the `WorkspaceApi` default "not implemented" error,
/// and no export is ever in flight.
///
/// Under `test-hooks` it records the exports parked through the test seams,
/// so core tests can hold an export open without the transfer feature.
#[derive(Default)]
pub(crate) struct UnavailableTransfer {
    /// Parked exports: `export_id` to workspace id.
    #[cfg(any(test, feature = "test-hooks"))]
    parked_exports: Mutex<HashMap<String, String>>,
}

fn not_implemented<'a, T: Send + 'a>(method: &str) -> BoxFuture<'a, Result<T>> {
    let error = Error::Internal(format!("WorkspaceApi::{method} not implemented"));
    Box::pin(async move { Err(error) })
}

impl TransferPort for UnavailableTransfer {
    fn transfer_plan<'a>(
        &'a self,
        _svc: &'a Services,
        _id: WorkspaceId,
    ) -> BoxFuture<'a, Result<TransferPlan>> {
        not_implemented("workspace_transfer_plan")
    }

    fn import_begin<'a>(
        &'a self,
        _svc: &'a Services,
        _manifest: serde_json::Value,
        _archive_size_bytes: u64,
        _archive_sha256: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        not_implemented("workspace_import_begin")
    }

    fn import_chunk<'a>(
        &'a self,
        _svc: &'a Services,
        _import_id: String,
        _seq: u64,
        _data: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        not_implemented("workspace_import_chunk")
    }

    fn import_commit<'a>(
        &'a self,
        _svc: &'a Services,
        _import_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        not_implemented("workspace_import_commit")
    }

    fn import_abort<'a>(
        &'a self,
        _svc: &'a Services,
        _import_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        not_implemented("workspace_import_abort")
    }

    fn export_start<'a>(
        &'a self,
        _svc: &'a Services,
        _id: WorkspaceId,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        not_implemented("workspace_export_start")
    }

    fn export_read<'a>(
        &'a self,
        _svc: &'a Services,
        _export_id: String,
        _seq: u64,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        not_implemented("workspace_export_read")
    }

    fn export_finalize<'a>(
        &'a self,
        _svc: &'a Services,
        _export_id: String,
        _archive_source: bool,
        _final_status_message: Option<String>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        not_implemented("workspace_export_finalize")
    }

    fn export_abort<'a>(
        &'a self,
        _svc: &'a Services,
        _export_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        not_implemented("workspace_export_abort")
    }

    #[cfg(not(any(test, feature = "test-hooks")))]
    fn export_in_progress(&self, _workspace_id: &str) -> bool {
        false
    }

    #[cfg(any(test, feature = "test-hooks"))]
    fn export_in_progress(&self, workspace_id: &str) -> bool {
        self.parked_exports
            .lock()
            .expect("parked exports")
            .values()
            .any(|parked| parked == workspace_id)
    }

    #[cfg(any(test, feature = "test-hooks"))]
    fn park_building_export_for_test(
        &self,
        export_id: &str,
        workspace_id: &WorkspaceId,
        _initiator: Option<intent_core::PrincipalId>,
        _staging_dir: std::path::PathBuf,
    ) {
        self.parked_exports
            .lock()
            .expect("parked exports")
            .insert(export_id.to_string(), workspace_id.as_str().to_string());
    }

    #[cfg(any(test, feature = "test-hooks"))]
    fn remove_export_for_test(&self, export_id: &str) {
        self.parked_exports
            .lock()
            .expect("parked exports")
            .remove(export_id);
    }

    #[cfg(any(test, feature = "test-hooks"))]
    fn export_count_for_test(&self) -> usize {
        self.parked_exports.lock().expect("parked exports").len()
    }
}

/// The workspace runtime feature: saved scripts (`script.*`, including
/// script monitors), background hooks (`hook.*`), terminals (`terminal.*`),
/// the browser tab registry (`browser.*`) and workspace setup scripts. Each RPC method performs the full RPC,
/// authorization included, exactly as the `WorkspaceApi` method of the same
/// name it backs; the remaining methods are the entry points core code
/// (the browser-client pin, workspace creation) reaches the runtime through.
pub trait RuntimePort: Send + Sync + 'static {
    /// Guest preview tunnel (`guestServicePreview: 1`): whether a running
    /// local service script of `workspace_id` owns the socket that accepts
    /// `127.0.0.1:<port>`, evaluated fresh from the host's listening
    /// sockets. Not an RPC and not caller-gated: the transport checks the
    /// guest's membership first. Without the runtime, nothing is served.
    fn script_serves_port<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        port: u16,
    ) -> BoxFuture<'a, bool> {
        let _ = (svc, workspace_id, port);
        Box::pin(async { false })
    }

    fn script_list<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_list_filtered<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        archive: intent_core::ScriptArchiveFilter,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_list_view<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        options: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_get<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_monitor_list_view<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        agent_id: Option<AgentId>,
        options: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_monitor_get<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        monitor_id: String,
        owner: Option<AgentId>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_archive<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        script_ids: Vec<String>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_restore<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        script_ids: Vec<String>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_create<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        params: ScriptCreateParams,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_remove<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_monitor<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        script_id: String,
        options: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_monitor_list<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        agent_id: Option<AgentId>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_monitor_cancel<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        monitor_id: String,
        owner: Option<AgentId>,
        stop_run: bool,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_start<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_start_with_secrets<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
        secrets: crate::secret_requests::ScriptSecretRun,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        let _ = (svc, workspace_id, script_id, secrets);
        Box::pin(async {
            Err(Error::Unsupported(
                "secretEnv on ws.script.start is not supported by this daemon".to_string(),
            ))
        })
    }

    fn script_start_monitor<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        script_id: String,
        run_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_stop<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_restart<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_output<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
        max_lines: Option<i64>,
        paginate: Option<bool>,
        page_token: Option<String>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_output_cursor<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
        max_lines: Option<i64>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_status<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_run<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
        max_lines: Option<i64>,
        timeout_seconds: Option<i64>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    fn script_run_with_secrets<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
        max_lines: Option<i64>,
        timeout_seconds: Option<i64>,
        secrets: crate::secret_requests::ScriptSecretRun,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        let _ = (
            svc,
            workspace_id,
            script_id,
            max_lines,
            timeout_seconds,
            secrets,
        );
        Box::pin(async {
            Err(Error::Unsupported(
                "secretEnv on ws.script.run is not supported by this daemon".to_string(),
            ))
        })
    }

    /// `hook.schedule`: validate + immediate real run + persist + spawn the
    /// per-hook scheduler task (see `hook_manager`).
    fn hook_schedule<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        params: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// `hook.list`: hooks in a workspace, optionally one agent's; active
    /// only by default, retired rows as a light projection on request.
    fn hook_list<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        agent_id: Option<AgentId>,
        include_retired: bool,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// Wire `hook.list`: one page of the workspace's hooks.
    fn hook_list_page<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        params: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// `hook.get` (MCP-only): one hook row (including `code`) by id, active
    /// or terminal; hooks from other workspaces read as `NotFound`.
    fn hook_get<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        hook_id: intent_core::HookId,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// `hook.cancel`: stop an active hook; an agent caller may only cancel
    /// its own hooks, while the FE path (`caller = None`) cancels any hook
    /// and wakes the owning agent with a notice.
    fn hook_cancel<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        hook_id: intent_core::HookId,
        caller: Option<AgentId>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// `hook.runNow`: trigger an immediate run of an active hook.
    fn hook_run_now<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        hook_id: intent_core::HookId,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// `terminal.create`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the terminal.create RPC shape plus svc"
    )]
    fn terminal_create<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        cols: u16,
        rows: u16,
        cwd: Option<String>,
        command: Option<String>,
        env: Option<std::collections::BTreeMap<String, String>>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// `terminal.create` with a `target`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the terminal.create RPC shape plus svc"
    )]
    fn terminal_create_at<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        cols: u16,
        rows: u16,
        cwd: Option<String>,
        command: Option<String>,
        env: Option<std::collections::BTreeMap<String, String>>,
        target: intent_core::terminal_targets::TerminalTargetRequest,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        let _ = (svc, workspace_id, cols, rows, cwd, command, env, target);
        Box::pin(async {
            Err(Error::Unsupported(
                "this daemon has no terminal targets".into(),
            ))
        })
    }

    /// `terminal.targets`.
    fn terminal_targets<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        let _ = (svc, workspace_id);
        Box::pin(async {
            Err(Error::Unsupported(
                "this daemon has no terminal targets".into(),
            ))
        })
    }

    /// `terminal.write`.
    fn terminal_write<'a>(
        &'a self,
        svc: &'a Services,
        terminal_id: String,
        data: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// `terminal.resize`.
    fn terminal_resize<'a>(
        &'a self,
        svc: &'a Services,
        terminal_id: String,
        cols: u16,
        rows: u16,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// `terminal.kill`.
    fn terminal_kill<'a>(
        &'a self,
        svc: &'a Services,
        terminal_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// `terminal.getBuffer`.
    fn terminal_get_buffer<'a>(
        &'a self,
        svc: &'a Services,
        terminal_id: String,
        max_bytes: Option<i64>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// `terminal.list`.
    fn terminal_list<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// `terminal.readOutput`.
    fn terminal_read_output<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        terminal_id: String,
        max_lines: Option<i64>,
        paginate: Option<bool>,
        page_token: Option<String>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// `browser.listTabs`.
    fn browser_list_tabs<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'a, Result<Vec<BrowserTab>>>;

    /// `browser.listTabs { hosted: true }`.
    fn browser_list_hosted_tabs<'a>(
        &'a self,
        svc: &'a Services,
        host: ClientId,
    ) -> BoxFuture<'a, Result<Vec<BrowserTab>>>;

    /// `browser.upsertTab`.
    fn browser_upsert_tab<'a>(
        &'a self,
        svc: &'a Services,
        host: ClientId,
        tab: BrowserTabInput,
    ) -> BoxFuture<'a, Result<BrowserTab>>;

    /// `browser.removeTab`.
    fn browser_remove_tab<'a>(
        &'a self,
        svc: &'a Services,
        host: ClientId,
        tab_id: String,
    ) -> BoxFuture<'a, Result<()>>;

    /// `browser.syncTabs`.
    fn browser_sync_tabs<'a>(
        &'a self,
        svc: &'a Services,
        host: ClientId,
        tabs: Vec<BrowserTabInput>,
    ) -> BoxFuture<'a, Result<Vec<String>>>;

    /// `browser.exec` (agent-initiated CDP forward).
    fn browser_exec<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        actions: Vec<serde_json::Value>,
        tab_id: Option<String>,
        agent_id: Option<AgentId>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// Word a `browser.*` reverse-dispatch error for its caller: an offline
    /// client is named (falling back to its stored name). Core's
    /// `ws.browser.clients()` route view uses the runtime's wording.
    fn browser_dispatch_error_message<'a>(
        &'a self,
        svc: &'a Services,
        err: intent_core::ReverseDispatchError,
    ) -> BoxFuture<'a, String>;

    /// `browser.navigateTab`.
    fn browser_navigate_tab<'a>(
        &'a self,
        svc: &'a Services,
        tab_id: String,
        url: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// `browser.closeTab`.
    fn browser_close_tab<'a>(
        &'a self,
        svc: &'a Services,
        tab_id: String,
        force: bool,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// Re-home every claimed browser tab of `workspace_id` to `new_host`,
    /// the workspace's new driving-client pin (REV-2 Model 10). Nothing moves
    /// once `new_host` is no longer the stored pin: a later setter, in any
    /// process, moves the tabs to its own.
    fn migrate_claimed_browser_tabs<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        new_host: &'a ClientId,
    ) -> BoxFuture<'a, Result<()>>;

    /// `client.hello` follow-up (intent-hq/intent#8045): move the open browser
    /// tabs still hosted by `superseded` (earlier ids of the hello'd device,
    /// already limited by the transport to ids the caller may act as) onto
    /// `client_id`. Returns how many tabs moved.
    fn rehome_superseded_browser_tabs<'a>(
        &'a self,
        svc: &'a Services,
        client_id: ClientId,
        superseded: Vec<ClientId>,
    ) -> BoxFuture<'a, Result<usize>>;

    /// Run a new workspace's effective setup script in its "Setup"
    /// terminal and wait for it to exit. Resolves to `(ran_script,
    /// exit_code)`: whether the script was spawned, and its observed exit
    /// code. The caller owns the `workspace:setup:*` lifecycle around it.
    fn run_setup_script(
        &self,
        svc: &Services,
        run: SetupScriptRun,
    ) -> BoxFuture<'static, (bool, Option<u32>)>;

    /// Run a workspace's `archiveScript` (intent-hq/intent#8850) in its
    /// folder as a plain child process and wait for it to exit (bounded by
    /// [`ARCHIVE_SCRIPT_TIMEOUT`]). Never fails the caller: every outcome,
    /// including a spawn failure, is reported in the result.
    fn run_archive_script(
        &self,
        svc: &Services,
        run: ArchiveScriptRun,
    ) -> BoxFuture<'static, ArchiveScriptOutcome>;

    // Hook and script-monitor state agents read and settle (agent views,
    // waiting annotations, retire/delete sweeps, turn admission). Each
    // behaves exactly as the runtime `Services` method of the same name; the
    // async ones box that method's future, adding no await point.

    /// The active hooks `agent_id` owns, as hook rows.
    fn active_hooks_for_agent<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Vec<serde_json::Value>>;

    /// The active hooks of `workspace_id`, keyed by owning agent id.
    fn active_hooks_by_agent<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, HashMap<String, Vec<serde_json::Value>>>;

    /// Add `waitingOnHooks` to an idle payload when `agent_id` owns active
    /// hooks; resolves to the hook rows.
    fn annotate_waiting_on_hooks<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        data: &'a mut serde_json::Value,
    ) -> BoxFuture<'a, Vec<serde_json::Value>>;

    /// Cancel every active hook `agent_id` owns (retire sweep).
    fn cancel_agent_hooks<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, ()>;

    /// The active script monitors `agent_id` owns, as waiting rows.
    fn active_script_monitors_for_agent<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Vec<serde_json::Value>>;

    /// Add `waitingOnScriptMonitors` to an idle payload when `agent_id` owns
    /// active script monitors.
    fn annotate_waiting_on_script_monitors<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        data: &'a mut serde_json::Value,
    ) -> BoxFuture<'a, ()>;

    /// Cancel the active script monitors of `workspace_id` (only `agent_id`'s
    /// when given), recording `reason`.
    fn cancel_script_monitors<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        agent_id: Option<&'a AgentId>,
        reason: &'a str,
    ) -> BoxFuture<'a, Result<()>>;

    /// [`Self::cancel_script_monitors`] without the completion redelivery:
    /// returns the owners the caller must pass to
    /// `Services::redeliver_completion_after_queue_mutation`. For a caller
    /// holding an archive fence: redelivery can start a turn, and a turn-start
    /// gate ranks before the fence (see [`crate::lock_order`]).
    fn cancel_script_monitors_deferring_redelivery<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        agent_id: Option<&'a AgentId>,
        reason: &'a str,
    ) -> BoxFuture<'a, Result<Vec<AgentId>>>;

    /// Whether `metadata` is a script-monitor wake whose workspace is being
    /// exported (its delivery must wait).
    fn script_monitor_export_blocked(
        &self,
        svc: &Services,
        metadata: Option<&serde_json::Value>,
    ) -> bool;

    /// Re-queue an export-blocked script-monitor wake for `agent_id`;
    /// `false` (nothing queued) when it is not blocked.
    fn defer_script_monitor_for_export(
        &self,
        svc: &Services,
        agent_id: &AgentId,
        content: &str,
        metadata: Option<&serde_json::Value>,
    ) -> bool;

    /// Record which script-monitor wake (if any) `agent_id`'s starting turn
    /// delivers.
    fn track_script_monitor_worker(
        &self,
        svc: &Services,
        agent_id: &AgentId,
        metadata: Option<&serde_json::Value>,
    );

    /// Complete the script-monitor delivery `agent_id`'s finished turn
    /// carried, if any.
    fn settle_script_monitor_worker<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, ()>;

    /// Admit a turn carrying `metadata` under the monitor lane: `true` for a
    /// non-monitor turn or an accepted monitor delivery.
    fn admit_script_monitor_turn<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        metadata: Option<&'a serde_json::Value>,
    ) -> BoxFuture<'a, Result<bool>>;

    /// Whether a turn carrying `metadata` may still be delivered to
    /// `agent_id` (`true` for a non-monitor turn).
    fn script_monitor_delivery_allowed<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        metadata: Option<&'a serde_json::Value>,
    ) -> BoxFuture<'a, Result<bool>>;

    /// Record script-monitor delivery `monitor_id` to `agent_id` as finished.
    fn complete_script_monitor_delivery<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        monitor_id: &'a str,
    ) -> BoxFuture<'a, ()>;

    /// The lane that serializes script-monitor delivery with queue
    /// suppression and exports.
    fn script_monitor_lane<'a>(&'a self, svc: &'a Services) -> &'a tokio::sync::Mutex<()>;

    /// A remote agent's forwarded `ws.script.*` call (`remoteScripts: 1`):
    /// `caller` is the agent and its machine. Reads act on any script; runs
    /// are the caller's machine runs. The error is the frame's message.
    fn remote_script_call<'a>(
        &'a self,
        svc: &'a Services,
        caller: RemoteScriptCaller,
        method: &'a str,
        args: serde_json::Value,
        budget: std::time::Duration,
    ) -> BoxFuture<'a, std::result::Result<serde_json::Value, String>> {
        let _ = (svc, caller, args, budget);
        Box::pin(async move {
            Err(format!(
                "remote-agent-unsupported: `{method}` is not supported on remote agents by this backend"
            ))
        })
    }

    /// An app or local-agent `script.<method>` addressed to a remote agent's
    /// machine run (`remoteAgentId`): `status`, `output`, `stop` or
    /// `restart` of an existing run; `start` and `run` are refused.
    fn machine_run_call<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
        method: String,
        params: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        let _ = (svc, workspace_id, params);
        Box::pin(async move {
            Err(Error::InvalidParams(format!(
                "script.{method}: remoteAgentId is not supported by this daemon"
            )))
        })
    }

    /// A script frame from machine `node_id` (`scriptStarted`,
    /// `scriptOutput`, `scriptExited`).
    fn machine_script_frame<'a>(
        &'a self,
        svc: &'a Services,
        node_id: &'a str,
        frame: intent_core::node_link::LinkFrame,
    ) -> BoxFuture<'a, ()> {
        let _ = (svc, node_id, frame);
        Box::pin(async {})
    }

    /// `workspace_id` became active with a ready checkout (its local setup
    /// or its home's setup finished, or it was unarchived): start the home
    /// run of each saved `autoStart` script. A no-op by default.
    fn start_auto_start<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'a, ()> {
        let _ = (svc, workspace_id);
        Box::pin(async {})
    }

    /// `workspace_id` was archived: stop each of its running scripts with
    /// `script.stop` semantics while the row stays archived. A no-op by
    /// default.
    fn stop_archived_workspace_scripts<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, ()> {
        let _ = (svc, workspace_id);
        Box::pin(async {})
    }

    /// Machine `node_id`'s link ended: every live machine run on it is lost
    /// with `reason` (`remote-script-lost: …`).
    fn machine_link_lost<'a>(
        &'a self,
        svc: &'a Services,
        node_id: &'a str,
        reason: &'a str,
    ) -> BoxFuture<'a, ()> {
        let _ = (svc, node_id, reason);
        Box::pin(async {})
    }

    /// The active machine-run script monitors (remote agents' watches,
    /// held in memory beside the stored ones), only `workspace_id`'s when
    /// given, as `(workspace, owner, waiting row)`.
    fn machine_script_monitors_waiting(
        &self,
        svc: &Services,
        workspace_id: Option<&WorkspaceId>,
    ) -> Vec<(WorkspaceId, AgentId, serde_json::Value)> {
        let _ = (svc, workspace_id);
        Vec::new()
    }

    /// Whether a machine run is live on `node_id` (its link is then wanted).
    fn machine_runs_live(&self, svc: &Services, node_id: &str) -> bool {
        let _ = (svc, node_id);
        false
    }

    /// A final stop for `agent_id` is under way: the machine stops its
    /// scripts itself, so their exits end the runs (no restart).
    fn machine_runs_final_stop_begun(&self, svc: &Services, agent_id: &AgentId) {
        let _ = (svc, agent_id);
    }

    /// The machine acknowledged `agent_id`'s final stop: settle its machine
    /// runs never seen ending as lost with `reason` and drop its entries.
    fn machine_runs_final_stop_acked<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        reason: &'a str,
    ) -> BoxFuture<'a, ()> {
        let _ = (svc, agent_id, reason);
        Box::pin(async {})
    }

    /// Lease end for several agents at once (`remoteMachines.remove`): send
    /// every stop, wait once until `deadline`, drop their entries. Returns
    /// the agents with an unacknowledged script stop.
    fn end_agents_machine_runs<'a>(
        &'a self,
        svc: &'a Services,
        agents: &'a [AgentId],
        deadline: tokio::time::Instant,
        reason: &'a str,
    ) -> BoxFuture<'a, Vec<AgentId>> {
        let _ = (svc, agents, deadline, reason);
        Box::pin(async { Vec::new() })
    }

    /// Lease end: stop each of `agent_id`'s live machine runs and wait for
    /// their acknowledgements until `deadline`, then drop its entries.
    /// Returns whether every stop was acknowledged.
    fn end_agent_machine_runs<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        deadline: tokio::time::Instant,
        reason: &'a str,
    ) -> BoxFuture<'a, bool> {
        let _ = (svc, agent_id, deadline, reason);
        Box::pin(async { true })
    }

    /// Stop every script of `workspace_id` and refuse new launches while the
    /// returned guard lives (workspace retire).
    fn close_workspace_scripts<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Box<dyn ScriptsClosing>>;

    /// Atomically refuse new script launches for `workspace_id` if no script
    /// (command, service, or remote machine run) is currently live or admitted.
    /// Returns `None` without stopping anything when a script is active;
    /// dropping the returned guard reopens launches.
    fn try_guard_workspace_no_running_scripts<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Option<Box<dyn ScriptsClosing>>>;

    // Daemon and workspace lifecycle entry points core reaches the runtime
    // through (boot hydration, shutdown, workspace delete / archive, the
    // host execution context, and agents' ACP terminal host). Each behaves
    // exactly as the runtime code it forwards to; the async ones box that
    // future, adding no await point.

    /// Recover pending script monitors, start their maintenance loop and
    /// hydrate the script registry from the store; resolves to the number of
    /// scripts loaded.
    fn hydrate_scripts<'a>(&'a self, svc: &'a Services) -> BoxFuture<'a, Result<usize>>;

    /// After a workspace import commits: recover script monitors, start
    /// their maintenance loop, and refresh the live definitions of the
    /// imported `script_ids` of `workspace_id`. Best-effort: failures are
    /// logged, never returned.
    fn recover_imported_scripts<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        script_ids: &'a [String],
    ) -> BoxFuture<'a, ()>;

    /// Write the missing job rows of active hooks (imported ones), so the
    /// job runner runs them; resolves to the rows written.
    fn reconcile_hook_jobs<'a>(&'a self, svc: &'a Services) -> BoxFuture<'a, Result<usize>>;

    /// Command-mode script runs in flight and the last settlement time.
    fn command_script_activity(&self, svc: &Services) -> CommandScriptActivity;

    /// Whether `workspace_id` has a command-mode script run in flight.
    fn workspace_scripts_running(&self, svc: &Services, workspace_id: &WorkspaceId) -> bool;

    /// Whether `workspace_id` has any live or admitted script (command,
    /// service, or remote machine run).
    fn workspace_any_script_running(&self, svc: &Services, workspace_id: &WorkspaceId) -> bool;

    /// Stop every managed script and kill every PTY session for daemon
    /// shutdown; resolves to `(scripts_stopped, ptys_killed)`.
    fn stop_all_scripts<'a>(&'a self, svc: &'a Services) -> BoxFuture<'a, (usize, usize)>;

    /// Stop every hook run in flight in this process (agent-delivery
    /// shutdown).
    fn clear_hook_tasks(&self, svc: &Services);

    /// Stop `workspace_id`'s hook runs in flight in this process (workspace
    /// delete).
    fn abort_workspace_hook_tasks<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, ()>;

    /// Cancel every active hook of `workspace_id` (archive sweep); resolves
    /// to the cancelled `(name, id)` pairs per owning agent.
    fn cancel_workspace_hooks<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, BTreeMap<AgentId, Vec<(String, HookId)>>>;

    /// Delete `workspace_id`'s on-disk script output; `false` when the
    /// best-effort delete failed.
    fn delete_workspace_script_output<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, bool>;

    /// The host execution context snapshot (`host.executionContext`).
    fn execution_context_snapshot<'a>(
        &'a self,
        svc: &'a Services,
    ) -> BoxFuture<'a, Result<HostExecutionContext>>;

    /// The ACP terminal host an agent session's provider drives: PTY
    /// terminals on the shared host, scoped to `agent_id`, spawned through a
    /// shell when `terminal_requires_shell`, defaulting to `session_cwd`.
    fn agent_terminal_host(
        &self,
        svc: &Services,
        agent_id: &AgentId,
        terminal_requires_shell: bool,
        session_cwd: Option<PathBuf>,
    ) -> Arc<dyn intent_acp::TerminalHost>;
}

/// Deterministic `PtyHost` scope for ACP terminals spawned by `agent_id`.
#[must_use]
pub fn agent_terminal_scope(agent_id: &AgentId) -> String {
    format!("agent:{}", agent_id.0)
}

/// A workspace's script closing mark ([`RuntimePort::close_workspace_scripts`]):
/// dropping it reopens the workspace for script launches.
pub trait ScriptsClosing: Send {
    /// Script ids the close could not fully stop and settle.
    fn unsettled(&self) -> &[String];
}

/// The core-internal entry points of an unregistered runtime port fail
/// with this error (they have no `WorkspaceApi` default to mirror).
fn runtime_unavailable() -> Error {
    Error::Internal("runtime feature not registered".to_string())
}

/// One workspace-creation setup-script run ([`RuntimePort::run_setup_script`]).
pub struct SetupScriptRun {
    pub workspace_id: WorkspaceId,
    /// The provisioned worktree: the script's cwd and `.intent/` parent.
    pub worktree: PathBuf,
    /// The effective setup script body.
    pub script: String,
    /// `MAIN_CHECKOUT`.
    pub repo_path: String,
    /// `BRANCH_NAME`.
    pub branch_name: String,
    /// `SOURCE_BRANCH`.
    pub source_branch: String,
}

/// How long an archive script may run before its process group is killed.
pub const ARCHIVE_SCRIPT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);

/// Which lifecycle step ran an archive script; logged as `trigger`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveScriptTrigger {
    Archive,
    Delete,
    Retire,
}

impl ArchiveScriptTrigger {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Archive => "archive",
            Self::Delete => "delete",
            Self::Retire => "retire",
        }
    }
}

/// One archive-script run ([`RuntimePort::run_archive_script`]). The env
/// matches the setup script's.
pub struct ArchiveScriptRun {
    pub workspace_id: WorkspaceId,
    pub trigger: ArchiveScriptTrigger,
    /// The workspace folder: the script's cwd and `.intent/` parent.
    pub worktree: PathBuf,
    /// The `archiveScript` body.
    pub script: String,
    /// `MAIN_CHECKOUT`.
    pub repo_path: String,
    /// `BRANCH_NAME`.
    pub branch_name: String,
    /// `SOURCE_BRANCH`.
    pub source_branch: String,
}

/// How an archive-script run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveScriptOutcome {
    /// No runtime is registered to run it.
    NotRun,
    Succeeded,
    /// Exited non-zero; `None` when no exit code was observed (a signal).
    Failed {
        exit_code: Option<i32>,
    },
    TimedOut,
    CouldNotStart,
}

impl ArchiveScriptOutcome {
    /// The workspace card message for a failed run; `None` otherwise.
    #[must_use]
    pub fn failure_message(self) -> Option<String> {
        match self {
            Self::NotRun | Self::Succeeded => None,
            Self::Failed {
                exit_code: Some(code),
            } => Some(format!("Archive script failed (exit code {code}).")),
            Self::Failed { exit_code: None } => Some("Archive script failed.".to_string()),
            Self::TimedOut => Some(format!(
                "Archive script timed out after {} minutes.",
                ARCHIVE_SCRIPT_TIMEOUT.as_secs() / 60
            )),
            Self::CouldNotStart => Some("Archive script could not start.".to_string()),
        }
    }
}

/// Command-mode run activity for the idle update handshake (see
/// [`RuntimePort::command_script_activity`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CommandScriptActivity {
    /// Command runs in flight: admitted and not yet durably settled, or with
    /// a live process. A run stays in flight after its process exits until
    /// its result is persisted, so a restart never races the settlement.
    pub in_flight: usize,
    /// When the most recent command run settled, so a run that starts and
    /// ends between two samples still restarts an idle grace.
    pub last_settled_at: Option<std::time::Instant>,
}

/// Provider background-worker activity for the idle update handshake (see
/// `Services::background_worker_activity`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BackgroundWorkerActivity {
    /// Agents whose current provider connection vouches for at least one
    /// running background worker (§5.5b).
    pub in_flight: usize,
    /// When the most recent running background worker settled (ended,
    /// disconnected, replaced, or released), so short-lived background work
    /// between two samples still restarts an idle grace.
    pub last_settled_at: Option<std::time::Instant>,
}

/// The queued-message id of a durable wake, if `metadata` describes one: a
/// script-monitor wake (`script-monitor:<id>`) or a hook wake
/// ([`hook_wake_id`]). Shared by runtime and agents.
#[expect(
    clippy::must_use_candidate,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn wake_id(metadata: Option<&serde_json::Value>) -> Option<String> {
    let md = metadata?;
    is_durable_monitor_wake(md)
        .then(|| {
            md["monitorId"]
                .as_str()
                .map(|id| format!("script-monitor:{id}"))
        })
        .flatten()
        .or_else(|| hook_wake_id(metadata))
}

/// The deterministic id of a hook wake (`hook-wake:<hook>:<n>`, the hook's
/// outbox entry), if `metadata` describes one: its queue entry and message
/// row take this id, so a redelivered wake is a no-op.
#[must_use]
pub fn hook_wake_id(metadata: Option<&serde_json::Value>) -> Option<String> {
    let md = metadata?;
    (md["type"] == "hook_wake")
        .then(|| md["wakeId"].as_str().map(str::to_owned))
        .flatten()
}

/// The monitor id of a durable script-monitor wake, if `metadata` describes one.
#[expect(
    clippy::must_use_candidate,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn monitor_id(metadata: Option<&serde_json::Value>) -> Option<&str> {
    let md = metadata?;
    is_durable_monitor_wake(md)
        .then(|| md["monitorId"].as_str())
        .flatten()
}

/// A home-run monitor wake, backed by a stored notification. A machine-run
/// wake (`remoteAgentId`) carries the same card metadata but no stored
/// record, so it is delivered as an ordinary message.
fn is_durable_monitor_wake(md: &serde_json::Value) -> bool {
    md["type"] == "script_monitor_wake" && md.get("remoteAgentId").is_none()
}

/// How a cancel transition (the runtime's `HookServicesExt::cancel_active_hook`,
/// [`Services::cancel_active_pr_monitor`]) settles the owner's deferred
/// completion watches. A completion watch on an idle owner defers while the
/// owner has active hooks / PR monitors, so cancelling the LAST one must
/// re-run the deferral backstop
/// ([`Services::redeliver_completion_after_queue_mutation`]) — either
/// through a wake or directly — or the watch strands forever.
#[derive(Debug, Clone, Copy)]
pub enum CancelSettlement<'a> {
    /// Wake the owner with this notice; the wake runs the backstop itself
    /// after the delivery attempt (FE/app cancel).
    Notify(&'a str),
    /// No wake; run the backstop directly (owner-side cancel, retire sweep).
    Resettle,
    /// Neither: the caller sweeps several items and runs the backstop ONCE
    /// per owner after queueing its consolidated wake (archive sweep). The
    /// per-item backstop would otherwise see an empty queue and no remaining
    /// watches on the final item and synthesize a genuine completion,
    /// consuming a parent's watch BEFORE the consolidated notice is queued.
    Deferred,
}

/// The agent-wake feature: what the runtime (script monitors, hooks, script
/// ownership checks) and host execution need from agents, so they never name
/// agent types. Implemented on the agents side (`crate::agent_wake`).
///
/// Each method behaves exactly as the agent call it replaces; the async ones
/// box the same future, adding no await point.
pub trait AgentWakePort: Send + Sync + 'static {
    /// Deliver `content` to `agent_id` as a wake message, starting a turn or
    /// queueing it (`Services::deliver_wake_message`).
    fn deliver_wake_message<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        agent_id: &'a AgentId,
        content: &'a str,
        metadata: Option<&'a serde_json::Value>,
    ) -> BoxFuture<'a, Result<serde_json::Value>>;

    /// Queue an automatic message for `agent_id` (no attachments, prepend or
    /// interrupt) under `message_id`, without draining. Returns the queue
    /// row describing the queued entry.
    ///
    /// # Errors
    ///
    /// [`Error::Internal`] if the queued entry cannot be serialized; the
    /// message is queued either way.
    fn enqueue_automatic_message(
        &self,
        svc: &Services,
        agent_id: &AgentId,
        message_id: Option<String>,
        content: String,
        metadata: Option<serde_json::Value>,
    ) -> Result<intent_store::AgentQueueRow>;

    /// Persist `agent_id`'s queue snapshot and publish `agent:queue_updated`.
    fn publish_queue_updated<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, ()>;

    /// The live queue drainer (the agent manager), if one is attached. The
    /// caller holds the handle across the steps that need it.
    fn queue_drainer(&self, svc: &Services) -> Option<Arc<dyn AgentQueueDrainer>>;

    /// The per-agent gate that serializes retirement with restore; hold its
    /// lock to keep `agent_id` from retiring meanwhile. Take it before any
    /// archive fence (see [`crate::lock_order`]).
    fn retirement_gate(&self, svc: &Services, agent_id: &AgentId) -> crate::RetirementGate;

    /// Whether `status` is terminal: the agent can no longer receive wakes.
    fn is_terminal_status(&self, status: AgentStatus) -> bool;

    /// Whether settings turn `provider_id` off (PROTOCOL §5.12 "Effective
    /// provider enablement").
    fn provider_is_disabled(
        &self,
        provider_id: &str,
        settings: &intent_core::settings_file::SettingsFile,
    ) -> bool;
}

/// Drains an agent's message queue: starts the next queued turn if the agent
/// is idle ([`AgentWakePort::queue_drainer`]).
pub trait AgentQueueDrainer: Send + Sync {
    fn try_drain_queue(
        self: Arc<Self>,
        agent_id: AgentId,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'static, ()>;
}

/// The agent-wake port of a `Services` no agents feature was registered on:
/// there is no agent to wake. Deliveries and enqueues fail, there is no
/// drainer, every status is terminal and no provider is disabled.
#[derive(Default)]
pub struct UnavailableAgentWake;

fn agent_wake_unavailable() -> Error {
    Error::Internal("agent wake port not registered".into())
}

impl AgentWakePort for UnavailableAgentWake {
    fn deliver_wake_message<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _agent_id: &'a AgentId,
        _content: &'a str,
        _metadata: Option<&'a serde_json::Value>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        Box::pin(async { Err(agent_wake_unavailable()) })
    }

    fn enqueue_automatic_message(
        &self,
        _svc: &Services,
        _agent_id: &AgentId,
        _message_id: Option<String>,
        _content: String,
        _metadata: Option<serde_json::Value>,
    ) -> Result<intent_store::AgentQueueRow> {
        Err(agent_wake_unavailable())
    }

    fn publish_queue_updated<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn queue_drainer(&self, _svc: &Services) -> Option<Arc<dyn AgentQueueDrainer>> {
        None
    }

    fn retirement_gate(&self, _svc: &Services, _agent_id: &AgentId) -> crate::RetirementGate {
        crate::RetirementGate::default()
    }

    fn is_terminal_status(&self, _status: AgentStatus) -> bool {
        true
    }

    fn provider_is_disabled(
        &self,
        _provider_id: &str,
        _settings: &intent_core::settings_file::SettingsFile,
    ) -> bool {
        false
    }
}

/// The agent-manager runtime of a remote agent: the same contract a local
/// agent's runtime implements, so turn orchestration, queueing and
/// transcripts are shared.
pub type RemoteRuntime = dyn AgentRuntime<
    Prompt = Vec<intent_acp::session::ContentBlock>,
    PromptOutcome = intent_acp::session::PromptOutcome,
    Activity = intent_acp::session::ActivityTracker,
    Error = intent_acp::AcpError,
    Notifications = Arc<
        tokio::sync::Mutex<
            tokio::sync::mpsc::UnboundedReceiver<intent_acp::transport::IncomingNotification>,
        >,
    >,
>;

/// The remote-launch feature: run agents on a configured execution node.
///
/// A create with a placement first asks [`RemoteLaunchPort::admit`] (no
/// effects), persists the agent with the returned view, then
/// [`RemoteLaunchPort::launch`] places it on the node. Its provider process
/// starts on its first turn, when the agent manager asks for its
/// [`RemoteLaunchPort::runtime`].
/// Pre-registered deferral of a self-archiving remote agent's workspace home,
/// held across the archive DB commit so no concurrent resend or bind can send
/// the newly inserted `home_stop` before `send_home_stops` hands it off to the
/// turn-completion waiter. Dropping without calling [`Self::disarm`] releases
/// the deferral immediately.
pub struct SelfArchiveHomeStopHold {
    node_id: String,
    home_id: intent_core::HomeId,
    caller_agent_id: AgentId,
    token: u64,
    release: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl SelfArchiveHomeStopHold {
    #[must_use]
    pub fn new(
        node_id: String,
        home_id: intent_core::HomeId,
        caller_agent_id: AgentId,
        token: u64,
        release: impl FnOnce() + Send + Sync + 'static,
    ) -> Self {
        Self {
            node_id,
            home_id,
            caller_agent_id,
            token,
            release: Some(Box::new(release)),
        }
    }

    #[must_use]
    pub fn matches(&self, node_id: &str, home_id: &intent_core::HomeId) -> bool {
        self.node_id == node_id && &self.home_id == home_id
    }

    /// Take ownership of the deferral token without running the drop cleanup.
    #[must_use]
    pub fn disarm(mut self) -> (String, intent_core::HomeId, AgentId, u64) {
        self.release = None;
        (
            std::mem::take(&mut self.node_id),
            std::mem::replace(&mut self.home_id, intent_core::HomeId(String::new())),
            std::mem::replace(&mut self.caller_agent_id, AgentId::from("")),
            self.token,
        )
    }
}

impl Drop for SelfArchiveHomeStopHold {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            release();
        }
    }
}

pub trait RemoteLaunchPort: Send + Sync + 'static {
    /// The configured node's supported platforms, and those that can take
    /// an agent now. Nothing when no node is configured.
    fn placements<'a>(&'a self, svc: &'a Services) -> BoxFuture<'a, Result<PlatformAvailability>>;

    /// Platform discovery for `ws.help("agent")` and the tool description:
    /// the configured node, its platforms and how to place an agent on it.
    /// `None` when no node is configured. `render` is the session's
    /// harness version's renderer (`harness::placement_help_renderer`).
    /// Profile rows are left out for a workspace shared with guests.
    fn placement_help<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a intent_core::WorkspaceId,
        render: intent_core::machine_selection::PlacementHelpRenderer,
    ) -> BoxFuture<'a, Option<String>>;

    /// The line a remote agent's instructions carry when its machine's link
    /// is older than nodeProtocol 11 and the agent would have had user MCP
    /// servers: they are not proxied there. `None` otherwise.
    fn mcp_servers_notice<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async { None })
    }

    /// One piece of `read.path` in remote agent `agent_id`'s checkout, read
    /// on its machine (`checkoutRead`, nodeProtocol 16) for `ws.file.pull`.
    /// A paused cloud machine is resumed for it. Refuses with
    /// `file-pull-unsupported` by default (no machines here).
    ///
    /// # Errors
    ///
    /// `InvalidParams` with a `file-pull-*` code: `unsupported` for a
    /// machine on an older link, or the machine's own refusal; `Internal`
    /// when the machine cannot be reached.
    fn checkout_piece<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
        _read: crate::checkout_transfer::PieceRequest,
    ) -> BoxFuture<'a, Result<intent_core::node_link::CheckoutPiece>> {
        Box::pin(async {
            Err(Error::InvalidParams(
                "file-pull-unsupported: this backend does not run agents on machines".into(),
            ))
        })
    }

    /// Check that an agent with `placement` and `needs` (its provider,
    /// model and whether a profile is sent) can start in `workspace_id`
    /// now, before anything is created, and resolve where it would run.
    ///
    /// # Errors
    ///
    /// [`Error::PlacementUnavailable`] when no node matches the platform or
    /// has capacity (or no node is configured); [`Error::ModelUnavailable`]
    /// when no machine offers the provider and model;
    /// [`Error::MachineUpdateRequired`] for a version gap;
    /// [`Error::InvalidParams`] for an unsupported placement or a workspace
    /// without a commit to start from.
    fn admit<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        placement: &'a AgentPlacement,
        needs: &'a RemoteLaunchNeeds,
    ) -> BoxFuture<'a, Result<RemotePlacementView>>;

    /// [`Self::admit`] for an agent whose workspace does not exist yet
    /// (`workspace.create`'s initial agent): the same checks and machine
    /// choice, before anything is created, with an empty `base_commit` that
    /// [`Self::checkout_base`] fills once the workspace commits. Refuses as a
    /// daemon without machines by default.
    ///
    /// # Errors
    ///
    /// As [`Self::admit`], except for the workspace's commit.
    fn admit_new_workspace<'a>(
        &'a self,
        svc: &'a Services,
        placement: &'a AgentPlacement,
        needs: &'a RemoteLaunchNeeds,
    ) -> BoxFuture<'a, Result<RemotePlacementView>> {
        let _ = (svc, needs);
        Box::pin(async move {
            let failure =
                PlatformAvailability::none(intent_core::now_iso()).unavailable(placement.clone());
            Err(Error::PlacementUnavailable(Box::new(failure)))
        })
    }

    /// The home of a workspace being created on an orchestrator (nodes.md
    /// "Workspace homes" → "Choosing the home"): the initial agent's machine
    /// when it can be a home, else the first row of the ordered machine
    /// list that can be one now. A fresh `homeId`, `attached`. Nothing is
    /// written.
    ///
    /// # Errors
    ///
    /// [`Error::MachineUpdateRequired`] when the only candidates are below
    /// nodeProtocol 19; [`Error::PlacementUnavailable`] (`no-agent-machine`)
    /// when no machine can be a home; that error by default.
    fn choose_home<'a>(
        &'a self,
        svc: &'a Services,
        initial: Option<&'a intent_core::remote_launch::RemotePlacementView>,
    ) -> BoxFuture<'a, Result<intent_core::WorkspaceHome>> {
        let _ = (svc, initial);
        Box::pin(async { Err(no_execution_node()) })
    }

    /// Dial the workspace's home machine before a terminal start (outside
    /// the archive fence); a no-op by default.
    ///
    /// # Errors
    ///
    /// `home-unavailable` when the home's machine cannot be reached.
    fn connect_home<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<()>> {
        let _ = (svc, workspace_id);
        Box::pin(async { Ok(()) })
    }

    /// Start a terminal (or an exec process) on the workspace's home
    /// (nodeProtocol 19) as a remote PTY in `pty`. `None` when the
    /// workspace has no home on a machine, so the caller runs it here.
    ///
    /// # Errors
    ///
    /// `home-unavailable` when the home's machine cannot run it now.
    fn open_home_terminal<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        pty: &'a Arc<intent_pty::PtyHost>,
        open: HomeTerminalOpen,
    ) -> BoxFuture<'a, Result<Option<intent_pty::PtyId>>> {
        let _ = (svc, workspace_id, pty, open);
        Box::pin(async { Ok(None) })
    }

    /// Dial `target`'s machine before [`Self::open_target_terminal`], as
    /// [`Self::connect_home`] does for the home.
    ///
    /// # Errors
    ///
    /// As [`Self::open_target_terminal`].
    fn connect_terminal_target<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        target: &'a intent_core::terminal_targets::TerminalTargetRequest,
    ) -> BoxFuture<'a, Result<()>> {
        let _ = target;
        self.connect_home(svc, workspace_id)
    }

    /// Start a terminal on `target` for the workspace (nodes.md "Terminal
    /// targets"): the home as [`Self::open_home_terminal`], a remote agent's
    /// checkout or a machine's home directory. `None` when the
    /// workspace has no home on a machine and the target is the home.
    ///
    /// # Errors
    ///
    /// `terminal-target-unknown`, `terminal-target-unavailable`,
    /// `machine-update-required` or the home's errors.
    fn open_target_terminal<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        target: &'a intent_core::terminal_targets::TerminalTargetRequest,
        pty: &'a Arc<intent_pty::PtyHost>,
        open: HomeTerminalOpen,
    ) -> BoxFuture<'a, Result<Option<intent_pty::PtyId>>> {
        let _ = (svc, workspace_id, target, pty, open);
        Box::pin(async {
            Err(Error::Unsupported(
                "this daemon has no terminal targets".into(),
            ))
        })
    }

    /// `terminal.targets` rows for the workspace (nodes.md "Terminal
    /// targets"). A daemon without remote machines has none.
    ///
    /// # Errors
    ///
    /// When the store cannot be read.
    fn terminal_targets<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<Vec<intent_core::terminal_targets::TerminalTarget>>> {
        let _ = (svc, workspace_id);
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Start a `host.execStream` process on the workspace's home
    /// (nodeProtocol 19, an exec-mode `ptyOpen`). `None` when the workspace
    /// has no home on a machine, so the caller runs it here.
    ///
    /// # Errors
    ///
    /// `home-unavailable` when the home's machine cannot run it now.
    fn open_home_exec<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        open: HomeExecOpen,
    ) -> BoxFuture<'a, Result<Option<HomeExec>>> {
        let _ = (svc, workspace_id, open);
        Box::pin(async { Ok(None) })
    }

    /// Start one process of a saved script's home run on the workspace's
    /// home (nodeProtocol 19) as a remote PTY in `pty`. `None` when the
    /// workspace has no home on a machine, so the caller runs it here.
    ///
    /// # Errors
    ///
    /// `home-unavailable` when the home's machine cannot run it now.
    fn open_home_script<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        pty: &'a Arc<intent_pty::PtyHost>,
        open: HomeScriptOpen,
    ) -> BoxFuture<'a, Result<Option<intent_pty::PtyId>>> {
        let _ = (svc, workspace_id, pty, open);
        Box::pin(async { Ok(None) })
    }

    /// Reset remote agent placement views and head refs after a retired
    /// workspace's checkout is revived to a fresh commit `base_commit_sha`.
    fn reset_revived_workspace<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _checkout: &'a std::path::Path,
        _base_commit_sha: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Stop the home run of PTY `id` (from [`Self::open_home_script`]) and
    /// wait up to `wait` for its machine to report the end; `Ok` too when
    /// it is not a home run (the default).
    ///
    /// # Errors
    ///
    /// `home-unavailable` when the machine did not confirm the end in time:
    /// the run is still stopping there, and no new run of the script starts
    /// on the home until it ends.
    fn stop_home_script<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        pty: &'a Arc<intent_pty::PtyHost>,
        id: intent_pty::PtyId,
        wait: std::time::Duration,
    ) -> BoxFuture<'a, Result<()>> {
        let _ = (svc, workspace_id, pty, id, wait);
        Box::pin(async { Ok(()) })
    }

    /// Run the wire method `method` on `home`, the workspace's home on a
    /// machine (`homeCall`, nodeProtocol 19), waiting up to `timeout`: the
    /// machine's result, or its error unchanged.
    ///
    /// # Errors
    ///
    /// `home-unavailable` when the machine cannot be reached, its link is
    /// lost or it does not answer in time (`retryable: false` for
    /// `git.agentCommit`, whose commit may have landed); by default, as no
    /// machine can be reached.
    fn home_call<'a>(
        &'a self,
        svc: &'a Services,
        home: &'a intent_core::WorkspaceHome,
        workspace_id: &'a WorkspaceId,
        method: &'a str,
        params: serde_json::Map<String, serde_json::Value>,
        timeout: std::time::Duration,
    ) -> BoxFuture<
        'a,
        Result<std::result::Result<serde_json::Value, intent_core::node_link::HomeCallError>>,
    > {
        let _ = (svc, home, workspace_id, method, params, timeout);
        Box::pin(async { Err(no_execution_node()) })
    }

    /// Open a workspace home file for raw binary HTTP `Range` streaming
    /// (PROTOCOL §1.5), dialing the executor's `/node/media` endpoint over
    /// pinned TLS/tailcat and falling back to bounded `homeCall("file.readChunk")`
    /// on older executors that answer `404` on `/node/media`.
    #[expect(clippy::too_many_arguments)]
    fn home_media_open<'a>(
        &'a self,
        svc: &'a Services,
        home: &'a intent_core::WorkspaceHome,
        workspace_id: &'a WorkspaceId,
        rel_path: &'a str,
        git_root_rel: Option<&'a str>,
        range: Option<intent_core::media::MediaStreamRange>,
        include_body: bool,
    ) -> BoxFuture<'a, Result<intent_core::media::MediaOpen>> {
        let _ = (
            svc,
            home,
            workspace_id,
            rel_path,
            git_root_rel,
            range,
            include_body,
        );
        Box::pin(async { Err(no_execution_node()) })
    }

    /// Push `home`'s `home/head` and `home/wip` to the hub now (`homePush`)
    /// and wait until the hub's copy has them.
    ///
    /// # Errors
    ///
    /// `home-unavailable` when the machine cannot be reached or the push
    /// failed; by default, as no machine can be reached.
    fn push_home<'a>(
        &'a self,
        svc: &'a Services,
        home: &'a intent_core::WorkspaceHome,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<()>> {
        let _ = (svc, home, workspace_id);
        Box::pin(async { Err(no_execution_node()) })
    }

    /// Open the workspace's recorded home on its machine (`homeOpen`): its
    /// `home/head` is written first when the hub has none. Answers once the
    /// machine replied; a no-op by default.
    ///
    /// # Errors
    ///
    /// The machine's refusal or the link's error.
    fn open_home<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<()>> {
        let _ = (svc, workspace_id);
        Box::pin(async { Ok(()) })
    }

    /// Pre-register a self-archive `HomeStop` deferral BEFORE the archive
    /// transaction commits `home_stop`, so an already-running resend worker or
    /// concurrent bind on the same machine cannot read and send the new stop
    /// during the commit-to-send window. Dropping the returned hold without
    /// handing it to [`Self::send_home_stops`] releases the deferral at once
    /// (for example if the archive transaction fails or is refused).
    fn prepare_self_archive_home_stop<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        caller_agent_id: Option<&'a AgentId>,
    ) -> BoxFuture<'a, Option<SelfArchiveHomeStopHold>> {
        let _ = (svc, workspace_id, caller_agent_id);
        Box::pin(async { None })
    }

    /// Send the pending home stops of `workspace_id` (node-link.md "Home
    /// final stop") to their machines now, connecting first; a machine not
    /// reachable gets them after its next bind. When `hold` is present from
    /// [`Self::prepare_self_archive_home_stop`], the matching home stop stays
    /// deferred until the calling agent's current turn finishes. A no-op by
    /// default.
    fn send_home_stops<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        hold: Option<SelfArchiveHomeStopHold>,
    ) -> BoxFuture<'a, ()> {
        let _ = (svc, workspace_id, hold);
        Box::pin(async {})
    }

    /// Wait briefly for any active, non-deferred `retired` home stops of
    /// `workspace_id` on connected machines to finish pushing and acknowledge
    /// before unarchive opens a restored home from `home/head` and `home/wip`.
    fn wait_retired_home_stops<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, ()> {
        let _ = (svc, workspace_id);
        Box::pin(async {})
    }

    /// `workspace.setHome` (nodes.md "Moving the home"), after the services
    /// checked the caller manages the workspace: start the move and answer
    /// with the home, now `moving`.
    ///
    /// # Errors
    ///
    /// As documented for the method; `homes-unsupported` by default.
    fn set_home<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        params: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        let _ = (svc, workspace_id, params);
        Box::pin(async { Err(crate::homes_unsupported()) })
    }

    /// What a remote agent of `workspace_id` starts from: its checkout's
    /// `HEAD` and the commits of its populated submodules.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidParams`] for a workspace without a git repository;
    /// [`Error::Unsupported`] by default.
    fn checkout_base<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<intent_core::remote_launch::RemoteCheckoutBase>> {
        let _ = (svc, workspace_id);
        Box::pin(async { Err(no_execution_node()) })
    }

    /// Remote agent `agent_id`'s kept checkout and setup output on machine
    /// `node_id`, and whether earlier output was cut. `None` by default.
    fn setup_output(
        &self,
        svc: &Services,
        node_id: &str,
        agent_id: &AgentId,
    ) -> Option<(String, bool)> {
        let _ = (svc, node_id, agent_id);
        None
    }

    /// Whether this port places agents on exposed machines (the backend
    /// side of `remoteMachines.*`), which the `remoteMachines` capability
    /// requires. `false` by default.
    fn manages_machines(&self) -> bool {
        false
    }

    /// Decide what a remote parent's admitted sub-agent `child` starts from
    /// (nodeProtocol 13): on the parent's machine, the checkout `parent`
    /// works in; on another machine, or anywhere when `isolated`, the
    /// parent's work, copied at [`Self::launch`]. Nothing by default.
    ///
    /// # Errors
    ///
    /// When the machine's link cannot be read.
    fn place_sub_agent<'a>(
        &'a self,
        svc: &'a Services,
        parent: (&'a AgentId, &'a RemotePlacementView),
        child: &'a mut RemotePlacementView,
        isolated: bool,
    ) -> BoxFuture<'a, Result<()>> {
        let _ = (svc, parent, child, isolated);
        Box::pin(async { Ok(()) })
    }

    /// The local runner's machine id (nodes.md "Local runners"), started
    /// and paired now: where an isolated agent runs instead of "This
    /// computer". `None` where this backend has no runner.
    ///
    /// # Errors
    ///
    /// A placement refusal when the runner does not start or pair.
    fn local_runner<'a>(
        &'a self,
        svc: &'a Services,
        provider: &'a str,
        model: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Option<String>>> {
        let _ = (svc, provider, model);
        Box::pin(async { Ok(None) })
    }

    /// The work a backend (`target: "local"`) sub-agent of remote agent
    /// `parent` starts from: the parent's machine is asked to push now, then
    /// the parent's (or its checkout owner's) `head` and `wip` refs are
    /// read. `None` when the parent has no saved `head`.
    fn backend_parent_work<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        parent: (&'a AgentId, &'a RemotePlacementView),
    ) -> BoxFuture<'a, Result<Option<intent_core::remote_launch::BackendParentWork>>> {
        let _ = (svc, workspace_id, parent);
        Box::pin(async { Ok(None) })
    }

    /// Place the created agent on the node: record it on the lease and
    /// write its `base` ref.
    ///
    /// # Errors
    ///
    /// When the record or the ref cannot be written.
    fn launch<'a>(
        &'a self,
        svc: &'a Services,
        request: RemoteLaunchRequest,
    ) -> BoxFuture<'a, Result<()>>;

    /// End the remote ones among `agent_ids` for good with `reason`, before
    /// their sessions or workspace are torn down: each gets a recorded final
    /// stop, so its machine pushes its work one last time and removes its
    /// checkout, even across a backend restart. Returns without waiting for
    /// the machines; local agents are ignored. Nothing by default.
    fn final_stop<'a>(
        &'a self,
        svc: &'a Services,
        agent_ids: &'a [AgentId],
        reason: intent_core::remote_launch::FinalStopReason,
    ) -> BoxFuture<'a, ()> {
        let _ = (svc, agent_ids, reason);
        Box::pin(async {})
    }

    /// Before a standalone checkout's folder is purged: give the remote
    /// ones among `agent_ids` a `workspace-retired` final stop, so their
    /// machines push their work into the folder one last time, and wait a
    /// bounded time for the acknowledgements. Every final stop of
    /// `workspace_id` still pending afterwards, these or earlier ones, is a
    /// hold. Without the remote feature nothing can be stopped: every
    /// remote-agent record and pending final stop of the workspace is a
    /// hold.
    ///
    /// # Errors
    ///
    /// When the store cannot be read.
    fn drain_for_purge<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a intent_core::WorkspaceId,
        agent_ids: &'a [AgentId],
    ) -> BoxFuture<'a, Result<intent_core::remote_launch::RemoteDrain>> {
        Box::pin(async move {
            let mut holds: Vec<_> = svc
                .store()
                .get_remote_agents(agent_ids)
                .await?
                .into_iter()
                .map(|record| (record.agent_id, record.node_id))
                .collect();
            for stop in svc.store().list_workspace_final_stops(workspace_id).await? {
                if !holds.iter().any(|(agent, _)| *agent == stop.agent_id) {
                    holds.push((stop.agent_id, stop.machine_id));
                }
            }
            Ok(intent_core::remote_launch::RemoteDrain {
                stopped: Vec::new(),
                holds: holds
                    .into_iter()
                    .map(
                        |(agent_id, machine_id)| intent_core::remote_launch::RemoteDrainHold {
                            agent_id,
                            machine_name: machine_id.clone(),
                            machine_id,
                            online: false,
                        },
                    )
                    .collect(),
            })
        })
    }

    /// The runtime driving remote agent `agent_id`, starting its provider on
    /// the node when it is not running there.
    ///
    /// # Errors
    ///
    /// When the agent is not placed on a node, or no node is configured.
    fn runtime<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Result<Arc<RemoteRuntime>>>;

    /// What remote agent `agent_id`'s machine says about its skills,
    /// connecting on demand within a short bound. With `query`, its user
    /// skills (node-link.md § Skills on the machine); without, only whether
    /// it is reachable. [`MachineSkills::Offline`] by default.
    fn machine_skills<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        query: bool,
    ) -> BoxFuture<'a, MachineSkills> {
        let _ = (svc, agent_id, query);
        Box::pin(async { MachineSkills::Offline })
    }

    /// Send one secret frame for remote agent `agent_id` to its machine
    /// (nodeProtocol 14, node-link.md § Secrets on the machine),
    /// connecting on demand, and wait up to 10 s for the answer. A forget
    /// for a machine that is not connected is queued in memory and sent
    /// after the next bind. [`MachineSecretAnswer::Offline`] by default.
    fn machine_secret<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        op: MachineSecretOp,
    ) -> BoxFuture<'a, MachineSecretAnswer> {
        let _ = (svc, agent_id, op);
        Box::pin(async { MachineSecretAnswer::Offline })
    }

    /// Ask remote agent `agent_id`'s machine (the agent placed with `view`)
    /// to run its setup script again in its kept checkout (`setupRetry`,
    /// nodeProtocol 22) and wait for the answer: the run's status, `running`
    /// with `startedAt`. The caller has checked the agent's own state.
    ///
    /// # Errors
    ///
    /// `machine-update-required` below nodeProtocol 22, the machine's
    /// refusal, `machine-unreachable`; `setup-retry-not-remote` by default.
    fn retry_setup<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        view: &'a RemotePlacementView,
    ) -> BoxFuture<'a, Result<intent_core::remote_launch::RemoteSetupStatus>> {
        let _ = (svc, agent_id, view);
        Box::pin(async { Err(crate::remote_machine_ops::setup_retry_not_remote()) })
    }

    /// The executor link to `agent_id`'s machine for its machine runs,
    /// connecting on demand.
    ///
    /// # Errors
    ///
    /// `machine-unreachable` (with `attempts`) when no link comes up;
    /// [`Error::Unsupported`] by default.
    fn machine_script_link<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Result<MachineScriptLink>> {
        let _ = (svc, agent_id);
        Box::pin(async {
            Err(Error::Unsupported(
                "this daemon has no remote machines".into(),
            ))
        })
    }

    /// Run one quick action on a machine for an orchestrator (agent-aux.md
    /// "Quick actions on an orchestrator"): the first machine of the
    /// ordered list that is connected or connects, speaks nodeProtocol 18
    /// and offers `request.provider`; never a cloud machine that is not
    /// running. Exactly one machine is tried. A daemon without machines has
    /// none.
    fn machine_one_shot<'a>(
        &'a self,
        svc: &'a Services,
        request: MachineOneShotRequest,
    ) -> BoxFuture<'a, MachineOneShotAnswer> {
        let _ = (svc, request);
        Box::pin(async { MachineOneShotAnswer::NoMachine(NO_QUICK_ACTION_MACHINE.to_owned()) })
    }

    /// The ordered machine list's keys, most preferred first (nodes.md
    /// "Ordered machine list" and "Machine roles"). When `include_on_request`
    /// is false (unconstrained placement), `onRequest` rows are omitted; when
    /// true (platform-constrained placement), they are included. A daemon
    /// without the remote feature has only "This computer".
    ///
    /// # Errors
    ///
    /// When the list cannot be read.
    fn machine_order<'a>(
        &'a self,
        svc: &'a Services,
        _include_on_request: bool,
    ) -> BoxFuture<'a, Result<Vec<intent_core::machine_order::MachineOrderKey>>> {
        Box::pin(async move {
            Ok(if svc.may_run_agents_locally() {
                vec![intent_core::machine_order::MachineOrderKey::Local]
            } else {
                Vec::new()
            })
        })
    }

    /// `remoteMachines.<method>` with `params`, after the services checked
    /// the caller is the owner. A daemon without the remote feature has no
    /// exposed machines to manage.
    ///
    /// # Errors
    ///
    /// As documented for the method; [`Error::Unsupported`] by default.
    fn remote_machines<'a>(
        &'a self,
        svc: &'a Services,
        method: &'static str,
        params: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        let _ = (svc, params);
        Box::pin(async move {
            Err(Error::Unsupported(format!(
                "remoteMachines.{method}: this daemon cannot use exposed machines"
            )))
        })
    }

    /// `cloudMachines.<method>` with `params`, after the services checked
    /// the caller. A daemon without the remote feature has no cloud
    /// machines.
    ///
    /// # Errors
    ///
    /// As documented for the method; [`Error::Unsupported`] by default.
    fn cloud_machines<'a>(
        &'a self,
        svc: &'a Services,
        method: &'static str,
        params: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        let _ = (svc, params);
        Box::pin(async move {
            Err(Error::Unsupported(format!(
                "cloudMachines.{method}: this daemon cannot start cloud machines"
            )))
        })
    }

    /// Record that remote agent `agent_id` was interrupted by a node shutdown
    /// and should be resumed once its node binds a new link. Returns
    /// `Some(node_id)` if the node has already bound a strictly newer link
    /// generation since the shutdown exit (so the caller should schedule a
    /// debounced resume immediately); otherwise the connector keeps redialing
    /// and triggers resume on the next bind.
    fn note_node_restart_interrupted<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Option<String>> {
        let _ = (svc, agent_id);
        Box::pin(async { None })
    }

    /// Remove `agent_id` from any machine's pending node-restart resume set.
    fn clear_node_restart_interrupted(&self, svc: &Services, agent_id: &AgentId) {
        let _ = (svc, agent_id);
    }

    /// Remove `agent_id` from `machine_id`'s pending node-restart resume set
    /// without disturbing another machine's tracking if the agent moved.
    fn clear_node_restart_interrupted_on_machine(
        &self,
        svc: &Services,
        machine_id: &str,
        agent_id: &AgentId,
    ) {
        let _ = (svc, machine_id, agent_id);
    }

    /// Whether a startup `agent.resume` candidate placed on a remote runner can
    /// proceed now or should defer until its runner reconnects and completes
    /// initial journal replay.
    fn remote_resume_readiness<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, RemoteResumeReadiness> {
        let _ = (svc, agent_id);
        Box::pin(async { RemoteResumeReadiness::Ready })
    }

    /// Ensure an interrupted remote agent stops any surviving runner process
    /// rather than reattaching to it before the continuation prompt runs.
    fn prepare_interrupted_resume<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, ()> {
        let _ = (svc, agent_id);
        Box::pin(async {})
    }

    /// Clear `agent_id` from any machine connector's startup-resume reconnect
    /// wait set once its `agent.resume` job settles or is no longer pending.
    fn clear_pending_startup_resume(&self, svc: &Services, agent_id: &AgentId) {
        let _ = (svc, agent_id);
    }
}

/// Readiness of a remote runner for an interrupted agent's startup resume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteResumeReadiness {
    /// Proceed with resuming the agent now (local agent, runner already bound
    /// and replayed, paused cloud sandbox, or permanently unavailable runner).
    Ready,
    /// Runner is reachable-by-config but not yet bound and replayed; defer and
    /// retry after the link comes up.
    WaitingForReconnect,
}

/// The reason an orchestrator's quick action is unavailable when its list
/// has no machine.
pub const NO_QUICK_ACTION_MACHINE: &str =
    "no machine can run quick actions; add one under Settings → Machines";

/// One quick action to run on a machine
/// ([`RemoteLaunchPort::machine_one_shot`]).
#[derive(Debug)]
pub struct MachineOneShotRequest {
    /// The call's workspace: a running sandbox of it is a candidate too.
    pub workspace_id: Option<WorkspaceId>,
    /// The base provider the machine must offer.
    pub provider: String,
    /// The frame sends a profile, so the machine's own sign-in does not
    /// matter.
    pub with_profile: bool,
    /// Pin the machine (a backup attempt runs where the first one did).
    pub node_id: Option<String>,
    pub frame: intent_core::node_link::OneShot,
}

/// What [`RemoteLaunchPort::machine_one_shot`] got.
#[derive(Debug)]
pub enum MachineOneShotAnswer {
    /// A machine answered.
    Replied {
        node_id: String,
        machine: String,
        reply: intent_core::node_link::OneShotReply,
    },
    /// No machine qualified; the reason names why.
    NoMachine(String),
    /// The chosen machine's link dropped before its reply.
    Lost { machine: String },
    /// The call's one deadline passed before the chosen machine replied;
    /// the run there was cancelled.
    TimedOut { machine: String, timeout_ms: u64 },
}

/// A remote agent calling `ws.script.*` through its machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteScriptCaller {
    pub workspace_id: WorkspaceId,
    pub agent_id: AgentId,
    /// Its machine: the `remoteMachines` row id.
    pub node_id: String,
    /// Whether agent secret requests (PROTOCOL §5.56) are effective for this
    /// caller: `agentFeatures.secretRequests && agentFeatures.hostExec`,
    /// top-level caller, non-chief workspace.
    pub secret_requests_effective: bool,
}

/// Sends one script frame on a machine's link.
pub type ScriptFrameSender =
    Arc<dyn Fn(intent_core::node_link::LinkFrame) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// The executor link a machine run is driven over.
#[derive(Clone)]
pub struct MachineScriptLink {
    /// The machine: the `remoteMachines` row id.
    pub node_id: String,
    /// The protocol the link negotiated; script frames need 8 or later.
    pub protocol: u32,
    /// The machine's display name and intentd version, for
    /// `machine-update-required`.
    pub machine_name: String,
    pub machine_version: String,
    pub send: ScriptFrameSender,
}

impl std::fmt::Debug for MachineScriptLink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MachineScriptLink")
            .field("node_id", &self.node_id)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}

/// The remote-launch port of a daemon with no execution node: nothing is
/// supported, every admission fails as `placement-unavailable`
/// (`unsupported-platform`, no alternatives) and no agent runs remotely.
#[derive(Default)]
pub struct UnavailableRemoteLaunch;

fn no_execution_node() -> Error {
    Error::InvalidParams(
        "node-unavailable: this daemon has no execution node configured for remote agents".into(),
    )
}

impl RemoteLaunchPort for UnavailableRemoteLaunch {
    fn placements<'a>(&'a self, _svc: &'a Services) -> BoxFuture<'a, Result<PlatformAvailability>> {
        Box::pin(async { Ok(PlatformAvailability::none(intent_core::now_iso())) })
    }

    fn placement_help<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a intent_core::WorkspaceId,
        _render: intent_core::machine_selection::PlacementHelpRenderer,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async { None })
    }

    fn admit<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        placement: &'a AgentPlacement,
        _needs: &'a RemoteLaunchNeeds,
    ) -> BoxFuture<'a, Result<RemotePlacementView>> {
        Box::pin(async move {
            let failure =
                PlatformAvailability::none(intent_core::now_iso()).unavailable(placement.clone());
            Err(Error::PlacementUnavailable(Box::new(failure)))
        })
    }

    fn launch<'a>(
        &'a self,
        _svc: &'a Services,
        _request: RemoteLaunchRequest,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(no_execution_node()) })
    }

    fn runtime<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Result<Arc<RemoteRuntime>>> {
        Box::pin(async { Err(no_execution_node()) })
    }
}

/// A `WorkspaceApi` with no overrides: every method is the trait default.
struct DefaultWorkspaceApi;

impl WorkspaceApi for DefaultWorkspaceApi {}

static DEFAULT_WORKSPACE_API: DefaultWorkspaceApi = DefaultWorkspaceApi;

/// The runtime port of a `Services` no runtime feature was registered on:
/// every RPC answers exactly as the `WorkspaceApi` default does.
#[derive(Default)]
pub(crate) struct UnavailableRuntime;

impl RuntimePort for UnavailableRuntime {
    fn script_list<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_list(workspace_id)
    }

    fn script_list_filtered<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        archive: intent_core::ScriptArchiveFilter,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_list_filtered(workspace_id, archive)
    }

    fn script_list_view<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        options: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_list_view(workspace_id, options)
    }

    fn script_get<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_get(workspace_id, script_id)
    }

    fn script_monitor_list_view<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        agent_id: Option<AgentId>,
        options: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_monitor_list_view(workspace_id, agent_id, options)
    }

    fn script_monitor_get<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        monitor_id: String,
        owner: Option<AgentId>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_monitor_get(workspace_id, monitor_id, owner)
    }

    fn script_archive<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        script_ids: Vec<String>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_archive(workspace_id, script_ids)
    }

    fn script_restore<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        script_ids: Vec<String>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_restore(workspace_id, script_ids)
    }

    fn script_create<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        params: ScriptCreateParams,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_create(workspace_id, params)
    }

    fn script_remove<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_remove(workspace_id, script_id)
    }

    fn script_monitor<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        script_id: String,
        options: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_monitor(workspace_id, agent_id, script_id, options)
    }

    fn script_monitor_list<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        agent_id: Option<AgentId>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_monitor_list(workspace_id, agent_id)
    }

    fn script_monitor_cancel<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        monitor_id: String,
        owner: Option<AgentId>,
        stop_run: bool,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_monitor_cancel(workspace_id, monitor_id, owner, stop_run)
    }

    fn script_start<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_start(workspace_id, script_id)
    }

    fn script_start_monitor<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        script_id: String,
        run_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_start_monitor(workspace_id, agent_id, script_id, run_id)
    }

    fn script_stop<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_stop(workspace_id, script_id)
    }

    fn script_restart<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_restart(workspace_id, script_id)
    }

    fn script_output<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
        max_lines: Option<i64>,
        paginate: Option<bool>,
        page_token: Option<String>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_output(
            workspace_id,
            script_id,
            max_lines,
            paginate,
            page_token,
        )
    }

    fn script_output_cursor<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
        max_lines: Option<i64>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_output_cursor(workspace_id, script_id, max_lines)
    }

    fn script_status<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_status(workspace_id, script_id)
    }

    fn script_run<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        script_id: String,
        max_lines: Option<i64>,
        timeout_seconds: Option<i64>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.script_run(workspace_id, script_id, max_lines, timeout_seconds)
    }

    fn hook_schedule<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        params: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.hook_schedule(workspace_id, agent_id, params)
    }

    fn hook_list<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        agent_id: Option<AgentId>,
        include_retired: bool,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.hook_list(workspace_id, agent_id, include_retired)
    }

    fn hook_list_page<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        params: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.hook_list_page(workspace_id, params)
    }

    fn hook_get<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        hook_id: intent_core::HookId,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.hook_get(workspace_id, hook_id)
    }

    fn hook_cancel<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        hook_id: intent_core::HookId,
        caller: Option<AgentId>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.hook_cancel(workspace_id, hook_id, caller)
    }

    fn hook_run_now<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        hook_id: intent_core::HookId,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.hook_run_now(workspace_id, hook_id)
    }

    fn terminal_create<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        cols: u16,
        rows: u16,
        cwd: Option<String>,
        command: Option<String>,
        env: Option<std::collections::BTreeMap<String, String>>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.terminal_create(workspace_id, cols, rows, cwd, command, env)
    }

    fn terminal_write<'a>(
        &'a self,
        _svc: &'a Services,
        terminal_id: String,
        data: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.terminal_write(terminal_id, data)
    }

    fn terminal_resize<'a>(
        &'a self,
        _svc: &'a Services,
        terminal_id: String,
        cols: u16,
        rows: u16,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.terminal_resize(terminal_id, cols, rows)
    }

    fn terminal_kill<'a>(
        &'a self,
        _svc: &'a Services,
        terminal_id: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.terminal_kill(terminal_id)
    }

    fn terminal_get_buffer<'a>(
        &'a self,
        _svc: &'a Services,
        terminal_id: String,
        max_bytes: Option<i64>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.terminal_get_buffer(terminal_id, max_bytes)
    }

    fn terminal_list<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.terminal_list(workspace_id)
    }

    fn terminal_read_output<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        terminal_id: String,
        max_lines: Option<i64>,
        paginate: Option<bool>,
        page_token: Option<String>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.terminal_read_output(
            workspace_id,
            terminal_id,
            max_lines,
            paginate,
            page_token,
        )
    }

    fn browser_list_tabs<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'a, Result<Vec<BrowserTab>>> {
        DEFAULT_WORKSPACE_API.browser_list_tabs(workspace_id)
    }

    fn browser_list_hosted_tabs<'a>(
        &'a self,
        _svc: &'a Services,
        host: ClientId,
    ) -> BoxFuture<'a, Result<Vec<BrowserTab>>> {
        DEFAULT_WORKSPACE_API.browser_list_hosted_tabs(host)
    }

    fn browser_upsert_tab<'a>(
        &'a self,
        _svc: &'a Services,
        host: ClientId,
        tab: BrowserTabInput,
    ) -> BoxFuture<'a, Result<BrowserTab>> {
        DEFAULT_WORKSPACE_API.browser_upsert_tab(host, tab)
    }

    fn browser_remove_tab<'a>(
        &'a self,
        _svc: &'a Services,
        host: ClientId,
        tab_id: String,
    ) -> BoxFuture<'a, Result<()>> {
        DEFAULT_WORKSPACE_API.browser_remove_tab(host, tab_id)
    }

    fn browser_sync_tabs<'a>(
        &'a self,
        _svc: &'a Services,
        host: ClientId,
        tabs: Vec<BrowserTabInput>,
    ) -> BoxFuture<'a, Result<Vec<String>>> {
        DEFAULT_WORKSPACE_API.browser_sync_tabs(host, tabs)
    }

    fn browser_exec<'a>(
        &'a self,
        _svc: &'a Services,
        workspace_id: WorkspaceId,
        actions: Vec<serde_json::Value>,
        tab_id: Option<String>,
        agent_id: Option<AgentId>,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.browser_exec(workspace_id, actions, tab_id, agent_id)
    }

    fn browser_dispatch_error_message<'a>(
        &'a self,
        _svc: &'a Services,
        err: intent_core::ReverseDispatchError,
    ) -> BoxFuture<'a, String> {
        Box::pin(async move { err.to_string() })
    }

    fn browser_navigate_tab<'a>(
        &'a self,
        _svc: &'a Services,
        tab_id: String,
        url: String,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.browser_navigate_tab(tab_id, url)
    }

    fn browser_close_tab<'a>(
        &'a self,
        _svc: &'a Services,
        tab_id: String,
        force: bool,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        DEFAULT_WORKSPACE_API.browser_close_tab(tab_id, force)
    }

    fn migrate_claimed_browser_tabs<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _new_host: &'a ClientId,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(runtime_unavailable()) })
    }

    /// Without the runtime there is no tab registry to repair; the hello it
    /// follows must not fail or warn, so nothing moves.
    fn rehome_superseded_browser_tabs<'a>(
        &'a self,
        _svc: &'a Services,
        _client_id: ClientId,
        _superseded: Vec<ClientId>,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }

    fn run_setup_script(
        &self,
        _svc: &Services,
        _run: SetupScriptRun,
    ) -> BoxFuture<'static, (bool, Option<u32>)> {
        Box::pin(async { (false, None) })
    }

    fn run_archive_script(
        &self,
        _svc: &Services,
        _run: ArchiveScriptRun,
    ) -> BoxFuture<'static, ArchiveScriptOutcome> {
        Box::pin(async { ArchiveScriptOutcome::NotRun })
    }

    fn active_hooks_for_agent<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Vec<serde_json::Value>> {
        Box::pin(async { Vec::new() })
    }

    fn active_hooks_by_agent<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, HashMap<String, Vec<serde_json::Value>>> {
        Box::pin(async { HashMap::new() })
    }

    fn annotate_waiting_on_hooks<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
        _data: &'a mut serde_json::Value,
    ) -> BoxFuture<'a, Vec<serde_json::Value>> {
        Box::pin(async { Vec::new() })
    }

    fn cancel_agent_hooks<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn active_script_monitors_for_agent<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Vec<serde_json::Value>> {
        Box::pin(async { Vec::new() })
    }

    fn annotate_waiting_on_script_monitors<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
        _data: &'a mut serde_json::Value,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn cancel_script_monitors<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _agent_id: Option<&'a AgentId>,
        _reason: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn cancel_script_monitors_deferring_redelivery<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _agent_id: Option<&'a AgentId>,
        _reason: &'a str,
    ) -> BoxFuture<'a, Result<Vec<AgentId>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn script_monitor_export_blocked(
        &self,
        _svc: &Services,
        _metadata: Option<&serde_json::Value>,
    ) -> bool {
        false
    }

    fn defer_script_monitor_for_export(
        &self,
        _svc: &Services,
        _agent_id: &AgentId,
        _content: &str,
        _metadata: Option<&serde_json::Value>,
    ) -> bool {
        false
    }

    fn track_script_monitor_worker(
        &self,
        _svc: &Services,
        _agent_id: &AgentId,
        _metadata: Option<&serde_json::Value>,
    ) {
    }

    fn settle_script_monitor_worker<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn admit_script_monitor_turn<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
        metadata: Option<&'a serde_json::Value>,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move { Ok(monitor_id(metadata).is_none()) })
    }

    fn script_monitor_delivery_allowed<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
        metadata: Option<&'a serde_json::Value>,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move { Ok(monitor_id(metadata).is_none()) })
    }

    fn complete_script_monitor_delivery<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a AgentId,
        _monitor_id: &'a str,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn script_monitor_lane<'a>(&'a self, _svc: &'a Services) -> &'a tokio::sync::Mutex<()> {
        static LANE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        &LANE
    }

    fn close_workspace_scripts<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Box<dyn ScriptsClosing>> {
        Box::pin(async { Box::new(NoScriptsClosing) as Box<dyn ScriptsClosing> })
    }

    fn try_guard_workspace_no_running_scripts<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Option<Box<dyn ScriptsClosing>>> {
        Box::pin(async { Some(Box::new(NoScriptsClosing) as Box<dyn ScriptsClosing>) })
    }

    fn hydrate_scripts<'a>(&'a self, _svc: &'a Services) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }

    fn recover_imported_scripts<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
        _script_ids: &'a [String],
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn reconcile_hook_jobs<'a>(&'a self, _svc: &'a Services) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }

    fn command_script_activity(&self, _svc: &Services) -> CommandScriptActivity {
        CommandScriptActivity::default()
    }

    fn workspace_scripts_running(&self, _svc: &Services, _workspace_id: &WorkspaceId) -> bool {
        false
    }

    fn workspace_any_script_running(&self, _svc: &Services, _workspace_id: &WorkspaceId) -> bool {
        false
    }

    fn stop_all_scripts<'a>(&'a self, _svc: &'a Services) -> BoxFuture<'a, (usize, usize)> {
        Box::pin(async { (0, 0) })
    }

    fn clear_hook_tasks(&self, _svc: &Services) {}

    fn abort_workspace_hook_tasks<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn cancel_workspace_hooks<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, BTreeMap<AgentId, Vec<(String, HookId)>>> {
        Box::pin(async { BTreeMap::new() })
    }

    fn delete_workspace_script_output<'a>(
        &'a self,
        _svc: &'a Services,
        _workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async { true })
    }

    fn execution_context_snapshot<'a>(
        &'a self,
        _svc: &'a Services,
    ) -> BoxFuture<'a, Result<HostExecutionContext>> {
        Box::pin(async { Err(runtime_unavailable()) })
    }

    fn agent_terminal_host(
        &self,
        _svc: &Services,
        _agent_id: &AgentId,
        _terminal_requires_shell: bool,
        _session_cwd: Option<PathBuf>,
    ) -> Arc<dyn intent_acp::TerminalHost> {
        Arc::new(NoTerminalHost)
    }
}

/// The ACP terminal host of an unregistered runtime: every request fails.
struct NoTerminalHost;

fn no_terminal_host() -> intent_acp::AcpError {
    intent_acp::AcpError::Terminal("runtime feature not registered".into())
}

impl intent_acp::TerminalHost for NoTerminalHost {
    fn create(
        &self,
        _params: intent_acp::TerminalCreateParams,
    ) -> BoxFuture<'_, intent_acp::AcpResult<String>> {
        Box::pin(async { Err(no_terminal_host()) })
    }

    fn output(
        &self,
        _terminal_id: String,
    ) -> BoxFuture<'_, intent_acp::AcpResult<intent_acp::TerminalOutputInfo>> {
        Box::pin(async { Err(no_terminal_host()) })
    }

    fn wait_for_exit(
        &self,
        _terminal_id: String,
    ) -> BoxFuture<'_, intent_acp::AcpResult<intent_acp::TerminalExitInfo>> {
        Box::pin(async { Err(no_terminal_host()) })
    }

    fn release(&self, _terminal_id: String) -> BoxFuture<'_, intent_acp::AcpResult<()>> {
        Box::pin(async { Err(no_terminal_host()) })
    }

    fn kill(&self, _terminal_id: String) -> BoxFuture<'_, intent_acp::AcpResult<()>> {
        Box::pin(async { Err(no_terminal_host()) })
    }
}

/// The closing mark of an unregistered runtime: there are no scripts.
struct NoScriptsClosing;

impl ScriptsClosing for NoScriptsClosing {
    fn unsettled(&self) -> &[String] {
        &[]
    }
}

/// Typed feature state on [`Services`], keyed by type.
///
/// A feature crate stores its state object here once, when the composition
/// root registers it ([`Services::with_feature`]), and its extension-trait
/// code reads it back with [`Services::feature`]. The set is frozen once the
/// `Services` is shared: it changes only through the owned builder methods,
/// and clones share the same objects.
#[derive(Clone, Default)]
pub(crate) struct FeatureSet {
    features: Arc<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>,
}

impl FeatureSet {
    fn get<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.features
            .get(&TypeId::of::<T>())
            .and_then(|feature| feature.downcast_ref::<T>())
    }

    fn insert<T: Any + Send + Sync>(&mut self, feature: Arc<T>) {
        let previous = Arc::make_mut(&mut self.features).insert(TypeId::of::<T>(), feature);
        assert!(
            previous.is_none(),
            "feature {} registered twice",
            std::any::type_name::<T>()
        );
    }
}

impl Services {
    /// Store a feature's state object. Every clone made afterwards shares
    /// it; clones made before do not see it.
    ///
    /// # Panics
    ///
    /// If a feature of the same type is already registered: each feature is
    /// registered once, by the composition root.
    #[must_use]
    pub fn with_feature<T: Any + Send + Sync>(mut self, feature: Arc<T>) -> Self {
        self.features.insert(feature);
        self
    }

    /// The registered feature state of type `T`, if any.
    #[must_use]
    pub fn feature<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.features.get::<T>()
    }
}

/// A registered port and whether the composition root registered it (as
/// opposed to the "unavailable" default [`Services::new`] starts with).
struct PortSlot<P: ?Sized> {
    port: Arc<P>,
    registered: bool,
}

impl<P: ?Sized> Clone for PortSlot<P> {
    fn clone(&self) -> Self {
        Self {
            port: Arc::clone(&self.port),
            registered: self.registered,
        }
    }
}

/// Declares the feature port registry: the [`FeaturePorts`] fields, their
/// accessors, the `Services::with_*_port` setters, and the list the startup
/// check walks.
///
/// Adding a port is one line here: `name: Trait = UnavailableDefault,
/// setter;`. Every port declared here is a production port, so
/// [`Services::ensure_feature_ports_registered`] fails until the composition
/// root registers it.
macro_rules! feature_port_registry {
    ($(
        $(#[$setter_doc:meta])*
        $name:ident: $port:ident = $default:ty, $setter:ident $(, $($accessor_attr:meta),*)?;
    )*) => {
        /// The registered ports. Cloned with `Services`; every clone shares
        /// the same feature objects (and so the same feature state).
        /// Boxed behind an `Arc` so `Services` (which sits inline in budgeted
        /// turn-start futures) stays compact regardless of how many ports are
        /// registered.
        #[derive(Clone, Default)]
        pub(crate) struct FeaturePorts(Arc<FeaturePortsInner>);

        #[derive(Clone)]
        struct FeaturePortsInner {
            $($name: PortSlot<dyn $port>,)*
            scratch_root: Option<PathBuf>,
            bundled_skills_dir: Option<PathBuf>,
            object_storage_maintenance: Option<Arc<dyn crate::storage_ports::ObjectStorageMaintenance>>,
        }

        impl Default for FeaturePortsInner {
            fn default() -> Self {
                Self {
                    $($name: PortSlot {
                        port: Arc::new(<$default>::default()),
                        registered: false,
                    },)*
                    scratch_root: None,
                    bundled_skills_dir: None,
                    object_storage_maintenance: None,
                }
            }
        }

        impl FeaturePorts {
            /// Every declared port, by name.
            pub(crate) const NAMES: &'static [&'static str] = &[$(stringify!($name)),*];

            $(
                $($(#[ $accessor_attr ])*)?
                pub(crate) fn $name(&self) -> &dyn $port {
                    self.0.$name.port.as_ref()
                }
            )*

            /// The declared ports no feature registered, in declaration
            /// order.
            pub(crate) fn unregistered(&self) -> Vec<&'static str> {
                let registered = [$(self.0.$name.registered),*];
                Self::NAMES
                    .iter()
                    .zip(registered)
                    .filter(|(_, registered)| !registered)
                    .map(|(name, _)| *name)
                    .collect()
            }
        }

        impl Services {
            $(
                $(#[$setter_doc])*
                #[must_use]
                pub fn $setter(mut self, port: Arc<dyn $port>) -> Self {
                    Arc::make_mut(&mut self.ports.0).$name = PortSlot {
                        port,
                        registered: true,
                    };
                    self
                }
            )*
        }
    };
}

feature_port_registry! {
    /// Register the workspace transfer feature. Every clone made afterwards
    /// shares it; clones made before keep the port they had.
    transfer: TransferPort = UnavailableTransfer, with_transfer_port;
    /// Register the workspace runtime feature (scripts and hooks).
    /// [`Services::new`] registers the in-crate one.
    runtime: RuntimePort = UnavailableRuntime, with_runtime_port;
    /// Register the agent-wake feature runtime code wakes agents through.
    /// [`Services::new`] registers the in-crate one.
    agent_wake: AgentWakePort = UnavailableAgentWake, with_agent_wake_port;
    /// Register the remote-launch feature. Until a daemon can run agents on
    /// an execution node, the composition root registers
    /// [`UnavailableRemoteLaunch`].
    remote_launch: RemoteLaunchPort = UnavailableRemoteLaunch, with_remote_launch_port;
    /// Register the repository host (hub and mirror operations).
    /// [`Services::new`] registers [`LocalRepositoryHost`].
    repository_host: RepositoryHost = LocalRepositoryHost, with_repository_host;
    /// Register the workspace attachment blob port.
    /// [`Services::new`] registers [`LocalAttachmentBlobs`].
    attachment_blobs: AttachmentBlobs = LocalAttachmentBlobs, with_attachment_blobs, expect(dead_code, reason = "callers take Arc via attachment_blobs_port");
    /// Register the note/published asset blob port.
    /// [`Services::new`] registers [`LocalAssetBlobs`].
    asset_blobs: AssetBlobs = LocalAssetBlobs, with_asset_blobs, expect(dead_code, reason = "callers take Arc via asset_blobs_port");
    /// Register the installed app bundle port.
    /// [`Services::new`] registers [`LocalAppBundles`].
    app_bundles: AppBundles = LocalAppBundles, with_app_bundles, expect(dead_code, reason = "callers take Arc via app_bundles_port");
    /// Register the script output archive port.
    /// [`Services::new`] registers [`LocalScriptOutputArchive`].
    script_output_archive: ScriptOutputArchive = LocalScriptOutputArchive, with_script_output_archive, expect(dead_code, reason = "callers take Arc via script_output_archive_port");
}

/// Writes `WorkspaceApi` methods that forward to a feature port: each
/// `fn method(&self, args..) -> Ret => port_method;` line expands to
/// `self.ports.<port>().port_method(self, args..)`. Use it inside
/// `impl WorkspaceApi for Services`.
macro_rules! port_forwarders {
    ($port:ident {
        $(
            fn $method:ident(&self $(, $arg:ident: $ty:ty)* $(,)?) -> $ret:ty => $target:ident;
        )*
    }) => {
        $(
            fn $method(&self $(, $arg: $ty)*) -> $ret {
                self.ports.$port().$target(self $(, $arg)*)
            }
        )*
    };
}
pub(crate) use port_forwarders;

impl FeaturePorts {
    /// A shared handle on the agent-wake port, for holders that outlive the
    /// borrow of `Services` (the script manager).
    pub(crate) fn agent_wake_port(&self) -> Arc<dyn AgentWakePort> {
        Arc::clone(&self.0.agent_wake.port)
    }

    /// A shared handle on the repository host port, for blocking tasks and
    /// cross-crate callers.
    pub(crate) fn repository_host_port(&self) -> Arc<dyn RepositoryHost> {
        Arc::clone(&self.0.repository_host.port)
    }

    /// A shared handle on the attachment blob port.
    pub(crate) fn attachment_blobs_port(&self) -> Arc<dyn AttachmentBlobs> {
        Arc::clone(&self.0.attachment_blobs.port)
    }

    /// A shared handle on the asset blob port.
    pub(crate) fn asset_blobs_port(&self) -> Arc<dyn AssetBlobs> {
        Arc::clone(&self.0.asset_blobs.port)
    }

    /// A shared handle on the app bundles port.
    pub(crate) fn app_bundles_port(&self) -> Arc<dyn AppBundles> {
        Arc::clone(&self.0.app_bundles.port)
    }

    /// A shared handle on the script output archive port.
    pub(crate) fn script_output_archive_port(&self) -> Arc<dyn ScriptOutputArchive> {
        Arc::clone(&self.0.script_output_archive.port)
    }

    /// The configured ephemeral scratch root, if any.
    pub(crate) fn scratch_root(&self) -> Option<&std::path::Path> {
        self.0.scratch_root.as_deref()
    }

    /// Set the ephemeral scratch root on this port bundle.
    pub(crate) fn set_scratch_root(&mut self, root: PathBuf) {
        Arc::make_mut(&mut self.0).scratch_root = Some(root);
    }

    /// Explicit bundled-skills directory for isolated servers, if configured.
    pub(crate) fn bundled_skills_dir(&self) -> Option<&std::path::Path> {
        self.0.bundled_skills_dir.as_deref()
    }

    /// Set the explicit bundled-skills directory on this port bundle.
    pub(crate) fn set_bundled_skills_dir(&mut self, dir: PathBuf) {
        Arc::make_mut(&mut self.0).bundled_skills_dir = Some(dir);
    }

    /// The cloud tenant object storage maintenance port, when configured.
    pub(crate) fn object_storage_maintenance(
        &self,
    ) -> Option<Arc<dyn crate::storage_ports::ObjectStorageMaintenance>> {
        self.0.object_storage_maintenance.clone()
    }

    /// Set the cloud tenant object storage maintenance port on this port bundle.
    pub(crate) fn set_object_storage_maintenance(
        &mut self,
        maintenance: Arc<dyn crate::storage_ports::ObjectStorageMaintenance>,
    ) {
        Arc::make_mut(&mut self.0).object_storage_maintenance = Some(maintenance);
    }
}

impl Services {
    /// The declared feature ports that no feature registered. Empty once the
    /// composition root has run.
    #[must_use]
    pub fn unregistered_feature_ports(&self) -> Vec<&'static str> {
        self.ports.unregistered()
    }

    /// The startup check: fails, naming every missing port, unless each
    /// declared feature port was registered. An unregistered port would
    /// otherwise surface only at its first call, as an "unavailable" error.
    ///
    /// # Errors
    ///
    /// [`Error::Internal`] listing the unregistered ports.
    pub fn ensure_feature_ports_registered(&self) -> Result<()> {
        let missing = self.unregistered_feature_ports();
        if missing.is_empty() {
            Ok(())
        } else {
            Err(Error::Internal(format!(
                "feature ports not registered: {}",
                missing.join(", ")
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use intent_core::{Error, WorkspaceApi, WorkspaceId};

    use super::{
        monitor_id, wake_id, AgentWakePort, FeaturePorts, RemoteLaunchPort, RuntimePort,
        TransferPort, UnavailableAgentWake, UnavailableRemoteLaunch, UnavailableRuntime,
        UnavailableTransfer, DEFAULT_WORKSPACE_API,
    };

    use crate::test_support::fixtures::TempDb;
    use crate::Services;

    #[tokio::test]
    async fn unregistered_transfer_port_fails_like_the_workspace_api_default() {
        let tmp = TempDb::new();
        let svc = Services::new_isolated(intent_store::Store::open(&tmp.path).await.unwrap());
        let ws = WorkspaceId::new();
        let expect = |result: intent_core::Result<serde_json::Value>, method: &str| {
            assert!(
                matches!(&result, Err(Error::Internal(m)) if m == &format!("WorkspaceApi::{method} not implemented")),
                "{method}: {result:?}"
            );
        };
        assert!(matches!(
            svc.workspace_transfer_plan(ws.clone()).await,
            Err(Error::Internal(m)) if m == "WorkspaceApi::workspace_transfer_plan not implemented"
        ));
        expect(
            svc.workspace_import_begin(serde_json::json!({}), 0, String::new())
                .await,
            "workspace_import_begin",
        );
        expect(
            svc.workspace_import_chunk("i".into(), 0, String::new())
                .await,
            "workspace_import_chunk",
        );
        expect(
            svc.workspace_import_commit("i".into()).await,
            "workspace_import_commit",
        );
        expect(
            svc.workspace_import_abort("i".into()).await,
            "workspace_import_abort",
        );
        expect(
            svc.workspace_export_start(ws.clone()).await,
            "workspace_export_start",
        );
        expect(
            svc.workspace_export_read("e".into(), 0).await,
            "workspace_export_read",
        );
        expect(
            svc.workspace_export_finalize("e".into(), false, None).await,
            "workspace_export_finalize",
        );
        expect(
            svc.workspace_export_abort("e".into()).await,
            "workspace_export_abort",
        );
        assert!(!svc.feature_transfer_port().export_in_progress(ws.as_str()));
    }

    async fn bare_services(tmp: &TempDb) -> Services {
        Services::new_isolated(intent_store::Store::open(&tmp.path).await.unwrap())
    }

    #[tokio::test]
    async fn the_startup_check_names_every_unregistered_port() {
        let tmp = TempDb::new();
        let svc = bare_services(&tmp).await;
        assert_eq!(
            FeaturePorts::NAMES,
            [
                "transfer",
                "runtime",
                "agent_wake",
                "remote_launch",
                "repository_host",
                "attachment_blobs",
                "asset_blobs",
                "app_bundles",
                "script_output_archive",
            ]
        );
        assert_eq!(
            FeaturePorts::default().unregistered(),
            FeaturePorts::NAMES,
            "every declared port, the in-crate ones included, starts unregistered"
        );
        assert_eq!(
            svc.unregistered_feature_ports(),
            ["transfer", "runtime", "remote_launch"],
            "Services::new registers only the in-crate agent-wake and repository-host features"
        );
        assert!(matches!(
            svc.ensure_feature_ports_registered(),
            Err(Error::Internal(m)) if m == "feature ports not registered: transfer, runtime, remote_launch"
        ));
    }

    #[tokio::test]
    async fn a_registered_port_passes_the_startup_check_and_receives_calls() {
        let tmp = TempDb::new();
        let port = Arc::new(UnavailableTransfer::default());
        let svc =
            bare_services(&tmp)
                .await
                .with_transfer_port(Arc::clone(&port) as Arc<dyn TransferPort>)
                .with_runtime_port(Arc::new(UnavailableRuntime) as Arc<dyn RuntimePort>)
                .with_remote_launch_port(
                    Arc::new(UnavailableRemoteLaunch) as Arc<dyn RemoteLaunchPort>
                );
        assert!(svc.unregistered_feature_ports().is_empty());
        svc.ensure_feature_ports_registered()
            .expect("every port registered");
        let ws = WorkspaceId::new();
        port.park_building_export_for_test("e1", &ws, None, std::path::PathBuf::new());
        assert!(
            svc.clone()
                .feature_transfer_port()
                .export_in_progress(ws.as_str()),
            "the forwarders and clones reach the registered object"
        );
    }

    #[tokio::test]
    async fn the_unavailable_remote_launch_port_supports_no_platform() {
        use intent_core::placement::{AgentPlacement, PlacementUnavailableReason};
        let tmp = TempDb::new();
        let svc = bare_services(&tmp).await;
        let port = svc.feature_remote_launch_port();

        let placements = port.placements(&svc).await.expect("discovery");
        assert!(placements.supported_platforms.is_empty());
        assert!(placements.available_platforms.is_empty());
        assert!(placements.available_os.is_empty());
        assert_eq!(
            port.placement_help(
                &svc,
                &WorkspaceId::from("ws-none"),
                intent_core::machine_selection::exposed_machines_help
            )
            .await,
            None
        );

        let placement: AgentPlacement =
            serde_json::from_str(r#"{"target":"remote","os":"linux"}"#).unwrap();
        let needs = intent_core::remote_launch::RemoteLaunchNeeds::default();
        let admitted = port
            .admit(&svc, &WorkspaceId::new(), &placement, &needs)
            .await;
        let Err(Error::PlacementUnavailable(failure)) = admitted else {
            panic!("expected placement-unavailable, got {admitted:?}");
        };
        assert_eq!(failure.requested, placement);
        assert_eq!(
            failure.reason,
            PlacementUnavailableReason::UnsupportedPlatform
        );
        assert_eq!(
            failure.message(),
            "Unsupported linux; available: none; supported: none"
        );
        assert_eq!(failure.data()["retryable"], false);

        let agent = intent_core::AgentId::new();
        let runtime = port.runtime(&svc, &agent).await;
        assert!(
            matches!(&runtime, Err(Error::InvalidParams(m)) if m.starts_with("node-unavailable")),
            "a remote agent never runs without a node: {:?}",
            runtime.err()
        );
    }

    #[tokio::test]
    async fn unregistered_agent_wake_port_has_no_agent_to_wake() {
        let tmp = TempDb::new();
        let svc = bare_services(&tmp)
            .await
            .with_agent_wake_port(Arc::new(UnavailableAgentWake) as Arc<dyn AgentWakePort>);
        let port = svc.ports.agent_wake();
        let ws = WorkspaceId::new();
        let agent = intent_core::AgentId::new();
        let unavailable =
            |e: &Error| matches!(e, Error::Internal(m) if m == "agent wake port not registered");
        let delivered = port
            .deliver_wake_message(&svc, &ws, &agent, "wake", None)
            .await;
        assert!(delivered.as_ref().is_err_and(unavailable), "{delivered:?}");
        let queued = port.enqueue_automatic_message(&svc, &agent, None, "m".into(), None);
        assert!(queued.as_ref().is_err_and(unavailable), "{queued:?}");
        port.publish_queue_updated(&svc, &agent).await;
        assert!(port.queue_drainer(&svc).is_none());
        let first = port.retirement_gate(&svc, &agent);
        let _held = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            first.lock(),
        )
        .await
        .expect("a fresh gate is free")
        .expect("no lease without a shared store");
        assert!(port.is_terminal_status(intent_core::AgentStatus::Idle));
        let mut disabled = intent_core::settings_file::SettingsFile::default();
        disabled.providers.enabled = Some([("claude".to_owned(), false)].into());
        assert!(!port.provider_is_disabled("claude", &disabled));
    }

    #[tokio::test]
    async fn the_registered_agent_wake_port_answers_like_the_agent_calls() {
        use intent_core::AgentStatus;
        let tmp = TempDb::new();
        let svc = bare_services(&tmp).await;
        let port = svc.ports.agent_wake();
        for status in AgentStatus::ALL {
            assert_eq!(
                port.is_terminal_status(status),
                crate::agent_ops::is_terminal_status(status),
                "{status:?}"
            );
        }
        for enabled in [
            None,
            Some(std::collections::BTreeMap::from([(
                "claude".to_owned(),
                false,
            )])),
            Some(std::collections::BTreeMap::from([(
                "claude".to_owned(),
                true,
            )])),
        ] {
            let mut settings = intent_core::settings_file::SettingsFile::default();
            settings.providers.enabled = enabled;
            for provider in ["claude", "codex", "no-such-provider"] {
                assert_eq!(
                    port.provider_is_disabled(provider, &settings),
                    crate::agent_ops::provider_is_disabled(
                        provider,
                        crate::provider_enablement::ProviderEnablement::of(&settings),
                    ),
                    "{provider} {:?}",
                    settings.providers.enabled
                );
            }
        }
        let agent = intent_core::AgentId::new();
        let gate = port.retirement_gate(&svc, &agent);
        assert!(
            gate.ptr_eq(&svc.agent_retirement_gates.for_agent(&agent)),
            "the port hands out the agent's own retirement gate"
        );
        assert!(
            port.queue_drainer(&svc).is_none(),
            "no drainer before an agent manager is attached"
        );
        let receipt = port
            .enqueue_automatic_message(
                &svc,
                &agent,
                Some("wake-1".into()),
                "body".into(),
                Some(serde_json::json!({"type": "script_monitor_wake"})),
            )
            .expect("queued");
        assert_eq!(receipt.id, "wake-1");
        assert_eq!(receipt.agent_id, agent);
        assert_eq!(receipt.position, 0);
        assert_eq!(receipt.payload["content"], "body");
        assert_eq!(receipt.payload["userOrigin"], false);
        assert_eq!(
            receipt.payload["messageMetadata"]["type"],
            "script_monitor_wake"
        );
        assert_eq!(receipt.turn_id, receipt.payload["turnId"]);
        assert_eq!(receipt.created_at, receipt.payload["queuedAt"]);
    }

    /// Only a home-run wake is a durable monitor wake: a machine-run wake
    /// (`remoteAgentId`) has no stored notification, so the delivery gates
    /// keyed on these ids treat it as an ordinary message.
    #[test]
    fn machine_run_wakes_are_not_durable_monitor_wakes() {
        let home = serde_json::json!({"type": "script_monitor_wake", "monitorId": "m1"});
        assert_eq!(monitor_id(Some(&home)), Some("m1"));
        assert_eq!(wake_id(Some(&home)).as_deref(), Some("script-monitor:m1"));
        let machine = serde_json::json!({
            "type": "script_monitor_wake",
            "monitorId": "m2",
            "remoteAgentId": "a",
            "nodeId": "n",
        });
        assert_eq!(monitor_id(Some(&machine)), None);
        assert_eq!(wake_id(Some(&machine)), None);
    }

    #[tokio::test]
    async fn unregistered_runtime_port_answers_like_the_workspace_api_default() {
        let tmp = TempDb::new();
        let svc = bare_services(&tmp)
            .await
            .with_runtime_port(Arc::new(UnavailableRuntime) as Arc<dyn RuntimePort>);
        let api = &DEFAULT_WORKSPACE_API;
        let ws = WorkspaceId::new();
        let agent = intent_core::AgentId::new();
        let hook = intent_core::HookId::new();
        let same = |method: &str,
                    got: intent_core::Result<serde_json::Value>,
                    want: intent_core::Result<serde_json::Value>| {
            assert_eq!(format!("{got:?}"), format!("{want:?}"), "{method}");
        };
        let summary = serde_json::json!({"view": "summary"});
        let full = serde_json::json!({});
        same(
            "script_list",
            svc.script_list(ws.clone()).await,
            api.script_list(ws.clone()).await,
        );
        for archive in [
            intent_core::ScriptArchiveFilter::Active,
            intent_core::ScriptArchiveFilter::Archived,
        ] {
            same(
                "script_list_filtered",
                svc.script_list_filtered(ws.clone(), archive).await,
                api.script_list_filtered(ws.clone(), archive).await,
            );
        }
        for options in [&summary, &full] {
            same(
                "script_list_view",
                svc.script_list_view(ws.clone(), options.clone()).await,
                api.script_list_view(ws.clone(), options.clone()).await,
            );
            same(
                "script_monitor_list_view",
                svc.script_monitor_list_view(ws.clone(), None, options.clone())
                    .await,
                api.script_monitor_list_view(ws.clone(), None, options.clone())
                    .await,
            );
        }
        same(
            "script_get",
            svc.script_get(ws.clone(), "s".into()).await,
            api.script_get(ws.clone(), "s".into()).await,
        );
        same(
            "script_monitor_get",
            svc.script_monitor_get(ws.clone(), "m".into(), None).await,
            api.script_monitor_get(ws.clone(), "m".into(), None).await,
        );
        same(
            "script_archive",
            svc.script_archive(ws.clone(), vec![]).await,
            api.script_archive(ws.clone(), vec![]).await,
        );
        same(
            "script_restore",
            svc.script_restore(ws.clone(), vec![]).await,
            api.script_restore(ws.clone(), vec![]).await,
        );
        let params = intent_core::ScriptCreateParams::default;
        same(
            "script_create",
            svc.script_create(ws.clone(), params()).await,
            api.script_create(ws.clone(), params()).await,
        );
        same(
            "script_remove",
            svc.script_remove(ws.clone(), "s".into()).await,
            api.script_remove(ws.clone(), "s".into()).await,
        );
        same(
            "script_monitor",
            svc.script_monitor(ws.clone(), agent.clone(), "s".into(), full.clone())
                .await,
            api.script_monitor(ws.clone(), agent.clone(), "s".into(), full.clone())
                .await,
        );
        same(
            "script_monitor_list",
            svc.script_monitor_list(ws.clone(), None).await,
            api.script_monitor_list(ws.clone(), None).await,
        );
        same(
            "script_monitor_cancel",
            svc.script_monitor_cancel(ws.clone(), "m".into(), None, false)
                .await,
            api.script_monitor_cancel(ws.clone(), "m".into(), None, false)
                .await,
        );
        same(
            "script_start",
            svc.script_start(ws.clone(), "s".into()).await,
            api.script_start(ws.clone(), "s".into()).await,
        );
        same(
            "script_start_monitor",
            svc.script_start_monitor(ws.clone(), agent.clone(), "s".into(), "r".into())
                .await,
            api.script_start_monitor(ws.clone(), agent.clone(), "s".into(), "r".into())
                .await,
        );
        same(
            "script_stop",
            svc.script_stop(ws.clone(), "s".into()).await,
            api.script_stop(ws.clone(), "s".into()).await,
        );
        same(
            "script_restart",
            svc.script_restart(ws.clone(), "s".into()).await,
            api.script_restart(ws.clone(), "s".into()).await,
        );
        same(
            "script_output",
            svc.script_output(ws.clone(), "s".into(), None, None, None)
                .await,
            api.script_output(ws.clone(), "s".into(), None, None, None)
                .await,
        );
        same(
            "script_status",
            svc.script_status(ws.clone(), "s".into()).await,
            api.script_status(ws.clone(), "s".into()).await,
        );
        same(
            "script_run",
            svc.script_run(ws.clone(), "s".into(), None, None).await,
            api.script_run(ws.clone(), "s".into(), None, None).await,
        );
        same(
            "hook_schedule",
            svc.hook_schedule(ws.clone(), agent.clone(), full.clone())
                .await,
            api.hook_schedule(ws.clone(), agent.clone(), full.clone())
                .await,
        );
        same(
            "hook_list",
            svc.hook_list(ws.clone(), None, false).await,
            api.hook_list(ws.clone(), None, false).await,
        );
        same(
            "hook_get",
            svc.hook_get(ws.clone(), hook.clone()).await,
            api.hook_get(ws.clone(), hook.clone()).await,
        );
        same(
            "hook_cancel",
            svc.hook_cancel(ws.clone(), hook.clone(), None).await,
            api.hook_cancel(ws.clone(), hook.clone(), None).await,
        );
        same(
            "hook_run_now",
            svc.hook_run_now(ws.clone(), hook.clone()).await,
            api.hook_run_now(ws.clone(), hook.clone()).await,
        );
        let client = intent_core::ClientId::from_string("client");
        let tab_input = || -> intent_core::BrowserTabInput {
            serde_json::from_value(
                serde_json::json!({"tabId": "t", "workspaceId": ws, "url": "about:blank"}),
            )
            .expect("tab input")
        };
        same(
            "terminal_create",
            svc.terminal_create(ws.clone(), 80, 24, None, None, None)
                .await,
            api.terminal_create(ws.clone(), 80, 24, None, None, None)
                .await,
        );
        same(
            "terminal_write",
            svc.terminal_write("t".into(), "x".into()).await,
            api.terminal_write("t".into(), "x".into()).await,
        );
        same(
            "terminal_resize",
            svc.terminal_resize("t".into(), 80, 24).await,
            api.terminal_resize("t".into(), 80, 24).await,
        );
        same(
            "terminal_kill",
            svc.terminal_kill("t".into()).await,
            api.terminal_kill("t".into()).await,
        );
        same(
            "terminal_get_buffer",
            svc.terminal_get_buffer("t".into(), None).await,
            api.terminal_get_buffer("t".into(), None).await,
        );
        same(
            "terminal_list",
            svc.terminal_list(ws.clone()).await,
            api.terminal_list(ws.clone()).await,
        );
        same(
            "terminal_read_output",
            svc.terminal_read_output(ws.clone(), "t".into(), None, None, None)
                .await,
            api.terminal_read_output(ws.clone(), "t".into(), None, None, None)
                .await,
        );
        assert_eq!(
            format!("{:?}", svc.browser_list_tabs(ws.clone()).await),
            format!("{:?}", api.browser_list_tabs(ws.clone()).await),
            "browser_list_tabs"
        );
        assert_eq!(
            format!("{:?}", svc.browser_list_hosted_tabs(client.clone()).await),
            format!("{:?}", api.browser_list_hosted_tabs(client.clone()).await),
            "browser_list_hosted_tabs"
        );
        assert_eq!(
            format!(
                "{:?}",
                svc.browser_upsert_tab(client.clone(), tab_input()).await
            ),
            format!(
                "{:?}",
                api.browser_upsert_tab(client.clone(), tab_input()).await
            ),
            "browser_upsert_tab"
        );
        assert_eq!(
            format!(
                "{:?}",
                svc.browser_remove_tab(client.clone(), "t".into()).await
            ),
            format!(
                "{:?}",
                api.browser_remove_tab(client.clone(), "t".into()).await
            ),
            "browser_remove_tab"
        );
        assert_eq!(
            format!(
                "{:?}",
                svc.browser_sync_tabs(client.clone(), vec![tab_input()])
                    .await
            ),
            format!(
                "{:?}",
                api.browser_sync_tabs(client.clone(), vec![tab_input()])
                    .await
            ),
            "browser_sync_tabs"
        );
        same(
            "browser_exec",
            svc.browser_exec(ws.clone(), vec![full.clone()], None, None)
                .await,
            api.browser_exec(ws.clone(), vec![full.clone()], None, None)
                .await,
        );
        same(
            "browser_navigate_tab",
            svc.browser_navigate_tab("t".into(), "about:blank".into())
                .await,
            api.browser_navigate_tab("t".into(), "about:blank".into())
                .await,
        );
        same(
            "browser_close_tab",
            svc.browser_close_tab("t".into(), true).await,
            api.browser_close_tab("t".into(), true).await,
        );
        assert!(
            matches!(
                svc.script_list(ws.clone()).await,
                Err(Error::Internal(m)) if m == "WorkspaceApi::script_list not implemented"
            ),
            "the default is the trait's own unavailable answer"
        );
    }

    #[tokio::test]
    async fn unregistered_runtime_port_refuses_the_core_entry_points() {
        let tmp = TempDb::new();
        let svc = bare_services(&tmp)
            .await
            .with_runtime_port(Arc::new(UnavailableRuntime) as Arc<dyn RuntimePort>);
        let port = svc.ports.runtime();
        let ws = WorkspaceId::new();
        let refused = |method: &str, got: String| {
            assert_eq!(
                got, r#"Err(Internal("runtime feature not registered"))"#,
                "{method}"
            );
        };
        refused(
            "migrate_claimed_browser_tabs",
            format!(
                "{:?}",
                port.migrate_claimed_browser_tabs(
                    &svc,
                    &ws,
                    &intent_core::ClientId::from_string("client")
                )
                .await
            ),
        );
        let run = super::SetupScriptRun {
            workspace_id: ws.clone(),
            worktree: tmp.path.clone(),
            script: "exit 0".into(),
            repo_path: String::new(),
            branch_name: String::new(),
            source_branch: String::new(),
        };
        assert_eq!(
            port.run_setup_script(&svc, run).await,
            (false, None),
            "an unregistered runtime runs no setup script"
        );
        assert_eq!(
            format!("{:?}", port.reconcile_hook_jobs(&svc).await),
            "Ok(0)",
            "an unregistered runtime reconciles no hooks"
        );
        // Best-effort and infallible: an unregistered runtime has no
        // imported scripts to recover.
        port.recover_imported_scripts(&svc, &ws, &["script".to_owned()])
            .await;
    }

    #[derive(Debug, Default)]
    struct Counter(std::sync::atomic::AtomicUsize);

    #[tokio::test]
    async fn the_feature_set_returns_the_registered_object_to_every_later_clone() {
        let tmp = TempDb::new();
        let before = bare_services(&tmp).await;
        assert!(before.feature::<Counter>().is_none());
        let counter = Arc::new(Counter::default());
        let svc = before.clone().with_feature(Arc::clone(&counter));
        let clone = svc.clone();
        clone
            .feature::<Counter>()
            .expect("registered")
            .0
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(counter.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(std::ptr::eq(
            svc.feature::<Counter>().unwrap(),
            Arc::as_ptr(&counter)
        ));
        assert!(
            before.feature::<Counter>().is_none(),
            "a clone made before registration does not see it"
        );
        assert!(svc.feature::<String>().is_none());
    }

    #[tokio::test]
    #[should_panic(expected = "registered twice")]
    async fn a_feature_registers_once() {
        let tmp = TempDb::new();
        let _ = bare_services(&tmp)
            .await
            .with_feature(Arc::new(Counter::default()))
            .with_feature(Arc::new(Counter::default()));
    }
}
