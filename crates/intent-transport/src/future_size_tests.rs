//! Future-size budgets for the main `intent-transport` request dispatchers.
//!
//! Adding an unboxed `.await` inside a transport request dispatcher embeds the
//! callee's entire state machine in the dispatcher's `Future`. In debug builds
//! (the test profile), each inline await also costs roughly twice the awaited
//! future's size in the caller's poll frame, and nested task-local scopes in
//! `CapturedFrame::run` move the inner future by value. In `intent-hq/intentd#4350`,
//! making `host.providerDiscovery` async inside `host::handle_with_host_environment`
//! passed lints and only surfaced 22 minutes later as a 2 MiB debug tokio worker
//! stack overflow (`SIGABRT`) in `payload_budget_sweep_ci` (fixed by boxing the
//! discovery future in `host_ops::provider_discovery_op`).
//!
//! These tests measure the unpolled futures with `std::mem::size_of_val` (same
//! pattern as `intent-services`'s `agent_manager::future_size_tests` and
//! `intent-store`'s `postgres::future_size_tests`) so oversized async handlers
//! fail here in seconds with the boxing remedy in the failure message.
//!
//! Budgets are debug-profile sizes (the test profile, where the overflows
//! occur) measured on `x86_64` Linux, plus headroom; release builds lay futures
//! out differently, so this module is compiled only with `debug_assertions`.
//! Re-measure: run `make test-select E='test(future_size)'` in `packages/intentd`
//! with a budget lowered to `0`; the failure message prints every measured size.
//!
//! Stored future size is half of the stack story: `router::dispatch_stack_tests`
//! guards runtime poll-frame stack depth for every router method.

use std::collections::HashMap;
use std::mem::size_of_val;
use std::sync::Arc;

use intent_core::WorkspaceApi;
use intent_services::EventBus;
use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::conn::{outbound_channel, process_captured_frame, process_frame, ConnSubs};
use crate::context::CapturedFrame;
use crate::host::{handle_with_host_environment, HostMethod, HostRequest};
use crate::host_ops::provider_discovery_op;
use crate::reverse::{PrimaryReverseRegistry, ReverseChannel, ReverseTransport};
use crate::router::{
    dispatch_future_size, gated_dispatch_future_size, handle_message, prepare_message,
};
use crate::rpc_limit::RpcLimiter;

/// `host::handle_with_host_environment` (measured `6_552` bytes).
const HOST_DISPATCH_BUDGET: usize = 8 * 1024;
/// `host_ops::provider_discovery_op` (measured `64` bytes): boxes
/// `intent_services::discover_providers_for_rpc` (measured `336` bytes) so it
/// stays off `host::handle_with_host_environment`'s state machine.
const PROVIDER_DISCOVERY_OP_BUDGET: usize = 256;
/// `router::dispatch` (measured `56` bytes): every namespace function is
/// awaited through `crate::stack_frame::boxed_await`.
const ROUTER_DISPATCH_BUDGET: usize = 256;
/// `router::gated_dispatch` (measured `488` bytes): gates + home routing +
/// boxed request-write scope around `router::dispatch`.
const ROUTER_GATED_DISPATCH_BUDGET: usize = 1024;
/// `router::prepare_message` (measured `944` bytes): envelope validation,
/// profiling span, boxed replica scope, `gated_dispatch`, and response encoding.
const ROUTER_PREPARE_MESSAGE_BUDGET: usize = 2 * 1024;
/// `router::handle_message` (measured `984` bytes): thin wrapper over
/// `router::prepare_message`.
const ROUTER_HANDLE_MESSAGE_BUDGET: usize = 2 * 1024;
/// `conn::process_captured_frame` (measured `7_984` bytes): top-level
/// per-frame dispatcher; large fast-paths are awaited via `boxed_await`.
const CONN_CAPTURED_FRAME_BUDGET: usize = 10 * 1024;
/// `conn::process_frame` (measured `592` bytes): holds `process_captured_frame`
/// behind `Box::pin` inside `CapturedFrame::run`. Un-boxing grows this past
/// 8 KiB.
const CONN_PROCESS_FRAME_BUDGET: usize = 1536;

struct NoopApi;

impl WorkspaceApi for NoopApi {}

#[test]
fn host_and_router_dispatcher_future_sizes_stay_within_budget() {
    let (tx, _rx) = mpsc::channel(1);
    let reverse = ReverseChannel::new(tx);
    let exec_runtime = intent_services::host_exec::HostExecRuntime::default();
    let req = HostRequest {
        method: HostMethod::Status,
        id_present: true,
        id_echo: Value::Null,
        params: Map::new(),
    };
    let params = Map::new();

    // Never polled: only the generated state-machine layouts are measured.
    let host_dispatch = size_of_val(&handle_with_host_environment(
        req,
        &NoopApi,
        None,
        None,
        true,
        &reverse,
        &exec_runtime,
    ));
    let discovery_op = size_of_val(&provider_discovery_op(HashMap::new()));
    let router_dispatch = dispatch_future_size(&NoopApi, "workspace.list", &params);
    let router_gated = gated_dispatch_future_size(&NoopApi, "workspace.list", &params, false);
    let router_prepare = size_of_val(&prepare_message(&NoopApi, "{}"));
    let router_handle = size_of_val(&handle_message(&NoopApi, "{}"));

    let measured = [
        (
            "host::handle_with_host_environment",
            host_dispatch,
            HOST_DISPATCH_BUDGET,
        ),
        (
            "host_ops::provider_discovery_op",
            discovery_op,
            PROVIDER_DISCOVERY_OP_BUDGET,
        ),
        ("router::dispatch", router_dispatch, ROUTER_DISPATCH_BUDGET),
        (
            "router::gated_dispatch",
            router_gated,
            ROUTER_GATED_DISPATCH_BUDGET,
        ),
        (
            "router::prepare_message",
            router_prepare,
            ROUTER_PREPARE_MESSAGE_BUDGET,
        ),
        (
            "router::handle_message",
            router_handle,
            ROUTER_HANDLE_MESSAGE_BUDGET,
        ),
    ];
    let over: Vec<String> = measured
        .iter()
        .filter(|(_, size, budget)| size > budget)
        .map(|(name, size, budget)| format!("{name} future is {size} bytes (budget {budget})"))
        .collect();
    assert!(
        over.is_empty(),
        "{}. An inline `.await` of a large future inside an intent-transport dispatcher grew its \
         state machine, which can overflow 2 MiB debug tokio worker stacks deep in E2E suites \
         (intent-hq/intentd#4350). Fix: build the large future off-frame and box it with \
         `crate::stack_frame::boxed_await(|| ...)` (preferred, keeps construction off the \
         caller's poll frame) or `Box::pin(...)`. If no unboxed await was added (new locals, \
         larger types, or a toolchain bump), re-measure and raise the budget in \
         crates/intent-transport/src/future_size_tests.rs only if the growth is intentional and \
         bounded. All sizes: {measured:?}",
        over.join("; ")
    );
}

#[tokio::test]
async fn connection_frame_dispatcher_future_sizes_stay_within_budget() {
    let dir = tempfile::tempdir().expect("temp dir");
    let store = intent_store::Store::open(&dir.path().join("store.db"))
        .await
        .expect("open store");
    let api: Arc<dyn WorkspaceApi> = Arc::new(NoopApi);
    let bus = EventBus::new(store);
    let (tx, _rx) = outbound_channel();
    let reverse = ReverseChannel::new(tx.priority_sender());
    let primary = PrimaryReverseRegistry::new();
    let guard = primary.register(reverse.clone(), ReverseTransport::Wss);
    let limiter = RpcLimiter::unlimited();
    let mut subs = ConnSubs::default();
    let mut client = None;
    let context = CapturedFrame::capture();

    // Never polled: only the generated state-machine layouts are measured.
    let captured_frame = size_of_val(&process_captured_frame(
        &context,
        "{}",
        &api,
        &bus,
        &tx,
        &mut subs,
        &reverse,
        &guard,
        None,
        None,
        &mut client,
        true,
        &limiter,
    ));
    let frame = size_of_val(&process_frame(
        "{}",
        &api,
        &bus,
        &tx,
        &mut subs,
        &reverse,
        &guard,
        None,
        None,
        &mut client,
        true,
        &limiter,
    ));

    let measured = [
        (
            "conn::process_captured_frame",
            captured_frame,
            CONN_CAPTURED_FRAME_BUDGET,
        ),
        ("conn::process_frame", frame, CONN_PROCESS_FRAME_BUDGET),
    ];
    let over: Vec<String> = measured
        .iter()
        .filter(|(_, size, budget)| size > budget)
        .map(|(name, size, budget)| format!("{name} future is {size} bytes (budget {budget})"))
        .collect();
    assert!(
        over.is_empty(),
        "{}. An inline `.await` of a large future inside the connection frame dispatcher grew its \
         state machine, which multiplies across nested task-local scopes in `CapturedFrame::run` \
         and overflows 2 MiB debug tokio worker stacks (intent-hq/intentd#4350). Fix: build the \
         large future off-frame and box it with `crate::stack_frame::boxed_await(|| ...)` (or keep \
         `Box::pin(process_captured_frame(...))` in `conn::process_frame`). If no unboxed await \
         was added (new locals, larger types, or a toolchain bump), re-measure and raise the \
         budget in crates/intent-transport/src/future_size_tests.rs only if the growth is \
         intentional and bounded. All sizes: {measured:?}",
        over.join("; ")
    );
    // Keeps the `process_frame` budget meaningful: it only catches an un-boxed
    // `process_captured_frame` while that inner future is much larger than the budget.
    assert!(
        CONN_PROCESS_FRAME_BUDGET * 2 < captured_frame,
        "conn::process_captured_frame ({captured_frame} bytes) is no longer much larger than \
         CONN_PROCESS_FRAME_BUDGET ({CONN_PROCESS_FRAME_BUDGET}); an un-boxed await in \
         conn::process_frame would slip under it. Re-measure and tighten the budgets"
    );
}
