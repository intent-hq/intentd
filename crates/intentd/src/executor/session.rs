//! One bound link from the backend: replay the journal after the backend's
//! acknowledged sequence, then stream new records live, turn the backend's
//! control frames into runner calls, and answer capabilities requests.
//!
//! When head binds a newer generation, the listener closes the older link,
//! but its session may still hold frames it already received, or be about
//! to adopt its lease. Every incoming [`LinkFrame`] is therefore classified
//! exhaustively into an explicit read-only set ([`ReadOnlyFrame`]), a fenced
//! action set ([`FencedFrame`]), or ignored frames. Every fenced frame passes
//! through one shared admission gate ([`apply_fenced`] → [`admit_session`]),
//! which locks the runner's link gate and hands a typed [`AdmittedSession`]
//! witness to [`apply_admitted`] only while this link is open and no newer
//! generation holds the gate. A replaced session can launch, stop, mutate or
//! acknowledge nothing, and cannot move the journal back to its lease.

use intent_core::node_link::{
    CheckoutRead, FinalPush, ForgeToken, HomeCall, HomeCallCancel, HomeOpen, HomePush, HomeStop,
    LaunchCommand, LeaseBinding, LinkChannel, LinkFrame, LinkHello, LinkOutcome, LinkRpcError,
    MachineCapabilities, NodeInviteRequest, OneShot, OneShotCancel, PtyAck, PtyInput, PtyKill,
    PtyOpen, PtyResize, PushWipRequest, PushWipResult, ScriptProcessRef, ScriptStartCommand,
    SecretForget, SecretList, SecretPut, SetupRetry, SkillsQuery, SkillsReply, SteerRequest,
    StopId, StopOutcome, WorkerStop, AGENT_WORKERS_PROTOCOL, CHECKOUT_FILES_PROTOCOL,
    FINAL_STOP_PROTOCOL, FORGE_TOKEN_PROTOCOL, HOMES_PROTOCOL, NODE_INVITE_PROTOCOL,
    NODE_LINK_PROTOCOLS, ONE_SHOT_PROTOCOL, SETUP_RETRY_PROTOCOL, SKILLS_PROTOCOL,
    STEERING_PROTOCOL,
};
use intent_core::nodes::NodeCounter;
use intent_core::AgentId;
use intent_core::BoxFuture;
use intent_transport::node_link::{LinkEvent, LinkEvents, NodeLink};

use super::runner::{LaunchStep, PendingLaunch, Runner, StopWait};
use super::skills;

/// JSON-RPC "method not found": the node serves no head-to-node requests yet.
const METHOD_NOT_FOUND: i32 = -32601;

/// A fenced frame that holds the link this long is logged.
const SLOW_FRAME: std::time::Duration = std::time::Duration::from_secs(5);

/// What a session may still do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Admission {
    /// This session holds the newest binding.
    Current,
    /// The link closed or a newer generation took over: drop the frame.
    Replaced,
}

/// Whether `binding`'s session may act, given the gate's binding.
fn admit(gate: Option<&LeaseBinding>, binding: &LeaseBinding, closed: bool) -> Admission {
    if closed || gate.is_some_and(|current| current.generation > binding.generation) {
        Admission::Replaced
    } else {
        Admission::Current
    }
}

/// The outcome of adopting a link's lease and acknowledgement.
#[derive(Debug, PartialEq, Eq)]
enum Adopted {
    Ready,
    /// A newer session already took over.
    Replaced,
    /// The journal refused (head acknowledges unwritten records, or IO).
    Refused(String),
}

/// Make `binding` the gate's binding and resync the journal to its lease
/// and acknowledged sequence, unless a newer session got there first.
async fn adopt(
    runner: &Runner,
    binding: &LeaseBinding,
    acked: NodeCounter,
    closed: impl Fn() -> bool,
) -> Adopted {
    let mut gate = runner.link_gate().lock().await;
    if admit(gate.as_ref(), binding, closed()) == Admission::Replaced {
        return Adopted::Replaced;
    }
    *gate = Some(binding.clone());
    let lease_id = binding.lease_id.clone();
    let result = runner
        .with_journal(move |journal| {
            if journal.use_lease(&lease_id)? {
                tracing::info!("node: new lease; journal sequence restarted");
            }
            journal.acknowledge(acked)?;
            Ok(journal.acked_seq())
        })
        .await;
    match result {
        Ok(synced) => {
            runner.sync_acked(synced);
            Adopted::Ready
        }
        Err(error) => Adopted::Refused(error.to_string()),
    }
}

/// How an incoming [`LinkFrame`] is routed on the runner's session loop.
///
/// [`classify_frame`] matches [`LinkFrame`] exhaustively with no wildcard arm,
/// so every new frame variant must be placed explicitly into the read-only
/// (unfenced), fenced (mutating or session-scoped), or ignored set.
enum IncomingFrame {
    /// Pure read-only queries that never mutate runner or journal state.
    /// Explicitly exempt from `link_gate`.
    ReadOnly(ReadOnlyFrame),
    /// Mutating or session-scoped actions that must pass [`apply_fenced`]
    /// before invoking or spawning any runner work.
    Fenced(FencedFrame),
    /// Frames that do not target a node session (machine → backend replies,
    /// transport/RPC frames handled below `serve_link`, or frames gated off by
    /// the negotiated protocol).
    Ignored(LinkChannel),
}

/// Read-only queries explicitly separated from fenced runner mutations.
enum ReadOnlyFrame {
    Capabilities,
    Skills(SkillsQuery),
    CheckoutRead(CheckoutRead),
}

/// Mutating or session-scoped frames that require an [`AdmittedSession`]
/// witness before touching the runner or spawning work.
enum FencedFrame {
    Launch(Box<LaunchCommand>),
    Prompt {
        agent_id: AgentId,
        turn_id: String,
        prompt: Vec<serde_json::Value>,
    },
    Cancel {
        agent_id: AgentId,
    },
    Stop {
        agent_id: AgentId,
        stop_id: StopId,
        final_stop: bool,
    },
    Ack {
        seq: NodeCounter,
    },
    ScriptStart(ScriptStartCommand),
    ScriptStop(ScriptProcessRef),
    SecretPut(SecretPut),
    SecretForget(SecretForget),
    SecretList(SecretList),
    ForgeToken(ForgeToken),
    PushWip(PushWipRequest),
    SetupRetry(SetupRetry),
    NodeInvite(NodeInviteRequest),
    WorkerStop(WorkerStop),
    Steer(SteerRequest),
    OneShot(OneShot),
    OneShotCancel(OneShotCancel),
    HomeCall(HomeCall),
    HomeCallCancel(HomeCallCancel),
    HomeOpen(HomeOpen),
    HomePush(HomePush),
    HomeStop(HomeStop),
    PtyOpen(PtyOpen),
    PtyInput(PtyInput),
    PtyResize(PtyResize),
    PtyKill(PtyKill),
    PtyAck(PtyAck),
}

impl FencedFrame {
    fn label(&self) -> &'static str {
        match self {
            Self::Launch(_) => "launch",
            Self::Prompt { .. } => "prompt",
            Self::Cancel { .. } => "cancel",
            Self::Stop { .. } => "stop",
            Self::Ack { .. } => "ack",
            Self::ScriptStart(_) => "scriptStart",
            Self::ScriptStop(_) => "scriptStop",
            Self::SecretPut(_) => "secretPut",
            Self::SecretForget(_) => "secretForget",
            Self::SecretList(_) => "secretList",
            Self::ForgeToken(_) => "forgeToken",
            Self::PushWip(_) => "pushWip",
            Self::SetupRetry(_) => "setupRetry",
            Self::NodeInvite(_) => "nodeInvite",
            Self::WorkerStop(_) => "workerStop",
            Self::Steer(_) => "steer",
            Self::OneShot(_) => "oneShot",
            Self::OneShotCancel(_) => "oneShotCancel",
            Self::HomeCall(_) => "homeCall",
            Self::HomeCallCancel(_) => "homeCallCancel",
            Self::HomeOpen(_) => "homeOpen",
            Self::HomePush(_) => "homePush",
            Self::HomeStop(_) => "homeStop",
            Self::PtyOpen(_) => "ptyOpen",
            Self::PtyInput(_) => "ptyInput",
            Self::PtyResize(_) => "ptyResize",
            Self::PtyKill(_) => "ptyKill",
            Self::PtyAck(_) => "ptyAck",
        }
    }

    /// The agent whose checkout a launch works in, when another agent's:
    /// it must not start ahead of that agent's waiting launch.
    fn shared_owner(&self) -> Option<&AgentId> {
        let Self::Launch(command) = self else {
            return None;
        };
        if let Some(intent_core::node_link::CheckoutOf::Agent(owner)) = &command.checkout_of {
            Some(owner)
        } else {
            None
        }
    }

    /// The agent the frame acts for, whose frames must keep their order.
    fn agent(&self) -> Option<&AgentId> {
        use intent_core::node_link::CheckoutOwner;
        match self {
            Self::Launch(command) => Some(&command.agent_id),
            Self::Prompt { agent_id, .. }
            | Self::Cancel { agent_id }
            | Self::Stop { agent_id, .. } => Some(agent_id),
            Self::ScriptStart(command) => match &command.owner {
                CheckoutOwner::Agent(agent_id) => Some(agent_id),
                CheckoutOwner::Home(_) => None,
            },
            Self::ScriptStop(process) => match &process.owner {
                CheckoutOwner::Agent(agent_id) => Some(agent_id),
                CheckoutOwner::Home(_) => None,
            },
            Self::SecretPut(put) => Some(&put.agent_id),
            Self::SecretForget(forget) => Some(&forget.agent_id),
            Self::SecretList(list) => Some(&list.agent_id),
            Self::PushWip(request) => Some(&request.agent_id),
            Self::SetupRetry(retry) => Some(&retry.agent_id),
            Self::WorkerStop(stop) => Some(&stop.agent_id),
            Self::Steer(steer) => Some(&steer.agent_id),
            Self::Ack { .. }
            | Self::ForgeToken(_)
            | Self::NodeInvite(_)
            | Self::OneShot(_)
            | Self::OneShotCancel(_)
            | Self::HomeCall(_)
            | Self::HomeCallCancel(_)
            | Self::HomeOpen(_)
            | Self::HomePush(_)
            | Self::HomeStop(_)
            | Self::PtyOpen(_)
            | Self::PtyInput(_)
            | Self::PtyResize(_)
            | Self::PtyKill(_)
            | Self::PtyAck(_) => None,
        }
    }
}

/// Classify every [`LinkFrame`] exhaustively into read-only, fenced, or
/// ignored for a session on `protocol`.
fn classify_frame(frame: LinkFrame, protocol: u32) -> IncomingFrame {
    let channel = frame.channel();
    match frame {
        // Read-only queries: explicitly unfenced.
        LinkFrame::Capabilities => IncomingFrame::ReadOnly(ReadOnlyFrame::Capabilities),
        LinkFrame::Skills(query) => {
            if protocol >= SKILLS_PROTOCOL {
                IncomingFrame::ReadOnly(ReadOnlyFrame::Skills(query))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::CheckoutRead(read) => {
            if protocol >= CHECKOUT_FILES_PROTOCOL {
                IncomingFrame::ReadOnly(ReadOnlyFrame::CheckoutRead(read))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }

        // Mutating and session-scoped actions: every variant passes through
        // `apply_fenced` before invoking or spawning runner work.
        LinkFrame::Launch(command) => IncomingFrame::Fenced(FencedFrame::Launch(command)),
        LinkFrame::Prompt {
            agent_id,
            turn_id,
            prompt,
        } => IncomingFrame::Fenced(FencedFrame::Prompt {
            agent_id,
            turn_id,
            prompt,
        }),
        LinkFrame::Cancel { agent_id } => IncomingFrame::Fenced(FencedFrame::Cancel { agent_id }),
        LinkFrame::Stop {
            agent_id,
            stop_id,
            final_stop,
        } => IncomingFrame::Fenced(FencedFrame::Stop {
            agent_id,
            stop_id,
            final_stop,
        }),
        LinkFrame::Ack { seq } => IncomingFrame::Fenced(FencedFrame::Ack { seq }),
        LinkFrame::ScriptStart(command) => IncomingFrame::Fenced(FencedFrame::ScriptStart(command)),
        LinkFrame::ScriptStop(process) => IncomingFrame::Fenced(FencedFrame::ScriptStop(process)),
        LinkFrame::SecretPut(put) => IncomingFrame::Fenced(FencedFrame::SecretPut(put)),
        LinkFrame::SecretForget(forget) => IncomingFrame::Fenced(FencedFrame::SecretForget(forget)),
        LinkFrame::SecretList(list) => IncomingFrame::Fenced(FencedFrame::SecretList(list)),
        LinkFrame::ForgeToken(token) => IncomingFrame::Fenced(FencedFrame::ForgeToken(token)),
        LinkFrame::PushWip(request) => IncomingFrame::Fenced(FencedFrame::PushWip(request)),
        LinkFrame::SetupRetry(retry) => {
            if protocol >= SETUP_RETRY_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::SetupRetry(retry))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::NodeInvite(request) => {
            if protocol >= NODE_INVITE_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::NodeInvite(request))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::WorkerStop(stop) => {
            if protocol >= AGENT_WORKERS_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::WorkerStop(stop))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::Steer(steer) => {
            if protocol >= STEERING_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::Steer(steer))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::OneShot(frame) => {
            if protocol >= ONE_SHOT_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::OneShot(frame))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::OneShotCancel(cancel) => {
            if protocol >= ONE_SHOT_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::OneShotCancel(cancel))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::HomeCall(frame) => {
            if protocol >= HOMES_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::HomeCall(frame))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::HomeCallCancel(cancel) => {
            if protocol >= HOMES_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::HomeCallCancel(cancel))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::HomeOpen(open) => {
            if protocol >= HOMES_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::HomeOpen(open))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::HomePush(push) => {
            if protocol >= HOMES_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::HomePush(push))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::HomeStop(stop) => {
            if protocol >= HOMES_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::HomeStop(stop))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::PtyOpen(open) => {
            if protocol >= HOMES_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::PtyOpen(open))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::PtyInput(input) => {
            if protocol >= HOMES_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::PtyInput(input))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::PtyResize(resize) => {
            if protocol >= HOMES_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::PtyResize(resize))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::PtyKill(kill) => {
            if protocol >= HOMES_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::PtyKill(kill))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }
        LinkFrame::PtyAck(ack) => {
            if protocol >= HOMES_PROTOCOL {
                IncomingFrame::Fenced(FencedFrame::PtyAck(ack))
            } else {
                IncomingFrame::Ignored(channel)
            }
        }

        // Transport/RPC frames handled below `serve_link` and machine → backend
        // replies that a node session never expects to receive.
        LinkFrame::Hello(_)
        | LinkFrame::Welcome(_)
        | LinkFrame::Heartbeat { .. }
        | LinkFrame::HeartbeatReply { .. }
        | LinkFrame::StopAck { .. }
        | LinkFrame::Journal(_)
        | LinkFrame::ReplayComplete { .. }
        | LinkFrame::Request(_)
        | LinkFrame::Response { .. }
        | LinkFrame::CancelRequest { .. }
        | LinkFrame::CapabilitiesReply { .. }
        | LinkFrame::ScriptStarted(_)
        | LinkFrame::ScriptOutput(_)
        | LinkFrame::ScriptExited(_)
        | LinkFrame::SetupOutput(_)
        | LinkFrame::SkillsReply(_)
        | LinkFrame::PushWipReply(_)
        | LinkFrame::SecretReply(_)
        | LinkFrame::ForgeTokenReply(_)
        | LinkFrame::CheckoutReadReply(_)
        | LinkFrame::OneShotReply(_)
        | LinkFrame::HomeOpenReply(_)
        | LinkFrame::HomePushReply(_)
        | LinkFrame::HomeStopAck(_)
        | LinkFrame::PtyOutput(_)
        | LinkFrame::PtyExited(_)
        | LinkFrame::HomeCallReply(_)
        | LinkFrame::HomeEvents(_)
        | LinkFrame::SetupRetryReply(_)
        | LinkFrame::NodeInviteReply(_)
        | LinkFrame::WorkerStopReply(_)
        | LinkFrame::SteerReply(_) => IncomingFrame::Ignored(channel),
    }
}

/// Link handle passed into [`apply_fenced`]: a live [`NodeLink`] in
/// production, or a closed-flag stub in unit tests.
enum SessionLink<'a> {
    Live(&'a NodeLink),
    #[cfg(test)]
    Test {
        closed: bool,
    },
}

impl<'a> SessionLink<'a> {
    fn is_closed(&self) -> bool {
        match self {
            Self::Live(link) => link.is_closed(),
            #[cfg(test)]
            Self::Test { closed } => *closed,
        }
    }

    fn live(&self) -> &'a NodeLink {
        match self {
            Self::Live(link) => link,
            #[cfg(test)]
            Self::Test { .. } => panic!("script frame requires a live NodeLink"),
        }
    }
}

/// Proof that `binding`'s session holds the runner's link gate (its link is
/// open and no newer generation has bound).
///
/// Constructed exclusively by [`admit_session`]. [`apply_admitted`] receives
/// the runner only through this witness, so a fenced handler cannot execute
/// without passing through the replaced-link gate.
struct AdmittedSession<'a> {
    runner: &'a Runner,
    binding: &'a LeaseBinding,
    gate: tokio::sync::MutexGuard<'a, Option<LeaseBinding>>,
}

impl<'a> AdmittedSession<'a> {
    fn runner(&self) -> &'a Runner {
        self.runner
    }

    fn generation(&self) -> NodeCounter {
        self.binding.generation
    }

    /// Release `link_gate` after admission (and any synchronous registration)
    /// has completed, returning a cloned [`Runner`] for a detached reply task
    /// that must not hold the gate across slow I/O.
    fn release(self) -> Runner {
        let runner = self.runner.clone();
        drop(self.gate);
        runner
    }
}

/// Lock the runner's link gate and produce an [`AdmittedSession`] witness if
/// `binding` is still current and `link` is still open.
async fn admit_session<'a>(
    runner: &'a Runner,
    binding: &'a LeaseBinding,
    link: &SessionLink<'_>,
) -> Option<AdmittedSession<'a>> {
    let gate = runner.link_gate().lock().await;
    if admit(gate.as_ref(), binding, link.is_closed()) == Admission::Replaced {
        return None;
    }
    Some(AdmittedSession {
        runner,
        binding,
        gate,
    })
}

/// What applying one fenced frame asks of the link.
enum FencedOutcome {
    /// Applied inline; no reply to send.
    Done,
    /// Dropped at the gate: the session was replaced or closed.
    Stale,
    /// The frame was invalid for this link; close it.
    Close,
    /// An immediate reply ready to send on the link.
    Reply(Box<LinkFrame>),
    /// A detached task running outside `link_gate` that yields an optional
    /// reply to send on the link.
    AsyncReply(BoxFuture<'static, Option<LinkFrame>>),
    /// A launch that must wait before it starts: it waits on its agent's
    /// lane, off the link, and that agent's later frames wait behind it.
    Deferred(Box<PendingLaunch>),
}

#[cfg(test)]
impl std::fmt::Debug for FencedOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Done => f.write_str("Done"),
            Self::Stale => f.write_str("Stale"),
            Self::Close => f.write_str("Close"),
            Self::Reply(frame) => f.debug_tuple("Reply").field(frame).finish(),
            Self::AsyncReply(_) => f.write_str("AsyncReply(..)"),
            Self::Deferred(pending) => write!(f, "Deferred({})", pending.agent_id()),
        }
    }
}

/// The acknowledgement owed for one stop, sent once the stop is applied.
struct PendingAck {
    stop_id: StopId,
    agent_id: AgentId,
    wait: AckWait,
}

/// What a stop's acknowledgement waits for.
enum AckWait {
    Plain(StopWait),
    /// A final stop: the stop, the final push and the checkout's removal.
    Final(BoxFuture<'static, Option<(StopOutcome, FinalPush)>>),
}

impl PendingAck {
    /// Wait until the stop is applied, then build its `stopAck`; `None`
    /// when it may not be acknowledged (the exit record was not journaled,
    /// or a final stop's checkout could not be removed).
    async fn ack(self) -> Option<LinkFrame> {
        let (outcome, final_push) = match self.wait {
            AckWait::Plain(wait) => (wait.wait().await?, None),
            AckWait::Final(wait) => {
                let (outcome, push) = wait.await?;
                (outcome, Some(push))
            }
        };
        Some(LinkFrame::StopAck {
            stop_id: self.stop_id,
            agent_id: self.agent_id,
            outcome,
            final_push,
        })
    }
}

/// Single replaced-link admission gate for every fenced frame.
///
/// Acquires `runner.link_gate()`, rejects replaced or closed links with
/// [`FencedOutcome::Stale`], and otherwise hands the typed [`AdmittedSession`]
/// witness to [`apply_admitted`].
async fn apply_fenced(
    runner: &Runner,
    binding: &LeaseBinding,
    link: SessionLink<'_>,
    frame: FencedFrame,
) -> FencedOutcome {
    let Some(admitted) = admit_session(runner, binding, &link).await else {
        tracing::debug!(
            frame = frame.label(),
            "node: dropping a frame from a replaced link"
        );
        return FencedOutcome::Stale;
    };
    apply_admitted(admitted, link, frame).await
}

fn secret_outcome(admitted: &AdmittedSession<'_>, frame: LinkFrame) -> FencedOutcome {
    admitted
        .runner()
        .secret_frame(frame)
        .map_or(FencedOutcome::Done, |reply| {
            FencedOutcome::Reply(Box::new(LinkFrame::SecretReply(reply)))
        })
}

/// Execute one admitted [`FencedFrame`] using the [`AdmittedSession`] witness.
///
/// Ordered mutations run while `admitted` keeps `link_gate` locked; detached
/// work calls [`AdmittedSession::release`] (after any synchronous registration)
/// and returns [`FencedOutcome::AsyncReply`] so slow I/O never blocks other
/// frames.
async fn apply_admitted(
    admitted: AdmittedSession<'_>,
    link: SessionLink<'_>,
    frame: FencedFrame,
) -> FencedOutcome {
    match frame {
        FencedFrame::Launch(command) => match admitted.runner().launch_step(*command).await {
            LaunchStep::Done => FencedOutcome::Done,
            LaunchStep::Wait(pending) => FencedOutcome::Deferred(pending),
        },
        FencedFrame::Prompt {
            agent_id,
            turn_id,
            prompt,
        } => {
            admitted.runner().prompt(&agent_id, turn_id, prompt).await;
            FencedOutcome::Done
        }
        FencedFrame::Cancel { agent_id } => {
            admitted.runner().cancel(&agent_id);
            FencedOutcome::Done
        }
        FencedFrame::Stop {
            agent_id,
            stop_id,
            final_stop,
        } => {
            // Under the gate, so a replaced session stops nothing; the
            // acknowledgement waits outside it, so a slow teardown (or a
            // final stop's push and removal) holds up no other frame.
            let wait = if final_stop {
                AckWait::Final(admitted.runner().final_stop(&agent_id))
            } else {
                AckWait::Plain(admitted.runner().stop(&agent_id))
            };
            let pending = PendingAck {
                stop_id,
                agent_id,
                wait,
            };
            FencedOutcome::AsyncReply(Box::pin(pending.ack()))
        }
        FencedFrame::Ack { seq } => {
            match admitted
                .runner()
                .with_journal(move |journal| {
                    journal.acknowledge(seq)?;
                    Ok(journal.acked_seq())
                })
                .await
            {
                Ok(synced) => admitted.runner().sync_acked(synced),
                Err(error) => {
                    tracing::warn!(%error, "node: closing link after a bad acknowledgement");
                    return FencedOutcome::Close;
                }
            }
            FencedOutcome::Done
        }
        FencedFrame::ScriptStart(command) => {
            admitted
                .runner()
                .script_start(link.live(), admitted.generation(), command)
                .await;
            FencedOutcome::Done
        }
        FencedFrame::ScriptStop(process) => {
            admitted.runner().script_stop(link.live(), &process);
            FencedOutcome::Done
        }
        FencedFrame::SecretPut(put) => secret_outcome(&admitted, LinkFrame::SecretPut(put)),
        FencedFrame::SecretForget(forget) => {
            secret_outcome(&admitted, LinkFrame::SecretForget(forget))
        }
        FencedFrame::SecretList(list) => secret_outcome(&admitted, LinkFrame::SecretList(list)),
        FencedFrame::ForgeToken(token) => {
            // Handled in order under the gate, so it precedes any launch sent after it.
            let reply = admitted.runner().forge_frame(token);
            FencedOutcome::Reply(Box::new(LinkFrame::ForgeTokenReply(reply)))
        }
        FencedFrame::SetupRetry(retry) => {
            // SetupStarted is journaled under the gate before the retry script spawns.
            let reply = admitted.runner().setup_retry(retry).await;
            FencedOutcome::Reply(Box::new(LinkFrame::SetupRetryReply(reply)))
        }
        FencedFrame::PushWip(request) => {
            let runner = admitted.release();
            FencedOutcome::AsyncReply(Box::pin(async move {
                let (outcome, error) = runner.push_now(&request.agent_id).await;
                Some(LinkFrame::PushWipReply(PushWipResult {
                    request_id: request.request_id,
                    agent_id: request.agent_id,
                    outcome,
                    error,
                }))
            }))
        }
        FencedFrame::NodeInvite(request) => {
            let runner = admitted.release();
            FencedOutcome::AsyncReply(Box::pin(async move {
                Some(LinkFrame::NodeInviteReply(
                    runner.node_invite(request).await,
                ))
            }))
        }
        FencedFrame::WorkerStop(stop) => {
            let runner = admitted.release();
            FencedOutcome::AsyncReply(Box::pin(async move {
                Some(LinkFrame::WorkerStopReply(runner.stop_worker(stop).await))
            }))
        }
        FencedFrame::Steer(steer) => {
            let runner = admitted.release();
            FencedOutcome::AsyncReply(Box::pin(async move {
                Some(LinkFrame::SteerReply(runner.steer(steer).await))
            }))
        }
        FencedFrame::OneShot(frame) => {
            // Registered under the gate before the task runs, under this link's
            // generation, so this link's end always cancels it and never a newer
            // link's.
            let cancelled = admitted
                .runner()
                .begin_one_shot(frame.request_id, admitted.generation());
            let runner = admitted.release();
            FencedOutcome::AsyncReply(Box::pin(async move {
                Some(LinkFrame::OneShotReply(
                    runner.one_shot(frame, cancelled).await,
                ))
            }))
        }
        FencedFrame::OneShotCancel(cancel) => {
            admitted.runner().cancel_one_shot(cancel.request_id);
            FencedOutcome::Done
        }
        FencedFrame::HomeCall(frame) => {
            // Registered under the gate before the task runs, under this link's
            // generation, so this link's end always ends it.
            let cancelled = admitted.runner().begin_home_call(
                frame.request_id,
                frame.home_id.clone(),
                admitted.generation(),
            );
            let runner = admitted.release();
            let Some(cancelled) = cancelled else {
                let reply = Runner::duplicate_home_call(frame.request_id);
                return FencedOutcome::AsyncReply(Box::pin(async move {
                    Some(LinkFrame::HomeCallReply(reply))
                }));
            };
            FencedOutcome::AsyncReply(Box::pin(async move {
                runner
                    .home_call(frame, cancelled)
                    .await
                    .map(LinkFrame::HomeCallReply)
            }))
        }
        FencedFrame::HomeCallCancel(cancel) => {
            admitted.runner().cancel_home_call(cancel.request_id);
            FencedOutcome::Done
        }
        FencedFrame::HomeOpen(open) => {
            let runner = admitted.release();
            FencedOutcome::AsyncReply(Box::pin(async move {
                Some(LinkFrame::HomeOpenReply(runner.home_open(open).await))
            }))
        }
        FencedFrame::HomePush(push) => {
            let runner = admitted.release();
            FencedOutcome::AsyncReply(Box::pin(async move {
                Some(LinkFrame::HomePushReply(runner.home_push(push).await))
            }))
        }
        FencedFrame::HomeStop(stop) => {
            let runner = admitted.release();
            FencedOutcome::AsyncReply(Box::pin(async move {
                runner.home_stop(stop).await.map(LinkFrame::HomeStopAck)
            }))
        }
        FencedFrame::PtyOpen(open) => {
            admitted.runner().pty_open(open);
            FencedOutcome::Done
        }
        FencedFrame::PtyInput(input) => {
            admitted.runner().terminals().input(&input);
            FencedOutcome::Done
        }
        FencedFrame::PtyResize(resize) => {
            admitted.runner().terminals().resize(&resize);
            FencedOutcome::Done
        }
        FencedFrame::PtyKill(kill) => {
            admitted.runner().terminals().kill(&kill);
            FencedOutcome::Done
        }
        FencedFrame::PtyAck(ack) => {
            admitted.runner().terminals().ack(&ack);
            FencedOutcome::Done
        }
    }
}

/// The link as a lane task holds it: a live [`NodeLink`], or in unit tests
/// a channel that collects the replies.
#[derive(Clone)]
enum LaneLink {
    Live(NodeLink),
    #[cfg(test)]
    Test(tokio::sync::mpsc::UnboundedSender<LinkFrame>),
}

impl LaneLink {
    fn session(&self) -> SessionLink<'_> {
        match self {
            Self::Live(link) => SessionLink::Live(link),
            #[cfg(test)]
            Self::Test(_) => SessionLink::Test { closed: false },
        }
    }

    async fn send(&self, frame: &LinkFrame) {
        match self {
            Self::Live(link) => {
                let _ = link.send(frame).await;
            }
            #[cfg(test)]
            Self::Test(replies) => {
                let _ = replies.send(frame.clone());
            }
        }
    }

    fn close(&self) {
        match self {
            Self::Live(link) => link.close(),
            #[cfg(test)]
            Self::Test(_) => {}
        }
    }
}

/// The agents whose launch waits off the link, each lane with the frames
/// that arrived for it since, in order. A launch into another agent's
/// checkout joins that agent's lane, and its own agent's later frames
/// follow it there. A frame for any other agent (or for none) is applied at
/// once, so one launch's wait holds up only the agents it concerns.
#[derive(Clone, Default)]
struct AgentLanes(std::sync::Arc<std::sync::Mutex<LaneMap>>);

#[derive(Default)]
struct LaneMap {
    lanes: std::collections::HashMap<u64, std::collections::VecDeque<FencedFrame>>,
    agents: std::collections::HashMap<AgentId, u64>,
    next_id: u64,
}

impl AgentLanes {
    fn lock(&self) -> std::sync::MutexGuard<'_, LaneMap> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Open a lane for `agent_id`'s waiting launch.
    fn open(&self, agent_id: AgentId) -> u64 {
        let mut map = self.lock();
        let id = map.next_id;
        map.next_id += 1;
        map.lanes.insert(id, std::collections::VecDeque::new());
        map.agents.insert(agent_id, id);
        id
    }

    /// Queue `frame` behind a waiting launch it concerns, or hand it back
    /// when there is none.
    fn queue(&self, frame: FencedFrame) -> Option<FencedFrame> {
        let mut map = self.lock();
        let lane = frame
            .agent()
            .into_iter()
            .chain(frame.shared_owner())
            .find_map(|agent_id| map.agents.get(agent_id).copied());
        let Some(lane) = lane else {
            return Some(frame);
        };
        if let Some(agent_id) = frame.agent() {
            tracing::info!(agent = %agent_id, frame = frame.label(), "node: frame waits for a launch it depends on");
            map.agents.entry(agent_id.clone()).or_insert(lane);
        }
        map.lanes.entry(lane).or_default().push_back(frame);
        None
    }

    /// The next frame queued on `lane`; `None` closes it.
    fn next(&self, lane: u64) -> Option<FencedFrame> {
        let mut map = self.lock();
        let frame = map
            .lanes
            .get_mut(&lane)
            .and_then(std::collections::VecDeque::pop_front);
        if frame.is_none() {
            Self::close_locked(&mut map, lane);
        }
        frame
    }

    fn close(&self, lane: u64) {
        Self::close_locked(&mut self.lock(), lane);
    }

    fn close_locked(map: &mut LaneMap, lane: u64) {
        map.lanes.remove(&lane);
        map.agents.retain(|_, id| *id != lane);
    }
}

/// Closes a lane however its task ends, a panic included, so its agents'
/// later frames are applied again rather than queued for good.
struct LaneGuard {
    lanes: AgentLanes,
    lane: u64,
}

impl Drop for LaneGuard {
    fn drop(&mut self) {
        self.lanes.close(self.lane);
    }
}

/// Apply one fenced frame in link order: at once, or behind its agent's
/// waiting launch. Nothing here waits for a launch's checkout or for idle
/// agents to be taken back.
async fn dispatch_fenced(
    lanes: &AgentLanes,
    runner: &Runner,
    binding: &LeaseBinding,
    link: &LaneLink,
    frame: FencedFrame,
) {
    let Some(frame) = lanes.queue(frame) else {
        return;
    };
    let label = frame.label();
    let started = tokio::time::Instant::now();
    let outcome = apply_fenced(runner, binding, link.session(), frame).await;
    let held = started.elapsed();
    if held >= SLOW_FRAME {
        tracing::warn!(
            frame = label,
            held_ms = held.as_millis(),
            "node: a link frame held the link"
        );
    }
    if let FencedOutcome::Deferred(pending) = outcome {
        let lane = lanes.open(pending.agent_id().clone());
        let (lanes, runner, binding, link) =
            (lanes.clone(), runner.clone(), binding.clone(), link.clone());
        // caller-binding: allow — node-local lane of one agent's frames behind its waiting launch
        tokio::spawn(async move {
            run_lane(&lanes, &runner, &binding, &link, lane, pending).await;
        });
        return;
    }
    deliver(link, outcome).await;
}

/// Finish `pending`, then apply the frames queued for its agent in order,
/// until none is left.
async fn run_lane(
    lanes: &AgentLanes,
    runner: &Runner,
    binding: &LeaseBinding,
    link: &LaneLink,
    lane: u64,
    pending: Box<PendingLaunch>,
) {
    let _guard = LaneGuard {
        lanes: lanes.clone(),
        lane,
    };
    let mut waiting = Some(pending);
    loop {
        if let Some(pending) = waiting.take() {
            finish_launch(runner, binding, link, pending).await;
        }
        let Some(frame) = lanes.next(lane) else {
            return;
        };
        match apply_fenced(runner, binding, link.session(), frame).await {
            FencedOutcome::Deferred(pending) => waiting = Some(pending),
            outcome => deliver(link, outcome).await,
        }
    }
}

/// Wait for what a deferred launch waits for, then finish it under the
/// gate, unless the link was replaced meanwhile.
async fn finish_launch(
    runner: &Runner,
    binding: &LeaseBinding,
    link: &LaneLink,
    mut pending: Box<PendingLaunch>,
) {
    loop {
        runner.launch_wait(&mut pending).await;
        let Some(admitted) = admit_session(runner, binding, &link.session()).await else {
            tracing::debug!(agent = %pending.agent_id(), "node: dropping a waiting launch of a replaced link");
            return;
        };
        match admitted.runner().launch_resume(pending).await {
            LaunchStep::Done => return,
            LaunchStep::Wait(next) => pending = next,
        }
    }
}

/// Send what applying a frame asks of the link.
async fn deliver(link: &LaneLink, outcome: FencedOutcome) {
    match outcome {
        FencedOutcome::Done | FencedOutcome::Stale => {}
        FencedOutcome::Close => link.close(),
        FencedOutcome::Reply(reply) => link.send(&reply).await,
        FencedOutcome::AsyncReply(work) => {
            let link = link.clone();
            // caller-binding: allow — sends one admitted frame's reply on its link
            tokio::spawn(async move {
                if let Some(reply) = work.await {
                    link.send(&reply).await;
                }
            });
        }
        FencedOutcome::Deferred(pending) => {
            tracing::error!(agent = %pending.agent_id(), "node: a deferred launch reached no lane");
        }
    }
}

/// Dispatch a read-only frame without acquiring `link_gate`.
///
/// Only pure read-only queries belong here; any mutating or session-scoped
/// frame must be classified into [`FencedFrame`] so it passes through
/// [`apply_fenced`].
fn dispatch_read_only(runner: &Runner, link: &NodeLink, report: &Report, frame: ReadOnlyFrame) {
    match frame {
        // A read-only report; it neither needs the link gate nor waits
        // in line with control frames.
        ReadOnlyFrame::Capabilities => {
            let link = link.clone();
            let report = report.clone();
            // caller-binding: allow — answers one capabilities request on its link
            tokio::spawn(async move {
                let capabilities = report().await;
                let _ = link
                    .send(&LinkFrame::CapabilitiesReply { capabilities })
                    .await;
            });
        }
        // Read-only like the capabilities report: the machine's user
        // skills for a profile, before any checkout exists.
        ReadOnlyFrame::Skills(query) => {
            let link = link.clone();
            let home = runner.home();
            // caller-binding: allow — answers one skills query on its link
            tokio::spawn(async move {
                let skills = skills::discover(None, home).await;
                let _ = link
                    .send(&LinkFrame::SkillsReply(SkillsReply {
                        query_id: query.query_id,
                        skills,
                    }))
                    .await;
            });
        }
        // Reads a piece of an agent's checkout for another agent's pull
        // (nodeProtocol 16); the reply rides the script lane.
        ReadOnlyFrame::CheckoutRead(read) => {
            let link = link.clone();
            let runner = runner.clone();
            // caller-binding: allow — answers one checkout read on its link
            tokio::spawn(async move {
                let reply = runner.checkout_read(read).await;
                let _ = link.send(&LinkFrame::CheckoutReadReply(reply)).await;
            });
        }
    }
}

/// A fresh capabilities report, for [`LinkFrame::Capabilities`].
pub(super) type Report =
    std::sync::Arc<dyn Fn() -> BoxFuture<'static, MachineCapabilities> + Send + Sync>;

/// Serve `link` until it closes.
pub(super) async fn serve_link(
    runner: Runner,
    link: NodeLink,
    mut events: LinkEvents,
    hello: LinkHello,
    report: Report,
) {
    let binding = hello.binding;
    let acked = hello.acked_seq;
    let protocol = NODE_LINK_PROTOCOLS
        .highest_common(hello.protocol)
        .unwrap_or_default();
    match adopt(&runner, &binding, acked, || link.is_closed()).await {
        Adopted::Ready => {
            // Before any frame of this link: a restarted backend's hello
            // drops the secrets the previous process handed over.
            let restarted = runner.adopt_head(hello.head_session.as_deref(), &hello.lease_agents);
            if restarted && protocol >= AGENT_WORKERS_PROTOCOL {
                // Re-emit active §5.5b worker sessions and running tasks into
                // the journal before `stream_journal` starts so a restarted
                // backend restores its projection even when original records
                // were already acknowledged.
                runner.reemit_agent_workers().await;
            }
            if restarted && protocol >= STEERING_PROTOCOL {
                runner.reemit_agent_steering().await;
            }
            // Terminals from the same backend session resume on this link;
            // a new session (or a link without homes) ends them.
            runner.terminals().bound(
                link.clone(),
                binding.generation,
                (protocol >= HOMES_PROTOCOL)
                    .then_some(hello.head_session.as_deref())
                    .flatten(),
            );
            if protocol < FORGE_TOKEN_PROTOCOL {
                runner.drop_forge();
            } else if protocol < intent_core::node_link::GITLAB_FORGE_PROTOCOL {
                runner.drop_gitlab();
            }
            runner.head_link().set(link.clone());
            runner.resend_setup_output(&link);
            if protocol >= HOMES_PROTOCOL {
                runner.resend_home_setup_output(&link);
                // Events of the homes were dropped while no link was bound:
                // a fresh git status catches the backend up.
                runner.refresh_home_events();
            }
            // The backend listed the agents it still records: the
            // checkouts of any others are orphans.
            // The list is taken now, before any frame of this link (a
            // launch included) is handled.
            if protocol >= FINAL_STOP_PROTOCOL {
                let candidates = runner.sweep_candidates(&hello.lease_agents);
                if !candidates.is_empty() {
                    let runner = runner.clone();
                    // caller-binding: allow — node-local checkout sweep for one bound backend
                    tokio::spawn(async move {
                        runner.sweep_checkouts(candidates).await;
                    });
                }
            }
            // The homes this backend expects here: the others' checkouts
            // are orphans, and leased ones left by a restart reopen.
            let lease_homes = (protocol >= HOMES_PROTOCOL)
                .then_some(hello.lease_homes.as_deref())
                .flatten();
            let swept = runner.adopt_home_lease(lease_homes);
            if let Some(lease) = lease_homes.map(<[_]>::to_vec) {
                let runner = runner.clone();
                // caller-binding: allow — node-local home sweep and resume for one bound backend
                tokio::spawn(async move {
                    runner.sweep_homes(swept).await;
                    runner.resume_leased_homes(&lease).await;
                });
            }
        }
        Adopted::Replaced => {
            tracing::info!("node: link replaced before it was adopted");
            link.close();
            return;
        }
        Adopted::Refused(error) => {
            // Head claims records the node never wrote, or the journal is
            // unusable: refuse the link rather than replay a wrong sequence.
            tracing::warn!(%error, "node: link refused at journal resync");
            link.close();
            return;
        }
    }
    let streamer = {
        let runner = runner.clone();
        let link = link.clone();
        // caller-binding: allow — node-local journal streaming; the node has no service layer
        tokio::spawn(async move { stream_journal(runner, link, acked).await })
    };
    let lanes = AgentLanes::default();
    let lane_link = LaneLink::Live(link.clone());
    while let Some(event) = events.recv().await {
        match event {
            LinkEvent::Frame(frame) => match classify_frame(frame, protocol) {
                IncomingFrame::ReadOnly(frame) => {
                    dispatch_read_only(&runner, &link, &report, frame);
                }
                IncomingFrame::Fenced(frame) => {
                    dispatch_fenced(&lanes, &runner, &binding, &lane_link, frame).await;
                }
                IncomingFrame::Ignored(channel) => {
                    tracing::debug!(frame = ?channel, "node: ignoring unexpected frame");
                }
            },
            LinkEvent::Request(request) => {
                let _ = request
                    .respond(LinkOutcome::Err(LinkRpcError {
                        code: METHOD_NOT_FOUND,
                        message: "method not supported by this node".into(),
                        data: None,
                    }))
                    .await;
            }
        }
    }
    streamer.abort();
    // No quick action outlives the link that asked for it.
    runner.cancel_binding_one_shots(binding.generation);
    // So do its home calls; the backend fails them itself.
    runner.cancel_binding_home_calls(binding.generation);
    // No script outlives the link that started it.
    runner.end_binding_scripts(binding.generation).await;
    // Terminals wait for the next bind, up to the link-loss grace.
    runner.terminals().link_ended(binding.generation);
}

/// Send every record after `acked`, then `ReplayComplete`, then each new
/// record as it is appended, until the link closes.
async fn stream_journal(runner: Runner, link: NodeLink, acked: NodeCounter) {
    // Subscribe before the first read, so an append racing it still wakes
    // the loop below.
    let mut appended = runner.appended();
    let mut cursor = acked;
    let mut replaying = true;
    loop {
        let read = runner
            .with_journal(move |journal| Ok((journal.records_after(cursor)?, journal.last_seq())))
            .await;
        let (records, last) = match read {
            Ok(read) => read,
            Err(error) => {
                tracing::error!(%error, "node: journal read failed; closing link");
                link.close();
                return;
            }
        };
        for record in records {
            cursor = record.seq;
            if link.send(&LinkFrame::Journal(record)).await.is_err() {
                return;
            }
        }
        if replaying {
            replaying = false;
            let through_seq = last.max(acked);
            if link
                .send(&LinkFrame::ReplayComplete { through_seq })
                .await
                .is_err()
            {
                return;
            }
        }
        tokio::select! {
            changed = appended.changed() => if changed.is_err() { return },
            () = link.closed() => return,
        }
    }
}

#[cfg(test)]
mod tests;
