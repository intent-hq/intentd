//! The request-write scope (stage C, `intent_transport::request_role`) on a
//! Postgres tenant: each request-safe method, run through the router inside
//! the scope on an owner store, writes only through gates that hold across
//! processes, and a scoped write stops once another process took the tenant
//! over. See `docs/ARCHITECTURE.md` (monorepo), "Owner work vs request
//! writes".
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(feature = "postgres")]

use std::time::Duration;

use intent_core::request_scope::{scope, ScopeCounts, ScopeLog, ACCEPTED_OWNER_LOCAL};
use intent_core::{with_caller, AgentId, Caller, CommentStatus, NoteId, WorkspaceId};
use intent_services::feature_api::EventBus;
use intent_services::test_support::fixtures;
use intent_services::Services;
use intent_store::postgres::{self, PgPool, PostgresOptions, TenantId, TenantLease};
use intent_store::{OrchestratorOnly, Store};
use intent_transport::request_role::{self, RequestLabel};
use intent_transport::router::handle_message;
use intentd_test_support::{test_timeout, PausePoint};
use serde_json::{json, Value};

const LONG_TTL: Duration = Duration::from_secs(60);
const SHORT_TTL: Duration = Duration::from_millis(500);

async fn pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    let pool = postgres::connect(&url, 8).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    Some(pool)
}

fn tenant(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    )
}

/// The owner store of process `process`: it claimed `tenant` for `ttl`.
async fn open_owned(
    pool: &PgPool,
    tenant: &str,
    process: &str,
    ttl: Duration,
) -> (Store, TenantLease) {
    Store::open_postgres_owned_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        process,
        process,
        ttl,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("claim the tenant")
}

/// A process's `Services` over `store`, with its own durable event bus.
fn services(store: &Store) -> Services {
    Services::new_isolated(store.clone()).with_event_bus(EventBus::new(store.clone()))
}

async fn seed_workspace(store: &Store) -> WorkspaceId {
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&fixtures::workspace(&ws))
        .await
        .expect("seed the workspace");
    ws
}

/// Call `method` through the router, as the daemon.
async fn call(api: &Services, method: &str, params: Value) -> Value {
    let msg = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }).to_string();
    let reply = with_caller(Caller::Daemon, handle_message(api, &msg))
        .await
        .expect("a reply");
    serde_json::from_str(&reply).expect("a JSON reply")
}

/// [`call`] inside a request-write scope, with what the scope logged.
async fn scoped_call(api: &Services, method: &str, params: Value) -> (Value, ScopeCounts) {
    let log = ScopeLog::default();
    let reply = scope(log.clone(), call(api, method, params)).await;
    (reply, log.counts())
}

#[track_caller]
fn result(reply: &Value) -> &Value {
    assert!(reply.get("error").is_none(), "{reply}");
    &reply["result"]
}

/// The types of the durable events of `ws`, in seq order.
async fn event_types(store: &Store, ws: &WorkspaceId) -> Vec<String> {
    store
        .events_after(0, -1)
        .await
        .expect("read the event log")
        .into_iter()
        .map(|(event, _)| serde_json::to_value(event).unwrap())
        .filter(|event| event["workspaceId"] == ws.as_str())
        .map(|event| event["type"].as_str().unwrap_or_default().to_owned())
        .collect()
}

/// A top-level session of `ws` whose last message (from the assistant) its
/// user has not seen: `workspace.markSeen` advances its marker.
async fn seed_unseen_session(store: &Store, ws: &WorkspaceId) -> AgentId {
    let agent = AgentId::from(format!("agent-{}", uuid::Uuid::new_v4().simple()).as_str());
    store
        .insert_agent_session(&fixtures::session(&agent, ws))
        .await
        .expect("seed the session");
    for role in ["user", "assistant"] {
        store
            .append_agent_message(&agent, role, &json!("hi"), &intent_core::now_iso())
            .await
            .expect("seed a message");
    }
    agent
}

/// What one request-safe method's fixture checks after its scoped call.
enum Effect {
    /// The workspace's title is now this.
    Title(&'static str),
    /// `workspace.getAutoCommit` reports this workspace override.
    AutoCommit(bool),
    /// The workspace's attention is `none`.
    AttentionCleared,
    /// The reply has this value at this JSON pointer.
    Reply(&'static str, Value),
    /// The note exists.
    NoteExists(NoteId),
    /// The note is gone.
    NoteGone(NoteId),
    /// The note's content contains this text.
    NoteContains(NoteId, &'static str),
    /// The note's title is this.
    NoteTitle(NoteId, &'static str),
    /// The task note's status is this (its wire name).
    TaskStatus(NoteId, &'static str),
    /// The task note depends on that note.
    DependsOn(NoteId, NoteId),
    /// Whether the agent is among the task note's assignees.
    Assigned(NoteId, AgentId, bool),
    /// The note has this many comments, the first with this status.
    Comments(NoteId, usize, Option<CommentStatus>),
    /// The workspace has this many task-agent links.
    Links(usize),
}

/// The fixture of each request-safe method: its setup (outside the scope),
/// its params, the event types its call must add, and its effect. A
/// request-safe method without one fails the test.
struct Fixture {
    params: Value,
    events: &'static [&'static str],
    effect: Effect,
}

/// A note of `ws` made through the router (outside the scope).
async fn seed_note(api: &Services, ws: &WorkspaceId, title: &str, content: &str) -> NoteId {
    let created = call(
        api,
        "note.create",
        json!({ "workspaceId": ws, "title": title, "content": content }),
    )
    .await;
    NoteId::from(
        result(&created)["note"]["id"]
            .as_str()
            .expect("the new note's id"),
    )
}

/// A task note of `ws` (outside the scope).
async fn seed_task(api: &Services, ws: &WorkspaceId, title: &str) -> NoteId {
    let note = seed_note(api, ws, title, "Task body").await;
    result(
        &call(
            api,
            "task.markAsTask",
            json!({ "workspaceId": ws, "noteId": note, "status": "not_started" }),
        )
        .await,
    );
    note
}

/// An idle agent session of `ws` with a well-formed id.
async fn seed_agent(store: &Store, ws: &WorkspaceId) -> AgentId {
    let agent = AgentId::from(format!("agent-{}", uuid::Uuid::new_v4()).as_str());
    store
        .insert_agent_session(&fixtures::session(&agent, ws))
        .await
        .expect("seed the agent");
    agent
}

/// A root comment on a note of `ws` (outside the scope): the note and the
/// comment's id.
async fn seed_comment(api: &Services, ws: &WorkspaceId) -> (NoteId, String) {
    let note = seed_note(api, ws, "Commented", "an anchor target text here").await;
    let added = call(
        api,
        "comment.add",
        json!({
            "workspaceId": ws,
            "noteId": note,
            "searchContext": "anchor target text",
            "commentTarget": "target",
            "comment": "root",
        }),
    )
    .await;
    let id = result(&added)["commentId"]
        .as_str()
        .expect("the comment id")
        .to_owned();
    (note, id)
}

const CHECKLIST: &str = "Steps\n\n- [ ] first step\n- [ ] second step";

/// Fixtures for a risky branch of a request-safe method the method's own
/// fixture does not take, as `method#variant`.
const VARIANTS: &[&str] = &[
    // A checklist line linked to a task note: redirected to the task's
    // status, which then materializes the linked checkboxes.
    "task.updateStatus#linked",
    "task.update#linked",
    // A task note: ready-set recompute, dependents, displayStatus.
    "note.delete#task",
    // A content write holding a task block: auto-converted.
    "note.setContent#blocks",
];

/// A note of `ws` whose checklist line links the new task note `task`.
async fn seed_linked_checklist(api: &Services, ws: &WorkspaceId) -> (NoteId, NoteId) {
    let task = seed_task(api, ws, "Linked task").await;
    let parent = seed_note(
        api,
        ws,
        "Parent",
        &format!("Steps\n\n- [ ] [Linked task](intent://local/task/{task})"),
    )
    .await;
    (parent, task)
}

#[expect(clippy::too_many_lines, reason = "one arm per request-safe method")]
async fn fixture(method: &str, api: &Services, store: &Store, ws: &WorkspaceId) -> Fixture {
    match method {
        "workspace.update" => Fixture {
            params: json!({
                "workspaceId": ws,
                "title": "Renamed",
                "tags": ["scoped"],
                "statusMessage": "request write",
                "label": "R1",
                "autoArchiveDisabled": true,
                "statusImageAssetId": null,
                "attention": "review_required",
            }),
            events: &["workspace:updated"],
            effect: Effect::Title("Renamed"),
        },
        "workspace.setAutoCommit" => Fixture {
            params: json!({ "workspaceId": ws, "enabled": false }),
            events: &["workspace:updated"],
            effect: Effect::AutoCommit(false),
        },
        "workspace.markSeen" => {
            // An unseen session (its marker advances) and the stored flag.
            seed_unseen_session(store, ws).await;
            result(
                &call(
                    api,
                    "workspace.update",
                    json!({ "workspaceId": ws, "attention": "unread" }),
                )
                .await,
            );
            Fixture {
                params: json!({ "workspaceId": ws }),
                events: &["agent:updated", "workspace:attention-changed"],
                effect: Effect::AttentionCleared,
            }
        }
        "workspace.dismissAttention" => {
            result(
                &call(
                    api,
                    "workspace.update",
                    json!({ "workspaceId": ws, "attention": "review_required" }),
                )
                .await,
            );
            Fixture {
                params: json!({ "workspaceId": ws }),
                events: &["workspace:attention-changed"],
                effect: Effect::AttentionCleared,
            }
        }
        // The seeded workspace has no spec yet: the first list seeds it.
        "note.list" => Fixture {
            params: json!({ "workspaceId": ws }),
            events: &["note:created"],
            effect: Effect::NoteExists(NoteId::from("spec")),
        },
        "note.create" => Fixture {
            params: json!({
                "workspaceId": ws, "title": "Scoped", "content": "made in scope",
                "idempotencyKey": "scoped-create",
            }),
            events: &["note:created"],
            effect: Effect::Reply("/note/title", json!("Scoped")),
        },
        "note.update" => {
            let note = seed_note(api, ws, "Plain", "old body").await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": note, "title": "Retitled", "content": "new body",
                }),
                events: &["note:updated"],
                effect: Effect::NoteContains(note, "new body"),
            }
        }
        "note.add" => {
            let note = seed_note(api, ws, "Plain", "old body").await;
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note, "content": "added line" }),
                events: &["note:updated"],
                effect: Effect::NoteContains(note, "added line"),
            }
        }
        "note.edit" => {
            let note = seed_note(api, ws, "Plain", "alpha beta").await;
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note, "old": "beta", "new": "gamma" }),
                events: &["note:updated"],
                effect: Effect::NoteContains(note, "alpha gamma"),
            }
        }
        "note.editLines" => {
            let note = seed_note(api, ws, "Plain", "one\ntwo\nthree").await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": note, "start": 2, "end": 2, "content": "TWO",
                }),
                events: &["note:updated"],
                effect: Effect::NoteContains(note, "one\nTWO\nthree"),
            }
        }
        "note.setContent" => {
            let note = seed_note(api, ws, "Plain", "old body").await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": note, "content": "replaced body",
                    "confirmReplacement": true,
                }),
                events: &["note:updated"],
                effect: Effect::NoteContains(note, "replaced body"),
            }
        }
        "note.updateMetadata" => {
            let note = seed_note(api, ws, "Plain", "body").await;
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note, "title": "Meta", "tags": ["m"] }),
                events: &["note:updated"],
                effect: Effect::NoteTitle(note, "Meta"),
            }
        }
        "note.delete" => {
            let note = seed_note(api, ws, "Doomed", "body").await;
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note }),
                events: &["note:deleted"],
                effect: Effect::NoteGone(note),
            }
        }
        "note.delete#task" => {
            let note = seed_task(api, ws, "Doomed task").await;
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note }),
                events: &["note:deleted"],
                effect: Effect::NoteGone(note),
            }
        }
        "note.setContent#blocks" => {
            let note = seed_note(api, ws, "Plan", "old body").await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": note,
                    "content": "Plan\n\n@@@task\n# Block task\nDo the block.\n@@@",
                    "confirmReplacement": true,
                }),
                events: &["note:updated", "note:created"],
                effect: Effect::NoteContains(note, "intent://local/task/"),
            }
        }
        "note.restoreVersion" => {
            let note = seed_note(api, ws, "Versioned", "first body").await;
            let versions = call(
                api,
                "note.listVersions",
                json!({ "workspaceId": ws, "noteId": note }),
            )
            .await;
            let first = result(&versions)
                .as_array()
                .and_then(|v| v.iter().filter_map(|v| v["v"].as_i64()).min())
                .expect("the first version");
            result(
                &call(
                    api,
                    "note.setContent",
                    json!({
                        "workspaceId": ws, "noteId": note, "content": "second body",
                        "confirmReplacement": true,
                    }),
                )
                .await,
            );
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note, "v": first }),
                events: &["note:updated"],
                effect: Effect::NoteContains(note, "first body"),
            }
        }
        "note.lineAttribution.computeNow" => {
            let note = seed_note(api, ws, "Attributed", "one\ntwo").await;
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note }),
                events: &[],
                effect: Effect::Reply("/ok", json!(true)),
            }
        }
        "task.markAsTask" => {
            let note = seed_note(api, ws, "To be a task", "body").await;
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note, "status": "not_started" }),
                events: &["note:updated"],
                effect: Effect::TaskStatus(note, "not_started"),
            }
        }
        "task.updateNoteStatus" => {
            let note = seed_task(api, ws, "Task").await;
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note, "status": "in_progress" }),
                events: &["task:status-changed"],
                effect: Effect::TaskStatus(note, "in_progress"),
            }
        }
        "task.updateStatus" => {
            let note = seed_note(api, ws, "Checklist", CHECKLIST).await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": note, "taskText": "first step",
                    "status": "done",
                }),
                events: &["note:updated"],
                effect: Effect::NoteContains(note, "- [x] first step"),
            }
        }
        "task.updateStatus#linked" => {
            let (parent, task) = seed_linked_checklist(api, ws).await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": parent, "taskText": "Linked task",
                    "status": "done",
                }),
                events: &["task:status-changed", "note:updated"],
                effect: Effect::TaskStatus(task, "complete"),
            }
        }
        "task.update#linked" => {
            let (parent, task) = seed_linked_checklist(api, ws).await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": parent, "line": 3, "status": "done",
                }),
                events: &["task:status-changed", "note:updated"],
                effect: Effect::TaskStatus(task, "complete"),
            }
        }
        "task.assignAgent" => {
            let note = seed_task(api, ws, "Task").await;
            let agent = seed_agent(store, ws).await;
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note, "agentId": agent }),
                events: &["note:updated", "task:status-changed"],
                effect: Effect::Assigned(note, agent, true),
            }
        }
        "task.update" => {
            let note = seed_note(api, ws, "Checklist", CHECKLIST).await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": note, "line": 4, "text": "renamed step",
                }),
                events: &["note:updated"],
                effect: Effect::NoteContains(note, "- [ ] renamed step"),
            }
        }
        "task.setRelations" => {
            let dependent = seed_task(api, ws, "Dependent").await;
            let prerequisite = seed_task(api, ws, "Prerequisite").await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": dependent, "dependsOn": [prerequisite],
                }),
                events: &["note:updated"],
                effect: Effect::DependsOn(dependent, prerequisite),
            }
        }
        "task.convertBlocks" => {
            // Written straight to the store: every service content write
            // converts the blocks itself.
            let note = seed_note(api, ws, "Blocks", "Plan").await;
            let lock = store.lock_note_content(ws, &note).await;
            let mut row = store.get_note(ws, &note).await.expect("the note");
            row.content = "Plan\n\n@@@task\n# Block task\nDo the block.\n@@@".to_owned();
            store
                .update_note(&lock, &row)
                .await
                .expect("unconverted blocks");
            drop(lock);
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note }),
                events: &["note:created", "note:updated"],
                effect: Effect::Reply("/convertedCount", json!(1)),
            }
        }
        "task.createPrerequisite" => {
            let dependent = seed_task(api, ws, "Dependent").await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "dependentNoteId": dependent, "title": "Prerequisite",
                }),
                events: &["note:created"],
                effect: Effect::Reply("/ok", json!(true)),
            }
        }
        "task.removeAgentFromAllTasks" => {
            let note = seed_task(api, ws, "Task").await;
            let agent = seed_agent(store, ws).await;
            result(
                &call(
                    api,
                    "task.assignAgent",
                    json!({ "workspaceId": ws, "noteId": note, "agentId": agent }),
                )
                .await,
            );
            Fixture {
                params: json!({ "workspaceId": ws, "agentId": agent }),
                // It strips the assignee without an event.
                events: &[],
                effect: Effect::Assigned(note, agent, false),
            }
        }
        "task.linkAgent" => {
            let note = seed_note(api, ws, "Checklist", CHECKLIST).await;
            let agent = seed_agent(store, ws).await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": note, "taskText": "first step", "agentId": agent,
                }),
                events: &["task:agent-linked"],
                effect: Effect::Links(1),
            }
        }
        "task.unlinkAgent" => {
            let note = seed_note(api, ws, "Checklist", CHECKLIST).await;
            let agent = seed_agent(store, ws).await;
            result(
                &call(
                    api,
                    "task.linkAgent",
                    json!({
                        "workspaceId": ws, "noteId": note, "taskText": "first step",
                        "agentId": agent,
                    }),
                )
                .await,
            );
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note, "taskKey": "first step" }),
                events: &["task:agent-unlinked"],
                effect: Effect::Links(0),
            }
        }
        "comment.add" => {
            let note = seed_note(api, ws, "Commented", "an anchor target text here").await;
            Fixture {
                params: json!({
                    "workspaceId": ws,
                    "noteId": note,
                    "searchContext": "anchor target text",
                    "commentTarget": "target",
                    "comment": "root",
                    "idempotencyKey": "scoped-comment",
                }),
                events: &["comment:added"],
                effect: Effect::Comments(note, 1, Some(CommentStatus::Open)),
            }
        }
        "comment.respond" => {
            let (note, comment) = seed_comment(api, ws).await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": note, "commentId": comment, "comment": "reply",
                }),
                events: &["comment:added"],
                effect: Effect::Comments(note, 2, None),
            }
        }
        "comment.delete" => {
            let (note, comment) = seed_comment(api, ws).await;
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note, "commentId": comment }),
                events: &["comment:deleted"],
                effect: Effect::Comments(note, 0, None),
            }
        }
        "comment.resolveThread" => {
            let (note, comment) = seed_comment(api, ws).await;
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": note, "commentId": comment }),
                events: &["comment:resolved"],
                effect: Effect::Comments(note, 1, Some(CommentStatus::Resolved)),
            }
        }
        "primitive.addReference" => {
            let note = seed_note(api, ws, "Primitives", "body").await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": note, "semanticId": "src/lib.rs#symbol:Scoped",
                    "description": "a reference",
                }),
                events: &["note:updated"],
                effect: Effect::NoteContains(note, "src/lib.rs#symbol:Scoped"),
            }
        }
        "primitive.addCli" => {
            let note = seed_note(api, ws, "Primitives", "body").await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": note, "command": "echo scoped",
                    "description": "a command",
                }),
                events: &["note:updated"],
                effect: Effect::NoteContains(note, "echo scoped"),
            }
        }
        "primitive.addPatch" => {
            let note = seed_note(api, ws, "Primitives", "body").await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": note, "filePath": "scoped.txt",
                    "diff": "--- a/scoped.txt\n+++ b/scoped.txt\n@@ -1 +1 @@\n-a\n+b\n",
                    "description": "a patch",
                }),
                events: &["note:updated"],
                effect: Effect::NoteContains(note, "scoped.txt"),
            }
        }
        "primitive.addAgentAction" => {
            let note = seed_note(api, ws, "Primitives", "body").await;
            let agent = seed_agent(store, ws).await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "noteId": note, "agentId": agent,
                    "goal": "scoped goal", "description": "an action",
                }),
                events: &["note:updated"],
                effect: Effect::NoteContains(note, "scoped goal"),
            }
        }
        other => panic!(
            "{other} is RequestSafe but has no fixture in request_write_scope.rs: add one (setup, \
             params, events, effect) before labelling it"
        ),
    }
}

/// Check a fixture's effect after its call; `Err` says what is wrong.
async fn check_effect(
    effect: Effect,
    reply: &Value,
    api: &Services,
    store: &Store,
    ws: &WorkspaceId,
) -> Result<(), String> {
    let note = |id: NoteId| {
        let store = store.clone();
        let ws = ws.clone();
        async move { store.get_note(&ws, &id).await }
    };
    let ensure = |ok: bool, what: String| if ok { Ok(()) } else { Err(what) };
    match effect {
        Effect::Title(title) => {
            let row = store.get_workspace(ws).await.expect("reload");
            ensure(row.title == title, format!("title {:?}", row.title))
        }
        Effect::AutoCommit(enabled) => {
            let read = call(api, "workspace.getAutoCommit", json!({ "workspaceId": ws })).await;
            let got = &result(&read)["autoCommit"];
            ensure(
                *got == json!({ "enabled": enabled, "source": "workspace" }),
                format!("autoCommit {got}"),
            )
        }
        Effect::AttentionCleared => {
            let row = store.get_workspace(ws).await.expect("reload");
            ensure(
                row.attention == intent_core::WorkspaceAttention::None,
                format!("attention {:?}", row.attention),
            )
        }
        Effect::Reply(pointer, want) => {
            let got = &reply["result"]
                .pointer(pointer)
                .cloned()
                .unwrap_or_default();
            ensure(*got == want, format!("reply {pointer} = {got}"))
        }
        Effect::NoteExists(id) => ensure(note(id).await.is_ok(), "no note".into()),
        Effect::NoteGone(id) => ensure(note(id).await.is_err(), "the note is still there".into()),
        Effect::NoteContains(id, text) => {
            let content = note(id).await.map(|n| n.content).unwrap_or_default();
            ensure(content.contains(text), format!("content {content:?}"))
        }
        Effect::NoteTitle(id, title) => {
            let got = note(id).await.map(|n| n.title).unwrap_or_default();
            ensure(got == title, format!("title {got:?}"))
        }
        Effect::TaskStatus(id, status) => {
            let task = note(id).await.ok().and_then(|n| n.metadata.task);
            let got = task.map(|t| serde_json::to_value(t.status).unwrap());
            ensure(got == Some(json!(status)), format!("task status {got:?}"))
        }
        Effect::DependsOn(id, on) => {
            let task = note(id).await.ok().and_then(|n| n.metadata.task);
            let deps = task.map(|t| t.depends_on).unwrap_or_default();
            ensure(deps.contains(&on), format!("dependsOn {deps:?}"))
        }
        Effect::Assigned(id, agent, want) => {
            let task = note(id).await.ok().and_then(|n| n.metadata.task);
            let assigned = task.map(|t| t.assigned_agent_ids).unwrap_or_default();
            ensure(
                assigned.contains(&agent) == want,
                format!("assignees {assigned:?}"),
            )
        }
        Effect::Comments(id, count, status) => {
            let comments = store
                .list_comments_in_workspace(ws, &id)
                .await
                .expect("list comments");
            let first = comments.first().map(|c| c.status.clone());
            ensure(
                comments.len() == count && (status.is_none() || first == status),
                format!("{} comments, first {first:?}", comments.len()),
            )
        }
        Effect::Links(count) => {
            let links = store.list_task_agent_links(ws).await.expect("list links");
            ensure(links.len() == count, format!("{} links", links.len()))
        }
    }
}

/// Every request-safe method, run through the router inside the scope on an
/// owner store, succeeds and has its effect; it opens at least one write
/// (as a request write), reaches no owner-only store work, touches no
/// process-local gate and spawns no daemon task; and its events reach the
/// durable log. Every method runs; the failure lists all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn request_safe_methods_touch_only_shared_gates() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("request-safe");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let api = services(&store);

    let methods: Vec<_> = request_role::methods_labelled(RequestLabel::RequestSafe).collect();
    // The workspace.update fixture runs every request-safe field.
    let update = fixture("workspace.update", &api, &store, &WorkspaceId::new()).await;
    let mut fields: Vec<&str> = update
        .params
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .filter(|field| *field != "workspaceId")
        .collect();
    fields.sort_unstable();
    let mut safe = request_role::REQUEST_SAFE_UPDATE_FIELDS.to_vec();
    safe.sort_unstable();
    assert_eq!(
        fields, safe,
        "the workspace.update fixture covers every request-safe field"
    );
    assert!(!methods.is_empty());
    let mut failures = Vec::new();
    for name in methods.into_iter().chain(VARIANTS.iter().copied()) {
        let method = name.split_once('#').map_or(name, |(method, _)| method);
        assert_eq!(
            request_role::label(method),
            Some(RequestLabel::RequestSafe),
            "{name}: a variant of a request-safe method"
        );
        let ws = seed_workspace(&store).await;
        // A top-level session, as in every real workspace: the displayStatus
        // derivation reads agent attention only when there is one.
        seed_agent(&store, &ws).await;
        let fixture = fixture(name, &api, &store, &ws).await;
        assert!(
            request_role::request_safe_call(method, fixture.params.as_object().unwrap()),
            "{method}: the fixture's shape dispatches as the owner"
        );
        let before = event_types(&store, &ws).await;

        let (reply, counts) = scoped_call(&api, method, fixture.params).await;
        let method = name;
        let mut problems = Vec::new();
        if reply.get("error").is_some() {
            problems.push(format!("error reply {reply}"));
        }
        if !counts.owner_writes.is_empty() {
            problems.push("reached owner-only store work".to_owned());
        }
        if !counts.owner_local.is_empty() {
            problems.push("reached a process-local gate (or spawned a daemon task)".to_owned());
        }
        // Owner-local state it still hands work to must be on the accepted
        // list, which says what stage D needs instead.
        for gate in &counts.accepted {
            if !ACCEPTED_OWNER_LOCAL.iter().any(|(name, _)| name == gate) {
                problems.push(format!("{gate} is not accepted"));
            }
        }
        if counts.writes_opened == 0 {
            problems.push("opened no write, so the fixture proves nothing".to_owned());
        }
        let after = event_types(&store, &ws).await;
        let added = &after[before.len()..];
        for expected in fixture.events {
            if !added.iter().any(|seen| seen == expected) {
                problems.push(format!("no {expected} event in {added:?}"));
            }
        }
        if let Err(effect) = check_effect(fixture.effect, &reply, &api, &store, &ws).await {
            problems.push(format!("effect: {effect}"));
        }
        if !problems.is_empty() {
            failures.push(format!("{method}: {}; {counts:?}", problems.join("; ")));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Concurrent first `note.list` calls on a workspace without a spec, each
/// in the scope as a separate process would run them, all succeed and seed
/// one spec: the seed is an insert-if-absent, so a loser writes and
/// announces nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_first_note_lists_seed_one_spec() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("spec-seed");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let api = services(&store);
    let ws = seed_workspace(&store).await;

    let lists = (0..8).map(|_| scoped_call(&api, "note.list", json!({ "workspaceId": ws })));
    for (reply, counts) in futures_util::future::join_all(lists).await {
        let notes = result(&reply)["notes"].as_array().expect("notes").clone();
        assert!(
            notes.iter().any(|n| n["id"] == "spec"),
            "every list sees the spec: {reply}"
        );
        assert!(counts.owner_local.is_empty(), "{counts:?}");
    }
    let created = event_types(&store, &ws)
        .await
        .into_iter()
        .filter(|t| t == "note:created")
        .count();
    assert_eq!(created, 1, "one seed announced");
    let versions = store
        .list_note_versions(&ws, &NoteId::from("spec"))
        .await
        .expect("spec versions");
    assert_eq!(versions.len(), 1, "one seed written");
}

/// A sample of read-only methods opens no write inside the scope.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sampled_read_only_methods_open_no_write() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("read-only");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let api = services(&store);
    let ws = seed_workspace(&store).await;
    seed_unseen_session(&store, &ws).await;

    let mut wrote = Vec::new();
    for method in [
        "workspace.get",
        "workspace.list",
        "workspace.getAutoCommit",
        "workspace.getContext",
        "workspace.getUiContext",
        "workspace.members.list",
        "workspace.getSetupScript",
        "task.list",
        "comment.list",
        "discussion.list",
        "hook.list",
        "prMonitor.list",
        "settings.list",
        "agent.list",
    ] {
        assert_eq!(
            request_role::label(method),
            Some(RequestLabel::ReadOnly),
            "{method}"
        );
        let (_reply, counts) = scoped_call(&api, method, json!({ "workspaceId": ws })).await;
        if counts.writes_opened > 0 || !counts.owner_writes.is_empty() {
            wrote.push((method, counts));
        }
    }
    assert!(
        wrote.is_empty(),
        "these ReadOnly methods wrote; label them OwnerOnly: {wrote:?}"
    );
}

/// Wait until `tenant`'s lease has expired by the database clock.
async fn wait_for_expiry(pool: &PgPool, tenant: &str) {
    tokio::time::timeout(test_timeout(Duration::from_secs(30)), async {
        loop {
            let expired: bool = sqlx::query_scalar(
                "SELECT expires_at <= clock_timestamp() FROM lease \
                 WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
            )
            .bind(tenant)
            .fetch_one(pool)
            .await
            .expect("read lease expiry");
            if expired {
                return;
            }
            // timing-guard: poll interval while waiting for the lease to expire by the database clock
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the lease expires");
}

/// Process 1 serves `workspace.setAutoCommit` inside the scope and is held
/// right after the scope opens; process 2 takes the tenant over; on
/// release, process 1's write is refused with `NotOwner` and the row is
/// unchanged. This proves the scope does not loosen the claim fence: the
/// request fence still compares the owner in a process that holds a claim
/// (an unscoped owner write is refused the same way). The scope-to-request
/// mapping itself is `write_role.rs`'s `request_scope_refuses_owner_only_writes`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scoped_request_write_is_refused_after_a_takeover() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("scope-takeover");
    let (store_1, _lease_1) = open_owned(&pool, &tenant, "process-1", SHORT_TTL).await;
    let ws = seed_workspace(&store_1).await;
    let api_1 = services(&store_1);
    let before = result(
        &call(
            &api_1,
            "workspace.getAutoCommit",
            json!({ "workspaceId": ws }),
        )
        .await,
    )
    .clone();

    let park = PausePoint::new("scoped setAutoCommit");
    let log = ScopeLog::default();
    let mut write = tokio::spawn({
        let (park, ws) = (park.clone(), ws.clone());
        scope(log.clone(), async move {
            park.pause().await;
            call(
                &api_1,
                "workspace.setAutoCommit",
                json!({ "workspaceId": ws, "enabled": false }),
            )
            .await
        })
    });
    assert!(park.reached(&mut write).await.is_none());

    wait_for_expiry(&pool, &tenant).await;
    let (store_2, _lease_2) = open_owned(&pool, &tenant, "process-2", LONG_TTL).await;
    park.release();
    let reply = write.await.expect("the write task");

    assert_eq!(
        reply["error"]["code"],
        json!(-32603),
        "refused as NotOwner (an internal-class domain error): {reply}"
    );
    let fence = store_1.tenant_fence().expect("process 1's claim");
    assert!(
        fence.is_fenced(),
        "the refused write fired process 1's fence"
    );
    let counts = log.counts();
    assert!(counts.writes_opened >= 1, "{counts:?}");
    assert!(counts.owner_writes.is_empty(), "{counts:?}");

    let api_2 = services(&store_2);
    let after = result(
        &call(
            &api_2,
            "workspace.getAutoCommit",
            json!({ "workspaceId": ws }),
        )
        .await,
    )
    .clone();
    assert_eq!(after, before, "the row is unchanged");
    assert!(
        !event_types(&store_2, &ws)
            .await
            .iter()
            .any(|t| t == "workspace:updated"),
        "no delta for the refused write"
    );
}
