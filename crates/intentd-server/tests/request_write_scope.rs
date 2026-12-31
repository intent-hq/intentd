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

use std::sync::Arc;
use std::time::Duration;

use intent_core::request_scope::{scope, ScopeCounts, ScopeLog, ACCEPTED_OWNER_LOCAL};
use intent_core::{
    with_caller, AgentId, Caller, CommentStatus, HostRole, NoteId, Principal, PrincipalId,
    WorkspaceId, WorkspaceInvite, WorkspaceRole,
};
use intent_services::feature_api::EventBus;
use intent_services::test_support::fixtures;
use intent_services::{Services, SettingOrigin, SettingsRegistry};
use intent_store::postgres::{self, PgPool, PostgresOptions, SecretKeyring, TenantId, TenantLease};
use intent_store::{OrchestratorOnly, Store};
use intent_transport::request_role::{self, RequestLabel};
use intent_transport::router::handle_message;
use intentd_server::secrets::TenantSecrets;
use intentd_server::settings::TenantSettings;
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

/// The tenant secrets' keyring (every process of a test shares it).
fn keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x44; 32]).unwrap())
}

/// `store`'s tenant settings document, loaded into a fresh registry.
fn settings_registry(store: &Store) -> SettingsRegistry {
    SettingsRegistry::load_from_store(Arc::new(TenantSettings::new(store).unwrap()))
        .expect("load the tenant settings")
}

/// `store`'s tenant secret rows.
fn tenant_secrets(store: &Store) -> TenantSecrets {
    TenantSecrets::new(store, keyring()).unwrap()
}

/// A process's `Services` over `store`, wired as the orchestrator wires a
/// tenant's: its own durable event bus, the tenant's Postgres settings
/// document (its own registry) and the tenant's secret rows.
fn services(store: &Store) -> Services {
    Services::new_isolated(store.clone())
        .with_event_bus(EventBus::new(store.clone()))
        .with_settings_registry(Arc::new(settings_registry(store)))
        .with_secret_store(Arc::new(tenant_secrets(store)))
        .with_orchestrator_mode(true)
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
    call_as(api, Caller::Daemon, method, params).await
}

/// Call `method` through the router, as `caller`.
async fn call_as(api: &Services, caller: Caller, method: &str, params: Value) -> Value {
    let msg = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }).to_string();
    let reply = with_caller(caller, handle_message(api, &msg))
        .await
        .expect("a reply");
    serde_json::from_str(&reply).expect("a JSON reply")
}

/// [`call`] inside a request-write scope, with what the scope logged.
async fn scoped_call(api: &Services, method: &str, params: Value) -> (Value, ScopeCounts) {
    scoped_call_as(api, Caller::Daemon, method, params).await
}

/// [`call_as`] inside a request-write scope, with what the scope logged.
async fn scoped_call_as(
    api: &Services,
    caller: Caller,
    method: &str,
    params: Value,
) -> (Value, ScopeCounts) {
    let log = ScopeLog::default();
    let reply = scope(log.clone(), call_as(api, caller, method, params)).await;
    (reply, log.counts())
}

#[track_caller]
fn result(reply: &Value) -> &Value {
    assert!(reply.get("error").is_none(), "{reply}");
    &reply["result"]
}

/// The types of the durable events of `ws` and of the daemon-global ones
/// (no workspace), in seq order.
async fn event_types(store: &Store, ws: &WorkspaceId) -> Vec<String> {
    store
        .events_after(0, -1)
        .await
        .expect("read the event log")
        .into_iter()
        .map(|(event, _)| serde_json::to_value(event).unwrap())
        .filter(|event| event["workspaceId"] == ws.as_str() || event["workspaceId"] == "")
        .map(|event| event["type"].as_str().unwrap_or_default().to_owned())
        .collect()
}

/// Home `ws` on a machine, as every orchestrator workspace is: replies
/// that attach the workspace's home then read its setup status.
async fn seed_home(store: &Store, ws: &WorkspaceId) {
    store
        .set_workspace_home(
            ws,
            &intent_core::WorkspaceHome {
                home_id: intent_core::HomeId::from(
                    format!("home-{}", uuid::Uuid::new_v4().simple()).as_str(),
                ),
                node_id: Some("machine-1".into()),
                cloud_machine_id: None,
                name: "machine".into(),
                state: intent_core::HomeState::Attached,
                since: intent_core::now_iso(),
                last_backup_at: None,
                backup_warning: false,
                setup: None,
            },
        )
        .await
        .expect("home the workspace");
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
    /// The note's `parent_id` is this.
    NoteParent(NoteId, Option<NoteId>),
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
    /// The workspace's context items have these ids, in order.
    Context(&'static [&'static str]),
    /// The workspace's UI context is this.
    UiContext(Value),
    /// The principal's role on the workspace (`None`: not a member).
    Member(PrincipalId, Option<WorkspaceRole>),
    /// The invite is revoked.
    InviteRevoked(String),
    /// The discussion's name is this.
    DiscussionName(String, &'static str),
    /// The discussion is deleted.
    DiscussionGone(String),
    /// The host invite is revoked.
    HostInviteRevoked(String),
    /// The agent's seen marker is this message.
    SeenMarker(AgentId, String),
    /// The app's storage holds this value under this key (`None`: no row).
    AppStorage(&'static str, &'static str, Option<Value>),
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

/// A guest principal of the host (not the primary), with an active
/// credential when `credentialed`.
async fn seed_principal(store: &Store, credentialed: bool) -> PrincipalId {
    let principal = Principal {
        id: PrincipalId::new(),
        identity: None,
        github_user_id: None,
        login: Some("guest".into()),
        display_name: Some("Guest".into()),
        avatar_url: None,
        is_primary: false,
        created_at: intent_core::now_iso(),
        updated_at: intent_core::now_iso(),
    };
    store
        .upsert_principal(&principal)
        .await
        .expect("seed the principal");
    if credentialed {
        store
            .insert_principal_credential(&principal.id, &uuid::Uuid::new_v4().simple().to_string())
            .await
            .expect("seed a credential");
    }
    principal.id
}

/// A credentialed guest seated on `ws` as a collaborator.
async fn seed_collaborator(store: &Store, ws: &WorkspaceId) -> PrincipalId {
    let principal = seed_principal(store, true).await;
    store
        .add_workspace_member(ws, &principal, WorkspaceRole::Collaborator)
        .await
        .expect("seat the collaborator");
    principal
}

/// An open, unpinned invite link to `ws` minted by the primary.
async fn seed_invite(store: &Store, ws: &WorkspaceId) -> String {
    let primary = store.get_primary_principal().await.expect("primary").id;
    let invite = WorkspaceInvite {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: ws.clone(),
        secret_hash: uuid::Uuid::new_v4().simple().to_string(),
        secret: None,
        created_by_principal_id: primary,
        pin_identity: None,
        pin_github_user_id: None,
        pin_login: None,
        created_at: intent_core::now_iso(),
        expires_at: "2999-01-01T00:00:00.000Z".into(),
        redeemed_at: None,
        redeemed_by_principal_id: None,
        revoked_at: None,
        redemption_count: 0,
    };
    store
        .insert_workspace_invite(&invite)
        .await
        .expect("seed the invite");
    invite.id
}

/// An open host invite minted by the primary.
async fn seed_host_invite(store: &Store) -> String {
    let primary = store.get_primary_principal().await.expect("primary").id;
    let invite = intent_core::HostInvite::new(
        uuid::Uuid::new_v4().to_string(),
        primary,
        intent_core::PrincipalIdentity::github(
            i64::try_from(uuid::Uuid::new_v4().as_u128() % 1_000_000_000).unwrap(),
        ),
        "invitee".into(),
        uuid::Uuid::new_v4().simple().to_string(),
        None,
    )
    .expect("a host invite");
    store
        .insert_host_invite(&invite)
        .await
        .expect("seed the host invite");
    invite.id
}

/// The app the app storage fixtures run as, one per method.
#[track_caller]
fn fixture_app(method: &str) -> &'static str {
    match method {
        "app.storage.set" => "scoped-set-app",
        "app.storage.delete" => "scoped-delete-app",
        other => panic!("{other} has no fixture app"),
    }
}

/// Install `app_id` from a bundle in a workspace checkout and approve it
/// (outside the scope), as the app library does.
async fn seed_app(api: &Services, store: &Store, app_id: &str) {
    let checkout = tempfile::tempdir().expect("a checkout");
    let bundle = checkout.path().join("bundle");
    std::fs::create_dir_all(&bundle).unwrap();
    let manifest = json!({
        "manifestVersion": 1,
        "id": app_id,
        "name": format!("App {app_id}"),
        "version": "1.0.0",
        "permissions": { "level": 1, "features": [] },
    });
    std::fs::write(bundle.join("intent-app.json"), manifest.to_string()).unwrap();
    std::fs::write(bundle.join("index.html"), "<h1>app</h1>").unwrap();
    let ws = WorkspaceId::new();
    let mut row = fixtures::workspace(&ws);
    row.worktree_path = Some(checkout.path().to_string_lossy().into_owned());
    store
        .insert_workspace(&row)
        .await
        .expect("seed the checkout workspace");
    let seed_api = api.clone().with_orchestrator_allow_head_execution(true);
    let installed = call(
        &seed_api,
        "app.install",
        json!({ "workspaceId": ws, "path": "bundle", "replace": true }),
    )
    .await;
    let hash = result(&installed)["app"]["bundleHash"]
        .as_str()
        .expect("the bundle hash")
        .to_owned();
    result(
        &call(
            api,
            "app.approve",
            json!({ "appId": app_id, "bundleHash": hash, "level": 1, "features": [] }),
        )
        .await,
    );
}

/// Open a session of `app_id` and attach to it, as the app host does: the
/// app principal caller (the session lives while `api` does).
async fn app_caller(api: &Services, app_id: &str) -> Caller {
    use intent_core::WorkspaceApi as _;
    let opened = call(api, "app.session.open", json!({ "appId": app_id })).await;
    let token = result(&opened)["token"]
        .as_str()
        .expect("the session token")
        .to_owned();
    let attached = with_caller(app_host(), api.app_session_attach(token))
        .await
        .expect("attach the session");
    Caller::App(attached.principal)
}

/// The app host's wire caller, which attaches an app session.
fn app_host() -> Caller {
    Caller::Wire {
        principal_id: PrincipalId::new(),
        host_role: HostRole::Owner,
    }
}

/// A guest wire caller.
fn guest(principal: &PrincipalId) -> Caller {
    Caller::Wire {
        principal_id: principal.clone(),
        host_role: HostRole::Guest,
    }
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
    // An invite already revoked: the write matches no row, so no delta.
    "workspace.invite.revoke#revoked",
    // A principal already seated: answered `added: false`, no delta.
    "workspace.members.add#existing",
    // Removing a reaction.
    "discussion.react#remove",
    // The last unread session of a workspace whose stored flag is unread:
    // the settle clears the flag and announces it.
    "agent.markSeen#unread",
];

/// The primary as a human wire caller (the discussion methods need one).
async fn primary_human(store: &Store) -> Caller {
    Caller::Wire {
        principal_id: store.get_primary_principal().await.expect("primary").id,
        host_role: HostRole::Owner,
    }
}

/// Who calls `method` in its fixture: a human for the discussion methods,
/// the fixture app's own session for the app storage methods, the daemon
/// otherwise.
async fn fixture_caller(method: &str, api: &Services, store: &Store) -> Caller {
    if method.starts_with("discussion.") {
        primary_human(store).await
    } else if method.starts_with("app.storage.") {
        app_caller(api, fixture_app(method)).await
    } else {
        Caller::Daemon
    }
}

/// A workspace-wide discussion of `ws` with one message from the primary
/// (outside the scope): the conversation's and the message's ids.
async fn seed_discussion(api: &Services, store: &Store, ws: &WorkspaceId) -> (String, String) {
    let sent = call_as(
        api,
        primary_human(store).await,
        "discussion.send",
        json!({
            "workspaceId": ws,
            "messageId": format!("msg-{}", uuid::Uuid::new_v4().simple()),
            "body": "hello",
            "createConversation": true,
        }),
    )
    .await;
    let sent = result(&sent);
    (
        sent["conversation"]["id"]
            .as_str()
            .expect("the conversation id")
            .to_owned(),
        sent["message"]["id"]
            .as_str()
            .expect("the message id")
            .to_owned(),
    )
}

const DOCUMENT_KEY: &str = "workspace.branchPrefix";
const DB_KEY: &str = "userRules";
const SECRET_KEY: &str = "linear.token";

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
        "workspace.updateContext" => Fixture {
            params: json!({
                "workspaceId": ws,
                "items": [{ "id": "ctx-1", "kind": "note", "label": "scoped" }],
            }),
            events: &["workspace:context-changed"],
            effect: Effect::Context(&["ctx-1"]),
        },
        "workspace.updateUiContext" => Fixture {
            params: json!({ "workspaceId": ws, "uiContext": { "panel": "scoped" } }),
            events: &[],
            effect: Effect::UiContext(json!({ "panel": "scoped" })),
        },
        "workspace.members.add" => {
            let principal = seed_principal(store, true).await;
            Fixture {
                params: json!({ "workspaceId": ws, "principalId": principal }),
                events: &["workspace:updated"],
                effect: Effect::Member(principal, Some(WorkspaceRole::Collaborator)),
            }
        }
        "workspace.members.setRole" => {
            let principal = seed_collaborator(store, ws).await;
            Fixture {
                params: json!({ "workspaceId": ws, "principalId": principal, "role": "manager" }),
                events: &["workspace:updated"],
                effect: Effect::Member(principal, Some(WorkspaceRole::Manager)),
            }
        }
        "workspace.invite.revoke" => {
            let invite = seed_invite(store, ws).await;
            Fixture {
                params: json!({ "workspaceId": ws, "inviteId": invite }),
                events: &["workspace:updated"],
                effect: Effect::InviteRevoked(invite),
            }
        }
        "workspace.invite.revoke#revoked" => {
            let invite = seed_invite(store, ws).await;
            result(
                &call(
                    api,
                    "workspace.invite.revoke",
                    json!({ "workspaceId": ws, "inviteId": invite }),
                )
                .await,
            );
            Fixture {
                params: json!({ "workspaceId": ws, "inviteId": invite }),
                events: &[],
                effect: Effect::Reply("/revoked", json!(false)),
            }
        }
        "workspace.members.add#existing" => {
            let principal = seed_collaborator(store, ws).await;
            Fixture {
                params: json!({ "workspaceId": ws, "principalId": principal }),
                events: &[],
                effect: Effect::Reply("/added", json!(false)),
            }
        }
        "discussion.rename" => {
            let (conversation, _) = seed_discussion(api, store, ws).await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "conversationId": conversation, "name": "Scoped",
                }),
                // Discussion events are transient (not in the durable log).
                events: &[],
                effect: Effect::DiscussionName(conversation, "Scoped"),
            }
        }
        "discussion.delete" => {
            let (conversation, _) = seed_discussion(api, store, ws).await;
            Fixture {
                params: json!({ "workspaceId": ws, "conversationId": conversation }),
                events: &[],
                effect: Effect::DiscussionGone(conversation),
            }
        }
        "discussion.react" => {
            let (conversation, message) = seed_discussion(api, store, ws).await;
            Fixture {
                params: json!({
                    "workspaceId": ws, "conversationId": conversation, "messageId": message,
                    "reaction": "👍", "active": true,
                }),
                events: &[],
                effect: Effect::Reply("/reactions/0/count", json!(1)),
            }
        }
        "discussion.react#remove" => {
            let (conversation, message) = seed_discussion(api, store, ws).await;
            let params = json!({
                "workspaceId": ws, "conversationId": conversation, "messageId": message,
                "reaction": "👍", "active": true,
            });
            result(
                &call_as(
                    api,
                    primary_human(store).await,
                    "discussion.react",
                    params.clone(),
                )
                .await,
            );
            let mut params = params;
            params["active"] = json!(false);
            Fixture {
                params,
                events: &[],
                effect: Effect::Reply("/reactionVersion", json!(2)),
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
        "note.move" => {
            let parent = seed_note(api, ws, "Parent", "body").await;
            let child = seed_note(api, ws, "Child", "body").await;
            Fixture {
                params: json!({ "workspaceId": ws, "noteId": child, "parentId": parent }),
                events: &["note:updated"],
                effect: Effect::NoteParent(child, Some(parent)),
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
            "Plan\n\n@@@task\n# Block task\nDo the block.\n@@@".clone_into(&mut row.content);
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
        "agent.markSeen" => {
            let agent = seed_unseen_session(store, ws).await;
            let last = store
                .get_agent_messages(&agent, Some(1))
                .await
                .expect("read the messages")
                .pop()
                .expect("the last message")
                .id;
            Fixture {
                params: json!({ "workspaceId": ws, "agentId": agent, "messageId": last }),
                events: &["agent:updated"],
                effect: Effect::SeenMarker(agent, last),
            }
        }
        "agent.markSeen#unread" => {
            let agent = seed_unseen_session(store, ws).await;
            result(
                &call(
                    api,
                    "workspace.update",
                    json!({ "workspaceId": ws, "attention": "unread" }),
                )
                .await,
            );
            let last = store
                .get_agent_messages(&agent, Some(1))
                .await
                .expect("read the messages")
                .pop()
                .expect("the last message")
                .id;
            Fixture {
                params: json!({ "workspaceId": ws, "agentId": agent, "messageId": last }),
                events: &["agent:updated", "workspace:attention-changed"],
                effect: Effect::AttentionCleared,
            }
        }
        "host.invite.revoke" => {
            let invite = seed_host_invite(store).await;
            Fixture {
                params: json!({ "inviteId": invite }),
                events: &["host:invites-changed"],
                effect: Effect::HostInviteRevoked(invite),
            }
        }
        "app.storage.set" => {
            seed_app(api, store, fixture_app(method)).await;
            Fixture {
                params: json!({ "key": "scoped", "value": { "n": 1 } }),
                events: &[],
                effect: Effect::AppStorage(fixture_app(method), "scoped", Some(json!({ "n": 1 }))),
            }
        }
        "app.storage.delete" => {
            let app = fixture_app(method);
            seed_app(api, store, app).await;
            let session = app_caller(api, app).await;
            result(
                &call_as(
                    api,
                    session,
                    "app.storage.set",
                    json!({ "key": "scoped", "value": 1 }),
                )
                .await,
            );
            Fixture {
                params: json!({ "key": "scoped" }),
                events: &[],
                effect: Effect::AppStorage(app, "scoped", None),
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
        Effect::NoteParent(id, expected) => {
            let got = note(id).await.ok().and_then(|n| n.parent_id);
            ensure(got == expected, format!("parentId {got:?}"))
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
            let first = comments.first().map(|c| c.status);
            ensure(
                comments.len() == count && (status.is_none() || first == status),
                format!("{} comments, first {first:?}", comments.len()),
            )
        }
        Effect::Links(count) => {
            let links = store.list_task_agent_links(ws).await.expect("list links");
            ensure(links.len() == count, format!("{} links", links.len()))
        }
        Effect::Context(ids) => {
            let items = store
                .list_workspace_context_items(ws)
                .await
                .expect("list context items");
            let got: Vec<&str> = items.iter().map(|i| i.id.as_str()).collect();
            ensure(got == ids, format!("context items {got:?}"))
        }
        Effect::UiContext(want) => {
            let got = store
                .get_workspace_ui_context(ws)
                .await
                .expect("read the UI context");
            ensure(got.as_ref() == Some(&want), format!("uiContext {got:?}"))
        }
        Effect::Member(principal, want) => {
            let got = store
                .get_workspace_member_role(ws, &principal)
                .await
                .expect("read the member role");
            ensure(got == want, format!("role {got:?}"))
        }
        Effect::DiscussionName(id, name) => {
            let got = store.discussion_conversation(ws, &id).await.map(|c| c.name);
            ensure(
                matches!(&got, Ok(Some(n)) if n == name),
                format!("discussion name {got:?}"),
            )
        }
        Effect::DiscussionGone(id) => {
            let got = store.discussion_conversation(ws, &id).await;
            ensure(
                matches!(got, Err(intent_core::Error::NotFound(_))),
                format!("discussion still there: {got:?}"),
            )
        }
        Effect::SeenMarker(agent, message) => {
            let session = store
                .get_agent_session_summary(&agent)
                .await
                .expect("read the session");
            let got = session.last_seen_message_id().map(str::to_owned);
            ensure(
                got.as_deref() == Some(message.as_str()),
                format!("seen marker {got:?}"),
            )
        }
        Effect::HostInviteRevoked(id) => {
            let invite = store.get_host_invite(&id).await.expect("read the invite");
            let revoked = invite
                .as_ref()
                .and_then(|i| i.revoked_at.as_ref())
                .is_some();
            ensure(revoked, format!("host invite {invite:?}"))
        }
        Effect::AppStorage(app, key, want) => {
            let got = store
                .app_storage_get(app, key)
                .await
                .expect("read the app storage")
                .map(|json| serde_json::from_str::<Value>(&json).expect("a JSON value"));
            ensure(got == want, format!("app storage {key} = {got:?}"))
        }
        Effect::InviteRevoked(id) => {
            let invite = store
                .get_workspace_invite(&id)
                .await
                .expect("read the invite");
            let revoked = invite
                .as_ref()
                .and_then(|i| i.revoked_at.as_ref())
                .is_some();
            ensure(revoked, format!("invite {invite:?}"))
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
        // A home, as every orchestrator workspace has: a reply that attaches
        // it reads the home's setup status.
        seed_home(&store, &ws).await;
        let fixture = fixture(name, &api, &store, &ws).await;
        assert!(
            request_role::request_safe_call(method, fixture.params.as_object().unwrap()),
            "{method}: the fixture's shape dispatches as the owner"
        );
        let before = event_types(&store, &ws).await;

        let caller = fixture_caller(method, &api, &store).await;
        let (reply, counts) = scoped_call_as(&api, caller, method, fixture.params).await;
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

/// The request-safe methods a replica refuses (method routing on a
/// replica): `app.storage.*` needs an app session, and a replica opens
/// none.
const REPLICA_REFUSED: &[&str] = &["app.storage.set", "app.storage.delete"];

/// The accepted gates a request-safe method may still reach on a replica,
/// each annotated replica-safe in `ACCEPTED_OWNER_LOCAL`: the per-process
/// event bus (request-reply only) and the replica's own line-attribution
/// recompute (guarded by the note content it read).
const REPLICA_ACCEPTED: &[&str] = &["event_writer", "event_fanout", "line_attribution_recompute"];

/// Every request-safe fixture again, called on a replica (stage D): a
/// second process's `Services` over a request store handle, with empty
/// owner memory and no agent manager, dispatching inside its replica scope.
/// The fixture is set up through the owner and its effect read back from
/// the owner's store. Each call succeeds and has its effect, reaches no
/// owner-only store work and no process-local gate, hands work only to the
/// replica-safe accepted gates, and its durable events reach the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn request_safe_methods_run_on_a_replica() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("request-safe-replica");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let api = services(&store);
    let replica_store = Store::open_postgres_request_as_process(
        pool.clone(),
        TenantId::new(&tenant).unwrap(),
        PostgresOptions::default(),
        "replica",
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open a request handle");
    let (_holder, watching) = tokio::sync::watch::channel(Some("owner".to_owned()));
    let replica = services(&replica_store)
        .with_replica(intent_services::replica::ReplicaState::new(watching));

    let mut failures = Vec::new();
    let methods = request_role::methods_labelled(RequestLabel::RequestSafe)
        .filter(|method| !REPLICA_REFUSED.contains(method));
    for name in methods.chain(VARIANTS.iter().copied()) {
        let method = name.split_once('#').map_or(name, |(method, _)| method);
        let ws = seed_workspace(&store).await;
        seed_agent(&store, &ws).await;
        seed_home(&store, &ws).await;
        let fixture = fixture(name, &api, &store, &ws).await;
        let before = event_types(&store, &ws).await;

        let caller = fixture_caller(method, &api, &store).await;
        // The replica's router dispatches the call inside its own scope
        // (`WorkspaceApi::replica_scope`); what that scope logged is the
        // change in the replica's totals.
        let totals = replica.replica().expect("a replica").scope_totals();
        let before_call = totals.snapshot();
        let reply = call_as(&replica, caller, method, fixture.params).await;
        let counts = totals.snapshot().since(&before_call);
        let mut problems = Vec::new();
        if reply.get("error").is_some() {
            problems.push(format!("error reply {reply}"));
        }
        if counts.dispatches != 1 {
            problems.push("not dispatched in one replica scope".to_owned());
        }
        if counts.owner_writes > 0 {
            problems.push("reached owner-only store work".to_owned());
        }
        if counts.owner_local > 0 {
            problems.push("reached a process-local gate (or spawned a daemon task)".to_owned());
        }
        for gate in counts.accepted.keys() {
            if !REPLICA_ACCEPTED.contains(gate) {
                problems.push(format!("{gate} reads owner memory on a replica"));
            }
        }
        if counts.writes_opened == 0 {
            problems.push("opened no write, so the fixture proves nothing".to_owned());
        }
        // `publish` returns once the writer appended the row.
        let after = event_types(&store, &ws).await;
        let added = &after[before.len()..];
        let missing: Vec<&str> = fixture
            .events
            .iter()
            .copied()
            .filter(|expected| !added.iter().any(|seen| seen == expected))
            .collect();
        for expected in missing {
            problems.push(format!("no {expected} event"));
        }
        if let Err(effect) = check_effect(fixture.effect, &reply, &api, &store, &ws).await {
            problems.push(format!("effect: {effect}"));
        }
        if !problems.is_empty() {
            failures.push(format!("{name}: {}; {counts:?}", problems.join("; ")));
        }
    }
    let totals = replica.replica().expect("a replica").scope_totals();
    assert_eq!(
        totals.owner_local(),
        0,
        "process-local gates on the replica"
    );
    assert_eq!(totals.owner_writes(), 0, "owner-only work on the replica");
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

/// What the read-only sweep's calls read: one workspace with a git checkout
/// and one of everything a read names, seeded outside the scope.
struct ReadSeed {
    ws: WorkspaceId,
    sibling: WorkspaceId,
    sibling_note: NoteId,
    checkout: tempfile::TempDir,
    head: String,
    agent: AgentId,
    message: String,
    note: NoteId,
    version: i64,
    task: NoteId,
    comment: String,
    conversation: String,
}

/// Run `git args` in `dir`, isolated from the host's git config; stdout.
#[track_caller]
fn git(dir: &std::path::Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com")
        .output()
        .expect("run git");
    assert!(out.status.success(), "git {args:?}: {out:?}");
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

/// The read-only sweep's app, installed and approved.
const READ_APP: &str = "read-only-sweep-app";

async fn seed_reads(api: &Services, store: &Store) -> ReadSeed {
    let checkout = tempfile::tempdir().expect("a checkout");
    git(checkout.path(), &["init", "-q", "-b", "main"]);
    std::fs::write(checkout.path().join("README.md"), "read me\n").unwrap();
    git(checkout.path(), &["add", "README.md"]);
    git(checkout.path(), &["commit", "-q", "-m", "first"]);
    let head = git(checkout.path(), &["rev-parse", "HEAD"]);
    let ws = WorkspaceId::new();
    let mut row = fixtures::workspace(&ws);
    row.worktree_path = Some(checkout.path().to_string_lossy().into_owned());
    store
        .insert_workspace(&row)
        .await
        .expect("seed the workspace");
    seed_home(store, &ws).await;
    let agent = seed_unseen_session(store, &ws).await;
    let message = store
        .get_agent_messages(&agent, Some(1))
        .await
        .expect("read the messages")
        .pop()
        .expect("the last message")
        .id;
    let task = seed_task(api, &ws, "A task").await;
    let (note, comment) = seed_comment(api, &ws).await;
    let versions = call(
        api,
        "note.listVersions",
        json!({ "workspaceId": ws, "noteId": note }),
    )
    .await;
    let version = result(&versions)
        .as_array()
        .and_then(|v| v.iter().find_map(|v| v["v"].as_i64()))
        .expect("a version");
    let (conversation, _) = seed_discussion(api, store, &ws).await;
    let sibling = seed_workspace(store).await;
    let sibling_note = seed_note(api, &sibling, "Sibling", "sibling body").await;
    seed_app(api, store, READ_APP).await;
    ReadSeed {
        ws,
        sibling,
        sibling_note,
        checkout,
        head,
        agent,
        message,
        note,
        version,
        task,
        comment,
        conversation,
    }
}

/// Who calls a read-only method in the sweep.
enum ReadCaller {
    Daemon,
    /// The primary as a human wire caller.
    Human,
    /// The sweep app's own session.
    App,
}

/// The sweep's call of read-only `method`: its caller and params.
fn read_call(method: &str, seed: &ReadSeed) -> (ReadCaller, Value) {
    let ws = &seed.ws;
    let mut caller = ReadCaller::Daemon;
    let mut params = json!({ "workspaceId": ws });
    let extra = match method {
        "agent.getCondensedGroup" => json!({
            "agentId": seed.agent, "startSeq": 0, "endSeq": 0,
        }),
        m if m.starts_with("agent.") => json!({
            "agentId": seed.agent, "messageId": seed.message, "blockId": "0",
            "sessionId": seed.agent,
        }),
        "app.audit.list" | "app.get" => json!({ "appId": READ_APP }),
        "app.storage.get" | "app.storage.list" => {
            caller = ReadCaller::App;
            json!({ "key": "k" })
        }
        "comment.getThread" | "comment.list" => {
            json!({ "noteId": seed.note, "commentId": seed.comment })
        }
        "metrics.getAgentStats" | "secret.list" => json!({ "agentId": seed.agent }),
        "crossWorkspace.listNotes" => json!({ "targetWorkspaceId": seed.sibling }),
        "crossWorkspace.readNote" => {
            json!({ "targetWorkspaceId": seed.sibling, "noteId": seed.sibling_note })
        }
        m if m.starts_with("discussion.") || m == "push.status" => {
            caller = ReadCaller::Human;
            json!({ "conversationId": seed.conversation })
        }
        "file.list" | "file.tree" => json!({ "path": "." }),
        m if m.starts_with("file.") => json!({ "path": "README.md" }),
        "git.commitDetails" => json!({ "sha": seed.head, "hash": seed.head }),
        "git.showFile" | "git.showFileChunk" => {
            json!({ "path": "README.md", "filePath": "README.md", "ref": "HEAD" })
        }
        "git.getRemoteUrl" => json!({ "repoPath": seed.checkout.path() }),
        "github.branches.listCached" => json!({ "owner": "o", "repo": "r" }),
        "identity.authStatus"
        | "identity.getUser"
        | "sourceControl.authStatus"
        | "sourceControl.getUser" => json!({ "provider": "github" }),
        "media.mintTicket" => json!({ "source": { "kind": "asset", "assetId": "missing.png" } }),
        "note.get" | "note.listVersions" | "note.lineAttribution.load" | "note.listTasks" => {
            json!({ "noteId": seed.note })
        }
        "note.getVersion" => json!({ "noteId": seed.note, "v": seed.version }),
        "rules.get" => json!({ "ruleType": "user" }),
        "settings.get" => json!({ "path": DOCUMENT_KEY }),
        "sourceControl.gitlab.childGit.get" => return (ReadCaller::Human, json!({})),
        "stats.getUsage" => json!({ "period": "24h" }),
        "task.get" | "task.getMyTask" => json!({ "noteId": seed.task, "taskNoteId": seed.task }),
        "workspace.findByPullRequest" => json!({ "url": "https://github.com/o/r/pull/1" }),
        _ => json!({}),
    };
    params
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    (caller, params)
}

/// Read-only methods the sweep cannot run to a successful reply here, and
/// why. They still run, so their writes are still checked; one that starts
/// succeeding fails the test until it is taken off this list.
const READ_ONLY_UNRUN: &[(&str, &str)] = &[
    (
        "agent.getMessageBlock",
        "needs a message with content blocks",
    ),
    (
        "agent.importableSessions.list",
        "off on an orchestrator: agents run only on machines",
    ),
    (
        "cloudMachines.list",
        "no cloud or exposed machines in the test Services",
    ),
    (
        "crossWorkspace.listNotes",
        "internal error in the test Services (not diagnosed)",
    ),
    (
        "crossWorkspace.listSiblings",
        "internal error in the test Services (not diagnosed)",
    ),
    (
        "crossWorkspace.readNote",
        "internal error in the test Services (not diagnosed)",
    ),
    (
        "file-tracking.getAgentLocks",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "file-tracking.getChanges",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "file-tracking.loadCommits",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "file.exists",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "file.getAttachmentInfo",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "file.list",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "file.read",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "file.readChunk",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "file.stat",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "file.tree",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "git.branchDiff",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "git.branchStatus",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "git.changes",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "git.checkMergeConflicts",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "git.commitDetails",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "git.commits",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "git.diffs",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "git.getBranches",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "git.numstat",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "git.showFile",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "git.showFileChunk",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    (
        "git.status",
        "reads the checkout on the workspace's home machine; no machine is connected",
    ),
    ("github.getReviewThreads", "needs a GitHub connection"),
    ("github.getUser", "needs a GitHub connection"),
    ("github.issues.get", "needs a GitHub connection"),
    ("github.issues.list", "needs a GitHub connection"),
    ("github.issues.search", "needs a GitHub connection"),
    ("github.listReviewComments", "needs a GitHub connection"),
    ("github.pulls.checks", "needs a GitHub connection"),
    ("github.pulls.files", "needs a GitHub connection"),
    ("github.pulls.get", "needs a GitHub connection"),
    ("github.pulls.list", "needs a GitHub connection"),
    ("github.pulls.reviews", "needs a GitHub connection"),
    ("github.pulls.search", "needs a GitHub connection"),
    ("github.relatedRepos.list", "needs a GitHub connection"),
    ("github.repoConfig.get", "needs a GitHub connection"),
    ("github.repos.get", "needs a GitHub connection"),
    ("github.repos.list", "needs a GitHub connection"),
    ("github.repos.owners", "needs a GitHub connection"),
    ("github.repos.search", "needs a GitHub connection"),
    ("github.users.search", "needs a GitHub connection"),
    (
        "hook.list",
        "a feature service the test Services does not wire (internal error)",
    ),
    (
        "host.executionContext",
        "internal error in the test Services (not diagnosed)",
    ),
    ("host.invite.searchAccounts", "needs a forge account search"),
    ("linear.authStatus", "needs a Linear connection"),
    ("linear.getIssue", "needs a Linear connection"),
    ("linear.listIssues", "needs a Linear connection"),
    ("linear.listLabels", "needs a Linear connection"),
    ("linear.listProjects", "needs a Linear connection"),
    ("linear.listTeams", "needs a Linear connection"),
    ("linear.listWorkflowStates", "needs a Linear connection"),
    ("linear.searchIssues", "needs a Linear connection"),
    ("linear.viewer", "needs a Linear connection"),
    ("mcp.oauth.get", "needs an MCP server"),
    ("mcp.servers.getStatus", "needs an MCP server"),
    (
        "media.mintTicket",
        "needs a saved asset or a connected workspace home machine",
    ),
    ("note.readAsset", "needs a saved asset"),
    ("note.readAssetChunk", "needs a saved asset"),
    (
        "remoteMachines.backendInfo",
        "no cloud or exposed machines in the test Services",
    ),
    (
        "remoteMachines.list",
        "no cloud or exposed machines in the test Services",
    ),
    ("script.get", "needs a script"),
    (
        "script.list",
        "a feature service the test Services does not wire (internal error)",
    ),
    ("script.output", "needs a script"),
    ("script.status", "needs a script"),
    ("scriptMonitor.get", "needs a script monitor"),
    (
        "scriptMonitor.list",
        "a feature service the test Services does not wire (internal error)",
    ),
    ("sentry.authStatus", "needs a Sentry connection"),
    ("sentry.getIssue", "needs a Sentry connection"),
    ("sentry.listIssues", "needs a Sentry connection"),
    ("sentry.listProjects", "needs a Sentry connection"),
    ("sentry.searchIssues", "needs a Sentry connection"),
    ("skill.read", "needs a valid skill location from skill.list"),
    (
        "sourceControl.gitlab.childGit.get",
        "refused to the test caller (not diagnosed)",
    ),
    (
        "sourceControl.read.list",
        "needs a captured repository read context",
    ),
    ("specialist.get", "needs a specialist"),
    ("terminal.getBuffer", "needs a terminal (PTY)"),
    (
        "terminal.list",
        "a feature service the test Services does not wire (internal error)",
    ),
    ("terminal.readOutput", "needs a terminal (PTY)"),
    (
        "terminal.targets",
        "needs the remote-machine feature, which the test Services does not wire",
    ),
    ("workspace.export.read", "needs a workspace export"),
    (
        "workspace.transfer.plan",
        "internal error in the test Services (not diagnosed)",
    ),
];

/// Owner-local machinery a read-only method hands work to, which runs (and
/// may write) as the owner outside the request: `spawn_daemon`,
/// `store_tasks` and `settings_tasks` are detached tasks, `event_writer` a
/// durable event. Stage D: a replica must not start this work, or must send
/// the method to the owner.
const HANDOFF_GATES: &[&str] = &[
    "event_writer",
    "settings_tasks",
    "spawn_daemon",
    "store_tasks",
];

/// Every read-only method whose sweep call hands work to the owner, with
/// the hand-offs (from [`HANDOFF_GATES`]).
const READ_ONLY_HANDOFFS: &[(&str, &[&str])] = &[
    ("agent.getSessionStats", &["event_writer"]),
    ("identity.authStatus", &["settings_tasks", "spawn_daemon"]),
    ("identity.getUser", &["settings_tasks", "spawn_daemon"]),
    ("mcp.servers.list", &["spawn_daemon"]),
    ("principal.list", &["settings_tasks", "spawn_daemon"]),
    ("principal.me", &["settings_tasks", "spawn_daemon"]),
    ("push.status", &["spawn_daemon"]),
    ("repo.list", &["spawn_daemon", "store_tasks"]),
    ("sentry.authStatus", &["spawn_daemon"]),
    ("sentry.listIssues", &["spawn_daemon"]),
    ("sentry.listProjects", &["spawn_daemon"]),
    ("settings.list", &["spawn_daemon"]),
    // The bundled intent-view skill makes the first catalog nonempty. skill.list
    // publishes skills:changed through the owner event writer on catalog changes.
    ("skill.list", &["event_writer"]),
    // Stale-while-revalidate read triggers a single-flight background disk scan.
    ("storage.status", &["spawn_daemon"]),
    (
        "workspace.members.list",
        &["settings_tasks", "spawn_daemon"],
    ),
];

/// Every read-only method whose sweep call reads process-local state, with
/// the gates (accepted ones included). Its reply is only as complete as
/// this process's view: correct in stage C, where every request runs in
/// the owner; stage D needs a shared source or the owner to answer.
const READ_ONLY_OWNER_LOCAL_READS: &[(&str, &[&str])] = &[
    (
        "accept-changes.getStatus",
        &["ac_status_inflight", "git_status_cache"],
    ),
    (
        "agent.diagnostics",
        &[
            "agent_manager",
            "agent_queues",
            "agent_subscriptions",
            "draining_queue_entries",
            "event_subscriptions",
            "last_turn_silent_tails",
            "live_turns",
        ],
    ),
    (
        "agent.get",
        &[
            "agent_manager",
            "agent_steer",
            "agent_subscriptions",
            "context_usages",
            "pending_agent_deletes",
            "profile_activation",
            "settings_registry",
        ],
    ),
    ("agent.getCondensedGroup", &["agent_manager"]),
    ("agent.getCondensedTimeline", &["agent_manager"]),
    ("agent.getConversation", &["agent_manager"]),
    (
        "agent.getSession",
        &[
            "agent_manager",
            "agent_steer",
            "pending_agent_deletes",
            "settings_registry",
        ],
    ),
    ("agent.getSessionStats", &["session_stats_cache"]),
    (
        "agent.getSubscriptions",
        &["agent_subscriptions", "event_subscriptions"],
    ),
    (
        "agent.list",
        &[
            "agent_list_cache",
            "agent_manager",
            "agent_steer",
            "agent_subscriptions",
            "context_usages",
            "pending_agent_deletes",
            "profile_activation",
            "settings_registry",
        ],
    ),
    ("agent.listActive", &["agent_manager"]),
    ("agent.memoryUsage", &["agent_manager"]),
    ("agent.pendingPermissions", &["agent_manager"]),
    ("agent.workers.list", &["agent_workers"]),
    ("app.get", &["apps"]),
    ("app.list", &["apps"]),
    ("app.pendingPermissions", &["apps"]),
    ("app.storage.get", &["apps"]),
    ("app.storage.list", &["apps"]),
    ("crossWorkspace.listNotes", &["settings_registry"]),
    ("crossWorkspace.readNote", &["settings_registry"]),
    ("github.authStatus", &["github_auth_flow", "secrets"]),
    (
        "github.branches.listCached",
        &["secrets", "settings_registry"],
    ),
    ("github.getUser", &["secrets"]),
    (
        "github.repos.list",
        &["execution_invalidation", "secrets", "settings_registry"],
    ),
    (
        "github.repos.owners",
        &["execution_invalidation", "secrets", "settings_registry"],
    ),
    (
        "identity.authStatus",
        &["collaboration_auth", "gitlab_secret_store"],
    ),
    (
        "identity.getUser",
        &["collaboration_auth", "gitlab_secret_store"],
    ),
    ("linear.authStatus", &["secrets"]),
    ("linear.listIssues", &["secrets"]),
    ("linear.listLabels", &["secrets"]),
    ("linear.listProjects", &["secrets"]),
    ("linear.listTeams", &["secrets"]),
    ("linear.listWorkflowStates", &["secrets"]),
    ("linear.viewer", &["secrets"]),
    ("mcp.elicitation.list", &["mcp_elicitations"]),
    (
        "mcp.servers.list",
        &["mcp_hub", "secrets", "settings_registry"],
    ),
    ("presence.snapshot", &["presence"]),
    ("principal.list", &["principal_identity_refreshed_at"]),
    ("principal.me", &["principal_identity_refreshed_at"]),
    ("providers.authFlow.status", &["provider_auth_flow"]),
    ("providers.catalog", &["provider_profiles"]),
    (
        "providers.profiles.list",
        &["profile_activation", "provider_profiles"],
    ),
    (
        "push.status",
        &["push_relay", "secrets", "settings_registry"],
    ),
    ("remoteLinkTraffic.snapshot", &["link_traffic"]),
    ("repo.list", &["settings_registry"]),
    ("secret.list", &["secret_vault"]),
    ("sentry.authStatus", &["secrets", "settings_registry"]),
    ("sentry.listIssues", &["secrets", "settings_registry"]),
    ("sentry.listProjects", &["secrets", "settings_registry"]),
    (
        "settings.get",
        &[
            "secrets",
            "settings_registry",
            "settings_revision",
            "settings_revision_gate",
            "settings_secret_gates",
        ],
    ),
    (
        "settings.list",
        &[
            "secrets",
            "settings_registry",
            "settings_revision",
            "settings_revision_gate",
            "settings_secret_gates",
        ],
    ),
    (
        "sourceControl.authStatus",
        &["github_auth_flow", "secrets", "settings_registry"],
    ),
    ("sourceControl.getUser", &["secrets", "settings_registry"]),
    ("storage.status", &["settings_registry", "storage_guard"]),
    ("unsloth.status", &["agent_manager"]),
    (
        "voice.getWorkspaceVocabulary",
        &["secrets", "settings_registry", "workspace_vocabulary"],
    ),
    (
        "workspace.get",
        &[
            "agent_activity",
            "agent_attention",
            "agent_subscriptions",
            "agent_workers",
            "display_status_cache",
            "home_setup_status",
            "home_setups",
            "pending_workspace_deletes",
        ],
    ),
    ("workspace.getAutoCommit", &["settings_registry"]),
    (
        "workspace.list",
        &[
            "agent_activity",
            "agent_attention",
            "agent_subscriptions",
            "agent_workers",
            "display_status_cache",
            "home_setups",
            "pending_workspace_deletes",
        ],
    ),
    (
        "workspace.members.list",
        &["principal_identity_refreshed_at", "settings_registry"],
    ),
];

/// Every read-only method, run through the router inside the scope on an
/// owner store, opens no write and reaches no owner-only store work. Each
/// gets a fresh `Services` (so the services' own once-guards fire for each;
/// the store and process statics are shared, so a once-guard there is
/// attributed to the first method in label order that reaches it), and
/// the owner-local state it reads or hands work to is pinned in
/// [`READ_ONLY_HANDOFFS`] and [`READ_ONLY_OWNER_LOCAL_READS`]; those it
/// cannot run here are in [`READ_ONLY_UNRUN`] with the reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_only_methods_open_no_write() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("read-only");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let seed = seed_reads(&services(&store), &store).await;

    let mut failures = Vec::new();
    let mut unrun = Vec::new();
    let mut handoffs = Vec::new();
    let mut reads = Vec::new();
    for method in request_role::methods_labelled(RequestLabel::ReadOnly) {
        // Opt in so read-only host/repo methods (e.g. `repo.list`) actually run
        // their handlers and are audited for zero Postgres writes.
        let api = services(&store).with_orchestrator_allow_head_execution(true);
        let (caller, params) = read_call(method, &seed);
        let caller = match caller {
            ReadCaller::Daemon => Caller::Daemon,
            ReadCaller::Human => primary_human(&store).await,
            ReadCaller::App => app_caller(&api, READ_APP).await,
        };
        let call = scoped_call_as(&api, caller, method, params);
        let Ok((reply, counts)) = tokio::time::timeout(test_timeout(LONG_TTL), call).await else {
            failures.push(format!("{method}: no reply"));
            continue;
        };
        if counts.writes_opened > 0 || !counts.owner_writes.is_empty() {
            failures.push(format!("{method}: wrote; label it OwnerOnly: {counts:?}"));
        }
        if let Some(error) = reply.get("error") {
            unrun.push((
                method,
                error["message"].as_str().unwrap_or_default().to_owned(),
            ));
        }
        let mut gates: Vec<&str> = counts
            .owner_local
            .iter()
            .chain(&counts.accepted)
            .copied()
            .collect();
        gates.sort_unstable();
        gates.dedup();
        let (handed, read): (Vec<&str>, Vec<&str>) = gates
            .into_iter()
            .partition(|gate| HANDOFF_GATES.contains(gate));
        if !handed.is_empty() {
            handoffs.push((method, handed));
        }
        if !read.is_empty() {
            reads.push((method, read));
        }
    }
    let listed: Vec<&str> = READ_ONLY_UNRUN.iter().map(|(m, _)| *m).collect();
    let ran: Vec<&str> = unrun.iter().map(|(m, _)| *m).collect();
    if ran != listed {
        failures.push(format!(
            "READ_ONLY_UNRUN is out of date (give a new method a fixture in read_call, or list \
             it with the reason; drop one that runs now); the errors now:\n{}",
            unrun
                .iter()
                .map(|(m, e)| format!("    ({m:?}, {e:?}),"))
                .collect::<Vec<_>>()
                .join("\n")
        ));
    }
    let pinned = |list: &[(&str, &[&str])]| -> Vec<(String, Vec<String>)> {
        list.iter()
            .map(|(m, g)| ((*m).to_owned(), g.iter().map(|g| (*g).to_owned()).collect()))
            .collect()
    };
    let observed = |list: &[(&str, Vec<&str>)]| -> Vec<(String, Vec<String>)> {
        list.iter()
            .map(|(m, g)| ((*m).to_owned(), g.iter().map(|g| (*g).to_owned()).collect()))
            .collect()
    };
    let render = |list: &[(&str, Vec<&str>)]| -> String {
        list.iter()
            .map(|(m, g)| format!("    ({m:?}, &{g:?}),"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    if observed(&handoffs) != pinned(READ_ONLY_HANDOFFS) {
        failures.push(format!(
            "READ_ONLY_HANDOFFS is out of date (a new hand-off from a read is a stage D item; \
             say why in its comment); now:\n{}",
            render(&handoffs)
        ));
    }
    if observed(&reads) != pinned(READ_ONLY_OWNER_LOCAL_READS) {
        failures.push(format!(
            "READ_ONLY_OWNER_LOCAL_READS is out of date; now:\n{}",
            render(&reads)
        ));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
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

/// The member and invite writes of slice 3, each held right after its scope
/// opens in process 1 while process 2 takes the tenant over: on release the
/// write is refused with `NotOwner`, process 2 reads the membership (or the
/// invite) unchanged, and no `workspace:updated` delta was logged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scoped_member_and_invite_writes_are_refused_after_a_takeover() {
    let Some(pool) = pool().await else { return };
    for method in [
        "workspace.members.add",
        "workspace.members.setRole",
        "workspace.invite.revoke",
    ] {
        let tenant = tenant("member-takeover");
        let (store_1, _lease_1) = open_owned(&pool, &tenant, "process-1", SHORT_TTL).await;
        let ws = seed_workspace(&store_1).await;
        let api_1 = services(&store_1);
        let (params, principal, invite) = match method {
            "workspace.members.add" => {
                let principal = seed_principal(&store_1, true).await;
                (
                    json!({ "workspaceId": ws, "principalId": principal }),
                    Some(principal),
                    None,
                )
            }
            "workspace.members.setRole" => {
                let principal = seed_collaborator(&store_1, &ws).await;
                (
                    json!({ "workspaceId": ws, "principalId": principal, "role": "manager" }),
                    Some(principal),
                    None,
                )
            }
            _ => {
                let invite = seed_invite(&store_1, &ws).await;
                (
                    json!({ "workspaceId": ws, "inviteId": invite }),
                    None,
                    Some(invite),
                )
            }
        };
        let role_before = match &principal {
            Some(p) => store_1.get_workspace_member_role(&ws, p).await.unwrap(),
            None => None,
        };

        let park = PausePoint::new("scoped member write");
        let log = ScopeLog::default();
        let mut write = tokio::spawn({
            let (park, params) = (park.clone(), params.clone());
            scope(log.clone(), async move {
                park.pause().await;
                call(&api_1, method, params).await
            })
        });
        assert!(park.reached(&mut write).await.is_none(), "{method}");

        wait_for_expiry(&pool, &tenant).await;
        let (store_2, _lease_2) = open_owned(&pool, &tenant, "process-2", LONG_TTL).await;
        park.release();
        let reply = write.await.expect("the write task");

        assert_eq!(
            reply["error"]["code"],
            json!(-32603),
            "{method}: refused as NotOwner: {reply}"
        );
        assert!(
            store_1
                .tenant_fence()
                .expect("process 1's claim")
                .is_fenced(),
            "{method}: the refusal came from process 1's fence"
        );
        let counts = log.counts();
        assert!(counts.writes_opened >= 1, "{method}: {counts:?}");
        assert!(counts.owner_writes.is_empty(), "{method}: {counts:?}");
        if let Some(p) = &principal {
            assert_eq!(
                store_2.get_workspace_member_role(&ws, p).await.unwrap(),
                role_before,
                "{method}: the membership is unchanged"
            );
        }
        if let Some(id) = &invite {
            let row = store_2.get_workspace_invite(id).await.unwrap().unwrap();
            assert!(
                row.revoked_at.is_none(),
                "{method}: the invite is still open"
            );
        }
        assert!(
            !event_types(&store_2, &ws)
                .await
                .iter()
                .any(|t| t == "workspace:updated"),
            "{method}: no delta for the refused write"
        );
    }
}

/// Why `workspace.members.remove` and `workspace.members.leave` stay owner
/// work: run inside the scope, each fences this process's instruction
/// admission and reaches its `agent_queues` to purge the removed
/// collaborator's queued instructions. The drain now re-checks workspace
/// membership as it re-checks a host removal's `principal_revocation`
/// (`discard_revoked_instructions`, intent-hq/intent#10578), so relabelling
/// the two needs only their fixtures and a non-owner admission fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn member_removal_purges_owner_local_queues() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("member-removal");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let api = services(&store);
    for method in ["workspace.members.remove", "workspace.members.leave"] {
        assert_eq!(
            request_role::label(method),
            Some(RequestLabel::OwnerOnly),
            "{method}"
        );
        let ws = seed_workspace(&store).await;
        seed_agent(&store, &ws).await;
        let principal = seed_collaborator(&store, &ws).await;
        let (caller, params) = if method == "workspace.members.leave" {
            (guest(&principal), json!({ "workspaceId": ws }))
        } else {
            (
                Caller::Daemon,
                json!({ "workspaceId": ws, "principalId": principal }),
            )
        };
        let (reply, counts) = scoped_call_as(&api, caller, method, params).await;
        result(&reply);
        assert!(
            counts.owner_local.contains(&"agent_queues"),
            "{method} no longer reaches agent_queues: {counts:?}"
        );
        assert_eq!(
            store
                .get_workspace_member_role(&ws, &principal)
                .await
                .unwrap(),
            None,
            "{method}"
        );
    }
}

/// The accepted `settings_snapshot` read is `workspace.members.add`'s alone:
/// another reader of the guest cap (`workspace.members.list`'s `guestLimit`)
/// still trips `settings_registry` inside the scope.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_members_add_accepts_the_guest_cap_read() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("guest-cap");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let api = services(&store);
    let ws = seed_workspace(&store).await;
    let (reply, counts) =
        scoped_call(&api, "workspace.members.list", json!({ "workspaceId": ws })).await;
    result(&reply);
    assert!(
        counts.owner_local.contains(&"settings_registry"),
        "{counts:?}"
    );
    assert!(
        !counts.accepted.contains(&"settings_snapshot"),
        "{counts:?}"
    );
}

/// The discussion writes of slice 4, each held right after its scope opens
/// in process 1 while process 2 takes the tenant over: on release the write
/// is refused with `NotOwner` from process 1's fence, and process 2 reads
/// the discussion (its name, its existence, the message's reactions)
/// unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scoped_discussion_writes_are_refused_after_a_takeover() {
    let Some(pool) = pool().await else { return };
    for method in ["discussion.rename", "discussion.delete", "discussion.react"] {
        let tenant = tenant("discussion-takeover");
        let (store_1, _lease_1) = open_owned(&pool, &tenant, "process-1", SHORT_TTL).await;
        let ws = seed_workspace(&store_1).await;
        let api_1 = services(&store_1);
        let (conversation, message) = seed_discussion(&api_1, &store_1, &ws).await;
        let params = match method {
            "discussion.rename" => json!({
                "workspaceId": ws, "conversationId": conversation, "name": "Refused",
            }),
            "discussion.delete" => json!({ "workspaceId": ws, "conversationId": conversation }),
            _ => json!({
                "workspaceId": ws, "conversationId": conversation, "messageId": message,
                "reaction": "👍", "active": true,
            }),
        };
        let caller = primary_human(&store_1).await;

        let park = PausePoint::new("scoped discussion write");
        let log = ScopeLog::default();
        let mut write = tokio::spawn({
            let (park, params) = (park.clone(), params.clone());
            scope(log.clone(), async move {
                park.pause().await;
                call_as(&api_1, caller, method, params).await
            })
        });
        assert!(park.reached(&mut write).await.is_none(), "{method}");

        wait_for_expiry(&pool, &tenant).await;
        let (store_2, _lease_2) = open_owned(&pool, &tenant, "process-2", LONG_TTL).await;
        park.release();
        let reply = write.await.expect("the write task");

        assert_eq!(
            reply["error"]["code"],
            json!(-32603),
            "{method}: refused as NotOwner: {reply}"
        );
        assert!(
            store_1
                .tenant_fence()
                .expect("process 1's claim")
                .is_fenced(),
            "{method}: the refusal came from process 1's fence"
        );
        let counts = log.counts();
        assert!(counts.writes_opened >= 1, "{method}: {counts:?}");
        assert!(counts.owner_writes.is_empty(), "{method}: {counts:?}");
        let row = store_2
            .discussion_conversation(&ws, &conversation)
            .await
            .unwrap_or_else(|e| panic!("{method}: the discussion is still there: {e}"));
        assert_eq!(row.name, None, "{method}: the name is unchanged");
        let page = store_2
            .list_discussion_messages_in(&ws, &conversation, None, None, 10)
            .await
            .expect("read the messages");
        assert_eq!(
            page.messages.len(),
            1,
            "{method}: the message is still there"
        );
        assert!(
            page.messages[0].reactions.is_empty(),
            "{method}: no reaction landed: {:?}",
            page.messages[0].reactions
        );
    }
}

/// The settings rollbacks' guarded restores (intentd#3929) under the
/// request role: inside the scope each is a request write (it opens a
/// write and reaches no owner-only store work) that restores this
/// handle's write; once process 2 took the tenant over, process 1's
/// restore is refused with `NotOwner` and the value process 1 wrote
/// stands, so a fenced process cannot roll back over the new owner's
/// rows. What settings still need before they can be request writes is
/// `settings_writes_stay_owner_work`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn settings_guarded_restores_are_request_writes() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("settings-restore");
    let (store_1, _lease_1) = open_owned(&pool, &tenant, "process-1", SHORT_TTL).await;
    let secrets_1 = postgres::TenantSecretStore::new(&store_1, keyring()).unwrap();

    // Before the takeover: both restores apply, as request writes.
    let log = ScopeLog::default();
    let (setting, secret) = scope(log.clone(), async {
        store_1.set_setting(DB_KEY, "\"written\"").await.unwrap();
        let setting = store_1
            .restore_setting_if_unchanged(DB_KEY, "\"written\"", Some("\"prior\""))
            .await;
        secrets_1.store(SECRET_KEY, "written").await.unwrap();
        let secret = secrets_1
            .restore_if_unchanged(SECRET_KEY, &["written"], &[(SECRET_KEY, Some("prior"))])
            .await;
        (setting, secret)
    })
    .await;
    assert!(setting.unwrap(), "the setting is restored");
    assert!(secret.unwrap(), "the secret is restored");
    let counts = log.counts();
    assert!(counts.writes_opened >= 4, "{counts:?}");
    assert!(counts.owner_writes.is_empty(), "{counts:?}");
    assert!(counts.owner_local.is_empty(), "{counts:?}");
    assert_eq!(
        store_1.get_setting(DB_KEY).await.unwrap().as_deref(),
        Some("\"prior\"")
    );
    assert_eq!(
        secrets_1.load(SECRET_KEY).await.unwrap().as_deref(),
        Some("prior")
    );

    // Process 1 writes again, then is held before its restores while
    // process 2 takes the tenant over.
    store_1.set_setting(DB_KEY, "\"again\"").await.unwrap();
    secrets_1.store(SECRET_KEY, "again").await.unwrap();
    let park = PausePoint::new("scoped settings restore");
    let log = ScopeLog::default();
    let mut restore = tokio::spawn({
        let (park, store_1, secrets_1) = (park.clone(), store_1.clone(), secrets_1.clone());
        scope(log.clone(), async move {
            park.pause().await;
            let setting = store_1
                .restore_setting_if_unchanged(DB_KEY, "\"again\"", Some("\"prior\""))
                .await;
            let secret = secrets_1
                .restore_if_unchanged(SECRET_KEY, &["again"], &[(SECRET_KEY, Some("prior"))])
                .await;
            (setting, secret)
        })
    });
    assert!(park.reached(&mut restore).await.is_none());
    wait_for_expiry(&pool, &tenant).await;
    let (store_2, _lease_2) = open_owned(&pool, &tenant, "process-2", LONG_TTL).await;
    park.release();
    let (setting, secret) = restore.await.expect("the restore task");

    assert!(
        matches!(setting, Err(intent_core::Error::NotOwner(_))),
        "the setting restore is refused: {setting:?}"
    );
    assert!(
        matches!(secret, Err(intent_core::Error::NotOwner(_))),
        "the secret restore is refused: {secret:?}"
    );
    assert!(store_1
        .tenant_fence()
        .expect("process 1's claim")
        .is_fenced());
    let counts = log.counts();
    assert!(counts.owner_writes.is_empty(), "{counts:?}");
    assert_eq!(
        store_2.get_setting(DB_KEY).await.unwrap().as_deref(),
        Some("\"again\""),
        "the setting is unchanged"
    );
    let secrets_2 = postgres::TenantSecretStore::new(&store_2, keyring()).unwrap();
    assert_eq!(
        secrets_2.load(SECRET_KEY).await.unwrap().as_deref(),
        Some("again"),
        "the secret is unchanged"
    );
}

/// Why `settings.update` and `settings.reset` stay owner work: inside the
/// scope, the mutation runs in a `settings_tasks` supervisor task and a
/// `spawn_daemon` worker, so its writes leave the scope and run as the
/// owner (the scope sees none). Carrying the scope into both still reaches
/// `settings_secret_gates`, `settings_revision_gate`, `secrets` (whose
/// timed I/O spawns again, so a secret row is written as the owner),
/// `settings_registry` (this process's copy of the document and its watch
/// subscribers) and `settings_revision` (this process's counter, which the
/// `settings:changed` event and the reply carry). `server.*` keys also run
/// this process's listener and tunnel hooks, and `identity.provider` a
/// re-key task. Relabel (with fixtures) once stage D has the work run in
/// the request (or hands it to the owner) and the event revision is the
/// document's revision. Their rollbacks are ready:
/// `settings_guarded_restores_are_request_writes`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn settings_writes_stay_owner_work() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("settings-owner");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let api = services(&store);
    for (method, params, landed) in [
        (
            "settings.update",
            json!({ "changes": [{ "path": DOCUMENT_KEY, "value": "scoped/" }] }),
            Some(json!("scoped/")),
        ),
        ("settings.reset", json!({ "path": DOCUMENT_KEY }), None),
    ] {
        assert_eq!(
            request_role::label(method),
            Some(RequestLabel::OwnerOnly),
            "{method}"
        );
        let (reply, counts) = scoped_call(&api, method, params).await;
        result(&reply);
        assert!(
            counts.owner_local.contains(&"settings_tasks"),
            "{method} no longer runs in a settings task: {counts:?}"
        );
        assert_eq!(
            counts.writes_opened, 0,
            "{method}'s writes now run in the scope: {counts:?}"
        );
        // The write did land in the document, as the owner.
        let snapshot = settings_registry(&store).snapshot();
        let set = (snapshot.origin(DOCUMENT_KEY) == Some(SettingOrigin::File))
            .then(|| snapshot.get(DOCUMENT_KEY))
            .flatten();
        assert_eq!(set, landed, "{method}: the document holds its write");
    }
}

/// Why `discussion.stopAgent` and `discussion.retryAgent` stay owner work:
/// inside the scope each runs in a `delivery_tasks` task (outside the
/// scope, pinned here). By inspection of `apply_discussion_control`, that
/// task then takes this process's `discussion_control_gates` and
/// `agent_queue_persist_gate`, and a stop drops the cancelled turn's
/// entries from this process's `agent_queues`: agent runtime state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn discussion_agent_controls_stay_owner_work() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("discussion-control");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let api = services(&store);
    let ws = seed_workspace(&store).await;
    let agent = seed_agent(&store, &ws).await;
    let (conversation, message) = seed_discussion(&api, &store, &ws).await;
    for method in ["discussion.stopAgent", "discussion.retryAgent"] {
        assert_eq!(
            request_role::label(method),
            Some(RequestLabel::OwnerOnly),
            "{method}"
        );
        let params = json!({
            "workspaceId": ws, "conversationId": conversation, "messageId": message,
            "agentId": agent, "attempt": 1,
        });
        let (_reply, counts) =
            scoped_call_as(&api, primary_human(&store).await, method, params).await;
        assert!(
            counts.owner_local.contains(&"delivery_tasks"),
            "{method} no longer runs in a delivery task: {counts:?}"
        );
    }
}

/// The accepted `home_setup_status` read is the one-row membership attach
/// (the row a workspace write replies with): another reader of the setup
/// status (`workspace.list`'s rows) still trips `home_setups` inside the
/// scope.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_row_attach_accepts_the_home_setup_read() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("home-setup");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let api = services(&store);
    let ws = seed_workspace(&store).await;
    seed_home(&store, &ws).await;
    let (reply, counts) = scoped_call(&api, "workspace.list", json!({})).await;
    result(&reply);
    assert!(counts.owner_local.contains(&"home_setups"), "{counts:?}");
    assert!(
        !counts.accepted.contains(&"home_setup_status"),
        "{counts:?}"
    );
    let (reply, counts) = scoped_call(
        &api,
        "workspace.dismissAttention",
        json!({ "workspaceId": ws }),
    )
    .await;
    result(&reply);
    assert!(counts.accepted.contains(&"home_setup_status"), "{counts:?}");
    assert!(!counts.owner_local.contains(&"home_setups"), "{counts:?}");
}

/// The writes of slice 5, each held right after its scope opens in process
/// 1 while process 2 takes the tenant over: on release the write is refused
/// with `NotOwner` from process 1's fence, and process 2 reads the host
/// invite still open, the seen marker unmoved, or the storage unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scoped_slice_5_writes_are_refused_after_a_takeover() {
    let Some(pool) = pool().await else { return };
    for method in [
        "host.invite.revoke",
        "agent.markSeen",
        "app.storage.set",
        "app.storage.delete",
    ] {
        let tenant = tenant("slice5-takeover");
        let (store_1, _lease_1) = open_owned(&pool, &tenant, "process-1", SHORT_TTL).await;
        let ws = seed_workspace(&store_1).await;
        let api_1 = services(&store_1);
        let fixture = fixture(method, &api_1, &store_1, &ws).await;
        let caller = fixture_caller(method, &api_1, &store_1).await;

        let park = PausePoint::new("scoped slice 5 write");
        let log = ScopeLog::default();
        let mut write = tokio::spawn({
            let (park, params) = (park.clone(), fixture.params.clone());
            scope(log.clone(), async move {
                park.pause().await;
                call_as(&api_1, caller, method, params).await
            })
        });
        assert!(park.reached(&mut write).await.is_none(), "{method}");

        wait_for_expiry(&pool, &tenant).await;
        let (store_2, _lease_2) = open_owned(&pool, &tenant, "process-2", LONG_TTL).await;
        park.release();
        let reply = write.await.expect("the write task");

        assert_eq!(
            reply["error"]["code"],
            json!(-32603),
            "{method}: refused as NotOwner: {reply}"
        );
        assert!(
            reply["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains("not the tenant owner")),
            "{method}: the refusal is NotOwner, not another internal error: {reply}"
        );
        assert!(
            store_1
                .tenant_fence()
                .expect("process 1's claim")
                .is_fenced(),
            "{method}: the refusal came from process 1's fence"
        );
        let counts = log.counts();
        assert!(counts.writes_opened >= 1, "{method}: {counts:?}");
        assert!(counts.owner_writes.is_empty(), "{method}: {counts:?}");
        match fixture.effect {
            Effect::HostInviteRevoked(id) => {
                let row = store_2.get_host_invite(&id).await.unwrap().unwrap();
                assert!(row.revoked_at.is_none(), "{method}: the invite is open");
            }
            Effect::SeenMarker(agent, message) => {
                let session = store_2.get_agent_session_summary(&agent).await.unwrap();
                assert_ne!(
                    session.last_seen_message_id(),
                    Some(message.as_str()),
                    "{method}: the marker did not move"
                );
            }
            Effect::AppStorage(app, key, _) => {
                // The set wrote no row; the delete left the seeded one.
                let want = (method == "app.storage.delete").then(|| "1".to_owned());
                assert_eq!(
                    store_2.app_storage_get(app, key).await.unwrap(),
                    want,
                    "{method}: the storage is unchanged"
                );
            }
            _ => unreachable!("{method}"),
        }
    }
}

/// The accepted `app_session` read is the storage writes' alone: an app's
/// storage read (`app.storage.get`) still trips `apps` inside the scope,
/// while `app.storage.set` records only the accepted gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_app_storage_writes_accept_the_session_read() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("app-session");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let api = services(&store);
    let app = fixture_app("app.storage.set");
    seed_app(&api, &store, app).await;
    let caller = app_caller(&api, app).await;
    let (reply, counts) = scoped_call_as(
        &api,
        caller.clone(),
        "app.storage.get",
        json!({ "key": "k" }),
    )
    .await;
    result(&reply);
    assert!(counts.owner_local.contains(&"apps"), "{counts:?}");
    assert!(!counts.accepted.contains(&"app_session"), "{counts:?}");
    let (reply, counts) = scoped_call_as(
        &api,
        caller,
        "app.storage.set",
        json!({ "key": "k", "value": 1 }),
    )
    .await;
    result(&reply);
    assert!(counts.accepted.contains(&"app_session"), "{counts:?}");
    assert!(counts.owner_local.is_empty(), "{counts:?}");
}

/// A storage write by a session that outlived its app's uninstall (as a
/// session in another process would: the uninstall ends only its own
/// process's sessions) is refused, and leaves no row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn app_storage_write_after_an_uninstall_elsewhere_is_refused() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("app-uninstall");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let api = services(&store);
    let app = fixture_app("app.storage.set");
    seed_app(&api, &store, app).await;
    let caller = app_caller(&api, app).await;
    // The uninstall's store write, as another process commits it.
    assert!(store.delete_app(app).await.unwrap());
    let (reply, _) = scoped_call_as(
        &api,
        caller,
        "app.storage.set",
        json!({ "key": "k", "value": 1 }),
    )
    .await;
    assert!(
        reply["error"]["data"]["detail"] == "app session ended",
        "refused as an ended session: {reply}"
    );
    assert_eq!(store.app_storage_get(app, "k").await.unwrap(), None);
}

/// Change `app_id`'s stored record as another process's `app.revoke` or
/// bundle update commits it: that process ends only its own sessions, so a
/// session here outlives the change.
async fn change_app_record_elsewhere(store: &Store, app_id: &str, change: &str) {
    let json = store
        .get_app_record(app_id)
        .await
        .unwrap()
        .expect("the app record");
    let mut record: Value = serde_json::from_str(&json).unwrap();
    match change {
        "revoke" => record["approval"]["status"] = json!("revoked"),
        "update" => {
            let hash = "f".repeat(64);
            record["bundleHash"] = json!(hash);
            record["approval"]["bundleHash"] = json!(hash);
        }
        other => panic!("{other}"),
    }
    store
        .put_app_record(app_id, &record.to_string(), &intent_core::now_iso())
        .await
        .unwrap();
}

/// A storage write (set or delete) by a session whose grant another process
/// revoked or replaced (a new bundle) is refused inside the write, and
/// changes no row: the session must hold the app's current approval.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn app_storage_writes_after_a_revoke_or_update_elsewhere_are_refused() {
    let Some(pool) = pool().await else { return };
    for change in ["revoke", "update"] {
        for method in ["app.storage.set", "app.storage.delete"] {
            let tenant = tenant("app-grant");
            let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
            let api = services(&store);
            let app = fixture_app(method);
            seed_app(&api, &store, app).await;
            let caller = app_caller(&api, app).await;
            result(
                &call_as(
                    &api,
                    caller.clone(),
                    "app.storage.set",
                    json!({ "key": "k", "value": 1 }),
                )
                .await,
            );
            change_app_record_elsewhere(&store, app, change).await;
            let params = if method == "app.storage.set" {
                json!({ "key": "k", "value": 2 })
            } else {
                json!({ "key": "k" })
            };
            let (reply, _) = scoped_call_as(&api, caller, method, params).await;
            assert!(
                reply["error"]["data"]["detail"] == "app session ended",
                "{change} {method}: refused as an ended session: {reply}"
            );
            assert_eq!(
                store.app_storage_get(app, "k").await.unwrap().as_deref(),
                Some("1"),
                "{change} {method}: the row is unchanged"
            );
        }
    }
}

/// A second process's `Services` over a request store handle of `tenant`,
/// served as a replica (stage D) of the lease `holder` holds: empty owner
/// memory, no agent manager.
async fn replica_services(pool: &PgPool, tenant: &str, process: &str, holder: &str) -> Services {
    let store = Store::open_postgres_request_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        process,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open a request handle");
    let (_holder, watching) = tokio::sync::watch::channel(Some(holder.to_owned()));
    services(&store).with_replica(intent_services::replica::ReplicaState::new(watching))
}

/// The accepted gates a request-safe write may still reach on a replica:
/// the per-process event bus (request-reply only).
const REPLICA_ACCEPTED_EVENT_GATES: &[&str] = &["event_writer", "event_fanout"];

/// One `drafts.*` frame through the connection's fast path, inside a fresh
/// request-write scope, with what the scope logged.
async fn scoped_draft_frame(
    api: &Services,
    client: &mut Option<intent_core::ClientId>,
    method: &str,
    params: Value,
) -> (Value, ScopeCounts) {
    let frame =
        json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }).to_string();
    let log = ScopeLog::default();
    let reply = scope(
        log.clone(),
        with_caller(
            Caller::Daemon,
            intent_transport::drafts_fast_path(api, client, &frame),
        ),
    )
    .await
    .expect("a reply");
    (
        serde_json::from_str(&reply).expect("a JSON reply"),
        log.counts(),
    )
}

/// `drafts.set` and `drafts.clear` are request-safe fast-path writes
/// (`request_role::REQUEST_SAFE_FAST_PATHS`): driven through the fast path
/// inside the scope, on an owner and on a replica, each opens a write
/// (the anonymous connection's placeholder client row, then the draft),
/// reaches no owner-only store work and no process-local gate, hands work
/// only to the event bus, and stores (or clears) the draft.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn draft_writes_touch_only_shared_gates() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("drafts");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let owner = services(&store);
    let replica = replica_services(&pool, &tenant, "replica", "owner").await;
    for (who, api) in [("owner", &owner), ("replica", &replica)] {
        let ws = seed_workspace(&store).await;
        let agent = seed_agent(&store, &ws).await;
        let mut client = None;
        for (method, params) in [
            (
                "drafts.set",
                json!({ "workspaceId": ws, "agentId": agent, "text": "half a thought",
                        "attachments": [{ "name": "a.png" }] }),
            ),
            (
                "drafts.set",
                json!({ "workspaceId": ws, "agentId": agent, "text": "a whole thought" }),
            ),
            (
                "drafts.clear",
                json!({ "workspaceId": ws, "agentId": agent }),
            ),
        ] {
            let (reply, counts) = scoped_draft_frame(api, &mut client, method, params).await;
            assert_eq!(reply["result"]["ok"], true, "{who} {method}: {reply}");
            assert!(counts.writes_opened >= 1, "{who} {method}: {counts:?}");
            assert!(counts.owner_writes.is_empty(), "{who} {method}: {counts:?}");
            assert!(counts.owner_local.is_empty(), "{who} {method}: {counts:?}");
            for gate in &counts.accepted {
                assert!(
                    REPLICA_ACCEPTED_EVENT_GATES.contains(gate),
                    "{who} {method}: {gate}: {counts:?}"
                );
            }
            let stored = store
                .get_draft(&ws, &agent, client.as_ref().expect("a minted client"))
                .await
                .expect("read the draft");
            if method == "drafts.clear" {
                assert!(stored.is_none(), "{who}: cleared");
            } else {
                let draft = stored.expect("stored");
                let text = draft.text.clone();
                assert!(
                    text == "half a thought" || text == "a whole thought",
                    "{who}: {text}"
                );
                if text == "half a thought" {
                    assert_eq!(draft.attachments, Some(json!([{ "name": "a.png" }])));
                } else {
                    assert_eq!(draft.attachments, None, "{who}: replaced");
                }
            }
        }
    }
    let totals = replica.replica().expect("a replica").scope_totals();
    assert_eq!(totals.owner_local(), 0);
    assert_eq!(totals.owner_writes(), 0);
}

/// Process 1 serves `drafts.set` through the fast path inside the scope and
/// is held right after the scope opens; process 2 takes the tenant over;
/// on release, process 1's draft write is refused with `NotOwner` and the
/// stored draft is unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scoped_draft_write_is_refused_after_a_takeover() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("draft-takeover");
    let (store_1, _lease_1) = open_owned(&pool, &tenant, "process-1", SHORT_TTL).await;
    let ws = seed_workspace(&store_1).await;
    let agent = seed_agent(&store_1, &ws).await;
    let api_1 = services(&store_1);
    let mut client = None;
    let (reply, _) = scoped_draft_frame(
        &api_1,
        &mut client,
        "drafts.set",
        json!({ "workspaceId": ws, "agentId": agent, "text": "before" }),
    )
    .await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    let client = client.expect("a minted client");

    let park = PausePoint::new("scoped drafts.set");
    let mut write = tokio::spawn({
        let (park, ws, agent, client) = (park.clone(), ws.clone(), agent.clone(), client.clone());
        async move {
            park.pause().await;
            let mut client = Some(client);
            scoped_draft_frame(
                &api_1,
                &mut client,
                "drafts.set",
                json!({ "workspaceId": ws, "agentId": agent, "text": "after" }),
            )
            .await
        }
    });
    assert!(park.reached(&mut write).await.is_none());

    wait_for_expiry(&pool, &tenant).await;
    let (store_2, _lease_2) = open_owned(&pool, &tenant, "process-2", LONG_TTL).await;
    park.release();
    let (reply, counts) = write.await.expect("the write task");

    assert_eq!(
        reply["error"]["code"],
        json!(-32603),
        "refused as NotOwner: {reply}"
    );
    assert!(counts.writes_opened >= 1, "{counts:?}");
    assert!(counts.owner_writes.is_empty(), "{counts:?}");
    assert!(store_1
        .tenant_fence()
        .expect("process 1's claim")
        .is_fenced());
    let stored = store_2
        .get_draft(&ws, &agent, &client)
        .await
        .expect("read the draft")
        .expect("the draft is still there");
    assert_eq!(stored.text, "before", "the stored draft is unchanged");
}

/// Every read a replica serves (`replica_gate::REPLICA_READS`), run through
/// the router on a replica `Services` inside the scope, succeeds and reads
/// only the store: it opens no write and reaches no owner-only store work,
/// no process-local gate and no accepted owner-local state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replica_reads_touch_only_the_store() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("replica-reads");
    let (store, _lease) = open_owned(&pool, &tenant, "owner", LONG_TTL).await;
    let seed = seed_reads(&services(&store), &store).await;
    let replica = replica_services(&pool, &tenant, "replica", "owner").await;

    let mut failures = Vec::new();
    for (method, _) in intent_transport::replica_gate::REPLICA_READS {
        let (caller, params) = read_call(method, &seed);
        let caller = match caller {
            ReadCaller::Daemon => Caller::Daemon,
            ReadCaller::Human => primary_human(&store).await,
            ReadCaller::App => app_caller(&replica, READ_APP).await,
        };
        let (reply, counts) = scoped_call_as(&replica, caller, method, params).await;
        let mut problems = Vec::new();
        if reply.get("error").is_some() {
            problems.push(format!("error reply {reply}"));
        }
        if counts.writes_opened > 0 || !counts.owner_writes.is_empty() {
            problems.push("wrote".to_owned());
        }
        if !counts.owner_local.is_empty() || !counts.accepted.is_empty() {
            problems.push("read owner-local state".to_owned());
        }
        if !problems.is_empty() {
            failures.push(format!("{method}: {}; {counts:?}", problems.join("; ")));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    let totals = replica.replica().expect("a replica").scope_totals();
    assert_eq!(totals.owner_local(), 0);
    assert_eq!(totals.owner_writes(), 0);
}
