//! Workspace-level removal (`workspace.members.remove`, `.leave`, the
//! archive guest sweep) is fenced against the removed person's in-flight
//! instructions, like host removal (intent-hq/intent#10578).
//!
//! Failure cases:
//! 1. The guest's send passed its member check under the read admission;
//!    the removal commits and sweeps without waiting; the send then queues
//!    an instruction nobody sweeps (for every removal path).
//! 2. The sweep runs outside `agent_queue_persist_gate`, so the removal
//!    commits while a queue persist is in flight.
//! 3. A queued entry that escaped the sweep (a late snapshot, another
//!    process) is delivered: the drain backstop checks only host revocation.
//! 4. A removal started inside the caller's own admission scope waits on
//!    its own read guard forever.

use std::time::Duration;

use super::tests::{fixture, Role};
use super::*;
use crate::test_support::capability_fixtures::Fixture;
use crate::tests::TempDb;
use intent_core::{now_iso, with_caller, AgentId, WorkspaceApi};
use intentd_test_support::test_timeout;

#[derive(Debug, Clone, Copy)]
enum Removal {
    Remove,
    Leave,
    Archive,
}

const REMOVALS: [Removal; 3] = [Removal::Remove, Removal::Leave, Removal::Archive];

async fn agent(f: &Fixture) -> AgentId {
    let id = AgentId::new();
    let session: intent_core::AgentSession = serde_json::from_value(json!({
        "id": id, "workspaceId": f.ws, "name": "Queue probe", "status": "idle",
        "createdAt": now_iso(), "updatedAt": now_iso()
    }))
    .unwrap();
    f.services
        .store
        .insert_agent_session(&session)
        .await
        .unwrap();
    id
}

fn remove(f: &Fixture, how: Removal) -> tokio::task::JoinHandle<Result<()>> {
    let services = f.services.clone();
    let ws = f.ws.clone();
    let collaborator = f.collaborator.clone();
    let owner = f.caller(Role::Owner);
    let guest = f.caller(Role::Collaborator);
    tokio::spawn(async move {
        match how {
            Removal::Remove => {
                with_caller(owner, services.workspace_members_remove(ws, collaborator))
                    .await
                    .map(drop)
            }
            Removal::Leave => with_caller(guest, services.workspace_members_leave(ws))
                .await
                .map(drop),
            Removal::Archive => with_caller(owner, services.archive_workspace(ws, None))
                .await
                .map(drop),
        }
    })
}

async fn queue(f: &Fixture, id: &AgentId, as_role: Role, content: &str) -> Result<Value> {
    with_caller(
        f.caller(as_role),
        f.services
            .agent_queue_message(id.clone(), content.into(), None, None, None),
    )
    .await
}

/// In-memory and durable queue contents, in order.
async fn contents(f: &Fixture, id: &AgentId) -> (Vec<String>, Vec<String>) {
    let live = f
        .services
        .agent_queues
        .lock()
        .unwrap()
        .get(id)
        .into_iter()
        .flatten()
        .map(|m| m.content.clone())
        .collect();
    let durable = f
        .services
        .store
        .load_all_agent_queues()
        .await
        .unwrap()
        .into_iter()
        .filter(|row| &row.agent_id == id)
        .map(|row| {
            row.payload["content"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect();
    (live, durable)
}

/// Failure case 1: an instruction admitted before the removal is either
/// swept by it or refused; it is never left queued after the removal.
#[tokio::test]
async fn workspace_removal_sweeps_an_instruction_admitted_before_it() {
    for how in REMOVALS {
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        let id = agent(&f).await;
        queue(&f, &id, Role::Owner, "owner survives").await.unwrap();
        let (reached, release) = f.services.instruction_admitted_pause.arm();
        let services = f.services.clone();
        let guest = f.caller(Role::Collaborator);
        let agent_id = id.clone();
        let send = tokio::spawn(with_caller(guest, async move {
            services
                .agent_queue_message(agent_id, "guest removed".into(), None, None, None)
                .await
        }));
        reached.await.unwrap();
        let mut removal = remove(&f, how);
        // Removal may not finish while the admitted send is in flight. When
        // it does not fence, it finishes here and the send queues after it.
        let early =
            tokio::time::timeout(test_timeout(Duration::from_millis(500)), &mut removal).await;
        let _ = release.send(());
        let _ = send.await.unwrap();
        let removal = match early {
            Ok(done) => done,
            Err(_) => removal.await,
        };
        removal
            .unwrap()
            .unwrap_or_else(|e| panic!("{how:?}: {e:?}"));
        let (live, durable) = contents(&f, &id).await;
        assert_eq!(live, ["owner survives"], "{how:?} in-memory queue");
        assert_eq!(durable, ["owner survives"], "{how:?} durable queue");
    }
}

/// Failure case 2: the removal commits under the queue persist gate, so no
/// in-flight snapshot persist can interleave with the commit and sweep.
#[tokio::test]
async fn workspace_removal_commits_under_the_queue_persist_gate() {
    for how in [Removal::Remove, Removal::Leave] {
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        let gate = (*f.services.agent_queue_persist_gate).clone();
        let held = gate.lock().await;
        let removal = remove(&f, how);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let role = f
            .services
            .store
            .get_workspace_member_role(&f.ws, &f.collaborator)
            .await
            .unwrap();
        drop(held);
        removal.await.unwrap().unwrap();
        assert!(
            role.is_some(),
            "{how:?} committed while a queue persist held the gate"
        );
        assert_eq!(
            f.services
                .store
                .get_workspace_member_role(&f.ws, &f.collaborator)
                .await
                .unwrap(),
            None
        );
    }
}

/// Failure case 3: the drain backstop discards a removed guest's queued
/// instruction that escaped the sweep, and keeps everyone else's.
#[tokio::test]
async fn drain_backstop_discards_instructions_of_a_removed_guest() {
    let tmp = TempDb::new();
    let f = fixture(&tmp).await;
    let id = agent(&f).await;
    queue(&f, &id, Role::Owner, "owner survives").await.unwrap();
    queue(&f, &id, Role::Collaborator, "guest removed")
        .await
        .unwrap();
    // The commit without the sweep: what a late snapshot or another
    // process leaves behind.
    assert!(f
        .services
        .store
        .remove_workspace_guest(&f.ws, &f.collaborator)
        .await
        .unwrap());
    f.services.discard_revoked_instructions(&id).await.unwrap();
    let (live, durable) = contents(&f, &id).await;
    assert_eq!(live, ["owner survives"]);
    assert_eq!(durable, ["owner survives"]);
}

/// Failure case 4: a removal inside the caller's own admission scope is
/// refused instead of waiting on its own read guard.
#[tokio::test]
async fn workspace_removal_inside_an_admission_scope_is_refused_not_deadlocked() {
    for how in [Removal::Remove, Removal::Leave] {
        let tmp = TempDb::new();
        let f = fixture(&tmp).await;
        let services = f.services.clone();
        let (ws, collaborator) = (f.ws.clone(), f.collaborator.clone());
        let (owner, guest) = (f.caller(Role::Owner), f.caller(Role::Collaborator));
        let nested = f.services.instruction_admission(async move {
            match how {
                Removal::Leave => with_caller(guest, services.workspace_members_leave(ws))
                    .await
                    .map(drop),
                _ => with_caller(owner, services.workspace_members_remove(ws, collaborator))
                    .await
                    .map(drop),
            }
        });
        let outcome = tokio::time::timeout(test_timeout(Duration::from_secs(10)), nested)
            .await
            .unwrap_or_else(|_| panic!("{how:?} deadlocked inside an admission scope"));
        assert!(outcome.is_err(), "{how:?}: {outcome:?}");
        assert!(f
            .services
            .store
            .get_workspace_member_role(&f.ws, &f.collaborator)
            .await
            .unwrap()
            .is_some());
    }
}

/// Archive inside the caller's own admission scope still archives: its
/// tail runs on another task, so it skips the post-fence sweep (the drain
/// backstop covers late entries) instead of waiting on the caller's guard.
#[tokio::test]
async fn archive_inside_an_admission_scope_completes_not_deadlocked() {
    let tmp = TempDb::new();
    let f = fixture(&tmp).await;
    let services = f.services.clone();
    let ws = f.ws.clone();
    let owner = f.caller(Role::Owner);
    let nested = f.services.instruction_admission(async move {
        with_caller(owner, services.archive_workspace(ws, None)).await
    });
    let outcome = tokio::time::timeout(test_timeout(Duration::from_secs(10)), nested)
        .await
        .unwrap_or_else(|_| panic!("archive deadlocked inside an admission scope"));
    outcome.unwrap();
    assert_eq!(
        f.services
            .store
            .get_workspace_member_role(&f.ws, &f.collaborator)
            .await
            .unwrap(),
        None
    );
}
