//! Publish narrow committed projections once, independent of client count.
use super::EventBus;
use crate::stack_frame::boxed_await;
use intent_core::{
    events::{NOTE_DELETED, TASK_UPDATED, WORKSPACE_TASK_STATS_CHANGED},
    Error, Event, NoteId, Result, TaskListResult,
};
use intent_store::NewEvent;
use std::collections::HashMap;

impl EventBus {
    /// Runs under the deep `workspace.create` and agent-delivery poll frames,
    /// so its store and publish awaits are built off-frame with
    /// [`boxed_await`] (see `crate::stack_frame`; guard:
    /// `tests::workspace_create_stack`).
    pub(super) async fn publish_note_and_task_changes(&self, source: &NewEvent) -> Result<Event> {
        // Hold through reads AND publications. Concurrent mutation notifications
        // can coalesce into current state, but an older read cannot publish last.
        // Across processes (a shared store) the baseline row's
        // compare-and-swap gives the same guarantee; this lock then only
        // keeps this process's publications from racing for it.
        let mut baseline = self.task_event_baselines.lock(&source.workspace_id).await;
        let mut event = source.clone();
        let mut is_task = false;
        if source.event_type != NOTE_DELETED {
            if let Some(id) = source
                .data
                .get("noteId")
                .and_then(serde_json::Value::as_str)
            {
                let note_id = NoteId::from(id);
                match boxed_await(|| self.store.get_note_metadata(&source.workspace_id, &note_id))
                    .await
                {
                    Ok(note) => {
                        is_task = note.metadata.task.is_some();
                        let mut metadata = serde_json::to_value(&note)
                            .map_err(|e| Error::Internal(format!("encode note metadata: {e}")))?;
                        metadata
                            .as_object_mut()
                            .expect("note object")
                            .remove("content");
                        // Explicit empty metadata clears a former task marker.
                        metadata["metadata"] = serde_json::to_value(&note.metadata)
                            .map_err(|e| Error::Internal(format!("encode task metadata: {e}")))?;
                        event.data["note"] = metadata;
                    }
                    Err(Error::NotFound(_)) => {}
                    Err(error) => tracing::warn!(%error, "note event metadata unavailable"),
                }
            }
        }
        if self.store.shares_task_baselines() {
            let seen = baseline.is_some();
            let (published, committed) =
                boxed_await(|| self.publish_shared_projection(source, event, is_task, seen))
                    .await?;
            if committed.is_some() {
                *baseline = committed;
            }
            return Ok(published);
        }
        let previous = baseline.as_ref();
        let current = if affects_tasks(source, is_task, previous) {
            self.current_tasks(source).await
        } else {
            None
        };
        if let Some(current) = &current {
            add_unmet_depends_on(&mut event, source, current);
        }
        let published = boxed_await(|| self.publish_raw(&event)).await?;
        let Some(current) = current else {
            return Ok(published);
        };
        for projection in projection_events(source, previous, &current) {
            boxed_await(|| self.publish_raw(&projection)).await?;
        }
        *baseline = Some(current);
        Ok(published)
    }

    /// [`Self::publish_note_and_task_changes`] on a store other processes
    /// share: the baseline is the store's row, and the projection's events
    /// commit with its replacement ([`intent_store::Store::commit_task_projection`]).
    /// A replacement that loses to another process's reads the new baseline
    /// and diffs again; the note event itself is published once. Returns the
    /// note event and the snapshot this call committed, if any.
    ///
    /// `seen`: this process saw the shared baseline (it seeded or read it
    /// before a write). Until then it diffs against no baseline, so it
    /// publishes every task, as when a pre-mutation capture failed: a seed
    /// it could not store may have been stored by another process after
    /// this process's write, and a diff against that would publish nothing
    /// for the write.
    async fn publish_shared_projection(
        &self,
        source: &NewEvent,
        mut event: NewEvent,
        is_task: bool,
        seen: bool,
    ) -> Result<(Event, Option<TaskListResult>)> {
        let workspace = &source.workspace_id;
        let mut published = None;
        let mut committed = None;
        let mut settled = false;
        for _ in 0..SHARED_PROJECTION_ATTEMPTS {
            let shared = match boxed_await(|| self.store.task_projection_baseline(workspace)).await
            {
                Ok(shared) => shared,
                Err(error) => {
                    tracing::warn!(%error, "task event baseline unavailable");
                    settled = true;
                    break;
                }
            };
            let stored = shared.as_ref().map(|s| &s.snapshot);
            let current = if affects_tasks(source, is_task, stored) {
                self.current_tasks(source).await
            } else {
                None
            };
            if published.is_none() {
                if let Some(current) = &current {
                    add_unmet_depends_on(&mut event, source, current);
                }
                published = Some(boxed_await(|| self.publish_raw(&event)).await?);
            }
            let Some(current) = current else {
                settled = true;
                break;
            };
            let previous = if seen { stored } else { None };
            let stamp = self.append_stamp().await?;
            let projections: Vec<_> = projection_events(source, previous, &current)
                .into_iter()
                .map(|projection| stamp.stamped(projection))
                .collect();
            // Swap even with no events: the version must move, or a projection
            // another process read before this one could still swap the old
            // version and land its older state after this read.
            #[cfg(any(test, feature = "test-hooks"))]
            self.projection_commit_parked().await;
            match boxed_await(|| {
                self.store.commit_task_projection(
                    workspace,
                    shared.as_ref().map(|s| s.version),
                    &current,
                    &projections,
                    std::sync::Arc::new(self.clone()),
                )
            })
            .await
            {
                Ok(true) => {
                    committed = Some(current);
                    settled = true;
                    break;
                }
                Ok(false) => {}
                // The workspace is gone: nothing to project.
                Err(Error::NotFound(_)) => {
                    settled = true;
                    break;
                }
                Err(error) => {
                    tracing::warn!(%error, "task event projection not stored");
                    settled = true;
                    break;
                }
            }
        }
        if !settled {
            // Every round lost to another process's projection. Each of those
            // carries the state up to its own read, which may precede this
            // write's commit; the next projection of the workspace diffs
            // against the latest stored one and carries this write's change.
            tracing::warn!(
                workspace_id = %workspace,
                attempts = SHARED_PROJECTION_ATTEMPTS,
                "task event projection gave up after losing every baseline swap"
            );
        }
        let published = match published {
            Some(published) => published,
            None => boxed_await(|| self.publish_raw(&event)).await?,
        };
        Ok((published, committed))
    }

    async fn current_tasks(&self, source: &NewEvent) -> Option<TaskListResult> {
        match boxed_await(|| self.store.list_workspace_tasks(&source.workspace_id, None)).await {
            Ok(snapshot) => Some(snapshot),
            Err(error) => {
                tracing::warn!(%error, "task event projection unavailable");
                None
            }
        }
    }
}

/// How many times a projection re-reads the shared baseline after another
/// process replaced it first. Each lost round means another projection of
/// the workspace committed in between.
const SHARED_PROJECTION_ATTEMPTS: usize = 8;

/// Whether `source` can change the workspace's task projection.
fn affects_tasks(source: &NewEvent, is_task: bool, previous: Option<&TaskListResult>) -> bool {
    let id = source
        .data
        .get("noteId")
        .and_then(serde_json::Value::as_str);
    is_task
        || id == Some("spec")
        || previous.is_some_and(|p| {
            p.tasks.iter().any(|task| {
                Some(task.id.as_str()) == id
                    // Deleting an ordinary parent detaches task children
                    // through the store trigger, without child note events.
                    || (source.event_type == NOTE_DELETED
                        && task
                            .parent_id
                            .as_ref()
                            .is_some_and(|parent| Some(parent.as_str()) == id))
            })
        })
}

/// Put the task's `unmetDependsOn` from `current` on the note event.
fn add_unmet_depends_on(event: &mut NewEvent, source: &NewEvent, current: &TaskListResult) {
    let id = source
        .data
        .get("noteId")
        .and_then(serde_json::Value::as_str);
    if let Some(task) = current.tasks.iter().find(|t| Some(t.id.as_str()) == id) {
        if let Some(note) = event.data.get_mut("note") {
            note["metadata"]["task"]["unmetDependsOn"] = serde_json::json!(task.unmet_depends_on);
        }
    }
}

/// The projection events from `previous` to `current`: changed and removed
/// tasks, and the statistics when they changed.
fn projection_events(
    source: &NewEvent,
    previous: Option<&TaskListResult>,
    current: &TaskListResult,
) -> Vec<NewEvent> {
    let old_tasks: HashMap<_, _> = previous
        .into_iter()
        .flat_map(|p| &p.tasks)
        .map(|t| (&t.id, t))
        .collect();
    let current_ids: std::collections::HashSet<_> = current.tasks.iter().map(|t| &t.id).collect();
    let tasks: Vec<_> = current
        .tasks
        .iter()
        .filter(|t| old_tasks.get(&t.id).copied() != Some(*t))
        .collect();
    let removed: Vec<_> = previous
        .into_iter()
        .flat_map(|p| &p.tasks)
        .filter(|t| !current_ids.contains(&t.id))
        .map(|t| &t.id)
        .collect();
    let mut events = Vec::new();
    if !tasks.is_empty() || !removed.is_empty() {
        events.push(projection_event(
            source,
            TASK_UPDATED,
            serde_json::json!({
                "workspaceId": source.workspace_id,
                "tasks": tasks,
                "removedIds": removed,
            }),
        ));
    }
    // Writes capture a pre-mutation baseline. A notification without a
    // preceding write can initialize one, but unknown counts are not a
    // statistics change (including after restart).
    if previous.is_some_and(|p| p.stats != current.stats) {
        events.push(projection_event(
            source,
            WORKSPACE_TASK_STATS_CHANGED,
            serde_json::json!({
                "workspaceId": source.workspace_id,
                "taskStats": current.stats,
            }),
        ));
    }
    events
}

fn projection_event(source: &NewEvent, event_type: &str, data: serde_json::Value) -> NewEvent {
    NewEvent {
        event_type: event_type.into(),
        timestamp: intent_core::now_iso(),
        data,
        ..source.clone()
    }
}
