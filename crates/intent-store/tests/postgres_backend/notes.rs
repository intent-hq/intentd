//! Notes, versions, tasks, comments, drafts, line attribution, search and
//! the retired paging cleanup on both backends. Every body uses fixed ids,
//! leaves its rows behind and asserts exact values from an empty start, so a
//! Postgres statement without its tenant filter fails the subject run.

use intent_core::{
    AgentId, AuthorType, ClientId, Comment, CommentAnchor, CommentStatus, CommentType, ContentType,
    Error, LineAttributionData, Note, NoteId, NoteMetadata, NoteVersionAuthor, NoteVisibility,
    TaskMetadata, TaskStatus, WorkspaceId,
};
use intent_store::note_paging_cleanup::{NotePagingCleanupPolicy, RetiredNotePagingStep};
use intent_store::{NoteFtsOptions, Store};

use crate::harness::{open, parity_test, sqlite_store, tenant_rows, test_db};

const WS: &str = "__chief__";

fn ws() -> WorkspaceId {
    WorkspaceId(WS.into())
}

fn nid(id: &str) -> NoteId {
    NoteId(id.into())
}

fn note(id: &str, title: &str, content: &str, at: &str) -> Note {
    Note {
        id: nid(id),
        workspace_id: ws(),
        title: title.into(),
        content: content.into(),
        content_type: ContentType::Markdown,
        tags: vec!["t1".into()],
        is_pinned: false,
        is_archived: false,
        is_default: false,
        parent_id: None,
        visibility: NoteVisibility::Workspace,
        metadata: NoteMetadata::default(),
        created_at: at.into(),
        rev: 0,
        updated_at: at.into(),
    }
}

fn task(id: &str, parent: Option<&str>, status: TaskStatus, at: &str) -> Note {
    let mut n = note(id, &format!("Task {id}"), "", at);
    n.parent_id = parent.map(nid);
    n.metadata.task = Some(TaskMetadata {
        status,
        depends_on: vec![nid("t-dep")],
        ..TaskMetadata::default()
    });
    n
}

fn author() -> NoteVersionAuthor {
    NoteVersionAuthor {
        id: "u1".into(),
        name: "User".into(),
        author_type: "user".into(),
    }
}

fn comment(id: &str, thread: &str, note_id: &str, at: &str) -> Comment {
    Comment {
        id: id.into(),
        thread_id: thread.into(),
        note_id: Some(nid(note_id)),
        kind: CommentType::Comment,
        content: format!("body {id}"),
        author: "alice".into(),
        author_type: AuthorType::User,
        author_principal_id: None,
        author_identity: None,
        status: CommentStatus::Open,
        parent_id: None,
        anchor: Some(CommentAnchor::default()),
        anchor_text: Some("anchor".into()),
        anchor_before: None,
        anchor_after: None,
        suggestion_original: None,
        suggestion_proposed: None,
        agent_id: None,
        is_orphaned: None,
        created_at: at.into(),
        updated_at: at.into(),
    }
}

fn ids(notes: &[Note]) -> Vec<&str> {
    notes.iter().map(|n| n.id.as_str()).collect()
}

async fn notes_crud(store: &Store, tenant: &str) {
    assert!(store.list_all_notes().await.unwrap().is_empty());
    assert_eq!(store.max_note_updated_at(&ws()).await.unwrap(), None);
    assert!(!store.note_exists(&ws(), &nid("n1")).await.unwrap());

    store
        .insert_note(&note("n2", "Two", "second", "2026-01-02T00:00:00Z"))
        .await
        .unwrap();
    store
        .insert_note(&note("n1", "One", "first", "2026-01-01T00:00:00Z"))
        .await
        .unwrap();
    assert!(store.note_exists(&ws(), &nid("n1")).await.unwrap());
    assert_eq!(ids(&store.list_notes(&ws()).await.unwrap()), ["n1", "n2"]);
    assert_eq!(ids(&store.list_all_notes().await.unwrap()), ["n1", "n2"]);
    let got = store.get_note(&ws(), &nid("n1")).await.unwrap();
    assert_eq!(got, note("n1", "One", "first", "2026-01-01T00:00:00Z"));
    let meta = store.get_note_metadata(&ws(), &nid("n1")).await.unwrap();
    assert_eq!((meta.content.as_str(), meta.title.as_str()), ("", "One"));
    assert_eq!(
        store.max_note_updated_at(&ws()).await.unwrap().as_deref(),
        Some("2026-01-02T00:00:00Z")
    );
    let other = WorkspaceId("ws-none".into());
    let by_ws = store
        .max_note_updated_at_by_workspace(&[ws(), other.clone()])
        .await
        .unwrap();
    assert_eq!(by_ws.len(), 1);
    assert_eq!(by_ws[&ws()], "2026-01-02T00:00:00Z");
    assert!(matches!(
        store.get_note(&other, &nid("n1")).await,
        Err(Error::NotFound(_))
    ));

    assert!(matches!(
        store
            .delete_note_versioned(&ws(), &nid("n2"), Some(7))
            .await,
        Err(Error::Conflict { .. })
    ));
    store
        .delete_note_versioned(&ws(), &nid("n2"), Some(0))
        .await
        .unwrap();
    assert!(matches!(
        store.delete_note(&ws(), &nid("n2")).await,
        Err(Error::NotFound(_))
    ));
    store.delete_note(&ws(), &nid("n1")).await.unwrap();
    assert!(store.list_notes(&ws()).await.unwrap().is_empty());
    // Left behind for the next run.
    store
        .insert_note(&note("n3", "Three", "kept", "2026-01-03T00:00:00Z"))
        .await
        .unwrap();
    // Decoy-only rows with the ids the subject deletes: a delete without
    // its tenant filter removes them.
    if tenant == "decoy" {
        for id in ["n1", "n2"] {
            store
                .insert_note(&note(id, "Decoy", "decoy", "2026-01-04T00:00:00Z"))
                .await
                .unwrap();
        }
    }
}

parity_test!(notes_insert_list_get_and_delete, |store, tenant| {
    notes_crud(&store, tenant).await;
});

parity_test!(notes_move_atomic_serializes_hierarchy, |store, _tenant| {
    store
        .insert_note(&note("a", "A", "body", "2026-01-01T00:00:01Z"))
        .await
        .unwrap();
    store
        .insert_note(&note("b", "B", "body", "2026-01-01T00:00:02Z"))
        .await
        .unwrap();

    let lock_a = store.lock_note_content(&ws(), &nid("a")).await;
    let moved = store
        .move_note_atomic(
            &lock_a,
            &ws(),
            &nid("a"),
            Some(&nid("b")),
            Some(0),
            "2026-01-01T00:00:03Z",
            |_note, all| {
                assert!(all.iter().any(|n| n.id == nid("b")));
                Ok(())
            },
        )
        .await
        .unwrap();
    drop(lock_a);
    match moved {
        intent_store::MoveNoteAtomicOutcome::Moved {
            note,
            previous_parent_id,
            ..
        } => {
            assert_eq!(note.parent_id, Some(nid("b")));
            assert_eq!(previous_parent_id, None);
            assert_eq!(note.rev, 1);
        }
        other @ intent_store::MoveNoteAtomicOutcome::Unchanged(_) => {
            panic!("expected Moved, got {other:?}")
        }
    }

    // Stale expected_version fails without modifying.
    let lock_a = store.lock_note_content(&ws(), &nid("a")).await;
    assert!(matches!(
        store
            .move_note_atomic(
                &lock_a,
                &ws(),
                &nid("a"),
                None,
                Some(99),
                "2026-01-01T00:00:04Z",
                |_, _| Ok(()),
            )
            .await,
        Err(Error::Conflict { .. })
    ));
    drop(lock_a);

    // Concurrent opposing moves cannot create a cycle on either backend.
    let lock_a = store.lock_note_content(&ws(), &nid("a")).await;
    store
        .move_note_atomic(
            &lock_a,
            &ws(),
            &nid("a"),
            None,
            None,
            "2026-01-01T00:00:05Z",
            |_, _| Ok(()),
        )
        .await
        .unwrap();
    drop(lock_a);

    let move_one = |id: &str, target: &str| {
        let store = store.clone();
        let id = nid(id);
        let target = nid(target);
        async move {
            let lock = store.lock_note_content(&ws(), &id).await;
            let res = store
                .move_note_atomic(
                    &lock,
                    &ws(),
                    &id,
                    Some(&target),
                    None,
                    "2026-01-01T00:00:06Z",
                    |_, all| {
                        let mut cur = Some(target.as_str());
                        while let Some(c) = cur {
                            if c == id.as_str() {
                                return Err(Error::InvalidParams("cycle".into()));
                            }
                            cur = all
                                .iter()
                                .find(|n| n.id.as_str() == c)
                                .and_then(|n| n.parent_id.as_ref().map(NoteId::as_str));
                        }
                        Ok(())
                    },
                )
                .await;
            drop(lock);
            res
        }
    };
    let (r1, r2) = tokio::join!(move_one("a", "b"), move_one("b", "a"));
    assert!(
        !(r1.is_ok() && r2.is_ok()),
        "both concurrent opposing moves succeeded: {r1:?} / {r2:?}"
    );
    assert!(r1.is_ok() || r2.is_ok());
});

parity_test!(
    notes_move_and_metadata_atomic_serialize_tree_and_relations,
    |store| {
        // Subtree: root_i -> leaf_i (task), plus separate task target_i.
        // Racing `move_note_atomic(root_i -> target_i)` against
        // `update_note_metadata_atomic(target_i.depends_on = [leaf_i])` must never
        // allow both to commit on either SQLite or Postgres.
        fn is_ancestor(all: &[Note], ancestor: &NoteId, start: &NoteId) -> bool {
            if start == ancestor {
                return true;
            }
            let mut cur = all
                .iter()
                .find(|n| &n.id == start)
                .and_then(|n| n.parent_id.as_ref());
            while let Some(id) = cur {
                if id == ancestor {
                    return true;
                }
                cur = all
                    .iter()
                    .find(|n| &n.id == id)
                    .and_then(|n| n.parent_id.as_ref());
            }
            false
        }

        for i in 0..8 {
            let root_id = nid(&format!("mr-root-{i}"));
            let leaf_id = nid(&format!("mr-leaf-{i}"));
            let target_id = nid(&format!("mr-target-{i}"));

            let root = note(root_id.as_str(), "Root", "body", "2026-01-01T00:00:01Z");
            let mut leaf = note(leaf_id.as_str(), "Leaf", "body", "2026-01-01T00:00:02Z");
            leaf.parent_id = Some(root_id.clone());
            leaf.metadata.task = Some(TaskMetadata {
                status: TaskStatus::NotStarted,
                ..Default::default()
            });
            let mut target = note(target_id.as_str(), "Target", "body", "2026-01-01T00:00:03Z");
            target.metadata.task = Some(TaskMetadata {
                status: TaskStatus::NotStarted,
                ..Default::default()
            });

            store.insert_note(&root).await.unwrap();
            store.insert_note(&leaf).await.unwrap();
            store.insert_note(&target).await.unwrap();

            let store_move = store.clone();
            let (r_id, l_id, t_id) = (root_id.clone(), leaf_id.clone(), target_id.clone());
            let do_move = async move {
                let lock = store_move.lock_note_content(&ws(), &r_id).await;
                let res = store_move
                    .move_note_atomic(
                        &lock,
                        &ws(),
                        &r_id,
                        Some(&t_id),
                        None,
                        "2026-01-01T00:00:04Z",
                        |_, all| {
                            // Reject if target already depends on leaf (which moves into target's subtree).
                            let target_depends_on_leaf = all
                                .iter()
                                .find(|n| n.id == t_id)
                                .and_then(|n| n.metadata.task.as_ref())
                                .is_some_and(|t| t.depends_on.contains(&l_id));
                            if target_depends_on_leaf {
                                return Err(Error::InvalidParams("tree-relative dependsOn".into()));
                            }
                            Ok(())
                        },
                    )
                    .await;
                drop(lock);
                res
            };

            let store_rel = store.clone();
            let (l_id, t_id) = (leaf_id.clone(), target_id.clone());
            let do_rel = async move {
                let lock = store_rel.lock_note_content(&ws(), &t_id).await;
                let res = store_rel
                    .update_note_metadata_atomic(&lock, &ws(), &t_id, |target_note, all| {
                        if is_ancestor(all, &t_id, &l_id) {
                            return Err(Error::Internal("tree-relative dependsOn".into()));
                        }
                        let task = target_note.metadata.task.as_mut().expect("target task");
                        task.depends_on = vec![l_id.clone()];
                        target_note.updated_at = "2026-01-01T00:00:05Z".into();
                        Ok(intent_store::AtomicMetadataPlan::Write(()))
                    })
                    .await;
                drop(lock);
                res
            };

            let (move_res, rel_res) = tokio::join!(do_move, do_rel);
            assert!(
            !(move_res.is_ok() && rel_res.is_ok()),
            "round {i}: both subtree move and conflicting relation update succeeded: {move_res:?} / {rel_res:?}"
        );
            assert!(
                move_res.is_ok() || rel_res.is_ok(),
                "round {i}: at least one operation must succeed: {move_res:?} / {rel_res:?}"
            );

            let all = store.list_notes(&ws()).await.unwrap();
            let root_moved = all
                .iter()
                .find(|n| n.id == root_id)
                .unwrap()
                .parent_id
                .as_ref()
                == Some(&target_id);
            let rel_saved = all
                .iter()
                .find(|n| n.id == target_id)
                .unwrap()
                .metadata
                .task
                .as_ref()
                .unwrap()
                .depends_on
                .contains(&leaf_id);
            assert!(
                !(root_moved && rel_saved),
                "round {i}: persisted both subtree nesting and ancestor->descendant dependsOn"
            );
        }
    }
);

async fn note_updates(store: &Store, tenant: &str) {
    let base = note("u1", "Title", "v0", "2026-02-01T00:00:00Z");
    store.insert_note(&base).await.unwrap();
    let lock = store.lock_note_content(&ws(), &nid("u1")).await;
    #[cfg(feature = "test-support")]
    {
        assert_eq!(store.note_content_lock_users(&ws(), &nid("u1")), 1);
        assert!(!store.note_content_locks_idle());
    }

    let mut next = base.clone();
    next.content = format!("v1-{tenant}");
    next.title = "Title 1".into();
    assert_eq!(store.update_note(&lock, &next).await.unwrap(), 1);
    assert!(matches!(
        store.update_note_versioned(&lock, &next, Some(0)).await,
        Err(Error::Conflict { .. })
    ));
    next.content = format!("v2-{tenant}");
    assert_eq!(
        store
            .update_note_versioned(&lock, &next, Some(1))
            .await
            .unwrap(),
        2
    );

    // An unversioned write compares against the `rev` of the note it is
    // given (Postgres; batch G 2a), so stamp the one a caller would re-read.
    let mut meta = next.clone();
    meta.rev = 2;
    meta.content = "ignored".into();
    meta.is_pinned = true;
    meta.tags = vec!["a".into(), "b".into()];
    assert_eq!(store.update_note_metadata(&lock, &meta).await.unwrap(), 3);
    assert_eq!(
        store
            .update_note_metadata_versioned(&lock, &meta, Some(3))
            .await
            .unwrap(),
        4
    );
    assert_eq!(
        store
            .update_note_metadata_if_agent_linked(&lock, &meta, 4, &AgentId("a1".into()))
            .await
            .unwrap(),
        None
    );
    let stored = store.get_note(&ws(), &nid("u1")).await.unwrap();
    assert_eq!(stored.content, format!("v2-{tenant}"));
    assert!(stored.is_pinned);
    assert_eq!(stored.tags, ["a", "b"]);
    assert_eq!(stored.rev, 4);

    // A write from a note read before the last edit is refused on Postgres
    // instead of overwriting it; `SQLite` (one writer) keeps last-writer-wins.
    let mut stale = stored.clone();
    stale.rev = 3;
    stale.title = "stale".into();
    let stale_write = store.update_note_metadata(&lock, &stale).await;
    if tenant == "sqlite" {
        assert_eq!(stale_write.unwrap(), 5);
    } else {
        assert!(matches!(stale_write, Err(Error::Conflict { .. })));
    }
    let stored = store.get_note(&ws(), &nid("u1")).await.unwrap();

    // A lock for another note is refused before anything is written.
    let mut wrong = stored.clone();
    wrong.id = nid("other");
    assert!(matches!(
        store.update_note(&lock, &wrong).await,
        Err(Error::Internal(_))
    ));
    drop(lock);
    #[cfg(feature = "test-support")]
    assert!(store.note_content_locks_idle());

    let missing = note("absent", "x", "x", "2026-02-01T00:00:00Z");
    if tenant == "decoy" {
        // Decoy-only: the subject's update of "absent" must stay a miss.
        store.insert_note(&missing).await.unwrap();
        return;
    }
    let lock = store.lock_note_content(&ws(), &nid("absent")).await;
    assert!(matches!(
        store.update_note(&lock, &missing).await,
        Err(Error::NotFound(_))
    ));
}

parity_test!(note_updates_are_gated_and_scoped, |store, tenant| {
    note_updates(&store, tenant).await;
});

async fn note_versions(store: &Store, tenant: &str) {
    let n = note("v1", "Versioned", "c0", "2026-03-01T00:00:00Z");
    assert_eq!(
        store
            .insert_note_with_version(&n, &author(), "d0")
            .await
            .unwrap(),
        1
    );
    let lock = store.lock_note_content(&ws(), &nid("v1")).await;
    let mut next = n.clone();
    next.content = "c1".into();
    assert_eq!(
        store
            .update_note_with_version(&lock, &next, Some(0), &author(), "d1")
            .await
            .unwrap(),
        (1, 2)
    );
    assert!(matches!(
        store
            .update_note_with_version(&lock, &next, Some(0), &author(), "d1")
            .await,
        Err(Error::Conflict { .. })
    ));
    next.content = format!("c2-{tenant}");
    let mut child = note("v1-child", "Child", "child body", "2026-03-02T00:00:00Z");
    child.parent_id = Some(nid("v1"));
    assert_eq!(
        store
            .update_note_with_version_and_children(&lock, &next, Some(1), &[child], &author(), "d2")
            .await
            .unwrap(),
        (2, 3)
    );
    drop(lock);
    assert_eq!(
        store
            .get_note(&ws(), &nid("v1-child"))
            .await
            .unwrap()
            .parent_id,
        Some(nid("v1"))
    );
    assert_eq!(
        store
            .list_note_versions(&ws(), &nid("v1-child"))
            .await
            .unwrap()[0]
            .v,
        1
    );

    let versions = store.list_note_versions(&ws(), &nid("v1")).await.unwrap();
    let summary: Vec<_> = versions
        .iter()
        .map(|v| (v.v, v.date.as_str(), v.content_length))
        .collect();
    let c2_len = i64::try_from(format!("c2-{tenant}").len()).unwrap();
    assert_eq!(summary, [(1, "d0", 2), (2, "d1", 2), (3, "d2", c2_len)]);
    let v2 = store.get_note_version(&ws(), &nid("v1"), 2).await.unwrap();
    assert_eq!((v2.content.as_str(), v2.author), ("c1", author()));
    assert!(matches!(
        store.get_note_version(&ws(), &nid("v1"), 9).await,
        Err(Error::NotFound(_))
    ));
    let c2 = format!("c2-{tenant}");
    for (rev, content) in [(0, Some("c0")), (1, Some("c1")), (5, Some(c2.as_str()))] {
        assert_eq!(
            store
                .get_note_version_content_by_rev(&ws(), &nid("v1"), rev)
                .await
                .unwrap()
                .as_deref(),
            content
        );
    }
    assert_eq!(
        store
            .get_note_version_content_by_rev(&ws(), &nid("v1"), -1)
            .await
            .unwrap(),
        None
    );

    // Appends prune to the newest 50.
    for i in 0..50 {
        store
            .append_note_version(&next, &author(), &format!("a{i}"), 10 + i)
            .await
            .unwrap();
    }
    let versions = store.list_note_versions(&ws(), &nid("v1")).await.unwrap();
    assert_eq!(versions.len(), 50);
    assert_eq!((versions[0].v, versions[49].v), (4, 53));
}

parity_test!(note_versions_snapshot_and_prune, |store, tenant| {
    note_versions(&store, tenant).await;
});

/// A second insert-if-absent of a taken `(id, workspace_id)` writes
/// nothing: no row change, no second snapshot, and no error (the default
/// spec's concurrent seeders race only this insert).
async fn note_insert_if_absent(store: &Store, tenant: &str) {
    let first = note(
        "seeded",
        "Seeded",
        &format!("c0-{tenant}"),
        "2026-03-05T00:00:00Z",
    );
    assert_eq!(
        store
            .insert_note_with_version_if_absent(&first, &author(), "d0")
            .await
            .unwrap(),
        Some(1)
    );
    let second = note("seeded", "Other", "c1", "2026-03-06T00:00:00Z");
    assert_eq!(
        store
            .insert_note_with_version_if_absent(&second, &author(), "d1")
            .await
            .unwrap(),
        None
    );
    let stored = store.get_note(&ws(), &nid("seeded")).await.unwrap();
    assert_eq!(
        (stored.title.as_str(), stored.content),
        ("Seeded", format!("c0-{tenant}"))
    );
    assert_eq!(
        store
            .list_note_versions(&ws(), &nid("seeded"))
            .await
            .unwrap()
            .len(),
        1
    );
}

parity_test!(note_insert_if_absent_skips_a_taken_id, |store, tenant| {
    note_insert_if_absent(&store, tenant).await;
});

async fn tasks(store: &Store) {
    let empty = store.list_workspace_tasks(&ws(), None).await.unwrap();
    assert!(empty.tasks.is_empty());
    assert_eq!(empty.stats.total, 0);

    let mut spec = note("spec", "Spec", "", "2026-04-01T00:00:00Z");
    spec.content = "- [ ] [A](intent://local/task/t-a)\n- [ ] [B](intent://local/task/t-b)".into();
    store.insert_note(&spec).await.unwrap();
    for t in [
        task(
            "t-a",
            Some("spec"),
            TaskStatus::Complete,
            "2026-04-02T00:00:00Z",
        ),
        task(
            "t-b",
            Some("spec"),
            TaskStatus::InProgress,
            "2026-04-03T00:00:00Z",
        ),
        task(
            "t-c",
            Some("spec"),
            TaskStatus::NotStarted,
            "2026-04-04T00:00:00Z",
        ),
        task("t-dep", None, TaskStatus::Complete, "2026-04-05T00:00:00Z"),
    ] {
        store.insert_note(&t).await.unwrap();
    }

    let all = store.list_workspace_tasks(&ws(), None).await.unwrap();
    let rows: Vec<_> = all
        .tasks
        .iter()
        .map(|t| (t.id.as_str(), t.spec_linked, t.unmet_depends_on.len()))
        .collect();
    assert_eq!(
        rows,
        [
            ("t-a", true, 0),
            ("t-b", true, 0),
            ("t-c", false, 0),
            ("t-dep", false, 0)
        ]
    );
    assert_eq!(all.tasks[0].depends_on, [nid("t-dep")]);
    // Linked spec: only t-a and t-b count.
    assert_eq!(
        (all.stats.total, all.stats.completed, all.stats.in_progress),
        (2, 1, 1)
    );
    let (filtered, keys) = store
        .list_workspace_tasks_keyed(&ws(), Some(TaskStatus::Complete))
        .await
        .unwrap();
    assert_eq!(
        filtered
            .tasks
            .iter()
            .map(|t| t.id.as_str())
            .collect::<Vec<_>>(),
        ["t-a", "t-dep"]
    );
    assert_eq!(keys, ["2026-04-02T00:00:00Z", "2026-04-05T00:00:00Z"]);
    assert_eq!(filtered.stats, all.stats);

    assert_eq!(store.list_tasks(&ws()).await.unwrap().len(), 4);
    let stats = store.count_task_stats(&ws()).await.unwrap();
    assert_eq!(stats, all.stats);
    let by_ws = store
        .count_task_stats_by_workspace(&[ws(), WorkspaceId("ws-none".into())])
        .await
        .unwrap();
    assert_eq!(by_ws[&ws()], all.stats);
    assert_eq!(by_ws[&WorkspaceId("ws-none".into())].total, 0);
    let counts = store.count_tasks_by_status(&ws()).await.unwrap();
    assert_eq!(
        counts.into_iter().collect::<Vec<_>>(),
        [
            ("complete".to_string(), 2),
            ("in_progress".to_string(), 1),
            ("not_started".to_string(), 1)
        ]
    );
}

parity_test!(task_projections_and_counts, |store| {
    tasks(&store).await;
});

async fn adopt_spec(store: &Store, tenant: &str) {
    assert_eq!(store.adopt_stray_spec_note(&ws()).await.unwrap(), None);
    store
        .insert_note_with_version(
            &note("stray", " spec ", "body", "2026-05-01T00:00:00Z"),
            &author(),
            "d0",
        )
        .await
        .unwrap();
    let mut child = note("stray-child", "Child", "", "2026-05-02T00:00:00Z");
    child.parent_id = Some(nid("stray"));
    store.insert_note(&child).await.unwrap();
    store
        .insert_comment(
            &ws(),
            &comment("c-stray", "th-stray", "stray", "2026-05-03"),
        )
        .await
        .unwrap();
    store
        .upsert_note_line_attribution(&LineAttributionData {
            note_id: nid("stray"),
            workspace_id: ws(),
            computed_at: "2026-05-04".into(),
            attributions: std::collections::BTreeMap::new(),
        })
        .await
        .unwrap();

    assert_eq!(
        store.adopt_stray_spec_note(&ws()).await.unwrap(),
        Some((nid("stray"), " spec ".to_string()))
    );
    let spec = store.get_note(&ws(), &nid("spec")).await.unwrap();
    assert!(spec.is_pinned && spec.is_default);
    assert_eq!(spec.tags, ["t1", "spec"]);
    assert_eq!(spec.content, "body");
    assert!(!store.note_exists(&ws(), &nid("stray")).await.unwrap());
    let child_now = store.get_note(&ws(), &nid("stray-child")).await.unwrap();
    assert_eq!(child_now.parent_id, Some(nid("spec")));
    // The reparent bumps the child's rev, so another process's writer that
    // read the child before the adoption fails its compare instead of
    // writing the stray parent back.
    assert_eq!(child_now.rev, child.rev + 1);
    assert_eq!(
        store
            .list_note_versions(&ws(), &nid("spec"))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store.get_comment("c-stray").await.unwrap().note_id,
        Some(nid("spec"))
    );
    assert!(store
        .get_note_line_attribution(&ws(), &nid("spec"))
        .await
        .unwrap()
        .is_some());
    // A spec now exists: nothing more to adopt.
    assert_eq!(store.adopt_stray_spec_note(&ws()).await.unwrap(), None);
    // Decoy-only: a child still pointing at "stray", which the subject's
    // re-parenting must not touch.
    if tenant == "decoy" {
        let mut orphan = note("stray-orphan", "Orphan", "", "2026-05-05T00:00:00Z");
        orphan.parent_id = Some(nid("stray"));
        store.insert_note(&orphan).await.unwrap();
    }
}

parity_test!(
    stray_spec_note_is_adopted_with_its_dependents,
    |store, tenant| {
        adopt_spec(&store, tenant).await;
    }
);

async fn comments(store: &Store, tenant: &str) {
    store
        .insert_note(&note("cn", "Commented", "text", "2026-06-01T00:00:00Z"))
        .await
        .unwrap();
    assert!(store.list_comments(&nid("cn")).await.unwrap().is_empty());
    assert!(matches!(
        store.get_thread("th1").await,
        Err(Error::NotFound(_))
    ));

    store
        .insert_comment(&ws(), &comment("c2", "th1", "cn", "2026-06-02"))
        .await
        .unwrap();
    let mut legacy = serde_json::Map::new();
    legacy.insert("legacyKey".into(), serde_json::json!(1));
    store
        .insert_comment_with_extras(&ws(), &comment("c1", "th1", "cn", "2026-06-01"), &legacy)
        .await
        .unwrap();
    let listed: Vec<_> = store
        .list_comments(&nid("cn"))
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.id)
        .collect();
    assert_eq!(listed, ["c1", "c2"]);
    assert_eq!(
        store
            .list_comments_in_workspace(&ws(), &nid("cn"))
            .await
            .unwrap()
            .len(),
        2
    );
    assert!(store
        .list_comments_in_workspace(&WorkspaceId("ws-none".into()), &nid("cn"))
        .await
        .unwrap()
        .is_empty());

    let mut edited = store.get_comment("c1").await.unwrap();
    edited.content = format!("edited-{tenant}");
    edited.anchor_before = Some("before".into());
    edited.updated_at = "2026-06-03".into();
    store.update_comment(&ws(), &edited).await.unwrap();
    assert_eq!(store.get_comment("c1").await.unwrap(), edited);
    let mut absent = edited.clone();
    absent.id = "c-none".into();
    assert!(matches!(
        store.update_comment(&ws(), &absent).await,
        Err(Error::NotFound(_))
    ));

    assert!(store
        .mark_comment_orphaned(&ws(), &nid("cn"), "c1", "2026-06-04")
        .await
        .unwrap());
    assert_eq!(
        store.get_comment("c1").await.unwrap().is_orphaned,
        Some(true)
    );
    assert!(!store
        .mark_comment_orphaned(&ws(), &nid("other"), "c1", "2026-06-04")
        .await
        .unwrap());

    assert_eq!(
        store
            .set_thread_status(&ws(), "th1", CommentStatus::Resolved, "2026-06-05")
            .await
            .unwrap(),
        2
    );
    let thread = store.get_thread("th1").await.unwrap();
    assert!(thread
        .comments
        .iter()
        .all(|c| c.status == CommentStatus::Resolved));

    assert_eq!(
        store
            .delete_comment_in_note(&ws(), &nid("cn"), "c2")
            .await
            .unwrap(),
        "th1"
    );
    assert!(matches!(
        store.delete_comment_in_note(&ws(), &nid("cn"), "c2").await,
        Err(Error::NotFound(_))
    ));
    store.delete_comment(&ws(), "c1").await.unwrap();
    assert!(matches!(
        store.delete_comment(&ws(), "c1").await,
        Err(Error::NotFound(_))
    ));

    let lock = store.lock_note_content(&ws(), &nid("cn")).await;
    let mut updated = store.get_note(&ws(), &nid("cn")).await.unwrap();
    updated.content = "text with comment".into();
    updated.updated_at = "2026-06-06T00:00:00Z".into();
    let c3 = comment("c3", "th3", "cn", "2026-06-06");
    assert_eq!(
        store
            .update_note_with_comment(&lock, &updated, Some(0), &c3, &author())
            .await
            .unwrap(),
        1
    );
    assert!(matches!(
        store
            .update_note_with_comment(&lock, &updated, Some(1), &c3, &author())
            .await,
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        store
            .update_note_with_comment(&lock, &updated, Some(0), &c3, &author())
            .await,
        Err(Error::Conflict { .. })
    ));
    drop(lock);
    assert_eq!(store.get_note(&ws(), &nid("cn")).await.unwrap().rev, 1);
    assert_eq!(
        store.list_note_versions(&ws(), &nid("cn")).await.unwrap()[0].date,
        "2026-06-06T00:00:00Z"
    );
    assert_eq!(store.get_thread("th3").await.unwrap().comments, [c3]);
    // Decoy-only comments with the ids the subject updates and deletes.
    if tenant == "decoy" {
        for id in ["c1", "c2"] {
            store
                .insert_comment(&ws(), &comment(id, "th1", "cn", "2026-06-07"))
                .await
                .unwrap();
        }
    }
}

parity_test!(comments_round_trip, |store, tenant| {
    comments(&store, tenant).await;
});

parity_test!(line_attribution_round_trip, |store, tenant| {
    store
        .insert_note(&note("la", "Lines", "a\nb", "2026-07-01T00:00:00Z"))
        .await
        .unwrap();
    assert_eq!(
        store
            .get_note_line_attribution(&ws(), &nid("la"))
            .await
            .unwrap(),
        None
    );
    let mut data = LineAttributionData {
        note_id: nid("la"),
        workspace_id: ws(),
        computed_at: "first".into(),
        attributions: std::collections::BTreeMap::new(),
    };
    store.upsert_note_line_attribution(&data).await.unwrap();
    data.computed_at = format!("second-{tenant}");
    data.attributions.insert(
        "1".into(),
        serde_json::from_value(serde_json::json!({"timestamp": 5})).unwrap(),
    );
    store.upsert_note_line_attribution(&data).await.unwrap();
    assert_eq!(
        store
            .get_note_line_attribution(&ws(), &nid("la"))
            .await
            .unwrap(),
        Some(data)
    );
});

parity_test!(
    line_attribution_write_is_guarded_by_the_read_content,
    |store, tenant| {
        store
            .insert_note(&note("lr", "Lines", "a", "2026-07-01T00:00:00Z"))
            .await
            .unwrap();
        let at = |computed_at: String| LineAttributionData {
            note_id: nid("lr"),
            workspace_id: ws(),
            computed_at,
            attributions: std::collections::BTreeMap::new(),
        };
        let current = at(format!("current-{tenant}"));
        assert!(store
            .upsert_note_line_attribution_if_content(&current, "a")
            .await
            .unwrap());
        // Computed from content the note no longer holds: nothing written.
        assert!(!store
            .upsert_note_line_attribution_if_content(&at("stale".into()), "older")
            .await
            .unwrap());
        assert_eq!(
            store
                .get_note_line_attribution(&ws(), &nid("lr"))
                .await
                .unwrap(),
            Some(current)
        );
        // A note that is gone gets no row.
        let missing = LineAttributionData {
            note_id: nid("gone"),
            ..at("gone".into())
        };
        assert!(!store
            .upsert_note_line_attribution_if_content(&missing, "a")
            .await
            .unwrap());
    }
);

parity_test!(retired_note_paging_cleanup_finishes, |store| {
    let outcome = store
        .run_retired_note_paging_cleanup(NotePagingCleanupPolicy {
            min_pause: std::time::Duration::ZERO,
            ..NotePagingCleanupPolicy::default()
        })
        .await;
    assert!(outcome.finished);
    assert_eq!(outcome.rows_removed, 0);
    assert_eq!(
        store.retired_note_paging_step(10).await.unwrap(),
        RetiredNotePagingStep::Done
    );
});

parity_test!(task_event_baseline_is_captured_before_a_write, |store| {
    let baselines = store.task_event_baselines();
    assert!(baselines.lock(&ws()).await.is_none());
    store
        .insert_note(&task("te", None, TaskStatus::NotStarted, "2026-08-01"))
        .await
        .unwrap();
    let baseline = baselines.lock(&ws()).await;
    assert_eq!(baseline.as_ref().map(|b| b.tasks.len()), Some(0));
});

fn search_ids(hits: &[intent_store::NoteFtsMatch]) -> std::collections::BTreeSet<String> {
    hits.iter().map(|h| h.note_id.clone()).collect()
}

async fn search(store: &Store) {
    let options = NoteFtsOptions::default();
    assert!(store
        .search_notes_fts("\"zebra\"", &options)
        .await
        .unwrap()
        .is_empty());
    for (id, title, content, archived) in [
        ("s1", "Zebra crossing", "stripes everywhere", false),
        ("s2", "Plain", "a zebra in the text", false),
        ("s3", "Other", "zebrafish tank", false),
        ("s4", "Archived", "zebra archived", true),
    ] {
        let mut n = note(id, title, content, "2026-09-01T00:00:00Z");
        n.is_archived = archived;
        store.insert_note(&n).await.unwrap();
    }
    let all = store.search_notes_fts("\"zebra\"", &options).await.unwrap();
    assert_eq!(
        search_ids(&all),
        ["s1", "s2", "s4"].map(String::from).into()
    );
    assert_eq!(all[0].tags, ["t1"]);
    let prefix = store
        .search_notes_fts("(\"zebra\" OR \"zebra\"*)", &options)
        .await
        .unwrap();
    assert_eq!(
        search_ids(&prefix),
        ["s1", "s2", "s3", "s4"].map(String::from).into()
    );
    let both = store
        .search_notes_fts("\"zebra\" AND \"stripes\"", &options)
        .await
        .unwrap();
    assert_eq!(search_ids(&both), ["s1"].map(String::from).into());

    let live = NoteFtsOptions {
        include_archived: false,
        ..NoteFtsOptions::default()
    };
    assert_eq!(
        search_ids(&store.search_notes_fts("\"zebra\"", &live).await.unwrap()),
        ["s1", "s2"].map(String::from).into()
    );
    let scoped_away = NoteFtsOptions {
        workspace_id: Some(&WorkspaceId("ws-none".into())),
        ..NoteFtsOptions::default()
    };
    assert!(store
        .search_notes_fts("\"zebra\"", &scoped_away)
        .await
        .unwrap()
        .is_empty());
    let allowed = [ws()];
    let permitted = NoteFtsOptions {
        allowed_workspace_ids: Some(&allowed),
        limit: Some(2),
        ..NoteFtsOptions::default()
    };
    let page = store
        .search_notes_fts("\"zebra\"", &permitted)
        .await
        .unwrap();
    assert_eq!(page.len(), 2);
    let per_ws = NoteFtsOptions {
        per_workspace_limit: Some(1),
        ..NoteFtsOptions::default()
    };
    assert_eq!(
        store
            .search_notes_fts("\"zebra\"", &per_ws)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(matches!(
        store
            .search_notes_fts(
                "\"zebra\"",
                &NoteFtsOptions {
                    limit: Some(-1),
                    ..NoteFtsOptions::default()
                }
            )
            .await,
        Err(Error::InvalidParams(_))
    ));

    // Keyset paging: positions re-anchor the first page, and the next page
    // continues strictly after it with no overlap.
    let anchors: Vec<(String, String)> = page
        .iter()
        .map(|h| (h.workspace_id.clone(), h.note_id.clone()))
        .collect();
    let positions = store
        .note_fts_positions("\"zebra\"", &options, &anchors)
        .await
        .unwrap();
    assert_eq!(positions.len(), 2);
    let last = positions
        .iter()
        .find(|p| p.note_id == page[1].note_id)
        .unwrap()
        .clone();
    let rest = store
        .search_notes_fts(
            "\"zebra\"",
            &NoteFtsOptions {
                after: Some(&last),
                ..NoteFtsOptions::default()
            },
        )
        .await
        .unwrap();
    let mut seen = search_ids(&page);
    seen.extend(search_ids(&rest));
    assert_eq!(seen, ["s1", "s2", "s4"].map(String::from).into());
    assert_eq!(rest.len(), 1);
}

parity_test!(note_search_matches_the_same_notes, |store| {
    search(&store).await;
});

async fn drafts(store: &Store, tenant: &str) {
    let (agent, client) = (AgentId("agent-1".into()), ClientId("client-1".into()));
    assert_eq!(store.get_draft(&ws(), &agent, &client).await.unwrap(), None);
    store
        .upsert_draft(&ws(), &agent, &client, "first", None)
        .await
        .unwrap();
    let attachments = serde_json::json!([{"name": "a.png"}]);
    let at = store
        .upsert_draft(
            &ws(),
            &agent,
            &client,
            &format!("second-{tenant}"),
            Some(&attachments),
        )
        .await
        .unwrap();
    let draft = store
        .get_draft(&ws(), &agent, &client)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (draft.text.as_str(), draft.attachments, draft.updated_at),
        (format!("second-{tenant}").as_str(), Some(attachments), at)
    );
    assert!(store.delete_draft(&ws(), &agent, &client).await.unwrap());
    assert!(!store.delete_draft(&ws(), &agent, &client).await.unwrap());
    store
        .upsert_draft(&ws(), &agent, &client, "kept", None)
        .await
        .unwrap();
}

/// Drafts reference a client row; clients are not on the Postgres store
/// yet, so the Postgres runs seed it directly.
#[tokio::test]
async fn drafts_round_trip() {
    let (sqlite, _dir) = sqlite_store().await;
    sqlite
        .ensure_client(&ClientId("client-1".into()))
        .await
        .unwrap();
    drafts(&sqlite, "sqlite").await;
    let Some(db) = test_db(false).await else {
        return;
    };
    for tenant in ["decoy", "subject"] {
        let mut locked = crate::harness::hold_writer_lock(&db.admin, tenant).await;
        sqlx::query(
            "INSERT INTO client (tenant_id, id, first_seen, last_seen) VALUES ($1, 'client-1', 'x', 'x')",
        )
        .bind(tenant)
        .execute(&mut *locked)
        .await
        .unwrap();
        locked.commit().await.unwrap();
        // The decoy's leftover "kept" draft has the ids the subject deletes.
        let before = tenant_rows(&db.admin, "decoy").await;
        drafts(&open(&db, tenant).await, tenant).await;
        if tenant == "subject" {
            assert!(before == tenant_rows(&db.admin, "decoy").await);
        }
    }
}

/// The agent-link guard's subquery is tenant-scoped: a link in one tenant
/// never authorizes the same ids in another.
#[tokio::test]
async fn agent_linked_metadata_update_checks_the_link_in_the_same_tenant() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let a = open(&db, "tenant-a").await;
    let b = open(&db, "tenant-b").await;
    let mut locked = crate::harness::hold_writer_lock(&db.admin, "tenant-a").await;
    sqlx::query(
        "INSERT INTO agent_session (tenant_id, id, workspace_id, name, status, created_at, \
         updated_at, task_note_id) VALUES ('tenant-a', 'agent-1', $1, 'A', 'idle', 'x', 'x', 'tn')",
    )
    .bind(WS)
    .execute(&mut *locked)
    .await
    .unwrap();
    locked.commit().await.unwrap();
    let n = note("tn", "Task", "", "2026-10-01T00:00:00Z");
    for store in [&a, &b] {
        store.insert_note(&n).await.unwrap();
    }
    let agent = AgentId("agent-1".into());
    let lock = b.lock_note_content(&ws(), &nid("tn")).await;
    assert_eq!(
        b.update_note_metadata_if_agent_linked(&lock, &n, 0, &agent)
            .await
            .unwrap(),
        None
    );
    let lock = a.lock_note_content(&ws(), &nid("tn")).await;
    assert_eq!(
        a.update_note_metadata_if_agent_linked(&lock, &n, 0, &agent)
            .await
            .unwrap(),
        Some(1)
    );
}

/// The retired paging tables are shared: a tenant's cleanup deletes only its
/// own rows and never drops a table.
#[tokio::test]
async fn retired_note_paging_cleanup_deletes_only_the_tenants_rows() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let a = open(&db, "tenant-a").await;
    let b = open(&db, "tenant-b").await;
    let n = note("pn", "Paged", "", "2026-10-01T00:00:00Z");
    for (tenant, store) in [("tenant-a", &a), ("tenant-b", &b)] {
        store.insert_note(&n).await.unwrap();
        let mut locked = crate::harness::hold_writer_lock(&db.admin, tenant).await;
        sqlx::query(
            "INSERT INTO note_page_head (tenant_id, workspace_id, note_id, instance_id, \
             current_rev, generation) VALUES ($1, $2, 'pn', 'i', 0, 'g')",
        )
        .bind(tenant)
        .bind(WS)
        .execute(&mut *locked)
        .await
        .unwrap();
        locked.commit().await.unwrap();
        let mut locked = crate::harness::hold_writer_lock(&db.admin, tenant).await;
        sqlx::query(
            "INSERT INTO note_page_entry (tenant_id, workspace_id, note_id, collection, \
             position, value) SELECT $1, $2, 'pn', 'c', p, 'v' FROM generate_series(1, 5) p",
        )
        .bind(tenant)
        .bind(WS)
        .execute(&mut *locked)
        .await
        .unwrap();
        locked.commit().await.unwrap();
    }
    assert_eq!(
        a.retired_note_paging_step(3).await.unwrap(),
        RetiredNotePagingStep::Deleted {
            table: "note_page_entry",
            rows: 3
        }
    );
    let outcome = a
        .run_retired_note_paging_cleanup(NotePagingCleanupPolicy {
            batch_rows: 1,
            min_pause: std::time::Duration::ZERO,
            ..NotePagingCleanupPolicy::default()
        })
        .await;
    assert!(outcome.finished);
    assert_eq!((outcome.rows_removed, outcome.tables_dropped), (3, 0));
    let left: Vec<(String, i64)> = sqlx::query_as(
        "SELECT tenant_id, count(*) FROM note_page_entry GROUP BY 1 \
         UNION ALL SELECT tenant_id || '/head', count(*) FROM note_page_head GROUP BY 1 ORDER BY 1",
    )
    .fetch_all(&db.admin)
    .await
    .unwrap();
    assert_eq!(left, [("tenant-b".into(), 5), ("tenant-b/head".into(), 1)]);
}

// SQLite FTS5 has no stopword list, so the Postgres search keeps stopwords
// too: a single "the" or "about" still finds the note.
parity_test!(note_search_finds_stopwords, |store| {
    store
        .insert_note(&note(
            "sw1",
            "Notes",
            "about the plan",
            "2026-09-02T00:00:00Z",
        ))
        .await
        .unwrap();
    store
        .insert_note(&note(
            "sw2",
            "Other",
            "unrelated words",
            "2026-09-02T00:00:00Z",
        ))
        .await
        .unwrap();
    let options = NoteFtsOptions::default();
    for expr in [
        "(\"the\" OR \"the\"*)",
        "(\"about\" OR \"about\"*)",
        "(\"ab\" OR \"ab\"*)",
        "\"about\" AND (\"the\" OR \"the\"*)",
    ] {
        let hits = store.search_notes_fts(expr, &options).await.unwrap();
        assert_eq!(
            search_ids(&hits),
            ["sw1"].map(String::from).into(),
            "{expr}"
        );
    }
    // Stemming: "plans" and "plan" find each other.
    store
        .insert_note(&note(
            "sw3",
            "Roadmap",
            "several plans",
            "2026-09-02T00:00:00Z",
        ))
        .await
        .unwrap();
    for expr in ["\"plan\"", "\"plans\""] {
        let hits = store.search_notes_fts(expr, &options).await.unwrap();
        assert_eq!(
            search_ids(&hits),
            ["sw1", "sw3"].map(String::from).into(),
            "{expr}"
        );
    }
});
