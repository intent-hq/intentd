//! Where imported agents run (monorepo `docs/protocol/methods/nodes.md`,
//! "Workspace homes" → "Imported workspaces").
//!
//! An archived `agent_session` row can name the source's runner in its
//! `remotePlacement` metadata. Those machines belong to the source daemon,
//! so the import drops the placement, and marks the agent for placement
//! from this daemon's ordered machine list once the rows land. On an
//! orchestrator every live agent is marked, since none can run here; on a
//! regular daemon only the agents that had a placement are, so an agent
//! that ran on the source's own host still runs on this one.

use intent_core::remote_launch::{
    BACKEND_PARENT_WORK_METADATA_KEY, IMPORT_PLACEMENT_PENDING_METADATA_KEY,
    REMOTE_PLACEMENT_METADATA_KEY,
};
use serde_json::{Map, Value};

/// Drop carried placements from the imported `agent_session` rows and mark
/// the agents that need a runner here. `metadata` is a JSON document
/// encoded as a string, or absent. Returns the ids of the marked agents.
pub(crate) fn mark_imported_placements(
    rows: &mut [(String, Vec<Value>)],
    orchestrator: bool,
) -> Vec<String> {
    let mut marked = Vec::new();
    for (_, sessions) in rows
        .iter_mut()
        .filter(|(table, _)| table == "agent_session")
    {
        for session in sessions {
            let Some(row) = session.as_object_mut() else {
                continue;
            };
            let mut metadata = match row.get("metadata") {
                Some(Value::String(text)) => match serde_json::from_str::<Value>(text) {
                    Ok(Value::Object(map)) => map,
                    // A non-object document is left as it is.
                    _ => continue,
                },
                Some(Value::Object(map)) => map.clone(),
                _ => Map::new(),
            };
            let had_placement = metadata.remove(REMOTE_PLACEMENT_METADATA_KEY).is_some();
            let mut changed = had_placement;
            changed |= metadata.remove(BACKEND_PARENT_WORK_METADATA_KEY).is_some();
            changed |= metadata
                .remove(IMPORT_PLACEMENT_PENDING_METADATA_KEY)
                .is_some();
            let retired = row.get("retired_at").is_some_and(|v| !v.is_null());
            if !retired && (orchestrator || had_placement) {
                metadata.insert(
                    IMPORT_PLACEMENT_PENDING_METADATA_KEY.into(),
                    Value::String("1".into()),
                );
                changed = true;
                if let Some(id) = row.get("id").and_then(Value::as_str) {
                    marked.push(id.to_owned());
                }
            }
            if !changed {
                continue;
            }
            row.insert(
                "metadata".into(),
                Value::String(Value::Object(metadata).to_string()),
            );
        }
    }
    marked
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn session(id: &str, metadata: Value, retired: bool) -> Value {
        let mut row = json!({
            "id": id,
            "retired_at": if retired { json!("2026-11-01T00:00:00Z") } else { Value::Null },
        });
        row["metadata"] = metadata;
        row
    }

    fn metadata(row: &Value) -> Value {
        match &row["metadata"] {
            Value::String(text) => serde_json::from_str(text).unwrap(),
            other => other.clone(),
        }
    }

    #[test]
    fn an_orchestrator_marks_every_live_agent_and_drops_carried_placements() {
        let placed = json!({"remotePlacement": {"nodeId": "source-machine"}, "backendParentWork": {}, "keep": 1}).to_string();
        let mut rows = vec![(
            "agent_session".to_owned(),
            vec![
                session("a-local", Value::Null, false),
                session("a-placed", Value::String(placed), false),
                session("a-retired", Value::Null, true),
            ],
        )];
        let marked = mark_imported_placements(&mut rows, true);
        assert_eq!(marked, ["a-local", "a-placed"]);
        let sessions = &rows[0].1;
        assert_eq!(
            metadata(&sessions[0]),
            json!({ IMPORT_PLACEMENT_PENDING_METADATA_KEY: "1" })
        );
        assert_eq!(
            metadata(&sessions[1]),
            json!({ "keep": 1, IMPORT_PLACEMENT_PENDING_METADATA_KEY: "1" })
        );
        assert!(
            sessions[2]["metadata"].is_null(),
            "a retired agent is left alone"
        );
    }

    #[test]
    fn a_regular_daemon_marks_only_agents_that_ran_on_the_sources_machines() {
        let placed = json!({"remotePlacement": {"nodeId": "source-machine"}}).to_string();
        let local = json!({"keep": true}).to_string();
        let mut rows = vec![(
            "agent_session".to_owned(),
            vec![
                session("a-local", Value::String(local.clone()), false),
                session("a-placed", Value::String(placed), false),
                session(
                    "a-placed-retired",
                    Value::String(json!({"remotePlacement": {}}).to_string()),
                    true,
                ),
            ],
        )];
        let marked = mark_imported_placements(&mut rows, false);
        assert_eq!(marked, ["a-placed"]);
        let sessions = &rows[0].1;
        assert_eq!(metadata(&sessions[0]), json!({"keep": true}));
        assert_eq!(
            metadata(&sessions[1]),
            json!({ IMPORT_PLACEMENT_PENDING_METADATA_KEY: "1" })
        );
        assert_eq!(
            metadata(&sessions[2]),
            json!({}),
            "the placement is dropped, unmarked"
        );
    }

    #[test]
    fn a_planted_marker_never_survives_and_non_object_metadata_is_kept() {
        let planted = json!({ IMPORT_PLACEMENT_PENDING_METADATA_KEY: "1" }).to_string();
        let mut rows = vec![(
            "agent_session".to_owned(),
            vec![
                session("a-planted", Value::String(planted), false),
                session("a-array", Value::String("[1,2]".into()), false),
            ],
        )];
        let marked = mark_imported_placements(&mut rows, false);
        assert!(marked.is_empty());
        assert_eq!(metadata(&rows[0].1[0]), json!({}));
        assert_eq!(rows[0].1[1]["metadata"], "[1,2]");
    }
}
