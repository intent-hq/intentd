//! Drop old tool-result images from a provider's own session file.
//!
//! Every screenshot an agent looked at is resent with each later request. A
//! running provider process owns its context, and rewriting history while the
//! provider's prompt cache is warm costs more than it saves. So this runs only
//! before a saved session is reopened, once its cache has expired: images in
//! tool results older than `agents.imageRetentionTurns` turns become a short
//! text stub that names the workspace asset, when the image has one. Images
//! the person attached stay. Any failure leaves the file as it was.

use std::io::{BufRead as _, BufReader, BufWriter, Write as _};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use intent_acp::ProfileEnv;
use serde_json::{json, Value};

use crate::session_import::{
    claude_config_dir, env_dir, find_claude_session, safe_session_id, store_layout, StoreLayout,
};

/// How long a session must be untouched when the provider publishes no prompt
/// cache lifetime: the longest one any supported provider keeps.
const UNKNOWN_CACHE_LIFETIME: Duration = Duration::from_secs(60 * 60);

/// A session about to be reopened.
pub(crate) struct ReopenedSession<'a> {
    pub provider: &'a str,
    pub model: Option<&'a str>,
    pub session_id: &'a str,
    /// The launch's named-profile environment, which can move the store.
    pub overlay: Option<&'a ProfileEnv>,
    /// Newest turns whose images stay; `0` turns pruning off.
    pub keep_turns: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
    Claude,
    Codex,
}

/// Prune the session's file when its prompt cache has expired.
pub(crate) async fn prune_before_reopen(session: ReopenedSession<'_>) {
    if session.keep_turns == 0 || !safe_session_id(session.session_id) {
        return;
    }
    let (format, root) = if store_layout(session.provider) == Some(StoreLayout::Claude) {
        let root = claude_config_dir(session.overlay).join("projects");
        (Format::Claude, root)
    } else if session.provider == "codex" {
        let root = env_dir(session.overlay, "CODEX_HOME", ".codex").join("sessions");
        (Format::Codex, root)
    } else {
        return;
    };
    let cold_after = intent_providers::cache_lifetime(session.provider, session.model)
        .unwrap_or(UNKNOWN_CACHE_LIFETIME);
    let id = session.session_id.to_owned();
    let keep = session.keep_turns as usize;
    let pruned = tokio::task::spawn_blocking(move || -> std::io::Result<usize> {
        let path = match format {
            Format::Claude => find_claude_session(&root, &id),
            Format::Codex => find_codex_session(&root, &id),
        };
        let Some(path) = path else { return Ok(0) };
        let age = SystemTime::now()
            .duration_since(std::fs::metadata(&path)?.modified()?)
            .unwrap_or_default();
        if age < cold_after {
            return Ok(0);
        }
        prune_file(&path, format, keep)
    })
    .await;
    match pruned {
        Ok(Ok(0)) => {}
        Ok(Ok(images)) => {
            tracing::info!(
                provider = session.provider,
                session = session.session_id,
                images,
                "removed old tool images from the saved session"
            );
        }
        Ok(Err(error)) => {
            tracing::warn!(session = session.session_id, %error, "saved session left with its images");
        }
        Err(error) => {
            tracing::warn!(session = session.session_id, %error, "session image pruning stopped");
        }
    }
}

/// Find `<sessions>/YYYY/MM/DD/rollout-*-<id>.jsonl`, newest day first.
fn find_codex_session(sessions: &Path, session_id: &str) -> Option<PathBuf> {
    fn newest_first(dir: &Path) -> Vec<PathBuf> {
        let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .collect();
        paths.sort_unstable_by(|a, b| b.cmp(a));
        paths
    }
    let suffix = format!("-{session_id}.jsonl");
    newest_first(sessions)
        .iter()
        .flat_map(|year| newest_first(year))
        .flat_map(|month| newest_first(&month))
        .flat_map(|day| newest_first(&day))
        .find(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("rollout-") && name.ends_with(&suffix))
        })
}

/// Rewrite `path` in place (a temporary file renamed over it) without the
/// tool-result images older than its newest `keep` turns. Returns how many
/// images were removed; the file is untouched when there are none.
fn prune_file(path: &Path, format: Format, keep: usize) -> std::io::Result<usize> {
    let mut turns = 0_usize;
    for line in BufReader::new(std::fs::File::open(path)?).lines() {
        turns += usize::from(starts_turn(&line?, format));
    }
    let Some(last_pruned_turn) = turns.checked_sub(keep).filter(|turn| *turn > 0) else {
        return Ok(0);
    };
    let folder = path
        .parent()
        .ok_or_else(|| std::io::Error::other("the session file has no folder"))?;
    let mut target = tempfile::NamedTempFile::new_in(folder)?;
    let (mut turn, mut removed) = (0_usize, 0_usize);
    {
        let mut out = BufWriter::new(target.as_file_mut());
        for line in BufReader::new(std::fs::File::open(path)?).lines() {
            let line = line?;
            turn += usize::from(starts_turn(&line, format));
            let stubbed = (turn <= last_pruned_turn)
                .then(|| stub_images(&line, format))
                .flatten();
            if let Some((line, images)) = stubbed {
                removed += images;
                writeln!(out, "{line}")?;
            } else {
                writeln!(out, "{line}")?;
            }
        }
        out.flush()?;
    }
    if removed == 0 {
        return Ok(0);
    }
    target
        .as_file()
        .set_permissions(std::fs::metadata(path)?.permissions())?;
    target.as_file().sync_all()?;
    target.persist(path).map_err(|error| error.error)?;
    Ok(removed)
}

/// Whether a session row opens a turn: a message to the agent, not a tool
/// result or a sub-agent's row.
fn starts_turn(line: &str, format: Format) -> bool {
    let marker = match format {
        Format::Claude => "\"user\"",
        Format::Codex => "\"task_started\"",
    };
    if !line.contains(marker) {
        return false;
    }
    let Ok(row) = serde_json::from_str::<Value>(line) else {
        return false;
    };
    match format {
        Format::Codex => row["type"] == "event_msg" && row["payload"]["type"] == "task_started",
        Format::Claude => {
            row["type"] == "user"
                && row["isMeta"] != true
                && row["isSidechain"] != true
                && !row["message"]["content"]
                    .as_array()
                    .is_some_and(|blocks| blocks.iter().any(|b| b["type"] == "tool_result"))
        }
    }
}

/// `line` with its tool-result images replaced by stubs, and how many there
/// were. `None` when it has none.
fn stub_images(line: &str, format: Format) -> Option<(String, usize)> {
    let marker = match format {
        Format::Claude => "\"image\"",
        Format::Codex => "\"input_image\"",
    };
    if !line.contains(marker) {
        return None;
    }
    let mut row = serde_json::from_str::<Value>(line).ok()?;
    let mut images = 0;
    match format {
        Format::Claude => {
            for block in row.pointer_mut("/message/content")?.as_array_mut()? {
                if block["type"] == "tool_result" {
                    images += stub_blocks(block.get_mut("content"), "image", "text");
                }
            }
        }
        Format::Codex => {
            let payload = row.get_mut("payload")?;
            if matches!(
                payload["type"].as_str(),
                Some("function_call_output" | "custom_tool_call_output")
            ) {
                images = stub_blocks(payload.get_mut("output"), "input_image", "input_text");
            }
        }
    }
    (images > 0).then(|| (row.to_string(), images))
}

fn stub_blocks(blocks: Option<&mut Value>, image_type: &str, text_type: &str) -> usize {
    let Some(blocks) = blocks.and_then(Value::as_array_mut) else {
        return 0;
    };
    let asset = blocks
        .iter()
        .filter_map(|block| block["text"].as_str())
        .find_map(asset_id);
    let text = match asset {
        Some(asset) => format!(
            "[Image from an earlier turn removed to save context. \
             See it again with ws.note.readAsset(\"{asset}\").]"
        ),
        None => "[Image from an earlier turn removed to save context.]".to_owned(),
    };
    let mut images = 0;
    for block in blocks.iter_mut().filter(|b| b["type"] == image_type) {
        *block = json!({ "type": text_type, "text": text });
        images += 1;
    }
    images
}

/// The asset id in the metadata text `ws.note.readAsset` and
/// `ws.desktop.screenshot` put beside their image.
fn asset_id(text: &str) -> Option<String> {
    let (_, rest) = text.split_once("\"assetId\":")?;
    let id = rest.trim_start().strip_prefix('"')?.split('"').next()?;
    (!id.is_empty()
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')))
    .then(|| id.to_owned())
}
