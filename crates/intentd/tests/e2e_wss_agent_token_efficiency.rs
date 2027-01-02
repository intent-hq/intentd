//! WSS e2e for the limits that keep an agent's context small (PROTOCOL §5.5,
//! §7.1): compaction between turns, `ws.agent.compact`, reduced tool images,
//! old images dropped from a reopened session, and the idle limit of a
//! development sandbox.
//!
//! Set `TOKEN_EFFICIENCY_ARTIFACT_DIR` to keep what the model received: the
//! prompt order of each compaction run and the original and shown image, with
//! their sizes in `report.jsonl`.
//!
//! Gated on `node` + the mock script; skips cleanly otherwise.

#![cfg(unix)]

use std::io::Cursor;
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime};

use base64::Engine as _;
use serde_json::{json, Value};
use sqlx::Connection;
use tokio::time::timeout;

use crate::common;
use crate::e2e_wss_agent_compact::{
    commands, prompts, transcript, wss_rpc, Fixture, Setup, THEN, USED_AFTER, USED_BEFORE, WARMUP,
};

/// A first turn that stays below both thresholds.
const SMALL: &str = "small turn: list the files";
const SMALL_USED: u64 = 85_000;
const COMPACT_ME: &str = "self-compaction turn: finish the phase";
const INSTRUCTIONS: &str = "keep the open plan";
/// The continuation prompt of an agent that compacted itself.
const CONTINUES: &str = "follows the context compaction you asked for";

fn usage(used: u64) -> Value {
    json!([{ "sessionUpdate": "usage_update", "used": used, "size": 1_000_000 }])
}

fn tool(code: &str) -> Value {
    json!({ "name": "workspace_api", "arguments": { "code": code, "summary": "token e2e" } })
}

fn behavior() -> Value {
    json!({
        "response": "plain turn",
        "availableCommands": commands(),
        "rules": [
            { "ifPromptContains": CONTINUES, "response": "continued" },
            { "ifPromptContains": "/compact", "omitResponse": true, "rawUpdates": usage(USED_AFTER) },
            { "ifPromptContains": SMALL, "response": "small", "rawUpdates": usage(SMALL_USED) },
            // Long enough for the next message to be queued behind it.
            { "ifPromptContains": WARMUP, "response": "warmed up", "delayMs": 1_500,
              "rawUpdates": usage(USED_BEFORE) },
            { "ifPromptContains": COMPACT_ME, "response": "asked", "toolCalls": [tool(&format!(
                "const {{ context }} = await ws.agent.snapshot(); \
                 return JSON.stringify({{ context, asked: await ws.agent.compact({INSTRUCTIONS:?}) }});"
            ))] },
            { "ifPromptContains": THEN, "response": "then turn answered",
              "rawUpdates": usage(USED_AFTER + 1_000) },
        ],
    })
}

/// Which known prompts reached the provider, in order.
fn prompt_order(fixture: &Fixture) -> Vec<String> {
    fixture
        .prompts()
        .iter()
        .map(|prompt| {
            let text = prompt["text"].as_str().unwrap_or_default();
            if text.starts_with("/compact") {
                return text.to_owned();
            }
            [CONTINUES, SMALL, WARMUP, COMPACT_ME, THEN]
                .into_iter()
                .find(|known| text.contains(known))
                .unwrap_or(text)
                .to_owned()
        })
        .collect()
}

fn artifact_dir() -> Option<PathBuf> {
    let dir = PathBuf::from(std::env::var_os("TOKEN_EFFICIENCY_ARTIFACT_DIR")?);
    std::fs::create_dir_all(&dir).expect("artifact folder");
    Some(dir)
}

/// Add one line to the artifact's report.
fn report(line: &Value) {
    use std::io::Write as _;
    let Some(dir) = artifact_dir() else { return };
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("report.jsonl"))
        .expect("artifact report");
    writeln!(file, "{line}").expect("write the report");
}

async fn send(fixture: &mut Fixture, id: i64, content: &str) {
    let params = json!({ "workspaceId": fixture.workspace, "agentId": fixture.agent,
        "content": content });
    let sent = wss_rpc(&mut fixture.rpc, id, "agent.sendMessage", params).await;
    assert_eq!(sent["success"], true, "{sent}");
}

/// The MCP results the scripted agent received, in order.
fn tool_results(fixture: &Fixture) -> Vec<Value> {
    prompts(&fixture.data_dir.join("tool-results.jsonl"))
}

/// The JSON a script returned as a string.
fn json_result(result: &Value) -> Value {
    let text = result["content"][0]["text"].as_str().expect("tool text");
    let value = serde_json::from_str(text).unwrap_or_else(|_| json!(text));
    match value.as_str() {
        Some(inner) => serde_json::from_str(inner).unwrap_or_else(|e| panic!("{e}: {inner}")),
        None => value,
    }
}

async fn start(test: &str, behavior: &Value, model: &str, env: &[(&str, &str)]) -> Option<Fixture> {
    // The data folder is only known once the fixture runs, so the log path
    // reaches the daemon with a restart.
    let mut fixture = Fixture::start_with(
        test,
        behavior,
        Setup {
            model,
            env: env
                .iter()
                .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                .collect(),
            ..Setup::default()
        },
    )
    .await?;
    let log = fixture.data_dir.join("tool-results.jsonl");
    fixture.env.push((
        "MOCK_AGENT_TOOL_RESULT_LOG".into(),
        log.to_string_lossy().into_owned(),
    ));
    fixture.restart().await;
    Some(fixture)
}

/// Crossing the provider's threshold compacts right after the turn, before
/// the message already queued behind it, and only then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_context_is_compacted_between_turns_over_wss() {
    for model in ["turn-compact-claude", "turn-compact-codex"] {
        let Some(mut fixture) = start("turn compaction", &behavior(), model, &[]).await else {
            return;
        };
        send(&mut fixture, 10, SMALL).await;
        fixture.until_idle().await;
        fixture.idle_row().await;
        send(&mut fixture, 11, WARMUP).await;
        send(&mut fixture, 12, THEN).await;
        timeout(common::rpc_read_timeout(), async {
            while fixture.prompts().len() < 4 {
                // timing-guard: poll the prompt log until the queued message ran
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the queued message is delivered");
        fixture.idle_row().await;

        let order = prompt_order(&fixture);
        assert_eq!(order, [SMALL, WARMUP, "/compact", THEN], "{model}");
        let rows = transcript(&fixture.data_dir, &fixture.agent).await;
        let notices: Vec<&Value> = rows
            .iter()
            .map(|row| &row.metadata)
            .filter(|metadata| metadata["type"] == "context_compaction")
            .collect();
        assert_eq!(notices.len(), 1, "{model}: {notices:?}");
        assert_eq!(notices[0]["trigger"], "auto", "{model}: {notices:?}");
        assert_eq!(notices[0]["status"], "completed", "{model}: {notices:?}");
        report(
            &json!({ "scenario": "turn-boundary compaction", "model": model,
            "prompts": order, "usedBefore": USED_BEFORE, "usedAfter": USED_AFTER }),
        );
    }
}

/// Give the agent a workspace made from a real repository: only there do its
/// prompts carry repository guidance.
async fn move_to_repository(fixture: &mut Fixture) {
    let repository = fixture.data_dir.join("repository");
    std::fs::create_dir_all(&repository).unwrap();
    for args in [
        &["init", "-q", "--initial-branch=main"][..],
        &["config", "user.name", "Test"],
        &["config", "user.email", "test@example.com"],
        &["commit", "-q", "--allow-empty", "-m", "start"],
    ] {
        let done = std::process::Command::new("git")
            .args(args)
            .current_dir(&repository)
            .status()
            .expect("run git");
        assert!(done.success(), "git {args:?}");
    }
    let params = json!({ "title": "Compaction in a repository",
        "repositoryPath": repository.to_string_lossy() });
    let created = wss_rpc(&mut fixture.rpc, 60, "workspace.create", params).await;
    let id = &created["workspace"]["id"];
    id.as_str()
        .expect("workspace id")
        .clone_into(&mut fixture.workspace);
    let params = json!({ "workspaceId": id, "name": "Compactor", "provider": "mock",
        "model": "turn-compact-claude" });
    let created = wss_rpc(&mut fixture.rpc, 61, "agent.create", params).await;
    let id = &created["agent"]["id"];
    id.as_str()
        .expect("agent id")
        .clone_into(&mut fixture.agent);
    // Subscribe to the new workspace.
    fixture.restart().await;
}

/// Repository guidance is repeated every tenth prompt. When that falls on a
/// compaction, `/compact` still goes out alone (Claude Code reads it as plain
/// text otherwise) and the guidance comes with the next message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compaction_carries_no_repository_guidance_over_wss() {
    let Some(mut fixture) = start("bare compaction", &behavior(), "turn-compact-claude", &[]).await
    else {
        return;
    };
    move_to_repository(&mut fixture).await;
    for turn in 0..9 {
        send(&mut fixture, 70 + turn, SMALL).await;
        fixture.until_idle().await;
        fixture.idle_row().await;
    }
    send(&mut fixture, 80, WARMUP).await;
    send(&mut fixture, 81, THEN).await;
    timeout(common::rpc_read_timeout(), async {
        while fixture.prompts().len() < 12 {
            // timing-guard: poll the prompt log until the queued message ran
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the queued message is delivered");
    fixture.idle_row().await;

    let prompts = fixture.prompts();
    let guided = |prompt: &Value| {
        prompt["blocks"].as_array().is_some_and(|blocks| {
            blocks.iter().any(|block| {
                block["text"]
                    .as_str()
                    .is_some_and(|text| text.starts_with("[Repository guidance"))
            })
        })
    };
    let blocks = &prompts[10]["blocks"];
    assert_eq!(blocks.as_array().map(Vec::len), Some(1), "{blocks}");
    assert_eq!(blocks[0]["text"], "/compact");
    let due: Vec<usize> = (0..12).filter(|at| guided(&prompts[*at])).collect();
    assert_eq!(due, [0, 11], "guidance fell due on the compaction");
    report(
        &json!({ "scenario": "compaction while repository guidance is due",
        "compactPrompt": blocks, "guidanceSentWithPrompts": due }),
    );
}

/// With the setting off, the same sizes compact nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn turn_compaction_can_be_turned_off_over_wss() {
    let Some(mut fixture) = start(
        "turn compaction off",
        &behavior(),
        "turn-compact-claude",
        &[],
    )
    .await
    else {
        return;
    };
    let changes = json!({ "changes": [{ "path": "agents.turnCompactEnabled", "value": false }] });
    wss_rpc(&mut fixture.rpc, 20, "settings.update", changes).await;
    send(&mut fixture, 21, WARMUP).await;
    fixture.until_idle().await;
    fixture.idle_row().await;
    send(&mut fixture, 22, THEN).await;
    fixture.until_idle().await;
    assert_eq!(prompt_order(&fixture), [WARMUP, THEN]);
}

/// `ws.agent.snapshot()` shows an agent its context size, and
/// `ws.agent.compact` compacts after the turn and continues the work: one
/// `agent:idle` for the whole of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_agent_compacts_itself_and_continues_over_wss() {
    let Some(mut fixture) = start("self compaction", &behavior(), "turn-compact-claude", &[]).await
    else {
        return;
    };
    send(&mut fixture, 30, SMALL).await;
    fixture.until_idle().await;
    fixture.idle_row().await;
    send(&mut fixture, 31, COMPACT_ME).await;
    fixture.until_idle().await;

    let order = prompt_order(&fixture);
    let compact = format!("/compact {INSTRUCTIONS}");
    assert_eq!(order, [SMALL, COMPACT_ME, compact.as_str(), CONTINUES]);
    let results = tool_results(&fixture);
    let result = json_result(&results[0]);
    let context = json!({ "used": SMALL_USED, "size": 1_000_000, "pct": 8.5 });
    assert_eq!(result["context"], context, "{result}");
    assert_eq!(result["asked"]["ok"], true, "{result}");
    let rows = transcript(&fixture.data_dir, &fixture.agent).await;
    let trigger = rows
        .iter()
        .find(|row| row.metadata["type"] == "context_compaction")
        .map(|row| row.metadata["trigger"].clone());
    assert_eq!(trigger, Some(json!("agent")));
    report(&json!({ "scenario": "ws.agent.compact", "prompts": order, "result": result }));
}

/// A screenshot-like picture: flat panels with fine detail, so that neither
/// PNG nor JPEG compresses it to nothing.
fn screenshot(width: u32, height: u32) -> Vec<u8> {
    let picture = image::RgbaImage::from_fn(width, height, |x, y| {
        let noise = u8::try_from((x.wrapping_mul(31) ^ y.wrapping_mul(17)) % 23).unwrap_or(0);
        if x < width / 5 {
            image::Rgba([38 + noise, 41 + noise, 54 + noise, 255])
        } else if y % 36 < 14 && (x / 9 + y / 36) % 5 != 0 {
            image::Rgba([70 + noise, 76, 90, 255])
        } else {
            image::Rgba([246, 247, 249 - noise / 4, 255])
        }
    });
    let mut png = Vec::new();
    picture
        .write_to(&mut Cursor::new(&mut png), image::ImageFormat::Png)
        .expect("encode the PNG");
    png
}

fn dimensions(bytes: &[u8]) -> (u32, u32) {
    image::ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .expect("image format")
        .into_dimensions()
        .expect("image size")
}

/// The image block and metadata text of one `ws.note.readAsset` result.
fn shown_image(result: &Value) -> (Value, String, Vec<u8>) {
    let content = result["content"].as_array().expect("content blocks");
    let image = content
        .iter()
        .find(|block| block["type"] == "image")
        .unwrap_or_else(|| panic!("no image block: {result}"));
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(image["data"].as_str().expect("image data"))
        .expect("base64 image");
    let meta = content
        .iter()
        .filter_map(|block| block["text"].as_str())
        .find_map(|text| serde_json::from_str::<Value>(text).ok())
        .expect("image metadata");
    let mime = image["mimeType"].as_str().expect("mime type").to_owned();
    (meta, mime, bytes)
}

/// The model sees a reduced copy of a large image; the asset, and the data an
/// agent's script reads, stay at full size.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_model_sees_a_reduced_copy_of_a_large_image_over_wss() {
    const LOOK: &str = "look at the pictures";
    let base64 = &base64::engine::general_purpose::STANDARD;
    let behavior = json!({ "response": "plain", "rules": [{ "ifPromptContains": LOOK,
        "response": "seen", "promptArgPrefix": "assets:", "toolCalls": [
            tool("return await ws.note.readAsset({{PROMPT_ARG}}.split(' ')[0]);"),
            tool("return await ws.note.readAsset({{PROMPT_ARG}}.split(' ')[0], { maxEdge: 9000 });"),
            tool("const r = await ws.note.readAsset({{PROMPT_ARG}}.split(' ')[0]); \
                  return JSON.stringify({ mimeType: r.mimeType, chars: r.data.length });"),
            tool("return await ws.note.readAsset({{PROMPT_ARG}}.split(' ')[1]);"),
        ] }] });
    let Some(mut fixture) = start("reduced images", &behavior, "default", &[]).await else {
        return;
    };
    let (large, small) = (screenshot(2880, 1800), screenshot(320, 200));
    let mut assets = Vec::new();
    for (id, bytes) in [(40, &large), (41, &small)] {
        let params = json!({ "workspaceId": fixture.workspace, "mimeType": "image/png",
            "data": base64.encode(bytes) });
        let saved = wss_rpc(&mut fixture.rpc, id, "note.saveAsset", params).await;
        assets.push(saved["assetId"].as_str().expect("asset id").to_owned());
    }
    let message = format!("{LOOK} assets:{} {}", assets[0], assets[1]);
    send(&mut fixture, 42, &message).await;
    fixture.until_idle().await;

    let results = tool_results(&fixture);
    assert_eq!(results.len(), 4, "{} results", results.len());
    let (meta, mime, shown) = shown_image(&results[0]);
    assert_eq!(
        (mime.as_str(), dimensions(&shown)),
        ("image/jpeg", (1280, 800))
    );
    assert_eq!(
        (&meta["width"], &meta["height"]),
        (&json!(2880), &json!(1800))
    );
    assert_eq!(meta["shownWidth"], 1280, "{meta}");
    assert!(
        shown.len() < large.len(),
        "{} vs {}",
        shown.len(),
        large.len()
    );
    // A larger edge is honoured up to the limit.
    assert_eq!(dimensions(&shown_image(&results[1]).2), (2000, 1250));
    // Scripts still read the original.
    let script = json_result(&results[2]);
    assert_eq!(
        script,
        json!({ "mimeType": "image/png", "chars": base64.encode(&large).len() })
    );
    // A small image is passed through untouched.
    let (_, mime, untouched) = shown_image(&results[3]);
    assert_eq!(mime, "image/png");
    assert!(untouched == small, "the small image changed");
    // The stored asset keeps every byte.
    let params = json!({ "workspaceId": fixture.workspace, "asset": assets[0] });
    let stored = wss_rpc(&mut fixture.rpc, 43, "note.readAsset", params).await;
    assert!(
        stored["data"] == json!(base64.encode(&large)),
        "the asset changed"
    );

    if let Some(dir) = artifact_dir() {
        std::fs::write(dir.join("original.png"), &large).expect("original");
        std::fs::write(dir.join("shown-to-model.jpg"), &shown).expect("shown");
    }
    report(&json!({ "scenario": "reduced image",
        "original": { "width": 2880, "height": 1800, "bytes": large.len() },
        "shown": { "width": 1280, "height": 800, "bytes": shown.len() } }));
}

/// Reopening a session whose prompt cache expired drops tool images older
/// than `agents.imageRetentionTurns`. Newer ones, and those the person
/// attached, stay; so does everything while the cache may still be warm.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reopened_session_drops_its_old_tool_images_over_wss() {
    let behavior = json!({ "response": "resumed", "sessionImport": { "pageSize": 2 } });
    let config = common::test_tempdir_in("/tmp", "itd-token-claude-");
    let config_dir = config.path().to_string_lossy().into_owned();
    let env = [
        ("MOCK_AGENT_SESSION_STORE", "claude"),
        ("CLAUDE_CONFIG_DIR", config_dir.as_str()),
    ];
    let Some(mut fixture) = start("image pruning", &behavior, "default", &env).await else {
        return;
    };
    send(&mut fixture, 50, "open the session").await;
    fixture.until_idle().await;
    fixture.idle_row().await;
    let opened = fixture.sessions().last().cloned().expect("session/new");
    let id = opened["sessionId"]
        .as_str()
        .unwrap_or("mock-session-1")
        .to_owned();
    let cwd = opened["cwd"].as_str().expect("session cwd");
    let slug: String = cwd
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();

    // Seven turns, each: the person's message (the first with a picture), a
    // tool call, and its result with a picture.
    let picture = |data: String| {
        json!({ "type": "image",
            "source": { "type": "base64", "media_type": "image/png", "data": data } })
    };
    let mut rows = Vec::new();
    for turn in 1..=7 {
        let mut message = vec![json!({ "type": "text", "text": format!("turn {turn}") })];
        if turn == 1 {
            message.push(picture("ATTACHED".into()));
        }
        let call = format!("toolu_{turn}");
        rows.push(json!({ "type": "user", "cwd": cwd, "sessionId": id,
            "message": { "role": "user", "content": message } }));
        rows.push(json!({ "type": "assistant", "cwd": cwd, "sessionId": id,
            "message": { "role": "assistant", "content": [
                { "type": "tool_use", "id": call, "name": "workspace_api", "input": {} }] } }));
        rows.push(json!({ "type": "user", "cwd": cwd, "sessionId": id,
            "message": { "role": "user", "content": [
                { "type": "tool_result", "tool_use_id": call, "content": [
                    { "type": "text", "text": format!("{{\"assetId\":\"shot-{turn}.png\"}}") },
                    picture(format!("PICTURE{turn}")) ] }] } }));
    }
    let file = config
        .path()
        .join("projects")
        .join(slug)
        .join(format!("{id}.jsonl"));
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    let lines: Vec<String> = rows.iter().map(Value::to_string).collect();
    let body = lines.join("\n") + "\n";
    std::fs::write(&file, &body).unwrap();

    // Warm cache: the file is new, so nothing changes.
    fixture.restart().await;
    send(&mut fixture, 51, "carry on").await;
    fixture.until_idle().await;
    assert_eq!(fixture.sessions().last().unwrap()["method"], "session/load");
    assert!(
        std::fs::read_to_string(&file).unwrap() == body,
        "a warm session was rewritten"
    );

    std::fs::File::options()
        .append(true)
        .open(&file)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(3 * 60 * 60))
        .unwrap();
    fixture.restart().await;
    send(&mut fixture, 52, "carry on tomorrow").await;
    fixture.until_idle().await;
    assert_eq!(fixture.sessions().last().unwrap()["method"], "session/load");
    let pruned = std::fs::read_to_string(&file).unwrap();
    assert_eq!(pruned.lines().count(), rows.len());
    for turn in 1..=7 {
        let kept = pruned.contains(&format!("PICTURE{turn}"));
        let stub = pruned.contains(&format!("ws.note.readAsset(\\\"shot-{turn}.png\\\")"));
        assert_eq!((kept, stub), (turn > 2, turn <= 2), "turn {turn}: {pruned}");
    }
    assert!(pruned.contains("ATTACHED"), "the person's own image stays");
    report(&json!({ "scenario": "old images dropped on reopen", "turns": 7, "removed": 2 }));
}

/// A development sandbox nobody uses stops by itself: reads from an open
/// window do not keep it, a running turn may finish, and its due hook is not
/// run meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unused_sandbox_stops_without_running_its_hooks_over_wss() {
    const HOLD: &str = "schedule a hook and keep working";
    let behavior = json!({ "response": "plain", "rules": [{ "ifPromptContains": HOLD,
        "response": "done", "delayMs": 12_000, "toolCalls": [tool(
            "return await ws.hook.schedule({ name: 'sandbox-hook', delayMs: 10000, code: \
             `return { dispatch: false, state: { runs: (hookState?.runs ?? 0) + 1 } };` });"
        )] }] });
    let env = [("INTENTD_SANDBOX_IDLE_TTL_SECS", "9")];
    let Some(mut fixture) = start("sandbox idle limit", &behavior, "default", &env).await else {
        return;
    };
    let sent = Instant::now();
    send(&mut fixture, 60, HOLD).await;
    let reads = json!({ "workspaceId": fixture.workspace });
    let hang_guard = common::rpc_read_timeout() + Duration::from_secs(30);
    let status = timeout(hang_guard, async {
        loop {
            if let Some(status) = fixture.daemon.child.try_wait().expect("daemon status") {
                break status;
            }
            // An open window keeps reading; the socket closes with the daemon.
            let frame =
                json!({ "jsonrpc": "2.0", "id": 61, "method": "agent.list", "params": reads });
            let _ = futures_util::SinkExt::send(
                &mut fixture.rpc,
                tokio_tungstenite::tungstenite::Message::Text(frame.to_string().into()),
            )
            .await;
            // timing-guard: poll until the daemon has stopped itself
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("the unused sandbox kept running");
    let ran_for = sent.elapsed();
    assert!(status.success(), "{status:?}");
    assert!(
        ran_for >= Duration::from_secs(9),
        "stopped early: {ran_for:?}"
    );

    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(fixture.data_dir.join("intentd.db"))
        .read_only(true);
    let mut connection = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    let (state,): (Option<String>,) =
        sqlx::query_as("SELECT last_state FROM hook WHERE name = 'sandbox-hook'")
            .fetch_one(&mut connection)
            .await
            .expect("the hook was registered");
    connection.close().await.unwrap();
    // Only the validation run `ws.hook.schedule` makes itself.
    let state: Value = serde_json::from_str(&state.expect("hook state")).unwrap();
    assert_eq!(state["runs"], 1, "{state}");
    report(
        &json!({ "scenario": "unused sandbox stops", "idleLimitSecs": 9,
        "stoppedAfterSecs": ran_for.as_secs(), "hookRunsAfterLimit": 0 }),
    );
}
