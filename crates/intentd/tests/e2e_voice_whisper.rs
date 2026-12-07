//! Local Whisper over the wire on a spawned daemon (§5.41): hello advertises
//! `localWhisper`, `voice.whisperModels.*` report and manage model files in
//! `INTENTD_WHISPER_MODELS_DIR`, and `voice.transcribe { provider: "whisper" }`
//! fails with the documented codes until a usable model is on disk.
//!
//! With `INTENT_WHISPER_E2E_MODEL` (the real `ggml-tiny.bin`) and
//! `INTENT_WHISPER_E2E_WAV` (16-bit speech WAV) set, the last leg transcribes
//! real speech and writes the transcript to `INTENT_WHISPER_E2E_OUT` when set
//! (`scripts/local-whisper-proof.py` provides both, and runs this on Windows).
//!
//! Runs on Unix over the UDS and on Windows over the daemon's named pipe.

#![cfg(any(unix, windows))]

use crate::common;
use crate::common::uds_exchange::uds_rpc;

use std::path::{Path, PathBuf};
use std::process::Stdio;

use base64::Engine as _;
use serde_json::{json, Value};

const TINY_FILE: &str = "ggml-tiny.bin";
const TINY_SIZE: u64 = 77_691_713;

fn spawn_daemon(data_dir: &Path, models_dir: &Path) -> common::DaemonGuard {
    let log = std::fs::File::create(data_dir.join("daemon.log")).unwrap();
    let mut cmd = common::hermetic_serve_command(data_dir);
    // Windows keeps the inherited environment: a process without SystemRoot
    // and friends cannot load its networking or crypto providers.
    #[cfg(unix)]
    cmd.env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|value| ("LLVM_PROFILE_FILE", value)))
        .env("PATH", "/usr/bin:/bin");
    #[cfg(windows)]
    cmd.env("USERPROFILE", data_dir)
        .env("APPDATA", data_dir.join("AppData").join("Roaming"))
        .env("LOCALAPPDATA", data_dir.join("AppData").join("Local"));
    cmd.env("HOME", data_dir)
        .env("INTENTD_TCP_PORT", "0")
        .env("INTENTD_DATA_DIR", data_dir)
        .env("INTENTD_WORKSPACES_DIR", data_dir.join("workspaces"))
        .env("INTENTD_ASSERT_HERMETIC_ROOT", "1")
        .env("INTENTD_WHISPER_MODELS_DIR", models_dir)
        .stdout(Stdio::null())
        .stderr(log);
    common::hermetic_fixture_identity(&mut cmd, data_dir);
    common::DaemonGuard::process_only(common::spawn_guarded(&mut cmd).expect("spawn intentd serve"))
}

/// 0.5 s of 16 kHz mono 16-bit silence.
fn silence_wav() -> Vec<u8> {
    let samples = 8_000u32;
    let data_len = samples * 2;
    let mut out = Vec::new();
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&(36 + data_len).to_le_bytes());
    out.extend_from_slice(b"WAVEfmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&16_000u32.to_le_bytes());
    out.extend_from_slice(&32_000u32.to_le_bytes());
    out.extend_from_slice(&2u16.to_le_bytes());
    out.extend_from_slice(&16u16.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&data_len.to_le_bytes());
    out.resize(out.len() + data_len as usize, 0);
    out
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

async fn transcribe(socket: &Path, id: i64, audio: &[u8], mime: &str) -> Value {
    uds_rpc(
        socket,
        id,
        "voice.transcribe",
        json!({ "audio": b64(audio), "mimeType": mime, "provider": "whisper" }),
    )
    .await
}

fn row<'a>(list: &'a Value, id: &str) -> &'a Value {
    list["result"]["models"]
        .as_array()
        .expect("models array")
        .iter()
        .find(|m| m["id"] == id)
        .unwrap_or_else(|| panic!("no {id} row: {list}"))
}

#[tokio::test]
async fn local_whisper_models_and_transcribe_over_the_wire() {
    if !intent_voice::whisper::BUILT {
        eprintln!("skipping: built without local-whisper");
        return;
    }
    #[cfg(unix)]
    let dir = common::test_tempdir_in("/tmp", "itd-whisper-");
    #[cfg(windows)]
    let dir = common::test_tempdir("itd-whisper-");
    let models_dir: PathBuf = dir.path().join("models");
    let mut daemon = spawn_daemon(dir.path(), &models_dir);
    let socket = dir.path().join("intentd.sock");
    common::await_daemon_listening(daemon.child_mut(), &socket, &dir.path().join("daemon.log"))
        .await;

    let hello = uds_rpc(
        &socket,
        1,
        "client.hello",
        json!({ "clientId": "whisper-e2e", "name": "E2E", "capabilities": {} }),
    )
    .await;
    assert_eq!(
        hello["result"]["server"]["capabilities"]["localWhisper"], 1,
        "{hello}"
    );

    let list = uds_rpc(&socket, 2, "voice.whisperModels.list", json!({})).await;
    assert_eq!(list["result"]["selected"], "base", "{list}");
    let ids: Vec<&str> = list["result"]["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, intent_voice::whisper::MODEL_IDS);
    let base = row(&list, "base");
    assert_eq!(base["state"], "absent");
    assert_eq!(base["downloadedBytes"], 0);
    assert_eq!(base["sizeBytes"], 147_951_465);
    assert_eq!(base["englishOnly"], false);
    assert_eq!(base["error"], Value::Null);
    assert_eq!(row(&list, "base.en")["englishOnly"], true);

    for (id, params) in [(3, json!({ "model": "medium" })), (4, json!({}))] {
        let reply = uds_rpc(&socket, id, "voice.whisperModels.download", params).await;
        assert_eq!(reply["error"]["code"], -32602, "{reply}");
    }

    // Selected model not downloaded → structured model-missing error.
    let reply = transcribe(&socket, 5, &silence_wav(), "audio/wav").await;
    assert_eq!(reply["error"]["code"], -32603, "{reply}");
    assert_eq!(
        reply["error"]["data"]["code"], "voice-whisper-model-missing",
        "{reply}"
    );

    // A file of the catalog size counts as downloaded.
    std::fs::create_dir_all(&models_dir).unwrap();
    let fake = std::fs::File::create(models_dir.join(TINY_FILE)).unwrap();
    fake.set_len(TINY_SIZE).unwrap();
    drop(fake);
    let update = uds_rpc(
        &socket,
        6,
        "settings.update",
        json!({ "changes": [{ "path": "voice.whisper.model", "value": "tiny" }] }),
    )
    .await;
    assert!(update.get("error").is_none(), "{update}");
    let list = uds_rpc(&socket, 7, "voice.whisperModels.list", json!({})).await;
    assert_eq!(list["result"]["selected"], "tiny", "{list}");
    assert_eq!(row(&list, "tiny")["state"], "ready", "{list}");
    assert_eq!(row(&list, "tiny")["downloadedBytes"], TINY_SIZE);
    let reply = uds_rpc(
        &socket,
        8,
        "voice.whisperModels.download",
        json!({ "model": "tiny" }),
    )
    .await;
    assert_eq!(reply["result"]["state"], "ready", "{reply}");

    // Local Whisper reads WAV only.
    let reply = transcribe(&socket, 9, b"\x1aE\xdf\xa3webm-bytes", "audio/webm").await;
    assert_eq!(reply["error"]["code"], -32602, "{reply}");
    assert!(reply.to_string().contains("WAV"), "{reply}");

    // A corrupt model file fails to load: plain -32603, no data code.
    let reply = transcribe(&socket, 10, &silence_wav(), "audio/wav").await;
    assert_eq!(reply["error"]["code"], -32603, "{reply}");
    assert!(reply["error"]["data"].is_string(), "{reply}");
    assert!(
        reply.to_string().contains("cannot load Whisper model"),
        "{reply}"
    );

    let reply = uds_rpc(
        &socket,
        11,
        "voice.whisperModels.delete",
        json!({ "model": "tiny" }),
    )
    .await;
    assert_eq!(reply["result"]["deleted"], true, "{reply}");
    assert!(!models_dir.join(TINY_FILE).exists());
    let list = uds_rpc(&socket, 12, "voice.whisperModels.list", json!({})).await;
    assert_eq!(row(&list, "tiny")["state"], "absent", "{list}");

    // Real speech, when a model and a recording are provided.
    if let (Some(model), Some(wav)) = (
        std::env::var_os("INTENT_WHISPER_E2E_MODEL"),
        std::env::var_os("INTENT_WHISPER_E2E_WAV"),
    ) {
        std::fs::copy(model, models_dir.join(TINY_FILE)).unwrap();
        let audio = std::fs::read(wav).unwrap();
        let reply = uds_rpc(
            &socket,
            13,
            "voice.transcribe",
            json!({ "audio": b64(&audio), "mimeType": "audio/wav", "provider": "whisper", "language": "en" }),
        )
        .await;
        let result = &reply["result"];
        assert_eq!(result["provider"], "whisper", "{reply}");
        let text = result["text"].as_str().unwrap_or_default();
        assert!(!text.is_empty(), "{reply}");
        assert!(result["durationMs"].as_u64().unwrap_or(0) > 0, "{reply}");
        if let Some(out) = std::env::var_os("INTENT_WHISPER_E2E_OUT") {
            std::fs::write(out, serde_json::to_string_pretty(&reply).unwrap()).unwrap();
        }
        eprintln!("whisper transcript: {text}");
    }

    let _ = daemon.kill_tree();
}
