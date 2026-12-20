//! Opt-in round trip against the real NoMac API, through the adapter:
//! check the key and this version's macOS release, create a Mac on a new
//! drive (which installs intentd from the release), start intentd with
//! its tunnel, renew, stop, resume on the same drive (a new Mac: the drive
//! kept, intentd started again from it with the same identity), and
//! delete. It runs only with `NOMAC_LIVE=1` and `NOMAC_API_KEY`; no CI job
//! sets them. It costs a few cents. It deletes every drive it made,
//! whatever happens, and checks nothing is left.
//!
//! ```text
//! NOMAC_LIVE=1 NOMAC_API_KEY=nmk_... \
//!   cargo test -p intent-nodes --lib -- --exact --nocapture \
//!   nomac::live_tests::a_live_round_trip_leaves_nothing_behind
//! ```

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::time::Instant;

use futures_util::FutureExt as _;

use super::*;
use crate::cloud::{CloudProvider, CreateInstance, InstanceState, ListInstances, ProcessSpec};

const LIVE_ENV: &str = "NOMAC_LIVE";
const KEY_ENV: &str = "NOMAC_API_KEY";
/// The intentd version to install; default this crate's.
const VERSION_ENV: &str = "NOMAC_LIVE_VERSION";
const LIVE_BACKEND: &str = "00000000-0000-4000-8000-00000000117e";
const LIVE_ENTRY: &str = "nomac-00000000117e";

/// Start intentd with its listener and tunnel (the wrapper set
/// `INTENTD_DATA_DIR` on the drive), then print its tunnel address, which
/// the tailcat key on the drive fixes.
/// macOS has no `setsid`.
const START: &str = r#"set -eu
mkdir -p "$INTENTD_DATA_DIR"
printf '[server.wsApi]\nenabled = true\n\n[server.tunnel]\nenabled = true\n' > "$INTENTD_DATA_DIR/config.toml"
nohup intentd serve >"$INTENTD_DATA_DIR/serve.log" 2>&1 </dev/null &
i=0
until intentd call system.status 2>/dev/null | grep -q '"tcAddress"'; do
  i=$((i + 1)); [ "$i" -ge 90 ] && { tail -n 20 "$INTENTD_DATA_DIR/serve.log" >&2; exit 3; }
  sleep 1
done
intentd call system.status | grep -o '"tcAddress": *"[^"]*"'
"#;

fn sh(script: &str) -> ProcessSpec {
    let mut spec = ProcessSpec::new("/bin/sh");
    spec.args = vec!["-c".into(), script.into()];
    spec.timeout = Some(std::time::Duration::from_secs(180));
    spec
}

fn tags() -> BTreeMap<String, String> {
    BTreeMap::from([
        (BACKEND_ID_TAG.to_owned(), LIVE_BACKEND.to_owned()),
        (ENTRY_ID_TAG.to_owned(), LIVE_ENTRY.to_owned()),
    ])
}

/// Delete every drive of the live backend; the ones it could not delete.
async fn clean(client: &NomacClient) -> Vec<String> {
    let filter = ListInstances {
        tags: tags(),
        states: vec![],
    };
    let Ok(listed) = client.list(&filter).await else {
        return vec!["<list failed>".into()];
    };
    for drive in &listed {
        let _ = client.delete(&drive.id).await;
    }
    client.list(&filter).await.map_or_else(
        |_| vec!["<list failed>".into()],
        |left| left.into_iter().map(|d| d.id).collect(),
    )
}

async fn round_trip(client: &NomacClient, version: &str) {
    let started = Instant::now();
    let lap = |what: &str| {
        eprintln!("[nomac] {what} at {:.1} s", started.elapsed().as_secs_f64());
    };
    client.check_key().await.unwrap();
    assert!(
        client.image_ready(version).await.unwrap(),
        "no macOS release {version}"
    );
    lap("key and release checked");
    let instance = client
        .create(&CreateInstance {
            image: version.to_owned(),
            timeout_secs: Some(600),
            tags: tags(),
            ..CreateInstance::default()
        })
        .await
        .unwrap();
    lap("created, intentd installed");
    assert_eq!(
        parse_drive_name(&instance.id),
        Some((LIVE_BACKEND.to_owned(), LIVE_ENTRY.to_owned()))
    );

    let who = client
        .run_command(
            &instance,
            &sh("id -un; command -v intentd; intentd --version; sw_vers -productName"),
        )
        .await
        .unwrap();
    let who = String::from_utf8_lossy(&who.stdout).into_owned();
    assert!(who.starts_with("agent\n"), "{who}");
    assert!(who.contains("/drive/bin/intentd"), "{who}");
    assert!(who.contains(&format!("intentd {version}")), "{who}");
    assert!(who.contains("macOS"), "{who}");
    let up = client.run_command(&instance, &sh(START)).await.unwrap();
    let id_before = String::from_utf8_lossy(&up.stdout).trim().to_owned();
    assert!(
        up.success(),
        "{:?}: {id_before} {}",
        up.exit,
        String::from_utf8_lossy(&up.stderr)
    );
    assert!(id_before.contains("tcAddress"), "{id_before}");
    lap("intentd and its tunnel up");
    client
        .run_command(&instance, &sh("echo kept > \"$HOME/drive/marker\""))
        .await
        .unwrap();

    client.keep_alive(&instance.id, 1800).await.unwrap();
    lap("renewed");
    client.pause(&instance.id).await.unwrap();
    lap("stopped");
    let listed = client
        .list(&ListInstances {
            tags: tags(),
            states: vec![],
        })
        .await
        .unwrap();
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0].state, InstanceState::Paused);

    let connected = client.connect(&instance.id, 1800).await.unwrap();
    assert!(connected.resumed);
    lap("resumed on the same drive");
    let after = client
        .run_command(
            &instance,
            &sh("cat \"$HOME/drive/marker\"; pgrep -x intentd || echo no-intentd"),
        )
        .await
        .unwrap();
    let after = String::from_utf8_lossy(&after.stdout);
    assert!(after.contains("kept"), "the drive is kept: {after}");
    assert!(after.contains("no-intentd"), "memory is not kept: {after}");
    let up = client.run_command(&instance, &sh(START)).await.unwrap();
    assert!(
        up.success(),
        "{:?}: {} {}",
        up.exit,
        String::from_utf8_lossy(&up.stdout),
        String::from_utf8_lossy(&up.stderr)
    );
    let id_after = String::from_utf8_lossy(&up.stdout).trim().to_owned();
    assert_eq!(id_after, id_before, "the identity is kept on the drive");
    lap("intentd up again from the drive");

    assert!(client.delete(&instance.id).await.unwrap());
    assert!(!client.delete(&instance.id).await.unwrap());
    lap("deleted");
}

#[tokio::test]
async fn a_live_round_trip_leaves_nothing_behind() {
    if std::env::var(LIVE_ENV).as_deref() != Ok("1") {
        eprintln!("skipped: set {LIVE_ENV}=1 and {KEY_ENV}");
        return;
    }
    let key = std::env::var(KEY_ENV).unwrap_or_else(|_| panic!("set {KEY_ENV}"));
    let version =
        std::env::var(VERSION_ENV).unwrap_or_else(|_| env!("CARGO_PKG_VERSION").to_owned());
    let client = NomacClient::new(SecretString::new(key), NomacConfig::default()).unwrap();
    let left = clean(&client).await;
    assert!(left.is_empty(), "an earlier run left {left:?}");
    let outcome = AssertUnwindSafe(round_trip(&client, &version))
        .catch_unwind()
        .await;
    let left = clean(&client).await;
    assert!(left.is_empty(), "the live test could not delete {left:?}");
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
