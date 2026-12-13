//! Real import -> public session -> first-turn selection contract.
//!
//! Ordinary Cargo/nextest runs require the shared monorepo fixtures and never
//! rewrite them. `scripts/test-transfer-selection-contract.sh --regenerate`
//! is the explicit golden update route; `--output PATH` emits a fresh envelope.
//! Both require a clean, committed Cargo build. No provider turn is started.
//! Each case imports into its own copy of one once-migrated destination
//! database (`migrated_template`), keeping fsyncs out of the connect deadline.

use std::io::{Cursor, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use intent_core::{AgentId, Caller, WorkspaceApi, WorkspaceId};
use intent_store::Store;
use intentd_test_support::GuardedChild;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use intent_services::feature_api::{test_support::test_tempdir, Services, SettingsRegistry};

const TEST_NAME: &str = "transfer_selection_contract::public_import_matches_contract";
const SOURCE: &[u8] = include_bytes!("transfer_selection_contract.rs");
const BUILD_REVISION: Option<&str> = option_env!("TRANSFER_SELECTION_BUILD_REVISION");

fn sha256(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    Sha256::digest(bytes)
        .iter()
        .fold(String::with_capacity(64), |mut hex, byte| {
            write!(&mut hex, "{byte:02x}").unwrap();
            hex
        })
}

fn component_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn fixture_root() -> PathBuf {
    if let Some(path) = std::env::var_os("TRANSFER_SELECTION_FIXTURE_ROOT") {
        let path = PathBuf::from(path);
        assert!(
            path.is_absolute(),
            "TRANSFER_SELECTION_FIXTURE_ROOT must be absolute"
        );
        return path;
    }
    let root = component_root().join("../..");
    let modules = std::fs::read_to_string(root.join(".gitmodules")).unwrap_or_default();
    assert!(modules.lines().any(|line| line.trim() == "path = packages/intentd"),
        "standalone checkout: set TRANSFER_SELECTION_FIXTURE_ROOT to the shared monorepo fixture directory");
    root.join("docs/protocol/fixtures/transfer-selection")
}

fn read_json(path: &Path) -> Value {
    let bytes = std::fs::read(path).unwrap_or_else(|e| {
        panic!(
            "required fixture {}: {e}; set TRANSFER_SELECTION_FIXTURE_ROOT",
            path.display()
        )
    });
    serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn write_json(path: &Path, value: &Value) {
    std::fs::write(path, serde_json::to_vec_pretty(value).unwrap()).unwrap();
}

fn executable(path: &Path, text: &str) {
    std::fs::write(path, text).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
}

/// The import worker child, with its stdout and stderr in `worker.log`.
struct ImportWorker {
    child: GuardedChild,
    root: PathBuf,
}

impl ImportWorker {
    /// An isolated child avoids process-global HOME/PATH/auth caches racing other
    /// lib tests. It gets only fixture binaries, a fake login shell, and scratch
    /// settings/state. Its current Cargo-built test binary is the only Rust program.
    fn spawn(root: &Path, contract: &Value, fault: &str) -> Self {
        write_json(&root.join("contract.json"), contract);
        let bin = root.join(".augment/bin");
        std::fs::create_dir_all(&bin).unwrap();
        let sentinel =
            "#!/bin/sh\nprintf 'unexpected provider launch' > \"$HOME/provider-launched\"\nexit 91\n";
        for provider in ["auggie", "codex-acp"] {
            executable(&bin.join(provider), sentinel);
        }
        let shell = root.join("shell");
        executable(
            &shell,
            "#!/bin/sh\nprintf '__INTENT_PATH_S__%s__INTENT_PATH_E__' \"$PATH\"\n",
        );
        let log = std::fs::File::create(root.join("worker.log")).unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", TEST_NAME, "--nocapture"])
            .env_clear()
            .env("HOME", root)
            .env("XDG_CONFIG_HOME", root)
            .env("XDG_DATA_HOME", root)
            .env("PATH", &bin)
            .env("SHELL", shell)
            .env("TMPDIR", root)
            .env("TRANSFER_SELECTION_WORKER", root)
            .env("TRANSFER_SELECTION_FAULT", fault)
            .env("INTENTD_ASSERT_BOUND_CALLER", "1")
            .current_dir(root)
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        // Coverage children write distinct profiles, preserving nextest's file
        // placeholders, without inheriting credentials or provider configuration.
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        Self {
            child: GuardedChild::spawn(&mut command).unwrap(),
            root: root.to_path_buf(),
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.root.join("worker.log")).unwrap()
    }

    /// Block until the worker has logged `line`. Fails with the log when the
    /// worker exits, or a whole step budget passes, without it.
    fn wait_for_log(&mut self, line: &str) {
        let deadline = Instant::now() + intentd_test_support::STEP_CEILING;
        loop {
            // fixed-deadline: allow — poll interval; `deadline` bounds the wait
            let exited = self
                .child
                .wait_with_timeout(Duration::from_millis(20))
                .unwrap();
            let log = self.log();
            if log.contains(line) {
                return;
            }
            assert!(
                exited.is_none() && Instant::now() < deadline,
                "import worker never logged {line:?} (exit {exited:?}):\n{log}"
            );
        }
    }

    /// The observed cases, once the worker exits within `budget`. A failure
    /// carries the worker log, whose last `progress` line is the step the
    /// worker stopped in.
    fn finish(mut self, budget: Duration) -> Result<Value, String> {
        let failure = match self.child.wait_with_timeout(budget).unwrap() {
            Some(status) if status.success() => None,
            Some(status) => Some(format!("failed ({status})")),
            None => Some(format!("did not finish within {budget:?}")),
        };
        if let Some(failure) = failure {
            return Err(format!("import worker {failure}:\n{}", self.log()));
        }
        assert!(
            !self.root.join("provider-launched").exists(),
            "a provider was launched"
        );
        Ok(read_json(&self.root.join("cases.json")))
    }
}

fn run_imports(root: &Path, contract: &Value, fault: &str) -> Result<Value, String> {
    ImportWorker::spawn(root, contract, fault).finish(intentd_test_support::TEST_BUDGET)
}

/// Log one worker step, stamped with the time since the worker started.
/// A worker that ran out of time once left only "running 1 test" (intentd
/// merge-group run 48764664468): stuck or slow, and in which case, was unknown.
fn progress(started: Instant, step: &str) {
    eprintln!(
        "[import worker +{:.3}s] {step}",
        started.elapsed().as_secs_f64()
    );
}

/// Migrate one destination database for the whole worker run and close it,
/// leaving a single checkpointed file that every case copies.
///
/// Creating a database from nothing commits about six fsyncs (file creation,
/// the WAL switch and the `auto_vacuum` header) and every migration runs on
/// top of that. Those fsyncs once ran inside the write pool's 10s connect
/// deadline and stalled a case past it on a shared runner with a slow disk
/// ("write pool exhausted", cloudlands-fe merge-group run 39612275470);
/// `intent-store` now creates the file before the pool exists. The template
/// still saves each case the fsyncs and the migrations. A copy is still a
/// pristine destination per case (see
/// `template_copy_matches_a_fresh_destination`), and its `Store::open`
/// applies no migrations.
async fn migrated_template(dir: &Path) -> PathBuf {
    let path = dir.join("template.db");
    let store = Store::open(&path).await.unwrap();
    // `close` checkpoints with TRUNCATE, so the main file holds every page.
    // A non-empty WAL would mean copies silently lose committed rows.
    store.close().await;
    let mut wal = path.clone().into_os_string();
    wal.push("-wal");
    let wal_len = match std::fs::metadata(&wal) {
        Ok(meta) => meta.len(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => panic!("cannot inspect template WAL: {error}"),
    };
    assert_eq!(
        wal_len, 0,
        "template WAL was not checkpointed into the main file"
    );
    path
}

/// A per-case destination database: a copy of the template in `root`.
fn fresh_destination(template: &Path, root: &Path) -> PathBuf {
    let path = root.join("store.db");
    std::fs::copy(template, &path).unwrap();
    path
}

async fn import_case(
    root: &Path,
    template: &Path,
    contract: &Value,
    case: &Value,
    fault: &str,
) -> Value {
    let store = Store::open(&fresh_destination(template, root))
        .await
        .unwrap();
    let registry = Arc::new(SettingsRegistry::load(root.join("settings.toml")).unwrap());
    let defaults = &contract["destinationDefaults"];
    let mut enabled = contract["enabledProviders"].clone();
    enabled["codex"] = case["codexEnabled"].clone();
    let bin = PathBuf::from(std::env::var_os("HOME").unwrap()).join(".augment/bin");
    registry
        .apply(&[
            // Keep the model-selection snapshots on their explicit feature opt-outs.
            ("agentFeatures.peerAgents".into(), json!(false)),
            ("agentFeatures.secretRequests".into(), json!(false)),
            ("model.defaultProvider".into(), defaults["provider"].clone()),
            ("model.default".into(), defaults["model"].clone()),
            (
                "model.defaultReasoningEffort".into(),
                defaults["reasoningEffort"].clone(),
            ),
            ("providers.enabled".into(), enabled),
            (
                "providers.paths".into(),
                json!({"auggie": bin.join("auggie"), "codex": bin.join("codex-acp")}),
            ),
        ])
        .unwrap();
    let services = crate::register(Services::new_isolated(store.clone()))
        .with_settings_registry(registry)
        .with_models_cache_dir(root)
        .with_workspaces_root(root.join("workspaces"))
        .with_assets_root(root.join("assets"));
    for (provider, models) in contract["models"].as_object().unwrap() {
        let source = intent_services::feature_api::model_catalog::source_for(provider).unwrap();
        services.models_catalog_for_test().store_for_test(
            provider,
            &(source.version_key)(),
            models.as_array().unwrap().clone(),
        );
        assert_eq!(
            services.cached_models().fresh_catalog(provider).as_ref(),
            models.as_array()
        );
    }
    let workspace = WorkspaceId::from("ws-import-contract");
    let agent = AgentId::from("agent-import-contract");
    let timestamp = "2026-01-01T00:00:00Z";
    let manifest = json!({
        "formatVersion": 1, "creatingIntentdVersion": intent_core::transfer::CREATING_INTENTD_VERSION,
        "workspaceId": workspace.0, "createdAt": timestamp,
        "tables": [], "assets": [], "attachments": [],
        "git": {"hasRepository": false, "dirtyFiles": [], "sandboxBranches": [], "submodules": []}
    });
    let mut session_row = json!({
        "id": agent.0, "workspace_id": workspace.0, "name": "Transfer contract",
        "status": "idle", "is_active": 0, "created_at": timestamp, "updated_at": timestamp,
        "effort_levels": "[\"source-only-effort\"]"
    });
    session_row
        .as_object_mut()
        .unwrap()
        .extend(case["input"].as_object().unwrap().clone());
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default();
    zip.start_file("manifest.json", options).unwrap();
    write!(zip, "{manifest}").unwrap();
    for (table, row) in [
        (
            "workspace",
            json!({"id": workspace.0, "title": "Transfer contract", "branch": "main", "status": "Active", "created_at": timestamp, "updated_at": timestamp}),
        ),
        ("agent_session", session_row),
    ] {
        zip.start_file(format!("rows/{table}.jsonl"), options)
            .unwrap();
        writeln!(zip, "{row}").unwrap();
    }
    let archive = zip.finish().unwrap().into_inner();
    let digest = sha256(&archive);
    let begin = services
        .workspace_import_begin(manifest, archive.len() as u64, digest)
        .await
        .unwrap();
    let id = begin["importId"].as_str().unwrap().to_string();
    services
        .workspace_import_chunk(
            id.clone(),
            0,
            base64::engine::general_purpose::STANDARD.encode(archive),
        )
        .await
        .unwrap();
    services.workspace_import_commit(id).await.unwrap();

    if fault == "legacy-alias" && case["sourceProvider"] == "acp" {
        // Controlled equivalent of a0d0752: leave the active alias in the DB
        // after import. Public getSession must then fail the SAME assertions
        // as the positive exporter, independently of golden/provenance checks.
        sqlx::query("UPDATE agent_session SET provider = 'acp' WHERE id = ?")
            .bind(&agent.0)
            .execute(store.write_pool())
            .await
            .unwrap();
    }
    let stored_session = store
        .get_agent_session_with_transcript(&agent)
        .await
        .unwrap();
    let (provider, model, effort) =
        intent_services::feature_api::agent_manager::imported_spawn_selection_for_test(
            &stored_session,
            &services.effective_settings(),
        );
    let public = services.agent_get_session(agent, None).await.unwrap();
    let rows = store.transfer_export_rows(&workspace).await.unwrap();
    let raw = &rows
        .iter()
        .find(|(table, _)| table == "agent_session")
        .unwrap()
        .1[0];
    let persisted: serde_json::Map<String, Value> = [
        "provider",
        "model",
        "reasoning_effort",
        "last_turn_provider",
        "last_turn_model",
    ]
    .into_iter()
    .map(|key| (key.into(), raw[key].clone()))
    .collect();
    let observed = json!({
        "id": case["id"], "session": serde_json::to_value(public).unwrap(),
        "persisted": persisted,
        "firstTurn": {"provider": provider, "model": model, "reasoningEffort": effort}
    });
    assert_observation(
        case,
        &contract["expectations"][case["expectation"].as_str().unwrap()],
        &observed,
    );
    store.close().await;
    observed
}

fn assert_observation(case: &Value, expectation: &Value, observed: &Value) {
    for (key, expected) in expectation["selection"].as_object().unwrap() {
        if expected.is_null() {
            assert!(
                observed["session"].get(key).is_none(),
                "{}: Auto must omit {key}",
                case["id"]
            );
        } else {
            assert_eq!(
                &observed["session"][key], expected,
                "{}: public {key}",
                case["id"]
            );
        }
    }
    for group in ["expectedPersistedSelection", "expectedRawHistory"] {
        for (key, expected) in case[group].as_object().unwrap() {
            assert_eq!(
                &observed["persisted"][key], expected,
                "{}: raw {key}",
                case["id"]
            );
        }
    }
    assert_eq!(
        observed["firstTurn"], expectation["firstTurn"],
        "{}: first turn",
        case["id"]
    );
    for key in [
        "attentionRequestKind",
        "attentionRequestReason",
        "effortLevels",
    ] {
        assert!(
            observed["session"].get(key).is_none(),
            "{}: unexpected {key}",
            case["id"]
        );
    }
}

// Use the contract owner's serializer/normalizer, including its complete-row
// freshness comparison. No duplicated hashing or broad recursive scrubbing.
const VERIFY: &str = r"
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { isDeepStrictEqual } from 'node:util';
const [fixtureRoot, raw, component, mode, output, compiledRevision, compiledGenerator] = process.argv.slice(1);
// Follow symlinks before resolving parent segments. Use this same physical
// directory for validator discovery and every fixture read/write below.
const root = fs.realpathSync.native(fixtureRoot);
const { assertContract, assertGenerated, assertFresh, normalizeCases, hashJson, resolveGoldenPath } = await import(
  pathToFileURL(path.resolve(root, '../../../../scripts/check-transfer-selection-contract.mjs')));
const read = p => JSON.parse(fs.readFileSync(p, 'utf8'));
const contract = read(path.join(root, 'contract.json'));
assertContract(contract);
const goldenPath = await resolveGoldenPath({fixtureRoot: root, intentdRoot: component});
if (mode === 'golden-path') { console.log(goldenPath); process.exit(0); }
const cases = normalizeCases(read(raw));
if (mode === 'check') {
  const golden = read(goldenPath);
  assertGenerated(contract, golden);
  if (!isDeepStrictEqual(golden.cases, cases)) throw new Error('stale public-sessions.json: freshly imported full responses differ');
} else {
  const git = (...args) => execFileSync('git', ['-C', component, ...args], {encoding: 'utf8'}).trim();
  const revision = git('rev-parse', 'HEAD');
  if (git('status', '--porcelain', '--untracked-files=all')) throw new Error('export requires clean committed intentd source');
  if (compiledRevision !== revision) throw new Error('Cargo build revision differs: use scripts/test-transfer-selection-contract.sh');
  const generator = createHash('sha256').update(fs.readFileSync(path.join(component, 'crates/intent-svc-transfer/src/transfer_selection_contract.rs'))).digest('hex');
  if (generator !== compiledGenerator) throw new Error('compiled generator differs from source');
  const artifact = {formatVersion: 1, normalizationVersion: 1, provenance: {
    kind: 'intentd-public-import', generator: 'intent-svc-transfer/transfer-selection-contract',
    intentdRevision: revision, intentdDirty: false, generatorSha256: generator,
    contractSha256: hashJson(contract), payloadSha256: hashJson(cases),
  }, cases};
  assertGenerated(contract, artifact, {intentdRevision: revision, generatorSha256: generator});
  if (mode !== 'regenerate') assertFresh(contract, read(goldenPath), artifact);
  const destination = mode === 'regenerate' ? goldenPath : output;
  // An export cannot overwrite any existing file, especially a linked golden.
  fs.writeFileSync(destination, JSON.stringify(artifact, null, 2) + '\n', {flag: mode === 'regenerate' ? 'w' : 'wx'});
  console.log(`emitted ${cases.length} public imports from ${revision}: ${destination}`);
}
";

fn verify(root: &Path, rows: &Path, mode: &str, output: &Path) -> std::process::Output {
    Command::new("node")
        .env_remove("NODE_OPTIONS")
        .args(["--input-type=module", "-e", VERIFY])
        .arg(root)
        .arg(rows)
        .arg(component_root())
        .arg(mode)
        .arg(output)
        .arg(BUILD_REVISION.unwrap_or(""))
        .arg(sha256(SOURCE))
        .output()
        .expect("Node is required to validate the shared transfer-selection contract")
}

// Use the contract owner's selection for the committed component expectation.
fn fixture_golden(root: &Path) -> PathBuf {
    let result = verify(root, Path::new(""), "golden-path", Path::new(""));
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    PathBuf::from(String::from_utf8(result.stdout).unwrap().trim())
}

#[test]
fn validator_accepts_physical_fixture_aliases() {
    let fixtures = intent_core::canonicalize(fixture_root()).unwrap();
    let golden = fixture_golden(&fixtures);
    let temporary = test_tempdir("transfer-selection-paths-");
    let rows = temporary.path().join("rows.json");
    write_json(&rows, &read_json(&golden)["cases"]);
    let alias = temporary.path().join("external alias with spaces");
    std::os::unix::fs::symlink(&fixtures, &alias).unwrap();
    // A lexical sibling must not replace the physical target after alias/..
    // traversal. Its malformed input would fail validation if selected.
    let lexical = temporary.path().join("transfer-selection");
    std::fs::create_dir(&lexical).unwrap();
    write_json(&lexical.join("contract.json"), &json!({}));
    for root in [
        fixtures,
        alias.clone(),
        alias.join(""),
        alias.join("../transfer-selection"),
    ] {
        let result = verify(&root, &rows, "check", Path::new(""));
        assert!(
            result.status.success(),
            "{}: {}",
            root.display(),
            String::from_utf8_lossy(&result.stderr)
        );
    }
}

#[test]
fn validator_rejects_corrupt_physical_inputs_despite_valid_lexical_sibling() {
    let fixtures = intent_core::canonicalize(fixture_root()).unwrap();
    let golden = fixture_golden(&fixtures);
    let golden_name = golden.file_name().unwrap().to_str().unwrap();
    let temporary = test_tempdir("transfer-selection-corrupt-paths-");
    let rows = temporary.path().join("rows.json");
    write_json(&rows, &read_json(&golden)["cases"]);
    let physical_checkout = temporary.path().join("physical checkout");
    let lexical_checkout = temporary.path().join("lexical checkout");
    let physical = physical_checkout.join("docs/protocol/fixtures/transfer-selection");
    let lexical = lexical_checkout.join("docs/protocol/fixtures/transfer-selection");
    // Isolated mutation inputs only; both checkouts use the real shared validator.
    for (checkout, root) in [
        (&physical_checkout, &physical),
        (&lexical_checkout, &lexical),
    ] {
        std::fs::create_dir_all(root).unwrap();
        std::fs::create_dir(checkout.join("scripts")).unwrap();
        std::os::unix::fs::symlink(
            fixtures.join("../../../../scripts/check-transfer-selection-contract.mjs"),
            checkout.join("scripts/check-transfer-selection-contract.mjs"),
        )
        .unwrap();
        for file in ["contract.json", golden_name] {
            std::fs::copy(fixtures.join(file), root.join(file)).unwrap();
        }
    }
    let alias = lexical.parent().unwrap().join("alias with spaces");
    std::os::unix::fs::symlink(&physical, &alias).unwrap();
    let traversed = alias.join("../transfer-selection");
    for root in [&physical, &alias, &traversed] {
        let result = verify(root, &rows, "check", Path::new(""));
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }
    for (file, diagnostic) in [
        ("contract.json", "contract keys"),
        (golden_name, "generated envelope keys"),
    ] {
        let original = std::fs::read(physical.join(file)).unwrap();
        write_json(&lexical.join(file), &json!({}));
        let result = verify(&traversed, &rows, "check", Path::new(""));
        assert!(
            result.status.success(),
            "corrupt lexical {file}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        std::fs::write(lexical.join(file), &original).unwrap();
        write_json(&physical.join(file), &json!({}));
        for root in [&physical, &alias, &traversed] {
            let result = verify(root, &rows, "check", Path::new(""));
            let stderr = String::from_utf8_lossy(&result.stderr);
            assert!(
                !result.status.success(),
                "{} accepted corrupt {file}",
                root.display()
            );
            assert!(stderr.contains(diagnostic), "{}: {stderr}", root.display());
        }
        std::fs::write(physical.join(file), original).unwrap();
    }
}

/// Everything a destination database holds: schema, file-level pragmas, and
/// every row of every table (`quote()` keeps BLOBs exact), sorted.
///
/// `Store::open` seeds each new database with a random identity: the local
/// owner principal (id and creation time, which the seeded `__chief__`
/// workspace, its membership and authority rows reference) and the time that
/// membership was added. Copies of one template share those values; two fresh
/// databases never do. Exactly those values are masked, wherever they appear,
/// so every other value must still match. A new random seed fails this comparison until it
/// is listed here. The migration ledger's install times and durations are
/// left out.
async fn database_snapshot(store: &Store) -> Value {
    use sqlx::Row as _;
    let pool = store.write_pool();
    let mut identity: Vec<String> = Vec::new();
    for query in [
        "SELECT quote(id), quote(created_at), quote(updated_at) FROM principal",
        // Seeded by a separate statement, so `now` can be a millisecond later.
        "SELECT quote(added_at), NULL, NULL FROM workspace_member \
         WHERE workspace_id = '__chief__'",
    ] {
        let rows: Vec<(Option<String>, Option<String>, Option<String>)> =
            sqlx::query_as(query).fetch_all(pool).await.unwrap();
        for (first, second, third) in rows {
            identity.extend([first, second, third].into_iter().flatten());
        }
    }
    let mut snapshot = serde_json::Map::new();
    for pragma in ["auto_vacuum", "journal_mode"] {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!("PRAGMA {pragma}")))
            .fetch_one(pool)
            .await
            .unwrap();
        let value: String = row
            .try_get::<String, _>(0)
            .unwrap_or_else(|_| row.get::<i64, _>(0).to_string());
        snapshot.insert(pragma.into(), json!(value));
    }
    let schema: Vec<(String, String, String, Option<String>)> =
        sqlx::query_as("SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name")
            .fetch_all(pool)
            .await
            .unwrap();
    snapshot.insert("schema".into(), json!(schema));
    for (kind, table, _, _) in &schema {
        if kind != "table" {
            continue;
        }
        let columns: Vec<(String,)> = sqlx::query_as("SELECT name FROM pragma_table_info(?)")
            .bind(table)
            .fetch_all(pool)
            .await
            .unwrap();
        let quoted: Vec<String> = columns
            .iter()
            .filter(|(column,)| {
                table != "_sqlx_migrations"
                    || !matches!(column.as_str(), "installed_on" | "execution_time")
            })
            .map(|(column,)| format!("quote(\"{column}\")"))
            .collect();
        let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT {} FROM \"{table}\"",
            quoted.join(" || '|' || ")
        )))
        .fetch_all(pool)
        .await
        .unwrap();
        let mut rows: Vec<String> = rows
            .iter()
            .map(|row| {
                identity.iter().fold(row.clone(), |row, value| {
                    row.replace(value, "<per-database>")
                })
            })
            .collect();
        rows.sort();
        snapshot.insert(format!("rows:{table}"), json!(rows));
    }
    Value::Object(snapshot)
}

#[tokio::test]
async fn template_copy_matches_a_fresh_destination() {
    let scratch = test_tempdir("transfer-selection-template-");
    let template = migrated_template(scratch.path()).await;
    let copy_dir = test_tempdir("transfer-selection-copy-");
    let copied = fresh_destination(&template, copy_dir.path());

    // The copy records every migration, complete and unmodified, before any
    // Store opens it, so the per-case Store::open does no schema work.
    let ledger = intent_store::DiagnosticStore::open(&copied).await.unwrap();
    let status = ledger.migration_status().await.unwrap();
    ledger.close().await;
    assert!(status.is_current(), "template copy has pending migrations");

    let fresh_dir = test_tempdir("transfer-selection-fresh-");
    let fresh = Store::open(&fresh_dir.path().join("store.db"))
        .await
        .unwrap();
    let reused = Store::open(&copied).await.unwrap();
    assert_eq!(
        database_snapshot(&reused).await,
        database_snapshot(&fresh).await,
        "a template copy must be indistinguishable from a fresh destination"
    );
    reused.close().await;
    fresh.close().await;
}

#[test]
fn public_import_matches_contract() {
    if let Some(root) = std::env::var_os("TRANSFER_SELECTION_WORKER") {
        let started = Instant::now();
        let root = PathBuf::from(root);
        let contract = read_json(&root.join("contract.json"));
        let fault = std::env::var("TRANSFER_SELECTION_FAULT").unwrap();
        let cases = contract["cases"].as_array().unwrap();
        progress(started, &format!("started, {} cases", cases.len()));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let observed = runtime.block_on(intent_core::with_caller(Caller::Daemon, async {
            let template_dir = test_tempdir("transfer-selection-template-");
            let template = migrated_template(template_dir.path()).await;
            progress(started, "template database ready");
            let mut observations = Vec::new();
            for (index, case) in cases.iter().enumerate() {
                let id = case["id"].as_str().unwrap();
                progress(started, &format!("case {}/{} {id}", index + 1, cases.len()));
                if fault.strip_prefix("stall-in:") == Some(id) {
                    // Stands in for an import that never returns.
                    std::future::pending::<()>().await;
                }
                let temporary = test_tempdir("transfer-selection-case-");
                observations
                    .push(import_case(temporary.path(), &template, &contract, case, &fault).await);
            }
            progress(started, "all cases finished");
            Value::Array(observations)
        }));
        write_json(&root.join("cases.json"), &observed);
        progress(started, "wrote cases.json");
        return;
    }
    let fixtures = fixture_root();
    let temporary = test_tempdir("transfer-selection-run-");
    let rows = run_imports(
        temporary.path(),
        &read_json(&fixtures.join("contract.json")),
        "",
    )
    .unwrap();
    write_json(&temporary.path().join("fresh.json"), &rows);
    let output = std::env::var_os("TRANSFER_SELECTION_OUTPUT").map(PathBuf::from);
    let regenerate = std::env::var("TRANSFER_SELECTION_REGENERATE").is_ok_and(|value| value == "1");
    assert!(
        !regenerate || output.is_none(),
        "choose regeneration or export"
    );
    let mode = if regenerate {
        "regenerate"
    } else if output.is_some() {
        "export"
    } else {
        "check"
    };
    let result = verify(
        &fixtures,
        &temporary.path().join("fresh.json"),
        mode,
        output.as_deref().unwrap_or(Path::new("")),
    );
    assert!(
        result.status.success(),
        "contract validation failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    println!("{}", String::from_utf8_lossy(&result.stdout));
}

#[test]
fn rejects_legacy_alias_regression_and_cleans_failure() {
    let root;
    let failure;
    {
        let temporary = test_tempdir("transfer-selection-regression-");
        root = temporary.path().to_path_buf();
        failure = run_imports(
            &root,
            &read_json(&fixture_root().join("contract.json")),
            "legacy-alias",
        )
        .unwrap_err();
    }
    // The whole assertion text: a progress line also names the case.
    assert!(
        failure.contains("\"acp:direct:codex=true\": public provider"),
        "{failure}"
    );
    assert!(
        !root.exists(),
        "failed import temporary root leaked: {}",
        root.display()
    );
}

#[test]
fn timed_out_worker_reports_the_case_it_stopped_in() {
    let contract = read_json(&fixture_root().join("contract.json"));
    let cases = contract["cases"].as_array().unwrap();
    let line = |index: usize| {
        let id = cases[index]["id"].as_str().unwrap();
        format!("case {}/{} {id}", index + 1, cases.len())
    };
    let temporary = test_tempdir("transfer-selection-stall-");
    let fault = format!("stall-in:{}", cases[1]["id"].as_str().unwrap());
    let mut worker = ImportWorker::spawn(temporary.path(), &contract, &fault);
    worker.wait_for_log(&line(1));
    // The worker is stuck in its second case, so any budget runs out.
    let failure = worker.finish(Duration::ZERO).unwrap_err();

    assert!(failure.contains("did not finish within"), "{failure}");
    for index in [0, 1] {
        let logged = failure
            .lines()
            .find(|logged| logged.ends_with(&line(index)))
            .unwrap_or_else(|| panic!("no line for {}:\n{failure}", line(index)));
        let seconds = logged
            .strip_prefix("[import worker +")
            .and_then(|rest| rest.split_once("s] "))
            .and_then(|(seconds, _)| seconds.parse::<f64>().ok());
        assert!(seconds.is_some(), "no time since worker start: {logged}");
    }
    assert!(!failure.contains(&line(2)), "{failure}");
}

#[test]
fn full_response_drift_is_rejected_without_rewriting_golden() {
    let fixtures = fixture_root();
    let selected = Command::new("node")
        .env_remove("NODE_OPTIONS")
        .args(["--input-type=module", "-e", r"
import path from 'node:path';
import { pathToFileURL } from 'node:url';
const [fixtureRoot, intentdRoot] = process.argv.slice(1);
const { resolveGoldenPath } = await import(pathToFileURL(path.resolve(fixtureRoot, '../../../../scripts/check-transfer-selection-contract.mjs')));
console.log(await resolveGoldenPath({fixtureRoot, intentdRoot}));
"])
        .arg(&fixtures)
        .arg(component_root())
        .output()
        .unwrap();
    assert!(
        selected.status.success(),
        "{}",
        String::from_utf8_lossy(&selected.stderr)
    );
    let golden_path = PathBuf::from(String::from_utf8(selected.stdout).unwrap().trim());
    let golden = std::fs::read(&golden_path).unwrap();
    let legacy = std::fs::read(fixtures.join("public-sessions.json")).unwrap();
    let root;
    {
        let temporary = test_tempdir("transfer-selection-drift-");
        root = temporary.path().to_path_buf();
        let mut cases = read_json(&golden_path)["cases"].clone();
        let path = root.join("drift.json");
        write_json(&path, &cases);
        let clean = verify(&fixtures, &path, "check", Path::new(""));
        assert!(
            clean.status.success(),
            "clean selected payload must pass before mutation: {}",
            String::from_utf8_lossy(&clean.stderr)
        );
        cases[0]["session"]["unexpectedPublicField"] = json!(true);
        write_json(&path, &cases);
        let result = verify(&fixtures, &path, "check", Path::new(""));
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("stale public-sessions.json"));
    }
    assert!(!root.exists(), "comparison temporary root leaked");
    assert_eq!(std::fs::read(&golden_path).unwrap(), golden);
    assert_eq!(
        std::fs::read(fixtures.join("public-sessions.json")).unwrap(),
        legacy
    );
}
