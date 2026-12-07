//! Hand-rolled pause-point lint.
//!
//! Tests hold an operation part-way through with a pause point: the
//! operation signals "entered" and waits for a "release". Each suite used to
//! hand-roll one (`Gate`, `Pause`, `Park`, …), and every copy waited on both
//! signals with no time limit. On 2026-11-27 an orchestrator test run as plain
//! `cargo test` (so nextest's slow-timeout never applied) awaited
//! `park.entered` for an operation that had already failed, hung for about
//! six hours, and blocked a PR all that time.
//! `intentd_test_support::PausePoint` bounds every wait by `test_timeout` and
//! reports the operation's error when it ends before the pause point.
//!
//! This source-scanning test fails, naming `file:line`, for a `struct` that
//! looks like a hand-rolled pause point and is neither marked nor
//! grandfathered:
//!
//! - **Name** (test code only, see `source_lint::test_code_files`; items
//!   gated on `cfg(any(test, feature = "test-hooks"))` count): a CamelCase
//!   word of its name is one of [`PAUSE_WORDS`] (`Gate`, `Pause`, `Park`,
//!   `Hold`, `Latch`, `Checkpoint`, …): `Gate`, `WritePause`, `ParkLease`.
//!   Adjectives (`GatedSecrets`, `PausedStore`) name the fake that owns one,
//!   not the pause point, and do not count.
//! - **Shape** (anywhere, production code too): its named fields include one
//!   of [`ENTERED_FIELDS`] and one of [`RELEASE_FIELDS`] (`entered` +
//!   `release`), whatever it is called. Outside test code both fields must
//!   also hold a signal type ([`SIGNAL_TYPES`]: `Notify`, a channel end, …).
//! - **Notify pair** (anywhere): a parenthesized group with two or more
//!   elements that each name a `Notify` — the tuple form of the same pause
//!   (`Mutex<Option<(Arc<Notify>, Arc<Notify>)>>`, `(Notify::new(),
//!   Notify::new())`, or `entered: &Notify, release: &Notify` parameters). Test seams built into the library
//!   (`SupervisePark`, `CompletionClassifyPark`) used to be ungated, so a
//!   test-code-only scan never saw their unbounded waits.
//!
//! Fix: hold a `PausePoint` instead (outside test code, gate the seam on
//! `cfg(any(test, feature = "test-hooks"))` first) (`pause.pause().await` /
//! `pause_blocking()` in the fake, `pause.reached(&mut op).await` and
//! `pause.release()` in the test). A struct that only looks like one opts
//! out with a standalone `// pause-point: allow — <reason>` on the line above
//! the `struct` keyword or above its first attribute; a marker without a
//! reason never exempts and is itself reported.
//!
//! Baseline (`tests/baselines/pause_point/<crate>.txt`, one file per crate):
//! `<path> <count>` per file that still has hand-rolled pause points. It only
//! ratchets down; `INTENTD_UPDATE_PAUSE_POINT_BASELINE=1` rewrites it after a
//! migration and refuses to raise or add an entry.

use std::collections::BTreeMap;

use intentd_test_support::source_lint::{
    count_baseline_file, markers_by_line, matching_close, read_count_baselines, statement_line,
    test_code_files, tokenize, workspace_root, write_count_baselines, Marker, TestCodeText, Token,
};

const TAG: &str = "pause-point";
const BASELINE_DIR: &str = "crates/intentd-test-support/tests/baselines/pause_point";
const BASELINE_HEADER: &str = "# Hand-rolled test pause points not yet moved to \
intentd_test_support::PausePoint (pause_point_lint). Ratchets down only.";

/// CamelCase name words that make a struct a pause point.
const PAUSE_WORDS: &[&str] = &[
    "Gate",
    "Gates",
    "Pause",
    "Pauses",
    "Park",
    "Parks",
    "Hold",
    "Holds",
    "Latch",
    "Checkpoint",
    "Stall",
];
/// Field names for the "the operation got here" half of a pause point.
const ENTERED_FIELDS: &[&str] = &[
    "entered", "reached", "arrived", "parked", "paused", "started",
];
/// Extra words for the "got here" half, matched only as one `_`-separated
/// word of a signal-typed field (`start_seen`, `pat_held`).
const ENTERED_WORDS: &[&str] = &["seen", "held"];
/// Field names for the "let it continue" half.
const RELEASE_FIELDS: &[&str] = &[
    "release", "released", "resume", "proceed", "unblock", "unpark", "go",
];
/// Type words that make a field a signal. Outside test code a pause-point
/// shape counts only when its fields hold one, so plain data such as
/// `started: Instant` + `released: bool` is not reported.
const SIGNAL_TYPES: &[&str] = &[
    "Notify",
    "Semaphore",
    "Barrier",
    "Condvar",
    "Sender",
    "Receiver",
    "UnboundedSender",
    "UnboundedReceiver",
    "oneshot",
    "mpsc",
    "watch",
    "broadcast",
];
/// Channel-end and signal suffixes stripped from a field name before it is
/// matched (`entered_tx`, `release_rx`, `started_signal`).
const FIELD_SUFFIXES: &[&str] = &[
    "_tx",
    "_rx",
    "_sender",
    "_receiver",
    "_signal",
    "_notify",
    "_ch",
];

#[derive(Debug)]
struct Hit {
    line: usize,
    name: String,
    malformed: bool,
    /// Outside test code: a seam compiled into production.
    production: bool,
}

/// CamelCase words of `name`, each in `Title` case. An acronym run is one
/// word and ends before the capital that starts the next word, so
/// `GATEState` reads as `Gate`, `State` and `HTTPGate` as `Http`, `Gate`.
fn camel_words(name: &str) -> Vec<String> {
    let chars: Vec<char> = name.chars().collect();
    let mut words: Vec<String> = Vec::new();
    let mut current = String::new();
    for (i, &c) in chars.iter().enumerate() {
        if c == '_' {
            if !current.is_empty() {
                words.push(std::mem::take(&mut current));
            }
            continue;
        }
        let prev = i.checked_sub(1).map(|p| chars[p]);
        let next = chars.get(i + 1).copied();
        let starts_word = c.is_ascii_uppercase()
            && !current.is_empty()
            && (prev.is_some_and(|p| !p.is_ascii_uppercase())
                || next.is_some_and(|n| n.is_ascii_lowercase()));
        if starts_word {
            words.push(std::mem::take(&mut current));
        }
        current.push(c);
    }
    if !current.is_empty() {
        words.push(current);
    }
    words
        .into_iter()
        .map(|w| {
            let mut chars = w.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_ascii_uppercase().to_string() + &chars.as_str().to_ascii_lowercase()
            })
        })
        .collect()
}

/// `field` without one [`FIELD_SUFFIXES`] suffix.
fn field_stem(field: &str) -> &str {
    FIELD_SUFFIXES
        .iter()
        .find_map(|suffix| field.strip_suffix(suffix))
        .filter(|stem| !stem.is_empty())
        .unwrap_or(field)
}

/// Index of the token that ends the `struct` item whose keyword is at `at`:
/// the `;` of a unit or tuple struct, or the `}` closing its body.
fn struct_end(tokens: &[Token], at: usize) -> usize {
    let depth = tokens[at].depth;
    let mut i = at + 1;
    while i < tokens.len() {
        let t = &tokens[i];
        if t.depth == depth && (t.is(";") || t.is("}")) {
            return i;
        }
        i += 1;
    }
    tokens.len() - 1
}

/// Named fields of the `{ … }` body opening at token `open`, each with
/// whether its type names one of [`SIGNAL_TYPES`].
fn fields(tokens: &[Token], open: usize) -> Vec<(String, bool)> {
    let depth = tokens[open].depth + 1;
    let closes = |t: &Token| t.is("}") && t.depth + 1 == depth;
    let mut out: Vec<(String, bool)> = Vec::new();
    let mut i = open + 1;
    while i < tokens.len() && !closes(&tokens[i]) {
        let t = &tokens[i];
        if t.depth == depth && t.is_ident() && tokens.get(i + 1).is_some_and(|n| n.is(":")) {
            out.push((t.text.clone(), false));
        } else if let Some(last) = out.last_mut() {
            last.1 |= SIGNAL_TYPES.contains(&t.text.as_str());
        }
        i += 1;
    }
    out
}

/// Why the `struct` at `at` is a pause point; outside test code
/// (`in_test` false) only its shape counts.
fn why(tokens: &[Token], at: usize, in_test: bool) -> Option<String> {
    let name = &tokens[at + 1].text;
    // A fake that holds the shared helper is the migration, not a hand-rolled
    // pause point (`struct WritePause { pause: Arc<PausePoint> }`).
    if tokens[at + 1..=struct_end(tokens, at)]
        .iter()
        .any(|t| t.is("PausePoint"))
    {
        return None;
    }
    if in_test
        && camel_words(name)
            .iter()
            .any(|w| PAUSE_WORDS.contains(&w.as_str()))
    {
        return Some(name.clone());
    }
    let open = tokens[at + 2..]
        .iter()
        .position(|t| t.is("{") || t.is(";") || t.is("("))
        .map(|p| at + 2 + p)
        .filter(|p| tokens[*p].is("{"))?;
    let fields = fields(tokens, open);
    // An exact name counts in test code whatever its type; a name with the
    // word anywhere among its `_`-separated words (`release_start`,
    // `start_seen`) counts only when the field holds a signal.
    let has = |set: &[&str], words: &[&str]| {
        fields.iter().any(|(f, signal)| {
            let stem = field_stem(f);
            (set.contains(&stem) && (in_test || *signal))
                || (*signal
                    && stem
                        .split('_')
                        .any(|w| set.contains(&w) || words.contains(&w)))
        })
    };
    (has(ENTERED_FIELDS, ENTERED_WORDS) && has(RELEASE_FIELDS, &[])).then(|| name.clone())
}

/// Name of a [`Hit`] for an `(entered, release)` Notify pair.
const NOTIFY_PAIR: &str = "(Notify, Notify)";

/// Whether the `(` at `open` groups two or more elements that each name a
/// `Notify`: an `(entered, release)` pair as a type (`Option<(Arc<Notify>,
/// Arc<Notify>)>`), a constructor or a parameter list.
fn is_notify_pair(tokens: &[Token], open: usize) -> bool {
    let Some(close) = matching_close(tokens, open) else {
        return false;
    };
    let depth = tokens[open].depth + 1;
    // Commas inside generic arguments (`HashMap<K, V>`) do not split.
    let mut angles = 0usize;
    let mut with_notify = 0;
    let mut current = false;
    for t in &tokens[open + 1..close] {
        if t.is("<") {
            angles += 1;
        } else if t.is(">") {
            angles = angles.saturating_sub(1);
        }
        if t.depth == depth && angles == 0 && t.is(",") {
            with_notify += usize::from(current);
            current = false;
        } else {
            current |= t.is("Notify");
        }
    }
    with_notify + usize::from(current) >= 2
}

fn scan_source(src: &str, whole: bool) -> Vec<Hit> {
    let text = TestCodeText::new(src, whole);
    let markers = markers_by_line(src, &text.lexed.line_comments, TAG);
    let marker = |line: usize| {
        line.checked_sub(1)
            .and_then(|above| markers.get(above))
            .copied()
            .unwrap_or(Marker::Absent)
    };
    let tokens = tokenize(&text.chars);
    let mut out = Vec::new();
    for (at, token) in tokens.iter().enumerate() {
        let (name, in_test) = if token.is("(") && is_notify_pair(&tokens, at) {
            (NOTIFY_PAIR.to_string(), text.in_test(token.start))
        } else if token.is("struct") && tokens.get(at + 1).is_some_and(Token::is_ident) {
            let in_test = text.in_test(token.start);
            let Some(name) = why(&tokens, at, in_test) else {
                continue;
            };
            (name, in_test)
        } else {
            continue;
        };
        let consulted = [
            marker(token.line),
            marker(statement_line(&text.chars, token.start)),
        ];
        if consulted.contains(&Marker::WithReason) {
            continue;
        }
        out.push(Hit {
            line: token.line,
            name,
            malformed: consulted.contains(&Marker::Malformed),
            production: !in_test,
        });
    }
    out
}

fn report(found: &BTreeMap<String, Vec<Hit>>, baseline: &BTreeMap<String, usize>) -> String {
    let mut out = Vec::new();
    for (path, hits) in found {
        for hit in hits.iter().filter(|h| h.malformed) {
            out.push(format!(
                "{path}:{}: `// {TAG}: allow` marker above `{}` needs a reason \
                 (`// {TAG}: allow — <reason>`)",
                hit.line, hit.name
            ));
        }
        let count = hits.len();
        let file = count_baseline_file(BASELINE_DIR, path);
        match baseline.get(path).copied() {
            Some(allowed) if count == allowed => {}
            None if count == 0 => {}
            Some(allowed) if count < allowed => out.push(if count == 0 {
                format!(
                    "{path}: no hand-rolled pause points left but the baseline allows {allowed}; \
                     remove its line from {file}: `{path} {allowed}`"
                )
            } else {
                format!(
                    "{path}: {count} hand-rolled pause point(s) but the baseline allows \
                     {allowed}; replace its line in {file} with: `{path} {count}`"
                )
            }),
            allowed => {
                let allowed = allowed.map_or_else(
                    || "the baseline has no entry for it".to_string(),
                    |n| format!("the baseline allows {n}"),
                );
                out.push(format!(
                    "{path}: {count} hand-rolled pause point(s), {allowed}:"
                ));
                for hit in hits {
                    let gate = if hit.production {
                        " (compiled into production: gate it on \
                         `cfg(any(test, feature = \"test-hooks\"))`)"
                    } else {
                        ""
                    };
                    let kind = if hit.name == NOTIFY_PAIR {
                        ""
                    } else {
                        "struct "
                    };
                    out.push(format!("  {path}:{}: {kind}{}{gate}", hit.line, hit.name));
                }
                out.push(
                    "  fix: hold an `intentd_test_support::PausePoint` instead — the fake calls \
                     `pause.pause().await` (or `pause_blocking()`), the test calls \
                     `pause.reached(&mut op).await` then `pause.release()`. Its waits are bounded \
                     by `test_timeout` even under plain `cargo test`, and `reached` fails with \
                     the operation's error if it ends before the pause point (a hand-rolled \
                     pause point hung a test for six hours on 2026-11-27). A struct that only \
                     looks like one: `// pause-point: allow — <reason>` on the line above."
                        .to_string(),
                );
            }
        }
    }
    for (path, allowed) in baseline {
        if !found.contains_key(path) {
            out.push(format!(
                "{path}: no longer exists; remove its line from {}: `{path} {allowed}`",
                count_baseline_file(BASELINE_DIR, path)
            ));
        }
    }
    out.join("\n")
}

#[test]
fn test_pause_points_use_the_bounded_helper() {
    let root = workspace_root();
    let baseline = read_count_baselines(&root, BASELINE_DIR, "hand-rolled pause points")
        .unwrap_or_else(|e| panic!("{e}"));
    // Every source file: test code by name or shape, production code by
    // shape (`scan_source`).
    let found: BTreeMap<String, Vec<Hit>> = test_code_files(&root)
        .into_iter()
        // Blanking only removes text, so a file without `struct` or
        // `Notify` has no hit;
        // a baselined one is kept so its entry reads "none left", not "gone".
        .filter(|file| {
            file.src.contains("struct")
                || file.src.contains("Notify")
                || baseline.contains_key(&file.rel)
        })
        .map(|file| {
            let hits = scan_source(&file.src, file.whole);
            (file.rel, hits)
        })
        .collect();
    if std::env::var_os("INTENTD_UPDATE_PAUSE_POINT_BASELINE").is_some() {
        let raised: Vec<String> = found
            .iter()
            .filter(|(path, hits)| hits.len() > baseline.get(*path).copied().unwrap_or(0))
            .map(|(path, hits)| format!("{path} {}", hits.len()))
            .collect();
        let malformed = found.values().flatten().any(|h| h.malformed);
        assert!(
            raised.is_empty() && !malformed,
            "update mode only lowers the baselines in {BASELINE_DIR}/; fix these first:\n{}",
            report(&found, &baseline)
        );
        let counts = found
            .iter()
            .map(|(path, hits)| (path.clone(), hits.len()))
            .collect();
        write_count_baselines(&root, BASELINE_DIR, BASELINE_HEADER, &counts)
            .unwrap_or_else(|e| panic!("{e}"));
        return;
    }
    let report = report(&found, &baseline);
    assert!(
        report.is_empty(),
        "hand-rolled test pause points out of step with {BASELINE_DIR}/:\n\n{report}\n"
    );
}

// ---- fixtures ---------------------------------------------------------------

fn names(src: &str, whole: bool) -> Vec<(usize, String)> {
    scan_source(src, whole)
        .into_iter()
        .map(|h| (h.line, h.name))
        .collect()
}

#[test]
fn a_new_ad_hoc_pause_struct_is_flagged() {
    let src = "\
struct Gate {
    entered: Notify,
    release: Semaphore,
}
pub(crate) struct WritePause;
struct ParkLease(u8);
";
    assert_eq!(
        names(src, true),
        vec![
            (1, "Gate".into()),
            (5, "WritePause".into()),
            (6, "ParkLease".into())
        ]
    );
}

#[test]
fn an_entered_and_release_pair_is_flagged_under_any_name() {
    let src = "struct Rendezvous {\n    entered: oneshot::Sender<()>,\n    \
               release: mpsc::Receiver<()>,\n}\n";
    assert_eq!(names(src, true), vec![(1, "Rendezvous".into())]);
}

#[test]
fn ordinary_structs_and_adjectives_pass() {
    let src = "\
struct GatedSecrets { inner: Store, gate: Mutex<Option<u8>> }
struct PausedStore { entered: bool }
struct Gateway { release: u8 }
struct Nested { a: Inner }
struct Inner { entered: u8 }
struct Outer { inner: Inner, release: u8 }
";
    assert!(names(src, true).is_empty(), "{:?}", names(src, true));
}

#[test]
fn suffixed_channel_fields_and_started_go_pairs_are_flagged() {
    let src = "\
struct HeldClaim { started: Arc<Notify>, release: Arc<Notify> }
struct Handshake { entered_tx: oneshot::Sender<()>, release_rx: mpsc::Receiver<()> }
struct Starter { started_signal: Notify, go: Semaphore }
struct Timing { started: Instant, elapsed: Duration }
";
    assert_eq!(
        names(src, true),
        vec![
            (1, "HeldClaim".into()),
            (2, "Handshake".into()),
            (3, "Starter".into())
        ]
    );
}

#[test]
fn a_fake_holding_the_shared_helper_passes() {
    let src = "\
struct WritePause { pause: Arc<PausePoint>, op: &'static str }
struct StoreGate(Arc<intentd_test_support::PausePoint>);
struct Gate { entered: Notify, release: Semaphore }
";
    assert_eq!(names(src, true), vec![(3, "Gate".into())]);
}

#[test]
fn notify_pairs_are_flagged_as_types_values_and_parameters() {
    let src = "\
struct Probe { pause: Mutex<Option<(Arc<Notify>, Arc<Notify>)>> }
fn gate() { let g = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new())); }
async fn hold(entered: &Notify, release: &Notify) {}
fn one(changed: &Notify, n: usize) {}
const S: (u8, u8) = (1, 2);
type Keyed = (HashMap<Arc<Notify>, Arc<Notify>>, u8);
type Nested = Option<((Arc<Notify>, u8), Arc<Notify>)>;
";
    let pair = || NOTIFY_PAIR.to_string();
    assert_eq!(
        names(src, true),
        vec![(1, pair()), (2, pair()), (3, pair()), (7, pair())],
        "generic commas do not split; nested elements still count"
    );
    assert_eq!(names(src, false).len(), 4, "production code counts too");
}

#[test]
fn affixed_signal_fields_are_flagged() {
    let src = "\
struct Executor { hold_start: AtomicBool, start_seen: Notify, release_start: Notify }
struct MockFlags { pat_held: Notify, release_pat: Notify }
struct Clock { started_at: Instant, release_date: String }
struct Bus { start_seen: Notify, shutdown: Notify }
";
    assert_eq!(
        names(src, true),
        vec![(1, "Executor".into()), (2, "MockFlags".into())]
    );
}

#[test]
fn acronym_runs_split_into_words() {
    assert_eq!(camel_words("GATEState"), ["Gate", "State"]);
    assert_eq!(camel_words("HTTPGate"), ["Http", "Gate"]);
    assert_eq!(camel_words("write_pause"), ["Write", "Pause"]);
    assert_eq!(camel_words("GatedSecrets"), ["Gated", "Secrets"]);
    assert_eq!(camel_words("Gateway"), ["Gateway"]);
}

#[test]
fn names_count_only_in_test_code() {
    let src = "\
pub struct Gate { state: u8 }
pub struct AdmissionHold;
#[cfg(test)]
mod tests {
    struct Pause;
}
";
    assert_eq!(names(src, false), vec![(5, "Pause".into())]);
}

#[test]
fn an_ungated_seam_in_production_code_is_flagged_by_shape() {
    let src = "\
/// Test seam: signal `entered`, await `release`.
#[derive(Default)]
pub struct SupervisePark {
    pub entered: tokio::sync::Notify,
    pub release: tokio::sync::Notify,
}
pub(crate) struct PendingMarkerMutationPark {
    target: String,
    pub(crate) entered: tokio::sync::Notify,
    pub(crate) release: tokio::sync::Notify,
}
pub struct Rendezvous { started_tx: Option<oneshot::Sender<()>>, go: Arc<Semaphore> }
pub struct Timing { started: Instant, released: bool }
pub struct Half { entered: Notify, release: bool }
";
    let hits = scan_source(src, false);
    let found: Vec<_> = hits
        .iter()
        .map(|h| (h.line, h.name.as_str(), h.production))
        .collect();
    assert_eq!(
        found,
        vec![
            (3, "SupervisePark", true),
            (7, "PendingMarkerMutationPark", true),
            (12, "Rendezvous", true)
        ]
    );
}

#[test]
fn a_test_hooks_gated_seam_is_test_code() {
    let src = "\
#[cfg(any(test, feature = \"test-hooks\"))]
pub struct SupervisePark {
    pub entered: tokio::sync::Notify,
    pub release: tokio::sync::Notify,
}
#[cfg(any(test, feature = \"test-hooks\"))]
pub struct LeaseGate;
#[cfg(any(test, feature = \"test-hooks\"))]
pub type CompletionClassifyPark = intentd_test_support::PausePoint;
#[cfg(not(any(test, feature = \"test-hooks\")))]
pub enum SupervisePark {}
";
    let hits = scan_source(src, false);
    let found: Vec<_> = hits
        .iter()
        .map(|h| (h.line, h.name.as_str(), h.production))
        .collect();
    assert_eq!(
        found,
        vec![(2, "SupervisePark", false), (7, "LeaseGate", false)]
    );
}

#[test]
fn a_marker_with_a_reason_exempts_and_one_without_is_reported() {
    let src = "\
// pause-point: allow — admission gate under test, not a pause point
struct RemovalAdmissionGate;
#[derive(Default)]
// pause-point: allow
struct Gate;
// pause-point: allow — derive above is covered
#[derive(Default)]
struct Hold;
";
    let hits = scan_source(src, true);
    assert_eq!(hits.len(), 1, "{hits:?}");
    assert_eq!(hits[0].line, 5);
    assert!(hits[0].malformed);
}

#[test]
fn comments_and_strings_never_count() {
    let src = "// struct Gate { entered: u8, release: u8 }\nconst S: &str = \"struct Pause;\";\n";
    assert!(names(src, true).is_empty());
}

#[test]
fn report_follows_the_ratchet() {
    let hit = |line| Hit {
        line,
        name: "Gate".into(),
        malformed: false,
        production: false,
    };
    let path = "crates/x/tests/a.rs".to_string();
    let mut found = BTreeMap::new();
    found.insert(path.clone(), vec![hit(1), hit(2)]);
    let mut baseline = BTreeMap::new();
    assert!(report(&found, &baseline).contains("the baseline has no entry"));
    baseline.insert(path.clone(), 2);
    assert!(report(&found, &baseline).is_empty());
    baseline.insert(path.clone(), 3);
    assert!(report(&found, &baseline).contains("`crates/x/tests/a.rs 2`"));
    baseline.insert("crates/x/tests/gone.rs".into(), 1);
    assert!(report(&found, &baseline).contains("no longer exists"));
}
