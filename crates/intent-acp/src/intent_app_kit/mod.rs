//! The intent-app kit, vendored from intent-hq/intent-apps by
//! `scripts/sync-intent-app-kit.sh` (`resources/intent-app-kit/`): the
//! `intent-app` skill, the manifest schema, the app templates and one copy
//! of the browser SDK.
//!
//! Agents reach it without a clone in two ways. intent-services writes
//! [`skill_files`] to a daemon-owned skills root, so every agent lists the
//! `intent-app` skill and can read the templates next to it, and
//! `ws.appLibrary.scaffold` writes [`scaffold`]'s files into the caller's
//! workspace.

mod files;

use files::FILES;

/// `intent-hq/intent-apps <commit>`: the vendored upstream revision.
pub const UPSTREAM: &str = include_str!("../../resources/intent-app-kit/UPSTREAM");

/// The skill's directory name and `name:`.
pub const SKILL_NAME: &str = "intent-app";

/// The templates [`scaffold`] accepts, the default first.
pub const TEMPLATES: &[&str] = &["quick-call", "repo-glance"];

const SDK_DIR: &str = "intent-sdk/";
const MANIFEST_FILE: &str = "intent-app.json";

/// What the daemon adds after the upstream skill: where this Intent keeps
/// the kit, and the workspace API calls that replace the npm CLI.
const LOCAL_NOTES: &str = r#"

## In this Intent

You do not need a clone of `intent-hq/intent-apps` or its npm CLI:

- Scaffold a bundle from a template into the workspace with
  `ws.appLibrary.scaffold({ path: "apps/<id>", id: "<id>", name: "<Name>", template: "quick-call" })`
  (`template` is `quick-call` or `repo-glance`). It writes the template, its
  `intent-sdk/` and a manifest with your `id` and `name`, and refuses a folder
  that is not empty.
- The same files are next to this skill: `templates/<template>/` (without the SDK),
  `intent-sdk/` and `schema/intent-app.schema.json`.
- Validate with `ws.appLibrary.install({ path, dryRun: true })` instead of
  `intent-apps validate`; it returns the same `invalid-manifest` errors and the
  `risk` tier.
"#;

/// The skill directory's files: `SKILL.md` with [`LOCAL_NOTES`], the schema,
/// the templates without their SDK copies and `intent-sdk/` once.
#[must_use]
pub fn skill_files() -> Vec<(&'static str, Vec<u8>)> {
    FILES
        .iter()
        .map(|(path, bytes)| {
            if *path == "SKILL.md" {
                let mut out = bytes.to_vec();
                out.extend_from_slice(LOCAL_NOTES.as_bytes());
                (*path, out)
            } else {
                (*path, bytes.to_vec())
            }
        })
        .collect()
}

/// A short fingerprint of [`skill_files`], so a writer can tell an
/// up-to-date copy from an old one.
#[must_use]
pub fn skill_version() -> String {
    // FNV-1a over every path and its bytes: stable across builds and
    // platforms, with no extra dependency.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for (path, bytes) in skill_files() {
        for byte in path.bytes().chain([0]).chain(bytes).chain([0]) {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
    }
    format!("{}#{hash:016x}", UPSTREAM.trim().replace(' ', "@"))
}

/// Why a scaffold request is refused.
#[derive(Debug, PartialEq, Eq)]
pub enum ScaffoldError {
    UnknownTemplate(String),
    InvalidId(String),
    InvalidName(String),
}

impl std::fmt::Display for ScaffoldError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownTemplate(t) => write!(
                f,
                "unknown-template: `{t}` is not a template; use one of {}",
                TEMPLATES.join(", ")
            ),
            Self::InvalidId(id) => write!(
                f,
                "invalid-manifest: id `{id}` must be 3-64 characters of a-z, 0-9 and -, not starting or ending with - {{\"field\":\"/id\"}}"
            ),
            Self::InvalidName(_) => write!(
                f,
                "invalid-manifest: name must be 1-64 characters with no control characters {{\"field\":\"/name\"}}"
            ),
        }
    }
}

/// The manifest `id` rule (intent-apps `schema/intent-app.schema.json`).
#[must_use]
pub fn valid_app_id(id: &str) -> bool {
    (3..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !id.starts_with('-')
        && !id.ends_with('-')
}

fn valid_app_name(name: &str) -> bool {
    (1..=64).contains(&name.chars().count()) && !name.chars().any(char::is_control)
}

/// The files of a new bundle from `template`, relative to the bundle
/// folder: the template's files with `intent-sdk/` and the manifest's `id`
/// and `name` replaced. `template` defaults to the first of [`TEMPLATES`].
///
/// # Errors
/// An unknown template, or an `id` or `name` the manifest schema refuses.
pub fn scaffold(
    template: Option<&str>,
    id: &str,
    name: &str,
) -> Result<Vec<(String, Vec<u8>)>, ScaffoldError> {
    let template = template.unwrap_or(TEMPLATES[0]);
    if !TEMPLATES.contains(&template) {
        return Err(ScaffoldError::UnknownTemplate(template.to_owned()));
    }
    if !valid_app_id(id) {
        return Err(ScaffoldError::InvalidId(id.to_owned()));
    }
    if !valid_app_name(name) {
        return Err(ScaffoldError::InvalidName(name.to_owned()));
    }
    let prefix = format!("templates/{template}/");
    let mut out = Vec::new();
    for (path, bytes) in FILES {
        if let Some(rel) = path.strip_prefix(&prefix) {
            let bytes = if rel == MANIFEST_FILE {
                rename_manifest(template, bytes, id, name)
            } else {
                bytes.to_vec()
            };
            out.push((rel.to_owned(), bytes));
        } else if path.starts_with(SDK_DIR) {
            out.push(((*path).to_owned(), bytes.to_vec()));
        }
    }
    Ok(out)
}

/// The template manifest with its `id` and `name` values swapped, keeping
/// the file's own layout. Upstream templates write both as `"key": "value"`
/// on their own line (the kit tests hold every template to that).
fn rename_manifest(template: &str, bytes: &[u8], id: &str, name: &str) -> Vec<u8> {
    let text = String::from_utf8_lossy(bytes);
    let value: serde_json::Value =
        serde_json::from_str(&text).expect("vendored template manifest is JSON");
    let mut out = text.into_owned();
    for (key, new) in [("id", id), ("name", name)] {
        let old = value[key].as_str().unwrap_or(template);
        let from = format!("\"{key}\": {}", serde_json::Value::from(old));
        let to = format!("\"{key}\": {}", serde_json::Value::from(new));
        out = out.replacen(&from, &to, 1);
    }
    out.into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_include_list_names_every_vendored_file() {
        let root =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("resources/intent-app-kit");
        let mut on_disk = Vec::new();
        let mut stack = vec![root.clone()];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    stack.push(path);
                } else {
                    let rel = path
                        .strip_prefix(&root)
                        .unwrap()
                        .to_string_lossy()
                        .replace('\\', "/");
                    if rel != "UPSTREAM" {
                        on_disk.push(rel);
                    }
                }
            }
        }
        on_disk.sort();
        let mut listed: Vec<String> = FILES.iter().map(|(p, _)| (*p).to_owned()).collect();
        listed.sort();
        assert_eq!(listed, on_disk, "run scripts/sync-intent-app-kit.sh");
    }

    #[test]
    fn the_skill_is_named_intent_app_and_points_at_the_local_kit() {
        let files = skill_files();
        let skill = files.iter().find(|(p, _)| *p == "SKILL.md").unwrap();
        let text = std::str::from_utf8(&skill.1).unwrap();
        assert!(text.starts_with("---\nname: intent-app\n"), "{text}");
        assert!(text.contains("ws.appLibrary.scaffold({ path: \"apps/<id>\""));
        assert!(UPSTREAM.starts_with("intent-hq/intent-apps "));
        assert!(skill_version().starts_with("intent-hq/intent-apps@"));
    }

    #[test]
    fn every_template_scaffolds_a_complete_bundle() {
        for template in TEMPLATES {
            let files = scaffold(Some(template), "my-app", "My \"App\"").unwrap();
            let paths: Vec<&str> = files.iter().map(|(p, _)| p.as_str()).collect();
            for want in [
                "intent-app.json",
                "index.html",
                "icon.png",
                "intent-sdk/index.js",
            ] {
                assert!(paths.contains(&want), "{template}: {paths:?}");
            }
            let manifest = &files.iter().find(|(p, _)| p == MANIFEST_FILE).unwrap().1;
            let manifest: serde_json::Value = serde_json::from_slice(manifest).unwrap();
            assert_eq!(manifest["id"], "my-app", "{template}");
            assert_eq!(manifest["name"], "My \"App\"", "{template}");
            assert_eq!(manifest["entry"], "index.html", "{template}");
        }
        assert_eq!(
            scaffold(None, "my-app", "x").unwrap().len(),
            scaffold(Some("quick-call"), "my-app", "x").unwrap().len()
        );
    }

    #[test]
    fn scaffold_refuses_bad_input() {
        assert_eq!(
            scaffold(Some("nope"), "my-app", "x"),
            Err(ScaffoldError::UnknownTemplate("nope".into()))
        );
        let long = "a".repeat(65);
        for id in ["ab", "-ab", "ab-", "My-App", "a_b", long.as_str()] {
            assert!(
                matches!(scaffold(None, id, "x"), Err(ScaffoldError::InvalidId(_))),
                "{id}"
            );
        }
        assert!(matches!(
            scaffold(None, "my-app", ""),
            Err(ScaffoldError::InvalidName(_))
        ));
        assert!(matches!(
            scaffold(None, "my-app", "a\nb"),
            Err(ScaffoldError::InvalidName(_))
        ));
        let err = scaffold(None, "A", "x").unwrap_err().to_string();
        assert!(
            err.starts_with("invalid-manifest:") && err.contains("\"/id\""),
            "{err}"
        );
    }
}
