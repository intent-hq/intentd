//! Wire-policy glue for the `git.*` methods (§5.6).
//!
//! Worktree-path resolution, the `git.stage` CSV/array parse + `.`/`*`/`--all`
//! rejection (ported from the TS `ws.git.stage` builder), and the
//! `git.getBranches`/`git.branchStatus` repo-path validation. The actual git
//! operations live in `intent-git`; this module owns only the parity-critical
//! wire policy.

use std::path::{Path, PathBuf};

use intent_core::{Error, Result, Workspace};
use serde_json::{json, Map, Value};

/// TS `ws.git.stage` message when an agent tries to stage everything.
const STAGE_ALL_MSG: &str = "Staging all files is not allowed. Please specify individual file paths to stage. Use git_status to see which files you have modified, then stage only those specific files.";

/// TS `ws.git.stage` message when no usable paths remain after parsing.
const NO_PATHS_MSG: &str =
    "No file paths provided. Please specify at least one file path to stage.";

/// `git.discard` message when the caller tries to discard everything (parity
/// with the stage-all guard but discard-oriented). Rejects `.` / `*` /
/// `--all` in both the CSV-string and array shapes so the array-form
/// bypass (`["*"]`, `["--all"]`) cannot devolve into a silent no-op.
const DISCARD_ALL_MSG: &str =
    "Discarding all files is not allowed. Please specify individual file paths to discard.";

/// `git.discard` message when no usable paths remain after parsing.
const NO_DISCARD_PATHS_MSG: &str =
    "No file paths provided. Please specify at least one file path to discard.";

/// TS `assertAgentCommitAllowed` rejection message (auto-commit disabled).
/// The `Auto-commit is disabled` prefix is load-bearing: `auto_commit.rs`
/// matches on it (`AUTO_COMMIT_DISABLED_MARK`) to treat the rejection as a
/// silent skip.
const AUTO_COMMIT_DISABLED_MSG: &str = "Auto-commit is disabled for this workspace: the user \
has turned off agent commits here and does not want agents committing. Do not work around \
this gate — do not commit via raw `git commit` or any other means. Retry `ws.git.commit` \
with `userRequested: true` only if the user has explicitly asked you to commit.";

/// Port of `assertAgentCommitAllowed`: block an agent-initiated commit when
/// auto-commit is disabled, unless `user_requested` bypasses it. The gate
/// reads the workspace-resolved auto-commit state (per-workspace override
/// when persisted, else the effective `git.autoCommit` setting — see
/// `Services::effective_auto_commit`), whose schema default is `true` so the
/// established behavior is preserved when nothing is set.
#[expect(
    clippy::missing_errors_doc,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn assert_agent_commit_allowed(auto_commit_enabled: bool, user_requested: bool) -> Result<()> {
    if user_requested || auto_commit_enabled {
        return Ok(());
    }
    Err(Error::Internal(AUTO_COMMIT_DISABLED_MSG.to_string()))
}

/// Drop submodule-internal entries from the attribution-filtered
/// `git.agentCommit` commit set (monorepo#1714 follow-up): auto-commit must
/// never flatten a submodule's gitlink into the superproject, so a path that
/// lands strictly inside a registered submodule, or inside an unregistered
/// nested repository or worktree, is dropped here — before the caller's
/// emptiness check — rather than committed or left to fail the whole batch.
/// The gitlink path itself (a pin bump) is never dropped. Returns the kept
/// paths plus a per-repository drop count for the caller's debug log. When
/// the worktree cannot be opened as a repo, `paths` passes through unchanged.
pub(crate) fn drop_submodule_internal_paths(
    worktree: &Path,
    paths: Vec<String>,
) -> (Vec<String>, Vec<(String, usize)>) {
    let Ok(repo) = git2::Repository::open(worktree) else {
        return (paths, Vec::new());
    };
    let Ok(submodules) = intent_git::submodule::submodule_paths(&repo) else {
        return (paths, Vec::new());
    };
    let workdir = repo
        .workdir()
        .map_or_else(|| worktree.to_path_buf(), Path::to_path_buf);
    let ignore_case = intent_git::submodule::ignores_case(&repo);
    let mut dropped: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    let kept: Vec<String> = paths
        .into_iter()
        .filter(|p| {
            let owner = intent_git::submodule::submodule_containing(&submodules, p, ignore_case)
                .map(str::to_string)
                .or_else(|| intent_git::submodule::nested_repository_containing(&workdir, p));
            match owner {
                Some(owner) => {
                    *dropped.entry(owner).or_insert(0) += 1;
                    false
                }
                None => true,
            }
        })
        .collect();
    (kept, dropped.into_iter().collect())
}

fn canonicalize_lossy(path: &Path) -> PathBuf {
    let cleaned: PathBuf = path
        .components()
        .filter(|c| !matches!(c, std::path::Component::CurDir))
        .collect();
    if let Ok(canonical) = intent_core::canonicalize(&cleaned) {
        return canonical;
    }
    let mut tail = Vec::new();
    let mut cur = cleaned.as_path();
    while let Some(parent) = cur.parent() {
        if let Some(name) = cur.file_name() {
            tail.push(name.to_os_string());
        }
        if let Ok(mut base) = intent_core::canonicalize(parent) {
            for part in tail.into_iter().rev() {
                base.push(part);
            }
            return base;
        }
        cur = parent;
    }
    cleaned
}

fn ends_with_dir_marker(raw: &str) -> bool {
    raw.ends_with('/')
        || raw.ends_with('\\')
        || raw.ends_with("/.")
        || raw.ends_with("\\.")
        || raw == "."
}

/// Resolve ancestor symlinks for an explicit `files` candidate while preserving
/// a terminal symlink entry's own path (Git commits a symlink as a `120000`
/// entry in the parent repo rather than dereferencing its destination).
fn canonicalize_candidate(raw: &str, candidate_abs: &Path) -> PathBuf {
    let cleaned: PathBuf = candidate_abs
        .components()
        .filter(|c| !matches!(c, std::path::Component::CurDir))
        .collect();
    if !ends_with_dir_marker(raw)
        && std::fs::symlink_metadata(&cleaned).is_ok_and(|m| m.file_type().is_symlink())
    {
        if let (Some(parent), Some(name)) = (cleaned.parent(), cleaned.file_name()) {
            return canonicalize_lossy(parent).join(name);
        }
    }
    canonicalize_lossy(&cleaned)
}

struct RegisteredRootInfo<'a> {
    root: &'a intent_core::WorkspaceGitRoot,
    canon: PathBuf,
    nested_rel: Option<PathBuf>,
    depth: usize,
}

fn format_exact_git_root_error(matches: &[(&str, &intent_core::WorkspaceGitRoot)]) -> Error {
    let detail = matches
        .iter()
        .map(|(raw, root)| format!("'{raw}' (gitRootId: '{}', path: '{}')", root.id, root.path))
        .collect::<Vec<_>>()
        .join("; ");
    let next_step = if matches.len() == 1 {
        let id = &matches[0].1.id;
        format!(
            "Pass `gitRootId: \"{id}\"` to `ws.git.commit` with `files` paths relative to that \
             root instead."
        )
    } else {
        "Pass each root's `gitRootId` to `ws.git.commit` with `files` paths relative to that \
         root instead."
            .to_string()
    };
    Error::Internal(format!(
        "Cannot commit registered git root path(s) from the parent repository: {detail}. \
         Committing a nested repository or submodule path from the parent only updates a \
         submodule pointer and leaves changes inside that repository uncommitted. {next_step}"
    ))
}

fn format_unregistered_submodule_error(matches: &[(&str, &str)]) -> Error {
    let detail = matches
        .iter()
        .map(|(raw, sm)| format!("'{raw}' (submodule '{sm}')"))
        .collect::<Vec<_>>()
        .join("; ");
    let register_hint = if matches.len() == 1 {
        format!("`ws.git.registerRoot(\"{}\")`", matches[0].1)
    } else {
        "`ws.git.registerRoot(<path>)`".to_string()
    };
    Error::Internal(format!(
        "Cannot commit submodule path(s) from the parent repository via explicit `files`: \
         {detail}. Committing a submodule path from the parent only updates the submodule pointer \
         and leaves uncommitted changes inside the submodule. To commit changes inside it, register \
         it with {register_hint} and call `ws.git.commit` with its `gitRootId` and `files` paths \
         relative to that root (or, if you intentionally want to update the submodule pointer in \
         the parent repository, stage it and commit with `git` or a staged `userRequested: true` \
         commit without `files`)."
    ))
}

fn format_submodule_internal_error(
    by_submodule: std::collections::BTreeMap<(&str, Option<&str>), Vec<&str>>,
) -> Error {
    let mut root_ids: Vec<&str> = Vec::new();
    let detail = by_submodule
        .into_iter()
        .map(|((sm, root_id), paths)| match root_id {
            Some(id) => {
                if !root_ids.contains(&id) {
                    root_ids.push(id);
                }
                format!("{} (submodule '{sm}', gitRootId: '{id}')", paths.join(", "))
            }
            None => format!("{} (submodule '{sm}')", paths.join(", ")),
        })
        .collect::<Vec<_>>()
        .join("; ");
    let suffix = match root_ids.as_slice() {
        [] => ".".to_string(),
        [id] => format!(
            " — pass `gitRootId: \"{id}\"` to `ws.git.commit` with `files` paths relative to \
             that root."
        ),
        _ => " — pass each root's `gitRootId` to `ws.git.commit` with `files` paths relative to \
              that root."
            .to_string(),
    };
    Error::Internal(format!(
        "Cannot commit path(s) inside a submodule from the superproject: {detail}. \
         Commit these changes from within the submodule repo instead{suffix}"
    ))
}

fn format_nested_root_internal_error(
    matches: &[(&str, &intent_core::WorkspaceGitRoot, PathBuf)],
) -> Error {
    let detail = matches
        .iter()
        .map(|(raw, root, _)| format!("{raw} (gitRootId: '{}', path: '{}')", root.id, root.path))
        .collect::<Vec<_>>()
        .join("; ");
    let next_step = if matches.len() == 1 {
        let (_, root, rest) = &matches[0];
        format!(
            "Pass `gitRootId: \"{}\"` to `ws.git.commit` with `files` paths relative to that \
             root instead (e.g. \"{}\").",
            root.id,
            rest.to_string_lossy()
        )
    } else {
        "Pass each root's `gitRootId` to `ws.git.commit` with `files` paths relative to that \
         root instead."
            .to_string()
    };
    Error::Internal(format!(
        "Cannot commit path(s) inside a registered git root from the parent repository: \
         {detail}. {next_step}"
    ))
}

fn format_unregistered_repository_error(workdir: &Path, matches: &[(&str, String)]) -> Error {
    let detail = matches
        .iter()
        .map(|(raw, repo)| format!("'{raw}' (repository: '{}')", workdir.join(repo).display()))
        .collect::<Vec<_>>()
        .join("; ");
    let register_hint = match matches {
        [(_, repo)] => format!("`ws.git.registerRoot(\"{repo}\")`"),
        _ => "`ws.git.registerRoot(<path>)`".to_string(),
    };
    Error::Internal(format!(
        "Cannot commit path(s) that belong to another git repository: {detail}. Committing them \
         here would copy that repository's files into this branch. Register the repository with \
         {register_hint} and call `ws.git.commit` with its `gitRootId` and `files` paths \
         relative to that root."
    ))
}

/// Refuse an explicit `git.agentCommit` `files` list that names:
/// 1. the exact path of another registered git root (including a registered
///    submodule), which would otherwise commit a gitlink pointer move in the
///    parent repository while leaving edits inside that root uncommitted;
/// 2. an unregistered submodule gitlink path in the target repository;
/// 3. a path strictly inside a registered submodule (monorepo#1714); or
/// 4. a path strictly inside a non-submodule registered git root nested within
///    the target worktree; or
/// 5. a path inside an unregistered nested repository or worktree (a `.git`
///    entry between the target worktree and the file), which libgit2 would
///    otherwise copy into this repository as plain files.
///
/// Paths strictly inside a sibling registered git root outside `worktree` are
/// left to `find_git_root_containing`'s remediation hint so callers keep the
/// pathspec-miss error plus `gitRootId` suggestion.
pub(crate) fn reject_submodule_or_git_root_files(
    worktree: &Path,
    files: &[String],
    registered_roots: &[intent_core::WorkspaceGitRoot],
    target_git_root_id: Option<&intent_core::WorkspaceGitRootId>,
) -> Result<()> {
    let repo = git2::Repository::open(worktree).ok();
    let submodules = match repo.as_ref() {
        Some(r) => intent_git::submodule::submodule_paths(r)?,
        None => std::collections::BTreeSet::new(),
    };
    let ignore_case = repo
        .as_ref()
        .is_some_and(intent_git::submodule::ignores_case);
    let workdir = repo
        .as_ref()
        .and_then(|r| r.workdir().map(Path::to_path_buf))
        .unwrap_or_else(|| worktree.to_path_buf());
    let canon_worktree = canonicalize_lossy(&workdir);

    let other_roots: Vec<RegisteredRootInfo<'_>> = registered_roots
        .iter()
        .filter(|root| target_git_root_id.is_none_or(|id| *id != root.id))
        .filter_map(|root| {
            let canon = canonicalize_lossy(Path::new(&root.path));
            let rel = intent_git::submodule::strip_prefix_components(
                &canon,
                &canon_worktree,
                ignore_case,
            );
            if rel.as_ref().is_some_and(|r| r.as_os_str().is_empty()) {
                return None;
            }
            let depth = canon.components().count();
            Some(RegisteredRootInfo {
                root,
                canon,
                nested_rel: rel,
                depth,
            })
        })
        .collect();

    let mut exact_roots: Vec<(&str, &intent_core::WorkspaceGitRoot)> = Vec::new();
    let mut unregistered_submodules: Vec<(&str, &str)> = Vec::new();
    let mut by_submodule: std::collections::BTreeMap<(&str, Option<&str>), Vec<&str>> =
        std::collections::BTreeMap::new();
    let mut nested_root_internals: Vec<(&str, &intent_core::WorkspaceGitRoot, PathBuf)> =
        Vec::new();
    let mut unregistered_repos: Vec<(&str, String)> = Vec::new();

    for f in files {
        let rel = intent_git::submodule::to_repo_relative(Some(&workdir), f, ignore_case);
        let candidate_abs = if Path::new(f).is_absolute() {
            PathBuf::from(f)
        } else {
            workdir.join(f)
        };
        let candidate_canon = canonicalize_candidate(f, &candidate_abs);
        let canon_rel = intent_git::submodule::strip_prefix_components(
            &candidate_canon,
            &canon_worktree,
            ignore_case,
        )
        .map(|p| p.to_string_lossy().into_owned());

        if let Some(ri) = other_roots.iter().find(|ri| {
            intent_git::submodule::strip_prefix_components(&candidate_canon, &ri.canon, ignore_case)
                .is_some_and(|rest| rest.as_os_str().is_empty())
                || ri.nested_rel.as_ref().is_some_and(|nr| {
                    intent_git::submodule::strip_prefix_components(Path::new(&rel), nr, ignore_case)
                        .is_some_and(|rest| rest.as_os_str().is_empty())
                })
        }) {
            exact_roots.push((f.as_str(), ri.root));
            continue;
        }

        let sm_exact = intent_git::submodule::submodule_exact(&submodules, &rel, ignore_case)
            .or_else(|| {
                canon_rel.as_deref().and_then(|cr| {
                    intent_git::submodule::submodule_exact(&submodules, cr, ignore_case)
                })
            });
        if let Some(sm) = sm_exact {
            unregistered_submodules.push((f.as_str(), sm));
            continue;
        }

        let sm_inside = intent_git::submodule::submodule_containing(&submodules, &rel, ignore_case)
            .or_else(|| {
                canon_rel.as_deref().and_then(|cr| {
                    intent_git::submodule::submodule_containing(&submodules, cr, ignore_case)
                })
            });
        if let Some(sm) = sm_inside {
            let matched_root = other_roots
                .iter()
                .filter(|ri| {
                    ri.nested_rel.is_some()
                        && (intent_git::submodule::strip_prefix_components(
                            &candidate_canon,
                            &ri.canon,
                            ignore_case,
                        )
                        .is_some()
                            || ri.nested_rel.as_ref().is_some_and(|nr| {
                                intent_git::submodule::strip_prefix_components(
                                    Path::new(sm),
                                    nr,
                                    ignore_case,
                                )
                                .is_some_and(|rest| rest.as_os_str().is_empty())
                            }))
                })
                .max_by_key(|ri| ri.depth)
                .map(|ri| ri.root);
            by_submodule
                .entry((sm, matched_root.map(|r| r.id.as_str())))
                .or_default()
                .push(f.as_str());
            continue;
        }

        if let Some((ri, rest)) = other_roots
            .iter()
            .filter(|ri| ri.nested_rel.is_some())
            .filter_map(|ri| {
                intent_git::submodule::strip_prefix_components(
                    &candidate_canon,
                    &ri.canon,
                    ignore_case,
                )
                .filter(|rest| !rest.as_os_str().is_empty())
                .map(|rest| (ri, rest))
            })
            .max_by_key(|(ri, _)| ri.depth)
        {
            nested_root_internals.push((f.as_str(), ri.root, rest));
            continue;
        }

        let nested_repo = intent_git::submodule::nested_repository_containing(&workdir, &rel)
            .or_else(|| {
                canon_rel.as_deref().and_then(|cr| {
                    intent_git::submodule::nested_repository_containing(&canon_worktree, cr)
                })
            });
        if let Some(nested) = nested_repo {
            unregistered_repos.push((f.as_str(), nested));
        }
    }

    if !exact_roots.is_empty() {
        return Err(format_exact_git_root_error(&exact_roots));
    }
    if !unregistered_submodules.is_empty() {
        return Err(format_unregistered_submodule_error(
            &unregistered_submodules,
        ));
    }
    if !by_submodule.is_empty() {
        return Err(format_submodule_internal_error(by_submodule));
    }
    if !nested_root_internals.is_empty() {
        return Err(format_nested_root_internal_error(&nested_root_internals));
    }
    if !unregistered_repos.is_empty() {
        return Err(format_unregistered_repository_error(
            &workdir,
            &unregistered_repos,
        ));
    }
    Ok(())
}

/// Resolve a workspace's worktree path: the explicit `worktreePath`, else the
/// `repositoryPath` (TS parity). `None` when neither is set.
pub fn worktree_path(ws: &Workspace) -> Option<PathBuf> {
    ws.worktree_path
        .as_ref()
        .or(ws.repository_path.as_ref())
        .filter(|p| !p.is_empty())
        .map(PathBuf::from)
}

/// Resolve the path handed to [`crate::repository_host::RepositoryHost`]: the
/// local [`worktree_path`] when present, otherwise the virtual
/// `intent-repo://<repo_id>` path for a cloud workspace backed by
/// `intentd-repos`.
pub fn repo_host_path(ws: &Workspace) -> Option<PathBuf> {
    worktree_path(ws).or_else(|| {
        ws.repo_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .map(intent_git::node_git::cloud_repo_path)
    })
}

/// Worktree-relative submodule `path` entries parsed from `.gitmodules`
/// content (multi git root tracking, monorepo#2053). A tolerant INI-ish
/// parse: only `path = <value>` lines inside `[submodule "..."]` sections
/// count, order is preserved, duplicates are dropped, and unsafe values
/// (empty, absolute on ANY platform, containing `..`) are skipped — the
/// background sweep joins these against the worktree root, and `Path::join`
/// REPLACES the base when handed an absolute path, so a hostile
/// `.gitmodules` must never smuggle one in. `/`-rooted, Windows
/// drive-absolute (`C:\...`, `C:/...`), and UNC (`\\server\...`) forms are
/// all rejected regardless of the host platform.
pub(crate) fn parse_gitmodules_paths(content: &str) -> Vec<String> {
    let mut paths: Vec<String> = Vec::new();
    let mut in_submodule_section = false;
    for line in content.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            in_submodule_section = line.starts_with("[submodule");
            continue;
        }
        if !in_submodule_section {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        if key.trim() != "path" {
            continue;
        }
        let value = value.trim();
        if value.is_empty()
            || is_any_platform_absolute(value)
            || value.split(['/', '\\']).any(|seg| seg == "..")
        {
            continue;
        }
        if !paths.iter().any(|p| p == value) {
            paths.push(value.to_string());
        }
    }
    paths
}

/// True when `value` is absolute in ANY platform's spelling — POSIX
/// `/`-rooted, Windows drive-absolute (`C:\` / `C:/`), or UNC / rooted
/// backslash (`\\server\share`, `\foo`). Checked textually (not via
/// `Path::is_absolute`, which is host-platform-specific) because a hostile
/// `.gitmodules` written on one platform can be swept on another.
fn is_any_platform_absolute(value: &str) -> bool {
    if value.starts_with('/') || value.starts_with('\\') {
        return true;
    }
    let bytes = value.as_bytes();
    // Windows drive prefix: ASCII letter + `:` (covers `C:\`, `C:/`, and the
    // drive-relative `C:foo`, which still escapes the worktree on Windows).
    bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
}

/// Normalize `git.diffs` `paths` entries against the worktree root
/// (defense-in-depth, mirroring `git.showFile`'s absolute→relative
/// conversion): an entry under `<worktree>/` is stripped to its
/// worktree-relative form; every other entry — already relative, equal to
/// the root, or outside it — passes through verbatim (an absolute path
/// outside the worktree matches nothing, exactly as before). Callers must
/// normalize BEFORE computing the single-flight key so equivalent
/// absolute/relative requests coalesce onto one walk.
pub(crate) fn normalize_diff_paths(worktree: &Path, paths: Vec<String>) -> Vec<String> {
    let prefix = format!("{}/", worktree.to_string_lossy());
    paths
        .into_iter()
        .map(|p| match p.strip_prefix(&prefix) {
            Some(rel) => rel.to_string(),
            None => p,
        })
        .collect()
}

/// Parse the `git.stage` `paths` param and enforce the stage-all rejection in
/// every accepted shape. Rejections and an empty result surface as
/// [`Error::Internal`] (→ `-32603`).
pub(crate) fn parse_stage_paths(paths: &Value) -> Result<Vec<String>> {
    // Reject staging everything — operates on the original value (TS parity):
    // the literal strings "." / "*" and any string containing "--all".
    if let Value::String(s) = paths {
        if s == "." || s == "*" || s.contains("--all") {
            return Err(Error::Internal(STAGE_ALL_MSG.to_string()));
        }
    }

    let list: Vec<String> = match paths {
        Value::Array(items) => items
            .iter()
            .filter_map(Value::as_str)
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .collect(),
        Value::String(s) => s
            .split(',')
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .collect(),
        _ => Vec::new(),
    };

    for path in &list {
        if path == "." || path == "*" || path.contains("--all") {
            return Err(Error::Internal(STAGE_ALL_MSG.to_string()));
        }
    }

    if list.is_empty() {
        return Err(Error::Internal(NO_PATHS_MSG.to_string()));
    }
    Ok(list)
}

/// Parse the `git.discard` `paths` param with discard-oriented error messages
/// and a discard-all rejection that closes the array-shape bypass. Unlike
/// [`parse_stage_paths`], the `.` / `*` / `--all` tokens are refused in every
/// shape — top-level string, CSV entry, or array element — so callers cannot
/// smuggle a discard-all through `["*"]`, `["--all"]`, or `[".", "a.ts"]`.
/// Rejections and an empty result surface as [`Error::Internal`] (→ `-32603`).
pub(crate) fn parse_discard_paths(paths: &Value) -> Result<Vec<String>> {
    // Top-level string discard-all (parity with `parse_stage_paths`).
    if let Value::String(s) = paths {
        if s == "." || s == "*" || s.contains("--all") {
            return Err(Error::Internal(DISCARD_ALL_MSG.to_string()));
        }
    }

    let list: Vec<String> = match paths {
        Value::Array(items) => items
            .iter()
            .filter_map(Value::as_str)
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .collect(),
        Value::String(s) => s
            .split(',')
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .collect(),
        _ => Vec::new(),
    };

    // Element-level discard-all: `["*"]`, `["--all"]`, `["."]`, etc. Closes
    // the array-shape bypass where the shared stage parser only inspected
    // the top-level string.
    for p in &list {
        if p == "." || p == "*" || p.contains("--all") {
            return Err(Error::Internal(DISCARD_ALL_MSG.to_string()));
        }
    }

    if list.is_empty() {
        return Err(Error::Internal(NO_DISCARD_PATHS_MSG.to_string()));
    }
    Ok(list)
}

/// Validate the path-based `repoPath` param of the read-only branch methods
/// (`git.getBranches`, `git.branchStatus`): the path must exist locally and be
/// a git repository. Mirrors the ungated legacy IPC handlers (`git:getBranches`
/// `{ repoPath }` variant and `git:getBranchStatus`), which ran git directly
/// against any user-picked path — the workspace-create flow lists branches
/// *before* the repo is registered as a workspace, so a known-repo gate breaks
/// it. Nonexistent paths and non-git directories are rejected with distinct
/// `-32602` errors; mutating `git.*` methods remain workspace-scoped.
pub(crate) fn validate_repo_path(repo_path: &str) -> Result<()> {
    let path = Path::new(repo_path);
    if !path.exists() {
        return Err(Error::InvalidParams(format!(
            "Repository path does not exist: {repo_path}"
        )));
    }
    if !intent_git::is_repository(path) {
        return Err(Error::InvalidParams(format!(
            "Path is not a git repository: {repo_path}"
        )));
    }
    Ok(())
}

/// Build the wire `CommitSummary` (§5.6 `git.commits`) for a history record:
/// `sha` is the short hash and the optional agent/note linkage is included
/// only when present. `files` (changed paths) is emitted only when the record
/// carries a computed file list; records from a metadata-only walk
/// (`include_files = false`) omit it — clients fetch per-file data on demand
/// via `git.commitDetails`.
pub(crate) fn commit_to_commit_summary(c: &intent_git::history::CommitRecord) -> Value {
    let mut obj = Map::new();
    obj.insert("hash".to_string(), json!(c.hash));
    obj.insert(
        "sha".to_string(),
        json!(c.hash.chars().take(7).collect::<String>()),
    );
    obj.insert("author".to_string(), json!(c.author));
    obj.insert("email".to_string(), json!(c.author_email));
    obj.insert("date".to_string(), json!(c.date));
    obj.insert("message".to_string(), json!(c.message));
    if let Some(files) = &c.files {
        obj.insert("files".to_string(), json!(files));
    }
    if let Some(agent_id) = &c.agent_id {
        obj.insert("agentId".to_string(), json!(agent_id));
    }
    if let Some(note_id) = &c.linked_note_id {
        obj.insert("linkedNoteId".to_string(), json!(note_id));
    }
    Value::Object(obj)
}

/// Byte budget for a whole `git.diffs` / `git.branchDiff` result, measured as
/// the compact JSON the router writes. It leaves room for the JSON-RPC
/// envelope under the 500 KiB read budget (`READ_PAYLOAD_BUDGET_BYTES`).
/// Observed failure before any cap: an unscoped unstaged walk on a 5.8 GB
/// worktree produced a **277 MiB** UDS frame and blocked the connection
/// writer for ~38 s, timing out every interactive RPC.
pub(crate) const GIT_DIFF_RESULT_BUDGET_BYTES: usize = 480_000;
/// Largest single file entry (hunks, or both contents for `git.branchDiff`)
/// the daemon serves. A larger file is listed with `truncatedReason:
/// "fileTooLarge"`; clients read its sides with `git.showFile` / `file.read`.
/// Kept below [`GIT_DIFF_RESULT_BUDGET_BYTES`] so a request for one file
/// always serves that file whole when it fits.
pub(crate) const GIT_DIFF_FILE_BUDGET_BYTES: usize = 448 * 1024;

/// `truncatedReason` when one file alone is over [`GIT_DIFF_FILE_BUDGET_BYTES`].
const TRUNCATED_FILE_TOO_LARGE: &str = "fileTooLarge";
/// `truncatedReason` when the file fits on its own but the result budget is
/// spent; a request scoped to the remaining paths serves it.
const TRUNCATED_PAGE_BUDGET: &str = "pageBudget";

/// Smallest result budget a `maxBytes` request may ask for.
pub(crate) const GIT_DIFF_MIN_BUDGET_BYTES: usize = 64 * 1024;
/// Room kept between the per-file limit and a small requested budget, so a
/// request scoped to one path always serves that file when it fits.
const GIT_DIFF_SINGLE_ROW_RESERVE_BYTES: usize = 4096;
/// Result and per-file byte limits for one packed diff read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct DiffBudget {
    result: usize,
    file: usize,
}

impl DiffBudget {
    /// A bounded read: `max_bytes` (from the `maxBytes` param, or
    /// `usize::MAX` for "the default bounded budget") clamped into
    /// [`GIT_DIFF_MIN_BUDGET_BYTES`, `GIT_DIFF_RESULT_BUDGET_BYTES`].
    pub(crate) fn bounded(max_bytes: usize) -> Self {
        let result = max_bytes.clamp(GIT_DIFF_MIN_BUDGET_BYTES, GIT_DIFF_RESULT_BUDGET_BYTES);
        let file = GIT_DIFF_FILE_BUDGET_BYTES.min(result - GIT_DIFF_SINGLE_ROW_RESERVE_BYTES);
        Self { result, file }
    }

    /// The budget for an optional `maxBytes`: absent selects the default
    /// (and maximum) budget of [`GIT_DIFF_RESULT_BUDGET_BYTES`].
    pub(crate) fn for_max_bytes(max_bytes: Option<usize>) -> Self {
        Self::bounded(max_bytes.unwrap_or(usize::MAX))
    }
}

/// Below this much unspent budget the packer stops building file bodies and
/// lists the remaining files as `pageBudget` rows without reading them.
const MIN_BODY_SLACK_BYTES: usize = 256;

/// `io::Write` sink that only counts bytes, to measure compact JSON without
/// allocating it.
struct ByteCounter(usize);

impl std::io::Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Exact length of `value` serialized as compact JSON.
fn json_len(value: &Value) -> usize {
    let mut counter = ByteCounter(0);
    // Serializing a `Value` into an infallible sink cannot fail.
    let _ = serde_json::to_writer(&mut counter, value);
    counter.0
}

/// Packs file entries into one result that stays under its
/// [`DiffBudget`] whatever the bodies weigh. Every file
/// keeps a row in request order; a file whose body does not fit becomes a
/// body-less row flagged `truncated: true` with a `truncatedReason`.
///
/// The packer first reserves the size of every row in its omitted form, so
/// only the bodies compete for the rest of the budget. The bound therefore
/// holds unless the omitted rows alone exceed it (thousands of changed
/// files), the same O(files) cost as the `git.status` path list.
struct DiffPacker {
    budget: DiffBudget,
    out: Vec<Value>,
    /// Entry that ends a page whose file list was cut (see [`page_files`]).
    continuation: Option<Value>,
    /// Upper bound on the result size with every remaining row omitted.
    total: usize,
    page_truncated: usize,
    file_truncated: usize,
}

impl DiffPacker {
    /// `omitted_lens` are the omitted-row sizes of every file that will be
    /// pushed (computed with the longer reason, so the reserve is an upper
    /// bound).
    fn new(
        budget: DiffBudget,
        omitted_lens: impl IntoIterator<Item = usize>,
        continuation: Option<Value>,
    ) -> Self {
        let mut total = 2usize; // `[` and `]`
        let mut n = 0usize;
        for len in omitted_lens {
            total = total.saturating_add(len);
            n += 1;
        }
        if let Some(c) = &continuation {
            total = total.saturating_add(json_len(c));
            n += 1;
        }
        total = total.saturating_add(n.saturating_sub(1)); // commas
        Self {
            budget,
            continuation,
            out: Vec::with_capacity(n),
            total,
            page_truncated: 0,
            file_truncated: 0,
        }
    }

    /// Bytes still available for a body, if a file's whole row replaced its
    /// reserved omitted row of `omitted_len` bytes.
    fn room_for(&self, omitted_len: usize) -> usize {
        self.budget
            .result
            .saturating_sub(self.total)
            .saturating_add(omitted_len)
    }

    /// Push one file. `omitted(reason)` builds its body-less row; `full()`
    /// builds the whole row and is only called when some body could fit.
    fn push(
        &mut self,
        omitted: impl Fn(&str) -> Value,
        full: impl FnOnce() -> Result<Value>,
    ) -> Result<()> {
        let reserved = json_len(&omitted(TRUNCATED_FILE_TOO_LARGE));
        let page_row = omitted(TRUNCATED_PAGE_BUDGET);
        let page_len = json_len(&page_row);
        // Skip building (and hydrating) bodies once the budget is spent.
        if self.budget.result.saturating_sub(self.total) < MIN_BODY_SLACK_BYTES {
            self.page_truncated += 1;
            self.total = self.total.saturating_sub(reserved).saturating_add(page_len);
            self.out.push(page_row);
            return Ok(());
        }
        let entry = full()?;
        let len = json_len(&entry);
        if len > self.budget.file {
            self.file_truncated += 1;
            self.out.push(omitted(TRUNCATED_FILE_TOO_LARGE));
            // `total` already reserves the fileTooLarge row.
            return Ok(());
        }
        if len > self.room_for(reserved) {
            self.page_truncated += 1;
            self.total = self.total.saturating_sub(reserved).saturating_add(page_len);
            self.out.push(page_row);
            return Ok(());
        }
        self.total = self.total.saturating_sub(reserved).saturating_add(len);
        self.out.push(entry);
        Ok(())
    }

    fn finish(mut self, method: &str, worktree: &Path) -> Value {
        if let Some(c) = self.continuation.take() {
            self.out.push(c);
        }
        if self.page_truncated > 0 || self.file_truncated > 0 {
            tracing::debug!(
                method,
                worktree = %worktree.display(),
                files = self.out.len(),
                page_truncated = self.page_truncated,
                file_truncated = self.file_truncated,
                bytes = self.total,
                limit = self.budget.result,
                "git diff result packed under the read budget"
            );
        }
        Value::Array(self.out)
    }
}

/// Share of the result budget the per-file rows may take in their omitted
/// form; the rest is kept for bodies, so every page can serve some.
const ROWS_SHARE_DIVISOR: usize = 2;

/// Opaque `nextToken` for the page after `after_path` of `method`.
fn encode_page_token(method: &str, after_path: &str) -> String {
    use base64::Engine as _;
    let raw = json!({ "v": 1, "method": method, "after": after_path }).to_string();
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
}

/// The path a `nextToken` resumes after; `-32602` for a token that is not
/// this method's.
pub(crate) fn decode_page_token(method: &str, token: &str) -> Result<String> {
    use base64::Engine as _;
    let invalid = || Error::InvalidParams(format!("{method}: invalid nextToken"));
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(token)
        .map_err(|_| invalid())?;
    let v: Value = serde_json::from_slice(&raw).map_err(|_| invalid())?;
    if v["v"] != 1 || v["method"] != method {
        return Err(invalid());
    }
    v["after"].as_str().map(str::to_string).ok_or_else(invalid)
}

/// Pick this page's files. `paths` are the changed files in walk order and
/// `omitted_len(i)` the size of file `i`'s body-less row. Files at or before
/// `after` (byte order, which is the walk order) were served by earlier
/// pages. The rows of one page take at most half the budget in their omitted
/// form; when the rest do not fit, the page ends with a continuation entry
/// `{ "nextToken": … }` for the next one. Returns the selected indices and
/// that entry. Every page serves at least one file.
fn page_files(
    method: &str,
    budget: DiffBudget,
    paths: &[&str],
    after: Option<&str>,
    omitted_len: impl Fn(usize) -> usize,
) -> (Vec<usize>, Option<Value>) {
    let mut order: Vec<usize> = (0..paths.len())
        .filter(|&i| after.is_none_or(|a| paths[i].as_bytes() > a.as_bytes()))
        .collect();
    order.sort_by(|&a, &b| paths[a].as_bytes().cmp(paths[b].as_bytes()));
    let cap = budget.result / ROWS_SHARE_DIVISOR;
    let mut total = 2usize;
    for (k, &i) in order.iter().enumerate() {
        total = total
            .saturating_add(omitted_len(i))
            .saturating_add(usize::from(k > 0));
        if total > cap && k > 0 {
            // Cut before file `k`, keeping room for the continuation entry.
            let mut keep = k;
            loop {
                let cont =
                    json!({ "nextToken": encode_page_token(method, paths[order[keep - 1]]) });
                let rows: usize = order[..keep].iter().map(|&j| omitted_len(j) + 1).sum();
                if keep == 1 || 2 + rows + json_len(&cont) <= cap {
                    order.truncate(keep);
                    return (order, Some(cont));
                }
                keep -= 1;
            }
        }
    }
    (order, None)
}

/// Body-less `git.diffs` row: the path stays so the client can ask again.
fn diffs_omitted_row(path: &str, reason: &str) -> Value {
    json!({ "path": path, "hunks": [], "truncated": true, "truncatedReason": reason })
}

/// Build the `git.diffs` wire result (`[{ path, hunks }]`) for a worktree.
/// When `commit_hash` is set, returns hunks for `<commit_hash>^..<commit_hash>`
/// and `staged` is ignored. Otherwise `staged` selects the HEAD→index diff
/// (else index→workdir). `paths` filters to exactly those files (`None` or
/// empty ⇒ full tree). Hunks for staged / committed changes are hydrated from
/// the recorded blob SHAs (full-tree walk, set-filtered); the unstaged case
/// comes from a **single** index→workdir traversal (summaries + hunks together,
/// pathspec-narrowed when `paths` is set) instead of one scan per changed file.
/// Binary files yield an empty `hunks` array. A `commit_hash` that does not
/// resolve degrades to an empty array.
///
/// The result is packed under `budget` by [`DiffPacker`]: every changed file keeps a row, and a file whose hunks do
/// not fit is flagged `truncated` with a `truncatedReason`.
pub(crate) fn build_diffs(
    worktree: &Path,
    paths: Option<&[String]>,
    staged: bool,
    commit_hash: Option<&str>,
    budget: DiffBudget,
    after: Option<&str>,
) -> Result<Value> {
    let paths = paths.filter(|p| !p.is_empty());
    let requested: Option<std::collections::HashSet<&str>> =
        paths.map(|p| p.iter().map(String::as_str).collect());
    let wanted = |path: &str| requested.as_ref().is_none_or(|req| req.contains(path));
    let reserve = |path: &str| json_len(&diffs_omitted_row(path, TRUNCATED_FILE_TOO_LARGE));

    if commit_hash.is_none() && !staged {
        let specs: Option<Vec<&str>> = paths.map(|p| p.iter().map(String::as_str).collect());
        let entries =
            intent_git::diff::diff_index_to_workdir_with_hunks(worktree, specs.as_deref())?;
        // The pathspec prunes the walk but can match more than the exact
        // paths; keep the strict equality filter the wire contract promises.
        let entries: Vec<_> = entries
            .iter()
            .filter(|entry| wanted(entry.file.path.as_str()))
            .collect();
        let names: Vec<&str> = entries.iter().map(|e| e.file.path.as_str()).collect();
        let (page, cont) = page_files("git.diffs", budget, &names, after, |i| reserve(names[i]));
        let mut packer = DiffPacker::new(budget, page.iter().map(|&i| reserve(names[i])), cont);
        for entry in page.into_iter().map(|i| entries[i]) {
            let path = entry.file.path.as_str();
            packer.push(
                |reason| diffs_omitted_row(path, reason),
                || {
                    // A gitlink delta has no blob content for libgit2 to
                    // patch, so synthesize the `Subproject commit <sha>`
                    // pseudo-hunk from the pin SHAs (monorepo#1739). Only the
                    // gitlink side(s) contribute a pin line — on a
                    // gitlink↔file type change the regular side's blob is
                    // never rendered as a pin.
                    let hunks = if entry.file.is_gitlink() {
                        hunks_to_value(&intent_git::diff::gitlink_hunks(
                            entry.file.gitlink_old_sha(),
                            entry.file.gitlink_new_sha(),
                        ))
                    } else if entry.file.is_binary {
                        Value::Array(Vec::new())
                    } else {
                        hunks_to_value(&entry.hunks)
                    };
                    Ok(json!({ "path": path, "hunks": hunks }))
                },
            )?;
        }
        return Ok(packer.finish("git.diffs", worktree));
    }

    let files = match commit_hash {
        Some(hash) => match intent_git::diff::diff_commit(worktree, hash) {
            Ok(f) => f,
            Err(Error::NotFound(_)) => return Ok(Value::Array(Vec::new())),
            Err(e) => return Err(e),
        },
        None => intent_git::diff::diff_head_to_index(worktree)?,
    };
    let files: Vec<_> = files.iter().filter(|fd| wanted(fd.path.as_str())).collect();
    let names: Vec<&str> = files.iter().map(|fd| fd.path.as_str()).collect();
    let (page, cont) = page_files("git.diffs", budget, &names, after, |i| reserve(names[i]));
    let mut packer = DiffPacker::new(budget, page.iter().map(|&i| reserve(names[i])), cont);
    let reader = if page
        .iter()
        .any(|&i| !files[i].is_gitlink() && !files[i].is_binary)
    {
        Some(intent_git::diff::RepoDiffReader::open(worktree)?)
    } else {
        None
    };
    for fd in page.into_iter().map(|i| files[i]) {
        let path = fd.path.as_str();
        packer.push(
            |reason| diffs_omitted_row(path, reason),
            || {
                let hunks = if fd.is_gitlink() {
                    // Gitlink pins are commit SHAs in the submodule's odb — not
                    // blobs here — so `hunks_between` cannot hydrate them;
                    // synthesize the `Subproject commit <sha>` pseudo-hunk
                    // instead (monorepo#1739), from the pin side(s) only.
                    intent_git::diff::gitlink_hunks(fd.gitlink_old_sha(), fd.gitlink_new_sha())
                } else if fd.is_binary {
                    Vec::new()
                } else if let Some(reader) = reader.as_ref() {
                    reader.hunks_between(fd.old_blob.as_deref(), fd.new_blob.as_deref())?
                } else {
                    intent_git::diff::hunks_between(
                        worktree,
                        fd.old_blob.as_deref(),
                        fd.new_blob.as_deref(),
                    )?
                };
                Ok(json!({ "path": path, "hunks": hunks_to_value(&hunks) }))
            },
        )?;
    }
    Ok(packer.finish("git.diffs", worktree))
}

/// Build the `git.commitDetails` wire result for a single commit. Returns the
/// flattened shape consumed by the FE `ChangesTabType`: metadata plus the
/// per-file `fileDetails: [{ path, additions, deletions }]` array (`files` is
/// the flat path-string list, kept for callers that only want names).
pub(crate) fn build_commit_details(worktree: &Path, commit_hash: &str) -> Result<Value> {
    let details = intent_git::history::commit_details(worktree, commit_hash)?;
    let files: Vec<Value> = details.files.iter().map(|f| json!(f.path)).collect();
    let file_details: Vec<Value> = details
        .files
        .iter()
        .map(|f| {
            json!({
                "path": f.path,
                "additions": f.additions,
                "deletions": f.deletions,
            })
        })
        .collect();
    Ok(json!({
        "commitHash": details.hash,
        "author": details.author,
        "authorEmail": details.author_email,
        "date": details.date,
        "message": details.message,
        "files": files,
        "fileDetails": file_details,
    }))
}

/// Build the `git.numstat` wire result for a worktree. Selection rules match
/// the FE `git:numstat` handler: when `base_ref` or `base_sha` is set, the
/// branch boundary (merge-base of `target_ref` and `base_ref`, else `base_sha`
/// when it is an ancestor of `target_ref`) drives a two-dot `<boundary>..
/// <target>` diff; else `staged=Some(true)` → HEAD→index, `staged=Some(false)`
/// → index→workdir tracked, `staged=None` → HEAD→workdir tracked. `paths`
/// filters to the given repo-relative paths. An unresolved boundary yields
/// an empty array. Result shape: `[{ filePath, additions, deletions }]`.
pub(crate) fn build_numstat(
    worktree: &Path,
    staged: Option<bool>,
    base_ref: Option<&str>,
    base_sha: Option<&str>,
    target_ref: &str,
    paths: Option<&[String]>,
) -> Result<Value> {
    let has_base =
        base_ref.is_some_and(|s| !s.is_empty()) || base_sha.is_some_and(|s| !s.is_empty());
    let files = if has_base {
        let Some(boundary) =
            intent_git::diff::resolve_branch_boundary(worktree, base_ref, base_sha, target_ref)?
        else {
            return Ok(Value::Array(Vec::new()));
        };
        intent_git::diff::diff_two_dot(worktree, &boundary, target_ref)?
    } else {
        match staged {
            Some(true) => intent_git::diff::diff_head_to_index(worktree)?,
            Some(false) => intent_git::diff::diff_index_to_workdir_tracked(worktree)?,
            None => intent_git::diff::diff_head_to_workdir_tracked(worktree)?,
        }
    };
    let filter: Option<std::collections::HashSet<&str>> =
        paths.map(|p| p.iter().map(String::as_str).collect());
    let items: Vec<Value> = files
        .into_iter()
        .filter(|fd| match &filter {
            Some(set) => set.contains(fd.path.as_str()),
            None => true,
        })
        .map(|fd| {
            json!({
                "filePath": fd.path,
                "additions": fd.additions,
                "deletions": fd.deletions,
            })
        })
        .collect();
    Ok(Value::Array(items))
}

/// Build the `git.branchDiff` wire result: one entry per changed file in the
/// two-dot `<boundary>..<target_ref>` range, carrying the full file contents
/// at the boundary and the target so the FE branch-base viewer can render the
/// diff from `oldContent`/`newContent` alone (parity with
/// `batchedGitBranchBaseDiff` / `TrackedChangeDiffViewer`). `chunks` is always
/// an empty array — the FE consumer ignores it for the branch-base shape.
/// Boundary resolution matches [`build_numstat`]; an unresolved boundary
/// yields an empty array.
///
/// The result is packed under `budget` by [`DiffPacker`]. A file whose contents do not fit keeps its row with empty
/// contents, `truncated: true`, a `truncatedReason`, and the resolved
/// `oldRef` (boundary) / `newRef` (target) commit SHAs, so the client reads
/// each side with `git.showFile`.
pub(crate) fn build_branch_diff(
    worktree: &Path,
    base_ref: Option<&str>,
    base_sha: Option<&str>,
    target_ref: &str,
    paths: Option<&[String]>,
    budget: DiffBudget,
    after: Option<&str>,
) -> Result<Value> {
    let Some(session) =
        intent_git::diff::BranchDiffSession::open(worktree, base_ref, base_sha, target_ref)?
    else {
        return Ok(Value::Array(Vec::new()));
    };
    let filter: Option<std::collections::HashSet<&str>> =
        paths.map(|p| p.iter().map(String::as_str).collect());
    let deltas: Vec<_> = session
        .deltas()
        .iter()
        .filter(|d| {
            filter
                .as_ref()
                .is_none_or(|set| set.contains(d.path.as_str()))
        })
        .collect();
    if deltas.is_empty() {
        return Ok(Value::Array(Vec::new()));
    }
    let boundary = session.boundary();
    let new_ref = session.target_sha();
    let omitted_row = |path: &str, reason: &str| {
        json!({
            "file": path,
            "chunks": [],
            "oldContent": "",
            "newContent": "",
            "truncated": true,
            "truncatedReason": reason,
            "oldRef": boundary,
            "newRef": new_ref,
        })
    };
    let reserve = |path: &str| json_len(&omitted_row(path, TRUNCATED_FILE_TOO_LARGE));
    let names: Vec<&str> = deltas.iter().map(|d| d.path.as_str()).collect();
    let (page, cont) = page_files("git.branchDiff", budget, &names, after, |i| {
        reserve(names[i])
    });
    let mut packer = DiffPacker::new(budget, page.iter().map(|&i| reserve(names[i])), cont);
    for delta in page.into_iter().map(|i| deltas[i]) {
        let path = delta.path.as_str();
        packer.push(
            |reason| omitted_row(path, reason),
            || {
                let (old_content, new_content) = session.read_delta_contents(delta)?;
                Ok(json!({
                    "file": path,
                    "chunks": Vec::<Value>::new(),
                    "oldContent": old_content,
                    "newContent": new_content,
                }))
            },
        )?;
    }
    Ok(packer.finish("git.branchDiff", worktree))
}

/// Empty `git.commitDetails` envelope returned for non-repo / remote / unknown
/// workspaces and for an unresolvable `commit_hash`. Mirrors the graceful-empty
/// pattern used by `git_diffs`/`git_commits`.
pub(crate) fn empty_commit_details(commit_hash: &str) -> Value {
    json!({
        "commitHash": commit_hash,
        "author": "",
        "authorEmail": "",
        "date": "",
        "message": "",
        "files": Vec::<Value>::new(),
        "fileDetails": Vec::<Value>::new(),
    })
}

/// Convert the internal hunk list to the wire shape consumed by the FE diff
/// viewer: `{ oldStart, oldLines, newStart, newLines, lines }`.
fn hunks_to_value(hunks: &[intent_git::diff::DiffHunk]) -> Value {
    Value::Array(hunks.iter().map(hunk_to_value).collect())
}

fn hunk_to_value(h: &intent_git::diff::DiffHunk) -> Value {
    json!({
        "oldStart": h.old_start,
        "oldLines": h.old_lines,
        "newStart": h.new_start,
        "newLines": h.new_lines,
        "lines": h.lines.iter().map(line_to_value).collect::<Vec<_>>(),
    })
}

/// Convert one diff line to the wire `DiffLine` (`type`/`content` plus optional
/// 1-based `oldNumber`/`newNumber`), matching `LineType`
/// (Context/Addition/Deletion) from the shared types.
fn line_to_value(l: &intent_git::diff::DiffLine) -> Value {
    use intent_git::diff::DiffLineKind;
    let kind = match l.kind {
        DiffLineKind::Context => "Context",
        DiffLineKind::Addition => "Addition",
        DiffLineKind::Deletion => "Deletion",
    };
    let mut obj = Map::new();
    obj.insert("type".to_string(), json!(kind));
    obj.insert("content".to_string(), json!(l.content));
    if let Some(n) = l.old_lineno {
        obj.insert("oldNumber".to_string(), json!(n));
    }
    if let Some(n) = l.new_lineno {
        obj.insert("newNumber".to_string(), json!(n));
    }
    Value::Object(obj)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_gitmodules_paths_extracts_submodule_paths() {
        let content = "[submodule \"packages/intentd\"]\n\
             \tpath = packages/intentd\n\
             \turl = https://github.com/intent-hq/intentd.git\n\
             [submodule \"packages/fe\"]\n\
             \tpath = packages/fe\n\
             \turl = git@github.com:intent-hq/cloudlands-fe.git\n\
             \tupdate = none\n";
        assert_eq!(
            parse_gitmodules_paths(content),
            vec!["packages/intentd".to_string(), "packages/fe".to_string()]
        );
    }

    #[test]
    fn parse_gitmodules_paths_skips_unsafe_and_foreign_entries() {
        // `path` keys outside a submodule section, absolute paths, traversal
        // segments, empty values, and duplicates are all dropped.
        let content = "[core]\n\
             \tpath = not-a-submodule\n\
             [submodule \"a\"]\n\
             \tpath = /abs/path\n\
             [submodule \"b\"]\n\
             \tpath = ../escape\n\
             [submodule \"c\"]\n\
             \tpath =\n\
             [submodule \"d\"]\n\
             \tpath = sub\n\
             [submodule \"e\"]\n\
             \tpath = sub\n";
        assert_eq!(parse_gitmodules_paths(content), vec!["sub".to_string()]);
    }

    #[test]
    fn parse_gitmodules_paths_rejects_windows_absolute_and_unc_entries() {
        // Windows drive-absolute, drive-relative, UNC, and rooted-backslash
        // values must be dropped on every host platform: `Path::join`
        // replaces the base for absolute paths, so any of these escaping the
        // guard would let a hostile `.gitmodules` register an arbitrary
        // host repo.
        let content = "[submodule \"a\"]\n\
             \tpath = C:\\evil\\repo\n\
             [submodule \"b\"]\n\
             \tpath = c:/evil/repo\n\
             [submodule \"c\"]\n\
             \tpath = C:relative-but-drive-qualified\n\
             [submodule \"d\"]\n\
             \tpath = \\\\server\\share\\repo\n\
             [submodule \"e\"]\n\
             \tpath = \\rooted\\backslash\n\
             [submodule \"f\"]\n\
             \tpath = safe/sub\n";
        assert_eq!(
            parse_gitmodules_paths(content),
            vec!["safe/sub".to_string()]
        );
    }

    #[test]
    fn normalize_diff_paths_strips_absolute_entries_under_the_worktree() {
        let worktree = Path::new("/ws/root");
        let normalized = normalize_diff_paths(
            worktree,
            vec![
                "/ws/root/src/a.rs".to_string(),
                "/ws/root/deep/nested/b.txt".to_string(),
            ],
        );
        assert_eq!(
            normalized,
            vec!["src/a.rs".to_string(), "deep/nested/b.txt".to_string()]
        );
    }

    #[test]
    fn normalize_diff_paths_passes_other_entries_verbatim() {
        let worktree = Path::new("/ws/root");
        // Relative entries, the root itself, a sibling that shares the root's
        // string prefix without the directory boundary, and paths outside the
        // root all pass through unchanged.
        let entries = vec![
            "src/a.rs".to_string(),
            "/ws/root".to_string(),
            "/ws/rootbeer/c.txt".to_string(),
            "/elsewhere/d.txt".to_string(),
        ];
        assert_eq!(normalize_diff_paths(worktree, entries.clone()), entries);
    }

    #[test]
    fn rejects_stage_all_forms() {
        for v in [
            json!("."),
            json!("*"),
            json!("git add --all"),
            json!(["tracked.txt", "*"]),
            json!(["tracked.txt", "--all"]),
            json!("tracked.txt,*"),
        ] {
            let err = parse_stage_paths(&v).unwrap_err();
            assert!(matches!(err, Error::Internal(_)));
            assert!(format!("{err}").contains("Staging all files is not allowed"));
        }
    }

    #[test]
    fn parses_csv_string_and_array() {
        let csv = parse_stage_paths(&json!(" a.ts , b.ts ,")).unwrap();
        assert_eq!(csv, vec!["a.ts".to_string(), "b.ts".to_string()]);
        let arr = parse_stage_paths(&json!(["a.ts", " b.ts ", ""])).unwrap();
        assert_eq!(arr, vec!["a.ts".to_string(), "b.ts".to_string()]);
    }

    #[test]
    fn empty_paths_error() {
        let err = parse_stage_paths(&json!("   ,  ")).unwrap_err();
        assert!(format!("{err}").contains("No file paths provided"));
        let err = parse_stage_paths(&json!([])).unwrap_err();
        assert!(format!("{err}").contains("No file paths provided"));
    }

    #[test]
    fn repo_path_nonexistent_is_invalid_params() {
        let err = validate_repo_path("/no/such/repo").unwrap_err();
        assert!(matches!(err, Error::InvalidParams(_)));
        assert_eq!(
            format!("{err}"),
            "invalid params: Repository path does not exist: /no/such/repo"
        );
    }

    #[test]
    fn repo_path_non_git_dir_is_invalid_params() {
        let dir = std::env::temp_dir().join(format!("intentd-nongit-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let err = validate_repo_path(dir.to_str().unwrap()).unwrap_err();
        assert!(matches!(err, Error::InvalidParams(_)));
        assert!(format!("{err}").contains("Path is not a git repository:"));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn repo_path_unregistered_git_repo_is_accepted() {
        let dir = std::env::temp_dir().join(format!("intentd-gitok-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        git2::Repository::init(&dir).unwrap();
        assert!(validate_repo_path(dir.to_str().unwrap()).is_ok());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn disabled_rejection_matches_silent_skip_mark() {
        // `auto_commit.rs` treats a rejection whose message contains
        // `AUTO_COMMIT_DISABLED_MARK` as a silent skip; a rewording that
        // drops the prefix would demote every OFF-state wrap-up attempt to a
        // WARN-level failure.
        let err = assert_agent_commit_allowed(false, false).unwrap_err();
        assert!(err
            .to_string()
            .contains(crate::auto_commit::AUTO_COMMIT_DISABLED_MARK));
    }

    #[test]
    fn commit_allowed_when_enabled_or_user_requested() {
        assert!(assert_agent_commit_allowed(true, false).is_ok());
        assert!(assert_agent_commit_allowed(false, true).is_ok());
        assert!(assert_agent_commit_allowed(true, true).is_ok());
    }

    /// `git.branchDiff` on a range containing a gitlink pin bump synthesizes
    /// `Subproject commit <sha>` pseudo-content instead of failing the whole
    /// call with the typed `NotAFile` error `show_file` now returns for
    /// non-blob entries (monorepo#1739 review follow-up).
    #[test]
    fn branch_diff_gitlink_bump_synthesizes_pin_content() {
        let dir = std::env::temp_dir().join(format!("intentd-bdgl-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(&dir).unwrap();
        let repo = git2::Repository::init(&dir).unwrap();
        let mut cfg = repo.config().unwrap();
        cfg.set_str("user.name", "Test").unwrap();
        cfg.set_str("user.email", "test@example.com").unwrap();
        let sig = repo.signature().unwrap();
        let commit = |repo: &git2::Repository, msg: &str, parents: &[&git2::Commit]| {
            let tree_id = repo.index().unwrap().write_tree().unwrap();
            let tree = repo.find_tree(tree_id).unwrap();
            repo.commit(Some("HEAD"), &sig, &sig, msg, &tree, parents)
                .unwrap()
        };
        std::fs::write(dir.join("seed.txt"), "seed\n").unwrap();
        let mut index = repo.index().unwrap();
        index.add_path(Path::new("seed.txt")).unwrap();
        let old_pin = "7257a190564088376227525989c4994e46082ad1";
        index
            .add(&git2::IndexEntry {
                ctime: git2::IndexTime::new(0, 0),
                mtime: git2::IndexTime::new(0, 0),
                dev: 0,
                ino: 0,
                mode: 0o160_000,
                uid: 0,
                gid: 0,
                file_size: 0,
                id: git2::Oid::from_str(old_pin).unwrap(),
                flags: 0,
                flags_extended: 0,
                path: b"sub".to_vec(),
            })
            .unwrap();
        index.write().unwrap();
        let base_oid = commit(&repo, "base with gitlink", &[]);
        let base = repo.find_commit(base_oid).unwrap();
        // Bump the pin on the branch tip.
        let new_pin = "7908777602d4e96f13c663c8a70a617163f38413";
        let mut index = repo.index().unwrap();
        index
            .add(&git2::IndexEntry {
                ctime: git2::IndexTime::new(0, 0),
                mtime: git2::IndexTime::new(0, 0),
                dev: 0,
                ino: 0,
                mode: 0o160_000,
                uid: 0,
                gid: 0,
                file_size: 0,
                id: git2::Oid::from_str(new_pin).unwrap(),
                flags: 0,
                flags_extended: 0,
                path: b"sub".to_vec(),
            })
            .unwrap();
        index.write().unwrap();
        commit(&repo, "bump gitlink", &[&base]);

        let result = build_branch_diff(
            &dir,
            None,
            Some(&base_oid.to_string()),
            "HEAD",
            None,
            B,
            None,
        )
        .unwrap();
        let items = result.as_array().unwrap();
        let sub = items.iter().find(|i| i["file"] == "sub").unwrap();
        assert_eq!(sub["oldContent"], format!("Subproject commit {old_pin}\n"));
        assert_eq!(sub["newContent"], format!("Subproject commit {new_pin}\n"));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Repo with `n` committed text files of `lines` lines each (commit
    /// `base`), then each file rewritten on a second commit (`tip`) and once
    /// more in the working tree, so every file has a large staged-free
    /// unstaged diff, a large branch diff, and a large commit diff.
    fn big_diff_repo(n: usize, lines: usize) -> (tempfile::TempDir, String) {
        use std::fmt::Write as _;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let repo = git2::Repository::init(dir).unwrap();
        let mut cfg = repo.config().unwrap();
        cfg.set_str("user.name", "Test").unwrap();
        cfg.set_str("user.email", "test@example.com").unwrap();
        let sig = repo.signature().unwrap();
        let write_all = |tag: &str| {
            let mut index = repo.index().unwrap();
            for i in 0..n {
                let name = format!("f{i:03}.txt");
                let mut body = String::new();
                for l in 0..lines {
                    writeln!(body, "{tag} file {i} line {l} {}", "x".repeat(40)).unwrap();
                }
                std::fs::write(dir.join(&name), body).unwrap();
                index.add_path(Path::new(&name)).unwrap();
            }
            index.write().unwrap();
            repo.find_tree(index.write_tree().unwrap()).unwrap()
        };
        let tree = write_all("base");
        let base = repo
            .commit(Some("HEAD"), &sig, &sig, "base", &tree, &[])
            .unwrap();
        let tree = write_all("tip");
        let parent = repo.find_commit(base).unwrap();
        repo.commit(Some("HEAD"), &sig, &sig, "tip", &tree, &[&parent])
            .unwrap();
        // Unstaged edits: rewrite the files without staging them.
        for i in 0..n {
            let mut body = String::new();
            for l in 0..lines {
                writeln!(body, "work file {i} line {l} {}", "y".repeat(40)).unwrap();
            }
            std::fs::write(dir.join(format!("f{i:03}.txt")), body).unwrap();
        }
        (tmp, base.to_string())
    }

    /// The default bounded budget (what `maxBytes` absent + bounded defaults,
    /// or any `maxBytes` ≥ 480,000, selects).
    const B: DiffBudget = DiffBudget {
        result: GIT_DIFF_RESULT_BUDGET_BYTES,
        file: GIT_DIFF_FILE_BUDGET_BYTES,
    };

    fn rows(v: &Value) -> &Vec<Value> {
        v.as_array().unwrap()
    }

    fn reasons(v: &Value) -> Vec<Option<&str>> {
        rows(v)
            .iter()
            .map(|r| r["truncatedReason"].as_str())
            .collect()
    }

    #[test]
    fn diffs_result_stays_under_budget_and_keeps_every_path() {
        // 40 files × ~30 KiB of hunks ≈ 1.2 MB unbounded.
        let (tmp, _) = big_diff_repo(40, 500);
        let v = build_diffs(tmp.path(), None, false, None, B, None).unwrap();
        assert!(
            json_len(&v) <= GIT_DIFF_RESULT_BUDGET_BYTES,
            "{}",
            json_len(&v)
        );
        assert_eq!(rows(&v).len(), 40, "every changed path keeps a row");
        let r = reasons(&v);
        assert!(r[0].is_none(), "the first file is served whole");
        assert!(r.contains(&Some(TRUNCATED_PAGE_BUDGET)));
        for row in rows(&v) {
            if row["truncated"] == true {
                assert_eq!(row["hunks"], json!([]));
            } else {
                assert!(row.get("truncated").is_none());
                assert!(!row["hunks"].as_array().unwrap().is_empty());
            }
        }
    }

    #[test]
    fn diffs_rerequesting_page_budget_paths_serves_them() {
        let (tmp, _) = big_diff_repo(40, 500);
        let mut pending: Vec<String> = Vec::new();
        let first = build_diffs(tmp.path(), None, false, None, B, None).unwrap();
        for row in rows(&first) {
            if row["truncatedReason"] == TRUNCATED_PAGE_BUDGET {
                pending.push(row["path"].as_str().unwrap().to_string());
            }
        }
        let mut served = rows(&first).len() - pending.len();
        let mut passes = 0;
        while !pending.is_empty() {
            passes += 1;
            assert!(passes < 20, "paging must make progress");
            let page = build_diffs(tmp.path(), Some(&pending), false, None, B, None).unwrap();
            assert!(json_len(&page) <= GIT_DIFF_RESULT_BUDGET_BYTES);
            let next: Vec<String> = rows(&page)
                .iter()
                .filter(|r| r["truncatedReason"] == TRUNCATED_PAGE_BUDGET)
                .map(|r| r["path"].as_str().unwrap().to_string())
                .collect();
            assert!(
                next.len() < pending.len(),
                "each page serves at least one file"
            );
            served += pending.len() - next.len();
            pending = next;
        }
        assert_eq!(served, 40);
    }

    #[test]
    fn diffs_single_oversize_file_is_flagged_file_too_large() {
        // One file with ~1.4 MB of hunks: over the per-file budget.
        let (tmp, _) = big_diff_repo(1, 12_000);
        let path = vec!["f000.txt".to_string()];
        for staged_or_commit in [None, Some("HEAD")] {
            let v = build_diffs(tmp.path(), Some(&path), false, staged_or_commit, B, None).unwrap();
            assert_eq!(rows(&v).len(), 1);
            assert_eq!(rows(&v)[0]["truncated"], true);
            assert_eq!(rows(&v)[0]["truncatedReason"], TRUNCATED_FILE_TOO_LARGE);
            assert_eq!(rows(&v)[0]["path"], "f000.txt");
            assert!(json_len(&v) <= GIT_DIFF_RESULT_BUDGET_BYTES);
        }
    }

    #[test]
    fn diffs_commit_and_staged_walks_are_packed() {
        let (tmp, _) = big_diff_repo(40, 500);
        let v = build_diffs(tmp.path(), None, false, Some("HEAD"), B, None).unwrap();
        assert_eq!(rows(&v).len(), 40);
        assert!(json_len(&v) <= GIT_DIFF_RESULT_BUDGET_BYTES);
        assert!(reasons(&v).contains(&Some(TRUNCATED_PAGE_BUDGET)));
        // Stage everything: the HEAD→index walk goes through the same packer.
        let repo = git2::Repository::open(tmp.path()).unwrap();
        let mut index = repo.index().unwrap();
        index
            .add_all(["*"], git2::IndexAddOption::DEFAULT, None)
            .unwrap();
        index.write().unwrap();
        let v = build_diffs(tmp.path(), None, true, None, B, None).unwrap();
        assert_eq!(rows(&v).len(), 40);
        assert!(json_len(&v) <= GIT_DIFF_RESULT_BUDGET_BYTES);
        assert!(reasons(&v).contains(&Some(TRUNCATED_PAGE_BUDGET)));
    }

    #[test]
    fn small_diffs_carry_no_truncation_fields() {
        let (tmp, base) = big_diff_repo(3, 5);
        let v = build_diffs(tmp.path(), None, false, None, B, None).unwrap();
        assert_eq!(rows(&v).len(), 3);
        assert!(rows(&v).iter().all(|r| r.get("truncated").is_none()));
        let v = build_branch_diff(tmp.path(), None, Some(&base), "HEAD", None, B, None).unwrap();
        assert_eq!(rows(&v).len(), 3);
        for r in rows(&v) {
            assert!(r.get("truncated").is_none());
            assert!(r.get("oldRef").is_none());
            assert!(!r["newContent"].as_str().unwrap().is_empty());
        }
    }

    #[test]
    fn branch_diff_truncated_rows_carry_refs_that_resolve_the_contents() {
        // 40 files × ~2 × 27 KiB of contents ≈ 2.2 MB unbounded.
        let (tmp, base) = big_diff_repo(40, 500);
        let v = build_branch_diff(tmp.path(), None, Some(&base), "HEAD", None, B, None).unwrap();
        assert!(
            json_len(&v) <= GIT_DIFF_RESULT_BUDGET_BYTES,
            "{}",
            json_len(&v)
        );
        assert_eq!(rows(&v).len(), 40);
        let head = intent_git::refs::rev_parse(tmp.path(), "HEAD").unwrap();
        let truncated: Vec<&Value> = rows(&v).iter().filter(|r| r["truncated"] == true).collect();
        assert!(!truncated.is_empty());
        for r in truncated {
            assert_eq!(r["truncatedReason"], TRUNCATED_PAGE_BUDGET);
            assert_eq!(r["oldContent"], "");
            assert_eq!(r["newContent"], "");
            assert_eq!(r["oldRef"], base);
            assert_eq!(r["newRef"], head);
            let file = r["file"].as_str().unwrap();
            let new = intent_git::show::show_file(tmp.path(), &head, file).unwrap();
            assert!(new.starts_with("tip file"));
        }
        // A request scoped to one file serves it whole.
        let one = vec!["f039.txt".to_string()];
        let v =
            build_branch_diff(tmp.path(), None, Some(&base), "HEAD", Some(&one), B, None).unwrap();
        assert!(rows(&v)[0].get("truncated").is_none());
        assert!(rows(&v)[0]["oldContent"]
            .as_str()
            .unwrap()
            .starts_with("base file 39"));
    }

    #[test]
    fn branch_diff_oversize_file_is_flagged_file_too_large() {
        let (tmp, base) = big_diff_repo(1, 6_000);
        let v = build_branch_diff(tmp.path(), None, Some(&base), "HEAD", None, B, None).unwrap();
        assert_eq!(rows(&v)[0]["truncatedReason"], TRUNCATED_FILE_TOO_LARGE);
        assert_eq!(rows(&v)[0]["oldRef"], base);
    }

    #[test]
    fn budget_resolution_defaults_to_the_maximum_and_clamps() {
        assert_eq!(DiffBudget::for_max_bytes(None), B);
        assert_eq!(DiffBudget::for_max_bytes(Some(10_000_000)), B);
        let small = DiffBudget::for_max_bytes(Some(1));
        assert_eq!(small.result, GIT_DIFF_MIN_BUDGET_BYTES);
        assert_eq!(small.file, GIT_DIFF_MIN_BUDGET_BYTES - 4096);
    }

    #[test]
    fn small_max_bytes_bounds_the_result_and_still_serves_one_path() {
        let (tmp, base) = big_diff_repo(10, 100);
        let budget = DiffBudget::bounded(GIT_DIFF_MIN_BUDGET_BYTES);
        let v = build_diffs(tmp.path(), None, false, None, budget, None).unwrap();
        assert!(json_len(&v) <= GIT_DIFF_MIN_BUDGET_BYTES);
        assert!(reasons(&v).contains(&Some(TRUNCATED_PAGE_BUDGET)));
        let one = vec!["f009.txt".to_string()];
        let v = build_diffs(tmp.path(), Some(&one), false, None, budget, None).unwrap();
        assert!(rows(&v)[0].get("truncated").is_none());
        let v =
            build_branch_diff(tmp.path(), None, Some(&base), "HEAD", None, budget, None).unwrap();
        assert!(json_len(&v) <= GIT_DIFF_MIN_BUDGET_BYTES);
    }

    /// Follow `nextToken` from page to page; return every page.
    fn all_pages(mut read: impl FnMut(Option<&str>) -> Value) -> Vec<Value> {
        let mut pages = vec![read(None)];
        for _ in 0..1000 {
            let last = rows(pages.last().unwrap()).last().cloned();
            let Some(token) = last.and_then(|r| r["nextToken"].as_str().map(str::to_string)) else {
                return pages;
            };
            let after = decode_page_token_for_test(&token);
            pages.push(read(Some(&after)));
        }
        panic!("paging did not end");
    }

    fn decode_page_token_for_test(token: &str) -> String {
        decode_page_token("git.diffs", token)
            .or_else(|_| decode_page_token("git.branchDiff", token))
            .unwrap()
    }

    #[test]
    fn many_changed_files_page_the_file_list_with_next_token() {
        // 1,500 changed files: their omitted rows (~81 bytes each for
        // `git.diffs`) fill the 32 KiB row share of a 64 KiB budget several
        // times over.
        const FILES: usize = 1500;
        let (tmp, base) = big_diff_repo(FILES, 1);
        let budget = DiffBudget::bounded(GIT_DIFF_MIN_BUDGET_BYTES);
        for (key, pages) in [
            (
                "path",
                all_pages(|after| {
                    build_diffs(tmp.path(), None, false, None, budget, after).unwrap()
                }),
            ),
            (
                "file",
                all_pages(|after| {
                    build_branch_diff(tmp.path(), None, Some(&base), "HEAD", None, budget, after)
                        .unwrap()
                }),
            ),
        ] {
            assert!(pages.len() > 2, "{key}: expected several pages");
            let mut seen = Vec::new();
            for (n, page) in pages.iter().enumerate() {
                assert!(
                    json_len(page) <= GIT_DIFF_MIN_BUDGET_BYTES,
                    "{key} page {n}"
                );
                let page_rows = rows(page);
                let has_token = page_rows.last().unwrap().get("nextToken").is_some();
                assert_eq!(
                    has_token,
                    n + 1 < pages.len(),
                    "{key}: only the last page ends"
                );
                for r in page_rows.iter().filter(|r| r.get("nextToken").is_none()) {
                    seen.push(r[key].as_str().unwrap().to_string());
                }
                // Some bodies are served on every page.
                assert!(page_rows
                    .iter()
                    .any(|r| r.get(key).is_some() && r.get("truncated").is_none()));
            }
            let mut sorted = seen.clone();
            sorted.sort();
            sorted.dedup();
            assert_eq!(sorted.len(), FILES, "{key}: every file exactly once");
            assert_eq!(seen.len(), FILES, "{key}: no duplicates");
        }
    }

    #[test]
    fn default_budget_keeps_a_small_file_list_on_one_page() {
        let (tmp, _) = big_diff_repo(40, 5);
        let v = build_diffs(tmp.path(), None, false, None, B, None).unwrap();
        assert!(rows(&v).iter().all(|r| r.get("nextToken").is_none()));
        assert_eq!(rows(&v).len(), 40);
    }

    #[test]
    fn page_tokens_are_scoped_to_their_method() {
        let token = encode_page_token("git.diffs", "a/b.rs");
        assert_eq!(decode_page_token("git.diffs", &token).unwrap(), "a/b.rs");
        assert!(matches!(
            decode_page_token("git.branchDiff", &token),
            Err(Error::InvalidParams(_))
        ));
        assert!(matches!(
            decode_page_token("git.diffs", "not a token"),
            Err(Error::InvalidParams(_))
        ));
    }

    #[test]
    fn branch_diff_single_open_parity_covers_all_delta_kinds_and_filters() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let repo = git2::Repository::init(dir).unwrap();
        let mut cfg = repo.config().unwrap();
        cfg.set_str("user.name", "Test").unwrap();
        cfg.set_str("user.email", "test@example.com").unwrap();
        let sig = repo.signature().unwrap();

        let old_pin = "1111111111111111111111111111111111111111";
        let new_pin = "2222222222222222222222222222222222222222";
        let add_pin = "3333333333333333333333333333333333333333";

        let base_oid = {
            let mut tb = repo.treebuilder(None).unwrap();
            let mod_blob = repo.blob(b"before\n").unwrap();
            let del_blob = repo.blob(b"deleted\n").unwrap();
            let ren_blob = repo.blob(b"moved content\n").unwrap();
            let bin_blob = repo.blob(&[0x00, 0xFF, 0xFE, b'x']).unwrap();
            let file_to_gitlink = repo.blob(b"was file\n").unwrap();
            let file_to_symlink = repo.blob(b"was regular\n").unwrap();
            let symlink_to_file = repo.blob(b"old/target").unwrap();
            tb.insert("modified.txt", mod_blob, 0o100_644).unwrap();
            tb.insert("deleted.txt", del_blob, 0o100_644).unwrap();
            tb.insert("old_name.txt", ren_blob, 0o100_644).unwrap();
            tb.insert("binary.bin", bin_blob, 0o100_644).unwrap();
            tb.insert("morph", file_to_gitlink, 0o100_644).unwrap();
            tb.insert(
                "gitlink_to_file",
                git2::Oid::from_str(old_pin).unwrap(),
                0o160_000,
            )
            .unwrap();
            tb.insert("file_to_symlink", file_to_symlink, 0o100_644)
                .unwrap();
            tb.insert("symlink_to_file", symlink_to_file, 0o120_000)
                .unwrap();
            tb.insert("sub_bump", git2::Oid::from_str(old_pin).unwrap(), 0o160_000)
                .unwrap();
            tb.insert("sub_del", git2::Oid::from_str(old_pin).unwrap(), 0o160_000)
                .unwrap();
            let tree = repo.find_tree(tb.write().unwrap()).unwrap();
            repo.commit(Some("HEAD"), &sig, &sig, "base", &tree, &[])
                .unwrap()
        };

        {
            let mut tb = repo.treebuilder(None).unwrap();
            let mod_blob = repo.blob(b"after\n").unwrap();
            let add_blob = repo.blob(b"added\n").unwrap();
            let ren_blob = repo.blob(b"moved content\n").unwrap();
            let bin_blob = repo.blob(&[0x80, 0xC0, b'y']).unwrap();
            let file_from_gitlink = repo.blob(b"now file\n").unwrap();
            let symlink_target = repo.blob(b"target/path").unwrap();
            let regular_from_symlink = repo.blob(b"now regular\n").unwrap();
            tb.insert("modified.txt", mod_blob, 0o100_644).unwrap();
            tb.insert("added.txt", add_blob, 0o100_644).unwrap();
            tb.insert("new_name.txt", ren_blob, 0o100_644).unwrap();
            tb.insert("binary.bin", bin_blob, 0o100_644).unwrap();
            tb.insert("morph", git2::Oid::from_str(add_pin).unwrap(), 0o160_000)
                .unwrap();
            tb.insert("gitlink_to_file", file_from_gitlink, 0o100_644)
                .unwrap();
            tb.insert("file_to_symlink", symlink_target, 0o120_000)
                .unwrap();
            tb.insert("symlink_to_file", regular_from_symlink, 0o100_644)
                .unwrap();
            tb.insert("sub_bump", git2::Oid::from_str(new_pin).unwrap(), 0o160_000)
                .unwrap();
            tb.insert("sub_add", git2::Oid::from_str(add_pin).unwrap(), 0o160_000)
                .unwrap();
            let tree = repo.find_tree(tb.write().unwrap()).unwrap();
            let parent = repo.find_commit(base_oid).unwrap();
            repo.commit(Some("HEAD"), &sig, &sig, "tip", &tree, &[&parent])
                .unwrap();
        }

        let base_str = base_oid.to_string();
        let all = build_branch_diff(dir, None, Some(&base_str), "HEAD", None, B, None).unwrap();
        let list = rows(&all);

        let find_one = |name: &str| {
            list.iter()
                .find(|r| r["file"] == name)
                .unwrap_or_else(|| panic!("missing row for {name}"))
        };

        assert_eq!(find_one("added.txt")["oldContent"], "");
        assert_eq!(find_one("added.txt")["newContent"], "added\n");
        assert_eq!(find_one("added.txt")["chunks"], json!([]));

        assert_eq!(find_one("deleted.txt")["oldContent"], "deleted\n");
        assert_eq!(find_one("deleted.txt")["newContent"], "");

        assert_eq!(find_one("modified.txt")["oldContent"], "before\n");
        assert_eq!(find_one("modified.txt")["newContent"], "after\n");

        assert_eq!(find_one("old_name.txt")["oldContent"], "moved content\n");
        assert_eq!(find_one("old_name.txt")["newContent"], "");
        assert_eq!(find_one("new_name.txt")["oldContent"], "");
        assert_eq!(find_one("new_name.txt")["newContent"], "moved content\n");

        assert_eq!(
            find_one("binary.bin")["oldContent"],
            String::from_utf8_lossy(&[0x00, 0xFF, 0xFE, b'x']).into_owned()
        );
        assert_eq!(
            find_one("binary.bin")["newContent"],
            String::from_utf8_lossy(&[0x80, 0xC0, b'y']).into_owned()
        );

        assert_eq!(
            find_one("sub_bump")["oldContent"],
            format!("Subproject commit {old_pin}\n")
        );
        assert_eq!(
            find_one("sub_bump")["newContent"],
            format!("Subproject commit {new_pin}\n")
        );
        assert_eq!(find_one("sub_add")["oldContent"], "");
        assert_eq!(
            find_one("sub_add")["newContent"],
            format!("Subproject commit {add_pin}\n")
        );
        assert_eq!(
            find_one("sub_del")["oldContent"],
            format!("Subproject commit {old_pin}\n")
        );
        assert_eq!(find_one("sub_del")["newContent"], "");

        // Typechanges (regular file <-> symlink, regular file <-> gitlink) emit
        // a single coalesced row carrying both pinned revision contents.
        let file_to_symlink_rows: Vec<&Value> = list
            .iter()
            .filter(|r| r["file"] == "file_to_symlink")
            .collect();
        assert_eq!(file_to_symlink_rows.len(), 1);
        assert_eq!(
            file_to_symlink_rows[0]["oldContent"],
            intent_git::show::show_file(dir, &base_str, "file_to_symlink").unwrap()
        );
        assert_eq!(
            file_to_symlink_rows[0]["newContent"],
            intent_git::show::show_file(dir, "HEAD", "file_to_symlink").unwrap()
        );
        assert_eq!(file_to_symlink_rows[0]["oldContent"], "was regular\n");
        assert_eq!(file_to_symlink_rows[0]["newContent"], "target/path");

        let symlink_to_file_rows: Vec<&Value> = list
            .iter()
            .filter(|r| r["file"] == "symlink_to_file")
            .collect();
        assert_eq!(symlink_to_file_rows.len(), 1);
        assert_eq!(
            symlink_to_file_rows[0]["oldContent"],
            intent_git::show::show_file(dir, &base_str, "symlink_to_file").unwrap()
        );
        assert_eq!(
            symlink_to_file_rows[0]["newContent"],
            intent_git::show::show_file(dir, "HEAD", "symlink_to_file").unwrap()
        );
        assert_eq!(symlink_to_file_rows[0]["oldContent"], "old/target");
        assert_eq!(symlink_to_file_rows[0]["newContent"], "now regular\n");

        let morph_rows: Vec<&Value> = list.iter().filter(|r| r["file"] == "morph").collect();
        assert_eq!(morph_rows.len(), 1);
        assert_eq!(morph_rows[0]["oldContent"], "was file\n");
        assert_eq!(
            morph_rows[0]["newContent"],
            format!("Subproject commit {add_pin}\n")
        );

        let gitlink_to_file_rows: Vec<&Value> = list
            .iter()
            .filter(|r| r["file"] == "gitlink_to_file")
            .collect();
        assert_eq!(gitlink_to_file_rows.len(), 1);
        assert_eq!(
            gitlink_to_file_rows[0]["oldContent"],
            format!("Subproject commit {old_pin}\n")
        );
        assert_eq!(gitlink_to_file_rows[0]["newContent"], "now file\n");

        // Exact `paths` filtering: only requested paths are returned.
        let subset = vec!["added.txt".to_string(), "sub_bump".to_string()];
        let filtered =
            build_branch_diff(dir, None, Some(&base_str), "HEAD", Some(&subset), B, None).unwrap();
        let filtered_names: Vec<&str> = rows(&filtered)
            .iter()
            .map(|r| r["file"].as_str().unwrap())
            .collect();
        assert_eq!(filtered_names, vec!["added.txt", "sub_bump"]);

        // Empty `paths` filter yields an empty array (exact match semantics).
        let empty_filter: Vec<String> = Vec::new();
        let empty_res = build_branch_diff(
            dir,
            None,
            Some(&base_str),
            "HEAD",
            Some(&empty_filter),
            B,
            None,
        )
        .unwrap();
        assert!(rows(&empty_res).is_empty());

        // Non-matching path filter yields an empty array.
        let miss = vec!["does-not-exist.txt".to_string()];
        let miss_res =
            build_branch_diff(dir, None, Some(&base_str), "HEAD", Some(&miss), B, None).unwrap();
        assert!(rows(&miss_res).is_empty());
    }
}
