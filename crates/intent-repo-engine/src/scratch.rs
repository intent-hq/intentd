//! Per-session scratch bare repositories backed by `objects/info/alternates`
//! pointing at the replica cache, plus packfile collection from scratch or
//! quarantine object directories.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use tokio::io::AsyncWriteExt as _;

use crate::cache::CacheLease;
use crate::error::{EngineError, Result};
use crate::git_exec::{run_git_output, sanitized_git};

/// A packfile + index pair ready to upload to the object store.
#[derive(Debug, Clone)]
pub struct CollectedPack {
    pub pack_sha: String,
    pub pack_path: PathBuf,
    pub idx_path: PathBuf,
    pub bytes: i64,
    pub objects: i64,
}

/// Temporary bare repository for a single git operation.
///
/// Holds the [`CacheLease`] for its entire lifetime so the alternate object
/// directory cannot be evicted while git is running.
pub struct ScratchRepo {
    dir: tempfile::TempDir,
    _lease: Option<CacheLease>,
}

impl ScratchRepo {
    /// Create a bare scratch repository whose `objects/info/alternates` points
    /// at `lease.objects_dir()`.
    ///
    /// # Errors
    /// Returns [`EngineError`] if initialization fails.
    pub async fn with_cache(empty_hooks_dir: &Path, lease: CacheLease) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let mut init = sanitized_git(empty_hooks_dir);
        init.args(["init", "--bare", "--quiet"]).arg(dir.path());
        run_git_output(init, None).await?;

        let alternates = dir.path().join("objects").join("info").join("alternates");
        if let Some(parent) = alternates.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let alt_line = format!("{}\n", lease.objects_dir().display());
        tokio::fs::write(&alternates, alt_line.as_bytes()).await?;

        Ok(Self {
            dir,
            _lease: Some(lease),
        })
    }

    /// Create an empty temporary directory for `git clone --mirror`.
    ///
    /// # Errors
    /// Returns [`EngineError::Io`] on tempdir creation failure.
    pub fn new_temp() -> Result<Self> {
        let dir = tempfile::tempdir()?;
        Ok(Self { dir, _lease: None })
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    /// Write ONLY the given `(ref_name, target)` pairs into this scratch
    /// repository. Hidden refs are never written, so they are hidden by
    /// construction.
    ///
    /// # Errors
    /// Returns [`EngineError`] if `git update-ref --stdin` fails.
    pub async fn populate_refs(
        &self,
        empty_hooks_dir: &Path,
        refs: &[(String, String)],
    ) -> Result<()> {
        if refs.is_empty() {
            return Ok(());
        }
        let mut batch = Vec::new();
        let mut symrefs = Vec::new();
        for (name, target) in refs {
            if let Some(sym) = target.strip_prefix("ref: ") {
                symrefs.push((name.as_str(), sym));
            } else {
                // `git update-ref --stdin -z` format: `update <ref>\0<newvalue>\0\0`
                batch.extend_from_slice(b"update ");
                batch.extend_from_slice(name.as_bytes());
                batch.push(0);
                batch.extend_from_slice(target.as_bytes());
                batch.push(0);
                batch.push(0);
            }
        }
        if !batch.is_empty() {
            let mut cmd = sanitized_git(empty_hooks_dir);
            cmd.arg("-C")
                .arg(self.path())
                .args(["update-ref", "--stdin", "-z"])
                .stdin(Stdio::piped());
            let mut child = cmd.spawn()?;
            if let Some(mut stdin) = child.stdin.take() {
                stdin.write_all(&batch).await?;
                stdin.shutdown().await?;
            }
            let output = child.wait_with_output().await?;
            if !output.status.success() {
                return Err(EngineError::GitFailed(
                    String::from_utf8_lossy(&output.stderr).trim().to_owned(),
                ));
            }
        }
        for (name, target) in symrefs {
            let mut cmd = sanitized_git(empty_hooks_dir);
            cmd.arg("-C")
                .arg(self.path())
                .args(["symbolic-ref", name, target]);
            run_git_output(cmd, None).await?;
        }
        Ok(())
    }
}

/// Read the 12-byte git packfile header (`PACK`, version, object count).
///
/// # Errors
/// Returns [`EngineError::GitFailed`] if the file is not a valid packfile header.
pub fn read_pack_object_count(pack_path: &Path) -> Result<u32> {
    use std::io::Read as _;
    let mut f = std::fs::File::open(pack_path)?;
    let mut hdr = [0u8; 12];
    f.read_exact(&mut hdr)?;
    if &hdr[0..4] != b"PACK" {
        return Err(EngineError::GitFailed(format!(
            "invalid pack header in {}",
            pack_path.display()
        )));
    }
    Ok(u32::from_be_bytes([hdr[8], hdr[9], hdr[10], hdr[11]]))
}

/// Collect all loose object OIDs in `objects_dir` (two-hex-char fanout dirs).
fn find_loose_objects(objects_dir: &Path) -> Vec<String> {
    let mut oids = Vec::new();
    let Ok(entries) = std::fs::read_dir(objects_dir) else {
        return oids;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(prefix) = name.to_str() else {
            continue;
        };
        if prefix.len() != 2 || !prefix.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }
        let Ok(sub) = std::fs::read_dir(entry.path()) else {
            continue;
        };
        for obj in sub.flatten() {
            if let Some(rest) = obj.file_name().to_str() {
                if rest.bytes().all(|b| b.is_ascii_hexdigit()) {
                    oids.push(format!("{prefix}{rest}"));
                }
            }
        }
    }
    oids
}

/// Collect all `.pack` + `.idx` pairs in `objects_dir`. If any loose objects
/// exist in `objects_dir`, they are packed into a new `.pack` + `.idx` inside
/// `objects_dir/pack/` first so every object is stored in an immutable pack.
///
/// # Errors
/// Returns [`EngineError`] if packing or inspecting packfiles fails.
pub async fn collect_packs(
    git_dir: &Path,
    objects_dir: &Path,
    empty_hooks_dir: &Path,
    extra_alternates: Option<&str>,
) -> Result<Vec<CollectedPack>> {
    let pack_dir = objects_dir.join("pack");
    let loose = find_loose_objects(objects_dir);
    if !loose.is_empty() {
        tokio::fs::create_dir_all(&pack_dir).await?;
        let base = pack_dir.join("pack");
        let mut cmd = sanitized_git(empty_hooks_dir);
        cmd.arg("--git-dir")
            .arg(git_dir)
            .env("GIT_OBJECT_DIRECTORY", objects_dir);
        if let Some(alts) = extra_alternates {
            cmd.env("GIT_ALTERNATE_OBJECT_DIRECTORIES", alts);
        }
        cmd.args(["pack-objects", "--quiet", "--non-empty"])
            .arg(&base)
            .stdin(Stdio::piped());
        let mut child = cmd.spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            let mut input = String::new();
            for oid in &loose {
                let _ = writeln!(input, "{oid}");
            }
            stdin.write_all(input.as_bytes()).await?;
            stdin.shutdown().await?;
        }
        let output = child.wait_with_output().await?;
        if !output.status.success() {
            return Err(EngineError::GitFailed(
                String::from_utf8_lossy(&output.stderr).trim().to_owned(),
            ));
        }
    }

    let mut packs = Vec::new();
    let Ok(mut rd) = tokio::fs::read_dir(&pack_dir).await else {
        return Ok(packs);
    };
    while let Some(entry) = rd.next_entry().await? {
        let fname = entry.file_name();
        let Some(name) = fname.to_str() else {
            continue;
        };
        let Some(sha) = name
            .strip_prefix("pack-")
            .and_then(|rest| rest.strip_suffix(".pack"))
        else {
            continue;
        };
        let pack_path = entry.path();
        let idx_path = pack_dir.join(format!("pack-{sha}.idx"));
        if !tokio::fs::try_exists(&idx_path).await.unwrap_or(false) {
            // Generate missing .idx if needed.
            let mut idx_cmd = sanitized_git(empty_hooks_dir);
            idx_cmd.args(["index-pack", "--strict"]).arg(&pack_path);
            run_git_output(idx_cmd, None).await?;
        }
        let pack_meta = tokio::fs::metadata(&pack_path).await?;
        let idx_meta = tokio::fs::metadata(&idx_path).await?;
        let objects = i64::from(read_pack_object_count(&pack_path)?);
        let bytes = i64::try_from(pack_meta.len().saturating_add(idx_meta.len()))
            .map_err(|_| EngineError::Internal("pack size overflow".into()))?;
        packs.push(CollectedPack {
            pack_sha: sha.to_owned(),
            pack_path,
            idx_path,
            bytes,
            objects,
        });
    }
    packs.sort_by(|a, b| a.pack_sha.cmp(&b.pack_sha));
    Ok(packs)
}
