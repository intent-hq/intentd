//! In-process Git bundle v2/v3 parser, packfile indexer, and commit inspector.
//!
//! Uses `git2::Indexer` and `git2::Odb` directly so an orchestrator or
//! repository service can ingest a self-contained workspace-transfer
//! `git/repo.bundle` into immutable `.pack`/`.idx` files and verify all commit
//! refs without spawning a `git` subprocess.

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use intent_core::{Error, Result};

/// Maximum bundle header size (4 MiB) to guard against malformed inputs.
const MAX_BUNDLE_HEADER_BYTES: usize = 4 * 1024 * 1024;
/// Maximum number of ref lines accepted in a single bundle header.
const MAX_BUNDLE_REFS: usize = 100_000;
/// Streaming buffer size when feeding the packfile into `git2::Indexer`.
const PACK_STREAM_BUF_BYTES: usize = 64 * 1024;

/// Parsed header of a self-contained Git bundle (v2 or v3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BundleHeader {
    /// Bundle format version (`2` or `3`).
    pub version: u8,
    /// `(ref_name, 40-char lowercase hex oid)` entries advertised by the bundle.
    pub refs: Vec<(String, String)>,
    /// Exact byte offset where the embedded Git packfile (`PACK...`) begins.
    pub pack_offset: u64,
}

/// Output of indexing a Git bundle's embedded packfile into `<objects_dir>/pack/`.
#[derive(Debug, Clone)]
pub struct IndexedBundle {
    pub header: BundleHeader,
    pub pack_sha: String,
    pub pack_path: PathBuf,
    pub idx_path: PathBuf,
    pub bytes: i64,
    pub objects: i64,
}

fn is_valid_sha1_hex(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Parse a Git bundle v2/v3 header from `reader`.
///
/// Rejects unsupported versions, non-SHA-1 object formats, and non-empty
/// prerequisites (`-<oid>`), since workspace-transfer bundles must be
/// self-contained. Leaves `reader` positioned at the exact start of the
/// embedded packfile (`pack_offset`).
///
/// # Errors
/// Returns [`Error::InvalidParams`] on malformed headers, unsupported formats,
/// or prerequisites, and [`Error::Internal`] on underlying I/O errors.
pub fn parse_bundle_header(reader: &mut impl BufRead) -> Result<BundleHeader> {
    let mut line = Vec::new();
    let mut total_bytes: usize = 0;

    let read_line = |r: &mut dyn BufRead, buf: &mut Vec<u8>, total: &mut usize| -> Result<usize> {
        buf.clear();
        let remaining = MAX_BUNDLE_HEADER_BYTES.saturating_sub(*total);
        // Bound the allocation/read to `remaining + 1` bytes BEFORE scanning
        // for `\n` so a malformed bundle without newlines cannot allocate
        // past `MAX_BUNDLE_HEADER_BYTES`.
        let limit = u64::try_from(remaining.saturating_add(1)).unwrap_or(u64::MAX);
        let n = r
            .take(limit)
            .read_until(b'\n', buf)
            .map_err(|e| Error::Internal(format!("read git bundle header: {e}")))?;
        *total = total.saturating_add(n);
        if *total > MAX_BUNDLE_HEADER_BYTES {
            return Err(Error::InvalidParams(format!(
                "git bundle header exceeds {MAX_BUNDLE_HEADER_BYTES} bytes"
            )));
        }
        Ok(n)
    };

    let n = read_line(reader, &mut line, &mut total_bytes)?;
    if n == 0 {
        return Err(Error::InvalidParams("git bundle is empty".into()));
    }
    let first = std::str::from_utf8(&line)
        .map_err(|_| Error::InvalidParams("git bundle header is not UTF-8".into()))?
        .trim_end_matches(['\r', '\n']);
    let version = match first {
        "# v2 git bundle" => 2u8,
        "# v3 git bundle" => 3u8,
        other => {
            return Err(Error::InvalidParams(format!(
                "unsupported git bundle header: {other:?}"
            )));
        }
    };

    let mut refs = Vec::new();
    loop {
        let n = read_line(reader, &mut line, &mut total_bytes)?;
        if n == 0 {
            return Err(Error::InvalidParams(
                "git bundle header ended without packfile separator".into(),
            ));
        }
        let text = std::str::from_utf8(&line)
            .map_err(|_| Error::InvalidParams("git bundle header contains non-UTF-8 line".into()))?
            .trim_end_matches(['\r', '\n']);
        if text.is_empty() {
            break;
        }
        if let Some(cap) = text.strip_prefix('@') {
            if version < 3 {
                return Err(Error::InvalidParams(format!(
                    "git bundle v{version} cannot declare capability @{cap}"
                )));
            }
            if cap == "object-format=sha1" {
                continue;
            }
            return Err(Error::InvalidParams(format!(
                "unsupported git bundle v3 capability @{cap} (only @object-format=sha1 is supported)"
            )));
        }
        if text.starts_with('-') {
            return Err(Error::InvalidParams(
                "git bundle has prerequisites; a self-contained bundle is required".into(),
            ));
        }
        let Some((oid, ref_name)) = text.split_once(' ') else {
            return Err(Error::InvalidParams(format!(
                "malformed git bundle ref line: {text:?}"
            )));
        };
        if !is_valid_sha1_hex(oid) || ref_name.is_empty() {
            return Err(Error::InvalidParams(format!(
                "invalid git bundle ref entry: {text:?}"
            )));
        }
        if refs.len() >= MAX_BUNDLE_REFS {
            return Err(Error::InvalidParams(format!(
                "git bundle exceeds maximum of {MAX_BUNDLE_REFS} refs"
            )));
        }
        refs.push((ref_name.to_owned(), oid.to_ascii_lowercase()));
    }

    if refs.is_empty() {
        return Err(Error::InvalidParams("git bundle declares no refs".into()));
    }

    let pack_offset = u64::try_from(total_bytes)
        .map_err(|_| Error::InvalidParams("git bundle header offset overflow".into()))?;
    Ok(BundleHeader {
        version,
        refs,
        pack_offset,
    })
}

/// Index a self-contained Git bundle's embedded packfile directly into
/// `<objects_dir>/pack/pack-<sha>.{pack,idx}` using `git2::Indexer` (no `git`
/// subprocess).
///
/// Enforces `max_pack_bytes` while streaming so oversized bundles fail fast.
///
/// # Errors
/// Returns [`Error::InvalidParams`] on malformed bundles, corrupt packs, or
/// bundles exceeding `max_pack_bytes`, and [`Error::Internal`] on I/O failures.
pub fn index_bundle_to_pack(
    bundle_path: &Path,
    objects_dir: &Path,
    max_pack_bytes: u64,
) -> Result<IndexedBundle> {
    let file = File::open(bundle_path)
        .map_err(|e| Error::Internal(format!("open git bundle {}: {e}", bundle_path.display())))?;
    let mut reader = BufReader::new(file);
    let header = parse_bundle_header(&mut reader)?;

    // Re-seek cleanly to pack_offset to stream raw pack bytes.
    let mut file = reader.into_inner();
    file.seek(SeekFrom::Start(header.pack_offset))
        .map_err(|e| Error::Internal(format!("seek to git bundle packfile: {e}")))?;

    let mut pack_hdr = [0u8; 12];
    file.read_exact(&mut pack_hdr).map_err(|e| {
        Error::InvalidParams(format!("git bundle missing 12-byte PACK header: {e}"))
    })?;
    if &pack_hdr[0..4] != b"PACK" {
        return Err(Error::InvalidParams(
            "git bundle payload does not start with PACK header".into(),
        ));
    }
    let object_count = u32::from_be_bytes([pack_hdr[8], pack_hdr[9], pack_hdr[10], pack_hdr[11]]);

    let pack_dir = objects_dir.join("pack");
    std::fs::create_dir_all(&pack_dir).map_err(|e| {
        Error::Internal(format!(
            "create bundle pack dir {}: {e}",
            pack_dir.display()
        ))
    })?;

    let mut indexer = git2::Indexer::new(None, &pack_dir, 0, true)
        .map_err(|e| Error::Internal(format!("initialize libgit2 pack indexer: {e}")))?;
    let mut streamed: u64 = 12;
    if streamed > max_pack_bytes {
        return Err(Error::InvalidParams(format!(
            "git bundle packfile exceeds maximum allowed size of {max_pack_bytes} bytes"
        )));
    }
    indexer
        .write_all(&pack_hdr)
        .map_err(|e| Error::InvalidParams(format!("index git bundle pack header: {e}")))?;

    let mut buf = vec![0u8; PACK_STREAM_BUF_BYTES];
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| Error::Internal(format!("read git bundle packfile: {e}")))?;
        if n == 0 {
            break;
        }
        streamed = streamed.saturating_add(n as u64);
        if streamed > max_pack_bytes {
            return Err(Error::InvalidParams(format!(
                "git bundle packfile exceeds maximum allowed size of {max_pack_bytes} bytes"
            )));
        }
        indexer
            .write_all(&buf[..n])
            .map_err(|e| Error::InvalidParams(format!("index git bundle packfile: {e}")))?;
    }

    let pack_sha = indexer
        .commit()
        .map_err(|e| Error::InvalidParams(format!("verify/commit git bundle packfile: {e}")))?;

    let pack_path = pack_dir.join(format!("pack-{pack_sha}.pack"));
    let idx_path = pack_dir.join(format!("pack-{pack_sha}.idx"));
    let pack_len = std::fs::metadata(&pack_path)
        .map_err(|e| Error::Internal(format!("stat indexed pack {}: {e}", pack_path.display())))?
        .len();
    let idx_len = std::fs::metadata(&idx_path)
        .map_err(|e| Error::Internal(format!("stat indexed idx {}: {e}", idx_path.display())))?
        .len();
    let total_bytes = pack_len.saturating_add(idx_len);
    if total_bytes > max_pack_bytes {
        return Err(Error::InvalidParams(format!(
            "indexed git bundle ({total_bytes} bytes) exceeds maximum allowed size of {max_pack_bytes} bytes"
        )));
    }
    let bytes = i64::try_from(total_bytes)
        .map_err(|_| Error::InvalidParams("indexed pack byte count overflow".into()))?;

    Ok(IndexedBundle {
        header,
        pack_sha,
        pack_path,
        idx_path,
        bytes,
        objects: i64::from(object_count),
    })
}

fn open_pack_odb(objects_dir: &Path) -> Result<git2::Odb<'static>> {
    let path_str = objects_dir.to_str().ok_or_else(|| {
        Error::Internal(format!(
            "objects_dir path is not UTF-8: {}",
            objects_dir.display()
        ))
    })?;
    let odb =
        git2::Odb::new().map_err(|e| Error::Internal(format!("create in-memory git odb: {e}")))?;
    odb.add_disk_alternate(path_str).map_err(|e| {
        Error::Internal(format!(
            "attach pack objects dir {} to odb: {e}",
            objects_dir.display()
        ))
    })?;
    Ok(odb)
}

/// Verify that every commit SHA in `oids` exists inside `objects_dir` as a
/// valid Git commit object, without spawning `git`.
///
/// # Errors
/// Returns [`Error::InvalidParams`] if any OID is malformed, missing, or not a
/// commit object.
pub fn verify_commits_in_objects_dir(objects_dir: &Path, oids: &[&str]) -> Result<()> {
    let odb = open_pack_odb(objects_dir)?;
    for raw in oids {
        let oid = git2::Oid::from_str(raw)
            .map_err(|_| Error::InvalidParams(format!("invalid commit sha: {raw:?}")))?;
        let obj = odb.read(oid).map_err(|e| {
            Error::InvalidParams(format!(
                "referenced commit {raw} is missing from bundle packfile: {e}"
            ))
        })?;
        if obj.kind() != git2::ObjectType::Commit {
            return Err(Error::InvalidParams(format!(
                "referenced object {raw} is {}, expected commit",
                obj.kind()
            )));
        }
    }
    Ok(())
}

/// Inspect a transfer WIP snapshot commit in `objects_dir`, verify its message
/// carries [`crate::checkpoint::WIP_SENTINEL`], and return its first parent
/// commit SHA (`None` only for a root WIP commit with no parent).
///
/// # Errors
/// Returns [`Error::InvalidParams`] if `wip_sha` is missing, not a commit, or
/// does not carry the transfer WIP sentinel.
pub fn inspect_wip_commit_parent(objects_dir: &Path, wip_sha: &str) -> Result<Option<String>> {
    let odb = open_pack_odb(objects_dir)?;
    let oid = git2::Oid::from_str(wip_sha)
        .map_err(|_| Error::InvalidParams(format!("invalid WIP commit sha: {wip_sha:?}")))?;
    let obj = odb.read(oid).map_err(|e| {
        Error::InvalidParams(format!(
            "WIP snapshot commit {wip_sha} is missing from bundle packfile: {e}"
        ))
    })?;
    if obj.kind() != git2::ObjectType::Commit {
        return Err(Error::InvalidParams(format!(
            "WIP snapshot object {wip_sha} is {}, expected commit",
            obj.kind()
        )));
    }
    let raw = std::str::from_utf8(obj.data())
        .map_err(|_| Error::InvalidParams(format!("WIP snapshot commit {wip_sha} is not UTF-8")))?;
    let (headers, message) = raw.split_once("\n\n").ok_or_else(|| {
        Error::InvalidParams(format!(
            "WIP snapshot commit {wip_sha} has no message section"
        ))
    })?;
    if !message.starts_with(crate::checkpoint::WIP_SENTINEL) {
        return Err(Error::InvalidParams(format!(
            "commit {wip_sha} does not carry the transfer WIP sentinel"
        )));
    }
    let parent = headers
        .lines()
        .find_map(|line| line.strip_prefix("parent ").map(str::trim))
        .map(str::to_ascii_lowercase);
    if let Some(ref parent_sha) = parent {
        if !is_valid_sha1_hex(parent_sha) {
            return Err(Error::InvalidParams(format!(
                "WIP snapshot commit {wip_sha} has invalid parent sha {parent_sha:?}"
            )));
        }
        let parent_oid = git2::Oid::from_str(parent_sha)
            .map_err(|_| Error::InvalidParams(format!("invalid parent sha {parent_sha:?}")))?;
        let parent_obj = odb.read(parent_oid).map_err(|e| {
            Error::InvalidParams(format!(
                "WIP snapshot parent commit {parent_sha} is missing from bundle packfile: {e}"
            ))
        })?;
        if parent_obj.kind() != git2::ObjectType::Commit {
            return Err(Error::InvalidParams(format!(
                "WIP snapshot parent {parent_sha} is {}, expected commit",
                parent_obj.kind()
            )));
        }
    }
    Ok(parent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn git(dir: &Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .args(["-C", &dir.to_string_lossy()])
            .args(args)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .expect("spawn git");
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    #[test]
    fn parse_header_rejects_prerequisites_and_sha256() {
        let prereq = b"# v2 git bundle\n-0123456789abcdef0123456789abcdef01234567 base\n0123456789abcdef0123456789abcdef01234567 refs/heads/main\n\nPACK";
        let err = parse_bundle_header(&mut Cursor::new(&prereq[..])).unwrap_err();
        assert!(err.to_string().contains("prerequisites"), "got: {err}");

        let sha256 = b"# v3 git bundle\n@object-format=sha256\n0123456789abcdef0123456789abcdef01234567 refs/heads/main\n\nPACK";
        let err = parse_bundle_header(&mut Cursor::new(&sha256[..])).unwrap_err();
        assert!(err.to_string().contains("object-format"), "got: {err}");

        let filtered = b"# v3 git bundle\n@filter=blob:none\n0123456789abcdef0123456789abcdef01234567 refs/heads/main\n\nPACK";
        let err = parse_bundle_header(&mut Cursor::new(&filtered[..])).unwrap_err();
        assert!(err.to_string().contains("@filter=blob:none"), "got: {err}");

        let v3 = b"# v3 git bundle\n@object-format=sha1\n0123456789abcdef0123456789abcdef01234567 refs/heads/main\n\nPACK";
        let hdr = parse_bundle_header(&mut Cursor::new(&v3[..])).unwrap();
        assert_eq!(hdr.version, 3);
        assert_eq!(hdr.refs.len(), 1);
        assert_eq!(&v3[usize::try_from(hdr.pack_offset).unwrap()..], b"PACK");
    }

    #[test]
    fn parse_header_rejects_oversized_line_without_newline_bounded() {
        // First line exceeds MAX_BUNDLE_HEADER_BYTES with no newline at all.
        let oversized = vec![b'a'; MAX_BUNDLE_HEADER_BYTES + 64 * 1024];
        let mut cursor = Cursor::new(oversized);
        let err = parse_bundle_header(&mut cursor).unwrap_err();
        assert!(
            matches!(err, Error::InvalidParams(_)),
            "expected InvalidParams, got: {err:?}"
        );
        assert!(err.to_string().contains("exceeds"), "got: {err}");
        assert!(
            cursor.position() <= u64::try_from(MAX_BUNDLE_HEADER_BYTES + 1).unwrap(),
            "reader consumed {} bytes past the header budget",
            cursor.position()
        );

        // Second line exceeds remaining budget after a valid version line.
        let mut second = b"# v2 git bundle\n".to_vec();
        second.resize(MAX_BUNDLE_HEADER_BYTES + 32 * 1024, b'x');
        let mut cursor2 = Cursor::new(second);
        let err2 = parse_bundle_header(&mut cursor2).unwrap_err();
        assert!(
            matches!(err2, Error::InvalidParams(_)),
            "expected InvalidParams, got: {err2:?}"
        );
        assert!(
            cursor2.position() <= u64::try_from(MAX_BUNDLE_HEADER_BYTES + 1).unwrap(),
            "reader consumed {} bytes past the header budget on line 2",
            cursor2.position()
        );
    }

    #[test]
    fn index_real_git_bundle_verifies_commits_and_unwinds_wip_parent() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        std::fs::create_dir_all(&src).unwrap();
        git(&src, &["init", "-b", "main"]);
        std::fs::write(src.join("a.txt"), "hello\n").unwrap();
        git(&src, &["add", "."]);
        git(&src, &["commit", "-m", "init"]);
        let base_sha = git(&src, &["rev-parse", "HEAD"]);

        git(&src, &["checkout", "-b", "feat/demo"]);
        std::fs::write(src.join("b.txt"), "feature\n").unwrap();
        git(&src, &["add", "."]);
        git(&src, &["commit", "-m", "feature commit"]);
        let clean_head = git(&src, &["rev-parse", "HEAD"]);

        // Create a WIP snapshot commit carrying the transfer WIP sentinel.
        std::fs::write(src.join("dirty.txt"), "uncommitted\n").unwrap();
        git(&src, &["add", "."]);
        let wip_msg = format!(
            "{}\n\nIntent-Index-Tree: {}",
            crate::checkpoint::WIP_SENTINEL,
            git(&src, &["rev-parse", "HEAD^{tree}"])
        );
        git(&src, &["commit", "-m", &wip_msg]);
        let wip_sha = git(&src, &["rev-parse", "HEAD"]);

        let bundle_path = tmp.path().join("repo.bundle");
        git(
            &src,
            &[
                "bundle",
                "create",
                &bundle_path.to_string_lossy(),
                "refs/heads/main",
                "refs/heads/feat/demo",
            ],
        );

        let objects_dir = tmp.path().join("objects");
        let indexed = index_bundle_to_pack(&bundle_path, &objects_dir, 10 * 1024 * 1024).unwrap();
        assert!(indexed.pack_path.is_file());
        assert!(indexed.idx_path.is_file());
        assert!(indexed.objects >= 6);
        assert!(indexed.bytes > 0);
        assert_eq!(indexed.header.refs.len(), 2);

        verify_commits_in_objects_dir(&objects_dir, &[&base_sha, &clean_head, &wip_sha]).unwrap();
        let parent = inspect_wip_commit_parent(&objects_dir, &wip_sha).unwrap();
        assert_eq!(parent.as_deref(), Some(clean_head.as_str()));

        // Clean commit without WIP sentinel is rejected by inspect_wip_commit_parent.
        let err = inspect_wip_commit_parent(&objects_dir, &clean_head).unwrap_err();
        assert!(err.to_string().contains("WIP sentinel"), "got: {err}");

        // Tight max_pack_bytes rejects the bundle before committing.
        let tiny_dir = tmp.path().join("tiny-objects");
        let err = index_bundle_to_pack(&bundle_path, &tiny_dir, 32).unwrap_err();
        assert!(err.to_string().contains("exceeds maximum"), "got: {err}");
    }
}
