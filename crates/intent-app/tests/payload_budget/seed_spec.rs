//! Static fixture constants and seeded-id container shared between the
//! runtime payload-budget sweep (`tests/payload_budget/`) and the fast
//! source-lint target (`tests/payload_budget_lint.rs`).
//!
//! Keeping these declarations separate from `seed.rs`, `proxies.rs`, and
//! `bulk.rs` lets `payload_budget_lint` compile and run in seconds without
//! pulling in the daemon harness or runtime seeding code.

use std::path::PathBuf;

/// Ids and paths of what `seed.rs` creates, for the sweep rows.
#[derive(Debug, Clone, Default)]
pub struct Seeded {
    /// Note whose body is thousands of checkbox tasks (`note.listTasks`).
    pub checklist_note: String,
    /// Sibling of the big workspace (same repository) for `crossWorkspace.*`.
    pub sibling_workspace: String,
    /// The PR URL many workspaces are linked to.
    pub pr_url: String,
    /// Branch at the git repo's first commit (branch-diff base).
    pub base_branch: String,
    /// A commit in the middle of the seeded history.
    pub mid_commit: String,
    /// Directory holding many repositories (`workspace.findRepositories`).
    pub repos_dir: PathBuf,
    /// Big attachment id (`file.getAttachmentInfo`).
    pub attachment: String,
    /// Terminal whose scrollback is large.
    pub terminal: String,
    /// Script whose output buffer is large.
    pub loud_script: String,
    /// One seeded MCP server id.
    pub mcp_server: String,
    /// The browser-tab host client id.
    pub browser_client: String,
    /// A registered git root of the big workspace.
    pub git_root: String,
    /// Asset URL of a note asset that fits the object read cap.
    pub mid_asset: String,
    /// Asset URL of a note asset far over the object read cap.
    pub large_asset: String,
}

/// Committed text file far over the object read cap (`file.read`,
/// `git.showFile`). Its path and text hold no `e` or `s`, so file-name and
/// in-file search rows do not grow.
pub const FULL_FILE: &str = "big/full.txt";
/// Committed text file just under the object read cap.
pub const MID_FILE: &str = "big/mid.txt";

/// Seeded counts referenced by `rows.rs` proofs.
pub const GIT_COMMITS: usize = 260;
pub const GIT_BRANCHES: usize = 400;
pub const BROWSER_TABS: usize = 400;
pub const KNOWN_REPOS: usize = 800;
pub const FOUND_REPOS: usize = 600;
pub const TERMINALS: usize = 40;
pub const MCP_SERVERS: usize = 120;
/// Installed plugins under the isolated plugins home.
pub const PLUGINS: usize = 60;
pub const CONTEXT_ITEMS: usize = 400;
pub const GIT_ROOTS: usize = 20;
pub const OAUTH_TOKENS: usize = 120;
/// Commits of the big repository above the workspace boundary.
pub const BOUNDARY_DEPTH: usize = GIT_COMMITS / 2;
/// `file:changed` events by the big agent, all on [`HOT_FILE`].
pub const HOT_FILE: &str = "src/large_state/hot_file.rs";
/// Provider profiles per base provider (the daemon's cap is 32).
pub const PROFILES_PER_PROVIDER: usize = 32;
/// Pending host invites.
pub const HOST_INVITES: usize = 40;
/// Agent whose one assistant message holds a large tool result
/// (block id [`BIG_BLOCK_ID`]): several capped pages of
/// `agent.getMessageBlock`.
pub const BIG_BLOCK_AGENT: &str = "agent-large-state-big-block";
pub const BIG_BLOCK_ID: &str = "large-state-big-tool-result";
/// Backends with an executor credential on this machine, and machines
/// exposed to this backend.
pub const EXECUTOR_BACKENDS: usize = 30;
pub const EXPOSED_MACHINES: usize = 30;
/// Saved remote host connections stored via `savedHosts.upsert`.
pub const SAVED_HOSTS: usize = 30;
/// Cloud machine rows (one per live E2B sandbox) and their provider.
pub const CLOUD_MACHINES: usize = 30;
/// Extra hello'd device connections kept open for `client.list`.
pub const DEVICES: usize = 30;
/// Idempotency key bound to the seeded attachment.
pub const ATTACHMENT_KEY: &str = "large-state-attachment-key";

/// Inline replies carry at most this many codebase hits; more stream as
/// events (`search_ops::INLINE_THRESHOLD`).
pub const SEARCH_INLINE_MAX: usize = 25;

/// Every `BulkTransfer` method `bulk.rs` checks against its declared cap.
pub const BULK_METHODS: &[&str] = &[
    "app.fs.read",
    "app.readBundle",
    "file.readChunk",
    "git.showFileChunk",
    "note.readAssetChunk",
    "workspace.export.read",
];
