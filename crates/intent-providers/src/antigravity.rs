//! Google Antigravity runs the user's `agy` CLI as an ACP server: `agy acp`
//! (agy `MIN_VERSION` or later).

pub const PROVIDER_ID: &str = "antigravity";

pub const COMMAND: &str = "agy";

/// Gemini Developer API key environment variable for `agy` (`modelProvider: "gemini"`).
pub const API_KEY_ENV: &str = "GEMINI_API_KEY";

/// Optional custom Gemini-compatible API endpoint environment variable.
pub const BASE_URL_ENV: &str = "GOOGLE_GEMINI_BASE_URL";

/// Launch-only variable carrying the isolated `--gemini-dir` path for an
/// Antigravity Gemini API key configuration (never saved, never passed to the
/// child process; translated into `--gemini-dir <path>` on `agy acp` argv).
pub const GEMINI_DIR_LAUNCH_ENV: &str = "INTENTD_ANTIGRAVITY_GEMINI_DIR";

/// Default Gemini root directory under the user's home directory
/// (`agy acp --gemini-dir`).
pub const DEFAULT_GEMINI_DIR: &str = ".gemini";

/// Default app-data directory under the Gemini root (`agy acp --app-data-dir`).
/// Catalog and auth probes run in an ephemeral `--gemini-dir` while keeping
/// this default app-data directory name, seeding only the user's file-backed
/// auth files from `~/.gemini/antigravity-cli` so headless Linux (no OS
/// keyring) sees standard `agy acp --login` credentials without writing probe
/// sessions into the user's conversation history.
pub const DEFAULT_APP_DATA_DIR: &str = "antigravity-cli";

/// `agy` CLI settings file under `<gemini-dir>/<app-data-dir>`.
pub const SETTINGS_FILE: &str = "settings.json";

/// Minimal `settings.json` enabling Gemini API key mode (`GEMINI_API_KEY`) in an
/// isolated `--gemini-dir` so `agy acp` uses the API key instead of a stored
/// Google OAuth login.
pub const GEMINI_API_SETTINGS_JSON: &str = "{\"modelProvider\":\"gemini\"}\n";

/// File-backed OAuth token stored inside `<gemini-dir>/<app-data-dir>` when no
/// OS keyring / Secret Service is available (e.g. headless Linux).
pub const OAUTH_TOKEN_FILE: &str = "antigravity-oauth-token";

/// Saved ACP auth-method state under `<gemini-dir>/<app-data-dir>`.
pub const ACP_AUTH_STATE_REL_PATH: &str = "cache/acp-auth-state.json";

/// Oldest agy verified to advertise and honor
/// `_meta.antigravity.systemPrompt.append` (the `acp` subcommand itself
/// landed in 1.5.0). A launch updates an older agy (intent-services `agy_cli`).
pub const MIN_VERSION: &str = "1.5.6";
pub const MIN_VERSION_TRIPLE: (u64, u64, u64) = (1, 5, 6);
