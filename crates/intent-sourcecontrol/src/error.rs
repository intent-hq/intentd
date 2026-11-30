//! Typed errors for the source-control layer (§7, §11.5 `GithubError`).
//!
//! These are the crate-local domain errors for the forge abstraction. The
//! transport/wire mapping onto JSON-RPC error objects (PROTOCOL §9) is added by
//! a later milestone when the `pr.*` methods land — this crate stays free of
//! any wire concern (§3.2).

/// Request-purpose-aware failure. No response body, URL or credential is retained.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderFailureKind {
    /// The upstream rejected this connection's credential, regardless of endpoint purpose.
    CredentialRejected,
    /// The addressed project rejected access, including an access-hiding 404.
    /// Consumers invalidate that project within the admitted connection scope.
    ProjectDenied,
    /// An item or endpoint rejected access, including an access-hiding 404.
    /// This is not evidence that access to its parent project was lost.
    ResourceDenied,
    /// An optional signal was readable only with additional permission.
    OptionalRestricted,
    /// An optional signal is unavailable on this instance/version.
    OptionalUnavailable,
    /// Transport/server failure; cached success is not proof that this read passed.
    Transient,
    /// A response could not establish a known result.
    Unknown,
    /// The write may have reached the provider; reconcile instead of retrying blindly.
    WriteUncertain,
}

/// Structured evidence for cache consumers; status is absent for transport failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("provider request failed ({kind:?}, status {status:?})")]
pub struct ProviderFailure {
    pub kind: ProviderFailureKind,
    pub status: Option<u16>,
}

/// Local admission availability, never evidence that the upstream denied access.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionUnavailable {
    Missing,
    Unverified,
    Disconnected,
    ChildDisabled,
    Mutating,
    Indeterminate,
    AuthorityDenied,
    AuthorityUnavailable,
    BoundaryMismatch,
    SecretChanged,
    TimedOut,
    Backoff,
}

/// Errors surfaced by [`crate::SourceControl`] implementations and the
/// [`crate::SourceControlRegistry`].
#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
    /// A previously captured local grant retired; never an upstream auth failure.
    #[error("repository admission retired")]
    AdmissionRetired,

    /// The local request cannot acquire a credential; does not trigger logout.
    #[error("repository admission unavailable ({0:?})")]
    AdmissionUnavailable(AdmissionUnavailable),

    /// Structured provider denial/availability/uncertain-write classification.
    #[error(transparent)]
    Provider(#[from] ProviderFailure),

    /// No usable credential/configuration for the active provider. The daemon
    /// keeps running and source-control features report this (graceful per
    /// §8.3 / §7.3).
    #[error("source control not configured: {0}")]
    NotConfigured(String),

    /// The active host cannot perform this operation (gated by
    /// [`crate::ScCapabilities`]); surfaced to the FE so it can hide the UI.
    #[error("operation unsupported by provider: {0}")]
    Unsupported(String),

    /// Invalid or unknown provider selection / settings (e.g. an unregistered
    /// `activeProvider`, a malformed `apiBaseUrl`).
    #[error("source control configuration error: {0}")]
    Config(String),

    /// Authentication/authorization failed against the forge.
    #[error("source control auth error: {0}")]
    Auth(String),

    /// The forge rejected the request as a conflict (e.g. not mergeable).
    #[error("source control conflict: {0}")]
    Conflict(String),

    /// A requested entity was not found on the forge.
    #[error("not found: {0}")]
    NotFound(String),

    /// The forge rate-limited the request.
    #[error("source control rate limited: {0}")]
    RateLimited(String),

    /// A generic error returned by the forge API/transport.
    #[error("source control api error: {0}")]
    Api(String),

    /// Response (de)serialization failure.
    #[error("source control decode error: {0}")]
    Decode(String),

    /// The instance does not offer the OAuth device authorization grant
    /// (GitLab < 17.1 answers 404 on `/oauth/authorize_device`; no client id
    /// is configured for a self-managed host). Carries the canonical host so
    /// the caller can offer the PAT path for that instance instead.
    #[error("device authorization grant unsupported on {0}; use a personal access token")]
    DeviceGrantUnsupported(String),
}

impl Error {
    /// A scope rejection already classified as a forge authorization error.
    /// Preserve the legacy Auth variant for existing account/proof consumers.
    #[must_use]
    pub fn is_insufficient_scope(&self) -> bool {
        matches!(self, Self::Auth(message) if message.contains("insufficient_scope") || message.contains("requires a token with"))
    }

    /// A repository create the forge refused because the owner already has a
    /// repository with that name (GitHub `422` "name already exists").
    #[must_use]
    pub fn is_repo_name_taken(&self) -> bool {
        matches!(self, Self::Conflict(message) if message.contains("name already exists"))
    }
}

/// Result alias used throughout the crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Classify a GitHub REST error by status + message onto the crate's
/// [`Error`] categories. Extracted from the [`From<octocrab::Error>`] impl so
/// the 403 rate-limit-vs-auth discrimination is unit-testable without
/// constructing octocrab error values.
///
/// GitHub answers **403** (not only 429) for both primary quota exhaustion
/// ("API rate limit exceeded for user ID ...") and secondary limits ("You
/// have exceeded a secondary rate limit ..."). octocrab's typed `GitHubError`
/// carries no response headers, so the header-level signals
/// (`x-ratelimit-remaining: 0`, `Retry-After`) are unavailable here — the
/// documented message text is the discriminator (monorepo#2961). A 403 whose
/// body does not name the rate limit stays an auth error.
fn classify_github_status(status: u16, msg: String) -> Error {
    match status {
        403 if msg.to_ascii_lowercase().contains("rate limit") => Error::RateLimited(msg),
        401 | 403 => Error::Auth(msg),
        404 => Error::NotFound(msg),
        409 | 422 => Error::Conflict(msg),
        429 => Error::RateLimited(msg),
        _ => Error::Api(format!("{status}: {msg}")),
    }
}

/// The message carried onto an [`Error`] for a GitHub REST error body: the
/// top-level `message` followed by each `errors[].message` detail (`"Validation
/// Failed: <detail>; <detail>"`). GitHub's 422 bodies put the discriminating
/// text (e.g. the unsearchable-scope rejection, the 1000-result window, the
/// 256-character query limit) in `errors[]`, so callers matching on the reason
/// need it folded in.
fn github_error_message(message: &str, errors: Option<&[serde_json::Value]>) -> String {
    let details: Vec<&str> = errors
        .unwrap_or_default()
        .iter()
        .filter_map(|e| e.get("message").and_then(|m| m.as_str()))
        .filter(|m| !m.is_empty())
        .collect();
    if details.is_empty() {
        message.to_string()
    } else {
        format!("{message}: {}", details.join("; "))
    }
}

/// The rate-limit message carried by a GitHub GraphQL error envelope, if any.
///
/// GitHub answers a GraphQL quota exhaustion as HTTP **200** with `data: null`
/// and `errors: [{ "type": "RATE_LIMIT", "message": "API rate limit already
/// exceeded" }]` — no status code to classify on, so the message text is the
/// discriminator, as it is for the REST 403 body. Returns the `errors[]`
/// messages joined for the [`Error::RateLimited`] payload when any of them
/// names the rate limit; `None` for every other GraphQL error (schema
/// rejections, unresolvable repositories, ...), which stay [`Error::Api`].
fn graphql_rate_limit_message(messages: &[&str]) -> Option<String> {
    messages
        .iter()
        .any(|m| m.to_ascii_lowercase().contains("rate limit"))
        .then(|| messages.join("; "))
}

impl From<octocrab::Error> for Error {
    fn from(err: octocrab::Error) -> Self {
        // octocrab's error enum is large and version-sensitive; categorize on
        // the `GitHub` variant's HTTP status and the `Graphql` variant's
        // error messages where present, otherwise fall back to a generic API
        // error. (Status-precise mapping can be refined when the wire layer
        // needs it.)
        match &err {
            octocrab::Error::GitHub { source, .. } => classify_github_status(
                source.status_code.as_u16(),
                github_error_message(&source.message, source.errors.as_deref()),
            ),
            octocrab::Error::Graphql { source, .. } => {
                let messages: Vec<&str> = source.0.iter().map(|e| e.message.as_str()).collect();
                graphql_rate_limit_message(&messages)
                    .map_or_else(|| Error::Api(err.to_string()), Error::RateLimited)
            }
            _ => Error::Api(err.to_string()),
        }
    }
}

impl From<serde_json::Error> for Error {
    fn from(err: serde_json::Error) -> Self {
        Error::Decode(err.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_403_rate_limit_messages_as_rate_limited() {
        // Primary quota exhaustion (the monorepo#2961 log shape) and
        // secondary limits both answer 403 with "rate limit" in the body.
        for msg in [
            "API rate limit exceeded for user ID 526899.",
            "You have exceeded a secondary rate limit. Please wait a few minutes.",
        ] {
            let err = classify_github_status(403, msg.to_string());
            assert!(matches!(err, Error::RateLimited(m) if m == msg), "{msg}");
        }
    }

    #[test]
    fn classifies_plain_403_and_401_as_auth() {
        let err = classify_github_status(403, "Resource not accessible by integration".into());
        assert!(matches!(err, Error::Auth(_)));
        let err = classify_github_status(401, "Bad credentials".into());
        assert!(matches!(err, Error::Auth(_)));
    }

    #[test]
    fn classifies_429_as_rate_limited() {
        let err = classify_github_status(429, "too many requests".into());
        assert!(matches!(err, Error::RateLimited(_)));
    }

    #[test]
    fn classifies_graphql_rate_limit_messages_as_rate_limited() {
        // GitHub's GraphQL quota exhaustion wording (a `RATE_LIMIT` error on
        // an HTTP 200 envelope) in both documented forms.
        for msg in [
            "API rate limit already exceeded",
            "API rate limit exceeded for user ID 526899.",
        ] {
            assert_eq!(
                graphql_rate_limit_message(&[msg]).as_deref(),
                Some(msg),
                "{msg}"
            );
        }
        // Any rate-limit message among several marks the whole envelope.
        assert_eq!(
            graphql_rate_limit_message(&[
                "Could not resolve to a Repository",
                "API rate limit already exceeded",
            ])
            .as_deref(),
            Some("Could not resolve to a Repository; API rate limit already exceeded")
        );
    }

    #[test]
    fn non_rate_limit_graphql_errors_stay_api_errors() {
        for msgs in [
            &["Could not resolve to a Repository"][..],
            &["Field 'isInMergeQueue' doesn't exist on type 'PullRequest'"][..],
            &[][..],
        ] {
            assert_eq!(graphql_rate_limit_message(msgs), None, "{msgs:?}");
        }
    }

    #[test]
    fn folds_error_details_into_the_message() {
        assert_eq!(github_error_message("Not Found", None), "Not Found");
        assert_eq!(
            github_error_message("Validation Failed", Some(&[])),
            "Validation Failed"
        );
        let errors = [
            serde_json::json!({ "message": "first detail", "code": "invalid" }),
            serde_json::json!({ "code": "missing_field" }),
            serde_json::json!({ "message": "" }),
            serde_json::json!({ "message": "second detail" }),
        ];
        assert_eq!(
            github_error_message("Validation Failed", Some(&errors)),
            "Validation Failed: first detail; second detail"
        );
    }
}
