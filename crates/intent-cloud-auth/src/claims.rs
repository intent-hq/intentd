//! Access-token claims.

use serde::{Deserialize, Serialize};

/// The issuer every cloud access token carries.
pub const ISSUER: &str = "https://accounts.intentapp.dev";

/// A user's role on one tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TenantRole {
    /// Administers the tenant (maps to the server's owner rights).
    Admin,
    /// An ordinary member.
    Member,
}

/// The claims of a cloud access token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccessClaims {
    /// Issuer, [`ISSUER`].
    pub iss: String,
    /// Audience: `tenant:<tenant id>`, see [`audience_for`].
    pub aud: String,
    /// The user id.
    pub sub: String,
    /// The tenant id (the same tenant as `aud`).
    pub tid: String,
    /// The user's role on the tenant.
    pub role: TenantRole,
    /// The session id: the refresh-token family the token was minted under.
    pub sid: String,
    /// The tenant membership generation the role was read at.
    #[serde(rename = "gen")]
    pub generation: i64,
    /// Issued at, seconds since the Unix epoch.
    pub iat: i64,
    /// Not before, seconds since the Unix epoch.
    pub nbf: i64,
    /// Expiry, seconds since the Unix epoch.
    pub exp: i64,
    /// A unique token id, for logs.
    pub jti: String,
    /// Display name, for display only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Avatar URL, for display only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar: Option<String>,
}

/// The audience of an account access token: the account API itself.
/// It never names a tenant, so no router or server accepts one.
pub const ACCOUNTS_AUDIENCE: &str = "accounts";

/// The claims of an account access token: a short-lived bearer for the
/// account API's own endpoints, so the refresh token only ever goes to the
/// refresh endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountClaims {
    /// Always [`ISSUER`].
    pub iss: String,
    /// Always [`ACCOUNTS_AUDIENCE`].
    pub aud: String,
    /// The user id.
    pub sub: String,
    /// The session (refresh-token family).
    pub sid: String,
    /// Issued at (Unix seconds).
    pub iat: i64,
    /// Not before (Unix seconds).
    pub nbf: i64,
    /// Expires at (Unix seconds).
    pub exp: i64,
    /// Unique token id.
    pub jti: String,
}

/// The audience of tokens for `tenant_id`.
#[must_use]
pub fn audience_for(tenant_id: &str) -> String {
    format!("tenant:{tenant_id}")
}

/// The tenant id an audience names, if it names one.
#[must_use]
pub fn tenant_from_audience(aud: &str) -> Option<&str> {
    aud.strip_prefix("tenant:").filter(|id| !id.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audience_round_trips() {
        assert_eq!(audience_for("tabc"), "tenant:tabc");
        assert_eq!(tenant_from_audience("tenant:tabc"), Some("tabc"));
        assert_eq!(tenant_from_audience("tenant:"), None);
        assert_eq!(tenant_from_audience("tabc"), None);
    }

    #[test]
    fn generation_is_serialized_as_gen() {
        let claims = AccessClaims {
            iss: ISSUER.into(),
            aud: audience_for("t1"),
            sub: "u".into(),
            tid: "t1".into(),
            role: TenantRole::Admin,
            sid: "s".into(),
            generation: 3,
            iat: 1,
            nbf: 1,
            exp: 2,
            jti: "j".into(),
            name: None,
            avatar: None,
        };
        let json = serde_json::to_value(&claims).unwrap();
        assert_eq!(json["gen"], 3);
        assert_eq!(json["role"], "admin");
        assert!(json.get("name").is_none());
    }
}
