-- The account database (`intent_accounts`): users, their sign-in
-- identities, sessions and pending sign-ins. Separate from every tenant
-- store; the router and servers never connect to it.

CREATE TABLE account_user (
    id            text PRIMARY KEY,
    display_name  text NOT NULL DEFAULT '',
    avatar_url    text,
    primary_email text,
    status        text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled')),
    created_at    timestamptz NOT NULL,
    disabled_at   timestamptz
);

-- One row per provider account. Keyed by the provider's stable subject
-- (GitHub numeric id, Google `sub`), never by email or login.
CREATE TABLE user_identity (
    provider       text NOT NULL CHECK (provider IN ('github', 'google')),
    subject        text NOT NULL,
    user_id        text NOT NULL REFERENCES account_user (id),
    email          text,
    email_verified boolean NOT NULL DEFAULT false,
    login          text,
    linked_at      timestamptz NOT NULL,
    PRIMARY KEY (provider, subject),
    -- At most one identity per provider per user.
    UNIQUE (user_id, provider)
);
CREATE INDEX user_identity_verified_email ON user_identity (lower(email)) WHERE email_verified;

-- One row per refresh token. A session (`family_id`, the token's `sid`)
-- is the chain of rows a refresh rotates through; only the newest row is
-- live. Presenting an older row's token is reuse and revokes the family.
CREATE TABLE session (
    id              text PRIMARY KEY,
    family_id       text NOT NULL,
    user_id         text NOT NULL REFERENCES account_user (id),
    refresh_hash    bytea NOT NULL UNIQUE,
    created_at      timestamptz NOT NULL,
    expires_at      timestamptz NOT NULL,
    idle_expires_at timestamptz NOT NULL,
    rotated_at      timestamptz,
    revoked_at      timestamptz,
    revoke_reason   text,
    device_name     text
);
CREATE INDEX session_family ON session (family_id);
CREATE INDEX session_user_live ON session (user_id) WHERE revoked_at IS NULL;

-- A sign-in or link in progress. `id` is the `state` sent to the provider;
-- the client's own `state` is echoed back to it. Once the provider returns,
-- the row holds the provider profile and the hash of the one-time code the
-- client exchanges with its PKCE verifier.
CREATE TABLE oauth_pending (
    id                text PRIMARY KEY,
    provider          text NOT NULL CHECK (provider IN ('github', 'google')),
    client_state      text NOT NULL,
    code_challenge    text NOT NULL,
    redirect_uri      text NOT NULL,
    provider_verifier text NOT NULL,
    link_user_id      text REFERENCES account_user (id),
    -- The session that started a link; the link dies with it.
    link_family_id    text,
    device_name       text,
    created_at        timestamptz NOT NULL,
    expires_at        timestamptz NOT NULL,
    callback_at       timestamptz,
    profile           jsonb,
    auth_code_hash    bytea UNIQUE,
    code_expires_at   timestamptz,
    consumed_at       timestamptz
);
CREATE INDEX oauth_pending_expires ON oauth_pending (expires_at);
