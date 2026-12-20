-- Revocations, and the outbox that carries them to NATS.
--
-- A revocation ends every tenant connection whose token it matches: each
-- of `user_id`, `tenant_id` and `session_id` that is set must equal the
-- token's (`sub`, `tid`, `sid`), and the token's `iat` must be before
-- `not_before`. A token minted at or after `not_before` still works (for
-- example, after a role change). Routers and servers hold the last 25 h
-- and catch up from `id`, which only grows.
CREATE TABLE revocation (
    id         bigserial PRIMARY KEY,
    user_id    text,
    tenant_id  text,
    session_id text,
    not_before timestamptz NOT NULL,
    reason     text NOT NULL,
    created_at timestamptz NOT NULL,
    CHECK (user_id IS NOT NULL OR tenant_id IS NOT NULL OR session_id IS NOT NULL)
);
CREATE INDEX revocation_created ON revocation (created_at);

-- Events still to publish, written in the transaction that caused them and
-- published in `id` order by one publisher at a time.
CREATE TABLE outbox (
    id           bigserial PRIMARY KEY,
    subject      text NOT NULL,
    payload      jsonb NOT NULL,
    created_at   timestamptz NOT NULL,
    published_at timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
