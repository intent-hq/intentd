-- Access-token signing keys. The private key is a PKCS#8 document sealed
-- with XChaCha20-Poly1305 under the account API keyring key `key_id`; the
-- associated data binds `kid`. One `active` key signs; a `next` key is
-- published before it signs; `retired` keys stay published for a while
-- after (see intent_accounts::keys). The public key is not stored: it is
-- derived from the opened private key, so no database write alone can
-- publish a key.
CREATE TABLE signing_key (
    kid          text PRIMARY KEY,
    alg          text NOT NULL DEFAULT 'ES256' CHECK (alg = 'ES256'),
    key_id       text NOT NULL,
    nonce        bytea NOT NULL,
    ciphertext   bytea NOT NULL,
    state        text NOT NULL CHECK (state IN ('next', 'active', 'retired')),
    created_at   timestamptz NOT NULL,
    activated_at timestamptz,
    retired_at   timestamptz,
    CHECK ((state = 'retired') = (retired_at IS NOT NULL))
);
-- At most one key in each of `next` and `active`.
CREATE UNIQUE INDEX signing_key_one_active ON signing_key (state) WHERE state IN ('next', 'active');
