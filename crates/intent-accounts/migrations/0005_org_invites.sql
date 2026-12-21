-- Org invites: a one-time code that adds whoever presents it to an org
-- with a role and, for an org `member`, to some of the org's tenants.
--
-- The code is shown once, when the invite is made; only its SHA-256 is
-- kept. An invite is pending while it is neither accepted nor revoked and
-- `expires_at` is in the future. Ownership is never granted by a code
-- (an owner promotes a member after they join), and org admins need no
-- tenant rows (they administer every tenant of the org).

CREATE TABLE org_invite (
    id          text PRIMARY KEY,
    org_id      text NOT NULL REFERENCES org (id),
    code_hash   bytea NOT NULL UNIQUE,
    role        text NOT NULL CHECK (role IN ('admin', 'member')),
    created_by  text NOT NULL REFERENCES account_user (id),
    created_at  timestamptz NOT NULL,
    expires_at  timestamptz NOT NULL,
    accepted_by text REFERENCES account_user (id),
    accepted_at timestamptz,
    revoked_at  timestamptz,
    CHECK ((accepted_by IS NULL) = (accepted_at IS NULL)),
    CHECK (accepted_by IS NULL OR revoked_at IS NULL)
);
CREATE INDEX org_invite_org ON org_invite (org_id, created_at);

-- The tenants an org-member invite opens, each with its tenant role.
CREATE TABLE org_invite_tenant (
    invite_id text NOT NULL REFERENCES org_invite (id) ON DELETE CASCADE,
    tenant_id text NOT NULL REFERENCES tenant (id),
    role      text NOT NULL CHECK (role IN ('admin', 'member')),
    PRIMARY KEY (invite_id, tenant_id)
);
