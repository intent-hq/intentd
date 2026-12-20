-- Orgs, tenants and who may open which tenant.
--
-- A user's role on a tenant: `admin` when they are an org `owner` or
-- `admin` of the tenant's org; otherwise their `tenant_member` role;
-- otherwise none. A `tenant_member` row needs an `org_member` row of the
-- same org (removing someone from the org removes their tenant rows).

CREATE TABLE org (
    id         text PRIMARY KEY,
    name       text NOT NULL,
    created_by text NOT NULL REFERENCES account_user (id),
    status     text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'deleted')),
    created_at timestamptz NOT NULL
);

CREATE TABLE org_member (
    org_id   text NOT NULL REFERENCES org (id),
    user_id  text NOT NULL REFERENCES account_user (id),
    role     text NOT NULL CHECK (role IN ('owner', 'admin', 'member')),
    added_at timestamptz NOT NULL,
    PRIMARY KEY (org_id, user_id)
);
CREATE INDEX org_member_user ON org_member (user_id);

-- `id` is the tenant's DNS label: `t` and 12 lowercase base32 characters
-- (60 random bits), never derived from a name. `member_generation` counts
-- changes to who may open the tenant and with which role; access tokens
-- carry the value they were minted at (`gen`).
CREATE TABLE tenant (
    id                text PRIMARY KEY CHECK (id ~ '^t[a-z2-7]{12}$'),
    org_id            text NOT NULL REFERENCES org (id),
    name              text NOT NULL,
    status            text NOT NULL CHECK (status IN ('provisioning', 'active', 'suspended', 'deleted')),
    member_generation bigint NOT NULL DEFAULT 0,
    created_at        timestamptz NOT NULL,
    provisioned_at    timestamptz
);
CREATE INDEX tenant_org ON tenant (org_id);

CREATE TABLE tenant_member (
    tenant_id  text NOT NULL REFERENCES tenant (id),
    user_id    text NOT NULL REFERENCES account_user (id),
    role       text NOT NULL CHECK (role IN ('admin', 'member')),
    -- The tenant's member_generation when this row was last written.
    generation bigint NOT NULL,
    added_at   timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, user_id)
);
CREATE INDEX tenant_member_user ON tenant_member (user_id);
