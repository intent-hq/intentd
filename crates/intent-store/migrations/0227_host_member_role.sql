-- A host member's role, as the Intent cloud account API sets it (monorepo
-- cloud accounts design §6.3). `admin` makes the member a host
-- administrator beside the primary principal (`HostRole::Owner`). Members
-- added by an invite stay `member`; the desktop daemon never writes `admin`,
-- so the column only keeps the store contract one shape on both backends.
ALTER TABLE host_member ADD COLUMN role TEXT NOT NULL DEFAULT 'member'
  CHECK (role IN ('member', 'admin'));
