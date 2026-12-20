-- A host member's role, as the Intent cloud account API sets it (monorepo
-- cloud accounts design §6.3). `admin` makes the member a host
-- administrator beside the primary principal (`HostRole::Owner`). Members
-- added by an invite stay `member`; the desktop daemon never writes `admin`,
-- so the column only keeps the store contract one shape on both backends.
ALTER TABLE host_member ADD COLUMN role TEXT NOT NULL DEFAULT 'member'
  CHECK (role IN ('member', 'admin'));

-- A role change advances the member's repository authority revision, so a
-- repository admission cached under the old role cannot continue.
CREATE TRIGGER repository_authority_host_member_role_au AFTER UPDATE OF role ON host_member
WHEN NEW.role IS NOT OLD.role
BEGIN
  SELECT RAISE(ABORT, 'repository authority revision exhausted')
  FROM repository_authority_revision WHERE kind = 'host_member' AND subject_id = NEW.principal_id AND member_id = ''
    AND (typeof(revision) <> 'integer' OR revision <= 0 OR revision = 9223372036854775807);
  UPDATE repository_authority_revision SET revision = revision + 1
  WHERE kind = 'host_member' AND subject_id = NEW.principal_id AND member_id = '';
  INSERT INTO repository_authority_revision (kind, subject_id, member_id, revision)
  SELECT 'host_member', NEW.principal_id, '', 1
  WHERE NOT EXISTS (SELECT 1 FROM repository_authority_revision WHERE kind = 'host_member' AND subject_id = NEW.principal_id AND member_id = '');
END;
