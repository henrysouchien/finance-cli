-- Special migration handled in finance_cli.db (_apply_tax_closeouts_migration).
-- Executes this script (idempotent: IF NOT EXISTS throughout), then installs the
-- _sync_changelog triggers for the replicated tax_closeouts table.
-- Finalized closeout rows are immutable; subsequent filings create a new version
-- pointing to the prior finalized row via supersedes_id.

CREATE TABLE IF NOT EXISTS tax_closeouts (
    id TEXT PRIMARY KEY,
    tax_year INTEGER NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 1),
    status TEXT NOT NULL DEFAULT 'draft' CHECK (status IN ('draft', 'final')),
    manifest_sha256 TEXT NOT NULL CHECK (length(manifest_sha256) = 64 AND manifest_sha256 NOT GLOB '*[^0-9a-f]*'),
    manifest_json TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(manifest_json)),
    filings_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(filings_json)),
    checklist_json TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(checklist_json)),
    attachments_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(attachments_json)),
    supersedes_id TEXT REFERENCES tax_closeouts(id),
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    finalized_at TEXT,
    UNIQUE (tax_year, version)
);

CREATE INDEX IF NOT EXISTS idx_tax_closeouts_year_version
    ON tax_closeouts(tax_year, version DESC);

DROP TRIGGER IF EXISTS tax_closeouts_immutable_when_final;
CREATE TRIGGER tax_closeouts_immutable_when_final
BEFORE UPDATE ON tax_closeouts
FOR EACH ROW
WHEN OLD.status = 'final'
  AND NOT (
      NEW.id IS OLD.id
      AND NEW.status IS 'final'
      AND NEW.tax_year IS OLD.tax_year
      AND NEW.version IS OLD.version
      AND NEW.manifest_sha256 IS OLD.manifest_sha256
      AND NEW.manifest_json IS OLD.manifest_json
      AND NEW.filings_json IS OLD.filings_json
      AND NEW.checklist_json IS OLD.checklist_json
      AND NEW.attachments_json IS OLD.attachments_json
      AND NEW.supersedes_id IS OLD.supersedes_id
      AND NEW.created_at IS OLD.created_at
      AND NEW.finalized_at IS OLD.finalized_at
  )
BEGIN
    SELECT RAISE(ABORT, 'tax_closeout_finalized_immutable');
END;

DROP TRIGGER IF EXISTS tax_closeouts_no_delete_when_final;
CREATE TRIGGER tax_closeouts_no_delete_when_final
BEFORE DELETE ON tax_closeouts
FOR EACH ROW
WHEN OLD.status = 'final'
BEGIN
    SELECT RAISE(ABORT, 'tax_closeout_finalized_immutable');
END;
