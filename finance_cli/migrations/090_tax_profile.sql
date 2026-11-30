-- Special migration handled in finance_cli.db (_apply_tax_profile_migration).
-- Executes this script (idempotent: IF NOT EXISTS throughout), then installs the
-- _sync_changelog triggers for the replicated tax_profile table.
--
-- One row per tax fact per tax year. The live row for (tax_year, fact_key) has
-- supersedes_id IS NULL; a superseded (history) row has supersedes_id set to the
-- id of the row that replaced it. finance_cli.tax_profile.set_fact owns the
-- supersede sequence (mark old row non-live, insert new live row, point old at new).

CREATE TABLE IF NOT EXISTS tax_profile (
    id TEXT PRIMARY KEY,
    tax_year INTEGER NOT NULL,
    fact_key TEXT NOT NULL,
    value_json TEXT NOT NULL CHECK (json_valid(value_json)),
    status TEXT NOT NULL CHECK (status IN ('asserted', 'attested', 'derived', 'unknown', 'declined', 'needs_reconfirm')),
    source TEXT NOT NULL CHECK (source IN ('user', 'agent', 'prior_year', 'ledger', 'legacy_config', 'default')),
    evidence_json TEXT CHECK (evidence_json IS NULL OR json_valid(evidence_json)),
    supersedes_id TEXT REFERENCES tax_profile(id),
    asked_at TEXT,
    answered_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_tax_profile_live_year_key
    ON tax_profile(tax_year, fact_key)
    WHERE supersedes_id IS NULL;

CREATE INDEX IF NOT EXISTS idx_tax_profile_year_key
    ON tax_profile(tax_year, fact_key);

CREATE INDEX IF NOT EXISTS idx_tax_profile_supersedes
    ON tax_profile(supersedes_id);

CREATE TRIGGER IF NOT EXISTS tax_profile_touch_updated_at
AFTER UPDATE ON tax_profile
FOR EACH ROW
BEGIN
    UPDATE tax_profile
       SET updated_at = datetime('now')
     WHERE id = NEW.id;
END;
