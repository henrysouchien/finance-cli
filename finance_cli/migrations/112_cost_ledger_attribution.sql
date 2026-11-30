-- Implemented in finance_cli.cost_tracking.apply_migration_112 (called from
-- finance_cli.db) so each ADD COLUMN is skipped when already present and the
-- cost_ledger _sync_changelog triggers (061) are regenerated from the live
-- schema to carry the new columns.
-- Strictly cost_ledger attribution columns; no other tables are created here.
-- cost_known = 0 marks unpriced usage (cost_usd6 stays 0 but is NOT "free").

ALTER TABLE cost_ledger ADD COLUMN role TEXT;
ALTER TABLE cost_ledger ADD COLUMN job_id TEXT;
ALTER TABLE cost_ledger ADD COLUMN route TEXT;
ALTER TABLE cost_ledger ADD COLUMN credential_ref_hash TEXT;
ALTER TABLE cost_ledger ADD COLUMN unit_kind TEXT;
ALTER TABLE cost_ledger ADD COLUMN unit_id TEXT;
ALTER TABLE cost_ledger ADD COLUMN cost_known INTEGER NOT NULL DEFAULT 1;

CREATE INDEX IF NOT EXISTS idx_cost_ledger_role_job ON cost_ledger(role, job_id);
