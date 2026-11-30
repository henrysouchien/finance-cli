-- Special migration handled in finance_cli.db (_apply_tax_payments_migration).
-- Executes this script (idempotent: IF NOT EXISTS throughout), then installs the
-- _sync_changelog triggers for the replicated tax_payments table.
--
-- One row per tax payment fact. The live row has supersedes_id IS NULL; a
-- superseded (history) row has supersedes_id set to the id of the row that
-- replaced it. finance_cli.tax_payments owns the supersede sequence (insert new
-- live row, point old row at it); rows are never deleted.

CREATE TABLE IF NOT EXISTS tax_payments (
    id TEXT PRIMARY KEY,
    tax_year INTEGER NOT NULL,
    jurisdiction TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('extension', 'estimated', 'balance_due', 'notice', 'other')),
    period_label TEXT,
    amount_cents INTEGER NOT NULL CHECK (amount_cents > 0),
    paid_on TEXT NOT NULL,
    designated_year INTEGER,
    method TEXT,
    txn_id TEXT REFERENCES transactions(id) ON DELETE SET NULL,
    verification TEXT NOT NULL DEFAULT 'none' CHECK (verification IN ('none', 'ledger_txn', 'agency_record', 'user_attested')),
    designation_verified INTEGER NOT NULL DEFAULT 0 CHECK (designation_verified IN (0, 1)),
    evidence_relpath TEXT,
    evidence_sha256 TEXT,
    origin TEXT NOT NULL DEFAULT 'user' CHECK (origin IN ('user', 'agent', 'software_prefill', 'ledger_suggestion')),
    excluded INTEGER NOT NULL DEFAULT 0 CHECK (excluded IN (0, 1)),
    notes TEXT,
    supersedes_id TEXT REFERENCES tax_payments(id),
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_tax_payments_year_live
    ON tax_payments(tax_year, jurisdiction)
    WHERE supersedes_id IS NULL;

CREATE INDEX IF NOT EXISTS idx_tax_payments_txn
    ON tax_payments(txn_id);

CREATE TRIGGER IF NOT EXISTS tax_payments_touch_updated_at
AFTER UPDATE ON tax_payments
FOR EACH ROW
BEGIN
    UPDATE tax_payments
       SET updated_at = datetime('now')
     WHERE id = NEW.id;
END;
