-- Special migration handled in finance_cli.db (_apply_rulings_migration).
-- Executes this script (idempotent: IF NOT EXISTS throughout), then installs
-- the _sync_changelog triggers for the replicated rulings tables.

CREATE TABLE IF NOT EXISTS rulings (
    id TEXT PRIMARY KEY,
    label TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'proposed' CHECK (status IN ('proposed','active','retired')),
    match_scope TEXT NOT NULL CHECK (match_scope IN ('vendor','account','category','txn_ids')),
    match_spec TEXT NOT NULL,
    category_id TEXT REFERENCES categories(id) ON DELETE SET NULL,
    personal_category_id TEXT REFERENCES categories(id) ON DELETE SET NULL,
    use_type TEXT CHECK (use_type IS NULL OR use_type IN ('Business','Personal')),
    business_pct_bp INTEGER CHECK (business_pct_bp IS NULL OR (business_pct_bp >= 0 AND business_pct_bp <= 10000)),
    treatment TEXT NOT NULL DEFAULT 'ledger' CHECK (treatment IN ('ledger','filing_adjustment')),
    schedule_c_line TEXT,
    effective_from TEXT,
    effective_to TEXT,
    source TEXT NOT NULL CHECK (source IN ('user','agent','migrated_yaml')),
    evidence TEXT,
    intake_fact_key TEXT,
    priority INTEGER NOT NULL DEFAULT 0,
    created_batch TEXT,
    confirmed_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS ruling_applications (
    id TEXT PRIMARY KEY,
    ruling_id TEXT NOT NULL REFERENCES rulings(id) ON DELETE CASCADE,
    txn_id TEXT NOT NULL REFERENCES transactions(id) ON DELETE CASCADE,
    batch_id TEXT,
    action TEXT NOT NULL CHECK (action IN ('set_use_type','set_category','split')),
    split_group_id TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(ruling_id, txn_id)
);

CREATE INDEX IF NOT EXISTS idx_rulings_status_treatment
    ON rulings(status, treatment);
CREATE INDEX IF NOT EXISTS idx_rulings_match_scope
    ON rulings(match_scope);
CREATE INDEX IF NOT EXISTS idx_ruling_applications_ruling
    ON ruling_applications(ruling_id);
CREATE INDEX IF NOT EXISTS idx_ruling_applications_txn
    ON ruling_applications(txn_id);

CREATE TRIGGER IF NOT EXISTS rulings_touch_updated_at
AFTER UPDATE ON rulings
FOR EACH ROW
BEGIN
    UPDATE rulings
       SET updated_at = datetime('now')
     WHERE id = NEW.id;
END;
