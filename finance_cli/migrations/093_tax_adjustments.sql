-- Special migration handled in finance_cli.db (_apply_tax_adjustments_migration).
-- Installs the replicated manual filing-adjustment store and sync triggers.
-- Ruling-derived adjustments are read directly from rulings, never copied here.
-- As in tax_payments, a live row has supersedes_id IS NULL; an old row points
-- at its replacement. Rows are never deleted by the adjustment lifecycle.

CREATE TABLE IF NOT EXISTS tax_adjustments (
    id TEXT PRIMARY KEY,
    tax_year INTEGER NOT NULL,
    form TEXT NOT NULL,
    line TEXT NOT NULL,
    amount_cents INTEGER NOT NULL CHECK (typeof(amount_cents) = 'integer'),
    kind TEXT NOT NULL CHECK (kind IN ('home_office', 'reclass', 'attested_item', 'platform_tieout', 'manual')),
    reason TEXT NOT NULL,
    fact_key TEXT,
    evidence_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(evidence_json)),
    status TEXT NOT NULL DEFAULT 'proposed' CHECK (status IN ('proposed', 'approved', 'rejected')),
    proposed_by TEXT NOT NULL DEFAULT 'agent',
    approved_by TEXT,
    approved_at TEXT,
    supersedes_id TEXT REFERENCES tax_adjustments(id),
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    CHECK (status != 'approved' OR (length(trim(approved_by)) > 0 AND approved_at IS NOT NULL AND approved_by IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS idx_tax_adjustments_year_live
    ON tax_adjustments(tax_year, status)
    WHERE supersedes_id IS NULL;

CREATE INDEX IF NOT EXISTS idx_tax_adjustments_supersedes
    ON tax_adjustments(supersedes_id);
