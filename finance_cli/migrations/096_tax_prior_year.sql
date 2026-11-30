-- Special migration handled in finance_cli.db (_apply_tax_prior_year_migration).
-- Live rows have supersedes_id IS NULL; historical rows point to their replacement.
CREATE TABLE IF NOT EXISTS tax_prior_returns (
    id TEXT PRIMARY KEY,
    tax_year INTEGER NOT NULL,
    form_set_json TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(form_set_json)),
    filing_status TEXT NOT NULL CHECK (filing_status IN ('single','mfj','mfs','hoh','qss')),
    agi_cents INTEGER NOT NULL CHECK (typeof(agi_cents) = 'integer'),
    total_income_cents INTEGER CHECK (total_income_cents IS NULL OR typeof(total_income_cents) = 'integer'),
    total_tax_cents INTEGER CHECK (total_tax_cents IS NULL OR typeof(total_tax_cents) = 'integer'),
    schedule_c_net_cents INTEGER CHECK (schedule_c_net_cents IS NULL OR typeof(schedule_c_net_cents) = 'integer'),
    standard_or_itemized TEXT CHECK (standard_or_itemized IN ('standard','itemized')),
    source_pdf_sha256 TEXT NOT NULL CHECK (length(source_pdf_sha256) = 64 AND source_pdf_sha256 NOT GLOB '*[^0-9a-f]*'),
    extraction_json TEXT NOT NULL CHECK (json_valid(extraction_json)),
    income_documents_json TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(income_documents_json)),
    sensitive INTEGER NOT NULL DEFAULT 1 CHECK (sensitive = 1),
    confirmed_by_user INTEGER NOT NULL DEFAULT 0 CHECK (confirmed_by_user IN (0,1)),
    supersedes_id TEXT REFERENCES tax_prior_returns(id),
    imported_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_tax_prior_returns_year_live
    ON tax_prior_returns(tax_year) WHERE supersedes_id IS NULL;

CREATE TABLE IF NOT EXISTS carryforwards (
    id TEXT PRIMARY KEY,
    from_tax_year INTEGER NOT NULL,
    to_tax_year INTEGER NOT NULL CHECK (to_tax_year > from_tax_year),
    item TEXT NOT NULL CHECK (item IN ('capital_loss_st','capital_loss_lt','qbi_loss','home_office_8829','nol_federal','nol_state','foreign_tax_credit','form_4952','passive_loss','charitable','amt_credit','other')),
    jurisdiction TEXT NOT NULL,
    amount_cents INTEGER NOT NULL CHECK (typeof(amount_cents) = 'integer' AND amount_cents >= 0),
    evidence_class TEXT NOT NULL CHECK (evidence_class IN ('SRC','LOCK','DER','INF','OPEN')),
    derivation_json TEXT CHECK (derivation_json IS NULL OR json_valid(derivation_json)),
    source_pdf_sha256 TEXT NOT NULL CHECK (length(source_pdf_sha256) = 64 AND source_pdf_sha256 NOT GLOB '*[^0-9a-f]*'),
    page_cite TEXT NOT NULL CHECK (length(trim(page_cite)) > 0),
    confirmed INTEGER NOT NULL DEFAULT 0 CHECK (confirmed IN (0,1)),
    notes TEXT,
    supersedes_id TEXT REFERENCES carryforwards(id),
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    CHECK (item NOT IN ('nol_federal','nol_state') OR (evidence_class = 'INF' AND derivation_json IS NOT NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_carryforwards_item_live
    ON carryforwards(item, jurisdiction, from_tax_year) WHERE supersedes_id IS NULL;
CREATE INDEX IF NOT EXISTS idx_carryforwards_to_year_live
    ON carryforwards(to_tax_year) WHERE supersedes_id IS NULL;
