-- Special migration handled in finance_cli.db (_apply_tax_sources_migration).
-- Executes this script (idempotent: IF NOT EXISTS throughout), then installs the
-- _sync_changelog triggers for the replicated tax source tables.
--
-- tax_sources: per-year inventory of institutions/accounts that must be covered.
-- tax_source_accounts: links a source to ledger accounts (one institution, many accounts).
-- tax_source_evidence: append-only evidence rows; the live row for
--   (source_id, COALESCE(account_id, ''), evidence_kind, period) has supersedes_id IS NULL and
--   a superseded (history) row points at the row that replaced it. "unknown" is never stored:
--   an expected cell without a live evidence row is unknown (derived).
-- tax_source_candidates: derived "forgotten institution" candidates keyed by fingerprint.
--
-- access_mode values are the single cross-plan enum in finance_cli.tax_constants.ACCESS_MODES.

CREATE TABLE IF NOT EXISTS tax_sources (
    id TEXT PRIMARY KEY,
    tax_year INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN (
        'bank', 'card', 'brokerage', 'wallet', 'payment_processor', 'platform',
        'store_card', 'crypto', 'payroll', 'government', 'other'
    )),
    institution_name TEXT NOT NULL,
    profile_label TEXT NOT NULL DEFAULT '',
    role TEXT NOT NULL DEFAULT 'unknown' CHECK (role IN ('business', 'personal', 'mixed', 'unknown')),
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'closed', 'not_applicable', 'suspected')),
    opened_on TEXT,
    closed_on TEXT,
    expected_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(expected_json)),
    access_mode TEXT CHECK (
        access_mode IS NULL
        OR access_mode IN ('managed', 'relay', 'phone_mirror', 'api', 'manual_upload', 'plaid_statements')
    ),
    discovered_via TEXT NOT NULL DEFAULT 'user' CHECK (
        discovered_via IN ('user', 'plaid', 'ledger_heuristic', 'prior_year', 'intake')
    ),
    notes TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(tax_year, institution_name, profile_label)
);

CREATE INDEX IF NOT EXISTS idx_tax_sources_year_status
    ON tax_sources(tax_year, status);

CREATE TABLE IF NOT EXISTS tax_source_accounts (
    id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL REFERENCES tax_sources(id) ON DELETE CASCADE,
    account_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(source_id, account_id)
);

CREATE INDEX IF NOT EXISTS idx_tax_source_accounts_account
    ON tax_source_accounts(account_id);

CREATE TABLE IF NOT EXISTS tax_source_evidence (
    id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL REFERENCES tax_sources(id) ON DELETE CASCADE,
    account_id TEXT REFERENCES accounts(id) ON DELETE SET NULL,
    evidence_kind TEXT NOT NULL CHECK (evidence_kind IN (
        'statement_month', 'tax_form', 'activity_export', 'attestation'
    )),
    period TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('requested', 'acquired', 'reconciled', 'attested', 'blocked')),
    reconcile_method TEXT CHECK (
        reconcile_method IS NULL
        OR reconcile_method IN ('balance_roll', 'csv_total', 'processor_tieout', 'form_crossfoot', 'zero_activity')
    ),
    detail_json TEXT CHECK (detail_json IS NULL OR json_valid(detail_json)),
    artifact_sha256 TEXT,
    artifact_relpath TEXT,
    blocked_reason TEXT CHECK (
        blocked_reason IS NULL
        OR blocked_reason IN ('auth_failed', 'lockout', 'site_down', 'app_only', 'not_available', 'user_unreachable')
    ),
    attestation_text TEXT,
    actor TEXT NOT NULL DEFAULT 'agent',
    reason TEXT,
    supersedes_id TEXT REFERENCES tax_source_evidence(id),
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_tax_source_evidence_cell
    ON tax_source_evidence(source_id, evidence_kind, period);

CREATE INDEX IF NOT EXISTS idx_tax_source_evidence_live
    ON tax_source_evidence(source_id, period)
    WHERE supersedes_id IS NULL;

CREATE INDEX IF NOT EXISTS idx_tax_source_evidence_supersedes
    ON tax_source_evidence(supersedes_id);

CREATE TABLE IF NOT EXISTS tax_source_candidates (
    id TEXT PRIMARY KEY,
    tax_year INTEGER NOT NULL,
    fingerprint TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL,
    institution_hint TEXT NOT NULL,
    evidence_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(evidence_json)),
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'added', 'dismissed')),
    dismissed_reason TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_tax_source_candidates_year_status
    ON tax_source_candidates(tax_year, status);

CREATE TRIGGER IF NOT EXISTS tax_sources_touch_updated_at
AFTER UPDATE ON tax_sources
FOR EACH ROW
BEGIN
    UPDATE tax_sources
       SET updated_at = datetime('now')
     WHERE id = NEW.id;
END;

CREATE TRIGGER IF NOT EXISTS tax_source_candidates_touch_updated_at
AFTER UPDATE ON tax_source_candidates
FOR EACH ROW
BEGIN
    UPDATE tax_source_candidates
       SET updated_at = datetime('now')
     WHERE id = NEW.id;
END;
