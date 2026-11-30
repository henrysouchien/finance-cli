-- Special migration handled in finance_cli.db (_apply_tax_documents_migration).
-- Executes this script (idempotent: IF NOT EXISTS throughout), then installs the
-- _sync_changelog triggers for the replicated tax document tables.
--
-- tax_documents: one row per version of a typed tax document. A corrected form
--   is a new row with corrected=1 and supersedes_id pointing at the prior
--   version (the old row becomes 'superseded'), never an UPDATE of the original.
--   Only last-4 TIN/account identifiers are stored, never a full TIN/SSN.
--   file_sha256 is NULL only for status='attested_none'; when present it is a
--   reference that must resolve to agent_artifacts (migration 110).
-- tax_document_boxes: printed box values for a document, each with its page
--   and citation-verification state.
-- tax_document_lines: per-line detail (e.g. 1099-B lots) for a document.

CREATE TABLE IF NOT EXISTS tax_documents (
    id TEXT PRIMARY KEY,
    tax_year INTEGER NOT NULL,
    source_id TEXT REFERENCES tax_sources(id) ON DELETE SET NULL,
    account_id TEXT REFERENCES accounts(id) ON DELETE SET NULL,
    doc_type TEXT NOT NULL CHECK (doc_type IN (
        '1099-B', '1099-DIV', '1099-INT', '1099-OID', '1099-MISC', '1099-NEC',
        '1099-K', '1099-R', '1099-SA', '1099-G', '1098', '1098-E', '1098-T',
        '5498', '5498-SA', 'W-2', 'K-1', '8949-worksheet', '1256-worksheet',
        'fx-worksheet', 'composite', 'other'
    )),
    issuer_key TEXT NOT NULL,
    issuer_name TEXT,
    payer_tin_last4 TEXT,
    recipient_account_last4 TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    corrected INTEGER NOT NULL DEFAULT 0 CHECK (corrected IN (0, 1)),
    supersedes_id TEXT REFERENCES tax_documents(id),
    status TEXT NOT NULL CHECK (status IN (
        'draft', 'verified', 'needs_review', 'superseded', 'rejected', 'attested_none'
    )),
    extraction_method TEXT CHECK (
        extraction_method IN ('recipe', 'agent', 'manual', 'attestation')
    ),
    extracted_by TEXT,
    recipe_id TEXT,
    file_sha256 TEXT,
    file_relpath TEXT,
    page_count INTEGER,
    content_text_sha256 TEXT,
    checks_json TEXT NOT NULL DEFAULT '[]',
    attested_by TEXT,
    attested_at TEXT,
    note TEXT,
    fetched_at TEXT,
    last_checked_at TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    CHECK (status = 'attested_none' OR file_sha256 IS NOT NULL)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_taxdoc_identity
    ON tax_documents(tax_year, issuer_key, doc_type, IFNULL(recipient_account_last4, ''), version);

CREATE TABLE IF NOT EXISTS tax_document_boxes (
    id TEXT PRIMARY KEY,
    document_id TEXT NOT NULL REFERENCES tax_documents(id) ON DELETE CASCADE,
    box_code TEXT NOT NULL,
    label TEXT,
    value_cents INTEGER,
    value_text TEXT,
    page INTEGER NOT NULL,
    cite_text TEXT,
    verified_by TEXT CHECK (
        verified_by IN ('text_layer', 'visual', 'recipe', 'unverified')
    ) NOT NULL DEFAULT 'unverified',
    UNIQUE(document_id, box_code, page)
);

CREATE TABLE IF NOT EXISTS tax_document_lines (
    id TEXT PRIMARY KEY,
    document_id TEXT NOT NULL REFERENCES tax_documents(id) ON DELETE CASCADE,
    line_no INTEGER NOT NULL,
    category TEXT,
    description TEXT,
    date_acquired TEXT,
    date_sold TEXT,
    proceeds_cents INTEGER,
    basis_cents INTEGER,
    adj_code TEXT,
    adj_cents INTEGER,
    gain_loss_cents INTEGER,
    term TEXT,
    page INTEGER,
    UNIQUE(document_id, line_no)
);
