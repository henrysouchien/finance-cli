-- Special migration handled in finance_cli.db (_apply_tax_filing_snapshots_migration).
-- Snapshots are append-only through the filing API; SQL updates/deletes remain
-- available for replication and database reset operations.

CREATE TABLE IF NOT EXISTS tax_filing_snapshots (
    id TEXT PRIMARY KEY,
    tax_year INTEGER NOT NULL,
    version INTEGER NOT NULL,
    ledger_fingerprint TEXT NOT NULL,
    profile_fingerprint TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    markdown TEXT NOT NULL,
    tables_used_json TEXT NOT NULL,
    blockers_json TEXT NOT NULL,
    frozen INTEGER NOT NULL DEFAULT 1 CHECK (frozen = 1),
    supersedes_id TEXT REFERENCES tax_filing_snapshots(id),
    note TEXT,
    blocker_override_reason TEXT,
    created_by TEXT NOT NULL DEFAULT 'user',
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    UNIQUE (tax_year, version)
);
