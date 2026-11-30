-- Applied and repaired by db to install the byte index and reference integrity.
-- Portable byte index: financial documents hold SHA-256 references, not copies.
CREATE TABLE IF NOT EXISTS agent_artifacts (
    id TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL CHECK (length(sha256) = 64 AND sha256 NOT GLOB '*[^0-9a-f]*'),
    rel_path TEXT NOT NULL,
    name TEXT NOT NULL,
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    magic TEXT NOT NULL,
    producer TEXT NOT NULL DEFAULT 'agent',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (sha256, name)
);
CREATE INDEX IF NOT EXISTS idx_agent_artifacts_sha256 ON agent_artifacts(sha256);
CREATE INDEX IF NOT EXISTS idx_agent_artifacts_path ON agent_artifacts(rel_path);

-- Enforce references for every deletion path, including ledger undo and raw SQL.
CREATE TRIGGER IF NOT EXISTS agent_artifacts_restrict_referenced_delete
BEFORE DELETE ON agent_artifacts
FOR EACH ROW
WHEN EXISTS (SELECT 1 FROM tax_documents WHERE file_sha256 = OLD.sha256)
  OR EXISTS (SELECT 1 FROM tax_source_evidence WHERE artifact_sha256 = OLD.sha256)
BEGIN
    SELECT RAISE(ABORT, 'artifact_referenced');
END;
