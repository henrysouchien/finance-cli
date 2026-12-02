-- Applied by db with sync triggers. A receipt (or invoice) linked to the transaction it supports.
-- The file itself is an agent_artifacts entry; this row is the link, written by `txn evidence add`.
CREATE TABLE IF NOT EXISTS transaction_evidence (
    id TEXT PRIMARY KEY,
    transaction_id TEXT NOT NULL REFERENCES transactions(id) ON DELETE CASCADE,
    artifact_id TEXT NOT NULL REFERENCES agent_artifacts(id),
    kind TEXT NOT NULL DEFAULT 'receipt' CHECK (kind IN ('receipt', 'invoice', 'other')),
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (transaction_id, artifact_id)
);
CREATE INDEX IF NOT EXISTS idx_transaction_evidence_artifact ON transaction_evidence(artifact_id);

-- A linked artifact keeps its index entry, as for tax documents and source evidence (migration 110).
CREATE TRIGGER IF NOT EXISTS transaction_evidence_restrict_artifact_delete
BEFORE DELETE ON agent_artifacts
FOR EACH ROW
WHEN EXISTS (SELECT 1 FROM transaction_evidence WHERE artifact_id = OLD.id)
BEGIN
    SELECT RAISE(ABORT, 'artifact_referenced');
END;
