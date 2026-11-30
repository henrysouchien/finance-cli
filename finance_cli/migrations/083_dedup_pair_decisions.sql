-- Special migration handled in finance_cli.db (_apply_dedup_pair_decisions_migration).
-- Creates canonical ordered transaction-pair decisions, then installs sync triggers.

CREATE TABLE IF NOT EXISTS dedup_pair_decisions (
    id TEXT PRIMARY KEY,
    txn_a TEXT NOT NULL REFERENCES transactions(id) ON DELETE CASCADE,
    txn_b TEXT NOT NULL REFERENCES transactions(id) ON DELETE CASCADE,
    decision TEXT NOT NULL CHECK (decision IN ('duplicate','keep_both')),
    keeper_id TEXT REFERENCES transactions(id) ON DELETE SET NULL,
    reason TEXT NOT NULL,
    decided_by TEXT NOT NULL DEFAULT 'user' CHECK (decided_by IN ('user','agent','system')),
    batch_id TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(txn_a, txn_b),
    CHECK(txn_a < txn_b)
);
