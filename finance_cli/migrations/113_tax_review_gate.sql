-- Special migration handled in finance_cli.db (_apply_tax_review_gate_migration).
-- Single review-gate and disposition store (04 W3 / C1) + human-gates/hostility
-- policy override table (04 W16 / C13).

CREATE TABLE IF NOT EXISTS tax_reviews (
    id TEXT PRIMARY KEY,
    year INTEGER NOT NULL,
    snapshot_id TEXT REFERENCES tax_filing_snapshots(id) ON DELETE SET NULL,
    snapshot_sha256 TEXT,
    entry_readback_sha256 TEXT,
    state TEXT NOT NULL DEFAULT 'DRAFT' CHECK (
        state IN (
            'DRAFT',
            'REVIEW_REQUESTED',
            'REVIEWED',
            'OPEN_ITEMS',
            'DISPOSITIONED',
            'GATE_PASSED',
            'HANDED_OFF',
            'SUBMITTED',
            'ACCEPTED',
            'REJECTED',
            'STALE'
        )
    ),
    verdict TEXT CHECK (verdict IS NULL OR verdict IN ('GO', 'GO_WITH_CONDITIONS', 'NO_GO')),
    author_run TEXT,
    author_provider TEXT,
    author_model TEXT,
    reviewer_run TEXT,
    reviewer_provider TEXT,
    reviewer_model TEXT,
    distinctness TEXT CHECK (
        distinctness IS NULL OR distinctness IN ('enforced', 'attested', 'waived', 'same_model')
    ),
    report_json TEXT CHECK (report_json IS NULL OR json_valid(report_json)),
    report_sha256 TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    submitted_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_tax_reviews_year_created
    ON tax_reviews(year, created_at DESC);

CREATE TABLE IF NOT EXISTS tax_review_items (
    id TEXT PRIMARY KEY,
    review_id TEXT REFERENCES tax_reviews(id) ON DELETE SET NULL,
    year INTEGER NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('advisor', 'orchestrator', 'user', 'reviewer')),
    kind TEXT NOT NULL CHECK (kind IN ('finding', 'advisor_blocker', 'user_question')),
    severity TEXT NOT NULL DEFAULT 'blocker' CHECK (severity IN ('blocker', 'major', 'minor', 'info')),
    check_id TEXT,
    summary TEXT NOT NULL,
    evidence_json TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(evidence_json)),
    status TEXT NOT NULL DEFAULT 'open' CHECK (
        status IN ('open', 'fixed', 'waived', 'deferred_post_filing', 'answered')
    ),
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_tax_review_items_year_status
    ON tax_review_items(year, status);

CREATE TABLE IF NOT EXISTS tax_review_dispositions (
    id TEXT PRIMARY KEY,
    item_id TEXT NOT NULL REFERENCES tax_review_items(id) ON DELETE RESTRICT,
    action TEXT NOT NULL CHECK (action IN ('fix', 'waive', 'defer_post_filing', 'answered')),
    by_actor TEXT NOT NULL DEFAULT 'agent' CHECK (by_actor IN ('agent', 'user')),
    user_ack TEXT,
    rationale TEXT NOT NULL,
    amendment_plan_json TEXT CHECK (amendment_plan_json IS NULL OR json_valid(amendment_plan_json)),
    evidence_ref TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_tax_review_dispositions_item
    ON tax_review_dispositions(item_id, created_at ASC);

DROP TRIGGER IF EXISTS tax_review_dispositions_append_only_update;
CREATE TRIGGER tax_review_dispositions_append_only_update
BEFORE UPDATE ON tax_review_dispositions
FOR EACH ROW
WHEN NOT (
    NEW.id IS OLD.id
    AND NEW.item_id IS OLD.item_id
    AND NEW.action IS OLD.action
    AND NEW.by_actor IS OLD.by_actor
    AND NEW.user_ack IS OLD.user_ack
    AND NEW.rationale IS OLD.rationale
    AND NEW.amendment_plan_json IS OLD.amendment_plan_json
    AND NEW.evidence_ref IS OLD.evidence_ref
    AND NEW.created_at IS OLD.created_at
)
BEGIN
    SELECT RAISE(ABORT, 'tax_review_dispositions_append_only');
END;

DROP TRIGGER IF EXISTS tax_review_dispositions_append_only_delete;
CREATE TRIGGER tax_review_dispositions_append_only_delete
BEFORE DELETE ON tax_review_dispositions
FOR EACH ROW
BEGIN
    SELECT RAISE(ABORT, 'tax_review_dispositions_append_only');
END;

CREATE TABLE IF NOT EXISTS tax_gate_events (
    id TEXT PRIMARY KEY,
    year INTEGER NOT NULL,
    event TEXT NOT NULL CHECK (
        event IN ('handoff_issued', 'submitted', 'accepted', 'rejected', 'login_state', 'browser_mode')
    ),
    jurisdiction TEXT,
    at_utc TEXT NOT NULL,
    tz TEXT NOT NULL DEFAULT 'UTC',
    local_time TEXT NOT NULL,
    evidence_path TEXT,
    evidence_sha256 TEXT,
    token TEXT,
    reason TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_tax_gate_events_year_event
    ON tax_gate_events(year, event, at_utc ASC);

DROP TRIGGER IF EXISTS tax_gate_events_append_only_update;
CREATE TRIGGER tax_gate_events_append_only_update
BEFORE UPDATE ON tax_gate_events
FOR EACH ROW
WHEN NOT (
    NEW.id IS OLD.id
    AND NEW.year IS OLD.year
    AND NEW.event IS OLD.event
    AND NEW.jurisdiction IS OLD.jurisdiction
    AND NEW.at_utc IS OLD.at_utc
    AND NEW.tz IS OLD.tz
    AND NEW.local_time IS OLD.local_time
    AND NEW.evidence_path IS OLD.evidence_path
    AND NEW.evidence_sha256 IS OLD.evidence_sha256
    AND NEW.token IS OLD.token
    AND NEW.reason IS OLD.reason
    AND NEW.created_at IS OLD.created_at
)
BEGIN
    SELECT RAISE(ABORT, 'tax_gate_events_append_only');
END;

DROP TRIGGER IF EXISTS tax_gate_events_append_only_delete;
CREATE TRIGGER tax_gate_events_append_only_delete
BEFORE DELETE ON tax_gate_events
FOR EACH ROW
BEGIN
    SELECT RAISE(ABORT, 'tax_gate_events_append_only');
END;

CREATE TABLE IF NOT EXISTS tax_policy_overrides (
    id TEXT PRIMARY KEY,
    policy TEXT NOT NULL CHECK (policy IN ('human_gates', 'hostility_register', 'review_checklist')),
    key TEXT NOT NULL,
    field TEXT NOT NULL,
    value_json TEXT NOT NULL CHECK (json_valid(value_json)),
    reason TEXT NOT NULL,
    actor TEXT NOT NULL DEFAULT 'user',
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_tax_policy_overrides_policy_key
    ON tax_policy_overrides(policy, key, field, created_at DESC);
