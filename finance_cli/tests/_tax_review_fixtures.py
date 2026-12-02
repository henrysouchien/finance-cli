"""Test helpers shared by the tax review tests."""

from __future__ import annotations

import json
from typing import Any

from finance_cli import tax_bridge


def synthetic_snapshots_match_the_books(monkeypatch: Any) -> None:
    """A hand-written snapshot payload (one without the filing export's ``meta``) stands for books that still
    match it: the tests that build one are about the review, not about the books moving after a freeze. Real
    freezes (``tax_bridge.freeze_filing_export``) are compared with the books as the product does."""
    real = tax_bridge.compare_filing_snapshot

    def compare(conn: Any, snapshot_id: str, rules_path: Any = None) -> dict[str, Any]:
        row = conn.execute("SELECT * FROM tax_filing_snapshots WHERE id = ?", (snapshot_id,)).fetchone()
        if row is None or "meta" in json.loads(row["payload_json"]):
            return real(conn, snapshot_id, rules_path=rules_path)
        return {
            "id": snapshot_id, "snapshot_id": snapshot_id, "year": row["tax_year"], "sha256": row["sha256"],
            "current_sha256": row["sha256"], "changed": False, "changed_row_ids": [], "entry_changes": [],
            "ledger_changed": False, "profile_changed": False, "payload_changed": False,
            "blocker_override_reason": row["blocker_override_reason"], "frozen_at": row["created_at"],
        }

    monkeypatch.setattr(tax_bridge, "compare_filing_snapshot", compare)


AGENCY_RECORD_SHA256 = "ab" * 32


def agency_record(conn: Any, sha256: str = AGENCY_RECORD_SHA256) -> str:
    """Index an IRS account transcript in ``agent_artifacts`` (the store an agency-record payment names) and
    return its sha256 for ``--evidence-sha256``."""
    conn.execute(
        "INSERT OR IGNORE INTO agent_artifacts (id, sha256, rel_path, name, size_bytes, magic, producer) "
        "VALUES (?, ?, 'records/irs-account.pdf', 'irs-account.pdf', 1, 'pdf', 'user')",
        (f"art_{sha256[:8]}", sha256),
    )
    return sha256
