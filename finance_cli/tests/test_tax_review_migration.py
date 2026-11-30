from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import REPLICATED_TABLES

_REVIEW_GATE_TABLES = (
    "tax_reviews",
    "tax_review_items",
    "tax_review_dispositions",
    "tax_gate_events",
    "tax_policy_overrides",
)


def _triggers(conn) -> set[str]:
    return {
        r["name"]
        for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()
    }


def test_migration_113_creates_review_gate_tables_and_sync_triggers(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    for table in _REVIEW_GATE_TABLES:
        assert table in REPLICATED_TABLES
        assert table in db_module._SYNC_CHANGELOG_TRACKED_TABLES
    assert db_module._SPECIAL_MIGRATION_INVARIANTS[113][0] == "tax_reviews"
    assert db_module.SCHEMA_VERSION >= 113
    assert db_module.validate_migration_ranges()["ok"] is True

    with connect(db_path) as conn:
        existing_tables = {
            str(r[0])
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        for table in _REVIEW_GATE_TABLES:
            assert table in existing_tables
        triggers = _triggers(conn)
        for table in _REVIEW_GATE_TABLES:
            for op in ("insert", "update", "delete"):
                assert f"_sync_log_{table}_{op}" in triggers


def test_migration_113_idempotent_apply_and_repair(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    initialize_database(db_path)

    with connect(db_path) as conn:
        conn.execute("DROP TABLE tax_policy_overrides")
        conn.commit()

    initialize_database(db_path)
    with connect(db_path) as conn:
        row = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tax_policy_overrides'"
        ).fetchone()
        assert row is not None
        assert "_sync_log_tax_policy_overrides_insert" in _triggers(conn)


def test_migration_113_fk_integrity_and_check_constraints(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(
            """
            INSERT INTO tax_reviews (
                id, year, snapshot_sha256, entry_readback_sha256, state, verdict, distinctness
            ) VALUES ('rev-1', 2025, ?, ?, 'REVIEWED', 'NO_GO', 'enforced')
            """,
            ("a" * 64, "b" * 64),
        )
        conn.execute(
            """
            INSERT INTO tax_review_items (
                id, review_id, year, source, kind, severity, check_id, summary, evidence_json, status
            ) VALUES ('item-1', 'rev-1', 2025, 'advisor', 'advisor_blocker', 'blocker', 'A2', 'Missing transcript', '[]', 'open')
            """
        )
        conn.execute(
            """
            INSERT INTO tax_review_dispositions (
                id, item_id, action, by_actor, user_ack, rationale, amendment_plan_json
            ) VALUES ('disp-1', 'item-1', 'waive', 'user', 'I accept', 'User waived', ?)
            """,
            (json.dumps({"if_wrong": "amend", "owner": "user", "evidence_needed": "IRS transcript"}),),
        )
        conn.commit()

        # Disposition referencing nonexistent item_id violates FK.
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO tax_review_dispositions (
                    id, item_id, action, by_actor, rationale
                ) VALUES ('disp-bad', 'missing-item', 'fix', 'agent', 'bad fk')
                """
            )

        # Invalid source on tax_review_items violates CHECK.
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO tax_review_items (
                    id, year, source, kind, severity, summary
                ) VALUES ('item-bad', 2025, 'unknown_source', 'finding', 'minor', 'bad')
                """
            )

        # Append-only triggers block UPDATE of any column (including created_at, id, NULL->'') and DELETE
        # on tax_review_dispositions and tax_gate_events, while allowing no-op sync upserts.
        with pytest.raises(sqlite3.IntegrityError, match="tax_review_dispositions_append_only"):
            conn.execute(
                "UPDATE tax_review_dispositions SET created_at = '2027-01-01T00:00:00Z' WHERE id = 'disp-1'"
            )
        with pytest.raises(sqlite3.IntegrityError, match="tax_review_dispositions_append_only"):
            conn.execute("UPDATE tax_review_dispositions SET id = 'disp-9' WHERE id = 'disp-1'")
        with pytest.raises(sqlite3.IntegrityError, match="tax_review_dispositions_append_only"):
            conn.execute("UPDATE tax_review_dispositions SET evidence_ref = '' WHERE id = 'disp-1'")
        with pytest.raises(sqlite3.IntegrityError, match="tax_review_dispositions_append_only"):
            conn.execute("DELETE FROM tax_review_dispositions WHERE id = 'disp-1'")
        conn.execute("UPDATE tax_review_dispositions SET action = action WHERE id = 'disp-1'")

        # ON DELETE RESTRICT on tax_review_dispositions.item_id blocks deleting an item that has dispositions.
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("DELETE FROM tax_review_items WHERE id = 'item-1'")

        conn.execute(
            """
            INSERT INTO tax_gate_events (
                id, year, event, jurisdiction, at_utc, tz, local_time, token
            ) VALUES ('evt-1', 2025, 'handoff_issued', 'US-FED', '2026-10-15T20:00:00Z', 'America/New_York', '2026-10-15T16:00:00-04:00', 'tok-1')
            """
        )
        with pytest.raises(sqlite3.IntegrityError, match="tax_gate_events_append_only"):
            conn.execute("UPDATE tax_gate_events SET created_at = '2020-01-01T00:00:00Z' WHERE id = 'evt-1'")
        with pytest.raises(sqlite3.IntegrityError, match="tax_gate_events_append_only"):
            conn.execute("UPDATE tax_gate_events SET id = 'evt-9' WHERE id = 'evt-1'")
        with pytest.raises(sqlite3.IntegrityError, match="tax_gate_events_append_only"):
            conn.execute("UPDATE tax_gate_events SET reason = '' WHERE id = 'evt-1'")
        with pytest.raises(sqlite3.IntegrityError, match="tax_gate_events_append_only"):
            conn.execute("DELETE FROM tax_gate_events WHERE id = 'evt-1'")
        conn.execute("UPDATE tax_gate_events SET event = event WHERE id = 'evt-1'")
