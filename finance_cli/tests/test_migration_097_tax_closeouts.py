from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import REPLICATED_TABLES


def _triggers(conn) -> set[str]:
    return {
        r["name"]
        for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()
    }


def test_fresh_db_creates_tax_closeouts_and_sync_triggers(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    assert "tax_closeouts" in REPLICATED_TABLES
    assert "tax_closeouts" in db_module._SYNC_CHANGELOG_TRACKED_TABLES
    assert db_module._SPECIAL_MIGRATION_INVARIANTS[97][0] == "tax_closeouts"
    assert db_module.validate_migration_ranges()["ok"] is True

    with connect(db_path) as conn:
        cols = {
            str(row[1])
            for row in conn.execute("PRAGMA table_info(tax_closeouts)").fetchall()
        }
        assert {
            "id",
            "tax_year",
            "version",
            "status",
            "manifest_sha256",
            "manifest_json",
            "filings_json",
            "checklist_json",
            "attachments_json",
            "supersedes_id",
            "created_at",
            "finalized_at",
        } <= cols
        triggers = _triggers(conn)
        for op in ("insert", "update", "delete"):
            assert f"_sync_log_tax_closeouts_{op}" in triggers
        assert "tax_closeouts_immutable_when_final" in triggers


def test_upgrade_and_repair_recreate_tax_closeouts(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("DROP TABLE tax_closeouts")
        conn.commit()

    # Repair should recreate dropped table even when version 97 is already in schema_version.
    initialize_database(db_path)
    with connect(db_path) as conn:
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tax_closeouts'"
        ).fetchone()
        assert exists is not None
        assert "_sync_log_tax_closeouts_insert" in _triggers(conn)


def test_finalized_closeout_row_is_immutable_and_new_version_supersedes(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    sha_v1 = "a" * 64
    sha_v2 = "b" * 64

    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO tax_closeouts (
                id, tax_year, version, status, manifest_sha256,
                manifest_json, filings_json, checklist_json, attachments_json, finalized_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "c1",
                2025,
                1,
                "final",
                sha_v1,
                json.dumps([]),
                json.dumps({"US-FED": {"status": "accepted"}}),
                json.dumps([]),
                json.dumps({}),
                "2026-10-16T12:15:00Z",
            ),
        )
        conn.commit()

        with pytest.raises(sqlite3.IntegrityError, match="tax_closeout_finalized_immutable"):
            conn.execute(
                "UPDATE tax_closeouts SET filings_json = ? WHERE id = 'c1'",
                (json.dumps({"US-FED": {"status": "rejected"}}),),
            )


        with pytest.raises(sqlite3.IntegrityError, match="tax_closeout_finalized_immutable"):
            conn.execute("UPDATE tax_closeouts SET created_at = '1999-01-01T00:00:00Z' WHERE id = 'c1'")

        with pytest.raises(sqlite3.IntegrityError, match="tax_closeout_finalized_immutable"):
            conn.execute("UPDATE tax_closeouts SET id = 'c9' WHERE id = 'c1'")

        with pytest.raises(sqlite3.IntegrityError, match="tax_closeout_finalized_immutable"):
            conn.execute("DELETE FROM tax_closeouts WHERE id = 'c1'")

        # Idempotent sync upsert (no column change) is allowed.
        conn.execute("UPDATE tax_closeouts SET status = status WHERE id = 'c1'")
        # Creating a new version with supersedes_id succeeds.
        conn.execute(
            """
            INSERT INTO tax_closeouts (
                id, tax_year, version, status, manifest_sha256,
                manifest_json, filings_json, checklist_json, attachments_json, supersedes_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "c2",
                2025,
                2,
                "draft",
                sha_v2,
                json.dumps([]),
                json.dumps({"US-FED": {"status": "accepted"}, "US-NY": {"status": "accepted"}}),
                json.dumps([]),
                json.dumps({}),
                "c1",
            ),
        )
        conn.commit()
        rows = conn.execute(
            "SELECT id, version, supersedes_id FROM tax_closeouts WHERE tax_year = 2025 ORDER BY version"
        ).fetchall()
        assert [(r[0], r[1], r[2]) for r in rows] == [
            ("c1", 1, None),
            ("c2", 2, "c1"),
        ]
