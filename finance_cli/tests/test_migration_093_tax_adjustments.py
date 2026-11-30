from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import REPLICATED_TABLES


def _insert_adjustment(conn, adjustment_id: str, **overrides) -> None:
    values = {
        "id": adjustment_id,
        "tax_year": 2025,
        "form": "Schedule C",
        "line": "30",
        "amount_cents": -25_000,
        "kind": "home_office",
        "reason": "Home office allocation supported by the worksheet",
    }
    values.update(overrides)
    cols = ", ".join(values)
    marks = ", ".join("?" for _ in values)
    conn.execute(f"INSERT INTO tax_adjustments ({cols}) VALUES ({marks})", tuple(values.values()))


def _triggers(conn) -> set[str]:
    return {r["name"] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()}


def test_fresh_db_creates_tax_adjustments(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        cols = {r["name"]: r for r in conn.execute("PRAGMA table_info(tax_adjustments)").fetchall()}
        indexes = {r["name"]: r for r in conn.execute("PRAGMA index_list(tax_adjustments)").fetchall()}
        live_index_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE name = 'idx_tax_adjustments_year_live'"
        ).fetchone()["sql"]
        live_index_cols = [
            r["name"] for r in conn.execute("PRAGMA index_info(idx_tax_adjustments_year_live)").fetchall()
        ]
        supersedes_index_cols = [
            r["name"] for r in conn.execute("PRAGMA index_info(idx_tax_adjustments_supersedes)").fetchall()
        ]
        foreign_keys = conn.execute("PRAGMA foreign_key_list(tax_adjustments)").fetchall()
        triggers = _triggers(conn)
    assert 93 in versions
    assert max(versions) == db_module.SCHEMA_VERSION >= 100
    assert set(cols) == {
        "id",
        "tax_year",
        "form",
        "line",
        "amount_cents",
        "kind",
        "reason",
        "fact_key",
        "evidence_json",
        "status",
        "proposed_by",
        "approved_by",
        "approved_at",
        "supersedes_id",
        "created_at",
    }
    assert cols["id"]["pk"] == 1
    assert cols["amount_cents"]["type"] == "INTEGER"
    assert all(
        cols[name]["notnull"] == 1
        for name in (
            "tax_year", "form", "line", "amount_cents", "kind", "reason",
            "evidence_json", "status", "proposed_by", "created_at",
        )
    )
    assert {"idx_tax_adjustments_year_live", "idx_tax_adjustments_supersedes"} <= set(indexes)
    assert indexes["idx_tax_adjustments_year_live"]["partial"] == 1
    assert "WHERE supersedes_id IS NULL" in live_index_sql
    assert live_index_cols == ["tax_year", "status"]
    assert supersedes_index_cols == ["supersedes_id"]
    assert [(r["table"], r["from"], r["to"]) for r in foreign_keys] == [
        ("tax_adjustments", "supersedes_id", "id")
    ]
    for op in ("insert", "update", "delete"):
        assert f"_sync_log_tax_adjustments_{op}" in triggers
    assert "tax_adjustments" in REPLICATED_TABLES
    assert "tax_adjustments" in db_module._SYNC_CHANGELOG_TRACKED_TABLES
    assert db_module._SPECIAL_MIGRATION_INVARIANTS[93][0] == "tax_adjustments"
    assert db_module.RESERVED_MIGRATION_ASSIGNMENTS[93] == "093_tax_adjustments.sql"
    assert db_module.validate_migration_ranges()["ok"] is True


def test_upgrade_without_093_applies_migration(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("DROP TABLE tax_adjustments")
        conn.execute("DELETE FROM schema_version WHERE version = 93")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        assert 93 in versions
        assert max(versions) == db_module.SCHEMA_VERSION
        assert conn.execute("SELECT name FROM sqlite_master WHERE name = 'tax_adjustments'").fetchone()
        indexes = {r["name"] for r in conn.execute("PRAGMA index_list(tax_adjustments)").fetchall()}
        triggers = _triggers(conn)
        _insert_adjustment(conn, "upgraded")
        assert conn.execute("SELECT amount_cents FROM tax_adjustments WHERE id = 'upgraded'").fetchone()[0] == -25_000
    assert {"idx_tax_adjustments_year_live", "idx_tax_adjustments_supersedes"} <= indexes
    for op in ("insert", "update", "delete"):
        assert f"_sync_log_tax_adjustments_{op}" in triggers


def test_repair_recreates_dropped_table_when_version_row_present(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM schema_version WHERE version = 93").fetchone()[0] == 1
        conn.execute("DROP TABLE tax_adjustments")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM schema_version WHERE version = 93").fetchone()[0] == 1
        assert conn.execute("SELECT name FROM sqlite_master WHERE name = 'tax_adjustments'").fetchone()
        indexes = {r["name"] for r in conn.execute("PRAGMA index_list(tax_adjustments)").fetchall()}
        triggers = _triggers(conn)
        _insert_adjustment(conn, "repaired")
        assert conn.execute("SELECT status FROM tax_adjustments WHERE id = 'repaired'").fetchone()[0] == "proposed"
    assert {"idx_tax_adjustments_year_live", "idx_tax_adjustments_supersedes"} <= indexes
    for op in ("insert", "update", "delete"):
        assert f"_sync_log_tax_adjustments_{op}" in triggers


def test_adjustment_defaults(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_adjustment(conn, "defaults")
        row = conn.execute("SELECT * FROM tax_adjustments WHERE id = 'defaults'").fetchone()
        assert conn.execute("SELECT datetime(?)", (row["created_at"],)).fetchone()[0] is not None
    assert row["evidence_json"] == "{}"
    assert row["status"] == "proposed"
    assert row["proposed_by"] == "agent"
    assert row["fact_key"] is None
    assert row["approved_by"] is None
    assert row["approved_at"] is None
    assert row["supersedes_id"] is None


def test_signed_integer_cents_accept_negative_zero_and_positive(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    amounts = {"negative": -25_000, "zero": 0, "positive": 25_000}
    with connect(db_path) as conn:
        for adjustment_id, amount in amounts.items():
            _insert_adjustment(conn, adjustment_id, amount_cents=amount)
        rows = conn.execute("SELECT id, amount_cents, typeof(amount_cents) AS storage_type FROM tax_adjustments").fetchall()
    assert {r["id"]: r["amount_cents"] for r in rows} == amounts
    assert {r["storage_type"] for r in rows} == {"integer"}


def test_check_constraints_enforced_on_insert_and_update(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_adjustment(conn, "ok")
        for idx, bad in enumerate(
            (
                {"kind": "ruling"},
                {"status": "pending"},
                {"evidence_json": "not-json"},
                {"evidence_json": '{"broken":}'},
                {"amount_cents": 12.5},
                {"amount_cents": -12.5},
                {"amount_cents": "not-cents"},
                {"amount_cents": sqlite3.Binary(b"123")},
                {"supersedes_id": "missing"},
            )
        ):
            with pytest.raises(sqlite3.IntegrityError):
                _insert_adjustment(conn, f"bad-{idx}", **bad)
            column, value = next(iter(bad.items()))
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(f"UPDATE tax_adjustments SET {column} = ? WHERE id = 'ok'", (value,))
        for column in (
            "tax_year", "form", "line", "amount_cents", "kind", "reason",
            "evidence_json", "status", "proposed_by", "created_at",
        ):
            with pytest.raises(sqlite3.IntegrityError):
                _insert_adjustment(conn, f"null-{column}", **{column: None})
        with pytest.raises(sqlite3.IntegrityError):
            _insert_adjustment(conn, "ok")
        assert conn.execute("SELECT COUNT(*) FROM tax_adjustments").fetchone()[0] == 1


def test_allowed_kinds_statuses_and_evidence(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    evidence = {"relpath": "tax/office-worksheet.pdf", "worksheet_line": 12}
    with connect(db_path) as conn:
        for kind in ("home_office", "reclass", "attested_item", "platform_tieout", "manual"):
            _insert_adjustment(conn, f"kind-{kind}", kind=kind)
        for status in ("proposed", "approved", "rejected"):
            _insert_adjustment(
                conn,
                f"status-{status}",
                status=status,
                approved_by="user" if status == "approved" else None,
                approved_at="2026-04-01 12:00:00" if status == "approved" else None,
            )
        _insert_adjustment(
            conn, "evidence", fact_key="office-allocation", evidence_json=json.dumps(evidence), proposed_by="user"
        )
        row = conn.execute("SELECT fact_key, evidence_json, proposed_by FROM tax_adjustments WHERE id = 'evidence'").fetchone()
    assert row["fact_key"] == "office-allocation"
    assert json.loads(row["evidence_json"]) == evidence
    assert row["proposed_by"] == "user"


def test_approved_status_requires_approval_metadata(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    approved_at = "2026-04-01 12:00:00"
    with connect(db_path) as conn:
        _insert_adjustment(conn, "proposal")
        for idx, metadata in enumerate(
            (
                {},
                {"approved_by": "user"},
                {"approved_at": approved_at},
                {"approved_by": None, "approved_at": approved_at},
                {"approved_by": "", "approved_at": approved_at},
                {"approved_by": "   ", "approved_at": approved_at},
                {"approved_by": "user", "approved_at": None},
            )
        ):
            with pytest.raises(sqlite3.IntegrityError):
                _insert_adjustment(conn, f"invalid-approval-{idx}", status="approved", **metadata)
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "UPDATE tax_adjustments SET status = 'approved', approved_by = ?, approved_at = ? WHERE id = 'proposal'",
                    (metadata.get("approved_by"), metadata.get("approved_at")),
                )
        assert conn.execute("SELECT status FROM tax_adjustments WHERE id = 'proposal'").fetchone()[0] == "proposed"
        conn.execute(
            "UPDATE tax_adjustments SET status = 'approved', approved_by = 'user', approved_at = ? WHERE id = 'proposal'",
            (approved_at,),
        )
        for column, value in (("approved_by", None), ("approved_by", "   "), ("approved_at", None)):
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(f"UPDATE tax_adjustments SET {column} = ? WHERE id = 'proposal'", (value,))
        row = conn.execute("SELECT status, approved_by, approved_at FROM tax_adjustments WHERE id = 'proposal'").fetchone()
    assert tuple(row) == ("approved", "user", approved_at)


def test_supersede_sequence_is_fk_safe_and_preserves_history(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        _insert_adjustment(conn, "old", amount_cents=-25_000)
        _insert_adjustment(conn, "new", amount_cents=-30_000, reason="Corrected office worksheet")
        conn.execute("UPDATE tax_adjustments SET supersedes_id = 'new' WHERE id = 'old'")
        conn.commit()
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("DELETE FROM tax_adjustments WHERE id = 'new'")
        rows = {
            r["id"]: (r["supersedes_id"], r["amount_cents"])
            for r in conn.execute("SELECT id, supersedes_id, amount_cents FROM tax_adjustments")
        }
        live = [
            r["id"] for r in conn.execute(
                "SELECT id FROM tax_adjustments WHERE tax_year = 2025 AND status = 'proposed' AND supersedes_id IS NULL"
            )
        ]
        assert conn.execute("PRAGMA foreign_key_check(tax_adjustments)").fetchall() == []
    assert rows == {"old": ("new", -25_000), "new": (None, -30_000)}
    assert live == ["new"]


def test_sync_changelog_rows_on_insert_update_delete(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    evidence = json.dumps({"relpath": "tax/office-worksheet.pdf"})
    with connect(db_path, session_id="local-test") as conn:
        _insert_adjustment(conn, "a1", evidence_json=evidence)
        conn.commit()
        conn.execute(
            "UPDATE tax_adjustments SET status = 'approved', approved_by = 'user', approved_at = '2026-04-01 12:00:00' WHERE id = 'a1'"
        )
        conn.commit()
        conn.execute("DELETE FROM tax_adjustments WHERE id = 'a1'")
        conn.commit()
        rows = conn.execute(
            "SELECT op, pk_json, new_json FROM _sync_changelog WHERE table_name = 'tax_adjustments' ORDER BY id"
        ).fetchall()
    assert [r["op"] for r in rows] == ["INSERT", "UPDATE", "DELETE"]
    assert all(json.loads(r["pk_json"]) == {"id": "a1"} for r in rows)
    inserted = json.loads(rows[0]["new_json"])
    assert inserted["amount_cents"] == -25_000
    assert inserted["status"] == "proposed"
    assert json.loads(inserted["evidence_json"]) == json.loads(evidence)
    updated = json.loads(rows[1]["new_json"])
    assert updated["status"] == "approved"
    assert updated["approved_by"] == "user"
    assert updated["approved_at"] == "2026-04-01 12:00:00"
