from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import REPLICATED_TABLES


def _insert_fact(conn, fact_id: str, **overrides) -> None:
    values = {
        "id": fact_id,
        "tax_year": 2025,
        "fact_key": "home_office.method",
        "value_json": '"simplified"',
        "status": "asserted",
        "source": "user",
    }
    values.update(overrides)
    cols = ", ".join(values)
    marks = ", ".join("?" for _ in values)
    conn.execute(f"INSERT INTO tax_profile ({cols}) VALUES ({marks})", tuple(values.values()))


def test_fresh_db_creates_tax_profile(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(tax_profile)").fetchall()}
        indexes = {r["name"] for r in conn.execute("PRAGMA index_list(tax_profile)").fetchall()}
        triggers = {r["name"] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()}
        live_index_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE name = 'idx_tax_profile_live_year_key'"
        ).fetchone()["sql"]
    assert {90, 91} <= versions
    assert max(versions) == db_module.SCHEMA_VERSION >= 91
    assert cols == {
        "id",
        "tax_year",
        "fact_key",
        "value_json",
        "status",
        "source",
        "evidence_json",
        "supersedes_id",
        "asked_at",
        "answered_at",
        "created_at",
        "updated_at",
    }
    assert {
        "idx_tax_profile_live_year_key",
        "idx_tax_profile_year_key",
        "idx_tax_profile_supersedes",
    } <= indexes
    assert "WHERE supersedes_id IS NULL" in live_index_sql
    assert "tax_profile_touch_updated_at" in triggers
    for op in ("insert", "update", "delete"):
        assert f"_sync_log_tax_profile_{op}" in triggers
    assert "tax_profile" in REPLICATED_TABLES
    assert "tax_profile" in db_module._SYNC_CHANGELOG_TRACKED_TABLES
    assert db_module._SPECIAL_MIGRATION_INVARIANTS[90][0] == "tax_profile"
    assert db_module.RESERVED_MIGRATION_ASSIGNMENTS[90] == "090_tax_profile.sql"
    assert db_module.RESERVED_MIGRATION_ASSIGNMENTS[91] == "091_tax_config_to_profile.sql"
    assert db_module.validate_migration_ranges()["ok"] is True


def test_upgrade_without_090_applies_migration(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("DROP TABLE tax_profile")
        conn.execute("DELETE FROM schema_version WHERE version IN (90, 91)")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        triggers = {r["name"] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()}
    assert {90, 91} <= versions
    assert "tax_profile" in tables
    assert {f"_sync_log_tax_profile_{op}" in triggers for op in ("insert", "update", "delete")} == {True}


def test_repair_recreates_dropped_table_when_version_row_present(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("DROP TABLE tax_profile")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert conn.execute("SELECT name FROM sqlite_master WHERE name = 'tax_profile'").fetchone()
        triggers = {r["name"] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()}
    assert "_sync_log_tax_profile_insert" in triggers


def test_check_constraints_enforced(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_fact(conn, "ok")
        for idx, bad in enumerate(
            (
                {"status": "confirmed"},
                {"source": "robot"},
                {"value_json": "not json"},
                {"evidence_json": "not json"},
                {"supersedes_id": "missing"},
                {"fact_key": None},
                {"value_json": None},
            )
        ):
            with pytest.raises(sqlite3.IntegrityError):
                _insert_fact(conn, f"bad{idx}", **{"fact_key": f"bad.{idx}", **bad})
        for status in ("asserted", "attested", "derived", "unknown", "declined", "needs_reconfirm"):
            _insert_fact(conn, f"s-{status}", fact_key=f"status.{status}", status=status)
        for source in ("user", "agent", "prior_year", "ledger", "legacy_config", "default"):
            _insert_fact(conn, f"src-{source}", fact_key=f"source.{source}", source=source)
        _insert_fact(conn, "with-evidence", fact_key="evidence.ok", evidence_json='{"a": 1}')


def test_partial_unique_index_enforces_only_the_live_row(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_fact(conn, "live")
        # Superseded history rows (supersedes_id set) may repeat for the same (year, key).
        _insert_fact(conn, "old1", supersedes_id="live")
        _insert_fact(conn, "old2", supersedes_id="live")
        with pytest.raises(sqlite3.IntegrityError):
            _insert_fact(conn, "second-live")
        # Another year or key has its own live row.
        _insert_fact(conn, "other-year", tax_year=2026)
        _insert_fact(conn, "other-key", fact_key="home_office.office_sqft", value_json="150")
        live = conn.execute(
            "SELECT id FROM tax_profile WHERE tax_year = 2025 AND fact_key = 'home_office.method' AND supersedes_id IS NULL"
        ).fetchall()
    assert [r["id"] for r in live] == ["live"]


def test_supersede_sequence_is_fk_and_unique_safe(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_fact(conn, "old")
        conn.execute("UPDATE tax_profile SET supersedes_id = id WHERE id = 'old'")
        _insert_fact(conn, "new", value_json='"actual"')
        conn.execute("UPDATE tax_profile SET supersedes_id = 'new' WHERE id = 'old'")
        conn.commit()
        rows = {r["id"]: r["supersedes_id"] for r in conn.execute("SELECT id, supersedes_id FROM tax_profile")}
    assert rows == {"old": "new", "new": None}


def test_sync_changelog_rows_on_insert_update_delete(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path, session_id="local-test") as conn:
        _insert_fact(conn, "f1")
        conn.commit()
        conn.execute("UPDATE tax_profile SET status = 'attested' WHERE id = 'f1'")
        conn.commit()
        conn.execute("DELETE FROM tax_profile WHERE id = 'f1'")
        conn.commit()
        rows = conn.execute(
            "SELECT op, pk_json, new_json FROM _sync_changelog WHERE table_name = 'tax_profile' ORDER BY id"
        ).fetchall()
    ops = [r["op"] for r in rows]
    assert ops[0] == "INSERT" and ops[-1] == "DELETE"
    assert set(ops) == {"INSERT", "UPDATE", "DELETE"}
    assert all(json.loads(r["pk_json"]) == {"id": "f1"} for r in rows)
    assert json.loads(rows[0]["new_json"])["fact_key"] == "home_office.method"
    assert any(r["op"] == "UPDATE" and json.loads(r["new_json"])["status"] == "attested" for r in rows)


def test_updated_at_trigger(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_fact(conn, "f1")
        conn.execute("UPDATE tax_profile SET updated_at = '2000-01-01 00:00:00' WHERE id = 'f1'")
        conn.execute("UPDATE tax_profile SET status = 'attested' WHERE id = 'f1'")
        updated_at = conn.execute("SELECT updated_at FROM tax_profile WHERE id = 'f1'").fetchone()[0]
    assert updated_at != "2000-01-01 00:00:00"
