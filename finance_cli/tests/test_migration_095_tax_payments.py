from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import REPLICATED_TABLES


def _insert_payment(conn, payment_id: str, **overrides) -> None:
    values = {
        "id": payment_id,
        "tax_year": 2025,
        "jurisdiction": "US-FED",
        "kind": "estimated",
        "amount_cents": 150_000,
        "paid_on": "2025-06-16",
    }
    values.update(overrides)
    cols = ", ".join(values)
    marks = ", ".join("?" for _ in values)
    conn.execute(f"INSERT INTO tax_payments ({cols}) VALUES ({marks})", tuple(values.values()))


def _triggers(conn) -> set[str]:
    return {r["name"] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()}


def test_fresh_db_creates_tax_payments(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(tax_payments)").fetchall()}
        indexes = {r["name"] for r in conn.execute("PRAGMA index_list(tax_payments)").fetchall()}
        triggers = _triggers(conn)
        live_index_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE name = 'idx_tax_payments_year_live'"
        ).fetchone()["sql"]
    assert {92, 95} <= versions
    assert max(versions) == db_module.SCHEMA_VERSION >= 95
    assert cols == {
        "id",
        "tax_year",
        "jurisdiction",
        "kind",
        "period_label",
        "amount_cents",
        "paid_on",
        "designated_year",
        "method",
        "txn_id",
        "verification",
        "designation_verified",
        "evidence_relpath",
        "evidence_sha256",
        "origin",
        "excluded",
        "notes",
        "supersedes_id",
        "created_at",
        "updated_at",
    }
    assert {"idx_tax_payments_year_live", "idx_tax_payments_txn"} <= indexes
    assert "WHERE supersedes_id IS NULL" in live_index_sql
    assert "tax_payments_touch_updated_at" in triggers
    for op in ("insert", "update", "delete"):
        assert f"_sync_log_tax_payments_{op}" in triggers
    assert "tax_payments" in REPLICATED_TABLES
    assert "tax_payments" in db_module._SYNC_CHANGELOG_TRACKED_TABLES
    assert db_module._SPECIAL_MIGRATION_INVARIANTS[95][0] == "tax_payments"
    assert db_module.RESERVED_MIGRATION_ASSIGNMENTS[95] == "095_tax_payments.sql"
    assert db_module.RESERVED_MIGRATION_ASSIGNMENTS[92] == "092_tax_sources.sql"
    assert db_module.validate_migration_ranges()["ok"] is True


def test_tax_sources_tables_wired_for_sync() -> None:
    for table in ("tax_sources", "tax_source_accounts", "tax_source_evidence", "tax_source_candidates"):
        assert table in REPLICATED_TABLES
        assert table in db_module._SYNC_CHANGELOG_TRACKED_TABLES
    assert db_module._SPECIAL_MIGRATION_INVARIANTS[92][0] == "tax_sources"


def test_fresh_db_installs_tax_sources_sync_triggers(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        triggers = _triggers(conn)
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    for table in ("tax_sources", "tax_source_accounts", "tax_source_evidence", "tax_source_candidates"):
        assert table in tables
        for op in ("insert", "update", "delete"):
            assert f"_sync_log_{table}_{op}" in triggers


def test_upgrade_without_095_applies_migration(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("DROP TABLE tax_payments")
        conn.execute("DELETE FROM schema_version WHERE version = 95")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        triggers = _triggers(conn)
    assert 95 in versions
    assert "tax_payments" in tables
    assert {f"_sync_log_tax_payments_{op}" in triggers for op in ("insert", "update", "delete")} == {True}


def test_repair_recreates_dropped_table_when_version_row_present(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("DROP TABLE tax_payments")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert conn.execute("SELECT name FROM sqlite_master WHERE name = 'tax_payments'").fetchone()
        triggers = _triggers(conn)
    assert "_sync_log_tax_payments_insert" in triggers


def test_check_constraints_enforced(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_payment(conn, "ok")
        for idx, bad in enumerate(
            (
                {"kind": "quarterly"},
                {"amount_cents": 0},
                {"amount_cents": -5},
                {"verification": "trust_me"},
                {"origin": "robot"},
                {"excluded": 2},
                {"designation_verified": 2},
                {"supersedes_id": "missing"},
                {"txn_id": "missing-txn"},
                {"jurisdiction": None},
                {"paid_on": None},
            )
        ):
            with pytest.raises(sqlite3.IntegrityError):
                _insert_payment(conn, f"bad{idx}", **bad)
        for kind in ("extension", "estimated", "balance_due", "notice", "other"):
            _insert_payment(conn, f"kind-{kind}", kind=kind)
        for verification in ("none", "ledger_txn", "agency_record", "user_attested"):
            _insert_payment(conn, f"ver-{verification}", verification=verification)
        for origin in ("user", "agent", "software_prefill", "ledger_suggestion"):
            _insert_payment(conn, f"origin-{origin}", origin=origin)
        defaults = conn.execute(
            "SELECT verification, designation_verified, excluded, origin, supersedes_id FROM tax_payments WHERE id = 'ok'"
        ).fetchone()
    assert tuple(defaults) == ("none", 0, 0, "user", None)


def test_supersede_sequence_is_fk_safe(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_payment(conn, "old")
        _insert_payment(conn, "new", verification="agency_record", designation_verified=1)
        conn.execute("UPDATE tax_payments SET supersedes_id = 'new' WHERE id = 'old'")
        conn.commit()
        rows = {r["id"]: r["supersedes_id"] for r in conn.execute("SELECT id, supersedes_id FROM tax_payments")}
        live = [r["id"] for r in conn.execute("SELECT id FROM tax_payments WHERE supersedes_id IS NULL")]
    assert rows == {"old": "new", "new": None}
    assert live == ["new"]


def test_sync_changelog_rows_on_insert_update_delete(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path, session_id="local-test") as conn:
        _insert_payment(conn, "p1")
        conn.commit()
        conn.execute("UPDATE tax_payments SET excluded = 1 WHERE id = 'p1'")
        conn.commit()
        conn.execute("DELETE FROM tax_payments WHERE id = 'p1'")
        conn.commit()
        rows = conn.execute(
            "SELECT op, pk_json, new_json FROM _sync_changelog WHERE table_name = 'tax_payments' ORDER BY id"
        ).fetchall()
    ops = [r["op"] for r in rows]
    assert ops[0] == "INSERT" and ops[-1] == "DELETE"
    assert set(ops) == {"INSERT", "UPDATE", "DELETE"}
    assert all(json.loads(r["pk_json"]) == {"id": "p1"} for r in rows)
    assert json.loads(rows[0]["new_json"])["amount_cents"] == 150_000
    assert any(r["op"] == "UPDATE" and json.loads(r["new_json"])["excluded"] == 1 for r in rows)


def test_updated_at_trigger(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_payment(conn, "p1")
        conn.execute("UPDATE tax_payments SET updated_at = '2000-01-01 00:00:00' WHERE id = 'p1'")
        conn.execute("UPDATE tax_payments SET excluded = 1 WHERE id = 'p1'")
        updated_at = conn.execute("SELECT updated_at FROM tax_payments WHERE id = 'p1'").fetchone()[0]
    assert updated_at != "2000-01-01 00:00:00"
