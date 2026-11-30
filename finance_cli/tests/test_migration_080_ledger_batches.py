from __future__ import annotations

import json
from pathlib import Path

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_database


def test_fresh_db_has_schema_80_and_ledger_tables(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    assert db_module.SCHEMA_VERSION >= 80
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        assert 80 in versions
        assert max(versions) == db_module.SCHEMA_VERSION
        batch_cols = {r["name"] for r in conn.execute("PRAGMA table_info(ledger_batches)").fetchall()}
        row_cols = {r["name"] for r in conn.execute("PRAGMA table_info(ledger_batch_rows)").fetchall()}
    assert {"id", "op", "surface", "actor", "reason", "selector_json", "plan_hash", "rows_changed", "backup_path", "status", "undone_by", "created_at"} <= batch_cols
    assert {"id", "batch_id", "table_name", "row_pk", "old_json", "new_json", "seq"} <= row_cols


def test_upgrade_from_79_to_80(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("DROP TABLE IF EXISTS ledger_batch_rows")
        conn.execute("DROP TABLE IF EXISTS ledger_batches")
        conn.execute("DELETE FROM schema_version WHERE version = 80")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    assert 80 in versions
    assert "ledger_batches" in tables
    assert "ledger_batch_rows" in tables


def test_special_migration_invariants_repair_when_tables_dropped(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    assert 80 in db_module._SPECIAL_MIGRATION_INVARIANTS
    with connect(db_path) as conn:
        conn.execute("DROP TABLE IF EXISTS ledger_batch_rows")
        conn.execute("DROP TABLE IF EXISTS ledger_batches")
        conn.commit()
    # Version row still present; repair path should recreate both tables.
    initialize_database(db_path)
    with connect(db_path) as conn:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    assert "ledger_batches" in tables
    assert "ledger_batch_rows" in tables


def test_sync_changelog_triggers_on_ledger_tables(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path, session_id="local-test") as conn:
        triggers = {r["name"] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()}
        for table in ("ledger_batches", "ledger_batch_rows"):
            for op in ("insert", "update", "delete"):
                assert f"_sync_log_{table}_{op}" in triggers
        conn.execute(
            "INSERT INTO ledger_batches (id, op, reason, plan_hash, rows_changed) VALUES ('b1', 'test.op', 'reason', 'sha256:x', 0)"
        )
        conn.commit()
        row = conn.execute(
            "SELECT op, pk_json, new_json FROM _sync_changelog WHERE table_name='ledger_batches' ORDER BY id DESC LIMIT 1"
        ).fetchone()
    assert row["op"] == "INSERT"
    assert json.loads(row["pk_json"]) == {"id": "b1"}
    assert json.loads(row["new_json"])["op"] == "test.op"
