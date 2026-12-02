from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import REPLICATED_TABLES


def test_fresh_db_creates_rulings(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version")}
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        ruling_cols = {r["name"] for r in conn.execute("PRAGMA table_info(rulings)")}
        app_cols = {r["name"] for r in conn.execute("PRAGMA table_info(ruling_applications)")}
    assert 81 in versions
    assert {"rulings", "ruling_applications"} <= tables
    assert {"id", "label", "status", "match_scope", "match_spec", "category_id",
            "personal_category_id", "use_type", "business_pct_bp", "treatment",
            "schedule_c_line", "effective_from", "effective_to", "source", "evidence",
            "intake_fact_key", "priority", "created_batch", "confirmed_at"} <= ruling_cols
    assert {"id", "ruling_id", "txn_id", "batch_id", "action", "split_group_id"} <= app_cols
    assert "rulings" in REPLICATED_TABLES and "ruling_applications" in REPLICATED_TABLES
    assert "rulings" in db_module._SYNC_CHANGELOG_TRACKED_TABLES
    # Migration 120: the exact business amount column travels in the replicated rulings row.
    with connect(db_path) as conn:
        assert "business_cents" in {r["name"] for r in conn.execute("PRAGMA table_info(rulings)")}
        trigger = conn.execute("SELECT sql FROM sqlite_master WHERE name = '_sync_log_rulings_insert'").fetchone()
        assert "business_cents" in trigger["sql"]
    assert "ruling_applications" in db_module._SYNC_CHANGELOG_TRACKED_TABLES
    assert "rulings" in db_module.PREFERENCE_TABLES
    assert "ruling_applications" in db_module.PREFERENCE_TABLES
    assert db_module._SPECIAL_MIGRATION_INVARIANTS[81][0] == "rulings"


def test_upgrade_without_081_applies_migration(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("DROP TABLE ruling_applications")
        conn.execute("DROP TABLE rulings")
        conn.execute("DELETE FROM schema_version WHERE version = 81")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert conn.execute("SELECT name FROM sqlite_master WHERE name='rulings'").fetchone()
        assert conn.execute("SELECT version FROM schema_version WHERE version=81").fetchone()


def test_repair_recreates_dropped_table(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("DROP TABLE rulings")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert conn.execute("SELECT name FROM sqlite_master WHERE name='rulings'").fetchone()


def test_check_constraints_and_cascade(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('a','B','checking')")
        conn.execute("INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source) VALUES ('t','a','dk:t','2025-01-01','X',-100,'manual')")
        conn.execute("INSERT INTO rulings (id,label,match_scope,match_spec,source) VALUES ('r','L','vendor','{}','user')")
        row = conn.execute("SELECT status, treatment, priority FROM rulings WHERE id='r'").fetchone()
        assert (row["status"], row["treatment"], row["priority"]) == ("proposed", "ledger", 0)
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("INSERT INTO rulings (id,label,status,match_scope,match_spec,source) VALUES ('x','L','bad','vendor','{}','user')")
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("INSERT INTO rulings (id,label,match_scope,match_spec,source,business_pct_bp) VALUES ('y','L','vendor','{}','user',10001)")
        conn.execute("INSERT INTO ruling_applications (id,ruling_id,txn_id,action) VALUES ('app','r','t','split')")
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("INSERT INTO ruling_applications (id,ruling_id,txn_id,action) VALUES ('app2','r','t','split')")
        conn.execute("DELETE FROM rulings WHERE id='r'")
        assert conn.execute("SELECT COUNT(*) FROM ruling_applications").fetchone()[0] == 0


def test_sync_changelog_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path, session_id="local-test") as conn:
        conn.execute("INSERT INTO rulings (id,label,match_scope,match_spec,source) VALUES ('r','L','vendor','{}','agent')")
        conn.commit()
        rows = conn.execute("SELECT * FROM _sync_changelog WHERE table_name='rulings'").fetchall()
    assert any(r["op"] == "INSERT" and json.loads(r["new_json"])["label"] == "L" for r in rows)


def test_ruling_rebuild_preserves_rowids_and_fts(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('a','B','checking')")
        for tid, desc in (("t1", "merchantAlpha"), ("t2", "merchantBeta"), ("t3", "merchantGamma")):
            conn.execute(
                "INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source) VALUES (?, 'a', ?, '2025-01-01', ?, -100, 'manual')",
                (tid, f"dk:{tid}", desc),
            )
        conn.execute("DELETE FROM transactions WHERE id='t2'")
        conn.commit()
        assert [r[0] for r in conn.execute("SELECT rowid FROM transactions ORDER BY rowid")] == [1, 3]
        # Simulate the pre-081 schema by removing 'ruling' from the CHECK.
        conn.execute("PRAGMA writable_schema = ON")
        conn.execute(
            "UPDATE sqlite_master SET sql = replace(sql, \"'ruling', \", '') WHERE type='table' AND name='transactions'"
        )
        conn.execute("PRAGMA writable_schema = OFF")
        conn.commit()
        assert "'ruling'" not in conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='transactions'"
        ).fetchone()[0]
        db_module._ensure_ruling_category_source(conn)
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert not conn.in_transaction
        assert [r[0] for r in conn.execute("SELECT rowid FROM transactions ORDER BY rowid")] == [1, 3]
        conn.execute("INSERT INTO txn_fts(txn_fts) VALUES('integrity-check')")
        rows = conn.execute(
            "SELECT t.id FROM txn_fts f JOIN transactions t ON t.rowid = f.rowid WHERE txn_fts MATCH 'merchantGamma'"
        ).fetchall()
        assert [r[0] for r in rows] == ["t3"]
        rows = conn.execute(
            "SELECT t.id FROM txn_fts f JOIN transactions t ON t.rowid = f.rowid WHERE txn_fts MATCH 'merchantAlpha'"
        ).fetchall()
        assert [r[0] for r in rows] == ["t1"]
