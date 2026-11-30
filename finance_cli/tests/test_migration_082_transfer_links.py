from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import REPLICATED_TABLES


def _seed_txn(conn, txn_id: str = "t1") -> None:
    conn.execute(
        "INSERT OR IGNORE INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')"
    )
    conn.execute(
        """
        INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source)
        VALUES (?, 'acct', ?, '2025-01-01', 'x', -100, 'manual')
        """,
        (txn_id, f"dk:{txn_id}"),
    )


def _insert_link(conn, link_id: str = "l1", **overrides) -> None:
    values = {
        "id": link_id,
        "kind": "own_account",
        "status": "matched",
        "leg_a_txn_id": "t1",
        "amount_cents": 100,
    }
    values.update(overrides)
    cols = ", ".join(values)
    marks = ", ".join("?" for _ in values)
    conn.execute(f"INSERT INTO transfer_links ({cols}) VALUES ({marks})", tuple(values.values()))


def test_fresh_db_creates_transfer_links(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(transfer_links)").fetchall()}
        indexes = {r["name"] for r in conn.execute("PRAGMA index_list(transfer_links)").fetchall()}
        triggers = {r["name"] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()}
    assert 82 in versions and max(versions) == db_module.SCHEMA_VERSION
    assert {
        "id", "kind", "status", "leg_a_txn_id", "leg_b_txn_id", "external_ref", "amount_cents",
        "evidence", "rule_id", "created_by", "batch_id", "created_at", "updated_at",
    } == cols
    assert {
        "idx_transfer_links_leg_a",
        "idx_transfer_links_leg_b",
        "idx_transfer_links_status_kind",
        "idx_transfer_links_external_ref",
    } <= indexes
    assert "transfer_links_touch_updated_at" in triggers
    for op in ("insert", "update", "delete"):
        assert f"_sync_log_transfer_links_{op}" in triggers
    assert "transfer_links" in REPLICATED_TABLES
    assert "transfer_links" in db_module._SYNC_CHANGELOG_TRACKED_TABLES
    assert db_module._SPECIAL_MIGRATION_INVARIANTS[82][0] == "transfer_links"


def test_upgrade_without_082_applies_migration(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("DROP TABLE transfer_links")
        conn.execute("DELETE FROM schema_version WHERE version = 82")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    assert 82 in versions and "transfer_links" in tables


def test_repair_recreates_dropped_table_when_version_row_present(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("DROP TABLE transfer_links")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert conn.execute("SELECT name FROM sqlite_master WHERE name='transfer_links'").fetchone()


def test_check_constraints_enforced(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        _seed_txn(conn)
        conn.commit()
        _insert_link(conn, "ok")
        for idx, bad in enumerate(
            (
                {"kind": "stripe_payout"},
                {"status": "pending"},
                {"amount_cents": 0},
                {"amount_cents": -5},
                {"evidence": "not json"},
                {"created_by": "robot"},
                {"leg_a_txn_id": None},
            )
        ):
            with pytest.raises(sqlite3.IntegrityError):
                _insert_link(conn, f"bad{idx}", **bad)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_link(conn, "orphan", leg_a_txn_id="missing")
        row = conn.execute("SELECT evidence, created_by FROM transfer_links WHERE id = 'ok'").fetchone()
        assert (row["evidence"], row["created_by"]) == ("{}", "detector")


def test_sync_changelog_rows_on_insert_update_delete(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path, session_id="local-test") as conn:
        _seed_txn(conn)
        conn.commit()
        _insert_link(conn, "l1")
        conn.commit()
        conn.execute("UPDATE transfer_links SET status = 'rejected' WHERE id = 'l1'")
        conn.commit()
        conn.execute("DELETE FROM transfer_links WHERE id = 'l1'")
        conn.commit()
        rows = conn.execute(
            "SELECT op, pk_json, new_json FROM _sync_changelog WHERE table_name = 'transfer_links' ORDER BY id"
        ).fetchall()
    ops = [r["op"] for r in rows]
    # The updated_at touch trigger may emit a follow-up UPDATE entry.
    assert ops[0] == "INSERT" and ops[-1] == "DELETE"
    assert "UPDATE" in ops and set(ops) == {"INSERT", "UPDATE", "DELETE"}
    assert all(json.loads(r["pk_json"]) == {"id": "l1"} for r in rows)
    assert json.loads(rows[0]["new_json"])["kind"] == "own_account"
    assert any(r["op"] == "UPDATE" and json.loads(r["new_json"])["status"] == "rejected" for r in rows)


def test_updated_at_trigger_and_cascade_on_txn_delete(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        _seed_txn(conn)
        _insert_link(conn, "l1")
        conn.execute("UPDATE transfer_links SET updated_at = '2000-01-01 00:00:00' WHERE id = 'l1'")
        conn.execute("UPDATE transfer_links SET status = 'review' WHERE id = 'l1'")
        assert conn.execute("SELECT updated_at FROM transfer_links WHERE id = 'l1'").fetchone()[0] != "2000-01-01 00:00:00"
        conn.execute("DELETE FROM transactions WHERE id = 't1'")
        assert conn.execute("SELECT COUNT(*) FROM transfer_links").fetchone()[0] == 0
