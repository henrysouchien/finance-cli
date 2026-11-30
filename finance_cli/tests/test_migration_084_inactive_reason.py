from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_database

_REASONS = ("user", "dedup", "split_parent", "plaid_removed", "stripe_legacy")


def _revert_to_pre_084(conn) -> None:
    """Strip migration 084 so initialize_database() re-applies it."""
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_transactions_{op}"')
    conn.execute("ALTER TABLE transactions DROP COLUMN inactive_reason")
    conn.execute("DELETE FROM schema_version WHERE version = 84")
    conn.commit()


def _insert_txn(conn, txn_id: str, *, is_active: int = 0, notes: str | None = None, **extra) -> None:
    columns = {
        "id": txn_id,
        "dedupe_key": f"dedupe:{txn_id}",
        "date": "2025-01-15",
        "description": f"Txn {txn_id}",
        "amount_cents": -1000,
        "source": "manual",
        "is_active": is_active,
        "notes": notes,
        **extra,
    }
    conn.execute(
        f"INSERT INTO transactions ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
        tuple(columns.values()),
    )


def test_fresh_db_has_inactive_reason_column_and_check(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    assert db_module.SCHEMA_VERSION >= 84
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
        assert 84 in versions
        columns = {r["name"] for r in conn.execute("PRAGMA table_info(transactions)").fetchall()}
        assert "inactive_reason" in columns
        for index, reason in enumerate(_REASONS):
            _insert_txn(conn, f"ok_{index}", inactive_reason=reason)
        _insert_txn(conn, "ok_null", is_active=1)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_txn(conn, "bad", inactive_reason="dedup_loser")
        conn.rollback()
        triggers = {r["name"] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()}
    assert {f"_sync_log_transactions_{op}" for op in ("insert", "update", "delete")} <= triggers


def test_upgrade_backfills_legacy_inactive_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _revert_to_pre_084(conn)
        columns = {r["name"] for r in conn.execute("PRAGMA table_info(transactions)").fetchall()}
        assert "inactive_reason" not in columns

        _insert_txn(conn, "split_grp", split_group_id="grp-1")
        _insert_txn(conn, "split_blank_grp", split_group_id="   ", notes="plain")
        _insert_txn(conn, "split_with_children")
        _insert_txn(conn, "child_a", is_active=1, parent_transaction_id="split_with_children")
        _insert_txn(conn, "xfmt", notes="imported | cross-format-dedup: kept abc (plaid)")
        _insert_txn(conn, "same_src", notes="same-source-dedup")
        _insert_txn(conn, "stripe_a", notes="stripe_payout_dedup:po_1")
        _insert_txn(conn, "stripe_b", notes="stripe-payout-dedup po_2")
        _insert_txn(conn, "stripe_c", notes="Deduped: Stripe payout po_3")
        _insert_txn(conn, "split_wins", split_group_id="grp-2", notes="cross-format-dedup: kept zzz")
        _insert_txn(conn, "other_inactive", notes="user removed it")
        _insert_txn(conn, "active_with_dedup_note", is_active=1, notes="cross-format-dedup: stale note")
        conn.commit()

    initialize_database(db_path)
    with connect(db_path) as conn:
        reasons = {
            r["id"]: r["inactive_reason"]
            for r in conn.execute("SELECT id, inactive_reason FROM transactions").fetchall()
        }
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
    assert 84 in versions
    assert reasons["split_grp"] == "split_parent"
    assert reasons["split_with_children"] == "split_parent"
    assert reasons["xfmt"] == "dedup"
    assert reasons["same_src"] == "dedup"
    assert reasons["stripe_a"] == "stripe_legacy"
    assert reasons["stripe_b"] == "stripe_legacy"
    assert reasons["stripe_c"] == "stripe_legacy"
    assert reasons["split_wins"] == "split_parent"
    # Untouched: no matching signal, blank split group, or still active.
    assert reasons["split_blank_grp"] is None
    assert reasons["other_inactive"] is None
    assert reasons["child_a"] is None
    assert reasons["active_with_dedup_note"] is None


def test_backfill_does_not_overwrite_existing_reason(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_txn(conn, "keep_user", notes="cross-format-dedup: kept x", inactive_reason="user")
        conn.commit()
        db_module._apply_inactive_reason_migration(conn)
        conn.commit()
        row = conn.execute("SELECT inactive_reason FROM transactions WHERE id = 'keep_user'").fetchone()
    assert row["inactive_reason"] == "user"


def test_sync_changelog_triggers_emit_inactive_reason(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _revert_to_pre_084(conn)
    initialize_database(db_path)
    with connect(db_path, session_id="local-test") as conn:
        _insert_txn(conn, "t_trig", is_active=1)
        conn.execute("UPDATE transactions SET is_active = 0, inactive_reason = 'dedup' WHERE id = 't_trig'")
        conn.commit()
        rows = conn.execute(
            "SELECT op, old_json, new_json FROM _sync_changelog WHERE table_name = 'transactions' "
            "AND pk_json = ? ORDER BY id",
            (json.dumps({"id": "t_trig"}, separators=(",", ":")),),
        ).fetchall()
    assert [r["op"] for r in rows] == ["INSERT", "UPDATE"]
    assert "inactive_reason" in json.loads(rows[0]["new_json"])
    update_old = json.loads(rows[1]["old_json"])
    update_new = json.loads(rows[1]["new_json"])
    assert update_old["inactive_reason"] is None
    assert update_new["inactive_reason"] == "dedup"


def test_repair_reapplies_when_version_row_present_but_column_missing(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        for op in ("insert", "update", "delete"):
            conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_transactions_{op}"')
        conn.execute("ALTER TABLE transactions DROP COLUMN inactive_reason")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        columns = {r["name"] for r in conn.execute("PRAGMA table_info(transactions)").fetchall()}
    assert "inactive_reason" in columns



