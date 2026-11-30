from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_connection, initialize_database

_NEW_COLUMNS = {
    "account_id",
    "section_key",
    "section_pages",
    "opening_balance_cents",
    "tieout_method",
    "tieout_json",
}

_LEGACY_INDEX_SQL = (
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_import_batches_hash_backend "
    "ON import_batches(file_hash_sha256, bank_parser) "
    "WHERE file_hash_sha256 IS NOT NULL AND bank_parser IS NOT NULL"
)


def _revert_to_pre_100(conn) -> None:
    """Strip migration 100 so initialize_database() / the migration job re-applies it."""
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_import_batches_{op}"')
    conn.execute("DROP INDEX IF EXISTS idx_import_batches_hash_backend")
    for column in sorted(_NEW_COLUMNS):
        conn.execute(f"ALTER TABLE import_batches DROP COLUMN {column}")
    conn.execute(_LEGACY_INDEX_SQL)
    conn.execute("DELETE FROM schema_version WHERE version = 100")
    conn.commit()


def _insert_batch(conn, batch_id: str, *, file_hash: str = "hash-1", parser: str = "ai:test", **extra) -> None:
    columns = {
        "id": batch_id,
        "source_type": "pdf",
        "file_path": f"/tmp/{batch_id}.pdf",
        "file_hash_sha256": file_hash,
        "bank_parser": parser,
        **extra,
    }
    conn.execute(
        f"INSERT INTO import_batches ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
        tuple(columns.values()),
    )


def _columns(conn) -> set[str]:
    return {str(row[1]) for row in conn.execute("PRAGMA table_info(import_batches)").fetchall()}


def test_fresh_db_has_tieout_columns_and_section_aware_unique_index(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    assert db_module.SCHEMA_VERSION >= 100
    with connect(db_path) as conn:
        versions = {int(row["version"]) for row in conn.execute("SELECT version FROM schema_version").fetchall()}
        assert 100 in versions
        assert _NEW_COLUMNS <= _columns(conn)

        index_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_import_batches_hash_backend'"
        ).fetchone()["sql"]
        assert "IFNULL(section_key, '')" in index_sql

        _insert_batch(conn, "b_s1", section_key="s1", section_pages="1-2")
        _insert_batch(conn, "b_s2", section_key="s2", section_pages="3-4")
        with pytest.raises(sqlite3.IntegrityError):
            _insert_batch(conn, "b_s1_dup", section_key="s1")
        conn.rollback()

        # Unsectioned (NULL) batches still collide on (hash, parser).
        _insert_batch(conn, "b_plain", file_hash="hash-2")
        with pytest.raises(sqlite3.IntegrityError):
            _insert_batch(conn, "b_plain_dup", file_hash="hash-2")
        conn.rollback()

        # Different parser with the same hash stays legal.
        _insert_batch(conn, "b_other_parser", file_hash="hash-2", parser="azure:model")
        conn.commit()


def test_upgrade_adds_columns_swaps_index_and_preserves_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_batch(conn, "legacy_row", file_hash="hash-legacy", reconcile_status="no_totals")
        _revert_to_pre_100(conn)
        assert _columns(conn).isdisjoint(_NEW_COLUMNS)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_batch(conn, "legacy_dup", file_hash="hash-legacy")
        conn.rollback()

    initialize_database(db_path)
    with connect(db_path) as conn:
        assert _NEW_COLUMNS <= _columns(conn)
        row = conn.execute(
            "SELECT reconcile_status, section_key, tieout_json FROM import_batches WHERE id = 'legacy_row'"
        ).fetchone()
        assert row["reconcile_status"] == "no_totals"
        assert row["section_key"] is None
        assert row["tieout_json"] is None

        _insert_batch(conn, "legacy_section", file_hash="hash-legacy", section_key="s2")
        with pytest.raises(sqlite3.IntegrityError):
            _insert_batch(conn, "legacy_null_dup", file_hash="hash-legacy")
        conn.rollback()


def test_sync_changelog_triggers_emit_tieout_columns(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _revert_to_pre_100(conn)
    initialize_database(db_path)
    with connect(db_path, session_id="local-test") as conn:
        triggers = {
            str(row["name"])
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'trigger'").fetchall()
        }
        assert {f"_sync_log_import_batches_{op}" for op in ("insert", "update", "delete")} <= triggers

        _insert_batch(conn, "b_trig", section_key="s1")
        conn.execute(
            "UPDATE import_batches SET opening_balance_cents = 120000, tieout_method = 'printed_summary' "
            "WHERE id = 'b_trig'"
        )
        conn.commit()
        rows = conn.execute(
            "SELECT op, old_json, new_json FROM _sync_changelog WHERE table_name = 'import_batches' "
            "AND pk_json = ? ORDER BY id",
            (json.dumps({"id": "b_trig"}, separators=(",", ":")),),
        ).fetchall()
    assert [row["op"] for row in rows] == ["INSERT", "UPDATE"]
    insert_new = json.loads(rows[0]["new_json"])
    assert _NEW_COLUMNS <= set(insert_new)
    assert insert_new["section_key"] == "s1"
    update_old = json.loads(rows[1]["old_json"])
    update_new = json.loads(rows[1]["new_json"])
    assert update_old["opening_balance_cents"] is None
    assert update_new["opening_balance_cents"] == 120000
    assert update_new["tieout_method"] == "printed_summary"


def test_repair_reapplies_when_version_row_present_but_columns_missing(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _revert_to_pre_100(conn)
        conn.execute(
            "INSERT INTO schema_version (version, description) VALUES (100, '100_import_batch_tieout.sql')"
        )
        conn.commit()

    initialize_database(db_path)
    with connect(db_path) as conn:
        assert _NEW_COLUMNS <= _columns(conn)
        index_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_import_batches_hash_backend'"
        ).fetchone()["sql"]
        assert "section_key" in index_sql


def test_migration_is_idempotent(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        db_module._apply_import_batch_tieout_migration(conn)
        db_module._apply_import_batch_tieout_migration(conn)
        conn.commit()
        assert _NEW_COLUMNS <= _columns(conn)

def test_initialize_connection_on_migrated_db_leaves_no_open_transaction(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    conn = connect(db_path)
    try:
        initialize_connection(conn)
        assert conn.in_transaction is False
        # A second initialization is also transaction-clean.
        initialize_connection(conn)
        assert conn.in_transaction is False
    finally:
        conn.close()


def test_repair_backfills_stripe_legacy_inactive_reason(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO transactions (id, dedupe_key, date, description, amount_cents, source, is_active, notes) "
            "VALUES ('stripe_loser', 'dk:stripe_loser', '2025-01-15', 'Payout', 100, 'manual', 0, "
            "'Deduped: Stripe payout po_123')"
        )
        conn.execute(
            "INSERT INTO transactions (id, dedupe_key, date, description, amount_cents, source, is_active, notes, "
            "inactive_reason) VALUES ('user_row', 'dk:user_row', '2025-01-15', 'Hidden', 100, 'manual', 0, "
            "'Deduped: Stripe payout po_456', 'user')"
        )
        conn.commit()
        assert conn.execute(
            "SELECT inactive_reason FROM transactions WHERE id = 'stripe_loser'"
        ).fetchone()["inactive_reason"] is None

    initialize_database(db_path)
    with connect(db_path) as conn:
        reasons = {
            row["id"]: row["inactive_reason"]
            for row in conn.execute("SELECT id, inactive_reason FROM transactions").fetchall()
        }
    assert reasons["stripe_loser"] == "stripe_legacy"
    assert reasons["user_row"] == "user"



