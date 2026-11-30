from __future__ import annotations

import json
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_connection, initialize_database


def _revert_to_pre_102(conn, *, keep_version: bool = False) -> None:
    for op in ("insert", "update", "delete"):
        conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_plaid_items_{op}"')
    conn.execute("ALTER TABLE plaid_items DROP COLUMN link_days_requested")
    # Recreate the old triggers, so migration 102 must replace their payloads.
    db_module._create_sync_changelog_trigger_set(conn, "plaid_items")
    if not keep_version:
        conn.execute("DELETE FROM schema_version WHERE version = 102")
    conn.commit()


def _insert_item(conn, item_id: str) -> None:
    conn.execute(
        "INSERT INTO plaid_items (id, plaid_item_id, institution_name, status) VALUES (?, ?, 'Test Bank', 'active')",
        (item_id, f"plaid-{item_id}"),
    )


def test_fresh_db_has_nullable_link_days_requested_and_sync_triggers(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(row[0]) for row in conn.execute("SELECT version FROM schema_version").fetchall()}
        column = next(
            row for row in conn.execute("PRAGMA table_info(plaid_items)").fetchall()
            if row[1] == "link_days_requested"
        )
        triggers = {
            row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'plaid_items'"
            ).fetchall()
        }
        _insert_item(conn, "unknown")
        assert conn.execute("SELECT link_days_requested FROM plaid_items WHERE id = 'unknown'").fetchone()[0] is None
    assert 102 in versions
    assert max(versions) == db_module.SCHEMA_VERSION
    assert column[2] == "INTEGER"
    assert column[3] == 0  # Nullable: legacy history windows must not be invented.
    assert column[4] is None  # No default, including for future unknown items.
    assert {f"_sync_log_plaid_items_{op}" for op in ("insert", "update", "delete")} <= triggers


@pytest.mark.parametrize("keep_version", [False, True], ids=["pending-upgrade", "invariant-repair"])
def test_upgrade_preserves_legacy_null_and_repairs_missing_column(
    tmp_path: Path, keep_version: bool
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _revert_to_pre_102(conn, keep_version=keep_version)
        _insert_item(conn, "legacy")
        conn.commit()

    initialize_database(db_path)
    with connect(db_path, session_id="local-test") as conn:
        assert conn.execute("SELECT link_days_requested FROM plaid_items WHERE id = 'legacy'").fetchone()[0] is None
        assert conn.execute("SELECT COUNT(*) FROM schema_version WHERE version = 102").fetchone()[0] == 1
        conn.execute("UPDATE plaid_items SET link_days_requested = 365 WHERE id = 'legacy'")
        conn.commit()
        row = conn.execute(
            "SELECT old_json, new_json FROM _sync_changelog WHERE table_name = 'plaid_items' "
            "AND op = 'UPDATE' ORDER BY id DESC LIMIT 1"
        ).fetchone()
        assert json.loads(row[0])["link_days_requested"] is None
        assert json.loads(row[1])["link_days_requested"] == 365


def test_upgrade_refreshes_insert_update_delete_changelog_payloads(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _revert_to_pre_102(conn)
    initialize_database(db_path)

    with connect(db_path, session_id="local-test") as conn:
        conn.execute(
            "INSERT INTO plaid_items (id, plaid_item_id, institution_name, status, link_days_requested) "
            "VALUES ('history', 'plaid-history', 'Test Bank', 'active', 730)"
        )
        conn.execute("UPDATE plaid_items SET link_days_requested = 365 WHERE id = 'history'")
        conn.execute("DELETE FROM plaid_items WHERE id = 'history'")
        conn.commit()
        rows = conn.execute(
            "SELECT op, old_json, new_json FROM _sync_changelog WHERE table_name = 'plaid_items' "
            "AND pk_json = ? ORDER BY id",
            (json.dumps({"id": "history"}, separators=(",", ":")),),
        ).fetchall()
    assert [row[0] for row in rows] == ["INSERT", "UPDATE", "DELETE"]
    assert rows[0][1] is None
    assert json.loads(rows[0][2])["link_days_requested"] == 730
    assert json.loads(rows[1][1])["link_days_requested"] == 730
    assert json.loads(rows[1][2])["link_days_requested"] == 365
    assert json.loads(rows[2][1])["link_days_requested"] == 365
    assert rows[2][2] is None


def test_migration_is_idempotent_and_preserves_actual_requested_values(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_item(conn, "unknown")
        _insert_item(conn, "known")
        conn.execute("UPDATE plaid_items SET link_days_requested = 365 WHERE id = 'known'")
        conn.commit()
        db_module._apply_plaid_days_requested_migration(conn)
        db_module._apply_plaid_days_requested_migration(conn)
        conn.commit()
        values = dict(conn.execute("SELECT id, link_days_requested FROM plaid_items").fetchall())
    assert values == {"unknown": None, "known": 365}


def test_healthy_invariant_repair_checks_column_without_ddl_or_transaction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    def unexpected_apply(_conn) -> None:
        pytest.fail("healthy migration 102 must not reapply DDL during invariant repair")

    monkeypatch.setattr(db_module, "_apply_plaid_days_requested_migration", unexpected_apply)
    with connect(db_path) as conn:
        statements: list[str] = []
        conn.set_trace_callback(statements.append)
        try:
            db_module._repair_special_migration_invariants(conn)
        finally:
            conn.set_trace_callback(None)
        assert not conn.in_transaction
    assert any("PRAGMA table_info(plaid_items)" in sql for sql in statements)
    assert not any(
        sql.lstrip().upper().startswith(("ALTER ", "CREATE ", "DROP ", "BEGIN", "INSERT ", "UPDATE ", "DELETE "))
        for sql in statements
    )


def test_initialize_connection_on_migrated_db_leaves_no_open_transaction(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    conn = connect(db_path)
    try:
        initialize_connection(conn)
        assert not conn.in_transaction
        initialize_connection(conn)
        assert not conn.in_transaction
    finally:
        conn.close()



