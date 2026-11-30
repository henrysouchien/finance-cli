from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_connection, initialize_database

_TABLES = ("mileage_log", "contractors")
_ORIGINS = ("user", "seed", "demo")


def _insert_row(conn, table_name: str, row_id: str, **extra) -> None:
    if table_name == "mileage_log":
        values = {
            "id": row_id,
            "trip_date": "2025-01-15",
            "miles": 12.5,
            "destination": "Synthetic office",
            "business_purpose": "Synthetic client meeting",
            "tax_year": 2025,
            **extra,
        }
    else:
        assert table_name == "contractors"
        values = {"id": row_id, "name": "Synthetic Contractor", **extra}
    conn.execute(
        f"INSERT INTO {table_name} ({', '.join(values)}) "
        f"VALUES ({', '.join('?' for _ in values)})",
        tuple(values.values()),
    )


def _revert_to_pre_085(conn, *, tables=_TABLES, keep_version: bool = False) -> None:
    for table_name in tables:
        for op in ("insert", "update", "delete"):
            conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_{table_name}_{op}"')
        conn.execute(f"ALTER TABLE {table_name} DROP COLUMN data_origin")
        # Old trigger payloads must be replaced, not just created IF NOT EXISTS.
        db_module._create_sync_changelog_trigger_set(conn, table_name)
    if not keep_version:
        conn.execute("DELETE FROM schema_version WHERE version = 85")
    conn.commit()


def test_fresh_db_has_origin_defaults_constraints_and_sync_triggers(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        version = conn.execute(
            "SELECT description FROM schema_version WHERE version = 85"
        ).fetchone()
        assert version[0] == "085_data_origin.sql"
        assert conn.execute("SELECT MAX(version) FROM schema_version").fetchone()[0] == db_module.SCHEMA_VERSION
        assert "data_origin" not in db_module._table_columns(conn, "transactions")
        for table_name in _TABLES:
            column = next(
                row for row in conn.execute(f"PRAGMA table_info({table_name})").fetchall()
                if row["name"] == "data_origin"
            )
            assert column["type"] == "TEXT"
            assert column["notnull"] == 1
            assert column["dflt_value"] == "'user'"
            _insert_row(conn, table_name, "default")
            assert conn.execute(
                f"SELECT data_origin FROM {table_name} WHERE id = 'default'"
            ).fetchone()[0] == "user"
            for origin in _ORIGINS:
                _insert_row(conn, table_name, origin, data_origin=origin)
            triggers = {
                row[0] for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ?",
                    (table_name,),
                ).fetchall()
            }
            assert {f"_sync_log_{table_name}_{op}" for op in ("insert", "update", "delete")} <= triggers


@pytest.mark.parametrize("table_name", _TABLES)
@pytest.mark.parametrize("invalid_origin", ["unknown", "USER", "", None])
def test_origin_rejects_invalid_insert_and_update(
    tmp_path: Path, table_name: str, invalid_origin: str | None
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _insert_row(conn, table_name, "valid")
        conn.commit()
        with pytest.raises(sqlite3.IntegrityError):
            _insert_row(conn, table_name, "invalid", data_origin=invalid_origin)
        conn.rollback()
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                f"UPDATE {table_name} SET data_origin = ? WHERE id = 'valid'",
                (invalid_origin,),
            )
        conn.rollback()


def test_upgrade_from_pre_085_preserves_existing_user_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "finance.db"
    migrations = db_module._list_migrations()
    with monkeypatch.context() as patch:
        patch.setattr(db_module, "_list_migrations", lambda: [(v, p) for v, p in migrations if v < 85])
        initialize_database(db_path)
    with connect(db_path) as conn:
        for table_name in _TABLES:
            assert "data_origin" not in db_module._table_columns(conn, table_name)
            _insert_row(conn, table_name, "legacy")
        conn.commit()

    initialize_database(db_path)
    with connect(db_path) as conn:
        for table_name in _TABLES:
            assert conn.execute(
                f"SELECT data_origin FROM {table_name} WHERE id = 'legacy'"
            ).fetchone()[0] == "user"
        assert conn.execute("SELECT COUNT(*) FROM schema_version WHERE version = 85").fetchone()[0] == 1
        assert conn.execute("SELECT MAX(version) FROM schema_version").fetchone()[0] == db_module.SCHEMA_VERSION


@pytest.mark.parametrize("keep_version", [False, True], ids=["out-of-order-upgrade", "invariant-repair"])
@pytest.mark.parametrize("tables", [_TABLES, ("mileage_log",), ("contractors",)])
def test_upgrade_and_invariant_repair_handle_missing_columns_independently(
    tmp_path: Path, keep_version: bool, tables: tuple[str, ...]
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _revert_to_pre_085(conn, tables=tables, keep_version=keep_version)
        for table_name in _TABLES:
            extra = {} if table_name in tables else {"data_origin": "demo"}
            _insert_row(conn, table_name, "legacy", **extra)
        conn.commit()

    with connect(db_path) as conn:
        initialize_connection(conn)
        assert not conn.in_transaction
        initialize_connection(conn)
        assert not conn.in_transaction
    with connect(db_path, session_id="origin-test") as conn:
        assert conn.execute("SELECT COUNT(*) FROM schema_version WHERE version = 85").fetchone()[0] == 1
        for table_name in _TABLES:
            expected = "user" if table_name in tables else "demo"
            assert conn.execute(
                f"SELECT data_origin FROM {table_name} WHERE id = 'legacy'"
            ).fetchone()[0] == expected
            conn.execute(f"UPDATE {table_name} SET data_origin = 'seed' WHERE id = 'legacy'")
            row = conn.execute(
                "SELECT old_json, new_json FROM _sync_changelog "
                "WHERE table_name = ? AND op = 'UPDATE' ORDER BY id DESC LIMIT 1",
                (table_name,),
            ).fetchone()
            assert json.loads(row["old_json"])["data_origin"] == expected
            assert json.loads(row["new_json"])["data_origin"] == "seed"


@pytest.mark.parametrize("table_name", _TABLES)
def test_upgrade_regenerates_all_sync_changelog_payloads(tmp_path: Path, table_name: str) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _revert_to_pre_085(conn)
    initialize_database(db_path)

    with connect(db_path, session_id="origin-test") as conn:
        _insert_row(conn, table_name, "synced", data_origin="seed")
        conn.execute(f"UPDATE {table_name} SET data_origin = 'demo' WHERE id = 'synced'")
        conn.execute(f"DELETE FROM {table_name} WHERE id = 'synced'")
        conn.commit()
        rows = conn.execute(
            "SELECT op, old_json, new_json, origin_session_id FROM _sync_changelog "
            "WHERE table_name = ? AND pk_json = ? ORDER BY id",
            (table_name, json.dumps({"id": "synced"}, separators=(",", ":"))),
        ).fetchall()
    assert [row["op"] for row in rows] == ["INSERT", "UPDATE", "DELETE"]
    assert rows[0]["old_json"] is None
    assert json.loads(rows[0]["new_json"])["data_origin"] == "seed"
    assert json.loads(rows[1]["old_json"])["data_origin"] == "seed"
    assert json.loads(rows[1]["new_json"])["data_origin"] == "demo"
    assert json.loads(rows[2]["old_json"])["data_origin"] == "demo"
    assert rows[2]["new_json"] is None
    assert all(row["origin_session_id"] == "origin-test" for row in rows)


def test_migration_is_idempotent_when_columns_exist_but_version_is_missing(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        for table_name in _TABLES:
            for origin in _ORIGINS:
                _insert_row(conn, table_name, origin, data_origin=origin)
        conn.execute("DELETE FROM schema_version WHERE version = 85")
        conn.commit()

    initialize_database(db_path)
    initialize_database(db_path)
    with connect(db_path) as conn:
        db_module._apply_data_origin_migration(conn)
        db_module._apply_data_origin_migration(conn)
        conn.commit()
        for table_name in _TABLES:
            values = dict(conn.execute(f"SELECT id, data_origin FROM {table_name}").fetchall())
            assert values == {origin: origin for origin in _ORIGINS}
        assert conn.execute("SELECT COUNT(*) FROM schema_version WHERE version = 85").fetchone()[0] == 1


def test_085_can_land_before_084(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "finance.db"
    migrations = db_module._list_migrations()
    with monkeypatch.context() as patch:
        patch.setattr(db_module, "_list_migrations", lambda: [(v, p) for v, p in migrations if v != 84])
        initialize_database(db_path)
    with connect(db_path) as conn:
        assert "inactive_reason" not in db_module._table_columns(conn, "transactions")
        for table_name in _TABLES:
            _insert_row(conn, table_name, "before-084", data_origin="demo")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert "inactive_reason" in db_module._table_columns(conn, "transactions")
        for table_name in _TABLES:
            assert conn.execute(
                f"SELECT data_origin FROM {table_name} WHERE id = 'before-084'"
            ).fetchone()[0] == "demo"


def test_healthy_initialize_checks_both_columns_without_ddl_or_open_transaction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    def unexpected_apply(_conn) -> None:
        pytest.fail("healthy migration 085 must not reapply DDL during initialize")

    monkeypatch.setattr(db_module, "_apply_data_origin_migration", unexpected_apply)
    with connect(db_path) as conn:
        statements: list[str] = []
        conn.set_trace_callback(statements.append)
        try:
            db_module._repair_special_migration_invariants(conn)
            assert not conn.in_transaction
            initialize_connection(conn)
            assert not conn.in_transaction
            initialize_connection(conn)
            assert not conn.in_transaction
        finally:
            conn.set_trace_callback(None)
    for table_name in _TABLES:
        assert any(f"PRAGMA table_info({table_name})" in sql for sql in statements)
    assert not any(
        sql.lstrip().upper().startswith(("ALTER ", "CREATE ", "DROP ", "BEGIN", "INSERT ", "UPDATE ", "DELETE "))
        for sql in statements
    )


def test_085_is_in_x2_range_and_schema_head_remains_max_merged() -> None:
    result = db_module.validate_migration_ranges()
    assert result["ok"] is True
    assert 85 in result["versions"]
    assert result["ranges"]["01-ledger-classification"] == (80, 85)
    assert result["max_version"] == result["schema_version"] == db_module.SCHEMA_VERSION
    assert (85, db_module._migration_dir() / "085_data_origin.sql") in db_module._list_migrations()
