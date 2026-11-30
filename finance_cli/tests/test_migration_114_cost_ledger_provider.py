"""Migration 114 (cost_ledger provider CHECK opened to any non-empty provider) acceptance tests.

114 rebuilds ``cost_ledger`` to replace ``CHECK (provider IN ('claude', 'openai', 'plaid'))`` with
``CHECK (length(trim(provider)) > 0)``; provider normalization moves to ``finance_cli.cost_tracking``.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from finance_cli import cost_tracking, db
from finance_cli.cost_tracking import apply_migration_114, record_cost
from finance_cli.db import connect, initialize_database

COST_LEDGER_COLUMNS = (
    "id",
    "provider",
    "operation",
    "cost_usd6",
    "input_tokens",
    "output_tokens",
    "cache_creation_tokens",
    "cache_read_tokens",
    "model",
    "request_id",
    "is_estimated",
    "idempotency_key",
    "created_at",
    "is_byok",
    "allowance_debit_usd6",
    "credits_debit_usd6",
    "overflow_unattributed_usd6",
    "role",
    "job_id",
    "route",
    "credential_ref_hash",
    "unit_kind",
    "unit_id",
    "cost_known",
)
ATTRIBUTION_COLUMNS = (
    "role",
    "job_id",
    "route",
    "credential_ref_hash",
    "unit_kind",
    "unit_id",
    "cost_known",
)
COST_LEDGER_INDEXES = (
    "idx_cost_provider_created",
    "idx_cost_operation_created",
    "idx_cost_created",
    "idx_cost_ledger_role_job",
)
SYNC_TRIGGERS = tuple(f"_sync_log_cost_ledger_{op}" for op in ("insert", "update", "delete"))

_PRE_114_COST_LEDGER_DDL = """
CREATE TABLE cost_ledger_new (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    provider TEXT NOT NULL CHECK (provider IN ('claude', 'openai', 'plaid')),
    operation TEXT NOT NULL,
    cost_usd6 INTEGER NOT NULL,
    input_tokens INTEGER,
    output_tokens INTEGER,
    cache_creation_tokens INTEGER,
    cache_read_tokens INTEGER,
    model TEXT,
    request_id TEXT,
    is_estimated INTEGER NOT NULL DEFAULT 0,
    idempotency_key TEXT UNIQUE,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    is_byok INTEGER NOT NULL DEFAULT 0,
    allowance_debit_usd6 INTEGER NOT NULL DEFAULT 0,
    credits_debit_usd6 INTEGER NOT NULL DEFAULT 0,
    overflow_unattributed_usd6 INTEGER NOT NULL DEFAULT 0,
    role TEXT,
    job_id TEXT,
    route TEXT,
    credential_ref_hash TEXT,
    unit_kind TEXT,
    unit_id TEXT,
    cost_known INTEGER NOT NULL DEFAULT 1
)
"""

_INDEX_DDL = (
    "CREATE INDEX idx_cost_provider_created ON cost_ledger(provider, created_at)",
    "CREATE INDEX idx_cost_operation_created ON cost_ledger(operation, created_at)",
    "CREATE INDEX idx_cost_created ON cost_ledger(created_at)",
    "CREATE INDEX idx_cost_ledger_role_job ON cost_ledger(role, job_id)",
)


def _cost_ledger_columns(conn) -> list[str]:
    return [str(row[1]) for row in conn.execute("PRAGMA table_info(cost_ledger)").fetchall()]


def _cost_ledger_ddl(conn) -> str:
    row = conn.execute("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'cost_ledger'").fetchone()
    return str(row[0])


def _cost_ledger_indexes(conn) -> set[str]:
    return {
        str(row[0])
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'cost_ledger' AND name LIKE 'idx_%'"
        ).fetchall()
    }


def _cost_ledger_triggers(conn) -> set[str]:
    return {
        str(row[0])
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE '_sync_log_cost_ledger_%'"
        ).fetchall()
    }


def _cost_ledger_sequence(conn) -> int | None:
    row = conn.execute("SELECT seq FROM sqlite_sequence WHERE name = 'cost_ledger'").fetchone()
    return None if row is None else int(row[0])


def _all_rows(conn) -> list[tuple]:
    cols = ", ".join(COST_LEDGER_COLUMNS)
    return [tuple(row) for row in conn.execute(f"SELECT {cols} FROM cost_ledger ORDER BY id").fetchall()]


def _changelog_count(conn) -> int:
    return int(conn.execute("SELECT COUNT(*) FROM _sync_changelog").fetchone()[0])


def _revert_114(conn) -> None:
    """Return a migrated DB to its pre-114 shape (closed provider CHECK, 059 + 112 columns, 061 triggers)."""
    for name in SYNC_TRIGGERS:
        conn.execute(f'DROP TRIGGER IF EXISTS "{name}"')
    conn.execute("DROP TABLE IF EXISTS cost_ledger_new")
    conn.execute(_PRE_114_COST_LEDGER_DDL)
    cols = ", ".join(COST_LEDGER_COLUMNS)
    conn.execute(f"INSERT INTO cost_ledger_new ({cols}) SELECT {cols} FROM cost_ledger ORDER BY id")
    conn.execute("DROP TABLE cost_ledger")
    conn.execute("ALTER TABLE cost_ledger_new RENAME TO cost_ledger")
    for statement in _INDEX_DDL:
        conn.execute(statement)
    db._create_sync_changelog_trigger_set(conn, "cost_ledger")
    conn.execute("DELETE FROM schema_version WHERE version = 114")
    conn.commit()


def _latest_cost_ledger_changelog(conn) -> dict:
    row = conn.execute(
        """
        SELECT op, pk_json, old_json, new_json
          FROM _sync_changelog
         WHERE table_name = 'cost_ledger'
         ORDER BY id DESC
         LIMIT 1
        """
    ).fetchone()
    return {
        "op": row[0],
        "pk": json.loads(row[1]),
        "old": json.loads(row[2]) if row[2] else None,
        "new": json.loads(row[3]) if row[3] else None,
    }


def _insert_full_row(conn, **values) -> None:
    columns = ", ".join(values)
    placeholders = ", ".join("?" for _ in values)
    conn.execute(f"INSERT INTO cost_ledger ({columns}) VALUES ({placeholders})", tuple(values.values()))


def _seed_rows(conn) -> None:
    _insert_full_row(
        conn,
        id=1,
        provider="claude",
        operation="chat",
        cost_usd6=1234,
        input_tokens=10,
        output_tokens=5,
        cache_creation_tokens=3,
        cache_read_tokens=2,
        model="claude-sonnet-x",
        request_id="req-1",
        is_estimated=1,
        idempotency_key="key-1",
        created_at="2026-01-02 03:04:05",
        is_byok=1,
        allowance_debit_usd6=100,
        credits_debit_usd6=200,
        overflow_unattributed_usd6=300,
        role="advisor",
        job_id="job-1",
        route="anthropic/claude-sonnet-x",
        credential_ref_hash="abcdef0123456789",
        unit_kind="job",
        unit_id="unit-1",
        cost_known=0,
    )
    _insert_full_row(
        conn,
        id=2,
        provider="plaid",
        operation="transactions_sync",
        cost_usd6=0,
        input_tokens=None,
        output_tokens=None,
        cache_creation_tokens=None,
        cache_read_tokens=None,
        model=None,
        request_id="req-2",
        is_estimated=0,
        idempotency_key="key-2",
        created_at="2026-02-03 04:05:06",
        is_byok=0,
        allowance_debit_usd6=7,
        credits_debit_usd6=8,
        overflow_unattributed_usd6=9,
        role="driver",
        job_id="job-2",
        route="plaid/transactions",
        credential_ref_hash="0123456789abcdef",
        unit_kind="item",
        unit_id="unit-2",
        cost_known=1,
    )
    _insert_full_row(
        conn,
        id=3,
        provider="openai",
        operation="chat",
        cost_usd6=55,
        request_id="req-3",
        idempotency_key="key-3",
    )


def test_114_is_in_plan_range_and_reserved() -> None:
    result = db.validate_migration_ranges()
    assert result["ok"] is True
    assert 114 in result["versions"]
    assert db.MIGRATION_PLAN_RANGES["cost-ledger-completeness"] == (114, 115)
    assert db.RESERVED_MIGRATION_ASSIGNMENTS[114] == "114_cost_ledger_provider_open.sql"


def test_114_rebuilds_provider_check_to_non_empty(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        migrated_ddl = _cost_ledger_ddl(conn).lower()
        _revert_114(conn)
        reverted_ddl = _cost_ledger_ddl(conn).lower()
        assert "provider in (" in reverted_ddl
        with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
            conn.execute("INSERT INTO cost_ledger (provider, operation, cost_usd6) VALUES ('unknown:google', 'x', 5)")
        conn.rollback()

        apply_migration_114(conn)
        conn.commit()
        rebuilt_ddl = _cost_ledger_ddl(conn).lower()

    for ddl in (migrated_ddl, rebuilt_ddl):
        assert "length(trim(provider)) > 0" in ddl
        assert "provider in (" not in ddl


def test_114_preserves_rows_autoincrement_sequence_uniqueness_indexes_and_columns(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        _revert_114(conn)
        assert 114 not in {int(row[0]) for row in conn.execute("SELECT version FROM schema_version").fetchall()}
        _seed_rows(conn)
        conn.execute("DELETE FROM cost_ledger WHERE id = 3")
        conn.commit()
        assert _cost_ledger_sequence(conn) == 3
        assert conn.execute("SELECT MAX(id) FROM cost_ledger").fetchone()[0] == 2
        before = _all_rows(conn)
        assert [row[0] for row in before] == [1, 2]
        changelog_before = _changelog_count(conn)

        apply_migration_114(conn)
        conn.commit()

        after = _all_rows(conn)
        assert after == before
        assert _changelog_count(conn) == changelog_before

        assert tuple(_cost_ledger_columns(conn)) == COST_LEDGER_COLUMNS
        assert len(_cost_ledger_columns(conn)) == 24
        assert _cost_ledger_indexes(conn) == set(COST_LEDGER_INDEXES)
        assert _cost_ledger_triggers(conn) == set(SYNC_TRIGGERS)
        assert _cost_ledger_sequence(conn) == 3
        ddl = _cost_ledger_ddl(conn).lower()
        assert "length(trim(provider)) > 0" in ddl
        assert "provider in (" not in ddl

        cursor = conn.execute(
            "INSERT INTO cost_ledger (provider, operation, cost_usd6, idempotency_key) VALUES ('openai', 'chat', 9, 'key-4')"
        )
        assert int(cursor.lastrowid) == 4
        assert conn.execute("SELECT id FROM cost_ledger WHERE idempotency_key = 'key-4'").fetchone()[0] == 4

        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO cost_ledger (provider, operation, cost_usd6, idempotency_key) VALUES ('openai', 'chat', 1, 'key-1')"
            )
        conn.rollback()


def test_114_admits_unknown_providers_and_rejects_empty_or_whitespace_provider(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        _revert_114(conn)
        apply_migration_114(conn)
        conn.commit()

    record_cost(db_path, "google", "probe", 5)
    record_cost(db_path, "anthropic", "probe", 5)

    with connect(db_path) as conn:
        google = conn.execute(
            "SELECT provider, cost_known, cost_usd6 FROM cost_ledger WHERE provider = 'unknown:google'"
        ).fetchall()
        claude = conn.execute(
            "SELECT provider, cost_known, cost_usd6 FROM cost_ledger WHERE provider = 'claude'"
        ).fetchall()
        assert [tuple(row) for row in google] == [("unknown:google", 0, 5)]
        assert [tuple(row) for row in claude] == [("claude", 1, 5)]

        conn.execute("INSERT INTO cost_ledger (provider, operation, cost_usd6) VALUES ('unknown:ollama', 'probe', 0)")
        assert (
            conn.execute("SELECT COUNT(*) FROM cost_ledger WHERE provider = 'unknown:ollama'").fetchone()[0] == 1
        )

        for blank in ("", "   "):
            with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
                conn.execute(
                    "INSERT INTO cost_ledger (provider, operation, cost_usd6) VALUES (?, 'probe', 0)",
                    (blank,),
                )
        conn.commit()


def test_114_apply_is_idempotent(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        _revert_114(conn)
        _seed_rows(conn)
        conn.execute("DELETE FROM cost_ledger WHERE id = 3")
        conn.commit()

        apply_migration_114(conn)
        conn.commit()
        rows_once = _all_rows(conn)
        columns_once = _cost_ledger_columns(conn)
        indexes_once = _cost_ledger_indexes(conn)
        triggers_once = _cost_ledger_triggers(conn)
        sequence_once = _cost_ledger_sequence(conn)
        ddl_once = _cost_ledger_ddl(conn)
        changelog_once = _changelog_count(conn)

        apply_migration_114(conn)
        conn.commit()

        assert _all_rows(conn) == rows_once
        assert len(rows_once) == 2
        assert _cost_ledger_columns(conn) == columns_once
        assert tuple(columns_once) == COST_LEDGER_COLUMNS
        assert _cost_ledger_indexes(conn) == indexes_once == set(COST_LEDGER_INDEXES)
        assert _cost_ledger_triggers(conn) == triggers_once == set(SYNC_TRIGGERS)
        assert _cost_ledger_sequence(conn) == sequence_once == 3
        assert _cost_ledger_ddl(conn) == ddl_once
        assert _changelog_count(conn) == changelog_once
        assert conn.execute("SELECT COUNT(*) FROM sqlite_master WHERE name = 'cost_ledger_new'").fetchone()[0] == 0


def test_114_sync_triggers_emit_attribution_columns_and_cost_known(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        _revert_114(conn)
        apply_migration_114(conn)
        conn.commit()
        trigger_sql = {
            str(row[0]): str(row[1])
            for row in conn.execute(
                "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND name LIKE '_sync_log_cost_ledger_%'"
            ).fetchall()
        }
    assert set(trigger_sql) == set(SYNC_TRIGGERS)
    for sql in trigger_sql.values():
        for column in ATTRIBUTION_COLUMNS:
            assert f"'{column}'" in sql

    with connect(db_path, session_id="install-114") as conn:
        cursor = conn.execute(
            """
            INSERT INTO cost_ledger (
                provider, operation, cost_usd6, request_id, role, job_id, route,
                credential_ref_hash, unit_kind, unit_id, cost_known
            )
            VALUES ('unknown:google', 'agent_advisor', 0, 'req-114', 'advisor', 'job-1', 'google/gemini-x',
                    'abcdef0123456789', 'job', 'unit-1', 0)
            """
        )
        row_id = int(cursor.lastrowid)
        inserted = _latest_cost_ledger_changelog(conn)
        conn.execute("UPDATE cost_ledger SET cost_known = 1, role = 'driver' WHERE id = ?", (row_id,))
        updated = _latest_cost_ledger_changelog(conn)
        conn.execute("DELETE FROM cost_ledger WHERE id = ?", (row_id,))
        deleted = _latest_cost_ledger_changelog(conn)
        conn.commit()

    assert inserted["op"] == "INSERT"
    assert inserted["pk"] == {"id": row_id}
    assert inserted["new"]["provider"] == "unknown:google"
    assert inserted["new"]["role"] == "advisor"
    assert inserted["new"]["job_id"] == "job-1"
    assert inserted["new"]["route"] == "google/gemini-x"
    assert inserted["new"]["credential_ref_hash"] == "abcdef0123456789"
    assert inserted["new"]["unit_kind"] == "job"
    assert inserted["new"]["unit_id"] == "unit-1"
    assert inserted["new"]["cost_known"] == 0
    assert updated["op"] == "UPDATE"
    assert updated["old"]["provider"] == "unknown:google"
    assert updated["old"]["cost_known"] == 0
    assert updated["old"]["role"] == "advisor"
    assert updated["new"]["cost_known"] == 1
    assert updated["new"]["role"] == "driver"
    assert deleted["op"] == "DELETE"
    assert deleted["old"]["provider"] == "unknown:google"
    assert deleted["old"]["role"] == "driver"
    assert deleted["new"] is None


def test_114_stream_apply_does_not_relog_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        _revert_114(conn)
        apply_migration_114(conn)
        conn.commit()

    with connect(db_path, session_id="__STREAM__") as conn:
        conn.execute(
            """
            INSERT INTO cost_ledger (id, provider, operation, cost_usd6, request_id, role, cost_known)
            VALUES (77, 'unknown:google', 'agent_advisor', 0, 'req-stream', 'advisor', 0)
            """
        )
        count = conn.execute("SELECT COUNT(*) FROM _sync_changelog WHERE table_name = 'cost_ledger'").fetchone()[0]

    assert count == 0








def test_apply_migration_114_is_exported_for_db_and_tests() -> None:
    assert "apply_migration_114" in cost_tracking.__all__
