"""Migration 112 (cost_ledger attribution columns) acceptance tests (H5).

Migration 110 (agent_artifacts) is owned by Phase 4 H10; this file covers the 110-112 plan range
only for the shared range guard and the 112 cost_ledger attribution contract.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from finance_cli import cost_tracking, db
from finance_cli.cost_tracking import apply_migration_112
from finance_cli.db import connect, initialize_database

ATTRIBUTION_COLUMNS = (
    "role",
    "job_id",
    "route",
    "credential_ref_hash",
    "unit_kind",
    "unit_id",
    "cost_known",
)
SYNC_TRIGGERS = tuple(f"_sync_log_cost_ledger_{op}" for op in ("insert", "update", "delete"))


def _cost_ledger_columns(conn) -> list[str]:
    return [str(row[1]) for row in conn.execute("PRAGMA table_info(cost_ledger)").fetchall()]


def _revert_112(conn) -> None:
    """Return a migrated DB to its pre-112 shape (061 triggers stay absent until 112 re-applies)."""
    for name in SYNC_TRIGGERS:
        conn.execute(f'DROP TRIGGER IF EXISTS "{name}"')
    conn.execute("DROP INDEX IF EXISTS idx_cost_ledger_role_job")
    for column in reversed(ATTRIBUTION_COLUMNS):
        conn.execute(f'ALTER TABLE cost_ledger DROP COLUMN "{column}"')
    conn.execute("DELETE FROM schema_version WHERE version = 112")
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


def test_112_is_in_plan_range_and_strictly_cost_ledger() -> None:
    result = db.validate_migration_ranges()
    assert 112 in result["versions"]
    assert result["ranges"]["05-harness-agent-gateway"] == (110, 112)
    migration = Path(db._migration_dir()) / "112_cost_ledger_attribution.sql"
    text = migration.read_text(encoding="utf-8").lower()
    assert "cost_ledger" in text
    assert "agent_roles" not in text
    assert "agent_advisories" not in text
    assert "create table" not in text
    assert "cost_ledger attribution columns only" in db.RESERVED_MIGRATION_ASSIGNMENTS[112]


def test_112_adds_only_cost_ledger_columns_no_roles_or_advisories_tables(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        columns = _cost_ledger_columns(conn)
        tables = {
            str(row[0]) for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
        }
        applied = {int(row[0]) for row in conn.execute("SELECT version FROM schema_version").fetchall()}

    assert 112 in applied
    for column in ATTRIBUTION_COLUMNS:
        assert column in columns
    assert "agent_roles" not in tables
    assert "agent_advisories" not in tables


def test_112_preserves_existing_cost_ledger_rows_and_defaults_cost_known(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        _revert_112(conn)
        assert not set(ATTRIBUTION_COLUMNS) & set(_cost_ledger_columns(conn))
        conn.execute(
            """
            INSERT INTO cost_ledger (provider, operation, cost_usd6, input_tokens, output_tokens, request_id, idempotency_key)
            VALUES ('claude', 'chat', 1234, 10, 5, 'req-legacy-1', 'legacy-1'),
                   ('plaid', 'transactions_sync', 0, 0, 0, 'req-legacy-2', 'legacy-2')
            """
        )
        conn.commit()
        before = [
            tuple(row)
            for row in conn.execute(
                "SELECT id, provider, operation, cost_usd6, input_tokens, output_tokens, request_id, idempotency_key "
                "FROM cost_ledger ORDER BY id"
            ).fetchall()
        ]

        apply_migration_112(conn)
        conn.commit()

        after = [
            tuple(row)
            for row in conn.execute(
                "SELECT id, provider, operation, cost_usd6, input_tokens, output_tokens, request_id, idempotency_key "
                "FROM cost_ledger ORDER BY id"
            ).fetchall()
        ]
        attribution = conn.execute(
            "SELECT role, job_id, route, credential_ref_hash, unit_kind, unit_id, cost_known FROM cost_ledger ORDER BY id"
        ).fetchall()

    assert after == before
    assert len(after) == 2
    for row in attribution:
        assert tuple(row)[:6] == (None, None, None, None, None, None)
        assert row[6] == 1


def test_112_apply_is_idempotent(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        columns_before = _cost_ledger_columns(conn)
        apply_migration_112(conn)
        apply_migration_112(conn)
        conn.commit()
        columns_after = _cost_ledger_columns(conn)
        triggers = {
            str(row[0])
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE '_sync_log_cost_ledger_%'"
            ).fetchall()
        }

    assert columns_after == columns_before
    assert triggers == set(SYNC_TRIGGERS)


def test_112_extends_061_sync_triggers_to_emit_attribution_columns(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        _revert_112(conn)
        apply_migration_112(conn)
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

    with connect(db_path, session_id="install-112") as conn:
        cursor = conn.execute(
            """
            INSERT INTO cost_ledger (
                provider, operation, cost_usd6, request_id, role, job_id, route,
                credential_ref_hash, unit_kind, unit_id, cost_known
            )
            VALUES ('claude', 'agent_advisor', 0, 'req-112', 'advisor', 'job-1', 'anthropic/claude-haiku-5-5',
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
    assert inserted["new"]["role"] == "advisor"
    assert inserted["new"]["job_id"] == "job-1"
    assert inserted["new"]["route"] == "anthropic/claude-haiku-5-5"
    assert inserted["new"]["credential_ref_hash"] == "abcdef0123456789"
    assert inserted["new"]["unit_kind"] == "job"
    assert inserted["new"]["unit_id"] == "unit-1"
    assert inserted["new"]["cost_known"] == 0
    assert updated["op"] == "UPDATE"
    assert updated["old"]["cost_known"] == 0
    assert updated["old"]["role"] == "advisor"
    assert updated["new"]["cost_known"] == 1
    assert updated["new"]["role"] == "driver"
    assert deleted["op"] == "DELETE"
    assert deleted["old"]["role"] == "driver"
    assert deleted["new"] is None


def test_112_stream_apply_does_not_relog_attributed_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path, session_id="__STREAM__") as conn:
        conn.execute(
            """
            INSERT INTO cost_ledger (id, provider, operation, cost_usd6, request_id, role, cost_known)
            VALUES (77, 'claude', 'agent_advisor', 0, 'req-stream', 'advisor', 0)
            """
        )
        count = conn.execute(
            "SELECT COUNT(*) FROM _sync_changelog WHERE table_name = 'cost_ledger'"
        ).fetchone()[0]

    assert count == 0


def test_cost_known_defaults_to_one_and_provider_check_is_open_but_non_empty(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        conn.execute("INSERT INTO cost_ledger (provider, operation, cost_usd6) VALUES ('openai', 'x', 5)")
        assert conn.execute("SELECT cost_known FROM cost_ledger").fetchone()[0] == 1
        # 114 opened the closed provider list: any non-empty provider is admitted by the table schema.
        conn.execute("INSERT INTO cost_ledger (provider, operation, cost_usd6) VALUES ('anthropic', 'x', 5)")
        conn.execute("INSERT INTO cost_ledger (provider, operation, cost_usd6) VALUES ('unknown:google', 'x', 5)")
        for blank in ("", "   "):
            with pytest.raises(Exception, match="CHECK"):
                conn.execute("INSERT INTO cost_ledger (provider, operation, cost_usd6) VALUES (?, 'x', 5)", (blank,))





def test_apply_migration_112_is_exported_for_db_and_tests() -> None:
    assert "apply_migration_112" in cost_tracking.__all__
