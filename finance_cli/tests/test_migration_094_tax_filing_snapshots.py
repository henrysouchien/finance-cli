from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import CHANGELOG_TABLES, REPLICATED_TABLES


@pytest.fixture()
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "finance.db"
    initialize_database(path)
    return path


def _insert_snapshot(conn, snapshot_id: str, **overrides) -> None:
    values = {
        "id": snapshot_id,
        "tax_year": 2025,
        "version": 1,
        "ledger_fingerprint": "ledger-fingerprint",
        "profile_fingerprint": "profile-fingerprint",
        "sha256": "a" * 64,
        "payload_json": '{"tax_year":2025}',
        "markdown": "# Filing export\n",
        "tables_used_json": '["transactions","tax_profile"]',
        "blockers_json": "[]",
    }
    values.update(overrides)
    columns = ", ".join(values)
    placeholders = ", ".join("?" for _ in values)
    conn.execute(
        f"INSERT INTO tax_filing_snapshots ({columns}) VALUES ({placeholders})",
        tuple(values.values()),
    )


def _triggers(conn) -> set[str]:
    return {
        row["name"]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'tax_filing_snapshots'"
        ).fetchall()
    }


def test_fresh_database_schema_indexes_and_replication_membership(db_path: Path) -> None:
    with connect(db_path) as conn:
        versions = {int(row["version"]) for row in conn.execute("SELECT version FROM schema_version")}
        columns = {row["name"]: row for row in conn.execute("PRAGMA table_info(tax_filing_snapshots)")}
        indexes = conn.execute("PRAGMA index_list(tax_filing_snapshots)").fetchall()
        unique_columns = [
            [row["name"] for row in conn.execute(f'PRAGMA index_info("{index["name"]}")')]
            for index in indexes if index["unique"]
        ]
        foreign_keys = conn.execute("PRAGMA foreign_key_list(tax_filing_snapshots)").fetchall()
        triggers = _triggers(conn)
        assert db_module._sync_changelog_pk_columns(conn, "tax_filing_snapshots") == ["id"]
    assert 94 in versions
    assert max(versions) == db_module.SCHEMA_VERSION
    assert set(columns) == {
        "id", "tax_year", "version", "ledger_fingerprint", "profile_fingerprint",
        "sha256", "payload_json", "markdown", "tables_used_json", "blockers_json",
        "frozen", "supersedes_id", "note", "blocker_override_reason", "created_by", "created_at",
    }
    assert columns["id"]["pk"] == 1
    assert columns["id"]["type"] == "TEXT"
    assert all(columns[name]["type"] == "INTEGER" for name in ("tax_year", "version", "frozen"))
    assert all(
        columns[name]["notnull"] == 1
        for name in (
            "tax_year", "version", "ledger_fingerprint", "profile_fingerprint", "sha256",
            "payload_json", "markdown", "tables_used_json", "blockers_json", "frozen",
            "created_by", "created_at",
        )
    )
    assert ["id"] in unique_columns
    assert ["tax_year", "version"] in unique_columns
    assert [(row["table"], row["from"], row["to"]) for row in foreign_keys] == [
        ("tax_filing_snapshots", "supersedes_id", "id")
    ]
    assert triggers == {
        f"_sync_log_tax_filing_snapshots_{op}" for op in ("insert", "update", "delete")
    }
    assert "tax_filing_snapshots" in REPLICATED_TABLES
    assert "tax_filing_snapshots" in CHANGELOG_TABLES
    assert "tax_filing_snapshots" in db_module._SYNC_CHANGELOG_TRACKED_TABLES
    assert db_module.RESERVED_MIGRATION_ASSIGNMENTS[94] == "094_tax_filing_snapshots.sql"
    assert db_module._SPECIAL_MIGRATION_INVARIANTS[94] == (
        "tax_filing_snapshots", db_module._apply_tax_filing_snapshots_migration,
    )
    assert db_module.validate_migration_ranges()["ok"] is True


@pytest.mark.parametrize("keep_version_row", [False, True], ids=["pending-at-head", "repair-at-head"])
def test_existing_schema_head_installs_or_repairs_snapshot_table(db_path: Path, keep_version_row: bool) -> None:
    with connect(db_path) as conn:
        assert conn.execute("SELECT MAX(version) FROM schema_version").fetchone()[0] == db_module.SCHEMA_VERSION
        conn.execute("DROP TABLE tax_filing_snapshots")
        if not keep_version_row:
            conn.execute("DELETE FROM schema_version WHERE version = 94")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert conn.execute("SELECT MAX(version) FROM schema_version").fetchone()[0] == db_module.SCHEMA_VERSION
        assert conn.execute("SELECT COUNT(*) FROM schema_version WHERE version = 94").fetchone()[0] == 1
        _insert_snapshot(conn, "repaired")
        assert conn.execute("SELECT frozen FROM tax_filing_snapshots WHERE id = 'repaired'").fetchone()[0] == 1
        assert _triggers(conn) == {
            f"_sync_log_tax_filing_snapshots_{op}" for op in ("insert", "update", "delete")
        }
        unique_indexes = [
            row for row in conn.execute("PRAGMA index_list(tax_filing_snapshots)") if row["unique"]
        ]
        assert len(unique_indexes) == 2


def test_snapshot_defaults_and_supersession_reference(db_path: Path) -> None:
    with connect(db_path) as conn:
        _insert_snapshot(conn, "original")
        _insert_snapshot(
            conn, "replacement", version=2, supersedes_id="original", note="Corrected source data",
            blocker_override_reason="Known discrepancy reviewed by user", created_by="reviewer",
        )
        rows = {
            row["id"]: row for row in conn.execute("SELECT * FROM tax_filing_snapshots ORDER BY version")
        }
        assert conn.execute("PRAGMA foreign_key_check(tax_filing_snapshots)").fetchall() == []
        assert conn.execute("SELECT datetime(?)", (rows["original"]["created_at"],)).fetchone()[0] is not None
    original = rows["original"]
    assert original["frozen"] == 1
    assert original["created_by"] == "user"
    assert original["supersedes_id"] is None
    assert original["note"] is None
    assert original["blocker_override_reason"] is None
    assert original["created_at"].endswith("Z")
    assert "T" in original["created_at"]
    replacement = rows["replacement"]
    assert replacement["supersedes_id"] == "original"
    assert replacement["note"] == "Corrected source data"
    assert replacement["blocker_override_reason"] == "Known discrepancy reviewed by user"
    assert replacement["created_by"] == "reviewer"


def test_primary_key_and_year_version_uniqueness(db_path: Path) -> None:
    with connect(db_path) as conn:
        _insert_snapshot(conn, "first")
        with pytest.raises(sqlite3.IntegrityError):
            _insert_snapshot(conn, "first", version=2)
        with pytest.raises(sqlite3.IntegrityError):
            _insert_snapshot(conn, "duplicate-version")
        _insert_snapshot(conn, "second", version=2)
        _insert_snapshot(conn, "another-year", tax_year=2026)
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("UPDATE tax_filing_snapshots SET version = 1 WHERE id = 'second'")
        assert conn.execute("SELECT COUNT(*) FROM tax_filing_snapshots").fetchone()[0] == 3


def test_snapshot_constraints_on_insert_and_update(db_path: Path) -> None:
    with connect(db_path) as conn:
        _insert_snapshot(conn, "valid")
        invalid_values = [
            {column: None}
            for column in (
                "tax_year", "version", "ledger_fingerprint", "profile_fingerprint", "sha256",
                "payload_json", "markdown", "tables_used_json", "blockers_json", "frozen",
                "created_by", "created_at",
            )
        ] + [{"frozen": 0}, {"frozen": 2}, {"supersedes_id": "missing"}]
        for index, overrides in enumerate(invalid_values):
            with pytest.raises(sqlite3.IntegrityError):
                _insert_snapshot(conn, f"invalid-{index}", **{"version": 2, **overrides})
            column, value = next(iter(overrides.items()))
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(f"UPDATE tax_filing_snapshots SET {column} = ? WHERE id = 'valid'", (value,))
        assert conn.execute("SELECT COUNT(*) FROM tax_filing_snapshots").fetchone()[0] == 1


def test_sync_changelog_records_sql_mutations_without_append_only_guards(db_path: Path) -> None:
    with connect(db_path, session_id="filing-snapshot-test") as conn:
        _insert_snapshot(conn, "snapshot")
        conn.execute("UPDATE tax_filing_snapshots SET note = 'replicated note' WHERE id = 'snapshot'")
        conn.execute("DELETE FROM tax_filing_snapshots WHERE id = 'snapshot'")
        rows = conn.execute(
            "SELECT op, pk_json, old_json, new_json, origin_session_id FROM _sync_changelog "
            "WHERE table_name = 'tax_filing_snapshots' ORDER BY id"
        ).fetchall()
    assert [row["op"] for row in rows] == ["INSERT", "UPDATE", "DELETE"]
    assert all(json.loads(row["pk_json"]) == {"id": "snapshot"} for row in rows)
    assert all(row["origin_session_id"] == "filing-snapshot-test" for row in rows)
    inserted = json.loads(rows[0]["new_json"])
    assert rows[0]["old_json"] is None
    assert inserted["frozen"] == 1
    assert inserted["sha256"] == "a" * 64
    assert json.loads(inserted["payload_json"]) == {"tax_year": 2025}
    assert json.loads(inserted["tables_used_json"]) == ["transactions", "tax_profile"]
    assert json.loads(inserted["blockers_json"]) == []
    assert json.loads(rows[1]["old_json"])["note"] is None
    assert json.loads(rows[1]["new_json"])["note"] == "replicated note"
    assert json.loads(rows[2]["old_json"])["note"] == "replicated note"
    assert rows[2]["new_json"] is None


def test_stream_replication_does_not_echo_into_changelog(db_path: Path) -> None:
    with connect(db_path, session_id="__STREAM__") as conn:
        _insert_snapshot(conn, "replicated")
        conn.execute("UPDATE tax_filing_snapshots SET note = 'remote' WHERE id = 'replicated'")
        conn.execute("DELETE FROM tax_filing_snapshots WHERE id = 'replicated'")
        assert conn.execute(
            "SELECT COUNT(*) FROM _sync_changelog WHERE table_name = 'tax_filing_snapshots'"
        ).fetchone()[0] == 0
