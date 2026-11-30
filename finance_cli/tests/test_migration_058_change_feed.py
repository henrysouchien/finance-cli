from __future__ import annotations

import json
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import REPLICATED_TABLES


def test_migration_058_creates_change_feed_schema_and_seed_row(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        versions = {
            int(row["version"])
            for row in conn.execute("SELECT version FROM schema_version").fetchall()
        }
        changelog_columns = {
            row["name"]: row["type"]
            for row in conn.execute("PRAGMA table_info(_sync_changelog)").fetchall()
        }
        table_names = {
            row["name"]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
        }
        trigger_names = {
            row["name"]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'trigger'").fetchall()
        }
        sync_state = conn.execute(
            """
            SELECT id, last_applied_op_id, install_id, subscriber_status
            FROM sync_state
            """
        ).fetchone()

    assert max(versions) == db_module.SCHEMA_VERSION
    assert changelog_columns["origin_session_id"] == "TEXT"
    assert {"_meta_state", "sync_state"} <= table_names
    assert sync_state["id"] == 0
    assert sync_state["last_applied_op_id"] == 0
    assert sync_state["install_id"] == ""
    assert sync_state["subscriber_status"] == "healthy"
    assert "_sync_log__meta_state_insert" in trigger_names
    assert "_sync_log__meta_state_update" in trigger_names
    assert "_sync_log__meta_state_delete" in trigger_names
    assert "tax_config" not in table_names
    assert not any(name.startswith("_sync_log_tax_config_") for name in trigger_names)
    assert REPLICATED_TABLES <= table_names


def test_migration_058_tax_config_triggers_before_retirement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "finance.db"
    migrations = db_module._list_migrations()
    with monkeypatch.context() as patch:
        patch.setattr(db_module, "_list_migrations", lambda: [(v, p) for v, p in migrations if v < 58])
        initialize_database(db_path)

    with connect(db_path, session_id="legacy-install") as conn:
        # Exercise historical SQL, not the compatibility applier's current table inventory.
        migration = next(path for version, path in migrations if version == 58)
        conn.executescript(migration.read_text(encoding="utf-8"))
        trigger_names = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'tax_config'"
            ).fetchall()
        }
        assert {
            "_sync_log_tax_config_insert",
            "_sync_log_tax_config_update",
            "_sync_log_tax_config_delete",
        } <= trigger_names
        conn.execute(
            "INSERT INTO tax_config (tax_year, config_key, config_value) VALUES (2025, 'state', 'NY')"
        )
        conn.execute(
            "UPDATE tax_config SET config_value = 'CA' WHERE tax_year = 2025 AND config_key = 'state'"
        )
        conn.execute("DELETE FROM tax_config WHERE tax_year = 2025 AND config_key = 'state'")
        conn.commit()
        changes = conn.execute(
            """
            SELECT op, pk_json, old_json, new_json, origin_session_id
            FROM _sync_changelog
            WHERE table_name = 'tax_config' AND origin_session_id = 'legacy-install'
            ORDER BY id
            """
        ).fetchall()

    assert [row["op"] for row in changes] == ["INSERT", "UPDATE", "DELETE"]
    assert all(
        json.loads(row["pk_json"]) == {"tax_year": 2025, "config_key": "state"}
        for row in changes
    )
    assert changes[0]["old_json"] is None
    assert json.loads(changes[0]["new_json"])["config_value"] == "NY"
    assert json.loads(changes[1]["old_json"])["config_value"] == "NY"
    assert json.loads(changes[1]["new_json"])["config_value"] == "CA"
    assert json.loads(changes[2]["old_json"])["config_value"] == "CA"
    assert changes[2]["new_json"] is None


def test_migration_058_stamps_origin_session_and_skips_stream_session(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path, session_id="install-123") as conn:
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, source, is_active)
            VALUES ('txn-origin', '2026-04-16', 'Origin', -500, 'manual', 1)
            """
        )
        conn.commit()

    with connect(db_path) as conn:
        row = conn.execute(
            """
            SELECT table_name, op, pk_json, origin_session_id
            FROM _sync_changelog
            WHERE table_name = 'transactions'
            ORDER BY id DESC
            LIMIT 1
            """
        ).fetchone()
        assert row["table_name"] == "transactions"
        assert row["op"] == "INSERT"
        assert json.loads(row["pk_json"]) == {"id": "txn-origin"}
        assert row["origin_session_id"] == "install-123"

    with connect(db_path, session_id="__STREAM__") as conn:
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, source, is_active)
            VALUES ('txn-stream', '2026-04-16', 'Stream', -700, 'manual', 1)
            """
        )
        conn.execute(
            """
            INSERT INTO _meta_state (key, sha256, updated_at)
            VALUES ('rules.yaml', 'abc123', '2026-04-16T12:00:00Z')
            """
        )
        conn.commit()

    with connect(db_path) as conn:
        tx_count = conn.execute(
            """
            SELECT COUNT(*)
            FROM _sync_changelog
            WHERE json_extract(pk_json, '$.id') = 'txn-stream'
            """
        ).fetchone()[0]
        meta_count = conn.execute(
            """
            SELECT COUNT(*)
            FROM _sync_changelog
            WHERE table_name = '_meta_state'
              AND json_extract(pk_json, '$.key') = 'rules.yaml'
            """
        ).fetchone()[0]

    assert tx_count == 0
    assert meta_count == 0
