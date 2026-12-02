from __future__ import annotations

from pathlib import Path

import pytest

from finance_cli import db
from finance_cli.db import connect, initialize_database
from finance_cli.scripts import migrate_user_dbs_job
from finance_cli.user_provisioning import user_db_path


def _scratch_migrations(tmp_path: Path, name: str = "migrations") -> Path:
    scratch = tmp_path / name
    scratch.mkdir(parents=True, exist_ok=True)
    for source in sorted(db._migration_dir().glob("*.sql")):
        (scratch / source.name).write_text(source.read_text(encoding="utf-8"), encoding="utf-8")
    return scratch


def test_merged_migrations_within_plan_ranges_and_schema_version_matches_max() -> None:
    result = db.validate_migration_ranges()

    assert result["ok"] is True
    assert result["max_version"] == db.SCHEMA_VERSION >= 80
    assert db.MIGRATION_PLAN_RANGES["legacy"] == (1, 79)
    assert db.MIGRATION_PLAN_RANGES["01-ledger-classification"] == (80, 85)
    assert db.MIGRATION_PLAN_RANGES["03-tax-engine-filing-bridge"] == (90, 98)
    assert db.MIGRATION_PLAN_RANGES["02-ingest-connectors"] == (100, 102)
    assert db.MIGRATION_PLAN_RANGES["05-harness-agent-gateway"] == (110, 112)
    assert db.MIGRATION_PLAN_RANGES["04-agent-workflow-skills"] == (113, 113)
    # 084/085 split registry (C15): never bundled.
    assert db.RESERVED_MIGRATION_ASSIGNMENTS[80] == "080_ledger_batches.sql"
    assert db.RESERVED_MIGRATION_ASSIGNMENTS[84] == "transactions.inactive_reason"
    assert "data_origin" in db.RESERVED_MIGRATION_ASSIGNMENTS[85]
    assert "agent_artifacts only" in db.RESERVED_MIGRATION_ASSIGNMENTS[110]
    assert db.RESERVED_MIGRATION_ASSIGNMENTS[111] == "agent_command_outcomes"
    assert "cost_ledger" in db.RESERVED_MIGRATION_ASSIGNMENTS[112]
    assert "only" in db.RESERVED_MIGRATION_ASSIGNMENTS[112]
    assert db.MIGRATION_PLAN_RANGES["cost-ledger-completeness"] == (114, 115)
    assert db.MIGRATION_PLAN_RANGES["web-chat-display"] == (116, 116)
    assert db.MIGRATION_PLAN_RANGES["schedule-c-line-27b"] == (117, 117)
    assert db.MIGRATION_PLAN_RANGES["receipt-transaction-link"] == (118, 118)
    assert db.MIGRATION_PLAN_RANGES["interest-income-category"] == (119, 119)
    assert db.MIGRATION_PLAN_RANGES["ruling-business-cents"] == (120, 120)
    assert db.SCHEMA_VERSION == 120
    assert db.RESERVED_MIGRATION_ASSIGNMENTS[114] == "114_cost_ledger_provider_open.sql"


def test_out_of_range_migration_file_rejected(tmp_path: Path) -> None:
    for index, illegal in enumerate(
        ("086_illegal_gap.sql", "099_unreserved.sql", "120_overflow.sql")
    ):
        scratch = _scratch_migrations(tmp_path, name=f"migrations_{index}")
        (scratch / illegal).write_text("-- illegal\n", encoding="utf-8")
        with pytest.raises(ValueError, match=illegal.replace(".sql", "")):
            db.validate_migration_ranges(scratch, schema_version=86)


def test_schema_version_mismatch_rejected(tmp_path: Path) -> None:
    scratch = _scratch_migrations(tmp_path)
    with pytest.raises(ValueError, match="SCHEMA_VERSION"):
        db.validate_migration_ranges(scratch, schema_version=db.SCHEMA_VERSION - 1)


def test_084_085_split_guard_rejects_bundled_084(tmp_path: Path) -> None:
    bundled = _scratch_migrations(tmp_path, name="bundled")
    (bundled / "084_inactive_reason.sql").write_text(
        "ALTER TABLE transactions ADD COLUMN inactive_reason TEXT;\n"
        "ALTER TABLE mileage_log ADD COLUMN data_origin TEXT;\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="084"):
        db.validate_migration_ranges(bundled, schema_version=max(db.SCHEMA_VERSION, 84))
    split = _scratch_migrations(tmp_path, name="split")
    (split / "084_inactive_reason.sql").write_text(
        "ALTER TABLE transactions ADD COLUMN inactive_reason TEXT;\n",
        encoding="utf-8",
    )
    (split / "085_data_origin.sql").write_text(
        "ALTER TABLE mileage_log ADD COLUMN data_origin TEXT;\n"
        "ALTER TABLE contractors ADD COLUMN data_origin TEXT;\n",
        encoding="utf-8",
    )
    expected_max = max(db.SCHEMA_VERSION, 85)
    result = db.validate_migration_ranges(split, schema_version=expected_max)
    assert result["max_version"] == expected_max


def test_per_user_migration_job_rehearsal_sync_tracked_alter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from finance_cli import storage_mode

    monkeypatch.setattr(storage_mode, "default_session_manager", lambda: None)
    data_root = tmp_path / "users"
    user_id = "rehearsal-local"
    db_path = user_db_path(data_root, user_id)
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO tenant_marker (singleton, user_id) VALUES (1, ?)",
            (user_id,),
        )
        # Revert the real 084 so the job exercises a pending sync-tracked ALTER.
        for op in ("insert", "update", "delete"):
            conn.execute(f'DROP TRIGGER IF EXISTS "_sync_log_transactions_{op}"')
        conn.execute("ALTER TABLE transactions DROP COLUMN inactive_reason")
        conn.execute("DELETE FROM schema_version WHERE version = 84")
        conn.commit()

    summary = migrate_user_dbs_job.run_user_db_migrations(
        settings=migrate_user_dbs_job.UserDbMigrationSettings(data_root=data_root),
        user_id=user_id,
        user_records=[{"user_id": user_id, "storage_mode": "local"}],
    )

    assert db_path.exists()
    assert summary.migrated_users == 1
    assert summary.error_users == 0
    with connect(db_path, expected_user_id=user_id, session_id="local-rehearsal") as conn:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(transactions)").fetchall()}
        assert "inactive_reason" in columns
        conn.execute(
            "INSERT INTO transactions "
            "(id, date, description, amount_cents, source, inactive_reason) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            ("txn_rehearsal_1", "2026-01-01", "Rehearsal txn", 12345, "manual", "dedup"),
        )
        conn.execute(
            "UPDATE transactions SET inactive_reason = ? WHERE id = ?",
            ("plaid_removed", "txn_rehearsal_1"),
        )
        conn.commit()
        rows = conn.execute(
            "SELECT op, new_json FROM _sync_changelog "
            "WHERE table_name = 'transactions' ORDER BY id"
        ).fetchall()

    payloads = [(str(row[0]), str(row[1] or "")) for row in rows]
    assert any(op == "INSERT" and "inactive_reason" in payload and "dedup" in payload for op, payload in payloads)
    assert any(op == "UPDATE" and "inactive_reason" in payload and "plaid_removed" in payload for op, payload in payloads)
