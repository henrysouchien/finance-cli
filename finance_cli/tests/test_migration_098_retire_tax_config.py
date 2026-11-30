from __future__ import annotations

from pathlib import Path

from finance_cli import db as db_module
from finance_cli import preferences, tax_profile
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import REPLICATED_TABLES


def _initialize_before(db_path: Path, version: int, monkeypatch) -> None:
    migrations = db_module._list_migrations()
    with monkeypatch.context() as patch:
        patch.setattr(db_module, "_list_migrations", lambda: [(v, path) for v, path in migrations if v < version])
        initialize_database(db_path)


def _seed(conn, year: int, values: dict[str, str]) -> None:
    conn.executemany(
        "INSERT INTO tax_config (tax_year, config_key, config_value) VALUES (?, ?, ?)",
        [(year, key, value) for key, value in values.items()],
    )
    conn.commit()


def _assert_retired(conn) -> None:
    assert conn.execute(
        "SELECT name FROM sqlite_master WHERE name = 'tax_config' "
        "OR (type = 'trigger' AND (tbl_name = 'tax_config' OR name LIKE '%tax_config%'))"
    ).fetchall() == []


def test_fresh_database_retires_table_triggers_and_registrations(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _assert_retired(conn)
        row = conn.execute("SELECT description FROM schema_version WHERE version = 98").fetchone()
        assert row["description"] == "098_retire_tax_config.sql"
        assert tax_profile.get_tax_config(conn, 2025) == {}
    assert db_module.RESERVED_MIGRATION_ASSIGNMENTS[98] == "098_retire_tax_config.sql"
    assert "tax_config" not in REPLICATED_TABLES
    assert "tax_config" not in db_module._SYNC_CHANGELOG_TRACKED_TABLES
    assert "tax_config" not in {spec["table"] for spec in preferences.EXPORT_TABLES}


def test_upgrade_preserves_091_facts_and_imports_rows_added_after_091(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    _initialize_before(db_path, 98, monkeypatch)
    with connect(db_path) as conn:
        _seed(conn, 2025, {"filing_status": "single", "home_office_sqft": "150"})
        db_module._apply_tax_config_to_profile_migration(conn)
        copied = tax_profile.get_fact(conn, 2025, "identity.filing_status")
        asserted = tax_profile.set_fact(conn, 2025, "home_office.office_sqft", 200)
        _seed(conn, 2025, {"mileage_tracking": "disabled", "estimated_tax_rate": "0.24"})
        _seed(conn, 2026, {"state": "NY", "home_total_sqft": "007"})
        conn.execute(
            "CREATE TRIGGER custom_legacy_config AFTER UPDATE ON tax_config BEGIN SELECT 1; END"
        )
        conn.commit()

    initialize_database(db_path)
    with connect(db_path) as conn:
        _assert_retired(conn)
        assert conn.execute("SELECT name FROM sqlite_master WHERE name = 'custom_legacy_config'").fetchone() is None
        assert tax_profile.get_fact(conn, 2025, "identity.filing_status") == copied
        assert tax_profile.get_fact(conn, 2025, "home_office.office_sqft") == asserted
        assert tax_profile.get_tax_config(conn, 2025) == {
            "filing_status": "single", "home_office_sqft": "200",
            "mileage_tracking": "disabled", "estimated_tax_rate": "0.24",
        }
        assert tax_profile.get_tax_config(conn, 2026) == {"state": "NY", "home_total_sqft": "7"}
        fact = tax_profile.get_fact(conn, 2026, "home_office.total_sqft")
        assert fact["status"] == "needs_reconfirm"
        assert fact["source"] == "legacy_config"
        assert fact["evidence"] == {"legacy_config_key": "home_total_sqft"}
        assert len(tax_profile.list_facts(conn, 2025, include_history=True)) == 5


def test_upgrade_from_before_091_preserves_configuration(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    _initialize_before(db_path, 91, monkeypatch)
    with connect(db_path) as conn:
        _seed(conn, 2025, {
            "home_office_method": "actual", "home_office_sqft": "\t 150 \n",
            "health_insurance_monthly_cents": "-5", "custom_key": 'quoted "value"',
        })
    initialize_database(db_path)
    with connect(db_path) as conn:
        _assert_retired(conn)
        assert tax_profile.get_tax_config(conn, 2025) == {
            "home_office_method": "actual", "home_office_sqft": "150",
            "health_insurance_monthly_cents": "-5", "custom_key": 'quoted "value"',
        }
        facts = tax_profile.list_facts(conn, 2025)
        assert len(facts) == 4
        assert {fact["status"] for fact in facts} == {"needs_reconfirm"}


def test_reapplying_098_without_legacy_table_is_idempotent(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "identity.filing_status", "single")
        before = tax_profile.list_facts(conn, 2025, include_history=True)
        conn.execute("DELETE FROM schema_version WHERE version = 98")
        conn.commit()
    initialize_database(db_path)
    initialize_database(db_path)
    with connect(db_path) as conn:
        _assert_retired(conn)
        assert tax_profile.list_facts(conn, 2025, include_history=True) == before
        assert conn.execute("SELECT COUNT(*) FROM schema_version WHERE version = 98").fetchone()[0] == 1


def test_098_reconciles_changed_and_deleted_legacy_facts(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    _initialize_before(db_path, 98, monkeypatch)
    with connect(db_path) as conn:
        _seed(conn, 2025, {"filing_status": "single", "estimated_tax_rate": "0.22"})
        db_module._apply_tax_config_to_profile_migration(conn)
        old_status = tax_profile.get_fact(conn, 2025, "identity.filing_status")
        old_rate = tax_profile.get_fact(conn, 2025, "legacy.estimated_tax_rate")
        conn.execute(
            "UPDATE tax_config SET config_value = 'married_filing_jointly' "
            "WHERE tax_year = 2025 AND config_key = 'filing_status'"
        )
        conn.execute("DELETE FROM tax_config WHERE tax_year = 2025 AND config_key = 'estimated_tax_rate'")
        conn.commit()

    initialize_database(db_path)
    with connect(db_path) as conn:
        _assert_retired(conn)
        assert tax_profile.get_tax_config(conn, 2025) == {"filing_status": "married_filing_jointly"}
        status = tax_profile.get_fact(conn, 2025, "identity.filing_status")
        rate = tax_profile.get_fact(conn, 2025, "legacy.estimated_tax_rate")
        assert status["value"] == "married_filing_jointly"
        assert status["source"] == "legacy_config"
        assert status["status"] == "needs_reconfirm"
        assert status["evidence"] == {"legacy_config_key": "filing_status"}
        assert rate["value"] is None
        assert rate["status"] == "unknown"
        assert rate["source"] == "legacy_config"
        for original, replacement in ((old_status, status), (old_rate, rate)):
            stored = conn.execute("SELECT supersedes_id FROM tax_profile WHERE id = ?", (original["id"],)).fetchone()
            assert stored["supersedes_id"] == replacement["id"]
        snapshot = tax_profile.list_facts(conn, 2025, include_history=True)
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert tax_profile.list_facts(conn, 2025, include_history=True) == snapshot


def test_098_never_reconciles_user_facts_against_legacy_rows(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    _initialize_before(db_path, 98, monkeypatch)
    with connect(db_path) as conn:
        _seed(conn, 2025, {"filing_status": "single", "estimated_tax_rate": "0.22"})
        db_module._apply_tax_config_to_profile_migration(conn)
        status = tax_profile.set_fact(conn, 2025, "identity.filing_status", "hoh")
        rate = tax_profile.set_fact(conn, 2025, "legacy.estimated_tax_rate", "0.30")
        conn.execute("UPDATE tax_config SET config_value = 'mfj' WHERE config_key = 'filing_status'")
        conn.execute("DELETE FROM tax_config WHERE config_key = 'estimated_tax_rate'")
        conn.commit()
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert tax_profile.get_fact(conn, 2025, "identity.filing_status") == status
        assert tax_profile.get_fact(conn, 2025, "legacy.estimated_tax_rate") == rate
        assert tax_profile.get_tax_config(conn, 2025) == {"filing_status": "hoh", "estimated_tax_rate": "0.30"}


def test_098_removes_only_retired_table_changelog_rows(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    _initialize_before(db_path, 98, monkeypatch)
    with connect(db_path) as conn:
        _seed(conn, 2025, {"filing_status": "single"})
        conn.executemany(
            "INSERT INTO _sync_changelog (table_name, op, pk_json, new_json) VALUES (?, 'INSERT', '{}', '{}')",
            [("tax_config",), ("accounts",)],
        )
        conn.commit()
        retained = conn.execute(
            "SELECT id FROM _sync_changelog WHERE table_name = 'accounts'"
        ).fetchall()
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM _sync_changelog WHERE table_name = 'tax_config'"
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT id FROM _sync_changelog WHERE table_name = 'accounts'"
        ).fetchall() == retained
        assert conn.execute(
            "SELECT COUNT(*) FROM _sync_changelog WHERE table_name = 'tax_profile'"
        ).fetchone()[0] > 0
