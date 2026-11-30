from __future__ import annotations

import json
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli import tax_profile
from finance_cli.db import connect, initialize_database
from finance_cli.sync_protocol import REPLICATED_TABLES

_LEGACY_SEED = {
    "home_office_method": "simplified",
    "home_office_sqft": "150",
    "home_total_sqft": "900",
    "filing_status": "single",
    "state": "NY",
    "health_insurance_monthly_cents": "80000",
    "mileage_method": "standard",
    "estimated_tax_rate": "0.24",
}


@pytest.fixture
def historical_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    db_path = tmp_path / "finance.db"
    migrations = db_module._list_migrations()
    with monkeypatch.context() as patch:
        patch.setattr(db_module, "_list_migrations", lambda: [(v, p) for v, p in migrations if v < 91])
        initialize_database(db_path)
    return db_path


def _seed_tax_config(conn, tax_year: int, values: dict[str, str]) -> None:
    for key, value in values.items():
        conn.execute(
            "INSERT INTO tax_config (tax_year, config_key, config_value) VALUES (?, ?, ?)",
            (tax_year, key, value),
        )
    conn.commit()


def _rerun_091(db_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with connect(db_path) as conn:
        conn.execute("DELETE FROM schema_version WHERE version = 91")
        conn.commit()
    migrations = db_module._list_migrations()
    with monkeypatch.context() as patch:
        patch.setattr(db_module, "_list_migrations", lambda: [(v, p) for v, p in migrations if v < 98])
        initialize_database(db_path)


def _snapshot(conn) -> dict[str, dict]:
    return {
        str(r["id"]): {
            "tax_year": int(r["tax_year"]),
            "fact_key": r["fact_key"],
            "value": json.loads(r["value_json"]),
            "status": r["status"],
            "source": r["source"],
            "evidence": json.loads(r["evidence_json"]) if r["evidence_json"] is not None else None,
            "supersedes_id": r["supersedes_id"],
        }
        for r in conn.execute("SELECT * FROM tax_profile").fetchall()
    }


def test_091_registered_and_tables_replicated(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        versions = {int(r["version"]) for r in conn.execute("SELECT version FROM schema_version").fetchall()}
    assert 91 in versions
    assert db_module.SCHEMA_VERSION >= 91
    assert "tax_profile" in REPLICATED_TABLES
    assert "tax_profile" in db_module._SYNC_CHANGELOG_TRACKED_TABLES


def test_migration_copies_tax_config_as_needs_reconfirm_facts(
    historical_db: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = historical_db
    with connect(db_path) as conn:
        _seed_tax_config(conn, 2025, _LEGACY_SEED)
    _rerun_091(db_path, monkeypatch)

    with connect(db_path) as conn:
        home_office = tax_profile.list_facts(conn, 2025, prefix="home_office.")
        assert {f["fact_key"]: f["value"] for f in home_office} == {
            "home_office.method": "simplified",
            "home_office.office_sqft": 150,
            "home_office.total_sqft": 900,
        }
        assert {f["status"] for f in home_office} == {"needs_reconfirm"}
        assert {f["source"] for f in home_office} == {"legacy_config"}
        assert {f["supersedes_id"] for f in home_office} == {None}

        by_key = {f["fact_key"]: f for f in tax_profile.list_facts(conn, 2025)}
        assert by_key["identity.filing_status"]["value"] == "single"
        assert by_key["identity.state"]["value"] == "NY"
        assert by_key["health.insurance_monthly_cents"]["value"] == 80000
        assert by_key["business.mileage_method"]["value"] == "standard"
        assert by_key["legacy.estimated_tax_rate"]["value"] == "0.24"
        assert by_key["home_office.method"]["id"] == "legacy-2025-home_office.method"
        assert by_key["home_office.method"]["evidence"] == {"legacy_config_key": "home_office_method"}
        assert tax_profile.get_tax_config(conn, 2025) == _LEGACY_SEED
        # tax_config is left untouched until it is retired.
        assert conn.execute("SELECT COUNT(*) FROM tax_config").fetchone()[0] == len(_LEGACY_SEED)


def test_migration_091_is_idempotent_and_never_overwrites_live_facts(
    historical_db: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = historical_db
    with connect(db_path) as conn:
        _seed_tax_config(conn, 2025, _LEGACY_SEED)
    _rerun_091(db_path, monkeypatch)
    with connect(db_path) as conn:
        first = _snapshot(conn)

    _rerun_091(db_path, monkeypatch)
    with connect(db_path) as conn:
        assert _snapshot(conn) == first

        asserted = tax_profile.set_fact(conn, 2025, "home_office.method", "actual", source="user")
        before_rerun = _snapshot(conn)
    _rerun_091(db_path, monkeypatch)
    with connect(db_path) as conn:
        assert _snapshot(conn) == before_rerun
        live = tax_profile.get_fact(conn, 2025, "home_office.method")
        assert live is not None
        assert (live["id"], live["value"], live["status"]) == (asserted["id"], "actual", "asserted")
        history = tax_profile.list_facts(conn, 2025, prefix="home_office.method", include_history=True)
        assert [row["id"] for row in history] == ["legacy-2025-home_office.method", asserted["id"]]
        assert history[0]["supersedes_id"] == asserted["id"]


def test_sql_migration_and_legacy_mapping_functions_map_identically(
    historical_db: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = historical_db
    tricky = {
        "home_office_sqft": "\t 150 \n",
        "home_total_sqft": "007",
        "health_insurance_monthly_cents": "-5",
        "w2_wages_cents": "abc",
        "analysis_salary_override_cents": "1" * 16,
        "state": "",
        "filing_status": "single",
        "home_office_method": "actual",
        "mileage_method": "standard",
        "estimated_tax_rate": "0.24",
        "legacy.nested": "x",
        "mileage_tracking": "disabled",
    }
    with connect(db_path) as conn:
        _seed_tax_config(conn, 2025, tricky)
    _rerun_091(db_path, monkeypatch)
    with connect(db_path) as conn:
        from_sql = _snapshot(conn)
    assert {row["fact_key"]: row["value"] for row in from_sql.values()} == {
        tax_profile.legacy_key_to_fact_key(key): tax_profile.legacy_value_to_fact_value(key, value)
        for key, value in tricky.items()
    }
    assert {
        row["fact_key"]: (row["status"], row["source"], row["evidence"], row["supersedes_id"])
        for row in from_sql.values()
    } == {
        tax_profile.legacy_key_to_fact_key(key): (
            "needs_reconfirm", "legacy_config", {"legacy_config_key": key}, None
        )
        for key in tricky
    }
    assert from_sql["legacy-2025-home_office.office_sqft"]["value"] == 150
    assert from_sql["legacy-2025-home_office.total_sqft"]["value"] == 7
    assert from_sql["legacy-2025-health.insurance_monthly_cents"]["value"] == "-5"
    assert from_sql["legacy-2025-business.analysis_salary_override_cents"]["value"] == "1" * 16
    assert from_sql["legacy-2025-legacy.legacy.nested"]["value"] == "x"
    assert set(tax_profile.LEGACY_KEY_MAP) <= set(tricky)


def test_migration_091_without_tax_config_rows_creates_no_facts(
    historical_db: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = historical_db
    _rerun_091(db_path, monkeypatch)
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM tax_profile").fetchone()[0] == 0


def test_migration_091_facts_survive_tax_config_retirement(
    historical_db: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with connect(historical_db) as conn:
        _seed_tax_config(conn, 2025, _LEGACY_SEED)
        _seed_tax_config(conn, 2026, {"filing_status": "mfj"})
    _rerun_091(historical_db, monkeypatch)
    with connect(historical_db) as conn:
        copied = _snapshot(conn)
        assert tax_profile.get_tax_config(conn, 2026) == {"filing_status": "mfj"}

    initialize_database(historical_db)

    with connect(historical_db) as conn:
        assert _snapshot(conn) == copied
        assert tax_profile.get_tax_config(conn, 2025) == _LEGACY_SEED
        assert tax_profile.get_tax_config(conn, 2026) == {"filing_status": "mfj"}
        assert conn.execute(
            "SELECT name FROM sqlite_master WHERE name = 'tax_config' OR tbl_name = 'tax_config'"
        ).fetchall() == []
