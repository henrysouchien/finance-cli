from __future__ import annotations

import json
from argparse import Namespace
from pathlib import Path

import pytest

from finance_cli import home_office_tracking, tax_profile
from finance_cli.__main__ import main
from finance_cli.advisory.tax_tables import default_year
from finance_cli.commands import biz_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError
from finance_cli.interventions import tax as intervention_tax


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    with connect(path) as conn:
        assert conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'tax_config'").fetchone() is None
    return path


def _seed_txn(conn, txn_id: str = "t1") -> None:
    conn.execute(
        "INSERT OR IGNORE INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')"
    )
    conn.execute(
        """
        INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source)
        VALUES (?, 'acct', ?, '2025-01-01', 'Premium', -80000, 'manual')
        """,
        (txn_id, f"dk:{txn_id}"),
    )
    conn.commit()


def _run_cli(args: list[str], capsys) -> dict:
    code = main(args)
    assert code == 0
    return json.loads(capsys.readouterr().out)


def _profile_rows(conn) -> int:
    return conn.execute("SELECT COUNT(*) FROM tax_profile").fetchone()[0]


# ---------------------------------------------------------------------------
# get_fact / list_facts / set_fact
# ---------------------------------------------------------------------------


def test_get_fact_returns_none_when_absent_and_decoded_row_when_present(db_path: Path) -> None:
    with connect(db_path) as conn:
        assert tax_profile.get_fact(conn, 2025, "home_office.method") is None
        written = tax_profile.set_fact(
            conn,
            2025,
            "home_office.method",
            "simplified",
            evidence={"note": "user said so"},
            asked_at="2026-01-01T00:00:00",
            answered_at="2026-01-01T00:01:00",
        )
        fact = tax_profile.get_fact(conn, 2025, "home_office.method")
        other_year = tax_profile.get_fact(conn, 2026, "home_office.method")

    assert fact == written
    assert fact is not None
    assert fact["value"] == "simplified"
    assert fact["value_json"] == '"simplified"'
    assert fact["status"] == "asserted"
    assert fact["source"] == "user"
    assert fact["evidence"] == {"note": "user said so"}
    assert fact["supersedes_id"] is None
    assert fact["asked_at"] == "2026-01-01T00:00:00"
    assert fact["answered_at"] == "2026-01-01T00:01:00"
    assert other_year is None


def test_list_facts_filters_by_year_and_literal_prefix(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "home_office.office_sqft", 150)
        tax_profile.set_fact(conn, 2025, "home_office.method", "simplified")
        tax_profile.set_fact(conn, 2025, "home_officeX.other", "not matched by a LIKE wildcard")
        tax_profile.set_fact(conn, 2025, "identity.state", "NY")
        tax_profile.set_fact(conn, 2026, "home_office.method", "actual")

        everything = tax_profile.list_facts(conn, 2025)
        home_office = tax_profile.list_facts(conn, 2025, prefix="home_office.")
        underscore = tax_profile.list_facts(conn, 2025, "home_office_")

    assert [f["fact_key"] for f in everything] == [
        "home_office.method",
        "home_office.office_sqft",
        "home_officeX.other",
        "identity.state",
    ]
    assert [f["fact_key"] for f in home_office] == ["home_office.method", "home_office.office_sqft"]
    assert [f["value"] for f in home_office] == ["simplified", 150]
    assert underscore == []


def test_set_fact_supersedes_live_row_and_keeps_history(db_path: Path) -> None:
    with connect(db_path) as conn:
        first = tax_profile.set_fact(conn, 2025, "home_office.method", "simplified")
        second = tax_profile.set_fact(conn, 2025, "home_office.method", "actual", source="agent")
        third = tax_profile.set_fact(conn, 2025, "home_office.method", "none", status="declined", source="user")

        live = tax_profile.get_fact(conn, 2025, "home_office.method")
        history = tax_profile.list_facts(conn, 2025, prefix="home_office.method", include_history=True)
        live_only = tax_profile.list_facts(conn, 2025, prefix="home_office.method")

    assert live is not None and live["id"] == third["id"]
    assert live["supersedes_id"] is None
    assert [row["id"] for row in history] == [first["id"], second["id"], third["id"]]
    assert history[0]["supersedes_id"] == second["id"]
    assert history[1]["supersedes_id"] == third["id"]
    assert history[2]["supersedes_id"] is None
    assert [row["value"] for row in history] == ["simplified", "actual", "none"]
    assert [row["source"] for row in history] == ["user", "agent", "user"]
    assert [row["id"] for row in live_only] == [third["id"]]


def test_set_fact_validation_rejects_bad_inputs_without_writing(db_path: Path) -> None:
    with connect(db_path) as conn:
        for kwargs in (
            {"status": "confirmed"},
            {"source": "robot"},
        ):
            with pytest.raises(ValidationError):
                tax_profile.set_fact(conn, 2025, "home_office.method", "simplified", **kwargs)
        with pytest.raises(ValidationError):
            tax_profile.set_fact(conn, 2025, "home_office.method", object())
        with pytest.raises(ValidationError):
            tax_profile.set_fact(conn, 2025, "home_office.method", float("nan"))
        with pytest.raises(ValidationError, match="requires a value"):
            tax_profile.set_fact(conn, 2025, "home_office.method", None)
        with pytest.raises(ValidationError):
            tax_profile.set_fact(conn, 2025, "has space", "x")
        with pytest.raises(ValidationError):
            tax_profile.set_fact(conn, 1999, "home_office.method", "x")
        assert tax_profile.list_facts(conn, 2025, include_history=True) == []

        unknown = tax_profile.set_fact(conn, 2025, "assets.digital_assets", None, status="unknown")
        declined = tax_profile.set_fact(conn, 2025, "assets.foreign_accounts", None, status="declined")
    assert unknown["value"] is None and unknown["status"] == "unknown"
    assert declined["value"] is None and declined["status"] == "declined"


# ---------------------------------------------------------------------------
# health.premiums_paid validation
# ---------------------------------------------------------------------------


def test_health_premium_without_tie_or_attestation_is_rejected_with_next_command(db_path: Path) -> None:
    with connect(db_path) as conn:
        for value in (
            {"annual_cents": 960_000},
            {"annual_cents": 960_000, "tie": {}},
            {"annual_cents": 960_000, "tie": {"txn_ids": []}},
            {"annual_cents": 960_000, "tie": {"attested": False}},
        ):
            with pytest.raises(ValidationError) as excinfo:
                tax_profile.set_fact(conn, 2025, "health.premiums_paid", value)
            exc = excinfo.value
            assert exc.error_code == "unverified_health_premium"
            assert "finance_cli tax intake answer --year 2025" in exc.next_command
            # The refusal shows the value's shape; the next step previews an answer with the user's values in it.
            assert '{"annual_cents": <PREMIUMS_PAID_CENTS>, "tie": {"txn_ids": ["<PREMIUM_TXN_ID>"' in str(exc)
            assert '"tie": {"attested": true}' in str(exc)
            assert '"annual_cents":<PREMIUMS_PAID_CENTS>' in exc.next_command
            assert exc.next_steps == [exc.next_command]
        assert tax_profile.get_fact(conn, 2025, "health.premiums_paid") is None


def test_health_premium_shape_errors_are_rejected(db_path: Path) -> None:
    with connect(db_path) as conn:
        for value in (
            960_000,
            {"tie": {"attested": True}},
            {"annual_cents": -1, "tie": {"attested": True}},
            {"annual_cents": True, "tie": {"attested": True}},
            {"annual_cents": "9600", "tie": {"attested": True}},
        ):
            with pytest.raises(ValidationError) as excinfo:
                tax_profile.set_fact(conn, 2025, "health.premiums_paid", value)
            assert excinfo.value.error_code == "invalid_health_premium"
            assert excinfo.value.next_steps
        assert tax_profile.list_facts(conn, 2025, prefix="health.") == []


def test_health_premium_accepts_attestation_and_ledger_tie(db_path: Path) -> None:
    with connect(db_path) as conn:
        _seed_txn(conn, "t1")
        attested = tax_profile.set_fact(
            conn,
            2025,
            "health.premiums_paid",
            {"annual_cents": 960_000, "tie": {"attested": True}},
            status="attested",
        )
        tied = tax_profile.set_fact(
            conn,
            2025,
            "health.premiums_paid",
            {"annual_cents": 960_000, "tie": {"txn_ids": ["t1"]}},
        )
        via_evidence = tax_profile.set_fact(
            conn,
            2026,
            "health.premiums_paid",
            {"annual_cents": 120_000},
            evidence={"tie": {"txn_ids": ["t1"]}},
        )
        with pytest.raises(ValidationError) as excinfo:
            tax_profile.set_fact(
                conn,
                2025,
                "health.premiums_paid",
                {"annual_cents": 960_000, "tie": {"txn_ids": ["t1", "ghost"]}},
            )
        assert excinfo.value.error_code == "invalid_health_premium"
        assert "ghost" in str(excinfo.value)
        declined = tax_profile.set_fact(conn, 2027, "health.premiums_paid", None, status="declined")
        unknown = tax_profile.set_fact(conn, 2028, "health.premiums_paid", None, status="unknown")

        history = tax_profile.list_facts(conn, 2025, prefix="health.premiums_paid", include_history=True)
    assert attested["status"] == "attested"
    assert [row["id"] for row in history] == [attested["id"], tied["id"]]
    assert via_evidence["value"] == {"annual_cents": 120_000}
    assert declined["status"] == "declined" and unknown["status"] == "unknown"


def test_validate_for_estimate_reports_blockers(db_path: Path) -> None:
    from finance_cli.tax_bridge import compute_home_office

    with connect(db_path) as conn:
        assert tax_profile.validate_for_estimate(conn, 2025) == []

        tax_profile.set_fact(conn, 2025, "home_office.method", "actual")
        blockers = compute_home_office(
            tax_profile.get_tax_config(conn, 2025), 100_000, tax_year=2025, conn=conn,
        )["blockers"]
        assert "home_office_actual_missing_sqft" in [b["code"] for b in blockers]
        assert blockers[0]["next_command"]

        tax_profile.set_fact(conn, 2025, "home_office.office_sqft", 150)
        blockers = compute_home_office(
            tax_profile.get_tax_config(conn, 2025), 100_000, tax_year=2025, conn=conn,
        )["blockers"]
        assert "home_office_actual_missing_sqft" in [b["code"] for b in blockers]
        tax_profile.set_fact(conn, 2025, "home_office.total_sqft", 900)
        assert tax_profile.validate_for_estimate(conn, 2025) == []

        # A premium that bypassed validation (e.g. restored/synced row) is still a blocker.
        conn.execute(
            """
            INSERT INTO tax_profile (id, tax_year, fact_key, value_json, status, source)
            VALUES ('phantom', 2025, 'health.premiums_paid', '{"annual_cents": 960000}', 'asserted', 'agent')
            """
        )
        blockers = tax_profile.validate_for_estimate(conn, 2025)
        assert [b["code"] for b in blockers] == ["unverified_health_premium"]
        assert "tax intake answer --year 2025" in blockers[0]["next_command"]


# ---------------------------------------------------------------------------
# Legacy-key configuration adapters
# ---------------------------------------------------------------------------


def test_get_tax_config_maps_facts_back_to_legacy_keys(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "home_office.method", "simplified")
        tax_profile.set_fact(conn, 2025, "home_office.office_sqft", 150)
        tax_profile.set_fact(conn, 2025, "home_office.total_sqft", 900)
        tax_profile.set_fact(conn, 2025, "identity.filing_status", "single")
        tax_profile.set_fact(conn, 2025, "identity.state", "NY")
        tax_profile.set_fact(conn, 2025, "health.insurance_monthly_cents", 80_000)
        tax_profile.set_fact(conn, 2025, "income.w2_wages_cents", 5_000_000)
        tax_profile.set_fact(conn, 2025, "business.mileage_method", "standard")
        tax_profile.set_fact(conn, 2025, "business.analysis_salary_override_cents", 7_000_000)
        tax_profile.set_fact(conn, 2025, "legacy.estimated_tax_rate", "0.24")
        tax_profile.set_fact(conn, 2025, "identity.dependents", 2)  # no legacy name
        tax_profile.set_fact(conn, 2026, "identity.state", "NY-NYC")

        config = tax_profile.get_tax_config(conn, 2025)

    assert config == {
        "home_office_method": "simplified",
        "home_office_sqft": "150",
        "home_total_sqft": "900",
        "filing_status": "single",
        "state": "NY",
        "health_insurance_monthly_cents": "80000",
        "w2_wages_cents": "5000000",
        "mileage_method": "standard",
        "analysis_salary_override_cents": "7000000",
        "estimated_tax_rate": "0.24",
    }


def test_get_tax_config_uses_only_live_usable_facts_without_retired_table_access(db_path: Path) -> None:
    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO tax_profile (id, tax_year, fact_key, value_json, status, source, evidence_json)
            VALUES ('legacy-2025-home_office.office_sqft', 2025, 'home_office.office_sqft',
                    '150', 'needs_reconfirm', 'legacy_config', '{"legacy_config_key":"home_office_sqft"}')
            """
        )
        tax_profile.set_fact(conn, 2025, "legacy.mileage_tracking", "disabled", status="derived")
        old = tax_profile.set_fact(conn, 2025, "identity.filing_status", "mfj")
        tax_profile.set_fact(conn, 2025, "identity.filing_status", "single", status="attested")
        tax_profile.set_fact(conn, 2025, "identity.state", "NY")
        tax_profile.set_fact(conn, 2025, "identity.state", None, status="declined")
        tax_profile.set_fact(conn, 2025, "business.mileage_method", "standard")
        tax_profile.set_fact(conn, 2025, "business.mileage_method", None, status="unknown")
        statements: list[str] = []
        conn.set_trace_callback(statements.append)
        try:
            config = tax_profile.get_tax_config(conn, 2025)
        finally:
            conn.set_trace_callback(None)
        history = tax_profile.list_facts(conn, 2025, include_history=True)

    assert config == {"home_office_sqft": "150", "mileage_tracking": "disabled", "filing_status": "single"}
    assert any(fact["id"] == old["id"] and fact["supersedes_id"] is not None for fact in history)
    assert statements and all("tax_config" not in sql.lower() for sql in statements)


def test_get_tax_config_derives_monthly_premium_only_from_verified_annual_premium(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_profile.set_fact(
            conn,
            2025,
            "health.premiums_paid",
            {"annual_cents": 960_005, "tie": {"attested": True}},
            status="attested",
        )
        assert tax_profile.get_tax_config(conn, 2025) == {"health_insurance_monthly_cents": "80000"}

        tax_profile.set_fact(conn, 2025, "health.insurance_monthly_cents", 90_000)
        assert tax_profile.get_tax_config(conn, 2025)["health_insurance_monthly_cents"] == "90000"

        conn.execute(
            """
            INSERT INTO tax_profile (id, tax_year, fact_key, value_json, status, source)
            VALUES ('phantom', 2026, 'health.premiums_paid', '{"annual_cents": 960000}', 'asserted', 'agent')
            """
        )
        assert tax_profile.get_tax_config(conn, 2026) == {}


def test_set_legacy_tax_config_key_writes_only_facts_without_retired_table_access(db_path: Path) -> None:
    with connect(db_path) as conn:
        statements: list[str] = []
        conn.set_trace_callback(statements.append)
        try:
            fact = tax_profile.set_legacy_tax_config_key(conn, 2025, "home_office_sqft", "150", commit=True)
            assert not conn.in_transaction
            tax_profile.set_legacy_tax_config_key(conn, 2025, "estimated_tax_rate", "0.24")
            assert conn.in_transaction
            tax_profile.set_legacy_tax_config_key(
                conn, 2025, "home_office_sqft", "200",
                source="agent", status="attested", evidence={"note": "measured"}, commit=True,
            )
            assert not conn.in_transaction
        finally:
            conn.set_trace_callback(None)
        live = tax_profile.get_fact(conn, 2025, "home_office.office_sqft")
        legacy = tax_profile.get_fact(conn, 2025, "legacy.estimated_tax_rate")
        history = tax_profile.list_facts(conn, 2025, include_history=True)

    assert fact["fact_key"] == "home_office.office_sqft" and fact["value"] == 150
    assert live is not None and live["value"] == 200
    assert (live["source"], live["status"], live["evidence"]) == ("agent", "attested", {"note": "measured"})
    assert legacy is not None and legacy["value"] == "0.24"
    assert any(row["id"] == fact["id"] and row["supersedes_id"] == live["id"] for row in history)
    assert statements and all("tax_config" not in sql.lower() for sql in statements)


# ---------------------------------------------------------------------------
# biz tax-setup preview / commit
# ---------------------------------------------------------------------------


def test_biz_tax_setup_cli_previews_by_default_then_commit_writes_facts(db_path: Path, capsys) -> None:
    preview = _run_cli(["biz", "tax-setup", "--year", "2025", "--health-insurance-monthly", "800"], capsys)

    data = preview["data"]
    assert data["dry_run"] is True
    assert data["would_change"] == 1
    assert data["batch_id"] is None
    assert data["updated_keys"] == ["health_insurance_monthly_cents"]
    assert data["diff"] == {
        "health.insurance_monthly_cents": {
            "legacy_key": "health_insurance_monthly_cents",
            "old": None,
            "new": "80000",
        }
    }
    assert data["config"]["health_insurance_monthly_cents"] == "80000"
    assert "--commit --reason <reason>" in data["next"]
    assert "--year 2025" in data["next"] and "--health-insurance-monthly 800" in data["next"]
    assert "health.insurance_monthly_cents" in preview["cli_report"]
    assert "No rows written" in preview["cli_report"]
    with connect(db_path) as conn:
        assert _profile_rows(conn) == 0

    committed = _run_cli(
        ["biz", "tax-setup", "--year", "2025", "--health-insurance-monthly", "800", "--commit", "--reason", "setup"],
        capsys,
    )
    assert committed["data"]["dry_run"] is False
    assert committed["data"]["would_change"] == 1
    assert committed["data"]["config"]["health_insurance_monthly_cents"] == "80000"
    assert committed["data"]["next"] is None
    assert committed["summary"]["updated_count"] == 1
    with connect(db_path) as conn:
        fact = tax_profile.get_fact(conn, 2025, "health.insurance_monthly_cents")
        assert fact is not None
        assert fact["value"] == 80_000
        assert fact["status"] == "asserted"
        assert fact["evidence"] == {"reason": "setup", "command": "biz.tax-setup"}
        assert _profile_rows(conn) == 1

    follow_up = _run_cli(["biz", "tax-setup", "--year", "2025", "--health-insurance-monthly", "900"], capsys)
    assert follow_up["data"]["diff"]["health.insurance_monthly_cents"]["old"] == "80000"
    assert follow_up["data"]["diff"]["health.insurance_monthly_cents"]["new"] == "90000"
    with connect(db_path) as conn:
        assert tax_profile.get_fact(conn, 2025, "health.insurance_monthly_cents")["value"] == 80_000  # type: ignore[index]


def test_biz_tax_setup_cli_defaults_year_when_omitted(db_path: Path, capsys) -> None:
    preview = _run_cli(["biz", "tax-setup", "--health-insurance-monthly", "800"], capsys)
    assert preview["data"]["tax_year"] == default_year()
    assert preview["data"]["dry_run"] is True
    with connect(db_path) as conn:
        assert _profile_rows(conn) == 0


def test_biz_tax_setup_commit_requires_reason(db_path: Path) -> None:
    args = Namespace(year="2025", health_insurance_monthly=800.0, commit=True, reason="  ")
    with connect(db_path) as conn:
        with pytest.raises(ValidationError) as excinfo:
            biz_cmd.handle_tax_setup(args, conn)
        assert excinfo.value.error_code == "reason_required"
        assert "--commit --reason" in excinfo.value.next_steps[0]
        assert _profile_rows(conn) == 0


def test_biz_tax_setup_caller_without_commit_attribute_keeps_write_semantics(db_path: Path) -> None:
    args = Namespace(year="2025", method="simplified", sqft=120, health_insurance_monthly=200.0)
    with connect(db_path) as conn:
        result = biz_cmd.handle_tax_setup(args, conn)
        fact = tax_profile.get_fact(conn, 2025, "home_office.office_sqft")

    assert result["data"]["dry_run"] is False
    assert result["data"]["config"]["home_office_sqft"] == "120"
    assert result["data"]["config"]["health_insurance_monthly_cents"] == "20000"
    assert sorted(result["data"]["updated_keys"]) == [
        "health_insurance_monthly_cents",
        "home_office_method",
        "home_office_sqft",
    ]
    assert fact is not None and fact["value"] == 120


# ---------------------------------------------------------------------------
# Readers go through tax_profile
# ---------------------------------------------------------------------------


def test_legacy_get_tax_config_copies_are_gone() -> None:
    for module in (biz_cmd, home_office_tracking, intervention_tax):
        assert not hasattr(module, "_get_tax_config")
        assert not hasattr(module, "_set_tax_config")
        assert not hasattr(module, "_tax_config")
    assert intervention_tax.tax_profile is tax_profile
    assert biz_cmd.tax_profile is tax_profile
    assert home_office_tracking.tax_profile is tax_profile


def test_readers_see_facts_written_only_to_tax_profile(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "business.mileage_method", "standard")
        tax_profile.set_fact(conn, 2025, "home_office.office_sqft", 150)
        summary = biz_cmd.handle_mileage_summary(Namespace(year="2025"), conn)
        config = tax_profile.get_tax_config(conn, 2025)
        has_home_office = intervention_tax._has_t4_home_office_config(config)
        assert _profile_rows(conn) == 2

    assert summary["data"]["mileage_method"] == "standard"
    assert has_home_office is True


def test_setup_home_office_tracking_writes_facts_and_reads_prior_facts(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "home_office.method", "simplified")
        tax_profile.set_fact(conn, 2025, "home_office.office_sqft", 180)
        preview = home_office_tracking.setup_home_office_tracking(
            conn, year="2025", sqft=180, total_sqft=900
        )
        assert preview["data"]["updated_keys"] == ["home_total_sqft"]
        assert tax_profile.get_fact(conn, 2025, "home_office.total_sqft") is None

        result = home_office_tracking.setup_home_office_tracking(
            conn, year="2025", sqft=180, total_sqft=900, commit=True, reason="Measured office",
        )
        total = tax_profile.get_fact(conn, 2025, "home_office.total_sqft")

    assert result["data"]["updated_keys"] == ["home_total_sqft"]
    assert result["data"]["config"] == {
        "home_office_method": "simplified",
        "home_office_sqft": "180",
        "home_total_sqft": "900",
    }
    assert total is not None and total["value"] == 900


def test_set_fact_commit_false_rolls_back_fact_configuration(db_path: Path) -> None:
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "identity.filing_status", "single", commit=False)
        assert conn.in_transaction is True
        assert tax_profile.get_tax_config(conn, 2025) == {"filing_status": "single"}
        conn.rollback()
        assert tax_profile.get_fact(conn, 2025, "identity.filing_status") is None

        assert tax_profile.get_tax_config(conn, 2025) == {}


def test_set_fact_applied_rows_reports_first_write_and_supersede(db_path: Path) -> None:
    with connect(db_path) as conn:
        first_rows: list[dict] = []
        first = tax_profile.set_fact(conn, 2025, "identity.filing_status", "single", applied_rows=first_rows)
        assert len(first_rows) == 1
        assert first_rows[0]["table"] == "tax_profile"
        assert first_rows[0]["pk"] == first["id"]
        assert first_rows[0]["old"] is None
        assert first_rows[0]["new"]["id"] == first["id"]
        assert first_rows[0]["new"]["fact_key"] == "identity.filing_status"
        assert first_rows[0]["new"]["value_json"] == '"single"'
        assert first_rows[0]["new"]["supersedes_id"] is None

        second_rows: list[dict] = []
        second = tax_profile.set_fact(conn, 2025, "identity.filing_status", "mfj", applied_rows=second_rows)
        assert len(second_rows) == 2
        assert second_rows[0] == {"table": "tax_profile", "pk": first["id"], "old": {"supersedes_id": None}, "new": {"supersedes_id": second["id"]}}
        assert second_rows[1]["table"] == "tax_profile"
        assert second_rows[1]["pk"] == second["id"]
        assert second_rows[1]["old"] is None
        assert second_rows[1]["new"]["id"] == second["id"]
        assert second_rows[1]["new"]["value_json"] == '"mfj"'
        assert second_rows[1]["new"]["supersedes_id"] is None


def test_prep_mode_enabled_requires_valid_ack(db_path: Path) -> None:
    with connect(db_path) as conn:
        assert tax_profile.prep_mode_enabled(conn, 2025) is False
        tax_profile.set_fact(conn, 2025, tax_profile.PREP_MODE_FACT_KEY, tax_profile.PREP_MODE_SELF_PREP)
        # mode alone, no ack
        assert tax_profile.prep_mode_enabled(conn, 2025) is False
        tax_profile.set_fact(conn, 2025, tax_profile.PREP_ACK_FACT_KEY, {"version": tax_profile.ACK_VERSION_V1})
        # ack missing acknowledged_at / statement_sha256
        assert tax_profile.prep_mode_enabled(conn, 2025) is False
        tax_profile.set_fact(conn, 2025, tax_profile.PREP_ACK_FACT_KEY, "not-a-dict")
        assert tax_profile.prep_mode_enabled(conn, 2025) is False
        tax_profile.set_fact(
            conn,
            2025,
            tax_profile.PREP_ACK_FACT_KEY,
            {
                "version": tax_profile.ACK_VERSION_V1,
                "acknowledged_at": "2026-01-01T00:00:00",
                "statement_sha256": "abc123",
            },
        )
        assert tax_profile.prep_mode_enabled(conn, 2025) is True
