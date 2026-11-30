from __future__ import annotations

import json
from argparse import Namespace
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from finance_cli import home_office_tracking, tax_bridge, tax_profile
from finance_cli.__main__ import build_parser, main
from finance_cli.commands import biz_cmd
from finance_cli.db import connect, initialize_database


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


@pytest.fixture()
def rules_path(tmp_path: Path) -> Path:
    path = tmp_path / "rules.yaml"
    path.write_text("keyword_rules: []\nsplit_rules: []\n", encoding="utf-8")
    return path


def _set_fact(conn, key: str, value, *, status: str = "asserted") -> None:
    tax_profile.set_fact(conn, 2025, key, value, status=status, source="user")


def _seed_home_office(
    conn,
    *,
    method: str = "actual",
    office_sqft: int | None = 150,
    total_sqft: int | None = 1000,
    expenses: dict | None = None,
) -> None:
    _set_fact(conn, "home_office.method", method)
    if office_sqft is not None:
        _set_fact(conn, "home_office.office_sqft", office_sqft)
    if total_sqft is not None:
        _set_fact(conn, "home_office.total_sqft", total_sqft)
    if expenses is not None:
        _set_fact(conn, "home_office.expenses", expenses)


def _seed_carryover(conn, amount_cents: int = 30_000) -> None:
    conn.execute(
        """
        INSERT INTO carryforwards (
            id, from_tax_year, to_tax_year, item, jurisdiction, amount_cents,
            evidence_class, source_pdf_sha256, page_cite, confirmed
        ) VALUES ('prior-home-office', 2024, 2025, 'home_office_8829', 'US-FED', ?,
                  'SRC', ?, 'PDF p5 Form 8829 line 43', 1)
        """,
        (amount_cents, "ab" * 32),
    )
    conn.commit()


def _seed_business_income(conn) -> None:
    conn.executemany(
        """
        INSERT INTO categories (id, name, level, is_income, is_system, sort_order)
        VALUES (?, ?, 0, ?, 0, 0)
        """,
        [
            ("compare-income", "Home Office Compare Income", 1),
            ("compare-expense", "Home Office Compare Advertising", 0),
        ],
    )
    conn.execute(
        """
        INSERT INTO schedule_c_map (
            id, category_id, schedule_c_line, line_number, deduction_pct, tax_year
        ) VALUES ('compare-map', 'compare-expense', 'Advertising', '8', 1.0, 2025)
        """
    )
    conn.executemany(
        """
        INSERT INTO transactions (
            id, date, description, amount_cents, category_id,
            source, use_type, is_active, is_payment
        ) VALUES (?, ?, 'Home office comparison fixture', ?, ?, 'manual', 'Business', 1, 0)
        """,
        [
            ("compare-receipt", "2025-03-01", 100_000, "compare-income"),
            ("compare-advertising", "2025-03-02", -20_000, "compare-expense"),
        ],
    )
    conn.commit()


def _compute(conn, rules_path: Path, income_cents: int, *, method: str = "actual") -> dict:
    config = {**tax_profile.get_tax_config(conn, 2025), "home_office_method": method}
    return tax_bridge.compute_home_office(
        config, income_cents, rules_path=rules_path, tax_year=2025, conn=conn
    )


def test_actual_allocates_direct_and_indirect_expenses_using_current_area(
    db_path: Path, rules_path: Path
) -> None:
    expenses = {
        "rent": {"direct_cents": 700, "indirect_cents": 100_004},
        "utilities": {"direct_cents": 301, "indirect_cents": 20_003},
        "insurance": {"direct_cents": 101, "indirect_cents": 8_001},
        "repairs": {"direct_cents": 2500, "indirect_cents": 5},
        "mortgage_interest": {"direct_cents": 500, "indirect_cents": 80_000},
        "property_taxes": {"direct_cents": 125, "indirect_cents": 16_000},
        "casualty_losses": {"direct_cents": 75, "indirect_cents": 8_000},
        "depreciation": {"direct_cents": 0, "indirect_cents": 40_000},
        "other": {"direct_cents": 100, "indirect_cents": 799},
    }
    with connect(db_path) as conn:
        _seed_home_office(conn, office_sqft=125, total_sqft=1000, expenses=expenses)
        _set_fact(conn, "home_office.prior_8829_ratio_bp", 2500)
        result = _compute(conn, rules_path, 100_000)

    assert result["method"] == "actual"
    assert result["blockers"] == []
    assert result["business_ratio_bp"] == 1250
    assert result["prior_8829_ratio_bp"] == 2500
    assert {name: item["business_cents"] for name, item in result["expenses"].items()} == {
        "rent": 13_201,
        "utilities": 2801,
        "insurance": 1101,
        "repairs": 2501,
        "mortgage_interest": 10_500,
        "property_taxes": 2125,
        "casualty_losses": 1075,
        "depreciation": 5000,
        "other": 200,
    }
    for name, amounts in expenses.items():
        assert result["expenses"][name]["direct_cents"] == amounts["direct_cents"]
        assert result["expenses"][name]["indirect_cents"] == amounts["indirect_cents"]
    assert result["tiers"]["otherwise_deductible"]["deduction_cents"] == 13_700
    assert result["tiers"]["operating"]["deduction_cents"] == 19_804
    assert result["tiers"]["depreciation"]["deduction_cents"] == 5000
    assert result["tentative_deduction_cents"] == 38_504
    assert result["deduction_cents"] == 37_429
    assert result["casualty_loss_deduction_cents"] == 1075
    assert result["gross_income_cap_cents"] == 100_000
    assert result["income_limit_reduction_cents"] == 0
    assert result["prior_carryover_cents"] == 0
    assert result["carryover_used_cents"] == 0
    assert result["carryover_remaining_cents"] == 0


def test_actual_excludes_casualty_losses_from_schedule_c_line_30(
    db_path: Path, rules_path: Path
) -> None:
    with connect(db_path) as conn:
        _seed_home_office(conn, office_sqft=100, total_sqft=1000, expenses={
            "casualty_losses": {"direct_cents": 0, "indirect_cents": 500_000},
            "mortgage_interest": {"direct_cents": 0, "indirect_cents": 1_000_000},
            "utilities": {"direct_cents": 0, "indirect_cents": 300_000},
        })
        snapshot = tax_bridge.schedule_c_snapshot(
            conn, start=date(2025, 1, 1), end=date(2025, 12, 31), tax_year=2025,
            config=tax_profile.get_tax_config(conn, 2025), rules_path=rules_path,
        )

    result = snapshot["home_office"]
    assert result["casualty_loss_deduction_cents"] == 50_000
    assert result["deduction_cents"] == 100_000
    assert result["income_limit_reduction_cents"] == 30_000
    assert result["carryover_remaining_cents"] == 30_000
    assert snapshot["line_31_before_home_office_cents"] == 0
    assert snapshot["line_30_home_office_cents"] == 100_000
    assert snapshot["line_31_net_profit_cents"] == -100_000


@pytest.mark.parametrize(
    "income_cents, deduction_cents, operating_cents, carryover_used_cents, remaining_cents",
    [(70_000, 70_000, 50_000, 10_000, 40_000), (0, 20_000, 0, 0, 90_000),
     (-10_000, 20_000, 0, 0, 90_000)],
)
def test_actual_applies_form_8829_tiers_before_depreciation(
    db_path: Path,
    rules_path: Path,
    income_cents: int,
    deduction_cents: int,
    operating_cents: int,
    carryover_used_cents: int,
    remaining_cents: int,
) -> None:
    with connect(db_path) as conn:
        _seed_home_office(conn, expenses={
            "mortgage_interest": {"direct_cents": 20_000, "indirect_cents": 0},
            "rent": {"direct_cents": 40_000, "indirect_cents": 0},
            "depreciation": {"direct_cents": 20_000, "indirect_cents": 0},
        })
        _seed_carryover(conn)
        before = conn.total_changes
        result = _compute(conn, rules_path, income_cents)
        assert conn.total_changes == before

    assert result["blockers"] == []
    assert result["gross_income_cap_cents"] == max(0, income_cents)
    assert result["tentative_deduction_cents"] == 110_000
    assert result["deduction_cents"] == deduction_cents
    assert result["income_limit_reduction_cents"] == 110_000 - deduction_cents
    assert result["prior_carryover_cents"] == 30_000
    assert result["carryover_used_cents"] == carryover_used_cents
    assert result["carryover_remaining_cents"] == remaining_cents
    tiers = result["tiers"]
    assert tiers["otherwise_deductible"]["deduction_cents"] == 20_000
    assert tiers["operating"]["current_expenses_cents"] == 40_000
    assert tiers["operating"]["prior_carryover_cents"] == 30_000
    assert tiers["operating"]["tentative_deduction_cents"] == 70_000
    assert tiers["operating"]["deduction_cents"] == operating_cents
    assert tiers["operating"]["carryover_remaining_cents"] == 70_000 - operating_cents
    assert tiers["depreciation"]["deduction_cents"] == 0
    assert tiers["depreciation"]["carryover_remaining_cents"] == 20_000


@pytest.mark.parametrize("income_cents, deduction_cents", [(100_000, 75_000), (50_000, 50_000), (-1, 0)])
def test_simplified_defers_prior_carryover_without_writes(
    db_path: Path, rules_path: Path, income_cents: int, deduction_cents: int
) -> None:
    with connect(db_path) as conn:
        _seed_home_office(conn, method="simplified")
        _seed_carryover(conn)
        carryover_before = dict(conn.execute("SELECT * FROM carryforwards").fetchone())
        before = conn.total_changes
        result = _compute(conn, rules_path, income_cents, method="simplified")
        assert conn.total_changes == before
        assert dict(conn.execute("SELECT * FROM carryforwards").fetchone()) == carryover_before

    assert result["blockers"] == []
    assert result["tentative_deduction_cents"] == 75_000
    assert result["deduction_cents"] == deduction_cents
    assert result["gross_income_cap_cents"] == max(0, income_cents)
    assert result["income_limit_reduction_cents"] == 75_000 - deduction_cents
    assert result["prior_carryover_cents"] == 30_000
    assert result["carryover_used_cents"] == 0
    assert result["carryover_remaining_cents"] == 30_000


@pytest.mark.parametrize("missing_key", ["home_office.office_sqft", "home_office.total_sqft"])
@pytest.mark.parametrize("missing_status", ["absent", "unknown"])
@pytest.mark.parametrize("schedule_c_only", [False, True])
def test_prior_ratio_does_not_replace_missing_current_area_and_biz_tax_refuses(
    db_path: Path, rules_path: Path, missing_key: str, missing_status: str, schedule_c_only: bool
) -> None:
    with connect(db_path) as conn:
        _seed_home_office(
            conn,
            office_sqft=None if missing_key == "home_office.office_sqft" else 150,
            total_sqft=None if missing_key == "home_office.total_sqft" else 1000,
            expenses={"rent": {"direct_cents": 0, "indirect_cents": 100_000}},
        )
        if missing_status == "unknown":
            _set_fact(conn, missing_key, None, status="unknown")
        _set_fact(conn, "home_office.prior_8829_ratio_bp", 1500)
        _seed_carryover(conn)
        _seed_business_income(conn)
        result = _compute(conn, rules_path, 80_000)
        snapshot = tax_bridge.schedule_c_snapshot(
            conn, start=date(2025, 1, 1), end=date(2025, 12, 31), tax_year=2025,
            config=tax_profile.get_tax_config(conn, 2025), rules_path=rules_path,
        )
        args = Namespace(year="2025", month=None, quarter=None, detail=None,
                         explain=False, schedule_c_only=schedule_c_only, salary=None, filing_status=None)
        biz_result = biz_cmd.handle_tax(args, conn, rules_path=rules_path)

    assert result["prior_8829_ratio_bp"] == 1500
    assert result["deduction_cents"] is None
    assert result["display"] is None
    assert result["blockers"]
    assert missing_key in json.dumps(result["blockers"])
    assert result["carryover_used_cents"] == 0
    assert result["carryover_remaining_cents"] == 30_000
    assert snapshot["line_30_home_office_cents"] is None
    assert snapshot["line_30_home_office"] is None
    assert snapshot["line_31_net_profit_cents"] is None
    assert biz_result["data"]["line_30_home_office_cents"] is None
    assert biz_result["data"]["line_30_home_office"] is None
    assert biz_result["data"]["line_31_net_profit_cents"] is None
    summary = biz_result["data"]["tax_summary"]
    assert summary["total_estimated_tax_cents"] is None
    assert summary["schedule_se"]["status"] == "not_modeled"
    assert missing_key in json.dumps(summary["refusal"]["reasons"])
    assert missing_key in biz_result["cli_report"]


@pytest.mark.parametrize("status", ["absent", "unknown", "declined"])
def test_actual_missing_expenses_blocks_instead_of_implying_zero(
    db_path: Path, rules_path: Path, status: str
) -> None:
    with connect(db_path) as conn:
        _seed_home_office(conn)
        if status != "absent":
            _set_fact(conn, "home_office.expenses", None, status=status)
        _seed_business_income(conn)
        result = _compute(conn, rules_path, 80_000)
        comparison = home_office_tracking.compare_home_office(conn, year=2025, rules_path=rules_path)

    assert result["deduction_cents"] is None
    assert result["tentative_deduction_cents"] is None
    assert result["display"] is None
    assert "home_office.expenses" in json.dumps(result["blockers"])
    assert comparison["data"]["simplified"]["deduction_cents"] == 75_000
    assert comparison["data"]["actual"]["deduction_cents"] is None
    assert comparison["data"]["dollar_impact_cents"] is None
    assert comparison["data"]["preferred_method"] is None
    assert comparison["summary"]["ok"] is False
    assert comparison["summary"]["blockers"] > 0
    assert "home_office.expenses" in comparison["cli_report"]


def test_compare_uses_shared_income_limit_and_preserves_config_and_carryover(
    db_path: Path, rules_path: Path
) -> None:
    with connect(db_path) as conn:
        _seed_home_office(conn, expenses={
            "mortgage_interest": {"direct_cents": 20_000, "indirect_cents": 0},
            "rent": {"direct_cents": 40_000, "indirect_cents": 0},
        })
        _seed_carryover(conn)
        _seed_business_income(conn)
        config_before = tax_profile.get_tax_config(conn, 2025)
        carryover_before = dict(conn.execute("SELECT * FROM carryforwards").fetchone())
        before = conn.total_changes
        result = home_office_tracking.compare_home_office(conn, year=2025, rules_path=rules_path)
        assert result["data"]["simplified"] == _compute(conn, rules_path, 80_000, method="simplified")
        assert result["data"]["actual"] == _compute(conn, rules_path, 80_000)
        assert conn.total_changes == before
        assert tax_profile.get_tax_config(conn, 2025) == config_before
        assert dict(conn.execute("SELECT * FROM carryforwards").fetchone()) == carryover_before

    data = result["data"]
    assert data["tax_year"] == 2025
    assert data["configured_method"] == "actual"
    assert data["income_limit_cents"] == 80_000
    assert data["simplified"]["deduction_cents"] == 75_000
    assert data["simplified"]["carryover_remaining_cents"] == 30_000
    assert data["actual"]["tentative_deduction_cents"] == 90_000
    assert data["actual"]["deduction_cents"] == 80_000
    assert data["actual"]["carryover_used_cents"] == 20_000
    assert data["actual"]["carryover_remaining_cents"] == 10_000
    assert data["dollar_impact_cents"] == 5000
    assert data["preferred_method"] == "actual"
    assert data["carryover_statement"] == (
        "A simplified year defers carryover; it does not destroy the prior Form 8829 carryover."
    )
    assert result["summary"] == {"ok": True, "blockers": 0}
    assert "$750.00" in result["cli_report"]
    assert "$800.00" in result["cli_report"]
    assert data["carryover_statement"] in result["cli_report"]


def test_compare_reports_casualty_loss_separately_from_schedule_c_deductions(
    db_path: Path, rules_path: Path
) -> None:
    with connect(db_path) as conn:
        _seed_home_office(conn, office_sqft=100, total_sqft=1000, expenses={
            "casualty_losses": {"direct_cents": 0, "indirect_cents": 500_000},
            "mortgage_interest": {"direct_cents": 0, "indirect_cents": 1_000_000},
            "utilities": {"direct_cents": 0, "indirect_cents": 300_000},
        })
        before = conn.total_changes
        result = home_office_tracking.compare_home_office(conn, year=2025, rules_path=rules_path)
        assert conn.total_changes == before

    data = result["data"]
    assert data["income_limit_cents"] == 0
    assert data["actual"]["deduction_cents"] == 100_000
    assert data["actual"]["casualty_loss_deduction_cents"] == 50_000
    assert data["actual"]["income_limit_reduction_cents"] == 30_000
    assert data["actual"]["carryover_remaining_cents"] == 30_000
    assert data["simplified"]["deduction_cents"] == 0
    assert data["dollar_impact_cents"] == 100_000
    assert data["preferred_method"] == "actual"
    assert result["summary"] == {"ok": True, "blockers": 0}
    assert "Actual: $1,000.00; income-limit reduction $300.00" in result["cli_report"]
    assert (
        "Casualty loss deduction (separate from Schedule C line 30): $500.00"
        in result["cli_report"]
    )
    assert "Actual minus simplified deduction: $1,000.00" in result["cli_report"]


def test_tax_compare_cli_leaf_reaches_real_handler(
    db_path: Path, rules_path: Path, monkeypatch, capsys
) -> None:
    monkeypatch.setattr(tax_bridge, "load_rules", lambda *args, **kwargs: SimpleNamespace(split_rules=[]))
    args = build_parser().parse_args(["tax", "home-office", "compare", "--year", "2025"])
    assert args.command_name == "tax.home-office.compare"
    assert args.func is home_office_tracking.handle_compare
    with connect(db_path) as conn:
        _seed_home_office(conn, expenses={"rent": {"direct_cents": 10_000, "indirect_cents": 0}})
        _seed_business_income(conn)
        before = conn.total_changes
        handled = args.func(args, conn, rules_path=rules_path)
        assert conn.total_changes == before
    assert handled["data"]["actual"]["deduction_cents"] == 10_000
    assert handled["data"]["preferred_method"] == "simplified"
    assert main(["tax", "home-office", "compare", "--year", "2025"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "success"
    assert payload["data"]["actual"]["deduction_cents"] == 10_000
    assert payload["data"]["simplified"]["deduction_cents"] == 75_000
    assert payload["data"].get("implemented") is not False


@pytest.mark.parametrize("category", ["Rent", "Utilities"])
@pytest.mark.parametrize("method", ["simplified", "actual"])
def test_home_office_split_rule_conflict_has_clear_message(
    db_path: Path, rules_path: Path, category: str, method: str
) -> None:
    rules_path.write_text(
        f"split_rules:\n  - match:\n      category: {category}\n"
        f"    business_pct: 25\n    business_category: {category}\n    personal_category: {category}\n",
        encoding="utf-8",
    )
    with connect(db_path) as conn:
        _seed_home_office(conn, method=method, expenses={"rent": {"direct_cents": 0, "indirect_cents": 100_000}})
        before = conn.total_changes
        with pytest.raises(ValueError, match="Rent/Utilities split rules"):
            _compute(conn, rules_path, 80_000, method=method)
        with pytest.raises(ValueError, match="Rent/Utilities split rules"):
            home_office_tracking.compare_home_office(conn, year=2025, rules_path=rules_path)
        assert conn.total_changes == before
