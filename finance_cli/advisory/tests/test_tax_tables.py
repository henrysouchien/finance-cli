import ast
import pathlib
from datetime import date
from decimal import Decimal

import pytest

from finance_cli.advisory import tax_brackets_data
from finance_cli.advisory.tax_tables import (
    DEFAULT_TAX_YEAR,
    SUPPORTED_TAX_YEARS,
    UnsupportedTaxYear,
    YearTaxTables,
    default_year,
    load_year,
)


TAX_TABLES_DIR = pathlib.Path(__file__).parent.parent / "tax_tables"
BIZ_CMD_PATH = pathlib.Path(__file__).parents[2] / "commands" / "biz_cmd.py"

ALLOWED_ROOTS = frozenset({
    "decimal", "dataclasses", "typing", "enum", "math", "itertools",
    "functools", "collections", "__future__",
})
CANONICAL_STATUSES = (
    "single",
    "married_filing_jointly",
    "married_filing_separately",
    "head_of_household",
)
ALL_STATUS_KEYS = CANONICAL_STATUSES + ("mfj", "mfs", "hoh")
YEARS = (2025, 2026)


def test_supported_years_and_default() -> None:
    assert SUPPORTED_TAX_YEARS == frozenset({2025, 2026})
    assert DEFAULT_TAX_YEAR == 2026


def test_standard_deduction_single_by_year() -> None:
    assert load_year(2025).standard_deduction["single"] == 1575000
    assert load_year(2026).standard_deduction["single"] == 1610000


@pytest.mark.parametrize("year", YEARS)
def test_load_year_returns_year_tables(year: int) -> None:
    tables = load_year(year)
    assert isinstance(tables, YearTaxTables)
    assert tables.year == year
    assert load_year(year) is tables


@pytest.mark.parametrize("year", [2024, 2027, 1999])
def test_unsupported_year_raises_with_verify_hint(year: int) -> None:
    with pytest.raises(UnsupportedTaxYear) as excinfo:
        load_year(year)
    assert excinfo.value.year == year
    assert "tax tables verify" in str(excinfo.value)
    assert f"--year {year}" in str(excinfo.value)
    assert isinstance(excinfo.value, ValueError)


def test_default_year() -> None:
    assert default_year() == 2026
    assert default_year(date(2025, 5, 1)) == 2025
    assert default_year(2026) == 2026
    assert default_year("2025-12-31") == 2025
    with pytest.raises(UnsupportedTaxYear):
        default_year(date(2027, 1, 1))


@pytest.mark.parametrize("year", YEARS)
def test_status_aliases_present_and_consistent(year: int) -> None:
    tables = load_year(year)
    for mapping in (
        tables.standard_deduction,
        tables.federal_brackets,
        tables.federal_brackets_bounds,
        tables.qbi_thresholds,
        tables.ny_standard_deduction,
        tables.ny_brackets,
        tables.nyc_brackets,
    ):
        assert set(ALL_STATUS_KEYS) <= set(mapping)
        assert mapping["mfj"] == mapping["married_filing_jointly"]
        assert mapping["mfs"] == mapping["married_filing_separately"]
        assert mapping["hoh"] == mapping["head_of_household"]


@pytest.mark.parametrize("year", YEARS)
def test_entries_are_fully_sourced(year: int) -> None:
    entries = load_year(year).entries
    assert entries
    for key, item in entries.items():
        assert item["value"] is not None, key
        assert item["source"], key
        assert item["url"], key
        assert item["as_of"], key
        assert item["status"] in {"verified", "provisional", "unverified"}, key


@pytest.mark.parametrize("year", YEARS)
def test_federal_bounds_match_brackets(year: int) -> None:
    tables = load_year(year)
    for status in CANONICAL_STATUSES:
        brackets = tables.federal_brackets[status]
        bounds = tables.federal_bracket_tuples(status)
        assert len(bounds) == len(brackets)
        for (lower, rate_pct), (b_lower, _b_upper, b_rate) in zip(brackets, bounds):
            assert lower == b_lower
            assert b_rate == float(rate_pct / Decimal(100))
    with pytest.raises(ValueError):
        tables.federal_bracket_tuples("widow")


def _assert_monotonic(bounds: list[tuple[int, int | None, float]]) -> None:
    assert bounds[0][0] == 0
    assert bounds[-1][1] is None
    for (lower, upper, rate), (next_lower, _next_upper, next_rate) in zip(bounds, bounds[1:]):
        assert upper is not None
        assert lower < upper == next_lower
        assert rate < next_rate


@pytest.mark.parametrize("year", YEARS)
def test_brackets_are_monotonic(year: int) -> None:
    tables = load_year(year)
    for status in ALL_STATUS_KEYS:
        _assert_monotonic(tables.federal_brackets_bounds[status])
        _assert_monotonic(tables.ny_brackets[status])
        _assert_monotonic(tables.nyc_brackets[status])


@pytest.mark.parametrize("year", YEARS)
def test_mfj_doubles_single(year: int) -> None:
    tables = load_year(year)
    assert tables.standard_deduction["mfj"] == 2 * tables.standard_deduction["single"]
    assert tables.qbi_thresholds["mfj"] == 2 * tables.qbi_thresholds["single"]
    single = tables.federal_brackets["single"]
    mfj = tables.federal_brackets["mfj"]
    # The top (37%) threshold is not doubled; every lower threshold is.
    for (single_lower, single_rate), (mfj_lower, mfj_rate) in list(zip(single, mfj))[:-1]:
        assert mfj_lower == 2 * single_lower
        assert mfj_rate == single_rate


def test_known_federal_values() -> None:
    assert load_year(2025).standard_deduction["head_of_household"] == 23_625_00
    assert load_year(2026).standard_deduction["married_filing_jointly"] == 32_200_00
    assert load_year(2025).federal_brackets["single"][1] == (11_925_00, Decimal("12"))
    assert load_year(2025).fica["ss_wage_base_cents"] == 17_610_000
    assert load_year(2026).fica["ss_wage_base_cents"] == 18_450_000
    assert load_year(2025).se_tax["ss_wage_base_cents"] == 17_610_000
    assert load_year(2026).se_tax["floor_cents"] == 40_000


def test_year_specific_values_differ() -> None:
    assert load_year(2025).form_1099_thresholds["nec_cents"] == 60_000
    assert load_year(2026).form_1099_thresholds["nec_cents"] == 200_000
    assert load_year(2025).qbi_thresholds["single"] != load_year(2026).qbi_thresholds["single"]
    assert load_year(2025).deadlines["federal"]["due_date"] == "2026-04-15"
    assert load_year(2026).deadlines["US-FED"]["due_date"] == "2027-04-15"

    assert load_year(2026).ny_brackets == load_year(2025).ny_brackets
    assert load_year(2026).nyc_brackets == load_year(2025).nyc_brackets
    assert load_year(2026).ny_standard_deduction == load_year(2025).ny_standard_deduction

@pytest.mark.parametrize("year", YEARS)
def test_ancillary_tables_shape(year: int) -> None:
    tables = load_year(year)
    assert tables.home_office == {"simplified_rate_cents_per_sqft": 500, "simplified_max_sqft": 300}
    assert tables.mileage_rate_cents == 70
    assert tables.nyc_ubt == {"rate": 0.04, "threshold_cents": 9_500_000}
    assert tables.schedule_c_lines["31"] == "Net profit or (loss)"
    assert set(tables.payment_payee_hints) == {"US-FED", "US-NY"}
    assert tables.deadlines["NY"] is tables.deadlines["US-NY"]
    assert tables.deadlines["federal"]["status"] in {"verified", "provisional", "unverified"}
    assert any(item["form"] == "IT-204-LL" for item in tables.side_filings)
    for item in tables.verify_live:
        assert {"key", "description", "source", "url", "as_of", "status"} <= set(item)


def test_tax_brackets_data_is_view_of_tables() -> None:
    for year in YEARS:
        tables = load_year(year)
        assert set(tax_brackets_data.STANDARD_DEDUCTION[year]) == set(CANONICAL_STATUSES)
        assert set(tax_brackets_data.FEDERAL_BRACKETS[year]) == set(CANONICAL_STATUSES)
        for status in CANONICAL_STATUSES:
            assert tax_brackets_data.STANDARD_DEDUCTION[year][status] == tables.standard_deduction[status]
            assert tax_brackets_data.FEDERAL_BRACKETS[year][status] == tables.federal_brackets[status]
        assert tax_brackets_data.FICA_CONSTANTS[year] == tables.fica
    assert tax_brackets_data.SUPPORTED_TAX_YEARS == SUPPORTED_TAX_YEARS


def test_tax_tables_imports_stay_in_allowlist() -> None:
    py_files = sorted(TAX_TABLES_DIR.glob("*.py"))
    assert {p.name for p in py_files} >= {"__init__.py", "schema.py", "loader.py", "ty2025.py", "ty2026.py"}
    for py_file in py_files:
        tree = ast.parse(py_file.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] in ALLOWED_ROOTS or alias.name.startswith("finance_cli.advisory"), (
                        py_file,
                        alias.name,
                    )
            elif isinstance(node, ast.ImportFrom):
                if node.level and node.level > 0:
                    continue
                module = node.module or ""
                assert module.split(".")[0] in ALLOWED_ROOTS or module.startswith("finance_cli.advisory"), (
                    py_file,
                    module,
                )


def test_biz_cmd_has_no_inline_statutory_tables() -> None:
    text = BIZ_CMD_PATH.read_text()
    for suffix in (
        "STANDARD_DEDUCTION_2025",
        "BRACKETS_2025",
    ):
        literal = "_FED_" + suffix
        assert literal not in text, literal
    for literal in (
        "_NY_STANDARD_DEDUCTION_2025",
        "_NYC_BRACKETS_2025",
        "_NYC_UBT_RATE",
        "_NYC_UBT_THRESHOLD_CENTS",
        "_SE_TAX_PARAMS",
        "_QBI_THRESHOLDS",
        "_MILEAGE_RATES_CENTS",
        "_year_param",
    ):
        assert literal not in text, literal
