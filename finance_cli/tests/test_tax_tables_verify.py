from __future__ import annotations

import copy
import json
from datetime import date, timedelta
from pathlib import Path

import pytest

from finance_cli.__main__ import main
from finance_cli.advisory.tax_tables import load_year
from finance_cli.commands import tax_cmd
from finance_cli.db import initialize_database

# Shipped entries carry as_of 2026-10-01 (schema.AS_OF_DEFAULT) except the Schedule C line maps, re-checked against
# the 2025 and 2026 forms on 2026-11-30.
_AS_OF = date(2026, 10, 1)


@pytest.fixture(autouse=True)
def _tax_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(db_path)
    monkeypatch.setattr(tax_cmd, "_today", lambda: _AS_OF + timedelta(days=21))


def _run(argv: list[str], capsys) -> tuple[int, dict]:
    code = main(argv)
    return code, json.loads(capsys.readouterr().out)


def _issues(payload: dict, kind: str) -> list[dict]:
    return [issue for issue in payload["data"]["issues"] if issue["kind"] == kind]


def test_verify_fresh_verified_year_exits_zero(capsys) -> None:
    code, payload = _run(["tax", "tables", "verify", "--year", "2025"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["ok"] is True
    assert payload["data"]["issues"] == []
    assert payload["summary"]["verified_ratio"] == 1.0
    assert payload["summary"]["next_command"] is None


def test_verify_stale_as_of_exits_one_with_next_command(monkeypatch, capsys) -> None:
    monkeypatch.setattr(tax_cmd, "_today", lambda: _AS_OF + timedelta(days=120))
    code, payload = _run(["tax", "tables", "verify", "--year", "2025"], capsys)
    assert code == 1
    assert payload["data"]["ok"] is False
    stale = _issues(payload, "stale_as_of")
    assert stale and all(issue["age_days"] == 120 for issue in stale)
    assert "schedule_c_lines" not in {issue["key"] for issue in stale}  # 61 days old: fresh
    expected_next = "finance_cli tax tables verify --year 2025 --live-checklist"
    assert payload["data"]["next_command"] == expected_next
    assert payload["summary"]["next_command"] == expected_next
    assert payload["summary"]["verified_ratio"] == round(1 / len(load_year(2025).entries), 4)


def test_verify_age_exactly_90_days_is_fresh() -> None:
    report = tax_cmd.verify_tax_year(2025, today=_AS_OF + timedelta(days=90))
    assert report["ok"] is True
    stale = tax_cmd.verify_tax_year(2025, today=_AS_OF + timedelta(days=91))
    assert stale["ok"] is False


def test_verify_provisional_year_exits_one(capsys) -> None:
    code, payload = _run(["tax", "tables", "verify", "--year", "2026"], capsys)
    assert code == 1
    assert payload["data"]["ok"] is False
    provisional = _issues(payload, "unverified_status")
    assert provisional and all(issue["status"] == "provisional" for issue in provisional)
    assert 0.0 < payload["summary"]["verified_ratio"] < 1.0
    assert payload["summary"]["next_command"] == "finance_cli tax tables verify --year 2026 --live-checklist"


def test_verify_unshipped_year_reports_unshipped_issue(capsys) -> None:
    code, payload = _run(["tax", "tables", "verify", "--year", "2019"], capsys)
    assert code == 1
    assert payload["data"]["shipped"] is False
    assert payload["data"]["issues"][0]["kind"] == "unshipped_year"
    assert payload["data"]["verified_ratio"] == 0.0
    assert payload["summary"]["next_command"] == "finance_cli tax tables verify --year 2019 --live-checklist"


def test_verify_default_year_matches_default_tax_year(capsys) -> None:
    code, payload = _run(["tax", "tables", "verify"], capsys)
    assert payload["data"]["year"] == 2026
    assert code == (0 if payload["data"]["ok"] else 1)


def test_verify_live_checklist_lists_register(capsys) -> None:
    code, payload = _run(["tax", "tables", "verify", "--year", "2025", "--live-checklist"], capsys)
    assert code == 0
    tables = load_year(2025)
    assert payload["data"]["year"] == 2025
    assert payload["data"]["count"] == len(tables.verify_live) > 0
    assert [item["key"] for item in payload["data"]["verify_live"]] == [item["key"] for item in tables.verify_live]
    assert payload["summary"]["count"] == len(tables.verify_live)


def test_verify_tax_year_flags_schema_and_provenance_gaps() -> None:
    tables = copy.deepcopy(load_year(2025))
    tables.entries["mileage_rate_cents"]["source"] = ""
    tables.entries["mileage_rate_cents"]["as_of"] = "10/01/2026"
    tables.entries["home_office.simplified_rate_cents"] = {
        "value": None,
        "source": "x",
        "url": "u",
        "as_of": "2026-10-01",
        "status": "bogus",
    }
    report = tax_cmd.verify_tax_year(2025, today=_AS_OF, tables=tables)
    assert report["ok"] is False
    kinds = {(issue["key"], issue["kind"]) for issue in report["issues"]}
    assert ("mileage_rate_cents", "schema_invalid") in kinds
    assert ("home_office.simplified_rate_cents", "schema_invalid") in kinds
    assert report["verified_count"] < report["total_count"]


def test_verify_tax_year_flags_non_monotonic_brackets() -> None:
    tables = copy.deepcopy(load_year(2025))
    rows = list(tables.ny_brackets["single"])
    lower, upper, rate = rows[1]
    rows[1] = (lower, upper, rows[0][2])  # rate no longer strictly increasing
    tables.ny_brackets["single"] = rows
    report = tax_cmd.verify_tax_year(2025, today=_AS_OF, tables=tables)
    issues = [issue for issue in report["issues"] if issue["kind"] == "non_monotonic_brackets"]
    assert [issue["key"] for issue in issues] == ["ny_brackets.single"]


def test_verify_tax_year_flags_mfj_double_single_violation() -> None:
    tables = copy.deepcopy(load_year(2025))
    tables.standard_deduction["married_filing_jointly"] += 100
    first = list(tables.federal_brackets_bounds["married_filing_jointly"])
    lower, upper, rate = first[1]
    first[1] = (lower + 1, upper, rate)
    tables.federal_brackets_bounds["married_filing_jointly"] = first
    report = tax_cmd.verify_tax_year(2025, today=_AS_OF, tables=tables)
    keys = {issue["key"] for issue in report["issues"] if issue["kind"] == "mfj_double_single_violation"}
    assert keys == {"standard_deduction.married_filing_jointly", "federal_brackets.married_filing_jointly"}


def test_verify_tax_year_flags_unresolved_verify_live_item() -> None:
    tables = copy.deepcopy(load_year(2025))
    tables.verify_live[0] = {**tables.verify_live[0], "key": "extra_register_item", "status": "provisional"}
    report = tax_cmd.verify_tax_year(2025, today=_AS_OF, tables=tables)
    unresolved = [issue for issue in report["issues"] if issue["kind"] == "unresolved_verify_live"]
    assert [issue["key"] for issue in unresolved] == ["verify_live.extra_register_item"]


def test_diff_observed_match_exits_zero(capsys) -> None:
    tables = load_year(2025)
    observed = [
        {
            "key": "standard_deduction.single",
            "value": tables.entries["standard_deduction.single"]["value"],
            "source_url": "https://www.irs.gov/",
        },
        {"key": "mileage_rate_cents", "value": tables.mileage_rate_cents},
    ]
    code, payload = _run(["tax", "tables", "diff", "--year", "2025", "--observed", json.dumps(observed)], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["ok"] is True
    assert payload["data"]["mismatches"] == []
    assert payload["data"]["matched"] == ["standard_deduction.single", "mileage_rate_cents"]


def test_diff_observed_mismatch_exits_one_and_lists_it(tmp_path: Path, capsys) -> None:
    expected = load_year(2025).entries["standard_deduction.single"]["value"]
    observed_path = tmp_path / "observed.json"
    observed_path.write_text(
        json.dumps(
            [
                {"key": "standard_deduction.single", "value": expected + 100, "source_url": "https://example.test/x"},
                {"key": "not_a_key", "value": 1},
            ]
        ),
        encoding="utf-8",
    )
    code, payload = _run(["tax", "tables", "diff", "--year", "2025", "--observed", str(observed_path)], capsys)
    assert code == 1
    assert payload["data"]["ok"] is False
    assert payload["data"]["mismatches"] == [
        {
            "key": "standard_deduction.single",
            "expected": expected,
            "observed": expected + 100,
            "source_url": "https://example.test/x",
        }
    ]
    assert payload["data"]["unknown_keys"] == ["not_a_key"]
    assert payload["summary"]["mismatch_count"] == 1
    assert payload["summary"]["matched_count"] == 0


def test_diff_observed_mapping_and_structured_values(capsys) -> None:
    tables = load_year(2025)
    observed = {
        "standard_deduction.single": tables.standard_deduction["single"],
        "federal_brackets.single": tax_cmd._plain(tables.federal_brackets["single"]),
    }
    code, payload = _run(["tax", "tables", "diff", "--year", "2025", "--observed", json.dumps(observed)], capsys)
    assert code == 0, payload
    assert sorted(payload["data"]["matched"]) == ["federal_brackets.single", "standard_deduction.single"]


def test_diff_between_years_reports_changes(capsys) -> None:
    code, payload = _run(["tax", "tables", "diff", "--from", "2025", "--to", "2026"], capsys)
    assert code == 0
    assert payload["data"]["from_year"] == 2025 and payload["data"]["to_year"] == 2026
    changed = {item["key"] for item in payload["data"]["changed"]}
    assert "standard_deduction.single" in changed
    assert "ny_brackets.single" in payload["data"]["unchanged"]
    assert payload["summary"]["changed_count"] == len(payload["data"]["changed"])


def test_diff_bare_defaults_to_prior_vs_default_year(capsys) -> None:
    code, payload = _run(["tax", "tables", "diff"], capsys)
    assert code == 0
    assert payload["status"] == "success"
    assert (payload["data"]["from_year"], payload["data"]["to_year"]) == (2025, 2026)


def test_diff_rejects_year_without_observed_and_unpaired_from_to(capsys) -> None:
    code, payload = _run(["tax", "tables", "diff", "--year", "2025"], capsys)
    assert code == 1
    assert payload["error_code"] == "invalid_arguments"
    code, payload = _run(["tax", "tables", "diff", "--from", "2025"], capsys)
    assert code == 1
    assert payload["error_code"] == "invalid_arguments"


def test_diff_invalid_observed_json_is_validation_error(capsys) -> None:
    code, payload = _run(["tax", "tables", "diff", "--year", "2025", "--observed", "{not json"], capsys)
    assert code == 1
    assert payload["error_code"] == "invalid_observed"


def test_tax_help_epilog_points_at_tax_profile_setup_check(capsys) -> None:
    with pytest.raises(SystemExit):
        main(["tax", "--help"])
    out = capsys.readouterr().out
    assert "finance_cli setup check --profile tax" in out
