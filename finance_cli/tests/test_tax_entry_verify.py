"""FreeTaxUSA screen map, `tax entry verify` readback diff and `tax presend-packet` / explainer (W14, W15)."""

from __future__ import annotations

import copy
import json
import shlex
from argparse import Namespace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator

from finance_cli import tax_payments, tax_profile, tax_review
from finance_cli.tests._tax_review_fixtures import agency_record, synthetic_snapshots_match_the_books
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError

YEAR = 2025
FROZEN_NOW = datetime(2026, 4, 1, 16, 0, tzinfo=timezone.utc)
TITLE = "FreeTaxUSA\u00ae -- "
GOLDEN_PATH = Path(__file__).parent / "fixtures" / "tax" / "filing_export_min.json"
PAYMENT_PAGE = "Extension and Other Tax Payments"
NOL_PAGE = "Net Operating Loss Carryforward Information"

EXPECTED_SECTION_TITLES = {
    "Income": [
        "Your Income", "Your Investment and Savings Accounts", "Interest Income (Form 1099-INT)",
        "Dividend Income (Form 1099-DIV)", "Stock or Investment Sale Information", "Wash Sale Information",
        "Attach Summary Statement", "Capital Loss Carryovers from Last Year", "Section 1256 Contracts Marked to Market",
        "Form 1099-MISC Income",
    ],
    "Schedule C": [
        "Your Business Income (Schedule C)", "Basic Business Information", "Other Income and Returns Expense",
        "Business Expenses", "Your Home Office Info", "Qualified Business Income",
        "Self-Employed Health Care Insurance", "Long-Term Care Insurance",
    ],
    "Other income / elections": [
        "Other Sources of Income", "Net Operating Loss Carryforward Information", "Cryptocurrency",
        "Foreign Accounts and Trusts", "Qualified Business Income Deduction Carryforward",
    ],
    "Deductions/credits": [
        "Standard or Itemized Deductions", "IRA Contribution Amounts", "Foreign Tax Credit or Foreign Tax Deduction",
        "Earned Income Credit Questions", "Retirement Savings Credit",
    ],
    "Payments": ["Extension and Other Tax Payments", "New York Payments"],
    "Summaries": ["Federal Tax Summary", "Your 2025 Income Summary", "Deductions Summary", "New York Tax Summary"],
    "State (NY)": [
        "Full-Year Resident", "New York City Resident", "New York Standard or Itemized Deductions", "New York Credits",
        "New York Real Property Tax Credit", "New York Miscellaneous Topics",
    ],
    "Checkout/post": [
        "Check for Documents", "Refund Maximizer", "Order Products", "Order Summary / Method of Payment",
        "Order Payment", "Prior Year AGI", "View Return Status and Print Your Copy",
    ],
}
HUMAN_ONLY = [
    "Personal Information Summary", "Your Dependents and Qualifying Children", "Filing Status",
    "Order Summary / Method of Payment", "Order Payment", "Prior Year AGI",
]


# ---------------------------------------------------------------------------
# Fixtures and builders
# ---------------------------------------------------------------------------


@pytest.fixture()
def conn(tmp_path: Path, monkeypatch):
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    synthetic_snapshots_match_the_books(monkeypatch)
    monkeypatch.setattr(tax_review, "_utc_now", lambda: FROZEN_NOW)
    monkeypatch.setattr(tax_review, "_readiness_blockers", lambda _conn, _year: ([], None))
    with connect(path) as db:
        for year in (YEAR, YEAR + 1):
            tax_profile.set_fact(db, year, "prep.mode", "self_prep", status="attested", source="user")
            tax_profile.set_fact(
                db,
                year,
                "prep.ack",
                {"version": "v1", "acknowledged_at": "2026-03-01T00:00:00+00:00", "statement_sha256": "abc"},
                status="attested",
                source="user",
            )
        db.commit()
        yield db


def _ns(**kwargs: Any) -> Namespace:
    base = {"year": YEAR, "commit": False, "reason": None}
    base.update(kwargs)
    return Namespace(**base)


def _error(call) -> ValidationError:
    with pytest.raises(ValidationError) as excinfo:
        call()
    return excinfo.value


def _count(conn, table: str) -> int:
    return int(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])


def _golden() -> dict[str, Any]:
    return copy.deepcopy(json.loads(GOLDEN_PATH.read_text(encoding="utf-8")))


def _row(key: str, cents: int | None, *, status: str = "matched", title: str = "Schedule C", text: str | None = None, **extra: Any) -> dict[str, Any]:
    row = {
        "entry_key": key,
        "page_title": TITLE + title,
        "saved_at": "2026-03-30T10:00:00Z",
        "readback_text": text if text is not None else ("" if cents is None else f"${cents / 100:,.0f}"),
        "readback_value_cents": cents,
        "status": status,
        "screenshot": "shots/page.png",
        "sha256": "a" * 64,
    }
    row.update(extra)
    return row


def _golden_rows() -> list[dict[str, Any]]:
    return [
        _row("schedule_c.line_1", 12_500_000),
        _row("doc.1099-DIV.doc_42.box_1a", 123_456, title="Dividend Income (Form 1099-DIV)"),
        _row("carryforward.capital_loss_lt", 350_000, title="Capital Loss Carryovers from Last Year"),
        _row("payment.us_fed.extension", 500_000, title=PAYMENT_PAGE),
        _row("election.de_minimis_safe_harbor", None, text="elect", title="Basic Business Information"),
        _row("schedule_c.other_expenses.explanation", None, text="Software subscriptions for consulting work", title="Business Expenses"),
        _row("se_tax", None, status="do_not_enter_ok", title="Federal Tax Summary"),
        _row("nol_as_deduction", None, status="do_not_enter_ok", title=NOL_PAGE),
    ]


def _readback(rows: list[dict[str, Any]] | None = None, **sections: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "entries": rows if rows is not None else _golden_rows(),
        "summaries": [
            {"page_title": TITLE + "Federal Tax Summary", "text_sha256": "b" * 64, "screenshot": "s.png", "captured_at": "2026-03-30T11:00:00Z", "key_values": {}}
        ],
        "diagnostics": [{"page_title": TITLE + "Diagnostics", "text_sha256": "c" * 64}],
        "worksheets": [{"page_title": TITLE + "NOL Worksheet", "text_sha256": "d" * 64}],
        "printed_return": {"path": "return.pdf", "sha256": "e" * 64},
    }
    data.update(sections)
    return data


def _verify(payload: dict[str, Any], readback: Any, **kwargs: Any) -> dict[str, Any]:
    return tax_review.verify_entry_readback(payload, tax_review.normalize_readback(readback), **kwargs)


def _with_row(rows: list[dict[str, Any]], key: str, **changes: Any) -> list[dict[str, Any]]:
    return [{**row, **changes} if row["entry_key"] == key else row for row in rows]


def _write(tmp_path: Path, name: str, data: Any) -> str:
    path = tmp_path / name
    path.write_text(json.dumps(data), encoding="utf-8")
    return str(path)


def _freeze_golden(conn, payload: dict[str, Any] | None = None) -> dict[str, Any]:
    payload = payload if payload is not None else _golden()
    sha = payload["snapshot"]["sha256"]
    payload["snapshot"] = {"id": "tfs_golden", "sha256": sha}
    conn.execute(
        """
        INSERT INTO tax_filing_snapshots
            (id, tax_year, version, ledger_fingerprint, profile_fingerprint, sha256, payload_json,
             markdown, tables_used_json, blockers_json, frozen)
        VALUES ('tfs_golden', ?, 1, 'l', 'p', ?, ?, '# md', '[]', '[]', 1)
        """,
        (YEAR, sha, json.dumps(payload)),
    )
    conn.commit()
    return payload


def _verified_payment(conn) -> str:
    return tax_payments.handle_payments_add(
        _ns(amount_cents=500_000, paid_on="2025-04-15", kind="extension", verification="agency_record", designated_year=YEAR, origin="user", evidence_sha256=agency_record(conn), commit=True, reason="IRS record"),
        conn,
    )["data"]["payment"]["id"]


def _entry_verify(conn, tmp_path: Path, readback: dict[str, Any], *, commit: bool = False, name: str = "readback.json", **extra: Any) -> dict[str, Any]:
    path = _write(tmp_path, name, readback)
    return tax_review.handle_entry_verify(_ns(readback=path, commit=commit, reason="verify the readback" if commit else None, **extra), conn)


# ---------------------------------------------------------------------------
# W14: ftu_screens.yaml
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def screens() -> dict[str, Any]:
    return tax_review.load_ftu_screens()


@pytest.fixture(scope="module")
def entry_kinds() -> list[str]:
    schema = tax_review.load_entry_payload_schema()
    return list(schema["$defs"]["entry"]["properties"]["kind"]["enum"])


def _all_titles(screens: dict[str, Any]) -> list[dict[str, Any]]:
    return [title for section in screens["screens"] for title in section["titles"]]


def test_screens_header_is_seeded_unverified(screens: dict[str, Any]) -> None:
    assert screens["schema_version"] == 1
    assert screens["recorded_on"] == "2026-10-16"
    assert screens["verified_on"] is None
    assert screens["title_prefix"] == TITLE


def test_entry_key_kinds_are_exactly_the_payload_schema_kinds(screens: dict[str, Any], entry_kinds: list[str]) -> None:
    assert screens["entry_key_kinds"] == ["amount", "document_box", "carryforward", "payment", "election", "text"]
    assert sorted(screens["entry_key_kinds"]) == sorted(entry_kinds)


def test_every_screen_kind_validates_against_entry_payload_schema(screens: dict[str, Any], entry_kinds: list[str]) -> None:
    schema = tax_review.load_entry_payload_schema()
    Draft202012Validator.check_schema(schema)
    for title in _all_titles(screens):
        assert set(title["kinds"]) <= set(entry_kinds), title["title"]
        assert isinstance(title["entry_keys"], list) and all(isinstance(key, str) and key for key in title["entry_keys"])
        assert bool(title["kinds"]) == bool(title["entry_keys"]) or title["title"] == "Net Operating Loss Carryforward Information"
        # an entry of each declared kind is a legal payload entry (the screen never invents a kind)
        for kind in title["kinds"]:
            entry = {
                "entry_key": "probe.key", "kind": kind, "jurisdiction": "US-FED", "precision": "none", "status": "CONFIRMED",
                "provenance_ids": ["p"], "do_not_enter": False,
                **({"amount_cents": 1} if kind in {"amount", "document_box", "carryforward", "payment"} else {}),
                **({"choice": "x"} if kind == "election" else {}),
                **({"text": "x"} if kind == "text" else {}),
                **({"item": "other", "evidence_class": "SRC"} if kind == "carryforward" else {}),
                **({"included_in_filing": True} if kind == "payment" else {}),
            }
            payload = {**_golden(), "entry_payload": [entry]}
            assert list(Draft202012Validator(schema).iter_errors(payload)) == [], (title["title"], kind)


def test_screens_cover_the_eight_sections_with_the_observed_titles(screens: dict[str, Any]) -> None:
    by_section = {section["section"]: [item["title"] for item in section["titles"]] for section in screens["screens"]}
    for section, titles in EXPECTED_SECTION_TITLES.items():
        assert by_section[section] == titles, section
    assert set(by_section) - set(EXPECTED_SECTION_TITLES) == {"Personal (human only)"}
    assert all(not title.startswith(TITLE) for titles in by_section.values() for title in titles)


def test_human_only_and_checkout_stop_titles_are_marked_and_unverified(screens: dict[str, Any]) -> None:
    assert screens["human_only_titles"] == HUMAN_ONLY
    assert screens["checkout_stop_titles"] == ["Order Summary / Method of Payment", "Order Payment"]
    flagged = {item["title"] for item in _all_titles(screens) if item["human_only"]}
    assert flagged == set(HUMAN_ONLY)
    stops = {item["title"] for item in _all_titles(screens) if item.get("stop")}
    assert stops == set(screens["checkout_stop_titles"])
    for item in _all_titles(screens):
        assert item["verified_on"] is None, item["title"]
        if item["human_only"]:
            assert item["kinds"] == [] and item["entry_keys"] == []  # the worker never enters these


def test_payment_and_nol_screens_bind_to_the_right_keys(screens: dict[str, Any]) -> None:
    titles = {item["title"]: item for item in _all_titles(screens)}
    for name in ("Extension and Other Tax Payments", "New York Payments"):
        assert titles[name]["kinds"] == ["payment"] and titles[name]["entry_keys"] == ["payment.*"]
    nol = titles["Net Operating Loss Carryforward Information"]
    assert set(nol["do_not_enter_keys"]) == {"nol_carryforward", "nol_as_deduction"}
    for name in ("Federal Tax Summary", "Your 2025 Income Summary", "Deductions Summary", "New York Tax Summary"):
        assert titles[name]["capture"] is True and titles[name]["entry_keys"] == []


def test_all_eleven_quirks_are_recorded(screens: dict[str, Any]) -> None:
    quirks = screens["quirks"]
    assert [quirk["id"] for quirk in quirks] == list(range(1, 12))
    for quirk in quirks:
        assert quirk["symptom"].strip() and quirk["rule"].strip()
    by_id = {quirk["id"]: quirk for quirk in quirks}
    assert "nol_carryforward" in by_id[1]["rule"] and "do_not_enter" in by_id[1]["rule"]
    assert "Add Another Expense" in by_id[2]["rule"]
    assert "parenthes" in by_id[3]["symptom"].lower()
    assert "whole_dollar" in by_id[4]["rule"] and "half-up" in by_id[4]["rule"]
    assert "sidebar" in by_id[5]["symptom"].lower()
    assert "tax_payments" in by_id[8]["rule"]
    assert "isChecked" in by_id[10]["rule"]
    assert "another service" in by_id[11]["symptom"]


# ---------------------------------------------------------------------------
# W15: golden fixture and verify_entry_readback
# ---------------------------------------------------------------------------


def test_golden_fixture_is_a_valid_entry_payload() -> None:
    validator = Draft202012Validator(tax_review.load_entry_payload_schema())
    assert list(validator.iter_errors(_golden())) == []


def test_clean_readback_is_ready() -> None:
    result = _verify(_golden(), _readback())
    assert result["ready"] is True and result["unexplained"] == 0
    assert result["counts"]["expected"] == 6 and result["counts"]["matched"] == 6
    assert result["mismatched"] == result["missing"] == result["extra"] == []
    assert result["do_not_enter_violations"] == [] and result["duplicate_groups"] == []
    assert result["totals"]["ok"] is True and result["totals"]["checked"][0]["entry_key"] == "schedule_c.line_1"


def test_cents_only_rounding_difference_is_matched_for_whole_dollar_precision() -> None:
    for cents in (12_500_000, 12_500_049, 12_499_950):  # typed whole dollars may differ by < 50 cents
        rows = _with_row(_golden_rows(), "schedule_c.line_1", readback_value_cents=cents)
        assert _verify(_golden(), _readback(rows))["ready"] is True, cents
    payload = _golden()
    payload["entry_payload"][0]["amount_cents"] = 12_500_050  # rounds half-up to $125,001
    assert _verify(payload, _readback(_with_row(_golden_rows(), "schedule_c.line_1", readback_value_cents=12_500_100)))["ready"] is True
    off = _verify(payload, _readback(_with_row(_golden_rows(), "schedule_c.line_1", readback_value_cents=12_500_000)))
    assert [item["entry_key"] for item in off["mismatched"]] == ["schedule_c.line_1"]


def test_wrong_dollar_amount_is_a_mismatch_with_the_delta() -> None:
    rows = _with_row(_golden_rows(), "schedule_c.line_1", readback_value_cents=12_600_000)
    result = _verify(_golden(), _readback(rows))
    assert result["ready"] is False and result["counts"]["mismatched"] == 1
    mismatch = result["mismatched"][0]
    assert (mismatch["entry_key"], mismatch["expected_cents"], mismatch["readback_cents"], mismatch["delta_cents"]) == ("schedule_c.line_1", 12_500_000, 12_600_000, 100_000)
    assert result["unexplained"] >= 1


def test_cents_precision_entries_compare_exactly() -> None:
    key = "doc.1099-DIV.doc_42.box_1a"
    assert _verify(_golden(), _readback(_with_row(_golden_rows(), key, readback_value_cents=123_400)))["mismatched"][0]["entry_key"] == key
    assert _verify(_golden(), _readback(_with_row(_golden_rows(), key, readback_value_cents=123_456)))["ready"] is True


def test_missing_keys_are_reported() -> None:
    rows = [row for row in _golden_rows() if row["entry_key"] != "carryforward.capital_loss_lt"]
    result = _verify(_golden(), _readback(rows))
    assert result["ready"] is False
    assert [(item["entry_key"], item["reason"]) for item in result["missing"]] == [("carryforward.capital_loss_lt", "not_in_readback")]

    skipped = _with_row(_golden_rows(), "schedule_c.line_1", status="skipped")
    assert _verify(_golden(), _readback(skipped))["missing"][0]["entry_key"] == "schedule_c.line_1"
    blank = _with_row(_golden_rows(), "schedule_c.line_1", readback_value_cents=None, readback_text="")
    assert [(i["entry_key"], i["reason"]) for i in _verify(_golden(), _readback(blank))["missing"]] == [("schedule_c.line_1", "no_readback_value")]


def test_extra_keys_are_reported_but_payments_and_human_only_rows_are_not() -> None:
    rows = [*_golden_rows(), _row("schedule_c.line_99", 100)]
    result = _verify(_golden(), _readback(rows))
    assert result["ready"] is False and [item["entry_key"] for item in result["extra"]] == ["schedule_c.line_99"]

    benign = [
        *_golden_rows(),
        _row("payment.software_extra", 250_000, title=PAYMENT_PAGE),  # handled by the payments tie (D4), not "extra"
        _row("identity.ssn", None, status="human_entered", title="Personal Information Summary"),
        _row("send.click", None, status="human_entered", title="Order Payment"),
        _row("anything.else", None, status="skipped"),
    ]
    assert _verify(_golden(), _readback(benign))["extra"] == []


def test_do_not_enter_violations() -> None:
    se = [*_golden_rows()[:-2], _row("se_tax", 123_400, title="Federal Tax Summary"), _row("nol_as_deduction", None, status="do_not_enter_ok", title=NOL_PAGE)]
    result = _verify(_golden(), _readback(se))
    assert [(item["entry_key"], item["reason"]) for item in result["do_not_enter_violations"]] == [("se_tax", "entered_but_do_not_enter")]
    assert result["ready"] is False

    nol_typed = [*_golden_rows()[:-1], _row("nol_as_deduction", 800_000, title=NOL_PAGE)]
    assert [item["entry_key"] for item in _verify(_golden(), _readback(nol_typed))["do_not_enter_violations"]] == ["nol_as_deduction"]

    # worker claims do_not_enter_ok but a value sits on the NOL screen: still a violation
    lying = [*_golden_rows()[:-1], _row("nol_as_deduction", 800_000, status="do_not_enter_ok", title=NOL_PAGE)]
    assert _verify(_golden(), _readback(lying))["do_not_enter_violations"][0]["reason"] == "nol_value_present"

    # an unlisted NOL key typed on the NOL screen is the same defect
    unlisted = [*_golden_rows(), _row("nol_carryforward", 500_000, title=NOL_PAGE)]
    result = _verify(_golden(), _readback(unlisted))
    assert [(i["entry_key"], i["reason"]) for i in result["do_not_enter_violations"]] == [("nol_carryforward", "nol_entered_as_current_year_deduction")]
    assert result["extra"] == []  # reported once, as a violation

    assert _verify(_golden(), _readback())["do_not_enter_violations"] == []  # do_not_enter_ok with no value is fine


def test_not_ready_payload_entries_are_do_not_enter() -> None:
    payload = _golden()
    payload["entry_payload"].append(
        {"entry_key": "schedule_c.line_30", "kind": "amount", "jurisdiction": "US-FED", "precision": "whole_dollar", "amount_cents": 100_000,
         "status": "INFERENCE", "provenance_ids": ["x"], "do_not_enter": True, "entry_ready": False}
    )
    assert _verify(payload, _readback())["ready"] is True  # not expected, not entered
    typed = _verify(payload, _readback([*_golden_rows(), _row("schedule_c.line_30", 100_000)]))
    assert [item["entry_key"] for item in typed["do_not_enter_violations"]] == ["schedule_c.line_30"]


def test_election_and_text_comparison() -> None:
    key = "election.de_minimis_safe_harbor"
    assert _verify(_golden(), _readback(_with_row(_golden_rows(), key, readback_text="  ELECT ")))["ready"] is True
    wrong = _verify(_golden(), _readback(_with_row(_golden_rows(), key, readback_text="decline")))
    assert wrong["mismatched"][0]["reason"] == "choice_differs"

    text_key = "schedule_c.other_expenses.explanation"
    sanitized = _with_row(_golden_rows(), text_key, readback_text="Software  subscriptions for (consulting) work")  # quirk 3: parentheses stripped
    assert _verify(_golden(), _readback(sanitized))["ready"] is True
    changed = _with_row(_golden_rows(), text_key, readback_text="Something else entirely")
    assert _verify(_golden(), _readback(changed))["mismatched"][0]["reason"] == "text_differs"

    payload = _golden()
    payload["entry_payload"][4].update(choice=True)
    for text, ok in (("Yes", True), ("checked", True), ("no", False)):
        assert _verify(payload, _readback(_with_row(_golden_rows(), key, readback_text=text)))["ready"] is ok
    payload["entry_payload"][4].update(choice=False)
    assert _verify(payload, _readback(_with_row(_golden_rows(), key, readback_text="unchecked")))["ready"] is True


def test_human_entered_rows_are_not_compared_and_worker_status_is_not_trusted() -> None:
    human = _with_row(_golden_rows(), "schedule_c.line_1", status="human_entered", readback_value_cents=1)
    payload = _golden()
    payload["expected_totals"] = []  # a human-typed value still feeds the totals check, so drop it for this assertion
    result = _verify(payload, _readback(human))
    assert result["ready"] is True and {"entry_key": "schedule_c.line_1", "kind": "amount", "human_entered": True} in result["matched"]
    liar = _with_row(_golden_rows(), "schedule_c.line_1", status="mismatch")  # equal values: deterministic compare wins
    assert _verify(_golden(), _readback(liar))["ready"] is True
    claims_match = _with_row(_golden_rows(), "schedule_c.line_1", status="matched", readback_value_cents=9_999_900)
    assert _verify(_golden(), _readback(claims_match))["ready"] is False


def test_the_append_only_log_uses_the_last_row_per_key() -> None:
    stale = _row("schedule_c.line_1", 12_000_000, saved_at="2026-03-30T09:00:00Z")
    fixed = _row("schedule_c.line_1", 12_500_000, saved_at="2026-03-30T10:30:00Z")
    rows = [stale, *[row for row in _golden_rows() if row["entry_key"] != "schedule_c.line_1"], fixed]
    assert _verify(_golden(), _readback(rows))["ready"] is True


def test_readback_text_is_parsed_when_the_value_is_absent() -> None:
    rows = _with_row(_golden_rows(), "schedule_c.line_1", readback_value_cents=None, readback_text="$125,000.00")
    assert _verify(_golden(), _readback(rows))["ready"] is True
    assert tax_review._parse_money("(1,234)") == -123_400
    assert tax_review._parse_money("-$5.50") == -550
    assert tax_review._parse_money("12abc") is None and tax_review._parse_money("") is None and tax_review._parse_money(None) is None


def test_duplicate_expense_groups() -> None:
    page = "Business Expenses"
    a = _row("schedule_c.other.1", 120_000, title=page, text="Software subscriptions")
    b = _row("schedule_c.other.2", 120_000, title=page, text="Software subscriptions")
    result = _verify(_golden(), _readback([*_golden_rows(), a, b]))
    assert result["duplicate_groups"] == [
        {"page_title": TITLE.casefold() + page.casefold(), "description": "software subscriptions", "amount_cents": 120_000, "entry_keys": ["schedule_c.other.1", "schedule_c.other.2"], "occurrences": 2}
    ]
    assert result["ready"] is False

    different = _row("schedule_c.other.2", 120_000, title=page, text="Office supplies")
    assert _verify(_golden(), _readback([*_golden_rows(), a, different]))["duplicate_groups"] == []

    # the same row re-read after a hidden-template Add Another Expense click: distinct row_index, same content
    first = _row("schedule_c.other.1", 120_000, title=page, text="Software subscriptions", row_index=0)
    second = _row("schedule_c.other.1", 120_000, title=page, text="Software subscriptions", row_index=1)
    log = _readback([*_golden_rows(), first, second])
    assert _verify(_golden(), log)["duplicate_groups"] == []  # last row per key wins; one logical row
    assert _verify(_golden(), _readback([*_golden_rows(), first, {**second, "entry_key": "schedule_c.other.2"}]))["duplicate_groups"]


def test_totals_tolerance_and_precision() -> None:
    payload = _golden()
    payload["expected_totals"][0]["precision"] = "cents"
    for software, ok in ((12_500_000, True), (12_500_100, True), (12_500_101, False), (12_499_850, False)):
        rows = _with_row(_golden_rows(), "schedule_c.line_1", readback_value_cents=software)
        totals = _verify(payload, _readback(rows))["totals"]
        assert (not totals["out_of_tolerance"]) is ok, software
        assert totals["tolerance_cents"] == 100
    rows = _with_row(_golden_rows(), "schedule_c.line_1", readback_value_cents=12_500_101)
    assert _verify(payload, _readback(rows), tolerance_cents=500)["totals"]["ok"] is True

    # whole-dollar totals compare in rounded dollars: $125,001 is 100 cents away, $125,003 is 300 away
    whole = _golden()
    assert _verify(whole, _readback(_with_row(_golden_rows(), "schedule_c.line_1", readback_value_cents=12_500_149)))["totals"]["out_of_tolerance"] == []
    assert _verify(whole, _readback(_with_row(_golden_rows(), "schedule_c.line_1", readback_value_cents=12_500_250)))["totals"]["out_of_tolerance"][0]["delta_cents"] == 300


def test_totals_without_a_software_value_are_unchecked_and_block_ready() -> None:
    payload = _golden()
    payload["expected_totals"].append({"entry_key": "agi", "amount_cents": 9_000_000, "precision": "whole_dollar"})
    result = _verify(payload, _readback())
    assert result["totals"]["unchecked"] == [{"entry_key": "agi", "expected_cents": 9_000_000, "reason": "no_software_value"}]
    assert result["totals"]["ok"] is False and result["ready"] is False

    from_summary = _readback(summaries=[{"page_title": TITLE + "Federal Tax Summary", "text_sha256": "b" * 64, "key_values": {"agi": 9_000_000}}])
    assert _verify(payload, from_summary)["ready"] is True
    from_totals = _readback(software_totals={"agi_cents": 9_000_000})
    assert _verify(payload, from_totals)["ready"] is True


def test_normalize_readback_accepts_arrays_and_objects_and_rejects_garbage() -> None:
    rows = _golden_rows()
    as_list = tax_review.normalize_readback(rows)
    assert as_list["entries"] == rows and as_list["summaries"] == [] and as_list["printed_return"] is None
    as_object = tax_review.normalize_readback({"readback": rows, "return_pdf": {"sha256": "e" * 64}})
    assert as_object["entries"] == rows and as_object["printed_return"] == {"sha256": "e" * 64}
    for bad in ("text", 3, None, {"entries": "nope"}, [{"page_title": "x"}], [["not", "an", "object"]], [{"entry_key": "  "}],
                {"entries": [], "summaries": "x"}, {"entries": [], "diagnostics": [1]}):
        assert _error(lambda bad=bad: tax_review.normalize_readback(bad)).error_code == "invalid_readback"


def test_payments_found_in_the_readback_are_extracted_for_the_tie() -> None:
    readback = tax_review.normalize_readback(
        _readback([*_golden_rows(), _row("payment.state", 100_000, title="New York Payments", jurisdiction="US-NY"), _row("payment.cleared", None, status="skipped", title=PAYMENT_PAGE), _row("payment.zero", 0, title=PAYMENT_PAGE)])
    )
    assert tax_review._readback_payments(readback) == [
        {"entry_key": "payment.state", "amount_cents": 100_000, "jurisdiction": "US-NY", "page_title": TITLE + "New York Payments"},
        {"entry_key": "payment.us_fed.extension", "amount_cents": 500_000, "jurisdiction": None, "page_title": TITLE + PAYMENT_PAGE},
    ]


# ---------------------------------------------------------------------------
# tax entry verify handler
# ---------------------------------------------------------------------------


def test_entry_verify_previews_without_writing_and_names_the_commit_command(conn, tmp_path: Path) -> None:
    _freeze_golden(conn)
    batches = _count(conn, "ledger_batches")
    result = _entry_verify(conn, tmp_path, _readback())
    data = result["data"]
    assert data["dry_run"] is True and data["batch_id"] is None and data["side_effects"] == []
    assert data["would_change"] == 1 and data["plan_hash"]
    commit = data["commit_command"]
    assert commit.startswith("finance_cli tax entry verify --year 2025 --readback ") and commit.endswith(" --commit --reason <reason>")
    assert shlex.split(commit)[-4].endswith("readback.json")
    assert data["result"]["verify_ready"] is True and data["result"]["payments"]["ok"] is False  # extension payment is not in tax_payments
    assert data["result"]["ready"] is False and result["summary"]["ready"] is False
    # Not ready: the next step is to correct the return and verify again, naming the untied payment.
    assert data["next"] == commit.removesuffix(" --commit --reason <reason>")
    assert "payment payment.us_fed.extension: $5,000.00 does not tie to a verified tax payment" in result["cli_report"]
    assert _count(conn, "ledger_batches") == batches


def test_entry_verify_cli_report_names_each_delta_and_uncaptured_artifact(conn, tmp_path: Path) -> None:
    _freeze_golden(conn)
    _verified_payment(conn)
    rows = [row for row in _golden_rows() if row["entry_key"] != "carryforward.capital_loss_lt"]
    rows[0] = _row("schedule_c.line_1", 12_000_000)
    result = _entry_verify(conn, tmp_path, _readback(rows, diagnostics=[]))
    report = result["cli_report"]
    assert "mismatched schedule_c.line_1: expected $125,000.00, read back $120,000.00" in report
    assert "missing carryforward.capital_loss_lt: expected $3,500.00, not in the readback" in report
    assert "Pre-send artifacts not captured in this readback" in report and 'diagnostics -> "diagnostics": [{"page_title"' in report
    assert "Next: correct each difference in the tax software" in report
    assert result["data"]["next"] == result["data"]["commit_command"].removesuffix(" --commit --reason <reason>")


def test_entry_verify_compares_part_v_when_read_back_and_names_the_gap_when_not(conn, tmp_path: Path) -> None:
    """Schedule C Part V travels as line 27b's statement rows; a readback without them is a named gap, not a delta."""
    payload = _golden()
    line_1 = next(entry for entry in payload["entry_payload"] if entry["entry_key"] == "schedule_c.line_1")
    payload["entry_payload"].append({
        **line_1, "entry_key": "schedule_c.line_27b", "amount_cents": 85_100, "provenance_ids": ["t-saas", "t-course"],
        "statement_rows": [{"label": "Software & Subscriptions", "amount_cents": 57_600, "source_ids": ["t-saas"]},
                           {"label": "Education & Training", "amount_cents": 27_500, "source_ids": ["t-course"]}],
    })
    _freeze_golden(conn, payload)
    line_27b = _row("schedule_c.line_27b", 85_100, title="Business Expenses")

    gap = _entry_verify(conn, tmp_path, _readback([*_golden_rows(), line_27b]), name="no_part_v.json")
    assert gap["data"]["result"]["verify_ready"] is True
    assert gap["data"]["result"]["counts"]["statements_not_read_back"] == 1
    assert ("Not read back: schedule_c.line_27b Schedule C Part V (Software & Subscriptions $576.00; "
            "Education & Training $275.00)") in gap["cli_report"]

    read_back = [{"label": "Education & Training", "amount_cents": 27_500},
                 {"description": "Software & Subscriptions", "readback_value_cents": 57_600}]
    same = _entry_verify(conn, tmp_path, _readback([*_golden_rows(), {**line_27b, "statement_rows": read_back}]),
                         name="part_v.json")
    assert same["data"]["result"]["verify_ready"] is True
    assert "Compared: schedule_c.line_27b Schedule C Part V" in same["cli_report"]

    wrong = _entry_verify(conn, tmp_path, _readback([
        *_golden_rows(), {**line_27b, "statement_rows": [{"label": "Software & Subscriptions", "amount_cents": 85_100}]},
    ]), name="part_v_wrong.json")
    assert wrong["data"]["result"]["verify_ready"] is False
    assert [item["reason"] for item in wrong["data"]["result"]["mismatched"]] == ["statement_rows_differ"]
    assert ("mismatched schedule_c.line_27b Part V: expected Software & Subscriptions $576.00; Education & Training "
            "$275.00, read back Software & Subscriptions $851.00") in wrong["cli_report"]


def test_entry_verify_ready_requires_the_payment_tie(conn, tmp_path: Path) -> None:
    _freeze_golden(conn)
    _verified_payment(conn)
    result = _entry_verify(conn, tmp_path, _readback())
    assert result["data"]["result"]["payments"]["ok"] is True and result["data"]["result"]["ready"] is True
    assert result["summary"]["unexplained"] == 0


def test_entry_verify_commit_records_the_result_and_hash(conn, tmp_path: Path) -> None:
    snapshot = _freeze_golden(conn)
    _verified_payment(conn)
    committed = _entry_verify(conn, tmp_path, _readback(), commit=True)
    data = committed["data"]
    assert data["dry_run"] is False and data["batch_id"] and data["backup_path"] and data["recorded"] is True
    batch = conn.execute("SELECT * FROM ledger_batches WHERE id = ?", (data["batch_id"],)).fetchone()
    assert (batch["op"], batch["rows_changed"], batch["status"], batch["reason"]) == ("tax.entry.verify", 0, "committed", "verify the readback")
    selector = json.loads(batch["selector_json"])
    assert selector["year"] == YEAR and selector["readback_sha256"] == data["readback_sha256"]
    assert selector["snapshot_sha256"] == snapshot["snapshot"]["sha256"] and selector["snapshot_id"] == "tfs_golden"
    assert selector["ready"] is True and selector["verify_ready"] is True
    assert selector["verify"]["counts"]["matched"] == 6 and "matched" not in selector["verify"]  # compact record
    assert [p["entry_key"] for p in selector["payments"]] == ["payment.us_fed.extension"]
    assert selector["artifacts"] == {
        "diagnostics": 1, "worksheets": 1, "summary_titles": [TITLE + "Federal Tax Summary"], "printed_return_sha256": "e" * 64,
        "summary_pages": [{"page_title": TITLE + "Federal Tax Summary", "text": True, "screenshot": True}],
    }
    latest = tax_review._latest_record(conn, tax_review.ENTRY_VERIFY_OP, YEAR)
    assert latest["batch_id"] == data["batch_id"] and latest["readback_sha256"] == data["readback_sha256"]
    checks = {c["id"]: c for c in tax_review.run_deterministic_checks(conn, YEAR)}
    assert [checks[d]["status"] for d in ("D1", "D2", "D3", "D4")] == ["pass"] * 4


def test_the_readback_hash_is_content_addressed_and_the_latest_record_wins(conn, tmp_path: Path) -> None:
    _freeze_golden(conn)
    first = _entry_verify(conn, tmp_path, _readback(), commit=True)["data"]
    same = _entry_verify(conn, tmp_path, _readback(), commit=True, name="again.json")["data"]
    assert first["readback_sha256"] == same["readback_sha256"]
    changed = _entry_verify(conn, tmp_path, _readback(_with_row(_golden_rows(), "schedule_c.line_1", readback_value_cents=1)), commit=True, name="changed.json")["data"]
    assert changed["readback_sha256"] != first["readback_sha256"]
    latest = tax_review._latest_record(conn, tax_review.ENTRY_VERIFY_OP, YEAR)
    assert latest["batch_id"] == changed["batch_id"] and latest["verify_ready"] is False
    assert tax_review._latest_record(conn, tax_review.ENTRY_VERIFY_OP, 2024) is None


def test_entry_verify_commit_needs_a_reason_and_leaves_no_row_otherwise(conn, tmp_path: Path) -> None:
    _freeze_golden(conn)
    path = _write(tmp_path, "readback.json", _readback())
    assert _error(lambda: tax_review.handle_entry_verify(_ns(readback=path, commit=True), conn)).error_code == "missing_reason"
    assert _count(conn, "ledger_batches") == 0


def test_entry_verify_uses_the_override_tolerance(conn, tmp_path: Path) -> None:
    payload = _golden()
    payload["expected_totals"][0]["precision"] = "cents"
    _freeze_golden(conn, payload)
    rows = _with_row(_golden_rows(), "schedule_c.line_1", readback_value_cents=12_500_300)
    bad = _entry_verify(conn, tmp_path, _readback(rows))["data"]["result"]
    assert bad["totals"]["out_of_tolerance"] and bad["totals"]["tolerance_cents"] == 100
    conn.execute(
        "INSERT INTO tax_policy_overrides (id, policy, key, field, value_json, reason) VALUES ('tpo1', 'review_checklist', 'thresholds', 'totals_tolerance_cents', '500', 'test')"
    )
    conn.commit()
    good = _entry_verify(conn, tmp_path, _readback(rows))["data"]["result"]
    assert good["totals"]["tolerance_cents"] == 500 and good["totals"]["out_of_tolerance"] == []


def test_entry_verify_with_an_explicit_payload_file_is_schema_validated(conn, tmp_path: Path) -> None:
    payload = _golden()
    path = _write(tmp_path, "payload.json", payload)
    result = _entry_verify(conn, tmp_path, _readback(), payload=path)  # no snapshot needed when a payload is supplied
    assert result["data"]["snapshot_sha256"] == payload["snapshot"]["sha256"]
    assert result["data"]["result"]["verify_ready"] is True

    broken = _golden()
    broken["entries"] = []  # the one shape the schema forbids
    err = _error(lambda: _entry_verify(conn, tmp_path, _readback(), payload=_write(tmp_path, "broken.json", broken)))
    assert err.error_code == "invalid_entry_payload" and err.context["errors"]
    missing_section = _golden()
    del missing_section["expected_totals"]
    assert _error(lambda: _entry_verify(conn, tmp_path, _readback(), payload=_write(tmp_path, "m.json", missing_section))).error_code == "invalid_entry_payload"
    assert _error(lambda: _entry_verify(conn, tmp_path, _readback(), payload=str(tmp_path / "absent.json"))).error_code == "invalid_entry_payload"


def test_entry_verify_error_paths(conn, tmp_path: Path) -> None:
    assert _error(lambda: _entry_verify(conn, tmp_path, _readback())).error_code == "snapshot_required"
    _freeze_golden(conn)
    bad = tmp_path / "bad.json"
    bad.write_text("{nope", encoding="utf-8")
    assert _error(lambda: tax_review.handle_entry_verify(_ns(readback=str(bad)), conn)).error_code == "invalid_readback"
    assert _error(lambda: _entry_verify(conn, tmp_path, {"entries": "x"})).error_code == "invalid_readback"
    assert _error(lambda: tax_review.handle_entry_verify(_ns(readback=str(tmp_path / "none.json")), conn)).error_code == "invalid_readback"


def test_bare_entry_verify_is_an_empty_preview(conn) -> None:
    result = tax_review.handle_entry_verify(_ns(year=None, command_name="tax.entry.verify"), conn)
    assert result["data"]["next"] == "finance_cli tax entry verify --readback <readback.json> --commit"
    assert result["data"]["would_change"] == 0 and result["data"]["side_effects"] == []
    assert _count(conn, "ledger_batches") == 0


# ---------------------------------------------------------------------------
# W15: explainer.json and the pre-send packet
# ---------------------------------------------------------------------------


def _schedule_c_snapshot(conn, net_profit: int = 10_000_000) -> dict[str, Any]:
    payload = _golden()
    keys = {"1": 15_000_000, "7": 15_000_000, "28": 5_000_000 + (10_000_000 - net_profit), "30": 0, "31": net_profit}
    payload["entry_payload"] = [
        {"entry_key": f"schedule_c.line_{number}", "kind": "amount", "jurisdiction": "US-FED", "section": "Schedule C", "precision": "whole_dollar",
         "amount_cents": cents, "status": "DERIVED", "provenance_ids": ["calc"], "do_not_enter": False, "entry_ready": True}
        for number, cents in keys.items()
    ]
    payload["expected_totals"] = []
    return _freeze_golden(conn, payload)


def test_explainer_has_the_required_sections_with_labeled_estimates(conn) -> None:
    snapshot = _schedule_c_snapshot(conn)
    explainer = tax_review.build_explainer(conn, YEAR)
    assert {"profit_waterfall", "estimates", "carryforwards", "home_office_comparison"} <= set(explainer)
    assert explainer["year"] == YEAR and explainer["snapshot_sha256"] == snapshot["snapshot"]["sha256"]

    waterfall = explainer["profit_waterfall"]
    assert waterfall["status"] == "ok" and waterfall["net_profit_cents"] == 10_000_000
    assert [step["label"] for step in waterfall["steps"]] == [
        "Gross receipts or sales", "Gross income", "Total expenses", "Expenses for business use of your home",
        "Net profit or (loss)",
    ]
    assert waterfall["steps"][0] == {"line": "schedule_c.line_1", "label": "Gross receipts or sales", "amount_cents": 15_000_000}

    estimate = explainer["estimates"]["se_tax"]
    assert estimate["mode"] == "estimate" and "estimate" in estimate["label"]
    assert 1_400_000 < estimate["amount_cents"] < 1_420_000  # 15.3% of 92.35% of $100,000
    # The QBI deduction's taxable-income cap needs the whole return, so the packet names its source, not a figure.
    assert set(explainer["estimates"]) == {"se_tax"}
    assert explainer["qbi_deduction"]["computed_by"] == "tax_software" and "amount_cents" not in explainer["qbi_deduction"]
    assert explainer["qbi_deduction"]["summary"].startswith("QBI deduction: your tax software computes it on Form 8995")
    assert explainer["carryforwards"]["status"] == "ok" and explainer["carryforwards"]["items"] == []
    assert explainer["home_office_comparison"]["status"] in {"ok", "unavailable"}
    json.dumps(explainer)  # serializable as explainer.json


def test_explainer_without_a_snapshot_keeps_its_shape_and_labels(conn) -> None:
    explainer = tax_review.build_explainer(conn, YEAR)
    assert explainer["profit_waterfall"]["status"] == "unavailable" and explainer["profit_waterfall"]["steps"] == []
    se_tax = explainer["estimates"]["se_tax"]
    assert se_tax["mode"] == "estimate" and se_tax["amount_cents"] is None and se_tax["status"] == "unavailable"
    assert explainer["qbi_deduction"]["computed_by"] == "tax_software"
    assert explainer["snapshot_sha256"] is None


def test_explainer_lists_live_carryforwards(conn) -> None:
    conn.execute(
        """
        INSERT INTO carryforwards
            (id, from_tax_year, to_tax_year, item, jurisdiction, amount_cents, evidence_class, source_pdf_sha256, page_cite, confirmed)
        VALUES ('tcf_1', ?, ?, 'capital_loss_lt', 'US-FED', 350000, 'SRC', ?, 'p. 3', 1)
        """,
        (YEAR - 1, YEAR, "a" * 64),
    )
    conn.commit()
    items = tax_review.build_explainer(conn, YEAR)["carryforwards"]["items"]
    assert [(item["item"], item["amount_cents"], item["evidence_class"]) for item in items] == [("capital_loss_lt", 350_000, "SRC")]


def test_home_office_section_uses_the_comparison(conn, monkeypatch) -> None:
    from finance_cli import home_office_tracking

    monkeypatch.setattr(
        home_office_tracking,
        "compare_home_office",
        lambda _conn, *, year: {"data": {"tax_year": year, "preferred_method": "actual", "dollar_impact_cents": 12_345, "blockers": []}},
    )
    section = tax_review.build_explainer(conn, YEAR)["home_office_comparison"]
    assert section == {"status": "ok", "tax_year": YEAR, "preferred_method": "actual", "dollar_impact_cents": 12_345, "blockers": []}


def test_manifest_tracks_artifacts_and_completeness(conn, tmp_path: Path) -> None:
    _freeze_golden(conn)
    empty = tax_review.build_presend_packet(conn, YEAR)["manifest"]
    assert empty["artifact_fields_present"] is False and empty["entry_verify"] is None and empty["reviewer_verdict"] is None
    assert set(empty["missing_artifact_fields"]) == {"diagnostics", "federal_summary", "worksheets", "printed_return"}
    assert empty["artifacts"]["explainer"]["present"] is True and empty["artifacts"]["explainer"]["sha256"] == tax_review._norm_sha(empty["explainer_sha256"])
    assert empty["artifacts"]["state_summary"]["required"] is False

    _verified_payment(conn)
    _entry_verify(conn, tmp_path, _readback(), commit=True)
    full = tax_review.build_presend_packet(conn, YEAR)["manifest"]
    assert full["artifact_fields_present"] is True and full["missing_artifact_fields"] == []
    assert full["entry_verify"]["ready"] is True and full["entry_verify"]["counts"]["matched"] == 6
    assert full["artifacts"]["printed_return"]["sha256"] == "e" * 64
    assert [row["entry_key"] for row in full["payments_tie_table"]] == ["payment.us_fed.extension"] and full["payments_tie_table"][0]["ok"] is True
    assert full["totals_tie_table"][0]["entry_key"] == "schedule_c.line_1"
    assert full["deadline"]["jurisdiction"] == "federal" and full["snapshot"]["id"] == "tfs_golden"
    scope = full["verification_scope"]
    assert scope["verified"][0].startswith("6 of 6 entry keys read back from the tax software match the frozen payload: ")
    assert "software totals tied to the payload: schedule_c.line_1" in scope["verified"]
    assert any("field presence only" in line for line in scope["verified"])
    assert scope["not_verified"][:3] == [
        "federal adjusted gross income (AGI), taxable income and total tax",
        "credits and eligibility for them (e.g. the earned income credit)",
        "the refund or balance due",
    ]
    assert "does not mean the return is complete or verified" in tax_review.handle_presend_packet(_ns(), conn)["cli_report"]
    assert full["artifacts"]["federal_summary"]["captured_as"] == "text and screenshot"
    assert full["artifacts"]["federal_summary"]["title"] == "Federal tax summary page"


def test_packet_says_a_text_only_summary_has_no_screenshot(conn, tmp_path: Path) -> None:
    _freeze_golden(conn)
    _verified_payment(conn)
    text_only = _readback(summaries=[{"page_title": TITLE + "Federal Tax Summary", "text_sha256": "b" * 64, "key_values": {}}])
    _entry_verify(conn, tmp_path, text_only, commit=True)
    manifest = tax_review.build_presend_packet(conn, YEAR)["manifest"]
    assert manifest["artifacts"]["federal_summary"]["captured_as"] == "text only (no screenshot)"
    assert "Summary pages as captured: federal_summary: text only (no screenshot)." in tax_review.handle_presend_packet(_ns(), conn)["cli_report"]


def test_packet_tells_how_to_record_captures_missing_from_an_older_readback_record(conn, tmp_path: Path) -> None:
    _freeze_golden(conn)
    _verified_payment(conn)
    committed = _entry_verify(conn, tmp_path, _readback(), commit=True)
    # A readback recorded before the product kept how each summary page was captured.
    conn.execute(
        "UPDATE ledger_batches SET selector_json = json_remove(selector_json, '$.artifacts.summary_pages') WHERE id = ?",
        (committed["data"]["batch_id"],),
    )
    conn.commit()
    report = tax_review.handle_presend_packet(_ns(), conn)["cli_report"]
    assert (
        "Summary pages as captured: federal_summary: not recorded by this readback; re-run tax entry verify to record how each "
        "page was captured: finance_cli tax entry verify --year 2025 --readback <readback.json> --commit --reason <reason>."
    ) in report


def test_manifest_flags_each_missing_artifact(conn, tmp_path: Path) -> None:
    _freeze_golden(conn)
    _verified_payment(conn)
    lacking = _readback(diagnostics=[], worksheets=[], printed_return=None, summaries=[])
    _entry_verify(conn, tmp_path, lacking, commit=True)
    manifest = tax_review.build_presend_packet(conn, YEAR)["manifest"]
    assert set(manifest["missing_artifact_fields"]) == {"diagnostics", "federal_summary", "worksheets", "printed_return"}
    assert manifest["artifact_fields_present"] is False


def test_state_summary_is_required_with_a_state_return(conn, tmp_path: Path) -> None:
    tax_profile.set_fact(conn, YEAR, "identity.state", "NY", status="asserted", source="user")
    conn.commit()
    _freeze_golden(conn)
    _verified_payment(conn)
    _entry_verify(conn, tmp_path, _readback(), commit=True)
    assert tax_review.build_presend_packet(conn, YEAR)["manifest"]["missing_artifact_fields"] == ["state_summary"]
    ny = {"page_title": TITLE + "New York Tax Summary", "text_sha256": "f" * 64, "key_values": {}}
    both = _readback()
    both["summaries"].append(ny)
    _entry_verify(conn, tmp_path, both, commit=True, name="ny.json")
    assert tax_review.build_presend_packet(conn, YEAR)["manifest"]["missing_artifact_fields"] == []


def test_an_untitled_or_misnamed_summary_page_satisfies_nothing_and_the_preview_states_the_shape(conn, tmp_path: Path) -> None:
    tax_profile.set_fact(conn, YEAR, "identity.state", "CA", status="asserted", source="user")
    conn.commit()
    _freeze_golden(conn)
    _verified_payment(conn)
    readback = _readback(summaries=[{"text_sha256": "f" * 64}, {"title": "Federal Tax Summary", "text_sha256": "b" * 64}])
    preview = _entry_verify(conn, tmp_path, readback)
    report = preview["cli_report"]
    assert 'federal_summary -> "summaries": [{"page_title": "Federal Tax Summary"}]' in report
    assert 'state_summary -> "summaries": [{"page_title": "California Tax Summary"}]' in report
    assert 'a page without a "page_title" counts for nothing' in report
    _entry_verify(conn, tmp_path, readback, commit=True)
    assert tax_review.build_presend_packet(conn, YEAR)["manifest"]["missing_artifact_fields"] == ["federal_summary", "state_summary"]


def test_presend_packet_previews_then_records_and_can_write_files(conn, tmp_path: Path) -> None:
    _freeze_golden(conn)
    _verified_payment(conn)
    _entry_verify(conn, tmp_path, _readback(), commit=True)
    batches = _count(conn, "ledger_batches")
    out_dir = tmp_path / "packet"

    preview = tax_review.handle_presend_packet(_ns(output_dir=str(out_dir)), conn)
    data = preview["data"]
    assert data["dry_run"] is True and data["batch_id"] is None and data["side_effects"] == []
    assert data["manifest"]["artifact_fields_present"] is True and {"profit_waterfall", "estimates"} <= set(data["explainer"])
    assert data["next"] == f"finance_cli tax presend-packet --year 2025 --output-dir {shlex.quote(str(out_dir))} --commit"
    assert _count(conn, "ledger_batches") == batches and not out_dir.exists()

    committed = tax_review.handle_presend_packet(_ns(output_dir=str(out_dir), commit=True, reason="bundle the pre-send packet"), conn)
    assert committed["data"]["batch_id"] and committed["data"]["packet_recorded"] is True
    assert sorted(Path(p).name for p in committed["data"]["files_written"]) == ["explainer.json", "manifest.json"]
    explainer = json.loads((out_dir / "explainer.json").read_text(encoding="utf-8"))
    assert explainer["estimates"]["se_tax"]["mode"] == "estimate" and "qbi" not in explainer["estimates"]
    assert explainer["qbi_deduction"]["summary"].startswith("QBI deduction: your tax software computes it on Form 8995")
    assert json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))["explainer_sha256"] == data["manifest"]["explainer_sha256"]

    batch = conn.execute("SELECT op, rows_changed, selector_json FROM ledger_batches WHERE id = ?", (committed["data"]["batch_id"],)).fetchone()
    assert (batch["op"], batch["rows_changed"]) == ("tax.presend-packet", 0)
    selector = json.loads(batch["selector_json"])
    assert selector["year"] == YEAR and selector["artifact_fields_present"] is True and selector["snapshot_sha256"] == data["manifest"]["snapshot"]["sha256"]
    packet = tax_review._latest_record(conn, tax_review.PRESEND_PACKET_OP, YEAR)
    assert packet["batch_id"] == committed["data"]["batch_id"]
    assert tax_review.run_deterministic_checks(conn, YEAR)[7]["status"] == "pass"  # D8


def test_presend_packet_commit_requires_a_snapshot_and_a_reason(conn) -> None:
    assert _error(lambda: tax_review.handle_presend_packet(_ns(commit=True, reason="x"), conn)).error_code == "snapshot_required"
    _freeze_golden(conn)
    assert _error(lambda: tax_review.handle_presend_packet(_ns(commit=True), conn)).error_code == "missing_reason"
    assert _count(conn, "ledger_batches") == 0


def test_bare_presend_packet_is_an_empty_preview(conn) -> None:
    result = tax_review.handle_presend_packet(_ns(year=None, command_name="tax.presend-packet"), conn)
    assert result["data"]["next"] == "finance_cli tax presend-packet --commit"
    assert result["data"]["side_effects"] == [] and result["data"]["manifest"]["artifact_fields_present"] is False
    assert _count(conn, "ledger_batches") == 0


def test_a_stale_packet_no_longer_satisfies_d8(conn, tmp_path: Path) -> None:
    _freeze_golden(conn)
    _verified_payment(conn)
    _entry_verify(conn, tmp_path, _readback(), commit=True)
    tax_review.handle_presend_packet(_ns(commit=True, reason="packet"), conn)
    assert {c["id"]: c for c in tax_review.run_deterministic_checks(conn, YEAR)}["D8"]["status"] == "pass"
    _entry_verify(conn, tmp_path, _readback(_with_row(_golden_rows(), "schedule_c.line_1", saved_at="2026-03-31T00:00:00Z")), commit=True, name="newer.json")
    d8 = {c["id"]: c for c in tax_review.run_deterministic_checks(conn, YEAR)}["D8"]
    assert d8["status"] == "fail" and "no current pre-send packet" in d8["findings"][0]["summary"]


def test_handoff_message_incorporates_the_explainer_sections(conn) -> None:
    explainer = {
        "profit_waterfall": {"steps": [{"label": "Gross receipts", "amount_cents": 15_000_000}, {"label": "Net profit", "amount_cents": 10_000_000}]},
        "estimates": {"se_tax": {"label": "Self-employment tax (estimate)", "amount_cents": 1_412_955}},
        "qbi_deduction": tax_review.build_explainer(conn, YEAR)["qbi_deduction"],
        "carryforwards": {"items": [{"item": "capital_loss_lt", "amount_cents": 350_000}]},
        "home_office_comparison": {"status": "ok", "preferred_method": "actual", "dollar_impact_cents": 12_345},
    }
    status = {
        "status": "go",
        "verdict": "GO",
        "deadline": {
            "jurisdiction": "federal", "due_local": "2026-10-16T00:00:00-04:00", "tz": "America/New_York",
            "due_display": tax_review.deadline_display("2026-10-15", "America/New_York"),
            "minutes_remaining": 15, "ack_required": True,
        },
        "verification_scope": tax_review.verification_scope(conn, YEAR, None),
    }
    message = tax_review.build_handoff_message(conn, YEAR, status, explainer)
    assert "PASSED (go)" in message and "Reviewer verdict: GO." in message
    assert "this is not an independent verification of the finished return" in message
    assert "NOT verified by the product (a reviewer or the user must check these):\n  - federal adjusted gross income (AGI)" in message
    assert "Profit waterfall: Gross receipts $150,000.00; Net profit $100,000.00." in message
    assert "Self-employment tax (estimate): about $14,129.55." in message
    assert "QBI deduction: your tax software computes it on Form 8995" in message and "QBI deduction (estimate)" not in message
    assert "Carryforwards: capital_loss_lt $3,500.00." in message
    assert "Home office: the actual method is better by $123.45." in message
    assert "Deadline (federal): October 15, 2026, end of day, Eastern time; 15 minutes remaining." in message
    assert "acknowledged the deadline window" in message


def test_entry_verify_payload_file_must_match_frozen_db_snapshot(conn, tmp_path: Path) -> None:
    _freeze_golden(conn)
    tampered = _golden()
    tampered["entry_payload"][0]["amount_cents"] = 9_900_000
    path = _write(tmp_path, "tampered_payload.json", tampered)
    err = _error(lambda: _entry_verify(conn, tmp_path, _readback(_with_row(_golden_rows(), "schedule_c.line_1", readback_value_cents=9_900_000)), payload=path))
    assert err.error_code == "payload_snapshot_mismatch"
