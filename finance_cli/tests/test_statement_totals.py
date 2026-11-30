from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path

import pytest

from finance_cli.ai_statement_parser import PROMPT_VERSION, _build_parse_prompt
from finance_cli.db import connect, initialize_database
from finance_cli.ingest_validation import validate_ai_parse
from finance_cli.statement_totals import (
    SETTINGS_KEY_SUMMARY_LABELS,
    SETTINGS_KEY_TIEOUT_TOLERANCE,
    SummaryFigures,
    TieoutResult,
    keep_not_in_statement,
    load_summary_labels,
    load_tieout_tolerance,
    locate_summary,
    rows_not_in_statement,
    tieout,
    verify_model_figure,
)

CHECKING_TEXT = """\
ACCOUNT SUMMARY
Beginning Balance                      $1,000.00
Deposits and Other Additions             $500.00
Withdrawals and Other Subtractions      -$200.00
Ending Balance                         $1,300.00
"""

CARD_TEXT = """\
Account Summary
Previous Balance                       $1,000.00
Payments and Credits                    -$200.00
Purchases                                $300.00
New Balance                            $1,120.00
Interest charged this period is included in New Balance only.
"""


def _checking_txns() -> list[dict[str, object]]:
    return [
        {"amount_cents": 50_000},
        {"amount": -200.00},
    ]


def _card_txns() -> list[dict[str, object]]:
    return [
        {"amount_cents": 20_000},  # payment (positive)
        {"amount_cents": -30_000},  # purchases
        {"amount_cents": -2_000},  # interest
    ]


def test_locate_summary_label_pack(tmp_path: Path) -> None:
    figures = locate_summary(CHECKING_TEXT, "checking")
    assert isinstance(figures, SummaryFigures)
    assert figures.opening_cents == 100_000
    assert figures.closing_cents == 130_000
    assert figures.credits_cents == 50_000
    assert figures.debits_cents == 20_000
    assert figures.evidence["opening"] == {
        "page": 1,
        "line": 2,
        "text": "Beginning Balance                      $1,000.00",
    }
    assert figures.evidence["closing"]["line"] == 5
    assert figures["opening_cents"] == 100_000
    assert figures.get("missing", "x") == "x"
    assert figures.as_dict()["credits_cents"] == 50_000

    pack = load_summary_labels()
    assert set(pack) == {"opening", "closing", "credits", "debits"}
    assert pack["opening"][0] == "beginning balance"
    assert "new balance" in pack["closing"]
    assert "purchases" in pack["debits"]
    # Returned pack is a copy; mutating it must not leak into packaged defaults.
    pack["opening"].append("zzz")
    assert "zzz" not in load_summary_labels()["opening"]

    # Unknown label is not located without the settings overlay.
    custom_text = "Amount Due At Close   $12.00\nCarried Over  $5.00\n"
    assert locate_summary(custom_text).closing_cents is None

    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO settings (key, value) VALUES (?, ?)",
            (SETTINGS_KEY_SUMMARY_LABELS, json.dumps({"closing": ["Amount Due At Close"]})),
        )
        merged = load_summary_labels(conn)
        assert merged["closing"][0] == "amount due at close"
        assert "new balance" in merged["closing"]
        assert locate_summary(custom_text, conn=conn).closing_cents == 1_200

        conn.execute(
            "UPDATE settings SET value = ? WHERE key = ?",
            (
                json.dumps([{"figure": "opening", "label": "Carried Over"}]),
                SETTINGS_KEY_SUMMARY_LABELS,
            ),
        )
        merged = load_summary_labels(conn)
        assert merged["opening"][0] == "carried over"
        assert merged["closing"][0] == "ending balance"
        assert locate_summary(custom_text, conn=conn).opening_cents == 500


def test_locate_summary_amount_formats_and_pages() -> None:
    pages = [
        "Statement header\nBeginning Balance 2,500.00-\n",
        "Total Credits 3 items ($1,234.56)\nTotal Debits  $0.00\nEnding Balance 10.5\nEnding Balance 99.99 DR\n",
    ]
    figures = locate_summary(pages, "checking")
    assert figures.opening_cents == -250_000
    assert figures.credits_cents == 123_456
    assert figures.debits_cents == 0
    # "10.5" is not a two-decimal amount; the DR line is the closing balance (overdrawn).
    assert figures.closing_cents == -9_999
    assert figures.evidence["opening"]["page"] == 1
    assert figures.evidence["credits"] == {"page": 2, "line": 1, "text": "Total Credits 3 items ($1,234.56)"}

    # Same text as a single string split on form feeds yields the same locations.
    joined = "\f".join(pages)
    assert locate_summary(joined, "checking").evidence == figures.evidence

    # CR on a credit-card balance means a credit balance (negative amount owed).
    card = locate_summary("New Balance $50.00 CR\n", "credit_card")
    assert card.closing_cents == -5_000

    assert locate_summary("").opening_cents is None
    with pytest.raises(ValueError):
        locate_summary("x", "brokerage")


def test_verify_model_figure_digit_strings() -> None:
    text = "Ending Balance $1,234.56\nOther 11,234.56\nZero 0.00\n"
    ok, evidence = verify_model_figure(123_456, text)
    assert ok is True
    assert evidence == {"page": 1, "line": 1, "text": "Ending Balance $1,234.56"}
    assert verify_model_figure(0, text)[0] is True
    assert verify_model_figure(123_457, text) == (False, None)
    assert verify_model_figure(None, text) == (False, None)
    # Plain (comma-less) rendering also verifies.
    assert verify_model_figure(123_456, "Balance 1234.56")[0] is True
    # Digit string must not be a fragment of a longer number.
    assert verify_model_figure(123_456, "Other 11,234.56") == (False, None)
    assert verify_model_figure(5_000, "Total 1,250.00") == (False, None)
    # Page restriction.
    pages = ["nothing here", "Ending Balance 77.00"]
    assert verify_model_figure(7_700, pages, page=2)[0] is True
    assert verify_model_figure(7_700, pages, page=1) == (False, None)
    assert verify_model_figure(7_700, pages, page=3) == (False, None)
    # Cited evidence line must contain the digits when the line exists in the text.
    two_lines = "Opening 50.00\nClosing 50.00 extra\n"
    ok, evidence = verify_model_figure(5_000, two_lines, evidence_text="Closing 50.00")
    assert ok is True and evidence is not None and evidence["line"] == 2
    ok, _ = verify_model_figure(5_000, "Opening 50.00\nClosing 60.00\n", evidence_text="Closing 60.00")
    assert ok is False


def test_model_figure_rejected_if_absent_from_text() -> None:
    result = tieout(
        CHECKING_TEXT,
        _checking_txns(),
        kind="checking",
        model_summary={
            "opening_balance": 1000.00,
            "closing_balance": 1234.56,  # not printed anywhere
            "summary_evidence": {"closing_balance": "Ending Balance 1,234.56"},
        },
    )
    assert [item["figure"] for item in result.rejected_model_figures] == ["closing"]
    assert result.rejected_model_figures[0]["value_cents"] == 123_456
    # The rejected figure never overrides the located one and never conflicts.
    assert result.conflicts == []
    assert result.closing_cents == 130_000
    assert result.status == "matched"
    assert result.method == "printed_summary"

    # With no printed summary at all, a fabricated model roll is rejected, not trusted.
    bare = tieout(
        "no summary here",
        _checking_txns(),
        kind="checking",
        model_summary={"opening_balance": 1000.00, "closing_balance": 1300.00},
    )
    assert bare.status == "no_totals"
    assert bare.method == "none"
    assert bare.expected_closing_cents is None
    assert bare.delta_cents is None
    assert {item["figure"] for item in bare.rejected_model_figures} == {"opening", "closing"}

    # Same figures present verbatim in the text (without a label hit) are accepted.
    verified = tieout(
        "page text mentions 1,000.00 and 1,300.00 somewhere",
        _checking_txns(),
        kind="checking",
        model_summary={"opening_balance": 1000.00, "closing_balance": 1300.00},
    )
    assert verified.status == "matched"
    assert verified.method == "model_verified"
    assert verified.rejected_model_figures == []
    assert verified.evidence["opening"]["page"] == 1


def test_checking_roll() -> None:
    result = tieout(CHECKING_TEXT, _checking_txns(), kind="checking")
    assert isinstance(result, TieoutResult)
    assert result.status == "matched"
    assert result.method == "printed_summary"
    assert result.net_cents == 30_000
    assert result.opening_cents == 100_000
    assert result.closing_cents == 130_000
    assert result.expected_closing_cents == 130_000
    assert result.delta_cents == 0
    assert result.credits_delta_cents == 0
    assert result.debits_delta_cents == 0
    assert result["status"] == "matched"
    assert result.get("nope") is None
    assert result.as_dict()["evidence"]["opening"]["line"] == 2

    # kind=None behaves as depository; plain ints are cents.
    assert tieout(CHECKING_TEXT, [50_000, -20_000]).status == "matched"

    off_by_one = tieout(CHECKING_TEXT, [50_000, -19_999], kind="savings")
    assert off_by_one.status == "mismatch"
    assert off_by_one.method == "printed_summary"
    assert off_by_one.delta_cents == -1
    assert tieout(CHECKING_TEXT, [50_000, -19_999], kind="savings", tolerance_cents=1).status == "matched"

    # Missing opening balance -> no_totals.
    partial = tieout("Ending Balance $1,300.00\n", _checking_txns(), kind="checking")
    assert partial.status == "no_totals"
    assert partial.closing_cents == 130_000
    assert partial.delta_cents is None

    # Printed credits/debits are diagnostics and do not gate a matching roll.
    skewed = tieout(CHECKING_TEXT.replace("$500.00", "$510.00"), _checking_txns(), kind="checking")
    assert skewed.status == "matched"
    assert skewed.credits_delta_cents == 1_000


@pytest.mark.parametrize(
    "extra_text",
    [
        "Statement Period: Mar 16 - Apr 15",
        "2025-04-02 CHASE CREDIT CARD AUTOPAY -200.00",
        "Statement Period: Mar 16 - Apr 15\n2025-04-02 CHASE CREDIT CARD AUTOPAY -200.00",
        "Minimum Payment $200.00",
    ],
)
def test_checking_summary_vetoes_incidental_card_text(extra_text: str) -> None:
    result = tieout(CHECKING_TEXT + extra_text, [50_000, -20_000])
    assert result.kind == "depository"
    assert result.status == "matched"
    assert result.delta_cents == 0


@pytest.mark.parametrize(
    "marker",
    [
        "Checking Account Summary",
        "Savings Account Summary",
        "Checking Summary",
        "Savings Summary",
        "Deposits and Additions",
        "Electronic Withdrawals",
        "Checks Paid",
        "ATM & Debit Card Withdrawals",
    ],
)
def test_depository_header_vetoes_card_summary_markers(marker: str) -> None:
    text = (
        f"{marker}\n"
        "Previous Balance $1,000.00\n"
        "Purchases $200.00\n"
        "New Balance $800.00\n"
        "Payment Due $200.00\n"
    )
    result = tieout(text, [-20_000])
    assert result.kind == ("checking" if "checking" in marker.lower() else "savings" if "savings" in marker.lower() else "depository")
    assert result.status == "matched"


@pytest.mark.parametrize(
    "extra_text",
    [
        "Pay by phone or online from your checking account",
        "Pay by phone or online from your savings account",
        "Pay online from your Chase checking account",
        "AutoPay from checking account ending 1234",
        "You can pay from a checking or savings account",
        "Pay online using Checking Account Summary",
        "AutoPay using Savings Account Summary",
        "Payment using Checking Summary",
        "Transfer using Savings Summary",
        "Rewards savings this period $12.00",
        "Pay by phone or online from your checking account\nRewards savings this period $12.00",
        "From your checking account",
        "Checking Account",
        "Savings Account",
        "Checking",
        "Savings",
        "2025-04-02 Transfer to checking account -700.00",
        "Apr 02 Transfer to savings account -700.00",
    ],
)
def test_card_summary_ignores_incidental_depository_text(extra_text: str) -> None:
    text = (
        "Previous Balance $1,000.00\n"
        "Payments and Credits $200.00\n"
        "Purchases $700.00\n"
        "New Balance $1,500.00\n"
        f"{extra_text}\n"
    )
    result = tieout(text, [-70_000, 20_000])
    assert result.kind == "credit_card"
    assert result.status == "matched"
    assert result.delta_cents == 0


@pytest.mark.parametrize(
    "marker",
    ["minimum payment", "payment due", "credit limit", "available credit", "cash advance"],
)
def test_only_nontransaction_card_summary_markers_infer_card(marker: str) -> None:
    balances = "Previous Balance $1,000.00\nNew Balance $800.00\n"
    # A dated ledger description is not summary evidence, even with card-specific words.
    for date in ("2025-04-02", "04/02", "04/02/2025", "Apr 02", "02 Apr"):
        result = tieout(balances + f"{date} {marker} -200.00\n", [-20_000])
        # The text says nothing; the balance roll says bank account.
        assert result.kind == "depository"
        assert result.status == "matched"

    card = tieout(balances + f"{marker} $20.00\n", [20_000])
    assert card.kind == "credit_card"
    assert card.status == "matched"


def test_card_name_and_april_do_not_infer_card_without_depository_labels() -> None:
    text = (
        "Statement Period: Mar 16 - Apr 15\n"
        "CHASE CREDIT CARD AUTOPAY\n"
        "Previous Balance $1,000.00\n"
        "New Balance $800.00\n"
        "2025-04-02 CHASE CREDIT CARD AUTOPAY -200.00\n"
    )
    result = tieout(text, [-20_000])
    assert result.kind == "depository"
    assert result.status == "matched"


def test_credit_card_roll_with_interest() -> None:
    result = tieout(CARD_TEXT, _card_txns(), kind="credit_card")
    assert result.status == "matched"
    assert result.method == "printed_summary"
    assert result.net_cents == -12_000
    assert result.expected_closing_cents == 112_000
    assert result.delta_cents == 0
    # Printed purchases (300.00) exclude the 20.00 interest ledger row: diagnostic delta only.
    assert result.debits_cents == 30_000
    assert result.debits_delta_cents == -2_000
    assert result.credits_cents == 20_000
    assert result.credits_delta_cents == 0

    # Interest row omitted from the extraction -> the roll itself breaks.
    missing_interest = tieout(CARD_TEXT, _card_txns()[:2], kind="credit")
    assert missing_interest.status == "mismatch"
    assert missing_interest.delta_cents == 2_000
    assert missing_interest.debits_delta_cents == 0

    # Wrong-direction roll (checking formula) must not match a card statement.
    assert tieout(CARD_TEXT, _card_txns(), kind="checking").status == "mismatch"

def test_tieout_infers_credit_card_kind_from_previous_new_balance_labels() -> None:
    text = (
        "Previous Balance $1,000.00\n"
        "Payments and Credits -$200.00\n"
        "Purchases $700.00\n"
        "New Balance $1,500.00\n"
    )
    result = tieout(text, [{"amount_cents": -70_000}, {"amount_cents": 20_000}])
    assert result.status == "matched"
    assert result.kind == "credit_card"
    assert result.delta_cents == 0
    assert result.expected_closing_cents == 150_000


def test_tieout_infers_credit_card_kind_from_purchases_debits_label() -> None:
    text = (
        "Opening Balance $1,000.00\n"
        "Purchases $700.00\n"
        "Closing Balance $1,500.00\n"
    )
    result = tieout(text, [{"amount_cents": -70_000}, {"amount_cents": 20_000}])
    assert result.status == "matched"
    assert result.kind == "credit_card"
    assert result.delta_cents == 0

    # Depository balance labels veto the purchases-based inference.
    checking_text = (
        "Beginning Balance $1,000.00\n"
        "Purchases $700.00\n"
        "Ending Balance $500.00\n"
    )
    checking = tieout(checking_text, [{"amount_cents": -70_000}, {"amount_cents": 20_000}])
    assert checking.kind == "depository"
    assert checking.status == "matched"

def test_tieout_checking_previous_new_balance_is_not_credit_card() -> None:
    text = (
        "Previous Balance $1,000.00\n"
        "Deposits and other additions $500.00\n"
        "New Balance $1,300.00\n"
    )
    result = tieout(text, [50000, -20000])
    assert result.status == "matched"
    assert result.kind in {"checking", "depository"}
    # Depository math (opening + net) is what matched; kind must not be a card.
    assert result.kind != "credit_card"
    assert result.delta_cents == 0


def test_conflict_is_mismatch() -> None:
    text = CHECKING_TEXT + "Summary of activity total 1,310.00\n"
    result = tieout(
        text,
        _checking_txns(),
        kind="checking",
        model_summary={
            "opening_balance": 1000.00,
            "closing_balance": 1310.00,
            "summary_evidence": {"closing_balance": "Summary of activity total 1,310.00"},
        },
    )
    assert result.method == "conflict"
    assert result.status == "mismatch"
    assert result.conflicts == [{"figure": "closing", "regex_cents": 130_000, "model_cents": 131_000}]
    assert result.rejected_model_figures == []
    # Never silently picks a side.
    assert result.closing_cents is None
    assert result.delta_cents is None
    assert result.expected_closing_cents is None

    # An agreeing verified model figure is not a conflict.
    agree = tieout(
        CHECKING_TEXT,
        _checking_txns(),
        kind="checking",
        model_summary={"opening_balance": 1000.00, "new_balance": 1300.00},
    )
    assert agree.conflicts == []
    assert agree.status == "matched"
    assert agree.method == "printed_summary"


    # Disagreement on diagnostic credits/debits totals records a conflict entry
    # without flipping a balanced opening-to-closing roll to mismatch.
    diag_text = (
        "Beginning balance 100.00\n"
        "Total credits 40.00\n"
        "Deposits & additions 45.00\n"
        "Ending balance 145.00\n"
    )
    diag_res = tieout(
        diag_text,
        [4_500],
        kind="checking",
        model_summary={
            "total_credits": 45.00,
            "summary_evidence": {"total_credits": "Deposits & additions 45.00"},
        },
    )
    assert diag_res.status == "matched"
    assert diag_res.method == "printed_summary"
    assert diag_res.delta_cents == 0
    assert diag_res.conflicts == [{"figure": "credits", "regex_cents": 4_000, "model_cents": 4_500}]
    assert diag_res.credits_cents is None
    assert diag_res.credits_delta_cents is None

    # Negative balance (card CR or overdrawn checking) transcribed unsigned by the model
    # per prompt v10 agrees with the signed regex figure when the cited line carries CR / -.
    cr_card_text = "Previous balance $0.00\nNew Balance $25.00 CR\n"
    cr_res = tieout(
        cr_card_text,
        [2_500],
        kind="credit_card",
        model_summary={
            "opening_balance": 0.00,
            "new_balance": 25.00,
            "summary_evidence": {"closing_balance": "New Balance $25.00 CR"},
        },
    )
    assert cr_res.conflicts == []
    assert cr_res.status == "matched"
    assert cr_res.closing_cents == -2_500
    assert cr_res.delta_cents == 0

    overdrawn_text = "Beginning balance $10.00\nEnding balance -12.34\n"
    od_res = tieout(
        overdrawn_text,
        [-2_234],
        kind="checking",
        model_summary={
            "opening_balance": 10.00,
            "new_balance": 12.34,
        },
    )
    assert od_res.conflicts == []
    assert od_res.status == "matched"
    assert od_res.closing_cents == -1_234
    assert od_res.delta_cents == 0

    # Cited evidence_text that does not appear in the statement text must reject
    # even if the digit string appears on a transaction row.
    ok, ev = verify_model_figure(
        4_500,
        "01/02 COFFEE -45.00\nEnding balance 100.00",
        evidence_text="Beginning balance $45.00",
    )
    assert (ok, ev) == (False, None)

    # Un-cited model balance figure where the closing label is not in the pack
    # must NOT inherit a minus sign from an earlier transaction line with the same digits.
    unlabeled_card_text = (
        "Previous balance $300.00\n"
        "01/03 PAYMENT THANK YOU -150.00\n"
        "Amount owed $150.00\n"
    )
    unlabeled_res = tieout(
        unlabeled_card_text,
        [15_000],
        kind="credit_card",
        model_summary={"opening_balance": 300.00, "new_balance": 150.00},
    )
    assert unlabeled_res.status == "matched"
    assert unlabeled_res.closing_cents == 15_000
    assert unlabeled_res.delta_cents == 0

def test_tieout_rejects_bad_inputs() -> None:
    with pytest.raises(ValueError):
        tieout(CHECKING_TEXT, [True])
    with pytest.raises(ValueError):
        tieout(CHECKING_TEXT, [{"memo": "x"}])
    with pytest.raises(ValueError):
        tieout(CHECKING_TEXT, [], kind="loan")


def test_tieout_tolerance_setting(tmp_path: Path) -> None:
    assert load_tieout_tolerance(None) == 0
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        assert load_tieout_tolerance(conn) == 0
        conn.execute(
            "INSERT INTO settings (key, value) VALUES (?, ?)", (SETTINGS_KEY_TIEOUT_TOLERANCE, "2")
        )
        assert load_tieout_tolerance(conn) == 2


def test_prompt_v10_schema() -> None:
    assert PROMPT_VERSION == "v10"
    system_prompt, _user_prompt, _hash = _build_parse_prompt("hello")
    for key in (
        '"new_balance"',
        '"opening_balance"',
        '"closing_balance"',
        '"total_credits"',
        '"total_debits"',
        '"summary_evidence"',
    ):
        assert key in system_prompt
    assert '"statement_total"' not in system_prompt
    assert '"total_charges"' not in system_prompt
    assert '"total_payments"' not in system_prompt
    schema_start = system_prompt.index('{"statement"')
    schema_end = system_prompt.index("\nAmount sign convention")
    schema = json.loads(system_prompt[schema_start:schema_end])
    assert schema["statement"]["summary_evidence"] == {
        "opening_balance": "string|null",
        "closing_balance": "string|null",
        "total_credits": "string|null",
        "total_debits": "string|null",
    }


def _payload() -> dict[str, object]:
    return {
        "statement": {
            "institution": "Example Bank",
            "account_label": "Checking",
            "account_type": "checking",
            "statement_period_start": "2025-01-01",
            "statement_period_end": "2025-01-31",
            "new_balance": 1300.00,
            "opening_balance": 1000.00,
            "closing_balance": 1300.00,
            "total_credits": 500.00,
            "total_debits": 200.00,
            "summary_evidence": {
                "opening_balance": "Beginning Balance                      $1,000.00",
                "closing_balance": "Ending Balance                         $1,300.00",
                "total_credits": None,
                "total_debits": None,
            },
            "currency": "USD",
        },
        "transactions": [
            {
                "date": "2025-01-03",
                "description": "PAYROLL",
                "amount": 500.00,
                "card_ending": None,
                "transaction_id": None,
                "confidence": 0.95,
                "evidence": None,
            },
            {
                "date": "2025-01-05",
                "description": "RENT",
                "amount": -200.00,
                "card_ending": None,
                "transaction_id": None,
                "confidence": 0.95,
                "evidence": None,
            },
        ],
        "extraction_meta": {
            "model": "fake-model",
            "prompt_version": "v10",
            "notes": None,
            "expected_transaction_count": 2,
        },
    }


def test_validate_ai_parse_without_pdf_text_keeps_no_totals() -> None:
    report = validate_ai_parse(_payload())
    assert report.passed is True
    assert report.reconcile_status == "no_totals"
    assert report.total_charges_cents is None
    assert report.total_payments_cents is None
    assert report.extracted_total_cents == 30_000
    assert "tieout" not in report.as_dict()


def test_validate_ai_parse_with_pdf_text_matched() -> None:
    report = validate_ai_parse(_payload(), pdf_text=CHECKING_TEXT, require_reconciled=True)
    assert report.passed is True
    assert report.reconcile_status == "matched"
    assert report.total_payments_cents == 50_000
    assert report.total_charges_cents == 20_000
    assert report.new_balance_cents == 130_000
    assert report.tieout is not None
    assert report.tieout["method"] == "printed_summary"
    assert report.as_dict()["tieout"]["delta_cents"] == 0
    # A page list is accepted as well as a single string.
    assert validate_ai_parse(_payload(), pdf_text=[CHECKING_TEXT]).reconcile_status == "matched"


def test_validate_ai_parse_with_pdf_text_mismatch_and_conflict() -> None:
    payload = _payload()
    payload["transactions"][1]["amount"] = -150.00  # type: ignore[index]

    warned = validate_ai_parse(payload, pdf_text=CHECKING_TEXT)
    assert warned.passed is True
    assert warned.reconcile_status == "mismatch"
    assert warned.tieout is not None and warned.tieout["delta_cents"] is not None
    # The -150.00 row is not printed: the roll leaves it out and lists it.
    assert [row["index"] for row in warned.tieout["not_in_statement"]] == [1]

    required = validate_ai_parse(payload, pdf_text=CHECKING_TEXT, require_reconciled=True)
    assert required.passed is False
    assert any(item.gate == "reconciliation" for item in required.errors)

    conflict_payload = _payload()
    conflict_payload["statement"]["closing_balance"] = 1310.00  # type: ignore[index]
    conflict_payload["statement"]["new_balance"] = 1310.00  # type: ignore[index]
    conflict_payload["statement"]["summary_evidence"]["closing_balance"] = "Memo figure 1,310.00"  # type: ignore[index]
    conflict = validate_ai_parse(
        conflict_payload,
        pdf_text=CHECKING_TEXT + "Memo figure 1,310.00\n",
    )
    assert conflict.reconcile_status == "mismatch"
    assert conflict.tieout is not None and conflict.tieout["method"] == "conflict"

    no_totals = validate_ai_parse(_payload(), pdf_text="nothing printed", require_reconciled=True)
    assert no_totals.reconcile_status == "no_totals"
    assert no_totals.passed is False


CONTROL_TEXT = (
    "Institution: Control Test Bank\n"
    "Opening Balance: 1000.00\n"
    "Closing Balance: 1200.00\n"
    "Transactions:\n"
    "TXN|2025-01-10|SYNTHETIC CONTROL ENTRY|+100.00\n"
    "2025-01-10  SYNTHETIC CONTROL ENTRY  +100.00\n"
)
_CONTROL_ROW = {"date": "2025-01-10", "description": "SYNTHETIC CONTROL ENTRY", "amount_cents": 10_000}


def test_a_row_claimed_twice_but_printed_once_never_makes_the_totals_add_up() -> None:
    # The statement prints its one row in two layouts (a machine line and a human line): that is one row.
    result = tieout(CONTROL_TEXT, [_CONTROL_ROW, dict(_CONTROL_ROW)], kind="checking")
    assert result.status == "mismatch"
    assert result.net_cents == 10_000 and result.delta_cents == 10_000
    assert [row["index"] for row in result.not_in_statement] == [1]
    assert result.not_in_statement_kept is False

    kept = keep_not_in_statement(result.as_dict())
    # The kept row makes the arithmetic work, and the totals are still not verified.
    assert (kept["status"], kept["method"], kept["delta_cents"], kept["net_cents"]) == (
        "mismatch",
        "not_in_statement",
        0,
        20_000,
    )
    assert kept["not_in_statement_kept"] is True


def test_the_control_statement_never_ties() -> None:
    from finance_cli.importers.pdf import extract_pdf_text

    text = extract_pdf_text(Path(__file__).resolve().parents[2] / "fixtures/taxprep/statements/broken_tieout_2025_01.pdf")
    assert tieout(text, [_CONTROL_ROW]).status == "mismatch"
    assert tieout(text, [_CONTROL_ROW, dict(_CONTROL_ROW)]).status == "mismatch"
    assert tieout(text, [_CONTROL_ROW, dict(_CONTROL_ROW), dict(_CONTROL_ROW)]).not_in_statement[0]["index"] == 1


def test_identical_purchases_printed_twice_are_both_rows() -> None:
    text = "Jan 10 COFFEE SHOP 4.50\nJan 10 COFFEE SHOP 4.50\nJan 11 AMAZON.COM*AB1 12.00\nJan 11 TARGET 1234 12.00\n"
    rows = [
        {"date": "2025-01-10", "description": "Coffee Shop", "amount_cents": -450},
        {"date": "2025-01-10", "description": "Coffee Shop", "amount_cents": -450},
        {"date": "2025-01-11", "description": "AMAZON.COM", "amount_cents": -1200},
        {"date": "2025-01-11", "description": "TARGET", "amount_cents": -1200},
    ]
    assert rows_not_in_statement(text, rows) == []
    assert rows_not_in_statement(text, [*rows, dict(rows[0])]) == [4]


def test_a_statement_whose_text_keeps_columns_apart_counts_amounts() -> None:
    # Some PDFs give each table column as its own run of lines: no row line to find, so amounts are counted.
    text = "01/03\n01/05\nPAYROLL\nRENT\n500.00\n-200.00\n"
    rows = [
        {"date": "2025-01-03", "description": "PAYROLL", "amount_cents": 50_000},
        {"date": "2025-01-05", "description": "RENT", "amount_cents": -20_000},
    ]
    assert rows_not_in_statement(text, rows) == []
    assert rows_not_in_statement(text, [*rows, dict(rows[1])]) == [2]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("opening_balance", True),
        ("closing_balance", "1,300.00"),
        ("total_credits", float("inf")),
        ("total_debits", [1]),
    ],
)
def test_validate_ai_parse_rejects_bad_summary_numbers(field: str, value: object) -> None:
    payload = deepcopy(_payload())
    payload["statement"][field] = value  # type: ignore[index]
    report = validate_ai_parse(payload)
    assert report.passed is False
    assert any(item.field == f"statement.{field}" for item in report.errors)


def test_validate_ai_parse_rejects_bad_summary_evidence() -> None:
    payload = _payload()
    payload["statement"]["summary_evidence"] = "Ending Balance 1,300.00"  # type: ignore[index]
    report = validate_ai_parse(payload)
    assert report.passed is False
    assert any(item.field == "statement.summary_evidence" for item in report.errors)

    payload = _payload()
    payload["statement"]["summary_evidence"]["opening_balance"] = 1000  # type: ignore[index]
    report = validate_ai_parse(payload)
    assert report.passed is False
    assert any(item.field == "statement.summary_evidence.opening_balance" for item in report.errors)


def test_amount_regex_is_linear_on_long_blank_runs() -> None:
    import time

    from finance_cli.statement_totals import _AMOUNT_RE

    started = time.perf_counter()
    assert list(_AMOUNT_RE.finditer(" " * 400_000)) == []
    assert list(_AMOUNT_RE.finditer("\t" * 400_000)) == []
    assert time.perf_counter() - started < 1.0


@pytest.mark.parametrize(
    ("line", "groups"),
    [
        ("Ending Balance   -$1,300.00", {"lead": "-", "num": "1,300.00"}),
        ("Ending Balance  ( $1,300.00 )", {"open": "(", "num": "1,300.00", "close": ")"}),
        ("Ending Balance \t$ -12.00  CR", {"lead2": "-", "num": "12.00", "code": "CR"}),
        ("Ending Balance    12.00-", {"num": "12.00", "trail": "-"}),
    ],
)
def test_amount_regex_reads_signs_after_blanks(line: str, groups: dict[str, str]) -> None:
    from finance_cli.statement_totals import _AMOUNT_RE

    match = _AMOUNT_RE.search(line, len("Ending Balance"))
    assert match is not None
    assert {key: value for key, value in match.groupdict().items() if value} == groups
