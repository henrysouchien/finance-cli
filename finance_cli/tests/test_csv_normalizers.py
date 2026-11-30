from __future__ import annotations

from pathlib import Path
from textwrap import dedent

import pytest

from finance_cli.db import connect, initialize_database
from finance_cli.importers import (
    detect_csv_institution,
    import_csv,
    import_normalized_rows,
    normalize_csv,
)


APPLE_HEADER = (
    "Transaction Date,Clearing Date,Description,Merchant,Category,Type,Amount (USD),Purchased By\n"
)


def _write_csv(path: Path, content: str) -> Path:
    path.write_text(dedent(content).lstrip("\n"), encoding="utf-8")
    return path


def _apple_csv_row(
    date: str = "02/17/2026",
    description: str = "NORTHWIND AIR 0001",
    merchant: str = "NORTHWIND AIR",
    category: str = "Airlines",
    txn_type: str = "Purchase",
    amount: str = "42.00",
) -> str:
    return f'{date},{date},"{description}","{merchant}","{category}","{txn_type}","{amount}","Jordan"\n'


CHASE_CREDIT_HEADER = "Transaction Date,Post Date,Description,Category,Type,Amount,Memo\n"


def _chase_credit_csv_row(
    date: str = "02/17/2026",
    post_date: str = "02/18/2026",
    description: str = "UBER   *TRIP",
    category: str = "Travel",
    txn_type: str = "Sale",
    amount: str = "-29.53",
    memo: str = "",
) -> str:
    return f"{date},{post_date},{description},{category},{txn_type},{amount},{memo}\n"


AMEX_HEADER = (
    "Date,Description,Amount,Extended Details,Appears On Your Statement As,"
    "Address,City/State,Zip Code,Country,Reference,Category\n"
)


def _amex_csv_row(
    date: str = "01/15/2026",
    description: str = "ANDYS DELI",
    amount: str = "10.82",
    category: str = "Merchandise & Supplies-Groceries",
    reference: str = "'320260010013666733'",
) -> str:
    return f'{date},"{description}",{amount},"","","","","","",{reference},{category}\n'


BOFA_CHECKING_PREAMBLE = (
    'Description,,Summary Amt.\n'
    'Beginning balance as of 01/01/2026,,"5,000.00"\n'
    'Total credits,,"1,000.00"\n'
    'Total debits,,"-500.00"\n'
    'Ending balance as of 01/31/2026,,"5,500.00"\n'
    "\n"
    "Date,Description,Amount,Running Bal.\n"
)


def _bofa_checking_row(
    date: str = "01/15/2026",
    description: str = "PAYPAL DES:INST XFER",
    amount: str = "-32.00",
    running_bal: str = "4,968.00",
) -> str:
    return f'{date},"{description}","{amount}","{running_bal}"\n'


def test_apple_card_purchase_sign_negated(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "apple.csv",
        APPLE_HEADER + _apple_csv_row(txn_type="Purchase", amount="20.00"),
    )

    result = normalize_csv(csv_path, "apple_card")

    assert result.rows[0]["Amount"] == "-20.00"
    assert result.rows[0]["Is Payment"] == "false"
    assert result.rows[0]["Account Type"] == "credit_card"
    assert result.rows[0]["Card Ending"] == ""


def test_apple_card_payment_sign_negated(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "apple.csv",
        APPLE_HEADER + _apple_csv_row(txn_type="Payment", amount="-100.00", category="Payment"),
    )

    result = normalize_csv(csv_path, "apple")

    assert result.rows[0]["Amount"] == "100.00"
    assert result.rows[0]["Is Payment"] == "true"


def test_apple_card_interest_sign_negated(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "apple.csv",
        APPLE_HEADER + _apple_csv_row(txn_type="Interest", amount="117.18", category="Interest"),
    )

    result = normalize_csv(csv_path, "apple_card")

    assert result.rows[0]["Amount"] == "-117.18"
    assert result.rows[0]["Is Payment"] == "false"


def test_apple_card_credit_refund_not_payment(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "apple.csv",
        APPLE_HEADER + _apple_csv_row(txn_type="Credit", amount="-0.36", category="Other"),
    )

    result = normalize_csv(csv_path, "apple_card")

    assert result.rows[0]["Amount"] == "0.36"
    assert result.rows[0]["Is Payment"] == "false"


def test_apple_card_debit_sign_negated(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "apple.csv",
        APPLE_HEADER + _apple_csv_row(txn_type="Debit", amount="-1.25", category="Other"),
    )

    result = normalize_csv(csv_path, "apple_card")

    assert result.rows[0]["Amount"] == "1.25"
    assert result.rows[0]["Is Payment"] == "false"


def test_apple_card_category_preserved(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "apple.csv",
        APPLE_HEADER + _apple_csv_row(category="Transportation"),
    )

    result = normalize_csv(csv_path, "apple_card")

    assert result.rows[0]["Category"] == "Transportation"


def test_apple_card_merchant_fallback(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "apple.csv",
        APPLE_HEADER + _apple_csv_row(description="", merchant="Fallback Merchant"),
    )

    result = normalize_csv(csv_path, "apple_card")

    assert result.rows[0]["Description"] == "Fallback Merchant"


def test_barclays_finds_header_row(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "barclays.csv",
        """
        Barclays Bank Delaware
        Account Number: XXXXXXXXXXXX8024
        Account Balance as of February 18 2026:    $9855.18

        Some extra line before header
        Transaction Date,Description,Category,Amount
        02/13/2026,"Spotify","DEBIT",-11.99
        """,
    )

    result = normalize_csv(csv_path, "barclays")

    assert result.raw_row_count == 1
    assert result.rows[0]["Description"] == "Spotify"
    assert result.rows[0]["Account Type"] == "credit_card"


def test_barclays_parses_card_ending(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "barclays.csv",
        """
        Barclays Bank Delaware
        Account Number: XXXXXXXXXXXX8024

        Transaction Date,Description,Category,Amount
        02/13/2026,"Spotify","DEBIT",-11.99
        """,
    )

    result = normalize_csv(csv_path, "barclays")

    assert result.rows[0]["Card Ending"] == "8024"


def test_barclays_sign_preserved(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "barclays.csv",
        """
        Barclays Bank Delaware
        Account Number: XXXXXXXXXXXX8024

        Transaction Date,Description,Category,Amount
        02/13/2026,"Spotify","DEBIT",-11.99
        02/05/2026,"Payment Received","CREDIT",327.51
        """,
    )

    result = normalize_csv(csv_path, "barclays")

    assert result.rows[0]["Amount"] == "-11.99"
    assert result.rows[1]["Amount"] == "327.51"


def test_barclays_payment_detection(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "barclays.csv",
        """
        Barclays Bank Delaware
        Account Number: XXXXXXXXXXXX8024

        Transaction Date,Description,Category,Amount
        02/05/2026,"PAYMENT RECEIVED","CREDIT",327.51
        """,
    )

    result = normalize_csv(csv_path, "barclays")

    assert result.rows[0]["Is Payment"] == "true"


def test_barclays_credit_not_payment(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "barclays.csv",
        """
        Barclays Bank Delaware
        Account Number: XXXXXXXXXXXX8024

        Transaction Date,Description,Category,Amount
        02/05/2026,"CASH BACK STMT CREDIT","CREDIT",5.00
        """,
    )

    result = normalize_csv(csv_path, "barclays")

    assert result.rows[0]["Is Payment"] == "false"


def test_chase_credit_sale_sign_preserved(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "Chase1234_Activity20250101_20251231_20260219.CSV",
        CHASE_CREDIT_HEADER + _chase_credit_csv_row(txn_type="Sale", amount="-29.53"),
    )
    result = normalize_csv(csv_path, "chase_credit")
    assert result.rows[0]["Amount"] == "-29.53"
    assert result.rows[0]["Is Payment"] == "false"
    assert result.rows[0]["Account Type"] == "credit_card"


def test_chase_credit_payment_detected(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "Chase1234_Activity20250101_20251231_20260219.CSV",
        CHASE_CREDIT_HEADER
        + _chase_credit_csv_row(
            description="Payment Thank You - Web", category="", txn_type="Payment", amount="500.00"
        ),
    )
    result = normalize_csv(csv_path, "chase_credit")
    assert result.rows[0]["Amount"] == "500.00"
    assert result.rows[0]["Is Payment"] == "true"


def test_chase_credit_fee_not_payment(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "Chase1234_Activity20250101_20251231_20260219.CSV",
        CHASE_CREDIT_HEADER
        + _chase_credit_csv_row(
            description="PURCHASE INTEREST CHARGE",
            category="Fees & Adjustments",
            txn_type="Fee",
            amount="-22.88",
        ),
    )
    result = normalize_csv(csv_path, "chase_credit")
    assert result.rows[0]["Amount"] == "-22.88"
    assert result.rows[0]["Is Payment"] == "false"


def test_chase_credit_card_ending_from_filename(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "Chase0368_Activity20250101_20251231_20260219.CSV",
        CHASE_CREDIT_HEADER + _chase_credit_csv_row(),
    )
    result = normalize_csv(csv_path, "chase_credit")
    assert result.rows[0]["Card Ending"] == "0368"


def test_chase_credit_card_ending_fallback(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "chase_export.csv",
        CHASE_CREDIT_HEADER + _chase_credit_csv_row(),
    )
    result = normalize_csv(csv_path, "chase_credit")
    assert result.rows[0]["Card Ending"] == ""


@pytest.mark.parametrize(
    ("name", "ending"),
    [
        ("Amex3333_activity_2026.CSV", "3333"),
        ("Chase1234_Activity20261101_20261127.CSV", "1234"),
        ("MyCard-9876.csv", ""),
        ("alpine_2025_01.csv", ""),
        ("Activity20261101_20261127.CSV", ""),
    ],
)
def test_a_file_name_ending_is_read_for_any_prefix(tmp_path: Path, name: str, ending: str) -> None:
    # The prefix is whatever the file was named; the institution is the format's (Chase here).
    csv_path = _write_csv(tmp_path / name, CHASE_CREDIT_HEADER + _chase_credit_csv_row())
    result = normalize_csv(csv_path, "chase_credit")
    assert result.rows[0]["Card Ending"] == ending
    assert result.rows[0]["Source"] == "Chase"


def test_an_oversize_cell_is_refused_naming_its_row(tmp_path: Path) -> None:
    from finance_cli.exceptions import ValidationError

    huge = "X" * 300_000
    csv_path = _write_csv(
        tmp_path / "Chase1234_big.CSV",
        CHASE_CREDIT_HEADER + _chase_credit_csv_row() + _chase_credit_csv_row(description=huge),
    )
    with pytest.raises(ValidationError) as caught:
        normalize_csv(csv_path, "chase_credit")
    assert caught.value.error_code == "csv_unreadable"
    assert caught.value.context == {"row": 3, "cell_length": 300_000}
    assert "Row 3" in caught.value.user_message and "300,000 characters" in caught.value.user_message


def test_an_unclosed_quote_is_refused_naming_its_row(tmp_path: Path) -> None:
    from finance_cli.exceptions import ValidationError

    rows = "".join(_chase_credit_csv_row(description=f"SHOP {n}") for n in range(2_000))
    content = CHASE_CREDIT_HEADER + _chase_credit_csv_row(description='"BROKEN QUOTE') + "X" * 140_000 + "\n" + rows
    csv_path = _write_csv(tmp_path / "Chase1234_quote.CSV", content)
    with pytest.raises(ValidationError) as caught:
        normalize_csv(csv_path, "chase_credit")
    assert caught.value.context["row"] == 2
    assert "never closed" in caught.value.user_message


def test_chase_credit_category_pass_through(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "Chase1234_Activity20250101_20251231_20260219.CSV",
        CHASE_CREDIT_HEADER
        + _chase_credit_csv_row(category="Travel")
        + _chase_credit_csv_row(
            description="Payment Thank You - Web", category="", txn_type="Payment", amount="40.00"
        ),
    )
    result = normalize_csv(csv_path, "chase_credit")
    assert result.rows[0]["Category"] == "Travel"
    assert "Category" not in result.rows[1]


def test_chase_credit_return_not_payment(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "Chase1234_Activity20250101_20251231_20260219.CSV",
        CHASE_CREDIT_HEADER
        + _chase_credit_csv_row(
            description="ADOBE  *800-833-6687", category="Shopping", txn_type="Return", amount="37.55"
        ),
    )
    result = normalize_csv(csv_path, "chase_credit")
    assert result.rows[0]["Amount"] == "37.55"
    assert result.rows[0]["Is Payment"] == "false"


def test_detect_chase_credit(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "Chase0368_Activity.CSV",
        CHASE_CREDIT_HEADER + _chase_credit_csv_row(),
    )
    assert detect_csv_institution(csv_path) == "chase_credit"


def test_amex_expense_sign_negated(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "amex.csv",
        AMEX_HEADER + _amex_csv_row(amount="10.82"),
    )
    result = normalize_csv(csv_path, "amex")
    assert result.rows[0]["Amount"] == "-10.82"
    assert result.rows[0]["Is Payment"] == "false"
    assert result.rows[0]["Account Type"] == "credit_card"
    assert result.rows[0]["Card Ending"] == ""


def test_amex_payment_detected_and_sign_negated(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "amex.csv",
        AMEX_HEADER
        + _amex_csv_row(
            description="AUTOPAY PAYMENT - THANK YOU",
            amount="-853.21",
            category="",
            reference="'320253630927875670'",
        ),
    )
    result = normalize_csv(csv_path, "amex")
    assert result.rows[0]["Amount"] == "853.21"
    assert result.rows[0]["Is Payment"] == "true"


def test_amex_online_payment_detected(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "amex.csv",
        AMEX_HEADER
        + _amex_csv_row(
            description="ONLINE PAYMENT - THANK YOU",
            amount="-5830.00",
            category="",
        ),
    )
    result = normalize_csv(csv_path, "amex")
    assert result.rows[0]["Is Payment"] == "true"


def test_amex_credit_adjustment_not_payment(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "amex.csv",
        AMEX_HEADER
        + _amex_csv_row(
            description="CR ADJ FOR FINANCE CHARGE",
            amount="-2.93",
            category="Fees & Adjustments-Fees & Adjustments",
        ),
    )
    result = normalize_csv(csv_path, "amex")
    assert result.rows[0]["Amount"] == "2.93"
    assert result.rows[0]["Is Payment"] == "false"


def test_amex_category_preserved(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "amex.csv",
        AMEX_HEADER + _amex_csv_row(category="Transportation-Rail Services"),
    )
    result = normalize_csv(csv_path, "amex")
    assert result.rows[0]["Category"] == "Transportation-Rail Services"


def test_amex_reference_mapped_to_transaction_id(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "amex.csv",
        AMEX_HEADER + _amex_csv_row(reference="'320260010013666733'"),
    )
    result = normalize_csv(csv_path, "amex")
    assert result.rows[0]["Transaction ID"] == "320260010013666733"


def test_detect_amex(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "amex.csv",
        AMEX_HEADER + _amex_csv_row(),
    )
    assert detect_csv_institution(csv_path) == "amex"


def test_amex_multiline_fields_parsed(tmp_path: Path) -> None:
    row_with_multiline = (
        '01/15/2026,"ANDYS DELI",10.82,'
        '"10156320260 2129890648\nANDYS DELI\nNEW YORK\nNY",'
        '"ANDYS DELI","106 7TH AVE SOUTH","NEW YORK\nNY",'
        "10014,UNITED STATES,"
        "'320260010013666733',Merchandise & Supplies-Groceries\n"
    )
    csv_path = _write_csv(
        tmp_path / "amex.csv",
        AMEX_HEADER + row_with_multiline,
    )
    result = normalize_csv(csv_path, "amex")
    assert result.raw_row_count == 1
    assert len(result.rows) == 1
    assert result.rows[0]["Amount"] == "-10.82"
    assert result.rows[0]["Description"] == "ANDYS DELI"


def test_bofa_checking_finds_header_row(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "bofa.csv",
        BOFA_CHECKING_PREAMBLE + _bofa_checking_row(),
    )
    result = normalize_csv(csv_path, "bofa_checking")
    assert result.raw_row_count == 1
    assert result.rows[0]["Description"] == "PAYPAL DES:INST XFER"


def test_bofa_checking_skips_beginning_balance(tmp_path: Path) -> None:
    content = (
        BOFA_CHECKING_PREAMBLE
        + '01/01/2026,Beginning balance as of 01/01/2026,,"5,000.00"\n'
        + _bofa_checking_row(date="01/15/2026", amount="-50.00")
    )
    csv_path = _write_csv(tmp_path / "bofa.csv", content)
    result = normalize_csv(csv_path, "bofa_checking")
    assert len(result.rows) == 1
    assert result.skipped_row_count == 1
    assert result.rows[0]["Amount"] == "-50.00"
    # The preview shows this warning to the person: which line, what is missing, what happens to the row.
    assert result.warnings[0] == (
        "Line 8 of the file (01/01/2026 · Beginning balance as of 01/01/2026) has no amount, so it is not imported."
    )


def test_bofa_checking_sign_preserved(tmp_path: Path) -> None:
    content = (
        BOFA_CHECKING_PREAMBLE
        + _bofa_checking_row(description="Check 1139", amount="-2,900.00")
        + _bofa_checking_row(description="Zelle from Mom", amount="1,000.00")
    )
    csv_path = _write_csv(tmp_path / "bofa.csv", content)
    result = normalize_csv(csv_path, "bofa_checking")
    assert result.rows[0]["Amount"] == "-2900.00"
    assert result.rows[1]["Amount"] == "1000.00"


def test_bofa_checking_is_payment_always_false(tmp_path: Path) -> None:
    content = (
        BOFA_CHECKING_PREAMBLE
        + _bofa_checking_row(description="BANK OF AMERICA CREDIT CARD Bill Payment", amount="-108.00")
        + _bofa_checking_row(description="Zelle payment from SOMEONE", amount="200.00")
    )
    csv_path = _write_csv(tmp_path / "bofa.csv", content)
    result = normalize_csv(csv_path, "bofa_checking")
    assert all(r["Is Payment"] == "false" for r in result.rows)


def test_bofa_checking_source_and_card_ending(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "bofa.csv",
        BOFA_CHECKING_PREAMBLE + _bofa_checking_row(),
    )
    result = normalize_csv(csv_path, "bofa_checking")
    assert result.rows[0]["Card Ending"] == ""
    assert result.rows[0]["Source"] == "Bank of America"
    assert result.rows[0]["Account Type"] == "checking"
    assert result.source_name == "Bank of America"


def test_detect_bofa_checking(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "bofa.csv",
        BOFA_CHECKING_PREAMBLE + _bofa_checking_row(),
    )
    assert detect_csv_institution(csv_path) == "bofa_checking"


def test_bofa_checking_comma_amounts(tmp_path: Path) -> None:
    content = (
        BOFA_CHECKING_PREAMBLE
        + _bofa_checking_row(description="Large deposit", amount="3,000.00")
        + _bofa_checking_row(description="Large payment", amount="-2,900.00")
    )
    csv_path = _write_csv(tmp_path / "bofa.csv", content)
    result = normalize_csv(csv_path, "bofa_checking")
    assert result.rows[0]["Amount"] == "3000.00"
    assert result.rows[1]["Amount"] == "-2900.00"


def test_bofa_checking_warns_missing_card_ending(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "bofa.csv",
        BOFA_CHECKING_PREAMBLE + _bofa_checking_row(),
    )
    result = normalize_csv(csv_path, "bofa_checking")

    expected = "No card ending available for BofA Checking"
    assert sum(1 for warning in result.warnings if expected in warning) == 1


def test_bofa_checking_no_warning_when_empty(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "bofa.csv",
        BOFA_CHECKING_PREAMBLE,
    )
    result = normalize_csv(csv_path, "bofa_checking")

    assert result.raw_row_count == 0
    assert all("No card ending available for BofA Checking" not in warning for warning in result.warnings)


def test_unsupported_institution_raises(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "sample.csv",
        APPLE_HEADER + _apple_csv_row(),
    )

    with pytest.raises(ValueError, match="unsupported institution"):
        normalize_csv(csv_path, "wells_fargo")


def test_file_not_found_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        normalize_csv(tmp_path / "missing.csv", "apple_card")



def test_detect_apple_card(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "apple.csv",
        APPLE_HEADER + _apple_csv_row(),
    )

    assert detect_csv_institution(csv_path) == "apple_card"


def test_detect_barclays(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "barclays.csv",
        """
        Barclays Bank Delaware
        Account Number: XXXXXXXXXXXX8024

        Transaction Date,Description,Category,Amount
        02/13/2026,"Spotify","DEBIT",-11.99
        """,
    )

    assert detect_csv_institution(csv_path) == "barclays"


def test_detect_unknown_returns_none(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "unknown.csv",
        """
        date,description,amount
        2026-02-13,Spotify,-11.99
        """,
    )

    assert detect_csv_institution(csv_path) is None


def test_detect_missing_file_returns_none(tmp_path: Path) -> None:
    assert detect_csv_institution(tmp_path / "missing.csv") is None


def test_normalize_then_import(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    csv_path = _write_csv(
        tmp_path / "apple.csv",
        APPLE_HEADER
        + _apple_csv_row(date="02/10/2026", txn_type="Purchase", amount="12.50", category="Dining")
        + _apple_csv_row(
            date="02/11/2026",
            txn_type="Payment",
            amount="-100.00",
            category="Payment",
            description="ACH DEPOSIT",
            merchant="ACH DEPOSIT",
        ),
    )
    normalized = normalize_csv(csv_path, "apple_card")

    with connect(db_path) as conn:
        report = import_normalized_rows(conn, normalized.rows, normalized.source_name, dry_run=False)
        amount_rows = conn.execute(
            "SELECT amount_cents, is_payment FROM transactions ORDER BY date, description"
        ).fetchall()

    assert report.inserted == 2
    assert report.skipped_duplicates == 0
    assert report.errors == 0
    assert [row["amount_cents"] for row in amount_rows] == [-1250, 10000]
    assert [row["is_payment"] for row in amount_rows] == [0, 1]


def test_normalize_import_idempotent(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    csv_path = _write_csv(
        tmp_path / "apple.csv",
        APPLE_HEADER + _apple_csv_row(date="02/10/2026", amount="12.50"),
    )
    normalized = normalize_csv(csv_path, "apple_card")

    with connect(db_path) as conn:
        first = import_normalized_rows(conn, normalized.rows, normalized.source_name, dry_run=False)
        second = import_normalized_rows(conn, normalized.rows, normalized.source_name, dry_run=False)
        count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

    assert first.inserted == 1
    assert first.skipped_duplicates == 0
    assert second.inserted == 0
    assert second.skipped_duplicates == 1
    assert count == 1


def test_import_normalized_rows_dry_run_has_no_side_effects(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    rows = [
        {
            "Date": "2026-02-10",
            "Description": "Test",
            "Amount": "-12.50",
            "Card Ending": "1234",
            "Account Type": "credit_card",
            "Source": "Test Source",
            "Category": "Travel",
            "Is Payment": "false",
        }
    ]

    with connect(db_path) as conn:
        report = import_normalized_rows(conn, rows, "Test Source", dry_run=True)
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        account_count = conn.execute("SELECT COUNT(*) AS n FROM accounts").fetchone()["n"]
        category_count = conn.execute("SELECT COUNT(*) AS n FROM categories").fetchone()["n"]

    assert report.inserted == 1
    assert report.skipped_duplicates == 0
    assert txn_count == 0
    assert account_count == 0
    assert category_count == 0


def test_import_csv_dry_run_has_no_side_effects(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    csv_path = _write_csv(
        tmp_path / "canonical.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Use Type,Category,Is Payment
        2026-02-10,UBER TRIP,-12.50,1234,credit_card,Chase,Business,Travel,false
        """,
    )

    with connect(db_path) as conn:
        report = import_csv(conn, csv_path, source_name="Chase Credit", dry_run=True)
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        account_count = conn.execute("SELECT COUNT(*) AS n FROM accounts").fetchone()["n"]
        category_count = conn.execute("SELECT COUNT(*) AS n FROM categories").fetchone()["n"]

    assert report.inserted == 1
    assert report.skipped_duplicates == 0
    assert txn_count == 0
    assert account_count == 0
    assert category_count == 0


def test_import_csv_writes_import_batch(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    csv_path = _write_csv(
        tmp_path / "canonical.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Use Type,Category,Is Payment
        2026-02-10,UBER TRIP,-12.50,1234,credit_card,Chase,Business,Travel,false
        2026-02-11,COFFEE SHOP,-5.00,1234,credit_card,Chase,Personal,Dining,false
        """,
    )

    with connect(db_path) as conn:
        report = import_csv(conn, csv_path, source_name="Chase Credit", dry_run=False)
        batch = conn.execute(
            """
            SELECT source_type, file_path, bank_parser, extracted_count, imported_count, skipped_count,
                   reconcile_status, statement_total_cents, extracted_total_cents, file_hash_sha256
              FROM import_batches
            """
        ).fetchone()

    assert report.inserted == 2
    assert report.skipped_duplicates == 0
    assert batch["source_type"] == "csv"
    assert batch["file_path"] == str(csv_path)
    assert batch["bank_parser"] == "Chase Credit"
    assert batch["extracted_count"] == 2
    assert batch["imported_count"] == 2
    assert batch["skipped_count"] == 0
    assert batch["reconcile_status"] == "no_totals"
    assert batch["statement_total_cents"] is None
    assert batch["extracted_total_cents"] is None
    assert len(batch["file_hash_sha256"]) == 64


def test_import_csv_file_hash_dedup(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    csv_path = _write_csv(
        tmp_path / "canonical.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Use Type,Category,Is Payment
        2026-02-10,UBER TRIP,-12.50,1234,credit_card,Chase,Business,Travel,false
        2026-02-11,COFFEE SHOP,-5.00,1234,credit_card,Chase,Personal,Dining,false
        """,
    )

    with connect(db_path) as conn:
        first = import_csv(conn, csv_path, source_name="Chase Credit", dry_run=False)
        second = import_csv(conn, csv_path, source_name="Chase Credit", dry_run=False)
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]

    assert first.inserted == 2
    assert first.skipped_duplicates == 0
    assert second.inserted == 0
    assert second.skipped_duplicates == 2
    assert batch_count == 1


def test_import_csv_dry_run_no_batch(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    csv_path = _write_csv(
        tmp_path / "canonical.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Use Type,Category,Is Payment
        2026-02-10,UBER TRIP,-12.50,1234,credit_card,Chase,Business,Travel,false
        """,
    )

    with connect(db_path) as conn:
        report = import_csv(conn, csv_path, source_name="Chase Credit", dry_run=True)
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]

    assert report.inserted == 1
    assert report.skipped_duplicates == 0
    assert batch_count == 0


def test_import_normalized_rows_writes_import_batch(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    file_path = _write_csv(tmp_path / "source.csv", APPLE_HEADER + _apple_csv_row())
    rows = [
        {
            "Date": "2026-02-10",
            "Description": "Test",
            "Amount": "-12.50",
            "Card Ending": "1234",
            "Account Type": "credit_card",
            "Source": "Test Source",
            "Category": "Travel",
            "Is Payment": "false",
        }
    ]

    with connect(db_path) as conn:
        report = import_normalized_rows(
            conn,
            rows,
            "Test Source",
            dry_run=False,
            file_path=file_path,
        )
        batch = conn.execute(
            """
            SELECT source_type, file_path, bank_parser, extracted_count, imported_count, skipped_count, reconcile_status
              FROM import_batches
            """
        ).fetchone()

    assert report.inserted == 1
    assert report.skipped_duplicates == 0
    assert batch["source_type"] == "csv"
    assert batch["file_path"] == str(file_path)
    assert batch["bank_parser"] == "Test Source"
    assert batch["extracted_count"] == 1
    assert batch["imported_count"] == 1
    assert batch["skipped_count"] == 0
    assert batch["reconcile_status"] == "no_totals"


def test_import_normalized_rows_file_hash_dedup(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    file_path = _write_csv(tmp_path / "source.csv", APPLE_HEADER + _apple_csv_row())
    rows = [
        {
            "Date": "2026-02-10",
            "Description": "Test A",
            "Amount": "-12.50",
            "Card Ending": "1234",
            "Account Type": "credit_card",
            "Source": "Test Source",
            "Category": "Travel",
            "Is Payment": "false",
        },
        {
            "Date": "2026-02-11",
            "Description": "Test B",
            "Amount": "-6.25",
            "Card Ending": "1234",
            "Account Type": "credit_card",
            "Source": "Test Source",
            "Category": "Dining",
            "Is Payment": "false",
        },
    ]

    with connect(db_path) as conn:
        first = import_normalized_rows(conn, rows, "Test Source", dry_run=False, file_path=file_path)
        second = import_normalized_rows(conn, rows, "Test Source", dry_run=False, file_path=file_path)
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]

    assert first.inserted == 2
    assert first.skipped_duplicates == 0
    assert second.inserted == 0
    assert second.skipped_duplicates == 2
    assert batch_count == 1


def test_import_normalized_rows_no_file_path_no_batch(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    rows = [
        {
            "Date": "2026-02-10",
            "Description": "Test",
            "Amount": "-12.50",
            "Card Ending": "1234",
            "Account Type": "credit_card",
            "Source": "Test Source",
            "Category": "Travel",
            "Is Payment": "false",
        }
    ]

    with connect(db_path) as conn:
        report = import_normalized_rows(conn, rows, "Test Source", dry_run=False)
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]

    assert report.inserted == 1
    assert report.skipped_duplicates == 0
    assert batch_count == 0


FIXTURES_CSV = Path(__file__).parent / "fixtures" / "csv"


def _fixture(name: str) -> Path:
    return FIXTURES_CSV / name


# --- Chase checking (I13) ---

def test_chase_checking_fixture() -> None:
    from finance_cli.importers.csv_normalizers import validate_normalize_result

    result = normalize_csv(_fixture("chase_checking_sample.csv"), "chase_checking")
    assert result.source_name == "Chase"
    assert result.skipped_row_count == 0
    assert len(result.rows) == 5
    assert result.rows[0]["Date"] == "2026-01-05"
    assert result.rows[0]["Amount"] == "-12.50"
    assert result.rows[0]["Account Type"] == "checking"
    assert result.rows[0]["Running Balance"] == "987.50"
    assert result.rows[0]["Is Payment"] == "0"
    assert "1001" in result.rows[2]["Description"]
    assert result.rows[3]["Is Payment"] == "1"
    assert result.rows[4]["Is Payment"] == "1"
    assert validate_normalize_result(result, expected_source_name="Chase")["valid"]


def test_chase_checking_aliases() -> None:
    for alias in ("chase_bank", "chase_chk"):
        result = normalize_csv(_fixture("chase_checking_sample.csv"), alias)
        assert len(result.rows) == 5


def test_chase_checking_bom() -> None:
    result = normalize_csv(_fixture("chase_checking_bom.csv"), "chase_checking")
    assert result.skipped_row_count == 0
    assert len(result.rows) == 2
    assert result.rows[0]["Date"] == "2026-01-05"
    assert all(row["Date"].startswith("2026-") for row in result.rows)


def test_chase_checking_malformed_row() -> None:
    result = normalize_csv(_fixture("chase_checking_malformed.csv"), "chase_checking")
    assert len(result.rows) == 2
    assert result.skipped_row_count == 1
    assert result.warnings


def test_detect_chase_checking() -> None:
    assert detect_csv_institution(_fixture("chase_checking_sample.csv")) == "chase_checking"
    assert detect_csv_institution(_fixture("chase_checking_bom.csv")) == "chase_checking"


# --- PayPal activity (I13) ---

def test_paypal_activity_fixture() -> None:
    from decimal import Decimal

    from finance_cli.importers.csv_normalizers import validate_normalize_result

    result = normalize_csv(_fixture("paypal_activity_sample.csv"), "paypal_activity")
    assert result.source_name == "PayPal"
    assert result.skipped_row_count == 0
    # 4 main rows + 1 separate fee row.
    assert len(result.rows) == 5
    assert result.rows[0]["Date"] == "2026-01-05"
    assert result.rows[0]["Amount"] == "100.00"
    assert result.rows[0]["Transaction ID"] == "SYNTHPP001"
    assert result.rows[0]["Reference ID"] == "SYNTHREF001"
    assert result.rows[0]["Running Balance"] == "200.00"
    fee_rows = [r for r in result.rows if r["Transaction ID"].endswith(":fee")]
    assert len(fee_rows) == 1
    assert fee_rows[0]["Amount"] == "-3.20"
    assert fee_rows[0]["Running Balance"] == "196.80"
    assert fee_rows[0]["Transaction ID"] == "SYNTHPP001:fee"
    assert fee_rows[0]["Description"] == "PayPal Fee - Synthetic Buyer"
    net = sum(Decimal(r["Amount"]) for r in result.rows[:2])
    assert net == Decimal("96.80")
    # Withdrawal and bank-deposit funding legs are payments.
    assert result.rows[3]["Is Payment"] == "1"
    assert result.rows[4]["Is Payment"] == "1"
    assert result.rows[0]["Is Payment"] == "0"
    ids = [r["Transaction ID"] for r in result.rows]
    assert len(ids) == len(set(ids))
    assert validate_normalize_result(result, expected_source_name="PayPal")["valid"]


def test_paypal_activity_alias() -> None:
    result = normalize_csv(_fixture("paypal_activity_sample.csv"), "paypal")
    assert len(result.rows) == 5


def test_paypal_activity_bom() -> None:
    result = normalize_csv(_fixture("paypal_activity_bom.csv"), "paypal_activity")
    assert result.skipped_row_count == 0
    assert len(result.rows) == 2  # gross + fee
    assert result.rows[0]["Date"] == "2026-01-05"
    assert result.rows[0]["Transaction ID"] == "SYNTHPP201"


def test_paypal_activity_malformed_row() -> None:
    result = normalize_csv(_fixture("paypal_activity_malformed.csv"), "paypal_activity")
    assert len(result.rows) == 1
    # 1 invalid amount + 1 non-completed (Pending) row filtered.
    assert result.skipped_row_count == 2
    assert result.warnings


def test_detect_paypal_activity() -> None:
    assert detect_csv_institution(_fixture("paypal_activity_sample.csv")) == "paypal_activity"
    assert detect_csv_institution(_fixture("paypal_activity_bom.csv")) == "paypal_activity"


def test_paypal_is_payment_imported(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    result = normalize_csv(_fixture("paypal_activity_sample.csv"), "paypal_activity")
    with connect(db_path) as conn:
        report = import_normalized_rows(conn, result.rows, result.source_name)
        rows = conn.execute(
            "SELECT is_payment FROM transactions ORDER BY date, amount_cents DESC"
        ).fetchall()
    assert report.inserted == len(result.rows)
    assert 1 in [row["is_payment"] for row in rows]
    assert 0 in [row["is_payment"] for row in rows]


# --- Venmo wallet (I13) ---

def test_venmo_wallet_fixture() -> None:
    from finance_cli.importers.csv_normalizers import validate_normalize_result

    result = normalize_csv(_fixture("venmo_wallet_sample.csv"), "venmo_wallet")
    assert result.source_name == "Venmo"
    assert result.skipped_row_count == 0
    assert len(result.rows) == 4
    assert result.rows[0]["Date"] == "2026-01-05"
    assert result.rows[0]["Amount"] == "-25.00"
    assert result.rows[1]["Amount"] == "50.00"
    assert result.rows[0]["Running Balance"] == "75.00"
    assert result.rows[0]["Is Payment"] == "0"
    # Standard Transfer to bank is a payment/funding leg.
    assert result.rows[2]["Is Payment"] == "1"
    # Payment funded from external bank/card is a payment leg.
    assert result.rows[3]["Is Payment"] == "1"
    ids = [r["Transaction ID"] for r in result.rows]
    assert ids == ["SYNTHV001", "SYNTHV002", "SYNTHV003", "SYNTHV004"]
    assert len(ids) == len(set(ids))
    assert validate_normalize_result(result, expected_source_name="Venmo")["valid"]


def test_venmo_wallet_alias() -> None:
    result = normalize_csv(_fixture("venmo_wallet_sample.csv"), "venmo")
    assert len(result.rows) == 4


def test_venmo_wallet_bom() -> None:
    result = normalize_csv(_fixture("venmo_wallet_bom.csv"), "venmo_wallet")
    assert result.skipped_row_count == 0
    assert len(result.rows) == 1
    assert result.rows[0]["Date"] == "2026-01-05"
    assert result.rows[0]["Transaction ID"] == "SYNTHV201"


def test_venmo_wallet_malformed_row() -> None:
    result = normalize_csv(_fixture("venmo_wallet_malformed.csv"), "venmo_wallet")
    assert len(result.rows) == 2
    assert result.skipped_row_count == 1
    assert result.warnings


def test_detect_venmo_wallet() -> None:
    assert detect_csv_institution(_fixture("venmo_wallet_sample.csv")) == "venmo_wallet"
    assert detect_csv_institution(_fixture("venmo_wallet_bom.csv")) == "venmo_wallet"


def test_new_institutions_registered() -> None:
    from finance_cli.importers import supported_institutions

    keys = supported_institutions()
    for key in ("chase_checking", "chase_bank", "chase_chk", "paypal_activity", "paypal", "venmo_wallet", "venmo"):
        assert key in keys


def test_running_balance_chain(tmp_path: Path) -> None:
    import json

    # Ascending (oldest-to-newest) Chase checking chain ties.
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    result = normalize_csv(_fixture("chase_checking_sample.csv"), "chase_checking")
    assert result.rows and all("Running Balance" in row for row in result.rows)

    with connect(db_path) as conn:
        report = import_normalized_rows(
            conn,
            result.rows,
            result.source_name,
            dry_run=False,
            file_path=_fixture("chase_checking_sample.csv"),
        )
        batch = conn.execute(
            """
            SELECT account_id, opening_balance_cents, new_balance_cents, reconcile_status,
                   tieout_method, tieout_json
              FROM import_batches WHERE source_type = 'csv'
            """
        ).fetchone()

    assert report.reconcile_status == "matched"
    assert report.as_dict()["reconcile_status"] == "matched"
    assert report.as_dict()["tieout"]["method"] == "csv_running_balance"
    assert report.as_dict()["tieout"]["delta_cents"] == 0
    assert batch["reconcile_status"] == "matched"
    assert batch["tieout_method"] == "csv_running_balance"
    # Earliest balance 987.50 minus earliest amount -12.50; latest balance 2137.50.
    assert batch["opening_balance_cents"] == 100_000
    assert batch["new_balance_cents"] == 213_750
    assert batch["account_id"]
    tieout = json.loads(batch["tieout_json"])
    assert tieout["status"] == "matched"
    assert tieout["opening_cents"] == 100_000
    assert tieout["closing_cents"] == 213_750
    assert tieout["net_cents"] == 113_750
    assert tieout["delta_cents"] == 0
    assert tieout["breaks"] == []

    # Broken chain: tamper with the latest running balance.
    broken_rows = [dict(row) for row in result.rows]
    broken_rows[-1]["Running Balance"] = "2000.00"
    broken_db = tmp_path / "broken.db"
    initialize_database(broken_db)
    with connect(broken_db) as conn:
        broken_report = import_normalized_rows(
            conn,
            broken_rows,
            result.source_name,
            dry_run=False,
            file_path=_fixture("chase_checking_bom.csv"),
        )
        broken_batch = conn.execute(
            """
            SELECT opening_balance_cents, new_balance_cents, reconcile_status, tieout_method, tieout_json
              FROM import_batches WHERE source_type = 'csv'
            """
        ).fetchone()

    assert broken_report.reconcile_status == "mismatch"
    assert broken_batch["reconcile_status"] == "mismatch"
    assert broken_batch["tieout_method"] == "csv_running_balance"
    assert broken_batch["opening_balance_cents"] == 100_000
    assert broken_batch["new_balance_cents"] == 200_000
    broken_tieout = json.loads(broken_batch["tieout_json"])
    assert broken_tieout["status"] == "mismatch"
    assert broken_tieout["delta_cents"] != 0
    assert broken_tieout["breaks"]
    assert broken_tieout["breaks"][0]["actual_balance_cents"] == 200_000
    assert broken_tieout["breaks"][0]["delta_cents"] != 0


def test_chase_checking_filename_routes_distinct_accounts(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    reports = []
    with connect(db_path) as conn:
        for suffix in ("1234", "5678"):
            file_path = _write_csv(
                tmp_path / f"Chase{suffix}_Activity.CSV",
                f"""Details,Posting Date,Description,Amount,Type,Balance,Check or Slip #
DEBIT,01/01/2026,MONTHLY SERVICE FEE,-12.00,FEE,{988 if suffix == "1234" else 1988}.00,
""",
            )
            result = normalize_csv(file_path, "chase_checking")
            assert result.rows[0]["Card Ending"] == suffix
            reports.append(import_normalized_rows(conn, result.rows, result.source_name, file_path=file_path))
        accounts = conn.execute("SELECT DISTINCT account_id FROM transactions").fetchall()
        batches = conn.execute("SELECT account_id, reconcile_status FROM import_batches").fetchall()
    assert [report.inserted for report in reports] == [1, 1]
    assert len(accounts) == 2
    assert {batch["account_id"] for batch in batches} == {row["account_id"] for row in accounts}
    assert all(batch["reconcile_status"] == "matched" for batch in batches)
    assert normalize_csv(_fixture("chase_checking_sample.csv"), "chase_checking").rows[0]["Card Ending"] == ""


@pytest.mark.parametrize(
    ("details", "description", "txn_type", "is_payment"),
    [
        ("CREDIT", "Zelle payment from JANE DOE", "QUICKPAY_CREDIT", "0"),
        ("CREDIT", "ACME CORP PAYMENT PPD", "ACH_CREDIT", "0"),
        ("DEBIT", "CREDIT CARD PAYMENT", "PAYMENT", "1"),
        ("DEBIT", "Payment to Chase Card", "ACH_DEBIT", "1"),
        ("DEBIT", "CHASE CREDIT CRD AUTOPAY", "ACH_DEBIT", "1"),
        ("DEBIT", "Online transfer to savings", "ACH_DEBIT", "1"),
        ("DEBIT", "Internal transfer", "ACH_DEBIT", "1"),
        ("DEBIT", "Transfer to Chase savings", "ACH_DEBIT", "1"),
        ("DEBIT", "Move funds", "ACCT_XFER", "1"),
        ("DEBIT", "Move funds", "TRANSFER", "1"),
    ],
)
def test_chase_checking_income_and_payment_flags(
    tmp_path: Path, details: str, description: str, txn_type: str, is_payment: str,
) -> None:
    file_path = _write_csv(
        tmp_path / "Chase1234_Activity.CSV",
        f"""Details,Posting Date,Description,Amount,Type,Balance,Check or Slip #
{details},01/01/2026,{description},100.00,{txn_type},1000.00,
""",
    )
    result = normalize_csv(file_path, "chase_checking")
    assert result.skipped_row_count == 0
    assert result.rows[0]["Is Payment"] == is_payment


@pytest.mark.parametrize(
    ("institution", "fixture", "opening", "closing", "net", "descending", "same_day"),
    [
        ("paypal_activity", "paypal_activity_sample.csv", 10_000, 36_680, 26_680, False, False),
        ("paypal_activity", "paypal_activity_sample.csv", 10_000, 36_680, 26_680, True, False),
        ("paypal_activity", "paypal_activity_sample.csv", 10_000, 36_680, 26_680, False, True),
        ("paypal_activity", "paypal_activity_sample.csv", 10_000, 36_680, 26_680, True, True),
        ("venmo_wallet", "venmo_wallet_sample.csv", 10_000, 5_000, -5_000, False, False),
    ],
)
def test_wallet_running_balance_chain(
    tmp_path: Path, institution: str, fixture: str, opening: int, closing: int, net: int,
    descending: bool, same_day: bool,
) -> None:
    import json

    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    file_path = _fixture(fixture)
    if descending or same_day:
        header, *raw_rows = file_path.read_text(encoding="utf-8").splitlines()
        if same_day:
            raw_rows = ["01/05/2026," + row.partition(",")[2] for row in raw_rows]
        if descending:
            raw_rows.reverse()
        file_path = _write_csv(
            tmp_path / fixture,
            "\n".join([header, *raw_rows]) + "\n",
        )
    result = normalize_csv(file_path, institution)
    if institution == "paypal_activity":
        pair = [
            row for row in result.rows
            if row["Transaction ID"] in {"SYNTHPP001", "SYNTHPP001:fee"}
        ]
        expected_ids = ["SYNTHPP001", "SYNTHPP001:fee"]
        expected_balances = ["200.00", "196.80"]
        if descending:
            expected_ids.reverse()
            expected_balances.reverse()
        assert [row["Transaction ID"] for row in pair] == expected_ids
        assert [row["Running Balance"] for row in pair] == expected_balances
    if institution == "venmo_wallet":
        external_leg = next(row for row in result.rows if row["Transaction ID"] == "SYNTHV004")
        assert external_leg["Amount"] == "-40.00"
        assert external_leg["Is Payment"] == "1"
        assert "Running Balance" not in external_leg
    with connect(db_path) as conn:
        report = import_normalized_rows(conn, result.rows, result.source_name, file_path=file_path)
        batch = conn.execute("SELECT * FROM import_batches").fetchone()
    assert report.inserted == len(result.rows)
    assert report.reconciled is True
    assert batch["reconcile_status"] == "matched"
    assert batch["opening_balance_cents"] == opening
    assert batch["new_balance_cents"] == closing
    tieout = json.loads(batch["tieout_json"])
    assert tieout["net_cents"] == net
    assert tieout["delta_cents"] == 0
    assert tieout["breaks"] == []


def test_paypal_general_card_deposit_is_funding_leg(tmp_path: Path) -> None:
    file_path = _write_csv(
        tmp_path / "paypal.csv",
        """Date,Time,TimeZone,Name,Type,Status,Currency,Gross,Fee,Net,Transaction ID,Balance
01/01/2026,10:00:00,PST,,General Card Deposit,Completed,USD,50.00,0.00,50.00,TOPUP,50.00
01/01/2026,10:01:00,PST,Example merchant,Express Checkout Payment,Completed,USD,-50.00,0.00,-50.00,PURCHASE,0.00
""",
    )
    result = normalize_csv(file_path, "paypal_activity")
    assert result.skipped_row_count == 0
    assert [row["Is Payment"] for row in result.rows] == ["1", "0"]
    assert [row["Running Balance"] for row in result.rows] == ["50.00", "0.00"]


def test_stripe_balance_fixture() -> None:
    from finance_cli.importers.csv_normalizers import validate_normalize_result

    result = normalize_csv(_fixture("stripe_balance_sample.csv"), "stripe_balance")
    assert result.source_name == "Stripe"
    assert result.raw_row_count == 4
    assert result.skipped_row_count == 0
    assert not result.warnings
    assert len(result.rows) == 7
    assert [row["Amount"] for row in result.rows] == [
        "100.00", "-3.20", "25.00", "-1.00", "-20.00", "-0.50", "-100.30",
    ]
    assert result.rows[0]["Date"] == "2026-01-05"
    assert result.rows[1]["Description"] == "Stripe Fee - Synthetic sale"
    assert result.rows[3]["Description"] == "Stripe Fee - py_synth002"
    assert result.rows[5]["Description"] == "Stripe Fee - Synthetic refund"
    assert [row["Is Payment"] for row in result.rows] == ["0"] * 6 + ["1"]
    ids = [row["Stripe Txn ID"] for row in result.rows]
    assert len(ids) == len(set(ids))
    assert all(row["Transaction ID"] == row["Stripe Txn ID"] for row in result.rows)
    assert validate_normalize_result(result, expected_source_name="Stripe")["valid"]


@pytest.mark.parametrize("alias", ["stripe_csv", "stripe_activity"])
def test_stripe_balance_aliases(alias: str) -> None:
    result = normalize_csv(_fixture("stripe_balance_sample.csv"), alias)
    assert len(result.rows) == 7
    assert result.source_name == "Stripe"


def test_stripe_balance_bom() -> None:
    result = normalize_csv(_fixture("stripe_balance_bom.csv"), "stripe_balance")
    assert result.raw_row_count == 1
    assert result.skipped_row_count == 0
    assert result.rows[0]["Date"] == "2026-02-01"
    assert result.rows[0]["Stripe Txn ID"] == "txn_synth_bom"
    assert [row["Amount"] for row in result.rows] == ["10.00", "-0.60"]


def test_stripe_balance_malformed_row() -> None:
    result = normalize_csv(_fixture("stripe_balance_malformed.csv"), "stripe_balance")
    assert result.raw_row_count == 6
    assert result.skipped_row_count == 5
    assert len(result.warnings) == 5
    assert len(result.rows) == 1
    assert result.rows[0]["Stripe Txn ID"] == "txn_synth_valid"


@pytest.mark.parametrize("fixture", ["stripe_balance_sample.csv", "stripe_balance_bom.csv"])
def test_detect_stripe_balance(fixture: str) -> None:
    assert detect_csv_institution(_fixture(fixture)) == "stripe_balance"


def test_stripe_balance_import_preserves_ids_and_payout(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    normalized = normalize_csv(_fixture("stripe_balance_sample.csv"), "stripe_balance")
    with connect(db_path) as conn:
        report = import_normalized_rows(conn, normalized.rows, normalized.source_name)
        rows = conn.execute(
            "SELECT stripe_txn_id, amount_cents, is_payment FROM transactions"
        ).fetchall()
        again = import_normalized_rows(conn, normalized.rows, normalized.source_name)
    assert report.inserted == 7
    assert report.errors == 0
    assert {row["stripe_txn_id"] for row in rows} == {
        row["Stripe Txn ID"] for row in normalized.rows
    }
    assert sum(row["amount_cents"] for row in rows) == 0
    payout = next(row for row in rows if row["stripe_txn_id"] == "txn_synth_payout")
    assert payout["is_payment"] == 1
    assert again.inserted == 0
    assert again.skipped_duplicates == 7


@pytest.mark.parametrize("sync_first", [False, True])
def test_stripe_balance_uses_stripe_txn_id_no_double_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sync_first: bool,
) -> None:
    from types import SimpleNamespace

    from finance_cli.stripe_client import run_sync

    entry = {
        "id": "txn_synth_bom", "type": "charge", "reporting_category": "charge",
        "amount": 1000, "fee": 60, "currency": "usd", "created": 1769951700,
        "description": "Synthetic BOM sale", "source": {"id": "ch_synth_bom"},
    }
    fake = SimpleNamespace(
        Account=SimpleNamespace(retrieve=lambda: {"id": "acct_synthetic_csv"}),
        BalanceTransaction=SimpleNamespace(
            list=lambda **kwargs: {"data": [entry], "has_more": False},
        ),
    )
    monkeypatch.setenv("STRIPE_API_KEY", "rk_test_synthetic")
    monkeypatch.setattr("finance_cli.stripe_client._has_stripe_sdk", lambda: True)
    monkeypatch.setattr("finance_cli.stripe_client._import_stripe", lambda: fake)
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    normalized = normalize_csv(_fixture("stripe_balance_bom.csv"), "stripe_balance")
    with connect(db_path) as conn:
        if sync_first:
            first = run_sync(conn)
            assert first["charges_added"] == 1
            assert first["fees_added"] == 1
            preview = import_normalized_rows(
                conn, normalized.rows, normalized.source_name, dry_run=True,
            )
            assert preview.inserted == 0
            assert preview.skipped_duplicates == 2
            report = import_normalized_rows(conn, normalized.rows, normalized.source_name)
            assert report.inserted == 0
            assert report.skipped_duplicates == 2
        else:
            report = import_normalized_rows(conn, normalized.rows, normalized.source_name)
            assert report.inserted == 2
            assert report.errors == 0
            sync = run_sync(conn)
            assert sync["charges_added"] == 0
            assert sync["fees_added"] == 0
            assert sync["skipped_existing"] == 2
        rows = conn.execute("SELECT stripe_txn_id, amount_cents FROM transactions").fetchall()
        assert any(
            row["name"] == "idx_txn_stripe_txn_id" and row["unique"]
            for row in conn.execute("PRAGMA index_list(transactions)")
        )
    assert len(rows) == 2
    assert sum(row["amount_cents"] for row in rows) == 940
    assert any(row["stripe_txn_id"] == "txn_synth_bom" for row in rows)


@pytest.mark.parametrize("inactive_reason", [None, "dedup", "user"])
@pytest.mark.parametrize("manifest_card_ending", [None, "9876"])
def test_csv_explicit_account_does_not_resurrect_legacy_dedupe(
    tmp_path: Path, inactive_reason: str | None, manifest_card_ending: str | None,
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    original = {
        "Date": "2026-01-05", "Description": "Synthetic legacy charge",
        "Amount": "-12.00", "Card Ending": "1234", "Account Type": "checking",
        "Source": "Chase",
    }
    with connect(db_path) as conn:
        first = import_normalized_rows(conn, [original, original], "Chase")
        assert first.inserted == 2
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, source) "
            "VALUES ('plaid_canonical', 'Chase', 'Synthetic linked checking', 'checking', 'plaid')"
        )
        conn.execute(
            "UPDATE transactions SET account_id = 'plaid_canonical', is_active = ?, "
            "inactive_reason = ?",
            (int(inactive_reason is None), inactive_reason),
        )
        conn.commit()
        routed = dict(original)
        if manifest_card_ending is not None:
            routed["_raw_card_ending"] = routed["Card Ending"]
            routed["Card Ending"] = manifest_card_ending
        report = import_normalized_rows(
            conn, [routed, routed], "Chase", account_id="plaid_canonical",
        )
        rows = conn.execute(
            "SELECT account_id, is_active, inactive_reason FROM transactions"
        ).fetchall()
    assert report.inserted == 0
    assert report.errors == 0
    assert report.skipped_duplicates == 2
    assert len(rows) == 2
    assert all(row["account_id"] == "plaid_canonical" for row in rows)
    assert all(row["is_active"] == int(inactive_reason is None) for row in rows)
    assert all(row["inactive_reason"] == inactive_reason for row in rows)


@pytest.mark.parametrize("overlap", [False, True])
@pytest.mark.parametrize("dry_run", [False, True])
def test_stripe_distinct_ids_bypass_content_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, overlap: bool, dry_run: bool,
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    first = normalize_csv(_fixture("stripe_balance_bom.csv"), "stripe_balance")
    second = [{**row, "Stripe Txn ID": row["Stripe Txn ID"].replace("bom", "other"),
               "Transaction ID": row["Transaction ID"].replace("bom", "other")}
              for row in first.rows]
    with connect(db_path) as conn:
        assert import_normalized_rows(conn, first.rows, "Stripe").inserted == 2

        def forbidden_content_guard(*args, **kwargs):
            raise AssertionError("Stripe identities must not use the CSV content guard")

        monkeypatch.setattr("finance_cli.importers._existing_csv_signatures", forbidden_content_guard)
        report = import_normalized_rows(
            conn, (first.rows if overlap else []) + second, "Stripe", dry_run=dry_run,
        )
        assert report.inserted == 2
        assert report.skipped_duplicates == (2 if overlap else 0)
        assert report.errors == 0
        if not dry_run:
            again = import_normalized_rows(conn, second, "Stripe")
            assert again.inserted == 0
            assert again.skipped_duplicates == 2
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == (2 if dry_run else 4)


def test_stripe_ids_do_not_consume_anonymous_csv_guard_slots(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    anonymous = {"Date": "2026-01-05", "Description": "Identical sale", "Amount": "10.00", "Account Type": "checking"}
    identified = {**anonymous, "Stripe Txn ID": "txn_identified"}
    with connect(db_path) as conn:
        assert import_normalized_rows(conn, [anonymous], "Stripe").inserted == 1
        assert import_normalized_rows(conn, [identified], "Stripe").inserted == 1
        report = import_normalized_rows(conn, [identified, anonymous], "Stripe")
        assert report.errors == 0
        assert report.inserted == 0
        assert report.skipped_duplicates == 2


@pytest.mark.parametrize("inactive_reason", [None, "dedup", "user"])
def test_csv_routed_legacy_key_does_not_cross_accounts(
    tmp_path: Path, inactive_reason: str | None,
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    original = {
        "Date": "2026-01-31", "Description": "MONTHLY SERVICE FEE",
        "Amount": "-12.00", "Card Ending": "", "Account Type": "checking",
    }
    with connect(db_path) as conn:
        assert import_normalized_rows(conn, [original], "Chase").inserted == 1
        conn.execute(
            "UPDATE transactions SET is_active = ?, inactive_reason = ?",
            (int(inactive_reason is None), inactive_reason),
        )
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, source) "
            "VALUES ('account_b', 'Chase', 'Second checking', 'checking', 'manual')"
        )
        report = import_normalized_rows(conn, [original], "Chase", account_id="account_b")
        assert report.inserted == 1
        assert report.skipped_duplicates == 0
        assert report.errors == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM transactions WHERE account_id = 'account_b'"
        ).fetchone()[0] == 1


@pytest.mark.parametrize("inactive_reason", ["dedup", "user"])
def test_csv_real_routing_preserves_raw_legacy_identity(
    tmp_path: Path, inactive_reason: str,
) -> None:
    from finance_cli.commands.ingest import _process_csv_file

    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    path = _fixture("chase_checking_sample.csv")
    normalized = normalize_csv(path, "chase_checking")
    with connect(db_path) as conn:
        first = import_normalized_rows(conn, normalized.rows, normalized.source_name)
        target = conn.execute("SELECT account_id FROM transactions LIMIT 1").fetchone()[0]
        conn.execute("UPDATE accounts SET card_ending = '1234' WHERE id = ?", (target,))
        conn.execute(
            "UPDATE transactions SET is_active = 0, inactive_reason = ?", (inactive_reason,),
        )
        conn.commit()
        result = _process_csv_file(
            conn, file_path=path, commit=True, institution_hint="chase_checking", account_id=target,
        )
        assert result["data"]["inserted"] == 0
        assert result["data"]["skipped_duplicates"] == first.inserted
        assert conn.execute("SELECT COUNT(*) FROM transactions WHERE is_active = 1").fetchone()[0] == 0


@pytest.mark.parametrize("currency", ["eur", "GBP", "cad"])
def test_stripe_balance_skips_non_usd(tmp_path: Path, currency: str) -> None:
    path = _write_csv(
        tmp_path / "balance.csv",
        "id,type,source,amount,fee,net,currency,created\n"
        f"txn_foreign,charge,ch_foreign,50.00,1.75,48.25,{currency},2026-01-05\n",
    )
    result = normalize_csv(path, "stripe_balance")
    assert not result.rows
    assert result.raw_row_count == result.skipped_row_count == 1
    assert len(result.warnings) == 1
    assert "non-USD" in result.warnings[0]


@pytest.mark.parametrize("normalize_input", [True, False], ids=["normalized", "raw-canonical"])
@pytest.mark.parametrize(
    "txn_type,amount,fee,net,source_category,category",
    [
        ("charge", "10.00", "0.59", "9.41", "charge", "Income: Business"),
        ("payment", "10.00", "0.59", "9.41", "charge", "Income: Business"),
        ("refund", "-20.00", "-0.50", "-19.50", "refund", "Income: Business"),
        ("payment_refund", "-20.00", "-0.50", "-19.50", "refund", "Income: Business"),
        ("contribution", "100.00", "1.00", "99.00", "contribution", "Income: Business"),
        ("climate_order_purchase", "100.00", "1.00", "99.00", "climate_order_purchase", "Income: Business"),
        ("reserved_funds", "100.00", "1.00", "99.00", "reserved_funds", "Income: Business"),
        ("adjustment", "-100.00", "15.00", "-115.00", "other_adjustment", "Income: Business"),
        ("payout", "-100.00", "1.00", "-101.00", "payout", "Payments & Transfers"),
        ("payout_reversal", "100.00", "1.00", "99.00", "payout_reversal", "Payments & Transfers"),
        ("payout_failure", "100.00", "1.00", "99.00", "payout_failure", "Payments & Transfers"),
        ("payout_cancel", "100.00", "0.00", "100.00", "payout_cancel", "Payments & Transfers"),
        ("transfer", "100.00", "1.00", "99.00", "transfer", "Payments & Transfers"),
        ("transfer_reversal", "100.00", "1.00", "99.00", "transfer_reversal", "Payments & Transfers"),
        ("transfer_cancel", "-100.00", "0.00", "-100.00", "transfer_cancel", "Payments & Transfers"),
        ("transfer_failure", "-100.00", "0.00", "-100.00", "transfer_failure", "Payments & Transfers"),
        ("transfer_refund", "-100.00", "0.00", "-100.00", "transfer_refund", "Payments & Transfers"),
        ("topup", "100.00", "1.00", "99.00", "topup", "Payments & Transfers"),
        ("topup_reversal", "-100.00", "0.00", "-100.00", "topup_reversal", "Payments & Transfers"),
        ("advance", "100.00", "1.00", "99.00", "advance", "Payments & Transfers"),
        ("advance_funding", "100.00", "1.00", "99.00", "advance_funding", "Payments & Transfers"),
        ("issuing_authorization_hold", "-100.00", "0.00", "-100.00", "issuing_authorization_hold", "Payments & Transfers"),
        ("issuing_authorization_release", "100.00", "0.00", "100.00", "issuing_authorization_release", "Payments & Transfers"),
        ("issuing_transaction", "100.00", "1.00", "99.00", "issuing_transaction", "Payments & Transfers"),
        ("fee", "-5.00", "0.00", "-5.00", "fee", "Cost of Goods Sold"),
        ("stripe_fee", "-5.00", "0.00", "-5.00", "fee", "Cost of Goods Sold"),
        ("tax_fee", "-5.00", "0.00", "-5.00", "fee", "Cost of Goods Sold"),
        ("stripe_fx_fee", "-5.00", "0.00", "-5.00", "fee", "Cost of Goods Sold"),
        ("application_fee", "5.00", "0.00", "5.00", "application_fee", "Income: Business"),
        ("application_fee_refund", "-5.00", "0.00", "-5.00", "refund", "Income: Business"),
        ("network_cost", "-5.00", "0.00", "-5.00", "fee", "Cost of Goods Sold"),
        ("reserve_fee", "-5.00", "0.00", "-5.00", "reserve_fee", None),
        ("unknown_type", "100.00", "1.00", "99.00", "unknown_type", None),
    ],
)
def test_stripe_balance_signed_fees_and_business_categories(
    tmp_path: Path, txn_type: str, amount: str, fee: str, net: str,
    source_category: str, category: str | None, normalize_input: bool,
) -> None:
    from decimal import Decimal

    if normalize_input:
        path = _write_csv(
            tmp_path / "balance.csv",
            "id,type,source,amount,fee,net,currency,created\n"
            f"txn_test,{txn_type},src_test,{amount},{fee},{net},USD,2026-01-05\n",
        )
        normalized = normalize_csv(path, "stripe_balance")
        assert not normalized.warnings
        input_rows = normalized.rows
        assert input_rows[0]["Category"] == source_category
        assert input_rows[0]["Amount"] == amount
        assert input_rows[0]["Is Payment"] == str(int(category == "Payments & Transfers"))
        if category is None:
            assert input_rows[0].get("Use Type") != "Business"
    else:
        input_rows = [{
            "Date": "2026-01-05", "Description": f"Stripe {txn_type}", "Amount": amount,
            "Stripe Txn ID": "txn_test", "Category": txn_type, "Account Type": "checking",
        }]
        if Decimal(fee):
            input_rows.append({
                "Date": "2026-01-05", "Description": "Stripe fee", "Account Type": "checking",
                "Amount": str(-Decimal(fee)), "Stripe Txn ID": "txn_test:fee", "Category": "fee",
            })
    assert len(input_rows) == (2 if Decimal(fee) else 1)
    assert sum(Decimal(row["Amount"]) for row in input_rows) == Decimal(net)
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        report = import_normalized_rows(conn, input_rows, "Stripe")
        assert report.errors == 0
        rows = conn.execute(
            "SELECT t.*, c.name AS category_name FROM transactions t "
            "LEFT JOIN categories c ON c.id = t.category_id ORDER BY t.stripe_txn_id"
        ).fetchall()
        gross = rows[0]
        assert gross["amount_cents"] == int(Decimal(amount) * 100)
        assert gross["source_category"] == source_category
        assert gross["category_name"] == category
        assert gross["is_payment"] == int(category == "Payments & Transfers")
        if category in {"Income: Business", "Cost of Goods Sold"}:
            assert gross["use_type"] == "Business"
        elif category is None:
            assert gross["use_type"] != "Business"
        if Decimal(fee):
            fee_row = rows[1]
            assert fee_row["stripe_txn_id"] == "txn_test:fee"
            assert fee_row["amount_cents"] == int(-Decimal(fee) * 100)
            assert fee_row["is_payment"] == 0
            assert fee_row["use_type"] == "Business"
            assert fee_row["category_name"] == "Cost of Goods Sold"
            assert fee_row["source_category"] == "fee"
        assert sum(row["amount_cents"] for row in rows) == int(Decimal(net) * 100)


@pytest.mark.parametrize("legacy_fee_category", [None, "stripe_fee", "fee", "charge"])
def test_stripe_csv_rows_participate_in_tax_summary_tieout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, legacy_fee_category: str | None,
) -> None:
    from types import SimpleNamespace

    from finance_cli.stripe_client import tax_summary

    entries = [
        {"id": "txn_synth_bom", "type": "charge", "reporting_category": "charge",
         "amount": 1000, "fee": 60, "net": 940, "currency": "usd", "created": 1769951700},
        {"id": "txn_true_fee", "type": "fee", "reporting_category": "fee",
         "amount": -50, "fee": 0, "net": -50, "currency": "usd", "created": 1769951700},
    ]
    fake = SimpleNamespace(
        accounts=SimpleNamespace(retrieve_current=lambda: {"id": "acct_test", "livemode": False}),
        balance_transactions=SimpleNamespace(list=lambda params: {"data": entries, "has_more": False}),
        payouts=SimpleNamespace(list=lambda params: {"data": [], "has_more": False}),
        disputes=SimpleNamespace(list=lambda params: {"data": [], "has_more": False}),
    )
    monkeypatch.setattr("finance_cli.stripe_client._read_client", lambda *args: (fake, "rk_test_test"))
    normalized = normalize_csv(_fixture("stripe_balance_bom.csv"), "stripe_balance")
    normalized.rows.append({
        "Date": "2026-02-01", "Description": "Stripe fee", "Amount": "-0.50",
        "Stripe Txn ID": "txn_true_fee", "Category": "fee",
    })
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        report = import_normalized_rows(conn, normalized.rows, "Stripe")
        assert report.inserted == 3
        # Earlier CSV imports had no source category; a synthetic ID is still
        # sufficient to identify fee legs that must not enter balance-ID tieout.
        conn.execute(
            "UPDATE transactions SET source_category = ? WHERE stripe_txn_id = 'txn_synth_bom:fee'",
            (legacy_fee_category,),
        )
        summary = tax_summary(conn, year=2026, allow_test=True)
        assert summary["ledger_tieout"] == {
            "books_gross_cents": 1000, "delta_cents": 0,
            "missing_in_books": [], "extra_in_books": [],
        }
        assert conn.execute(
            "SELECT SUM(amount_cents) FROM transactions WHERE use_type = 'Business' AND is_payment = 0"
        ).fetchone()[0] == 890


CHASE_CHECKING_HEADER = "Details,Posting Date,Description,Amount,Type,Balance,Check or Slip #\n"


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        (CHASE_CREDIT_HEADER + _chase_credit_csv_row(), "chase_credit"),
        (CHASE_CHECKING_HEADER + "DEBIT,01/15/2026,SYNTHETIC GROCER,-64.00,DEBIT_CARD,936.00,,\n", "chase_checking"),
    ],
)
@pytest.mark.parametrize("institution", ["Chase", "chase"])
def test_institution_name_picks_that_institutions_format_by_header(
    tmp_path: Path, content: str, expected: str, institution: str
) -> None:
    csv_path = _write_csv(tmp_path / "Chase1234_Activity.csv", content)

    assert detect_csv_institution(csv_path, institution) == expected
    assert normalize_csv(csv_path, expected).rows


def test_institution_name_without_a_matching_format_is_not_guessed(tmp_path: Path) -> None:
    csv_path = _write_csv(tmp_path / "amex.csv", AMEX_HEADER + _amex_csv_row())

    assert detect_csv_institution(csv_path, "Chase") is None
    assert detect_csv_institution(csv_path, "amex") == "amex"


def test_card_ending_masked_match_is_linear_on_long_mask_runs() -> None:
    import time

    from finance_cli.importers.csv_normalizers import _extract_card_ending
    from finance_cli.importers.normalizer_harness import _extract_card_ending as harness_extract_card_ending

    started = time.perf_counter()
    for extract in (_extract_card_ending, harness_extract_card_ending):
        assert extract("X" * 400_000) == ""
        assert extract("*" * 400_000) == ""
        assert extract("Card XXXX XXXX XXXX 1234") == "1234"
        assert extract("Card ****5678") == "5678"
    assert time.perf_counter() - started < 1.0
