from __future__ import annotations

from pathlib import Path

from finance_cli.db import connect, initialize_database
from finance_cli.importers.pdf import ExtractResult, extract_transactions, import_pdf_statement


def test_extract_result_structure(tmp_path: Path, monkeypatch) -> None:
    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")

    sample_text = "\n".join(
        [
            "Statement Period 01/01/2025 - 01/31/2025",
            "01/03 COFFEE SHOP 10.00",
            "01/05 BOOK STORE 20.00",
            "Total Charges -$30.00",
        ]
    )
    monkeypatch.setattr("finance_cli.importers.pdf._extract_pdf_text", lambda _: sample_text)

    result = extract_transactions(pdf_path, "chase_credit")

    assert isinstance(result, ExtractResult)
    assert isinstance(result.transactions, list)
    assert len(result.transactions) == 2
    assert set(result.transactions[0].keys()) >= {"date", "description", "amount_cents", "source"}
    assert result.statement_total_cents == -3000
    assert result.extracted_total_cents == -3000


def test_import_pdf_statement_dedupe_by_file_hash(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    pdf_path = tmp_path / "dup.pdf"
    pdf_path.write_bytes(b"same-file")

    fake_extract = ExtractResult(
        transactions=[
            {"date": "2025-01-01", "description": "A", "amount_cents": -1000, "source": "Chase Credit"},
            {"date": "2025-01-02", "description": "B", "amount_cents": -2000, "source": "Chase Credit"},
        ],
        statement_total_cents=-3000,
        extracted_total_cents=-3000,
        reconciled=True,
        warnings=[],
        statement_account_type="credit_card",
    )
    monkeypatch.setattr("finance_cli.importers.pdf.extract_transactions", lambda *_: fake_extract)

    with connect(db_path) as conn:
        first = import_pdf_statement(conn, pdf_path=pdf_path, bank="chase_credit", dry_run=False)
        second = import_pdf_statement(conn, pdf_path=pdf_path, bank="chase_credit", dry_run=False)

        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]

    assert first["inserted"] == 2
    assert first["already_imported"] is False
    assert second["already_imported"] is True
    assert txn_count == 2
    assert batch_count == 1


def test_reconciliation_pass_and_fail(tmp_path: Path, monkeypatch) -> None:
    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")

    pass_text = "\n".join(
        [
            "Statement Period 01/01/2025 - 01/31/2025",
            "01/03 COFFEE SHOP 10.00",
            "01/05 BOOK STORE 20.00",
            "Total Charges -$30.00",
        ]
    )
    fail_text = "\n".join(
        [
            "Statement Period 01/01/2025 - 01/31/2025",
            "01/03 COFFEE SHOP 10.00",
            "01/05 BOOK STORE 20.00",
            "Total Charges -$25.00",
        ]
    )

    monkeypatch.setattr("finance_cli.importers.pdf._extract_pdf_text", lambda _: pass_text)
    matched = extract_transactions(pdf_path, "chase_credit")

    monkeypatch.setattr("finance_cli.importers.pdf._extract_pdf_text", lambda _: fail_text)
    mismatch = extract_transactions(pdf_path, "chase_credit")

    assert matched.reconciled is True
    assert mismatch.reconciled is False
    assert mismatch.warnings


def test_extract_apple_card_ach_deposit_is_positive(tmp_path: Path, monkeypatch) -> None:
    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")

    sample_text = "\n".join(
        [
            "01/26/2026 ACH Deposit Internet transfer from account ending in 6451 $500.00",
            "01/28/2026 ACH Deposit Internet transfer from account ending in 6451 $100.00",
            "01/29/2026 APPLE.COM/BILL ONE APPLE PARK WAY CUPERTINO 95014 CA USA $9.99",
        ]
    )
    monkeypatch.setattr("finance_cli.importers.pdf._extract_pdf_text", lambda _: sample_text)

    result = extract_transactions(pdf_path, "apple")
    amounts = [row["amount_cents"] for row in result.transactions]

    assert 50000 in amounts
    assert 10000 in amounts
    assert -999 in amounts


def test_extract_apple_card_keeps_large_purchase(tmp_path: Path, monkeypatch) -> None:
    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")

    sample_text = "01/30/2026 ELECTRONICS STORE SAN FRANCISCO CA USA $750.00"
    monkeypatch.setattr("finance_cli.importers.pdf._extract_pdf_text", lambda _: sample_text)

    result = extract_transactions(pdf_path, "apple")

    assert len(result.transactions) == 1
    assert result.transactions[0]["amount_cents"] == -75000


def test_amount_token_regex_is_linear_on_long_digit_runs() -> None:
    import time

    from finance_cli.importers.pdf import _AMOUNT_TOKEN_RE

    started = time.perf_counter()
    assert _AMOUNT_TOKEN_RE.search("1" * 400_000) is None
    assert _AMOUNT_TOKEN_RE.search("1," * 200_000) is None
    assert time.perf_counter() - started < 1.0


def test_amount_token_regex_starts_at_the_first_digit_of_a_run() -> None:
    from finance_cli.importers.pdf import _AMOUNT_TOKEN_RE

    def token(text: str) -> str | None:
        match = _AMOUNT_TOKEN_RE.search(text)
        return match.group(0) if match else None

    assert token("Installment 3 of 12 -$1,234.56 total") == "-$1,234.56"
    assert token("Installment $(45.00)") == "$(45.00)"
    assert token("Installment,5.00 $") == "5.00"
    assert token("ref 12345 then 7.50") == "7.50"


def test_extract_apple_card_installment_line_uses_carried_date(tmp_path: Path, monkeypatch) -> None:
    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")

    sample_text = "\n".join(
        [
            "01/29/2026 APPLE.COM/BILL ONE APPLE PARK WAY CUPERTINO 95014 CA USA $9.99",
            "iPhone Monthly Installment 4 of 24 $41.62",
        ]
    )
    monkeypatch.setattr("finance_cli.importers.pdf._extract_pdf_text", lambda _: sample_text)

    result = extract_transactions(pdf_path, "apple")

    assert [(row["date"], row["amount_cents"]) for row in result.transactions] == [
        ("2026-01-29", -999),
        ("2026-01-29", -4162),
    ]


def test_statement_line_regexes_are_linear_on_long_blank_runs(tmp_path: Path, monkeypatch) -> None:
    import time

    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")
    # Sized so the old patterns fail in seconds rather than hang: a date followed only by blanks was cubic
    # (3.4 s at 1,000 blanks), a description followed by blanks quadratic (0.65 s at 8,000).
    sample_text = "\n".join(
        [
            "01/02/2026" + " " * 1_500 + "x",
            "01/02/2026 a" + "\t" * 20_000 + "x",
            "01/02" + " " * 1_500 + "x",
            "01/02 01/03 a" + " " * 20_000 + "x",
        ]
    )
    monkeypatch.setattr("finance_cli.importers.pdf._extract_pdf_text", lambda _: sample_text)

    started = time.perf_counter()
    assert extract_transactions(pdf_path, "apple").transactions == []
    assert extract_transactions(pdf_path, "chase_credit").transactions == []
    assert time.perf_counter() - started < 1.0


def test_statement_line_regexes_keep_descriptions(tmp_path: Path, monkeypatch) -> None:
    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")
    sample_text = "\n".join(
        [
            "Statement Period 01/01/2025 - 01/31/2025",
            "01/03 01/04   COFFEE  SHOP   10.00",
            "01/05 BOOK STORE\t\t-$20.00",
            "01/06   7.50",
        ]
    )
    monkeypatch.setattr("finance_cli.importers.pdf._extract_pdf_text", lambda _: sample_text)

    result = extract_transactions(pdf_path, "chase_credit")

    assert [(row["date"], row["description"]) for row in result.transactions] == [
        ("2025-01-03", "COFFEE  SHOP"),
        ("2025-01-05", "BOOK STORE"),
        ("2025-01-06", ""),
    ]
