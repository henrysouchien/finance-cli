"""What a statement import decides about its account: the type, and whether its balance is current."""

from __future__ import annotations

from pathlib import Path

import pytest

import finance_cli.importers as importers
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError
from finance_cli.extractors import apply_pdf_text_tieout
from finance_cli.importers import import_normalized_rows
from finance_cli.importers.pdf import ExtractResult, import_extracted_statement

# The synthetic fixtures' statement text (fixtures/taxprep/statements): no account type
# is printed, only the institution, an ending and the balance roll.
NORTHWIND_TEXT = (
    "Institution: Northwind Bank\nAccount Ending: 4401\nStatement Period: 2025-01-01 to 2025-01-31\n"
    "Opening Balance: 4500.00\nClosing Balance: 7125.00\nTransactions:\n"
    "2025-01-05 CLIENT INVOICE SETTLEMENT ACME CORP +3200.00\n"
    "2025-01-14 CLOUD HOSTING GRID SERVICES -450.00\n"
    "2025-01-24 OFFICE FIBER INTERNET -125.00\n"
)
CONTOSO_TEXT = (
    "Institution: Contoso Card\nAccount Ending: 8821\nStatement Period: 2025-01-01 to 2025-01-31\n"
    "Opening Balance: 800.00\nClosing Balance: 839.00\nTransactions:\n"
    "2025-01-08 DEVTOOLS ANNUAL SUBSCRIPTION -299.00\n"
    "2025-01-16 ERGONOMIC DESK SUPPLY CO -540.00\n"
    "2025-01-22 AUTOPAY PAYMENT THANK YOU +800.00\n"
)


def _statement(source: str, ending: str, rows: list[tuple[str, str, int]], *, period_end: str = "2025-01-31") -> ExtractResult:
    return ExtractResult(
        transactions=[
            {"date": date, "description": description, "amount_cents": cents, "card_ending": ending, "source": source}
            for date, description, cents in rows
        ],
        extracted_total_cents=sum(cents for _, _, cents in rows),
        reconciled=False,
        warnings=[],
        statement_card_ending=ending,
        statement_period_start=period_end[:8] + "01",
        statement_period_end=period_end,
    )


NORTHWIND_ROWS = [
    ("2025-01-05", "CLIENT INVOICE SETTLEMENT ACME CORP", 320_000),
    ("2025-01-14", "CLOUD HOSTING GRID SERVICES", -45_000),
    ("2025-01-24", "OFFICE FIBER INTERNET", -12_500),
]
CONTOSO_ROWS = [
    ("2025-01-08", "DEVTOOLS ANNUAL SUBSCRIPTION", -29_900),
    ("2025-01-16", "ERGONOMIC DESK SUPPLY CO", -54_000),
    ("2025-01-22", "AUTOPAY PAYMENT THANK YOU", 80_000),
]


def _import(conn, extracted: ExtractResult, name: str, **kwargs):
    return import_extracted_statement(
        conn,
        extracted=extracted,
        file_path=Path(name),
        bank_parser="ai:test",
        file_hash=f"hash-{name}",
        content_hash=f"content-{name}",
        **kwargs,
    )


@pytest.fixture()
def db(tmp_path: Path) -> Path:
    path = tmp_path / "finance.db"
    initialize_database(path)
    return path


def test_bank_statement_with_an_ending_is_a_checking_account_not_a_card(db: Path) -> None:
    extracted = _statement("Northwind Bank", "4401", NORTHWIND_ROWS)
    assert apply_pdf_text_tieout(extracted, NORTHWIND_TEXT)
    # The roll that ties out (4,500 + 2,625 = 7,125) is a bank balance's.
    assert extracted.reconcile_status == "matched"
    assert extracted.statement_account_type == "checking"

    with connect(db) as conn:
        report = _import(conn, extracted, "northwind.pdf")
        account = conn.execute(
            "SELECT account_type, balance_current_cents FROM accounts WHERE id = ?", (report["account_id"],)
        ).fetchone()
    assert report["account"]["account_type"] == "checking"
    assert (account["account_type"], account["balance_current_cents"]) == ("checking", 712_500)


def test_card_statement_roll_makes_a_credit_card_and_ties_out(db: Path) -> None:
    # Import-time tie-out and the account type agree: the card roll (839 - 800 = 39 owed more).
    extracted = _statement("Contoso Card", "8821", CONTOSO_ROWS)
    assert apply_pdf_text_tieout(extracted, CONTOSO_TEXT)
    assert extracted.reconcile_status == "matched"
    assert extracted.statement_account_type == "credit_card"

    with connect(db) as conn:
        report = _import(conn, extracted, "contoso.pdf")
    assert report["account"]["account_type"] == "credit_card"


def test_statement_that_cannot_be_told_asks_instead_of_guessing_a_card(db: Path) -> None:
    extracted = _statement("Northwind Bank", "4401", NORTHWIND_ROWS)
    with connect(db) as conn:
        for dry_run in (True, False):
            with pytest.raises(ValidationError) as asked:
                _import(conn, extracted, "northwind.pdf", dry_run=dry_run)
            assert asked.value.error_code == "account_type_unknown"
            assert asked.value.context["choices"] == ["checking", "savings", "credit_card"]
        assert conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0

        # The user's answer is the statement's type.
        extracted.statement_account_type = "checking"
        report = _import(conn, extracted, "northwind.pdf")
    assert report["account"]["account_type"] == "checking"


def test_a_bank_respelled_without_an_ending_reaches_the_account_its_first_statement_opened(db: Path) -> None:
    # 'Co-operative' vs 'Cooperative': neither statement prints an ending.
    with connect(db) as conn:
        first = _statement("Maple Street Cooperative", "", [("2026-10-03", "FARM STAND", -5_000)], period_end="2026-10-31")
        first.statement_account_type = "checking"
        opened = _import(conn, first, "maple-10.pdf")["account_id"]
        second = _statement("Maple Street Co-operative", "", [("2026-11-03", "BAKERY", -1_200)], period_end="2026-11-30")
        second.statement_account_type = "checking"
        report = _import(conn, second, "maple-11.pdf")
        accounts = conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0]
    assert report["account_id"] == opened
    assert accounts == 1


def test_statement_for_a_known_account_goes_there_without_another_account_row(db: Path) -> None:
    with connect(db) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending, source) "
            "VALUES ('acct-northwind-4401', 'Northwind Bank', 'Northwind Business Checking', 'checking', '4401', 'manual')"
        )
        # Undeclared type: the known account settles it, so nothing is asked.
        first = _import(conn, _statement("Northwind Bank", "4401", NORTHWIND_ROWS), "northwind.pdf")
        second = _import(
            conn,
            _statement("NORTHWIND BANK", "4401", [("2025-02-03", "OFFICE FIBER INTERNET", -12_500)], period_end="2025-02-28"),
            "northwind-feb.pdf",
        )
        accounts = [row[0] for row in conn.execute("SELECT id FROM accounts")]
        aliases = conn.execute("SELECT COUNT(*) FROM account_aliases").fetchone()[0]
        landed = {row[0] for row in conn.execute("SELECT DISTINCT account_id FROM transactions")}
    assert first["account_id"] == second["account_id"] == "acct-northwind-4401"
    assert first["account"]["account_type"] == "checking"
    assert accounts == ["acct-northwind-4401"]
    assert aliases == 0
    assert landed == {"acct-northwind-4401"}


def test_an_account_an_earlier_import_made_is_folded_into_the_account_found_later(db: Path) -> None:
    """The one case an alias is for: the import's own account already holds rows when the real one appears."""
    with connect(db) as conn:
        extracted = _statement("Northwind Bank", "4401", NORTHWIND_ROWS)
        extracted.statement_account_type = "checking"
        hash_id = _import(conn, extracted, "northwind.pdf")["account_id"]
        conn.execute(
            "INSERT INTO accounts (id, plaid_account_id, institution_name, account_name, account_type, card_ending) "
            "VALUES ('plaid-northwind', 'plaid-acct-1', 'Northwind Bank', 'Business Checking', 'checking', '4401')"
        )
        report = _import(
            conn,
            _statement("Northwind Bank", "4401", [("2025-02-03", "OFFICE FIBER INTERNET", -12_500)], period_end="2025-02-28"),
            "northwind-feb.pdf",
        )
        alias = conn.execute("SELECT hash_account_id, canonical_id FROM account_aliases").fetchall()
        landed = {row[0] for row in conn.execute("SELECT DISTINCT account_id FROM transactions")}
    assert report["account_id"] == "plaid-northwind"
    assert [tuple(row) for row in alias] == [(hash_id, "plaid-northwind")]
    assert landed == {"plaid-northwind"}


def test_a_statement_already_imported_says_when(db: Path) -> None:
    with connect(db) as conn:
        extracted = _statement("Northwind Bank", "4401", NORTHWIND_ROWS)
        extracted.statement_account_type = "checking"
        _import(conn, extracted, "northwind.pdf")
        imported_at = conn.execute("SELECT created_at FROM import_batches").fetchone()[0]
        again = _import(conn, extracted, "northwind.pdf", dry_run=True)
    assert again["already_imported"] is True
    assert again["imported_at"] == imported_at
    assert again["warnings"] == []


def test_old_statement_is_history_not_the_current_balance(db: Path) -> None:
    with connect(db) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending, source) "
            "VALUES ('acct-northwind-4401', 'Northwind Bank', 'Northwind Business Checking', 'checking', '4401', 'manual')"
        )
        # The ledger runs to November 2026 (no balance recorded yet, as on the `new` fixture).
        import_normalized_rows(
            conn,
            [{"Date": "2026-11-20", "Description": "RENT", "Amount": "-2100.00", "Account Type": "checking"}],
            "Northwind Bank",
            account_id="acct-northwind-4401",
        )
        extracted = _statement("Northwind Bank", "4401", NORTHWIND_ROWS)
        extracted.new_balance_cents = 712_500
        _import(conn, extracted, "northwind-2025-01.pdf")
        account = conn.execute(
            "SELECT balance_current_cents FROM accounts WHERE id = 'acct-northwind-4401'"
        ).fetchone()
        snapshot = conn.execute(
            "SELECT balance_current_cents FROM balance_snapshots "
            "WHERE account_id = 'acct-northwind-4401' AND snapshot_date = '2025-01-31'"
        ).fetchone()
        assert account["balance_current_cents"] is None
        assert snapshot["balance_current_cents"] == 712_500

        # A statement closing after everything the ledger knows is the current balance.
        newest = _statement(
            "Northwind Bank", "4401", [("2026-11-25", "CLIENT INVOICE", 100_000)], period_end="2026-11-30"
        )
        newest.new_balance_cents = 900_000
        _import(conn, newest, "northwind-2026-11.pdf")
        # ...and an older one imported afterwards leaves it alone.
        older = _statement("Northwind Bank", "4401", [], period_end="2026-10-31")
        older.new_balance_cents = 1
        _import(conn, older, "northwind-2026-10.pdf")
        account = conn.execute(
            "SELECT balance_current_cents FROM accounts WHERE id = 'acct-northwind-4401'"
        ).fetchone()
    assert account["balance_current_cents"] == 900_000


def _bofa_export(path: Path, rows: list[tuple[str, str, str, str]], *, opening: str) -> Path:
    lines = [
        "Description,,Summary Amt.",
        f'Beginning balance as of {rows[0][0]},,"{opening}"',
        "",
        "Date,Description,Amount,Running Bal.",
        f'{rows[0][0]},Beginning balance as of {rows[0][0]},,"{opening}"',
        *(f'{date},"{description}","{amount}","{balance}"' for date, description, amount, balance in rows),
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_bank_export_stating_its_balance_sets_the_checking_balance(db: Path, tmp_path: Path) -> None:
    october = _bofa_export(
        tmp_path / "bofa_stmt_2026_10.csv",
        [
            ("10/05/2026", "PAYROLL DIRECT DEP OCT", "2,000.00", "3,000.00"),
            ("10/12/2026", "UTILITY CO BILL", "-120.55", "2,879.45"),
            ("10/20/2026", "RENT PAYMENT ONLINE", "-725.00", "2,154.45"),
        ],
        opening="1,000.00",
    )
    september = _bofa_export(
        tmp_path / "bofa_stmt_2026_09.csv",
        [("09/15/2026", "PAYROLL DIRECT DEP SEP", "500.00", "1,000.00")],
        opening="500.00",
    )
    with connect(db) as conn:
        report = importers.import_csv(conn, october, "Bank of America")
        account = conn.execute("SELECT id, account_type, balance_current_cents FROM accounts").fetchone()
        assert report.reconcile_status == "matched"
        assert (account["account_type"], account["balance_current_cents"]) == ("checking", 215_445)

        # An older export is history at its date; the newer balance stays current.
        importers.import_csv(conn, september, "Bank of America")
        balance = conn.execute("SELECT balance_current_cents FROM accounts").fetchone()["balance_current_cents"]
        snapshots = conn.execute(
            "SELECT snapshot_date, balance_current_cents FROM balance_snapshots WHERE account_id = ? "
            "ORDER BY snapshot_date",
            (account["id"],),
        ).fetchall()
    assert balance == 215_445
    assert [tuple(row) for row in snapshots] == [("2026-09-15", 100_000), ("2026-10-20", 215_445)]


def test_csv_import_reads_rules_and_existing_rows_once_per_batch(db: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # 60,000 rows took ~282 s when every row re-read rules.yaml and rescanned its account.
    calls = {"rules": 0, "signatures": 0}
    load_rules, signatures = importers.load_rules, importers._existing_csv_signatures

    def counting_rules(*args, **kwargs):
        calls["rules"] += 1
        return load_rules(*args, **kwargs)

    def counting_signatures(*args, **kwargs):
        calls["signatures"] += 1
        return signatures(*args, **kwargs)

    monkeypatch.setattr(importers, "load_rules", counting_rules)
    monkeypatch.setattr(importers, "_existing_csv_signatures", counting_signatures)
    monkeypatch.setattr("finance_cli.categorizer.load_rules", counting_rules)
    rows = [
        {"Date": "2026-10-01", "Description": f"ROW {index}", "Amount": f"-{index}.00",
         "Card Ending": "7712", "Account Type": "credit_card"}
        for index in range(1, 201)
    ]
    with connect(db) as conn:
        report = import_normalized_rows(conn, rows, "Chase")
    assert report.inserted == 200
    assert calls == {"rules": 1, "signatures": 1}
