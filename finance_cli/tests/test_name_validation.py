from __future__ import annotations

import json
import logging
from pathlib import Path

import pytest

from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError
from finance_cli.importers import _record_institution, import_normalized_rows
from finance_cli.institution_names import canonicalize, is_known, user_registry_path
from finance_cli.importers.pdf import ExtractResult, import_extracted_statement


def _write_csv(path: Path, content: str) -> Path:
    path.write_text(content.strip() + "\n", encoding="utf-8")
    return path


def _insert_account(
    conn,
    *,
    account_id: str,
    institution_name: str,
    account_type: str = "credit_card",
    card_ending: str | None = None,
    plaid_account_id: str | None = None,
) -> None:
    conn.execute(
        """
        INSERT INTO accounts (
            id, plaid_account_id, institution_name, account_name, account_type, card_ending, is_active
        ) VALUES (?, ?, ?, ?, ?, ?, 1)
        """,
        (
            account_id,
            plaid_account_id,
            institution_name,
            f"{institution_name} {card_ending or ''}".strip(),
            account_type,
            card_ending,
        ),
    )


def _maple_statement(source: str, file_name: str, ending: str = "7781") -> tuple[ExtractResult, str]:
    return (
        ExtractResult(
            transactions=[
                {"date": "2026-10-03", "description": f"COFFEE {file_name}", "amount_cents": -450,
                 "source": source, "card_ending": ending},
            ],
            extracted_total_cents=-450,
            reconciled=False,
            warnings=[],
            statement_card_ending=ending,
            statement_account_type="checking",
        ),
        file_name,
    )


def _import_statement(conn, extracted: ExtractResult, file_name: str, **kwargs):
    return import_extracted_statement(
        conn, extracted=extracted, file_path=Path(file_name), bank_parser="ai:test",
        file_hash=f"hash-{file_name}", content_hash=f"content-{file_name}", **kwargs,
    )


@pytest.fixture()
def ledger(tmp_path: Path, monkeypatch) -> Path:
    """A ledger the CLI context points at, so its institution registry is the file beside it."""
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.delenv("FINANCE_CLI_INSTITUTION_NAMES_PATH", raising=False)
    return db_path


def test_unknown_institution_imports_and_is_recorded_beside_the_ledger(ledger: Path) -> None:
    rows = [
        {
            "Date": "2026-02-10",
            "Description": "Test",
            "Amount": "-12.50",
            "Card Ending": "1234",
            "Account Type": "credit_card",
            "Source": "Unknown Credit Union",
            "Is Payment": "false",
        }
    ]

    with connect(ledger) as conn:
        report = import_normalized_rows(conn, rows, "Unknown Credit Union")
        account = conn.execute("SELECT institution_name, account_name FROM accounts").fetchone()

    assert report.inserted == 1
    assert (account["institution_name"], account["account_name"]) == ("Unknown Credit Union", "Unknown Credit Union 1234")
    assert user_registry_path() == ledger.parent / "institution_names.json"
    assert is_known("unknown credit union")
    assert canonicalize("UNKNOWN CREDIT-UNION") == "Unknown Credit Union"


def test_unknown_institution_preview_records_nothing(ledger: Path) -> None:
    extracted, name = _maple_statement("Maple Community Bank", "maple_2026_10.pdf")

    with connect(ledger) as conn:
        report = _import_statement(conn, extracted, name, dry_run=True)

    assert report["account"]["institution"] == "Maple Community Bank"
    assert report["account"]["is_new"] is True
    assert not user_registry_path().exists()


def test_cli_import_of_an_unknown_institution_succeeds(ledger: Path, tmp_path: Path, capsys) -> None:
    csv_path = _write_csv(
        tmp_path / "maple.csv",
        """
        Date,Description,Amount,Card Ending,Source,Use Type,Category,Is Payment
        2026-02-10,UBER TRIP,-12.50,1234,Maple Community Bank,Business,Travel,false
        """,
    )

    code = main(["txn", "import", "--file", str(csv_path), "--source", "Maple Community Bank",
                 "--account-type", "checking"])
    payload = json.loads(capsys.readouterr().out)

    assert code == 0, payload
    assert payload["data"]["inserted"] == 1
    assert is_known("Maple Community Bank")


def test_spelling_variants_of_a_recorded_institution_reach_one_account(ledger: Path) -> None:
    """Case, spacing and punctuation variants share the recorded label, so institution + ending match."""
    with connect(ledger) as conn:
        first = _import_statement(conn, *_maple_statement("Maple Community Bank", "oct.pdf"))
        second = _import_statement(conn, *_maple_statement("MAPLE COMMUNITY  BANK", "nov.pdf"))
        third = _import_statement(conn, *_maple_statement("maple community-bank", "dec.pdf"))
        accounts = conn.execute("SELECT id, institution_name FROM accounts").fetchall()

    assert len(accounts) == 1
    assert accounts[0]["institution_name"] == "Maple Community Bank"
    assert first["account_id"] == second["account_id"] == third["account_id"] == accounts[0]["id"]


def test_another_ending_at_a_recorded_institution_is_another_account(ledger: Path) -> None:
    with connect(ledger) as conn:
        _import_statement(conn, *_maple_statement("Maple Community Bank", "oct.pdf", ending="7781"))
        _import_statement(conn, *_maple_statement("Maple Community Bank", "savings.pdf", ending="9902"))
        endings = sorted(row[0] for row in conn.execute("SELECT card_ending FROM accounts"))

    assert endings == ["7781", "9902"]


def test_two_matching_accounts_ask_instead_of_creating_a_third(ledger: Path) -> None:
    with connect(ledger) as conn:
        for account_id in ("maple_manual_a", "maple_manual_b"):
            _insert_account(conn, account_id=account_id, institution_name="Maple Community Bank",
                            account_type="checking", card_ending="7781")
        conn.commit()
        with pytest.raises(ValidationError) as excinfo:
            _import_statement(conn, *_maple_statement("maple community bank", "oct.pdf"))
        conn.rollback()
        account_count = conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0]

    assert excinfo.value.error_code == "ambiguous_account"
    assert {c["account_id"] for c in excinfo.value.context["candidates"]} == {"maple_manual_a", "maple_manual_b"}
    assert account_count == 2


def test_record_institution_skips_placeholder_and_empty_names(ledger: Path, caplog) -> None:
    parent_logger = logging.getLogger("finance_cli")
    parent_logger.propagate = True
    try:
        with caplog.at_level(logging.WARNING):
            _record_institution("AI:gpt-4o")
            _record_institution("AI")
            _record_institution("")
        warn_records = [
            r for r in caplog.records
            if "No real institution name derived" in r.message
        ]
        assert len(warn_records) == 3
    finally:
        parent_logger.propagate = False
    assert not user_registry_path().exists()


def test_record_institution_keeps_a_known_name(ledger: Path) -> None:
    _record_institution("Chase")

    assert not user_registry_path().exists()


def test_pdf_import_allows_synthetic_ai_source(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    pdf_path = tmp_path / "stmt.pdf"
    pdf_path.write_bytes(b"dummy")
    extracted = ExtractResult(
        transactions=[
            {"date": "2026-02-10", "description": "A", "amount_cents": -100, "source": "AI"},
        ],
        statement_total_cents=-100,
        extracted_total_cents=-100,
        reconciled=True,
        warnings=[],
        statement_account_type="credit_card",
    )

    with connect(db_path) as conn:
        result = import_extracted_statement(conn, extracted, pdf_path, "ai:claude")

    assert result["inserted"] == 1


def test_equivalent_institution_account_takes_the_import_without_an_extra_row(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    rows = [
        {
            "Date": "2026-02-10",
            "Description": "Flight",
            "Amount": "-88.40",
            "Card Ending": "8894",
            "Account Type": "credit_card",
            "Source": "Bank of America",
            "Is Payment": "false",
        }
    ]

    with connect(db_path) as conn:
        _insert_account(
            conn,
            account_id="plaid_merrill_8894",
            institution_name="Merrill",
            account_type="credit_card",
            card_ending="8894",
            plaid_account_id="plaid_plaid_merrill_8894",
        )
        import_normalized_rows(conn, rows, "Bank of America")
        landed = [row[0] for row in conn.execute("SELECT account_id FROM transactions")]
        accounts = [row[0] for row in conn.execute("SELECT id FROM accounts")]
        aliases = conn.execute("SELECT COUNT(*) FROM account_aliases").fetchone()[0]

    assert landed == ["plaid_merrill_8894"]
    assert accounts == ["plaid_merrill_8894"]
    assert aliases == 0


def test_equivalence_gap_logs_warning(tmp_path: Path, caplog) -> None:
    """An equivalent bank's provider account of another type is not joined; the new account is flagged."""
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    rows = [
        {
            "Date": "2026-02-10",
            "Description": "Flight",
            "Amount": "-88.40",
            "Card Ending": "8894",
            "Account Type": "credit_card",
            "Source": "Bank of America",
            "Is Payment": "false",
        }
    ]

    with connect(db_path) as conn:
        _insert_account(
            conn,
            account_id="plaid_merrill_8894",
            institution_name="Merrill",
            account_type="checking",
            card_ending="8894",
            plaid_account_id="plaid_plaid_merrill_8894",
        )
        logger = logging.getLogger("finance_cli.importers")
        logger.addHandler(caplog.handler)
        try:
            caplog.set_level(logging.WARNING)
            import_normalized_rows(conn, rows, "Bank of America")
        finally:
            logger.removeHandler(caplog.handler)

    assert "INSTITUTION_EQUIV_GAP" in caplog.text


def test_dedup_audit_names_reports_issues(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))

    with connect(db_path) as conn:
        _insert_account(
            conn,
            account_id="plaid_merrill_8894",
            institution_name="Merrill",
            account_type="credit_card",
            card_ending="8894",
            plaid_account_id="plaid_plaid_merrill_8894",
        )
        _insert_account(
            conn,
            account_id="hash_bofa_8894",
            institution_name="Bank of America",
            account_type="credit_card",
            card_ending="8894",
        )
        _insert_account(
            conn,
            account_id="plaid_chase_1234",
            institution_name="Chase",
            account_type="credit_card",
            card_ending="1234",
            plaid_account_id="plaid_plaid_chase_1234",
        )
        _insert_account(
            conn,
            account_id="hash_chase_bank",
            institution_name="Chase Bank",
            account_type="credit_card",
            card_ending="5678",
        )
        _insert_account(
            conn,
            account_id="hash_unknown",
            institution_name="Unknown Credit Union",
            account_type="checking",
        )
        conn.execute(
            """
            INSERT INTO plaid_items (id, plaid_item_id, institution_name, status)
            VALUES (?, ?, ?, 'active')
            """,
            ("item_unknown", "item_unknown", "Unknown Institution"),
        )
        conn.commit()

    code = main(["dedup", "audit-names"])
    payload = json.loads(capsys.readouterr().out)
    issue_types = {item["type"] for item in payload["data"]["issues"]}

    assert code == 0
    assert payload["status"] == "success"
    assert {"unmapped_name", "unmapped_plaid_item", "similar_unaliased", "equivalence_gap", "orphaned_account"} <= issue_types


def test_dedup_audit_names_clean_db(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))

    code = main(["dedup", "audit-names"])
    payload = json.loads(capsys.readouterr().out)

    assert code == 0
    assert payload["status"] == "success"
    assert payload["data"]["issues"] == []
    assert payload["summary"]["total_issues"] == 0
