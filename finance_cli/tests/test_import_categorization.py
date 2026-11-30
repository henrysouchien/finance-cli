"""An import categorizes with the rules and vendor memory only, and counts the rows they left uncategorized.

The AI categorizer spends the user's model budget and sends descriptions to a model, so it runs only when
asked (``cat auto-categorize --ai``), never inside an import, even on a ledger that configures one.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path

import pytest

from finance_cli.ai_categorizer import categorize_uncategorized
from finance_cli.db import connect, initialize_database
from finance_cli.importers import import_normalized_rows
from finance_cli.importers.pdf import ExtractResult, import_extracted_statement

RULES = """
ai_categorizer:
  provider: openai
  model: gpt-4o-mini
  batch_size: 50
  auto_remember: false
  available_categories:
    - Dining
    - Groceries
"""


def _category_id(conn, name: str) -> str:
    row = conn.execute("SELECT id FROM categories WHERE lower(name) = lower(?)", (name,)).fetchone()
    if row:
        return str(row["id"])
    category_id = uuid.uuid4().hex
    conn.execute("INSERT INTO categories (id, name, is_system) VALUES (?, ?, 0)", (category_id, name))
    return category_id


@pytest.fixture()
def ledger(tmp_path: Path) -> tuple[Path, Path]:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        _category_id(conn, "Dining")
        _category_id(conn, "Groceries")
        _category_id(conn, "Payments & Transfers")
        conn.commit()
    rules_path = tmp_path / "rules.yaml"
    rules_path.write_text(RULES, encoding="utf-8")
    return db_path, rules_path


@pytest.fixture()
def ai_calls(monkeypatch) -> list[list[dict]]:
    """Each AI request's transactions; every row is answered Dining."""
    calls: list[list[dict]] = []

    def fake_request(provider, *, system_prompt, user_prompt, **kwargs):
        transactions = json.loads(user_prompt.split("Transactions:\n", 1)[1])
        calls.append(transactions)
        answer = [{"id": txn["id"], "category": "Dining", "use_type": "Personal", "reasoning": "food"} for txn in transactions]
        return json.dumps(answer), {"input_tokens": 10, "output_tokens": 5}

    monkeypatch.setattr("finance_cli.ai_categorizer._send_ai_request", fake_request)
    return calls


def _row(description: str, amount: str, category: str = "", is_payment: str = "false") -> dict[str, str]:
    return {
        "Date": "2026-10-06",
        "Description": description,
        "Amount": amount,
        "Card Ending": "",
        "Account Type": "checking",
        "Source": "Kestrel Bank",
        "Category": category,
        "Is Payment": is_payment,
    }


ROWS = [
    _row("PANADERIA SOL", "-8.40", "Bakery Treats"),
    _row("MERCADO VERDE", "-30.00", "Groceries"),
    _row("CARD PAYMENT", "200.00", "", is_payment="true"),
]


def _landed(conn) -> dict[str, tuple[str | None, str | None]]:
    return {
        row["description"]: (row["name"], row["source_category"])
        for row in conn.execute(
            "SELECT t.description, c.name, t.source_category FROM transactions t "
            "LEFT JOIN categories c ON c.id = t.category_id"
        )
    }


def test_a_csv_import_counts_what_the_rules_left_and_calls_no_model(ledger, ai_calls) -> None:
    db_path, rules_path = ledger

    with connect(db_path) as conn:
        preview = import_normalized_rows(conn, ROWS, "Kestrel Bank", dry_run=True, rules_path=rules_path)
        report = import_normalized_rows(conn, ROWS, "Kestrel Bank", rules_path=rules_path)
        landed = _landed(conn)

    # The ledger names "Groceries", so that label maps; "Bakery Treats" it does not know, and stays the row's label.
    assert landed == {
        "PANADERIA SOL": (None, "Bakery Treats"),
        "MERCADO VERDE": ("Groceries", "Groceries"),
        "CARD PAYMENT": ("Payments & Transfers", None),
    }
    assert (preview.uncategorized, report.uncategorized) == (1, 1)
    assert report.as_dict()["uncategorized"] == 1
    assert ai_calls == []


def test_a_statement_import_counts_what_the_rules_left_and_calls_no_model(ledger, ai_calls, tmp_path: Path) -> None:
    db_path, rules_path = ledger
    extracted = ExtractResult(
        transactions=[
            {"date": "2026-10-03", "description": "CORNER BISTRO", "amount_cents": -2_450, "source": "Maple Bank",
             "card_ending": "7781"},
            {"date": "2026-10-04", "description": "PAYMENT THANK YOU", "amount_cents": 5_000, "source": "Maple Bank",
             "card_ending": "7781", "is_payment": True},
        ],
        extracted_total_cents=2_550,
        reconciled=False,
        warnings=[],
        statement_card_ending="7781",
        statement_account_type="checking",
    )

    with connect(db_path) as conn:
        kwargs = dict(extracted=extracted, file_path=tmp_path / "maple.pdf", bank_parser="ai:test",
                      file_hash="hash-maple", content_hash="content-maple", rules_path=rules_path)
        preview = import_extracted_statement(conn, dry_run=True, **kwargs)
        report = import_extracted_statement(conn, **kwargs)

    assert (preview["uncategorized"], report["inserted"], report["uncategorized"]) == (1, 2, 1)
    assert ai_calls == []


def test_the_asked_for_ai_pass_reads_the_bank_label_the_import_kept(ledger, ai_calls) -> None:
    db_path, rules_path = ledger

    with connect(db_path) as conn:
        import_normalized_rows(conn, ROWS, "Kestrel Bank", rules_path=rules_path)
        result = categorize_uncategorized(conn, rules_path=rules_path)
        landed = _landed(conn)

    assert result["categorized"] == 1
    assert landed["PANADERIA SOL"] == ("Dining", "Bakery Treats")
    assert [[(txn["description"], txn.get("source_category")) for txn in call] for call in ai_calls] == [
        [("PANADERIA SOL", "Bakery Treats")]
    ]
