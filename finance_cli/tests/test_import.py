from __future__ import annotations

import csv
import hashlib
import logging
import uuid
from pathlib import Path
from textwrap import dedent

import pytest

from finance_cli.categorizer import MatchResult, normalize_description
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError
from finance_cli.importers import (
    _account_id_for_source,
    _get_or_create_account,
    backfill_account_aliases,
    import_csv,
    import_income_csv,
    import_vendor_memory_csv,
    upsert_account_alias,
)
from finance_cli.institution_names import canonicalize as canonicalize_institution_name
from finance_cli.importers.pdf import ExtractResult, import_extracted_statement
from finance_cli.plaid_client import PlaidConfigStatus, fetch_liabilities
from finance_cli.user_rules import UserRules


def _setup_db(tmp_path: Path) -> Path:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    return db_path


def _write_csv(path: Path, content: str) -> Path:
    path.write_text(dedent(content).lstrip("\n"), encoding="utf-8")
    return path


def _write_dict_csv(path: Path, fieldnames: list[str], rows: list[dict[str, str]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({name: row.get(name, "") for name in fieldnames})
    return path


def _csv_row(
    *,
    date: str,
    description: str,
    amount: str,
    card_ending: str = "1234",
    source: str = "Test Source",
    account_type: str = "credit_card",
    use_type: str = "Personal",
    category: str = "Misc",
    is_payment: str = "false",
    transaction_id: str = "",
) -> dict[str, str]:
    return {
        "Date": date,
        "Description": description,
        "Amount": amount,
        "Card Ending": card_ending,
        "Source": source,
        "Account Type": account_type,
        "Use Type": use_type,
        "Category": category,
        "Is Payment": is_payment,
        "Transaction ID": transaction_id,
    }


_TXN_CSV_FIELDS = [
    "Date",
    "Description",
    "Amount",
    "Card Ending",
    "Source",
    "Account Type",
    "Use Type",
    "Category",
    "Is Payment",
    "Transaction ID",
]


def _csv_dedupe_key(
    *,
    cli_source: str,
    card_ending: str,
    date_value: str,
    description: str,
    amount_cents: int,
    external_ref: str | None = None,
    duplicate_ordinal: int = 1,
) -> str:
    source_feed = canonicalize_institution_name(cli_source)
    hash_account_id = _account_id_for_source(cli_source, card_ending)
    base_payload = [
        source_feed,
        hash_account_id,
        date_value,
        normalize_description(description),
        str(amount_cents),
        card_ending or "null",
        external_ref or "null",
    ]
    base_fingerprint = hashlib.sha256("|".join(base_payload).encode("utf-8")).hexdigest()
    return hashlib.sha256(f"{base_fingerprint}|{duplicate_ordinal}".encode("utf-8")).hexdigest()


def _income_rules(income_sources: dict[str, dict]) -> UserRules:
    return UserRules(
        keyword_rules=[],
        split_rules=[],
        category_overrides=[],
        category_aliases={},
        income_sources=income_sources,
        ai_categorizer={},
        raw={},
    )


def _same_source_income_rules() -> UserRules:
    return _income_rules(
        {
            "kartra": {
                "platform": "Kartra",
                "category": "Income: Business",
                "use_type": "Business",
                "csv_columns": {
                    "date": "Date",
                    "amount": "Revenue (USD)",
                    "description": "Product",
                },
            }
        }
    )


def _insert_account(
    conn,
    *,
    account_id: str,
    institution_name: str,
    account_type: str,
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


def _seed_category(conn, name: str) -> str:
    category_id = uuid.uuid4().hex
    conn.execute(
        "INSERT INTO categories (id, name, is_system) VALUES (?, ?, 0)",
        (category_id, name),
    )
    return category_id


def _insert_transaction(
    conn,
    *,
    txn_id: str,
    account_id: str | None,
    date: str,
    amount_cents: int,
    description: str,
    source: str = "csv_import",
    dedupe_key: str | None = None,
    is_active: int = 1,
    parent_transaction_id: str | None = None,
) -> None:
    columns = [
        "id",
        "account_id",
        "dedupe_key",
        "date",
        "description",
        "amount_cents",
        "source",
        "is_active",
    ]
    values: list[object] = [
        txn_id,
        account_id,
        dedupe_key or f"dedupe:{txn_id}",
        date,
        description,
        amount_cents,
        source,
        is_active,
    ]
    if parent_transaction_id is not None:
        columns.append("parent_transaction_id")
        values.append(parent_transaction_id)
    placeholders = ", ".join("?" for _ in values)
    conn.execute(
        f"""
        INSERT INTO transactions ({", ".join(columns)})
        VALUES ({placeholders})
        """,
        tuple(values),
    )


def _seed_plaid_liabilities_item(conn, *, plaid_item_id: str = "item_liab_test") -> None:
    conn.execute(
        """
        INSERT INTO plaid_items (
            id,
            plaid_item_id,
            institution_name,
            access_token_ref,
            status,
            consented_products,
            sync_cursor
        ) VALUES (?, ?, 'Test Bank', 'secret/ref', 'active', '["transactions","liabilities"]', NULL)
        """,
        (uuid.uuid4().hex, plaid_item_id),
    )
    conn.commit()


# -----------------------------------------------------------------------------
# Existing import_csv idempotency coverage
# -----------------------------------------------------------------------------


def test_import_idempotency(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "sample.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Use Type,Category,Is Payment
        2024-01-01,UBER TRIP,-12.50,1234,credit_card,Chase,Business,Travel,false
        2024-01-02,COFFEE SHOP,-5.00,1234,credit_card,Chase,Personal,Dining,false
        """,
    )

    with connect(db_path) as conn:
        first = import_csv(conn, csv_path, source_name="Chase Credit", dry_run=False)
        second = import_csv(conn, csv_path, source_name="Chase Credit", dry_run=False)

    assert first.inserted == 2
    assert first.skipped_duplicates == 0
    assert second.inserted == 0
    assert second.skipped_duplicates == 2


def test_same_fingerprint_duplicates_preserved(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "duplicate_rows.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Use Type,Category,Is Payment
        2024-03-01,COFFEE SHOP,-5.00,1234,credit_card,Chase,Personal,Dining,false
        2024-03-01,COFFEE SHOP,-5.00,1234,credit_card,Chase,Personal,Dining,false
        """,
    )

    with connect(db_path) as conn:
        first = import_csv(conn, csv_path, source_name="Chase Credit", dry_run=False)
        second = import_csv(conn, csv_path, source_name="Chase Credit", dry_run=False)
        count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

    assert first.inserted == 2
    assert first.skipped_duplicates == 0
    assert count == 2
    assert second.inserted == 0
    assert second.skipped_duplicates == 2


def test_import_csv_reads_a_chase_card_export_as_its_format_says(tmp_path: Path) -> None:
    """`txn import --source chase` on Chase's own card export reaches the Chase card format, which says the account
    is a credit card, as `ingest csv` and the web import do: no account-type question, real dates, the card's ending."""
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "Chase3131_Activity.CSV",
        """
        Transaction Date,Post Date,Description,Category,Type,Amount,Memo
        11/20/2026,11/21/2026,Synthetic Bistro,Food & Drink,Sale,-50.00,
        """,
    )

    with connect(db_path) as conn:
        report = import_csv(conn, csv_path, source_name="chase", dry_run=False)
        row = conn.execute(
            "SELECT t.date, a.account_type, a.card_ending FROM transactions t JOIN accounts a ON a.id = t.account_id"
        ).fetchone()

    assert report.inserted == 1
    assert (row["date"], row["account_type"], row["card_ending"]) == ("2026-11-20", "credit_card", "3131")


# -----------------------------------------------------------------------------
# import_vendor_memory_csv
# -----------------------------------------------------------------------------


def test_vendor_memory_insert_and_normalization(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "vendor_memory.csv",
        """
        Description,Use Type,Category,Canonical Name
          UBER   TRIP  ,business,Travel,Uber
        NETFLIX,,Entertainment,Netflix
        """,
    )

    with connect(db_path) as conn:
        report = import_vendor_memory_csv(conn, csv_path)
        rows = conn.execute(
            """
            SELECT description_pattern, use_type, match_count
            FROM vendor_memory
            ORDER BY description_pattern
            """
        ).fetchall()

    assert report == {"inserted": 2, "updated": 0, "errors": 0}
    assert [row["description_pattern"] for row in rows] == [
        normalize_description("NETFLIX"),
        normalize_description("  UBER   TRIP  "),
    ]
    assert [row["use_type"] for row in rows] == ["Any", "Any"]
    assert [row["match_count"] for row in rows] == [0, 0]


def test_vendor_memory_update_existing_row(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "vendor_memory_update.csv",
        """
        Description,Use Type,Category,Canonical Name
        UBER TRIP,any,Travel,Uber Technologies
        """,
    )

    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO vendor_memory (
                id,
                description_pattern,
                canonical_name,
                category_id,
                use_type,
                confidence,
                priority,
                is_enabled,
                is_confirmed,
                match_count
            ) VALUES ('vm_rule_1', ?, 'Old Name', NULL, 'Any', 0.5, 0, 1, 1, 7)
            """,
            (normalize_description("Uber Trip"),),
        )

        report = import_vendor_memory_csv(conn, csv_path)
        count = conn.execute("SELECT COUNT(*) AS n FROM vendor_memory").fetchone()["n"]
        row = conn.execute(
            """
            SELECT vm.canonical_name, vm.match_count, c.name AS category_name
            FROM vendor_memory vm
            LEFT JOIN categories c ON c.id = vm.category_id
            WHERE vm.id = 'vm_rule_1'
            """
        ).fetchone()

    assert report == {"inserted": 0, "updated": 1, "errors": 0}
    assert count == 1
    assert row["canonical_name"] == "Uber Technologies"
    assert row["category_name"] == "Travel"
    assert row["match_count"] == 7


def test_vendor_memory_dry_run_no_commit(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "vendor_memory_dry_run.csv",
        """
        Description,Use Type,Category,Canonical Name
        UBER TRIP,Any,,Updated Canonical
        COFFEE SHOP,Personal,,Coffee Shop
        """,
    )

    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO vendor_memory (
                id,
                description_pattern,
                canonical_name,
                use_type,
                confidence,
                priority,
                is_enabled,
                is_confirmed,
                match_count
            ) VALUES ('vm_rule_1', ?, 'Original Canonical', 'Any', 1.0, 0, 1, 1, 0)
            """,
            (normalize_description("UBER TRIP"),),
        )
        conn.commit()

        report = import_vendor_memory_csv(conn, csv_path, dry_run=True)
        count = conn.execute("SELECT COUNT(*) AS n FROM vendor_memory").fetchone()["n"]
        canonical = conn.execute(
            "SELECT canonical_name FROM vendor_memory WHERE id = 'vm_rule_1'"
        ).fetchone()["canonical_name"]

    assert report == {"inserted": 1, "updated": 1, "errors": 0}
    assert count == 1
    assert canonical == "Original Canonical"


def test_vendor_memory_skip_blank_pattern(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "vendor_memory_blank.csv",
        """
        Description,Use Type,Category,Canonical Name
          ,Business,Travel,Ignored
        """,
    )

    with connect(db_path) as conn:
        report = import_vendor_memory_csv(conn, csv_path)
        count = conn.execute("SELECT COUNT(*) AS n FROM vendor_memory").fetchone()["n"]

    assert report == {"inserted": 0, "updated": 0, "errors": 0}
    assert count == 0


# -----------------------------------------------------------------------------
# import_income_csv validation and dry-run rollback behavior
# -----------------------------------------------------------------------------


def test_import_income_csv_dry_run_rolls_back(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "income.csv",
        """
        Date,Revenue (USD),Product
        2026-01-01,100.00,Course A
        2026-01-02,25.50,Course B
        """,
    )
    rules = _income_rules(
        {
            "kartra": {
                "platform": "Kartra",
                "category": "Income: Business",
                "use_type": "Business",
                "csv_columns": {
                    "date": "Date",
                    "amount": "Revenue (USD)",
                    "description": "Product",
                },
            }
        }
    )

    with connect(db_path) as conn:
        report = import_income_csv(conn, csv_path, source_name="kartra", rules=rules, dry_run=True)
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        account_count = conn.execute("SELECT COUNT(*) AS n FROM accounts").fetchone()["n"]
        category_count = conn.execute("SELECT COUNT(*) AS n FROM categories").fetchone()["n"]
        batch_count = conn.execute("SELECT COUNT(*) AS n FROM import_batches").fetchone()["n"]

    assert report.inserted == 2
    assert report.skipped_duplicates == 0
    assert report.errors == 0
    assert txn_count == 0
    assert account_count == 0
    assert category_count == 0
    assert batch_count == 0


def test_import_income_csv_missing_source_config_raises(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "income_missing_source.csv",
        """
        Date,Amount
        2026-01-01,100.00
        """,
    )
    rules = _income_rules({})

    with connect(db_path) as conn:
        with pytest.raises(ValueError, match="not configured"):
            import_income_csv(conn, csv_path, source_name="kartra", rules=rules)


def test_import_income_csv_invalid_csv_columns_raises(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "income_invalid_columns.csv",
        """
        Date,Amount
        2026-01-01,100.00
        """,
    )
    rules = _income_rules(
        {
            "kartra": {
                "csv_columns": "not-a-mapping",
            }
        }
    )

    with connect(db_path) as conn:
        with pytest.raises(ValueError, match="csv_columns must be a mapping"):
            import_income_csv(conn, csv_path, source_name="kartra", rules=rules)


def test_import_income_csv_missing_date_or_amount_mapping_raises(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "income_missing_required_columns.csv",
        """
        Date,Amount
        2026-01-01,100.00
        """,
    )
    rules = _income_rules(
        {
            "kartra": {
                "csv_columns": {
                    "date": "Date",
                },
            }
        }
    )

    with connect(db_path) as conn:
        with pytest.raises(ValueError, match="must define date and amount"):
            import_income_csv(conn, csv_path, source_name="kartra", rules=rules)


# -----------------------------------------------------------------------------
# Same-source CSV dedup guard
# -----------------------------------------------------------------------------


class TestSameSourceCsvDedup:
    @staticmethod
    def _kartra_rules() -> UserRules:
        return _income_rules(
            {
                "kartra": {
                    "platform": "Kartra",
                    "category": "Income: Business",
                    "use_type": "Business",
                    "csv_columns": {
                        "date": "Date",
                        "amount": "Revenue (USD)",
                        "description": "Product",
                    },
                }
            }
        )

    def test_overlapping_csv_dedup(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        csv_a = _write_dict_csv(
            tmp_path / "overlap_a.csv",
            _TXN_CSV_FIELDS,
            [
                _csv_row(date="2026-01-01", description="ALPHA", amount="-10.00"),
                _csv_row(date="2026-01-02", description="BETA", amount="-20.00"),
                _csv_row(date="2026-01-03", description="GAMMA", amount="-30.00"),
            ],
        )
        csv_b = _write_dict_csv(
            tmp_path / "overlap_b.csv",
            _TXN_CSV_FIELDS,
            [
                _csv_row(date="2026-01-02", description="BETA", amount="-20.00"),
                _csv_row(date="2026-01-03", description="GAMMA", amount="-30.00"),
                _csv_row(date="2026-01-04", description="DELTA", amount="-40.00"),
            ],
        )

        with connect(db_path) as conn:
            first = import_csv(conn, csv_a, source_name="Test Source")
            second = import_csv(conn, csv_b, source_name="Test Source")
            count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

        assert first.inserted == 3
        assert first.skipped_duplicates == 0
        assert second.inserted == 1
        assert second.skipped_duplicates == 2
        assert count == 4

    def test_overlapping_csv_same_day_multiples(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        rows_a = [
            _csv_row(date="2026-01-05", description="MTA*NYCT PAYGO", amount="-2.90")
            for _ in range(3)
        ]
        rows_b = [
            _csv_row(date="2026-01-05", description="MTA*NYCT PAYGO", amount="-2.90")
            for _ in range(5)
        ]
        csv_a = _write_dict_csv(tmp_path / "mta_a.csv", _TXN_CSV_FIELDS, rows_a)
        csv_b = _write_dict_csv(tmp_path / "mta_b.csv", _TXN_CSV_FIELDS, rows_b)

        with connect(db_path) as conn:
            first = import_csv(conn, csv_a, source_name="Test Source")
            second = import_csv(conn, csv_b, source_name="Test Source")
            count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

        assert first.inserted == 3
        assert second.inserted == 2
        assert second.skipped_duplicates == 3
        assert count == 5

    def test_overlapping_csv_exact_subset(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        rows = [
            _csv_row(date="2026-01-01", description="ONE", amount="-10.00"),
            _csv_row(date="2026-01-02", description="TWO", amount="-20.00"),
            _csv_row(date="2026-01-03", description="THREE", amount="-30.00"),
        ]
        csv_a = _write_dict_csv(tmp_path / "subset_a.csv", _TXN_CSV_FIELDS, rows)
        csv_b = _write_dict_csv(tmp_path / "subset_b.csv", _TXN_CSV_FIELDS, rows)

        with connect(db_path) as conn:
            first = import_csv(conn, csv_a, source_name="Test Source")
            second = import_csv(conn, csv_b, source_name="Test Source")

        assert first.inserted == 3
        assert second.inserted == 0
        assert second.skipped_duplicates == 3

    def test_overlapping_csv_no_overlap(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        csv_a = _write_dict_csv(
            tmp_path / "no_overlap_a.csv",
            _TXN_CSV_FIELDS,
            [
                _csv_row(date="2026-01-01", description="A", amount="-10.00"),
                _csv_row(date="2026-01-02", description="B", amount="-20.00"),
            ],
        )
        csv_b = _write_dict_csv(
            tmp_path / "no_overlap_b.csv",
            _TXN_CSV_FIELDS,
            [
                _csv_row(date="2026-01-03", description="C", amount="-30.00"),
                _csv_row(date="2026-01-04", description="D", amount="-40.00"),
            ],
        )

        with connect(db_path) as conn:
            first = import_csv(conn, csv_a, source_name="Test Source")
            second = import_csv(conn, csv_b, source_name="Test Source")
            count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

        assert first.inserted == 2
        assert second.inserted == 2
        assert second.skipped_duplicates == 0
        assert count == 4

    def test_overlapping_csv_same_amount_different_desc(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        csv_a = _write_dict_csv(
            tmp_path / "same_amount_a.csv",
            _TXN_CSV_FIELDS,
            [_csv_row(date="2026-01-10", description="COFFEE SHOP", amount="-5.00")],
        )
        csv_b = _write_dict_csv(
            tmp_path / "same_amount_b.csv",
            _TXN_CSV_FIELDS,
            [_csv_row(date="2026-01-10", description="BAGEL SHOP", amount="-5.00")],
        )

        with connect(db_path) as conn:
            first = import_csv(conn, csv_a, source_name="Test Source")
            second = import_csv(conn, csv_b, source_name="Test Source")
            count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

        assert first.inserted == 1
        assert second.inserted == 1
        assert second.skipped_duplicates == 0
        assert count == 2

    def test_overlapping_csv_with_external_ref(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        csv_a = _write_dict_csv(
            tmp_path / "external_ref_a.csv",
            _TXN_CSV_FIELDS,
            [_csv_row(date="2026-01-11", description="DELTA", amount="-88.40")],
        )
        csv_b = _write_dict_csv(
            tmp_path / "external_ref_b.csv",
            _TXN_CSV_FIELDS,
            [_csv_row(date="2026-01-11", description="DELTA", amount="-88.40", transaction_id="AAA")],
        )

        with connect(db_path) as conn:
            first = import_csv(conn, csv_a, source_name="Test Source")
            second = import_csv(conn, csv_b, source_name="Test Source")
            count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

        assert first.inserted == 1
        assert second.inserted == 0
        assert second.skipped_duplicates == 1
        assert count == 1

    def test_overlapping_csv_within_batch_multiples(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        csv_path = _write_dict_csv(
            tmp_path / "within_batch.csv",
            _TXN_CSV_FIELDS,
            [
                _csv_row(date="2026-01-12", description="MTA*NYCT PAYGO", amount="-2.90"),
                _csv_row(date="2026-01-12", description="MTA*NYCT PAYGO", amount="-2.90"),
                _csv_row(date="2026-01-12", description="MTA*NYCT PAYGO", amount="-2.90"),
            ],
        )

        with connect(db_path) as conn:
            report = import_csv(conn, csv_path, source_name="Test Source")
            count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

        assert report.inserted == 3
        assert report.skipped_duplicates == 0
        assert count == 3

    def test_overlapping_csv_dry_run_truthful(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        csv_a = _write_dict_csv(
            tmp_path / "dry_run_alias_a.csv",
            _TXN_CSV_FIELDS,
            [_csv_row(date="2026-01-13", description="SPOTIFY", amount="-11.99", source="Chase", account_type="credit_card")],
        )
        csv_b = _write_dict_csv(
            tmp_path / "dry_run_alias_b.csv",
            _TXN_CSV_FIELDS,
            [_csv_row(date="2026-01-13", description="SPOTIFY", amount="-11.99", source="Chase", account_type="credit_card")],
        )
        hash_account_id = _account_id_for_source("Chase", "1234")

        with connect(db_path) as conn:
            _insert_account(
                conn,
                account_id="plaid_chase_1234",
                plaid_account_id="plaid_ext_chase_1234",
                institution_name="Chase",
                account_type="credit_card",
                card_ending="1234",
            )
            conn.commit()

            first = import_csv(conn, csv_a, source_name="Chase")
            landed = conn.execute("SELECT account_id FROM transactions").fetchone()["account_id"]
            hash_row = conn.execute("SELECT 1 FROM accounts WHERE id = ?", (hash_account_id,)).fetchone()
            dry_run = import_csv(conn, csv_b, source_name="Chase", dry_run=True)
            count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

        assert first.inserted == 1
        assert landed == "plaid_chase_1234"
        assert hash_row is None
        assert dry_run.inserted == 0
        assert dry_run.skipped_duplicates == 1
        assert count == 1

    def test_overlapping_csv_alias_resolved(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        csv_a = _write_dict_csv(
            tmp_path / "alias_commit_a.csv",
            _TXN_CSV_FIELDS,
            [_csv_row(date="2026-01-14", description="SPOTIFY", amount="-11.99", source="Chase", account_type="credit_card")],
        )
        csv_b = _write_dict_csv(
            tmp_path / "alias_commit_b.csv",
            _TXN_CSV_FIELDS,
            [_csv_row(date="2026-01-14", description="SPOTIFY", amount="-11.99", source="Chase", account_type="credit_card")],
        )
        hash_account_id = _account_id_for_source("Chase", "1234")

        with connect(db_path) as conn:
            first = import_csv(conn, csv_a, source_name="Chase")
            _insert_account(
                conn,
                account_id="plaid_chase_1234",
                plaid_account_id="plaid_ext_chase_1234",
                institution_name="Chase",
                account_type="credit_card",
                card_ending="1234",
            )
            upsert_account_alias(conn, hash_account_id=hash_account_id, canonical_id="plaid_chase_1234")
            conn.commit()

            second = import_csv(conn, csv_b, source_name="Chase")
            row = conn.execute(
                "SELECT account_id FROM transactions WHERE description = 'SPOTIFY'"
            ).fetchone()
            count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

        assert first.inserted == 1
        assert second.inserted == 0
        assert second.skipped_duplicates == 1
        assert row["account_id"] == "plaid_chase_1234"
        assert count == 1

    def test_overlapping_income_csv_dedup(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        rules = self._kartra_rules()
        csv_a = _write_dict_csv(
            tmp_path / "income_overlap_a.csv",
            ["Date", "Revenue (USD)", "Product"],
            [
                {"Date": "2026-01-01", "Revenue (USD)": "100.00", "Product": "Course A"},
                {"Date": "2026-01-02", "Revenue (USD)": "25.00", "Product": "Course B"},
            ],
        )
        csv_b = _write_dict_csv(
            tmp_path / "income_overlap_b.csv",
            ["Date", "Revenue (USD)", "Product"],
            [
                {"Date": "2026-01-02", "Revenue (USD)": "25.00", "Product": "Course B"},
                {"Date": "2026-01-03", "Revenue (USD)": "50.00", "Product": "Course C"},
            ],
        )

        with connect(db_path) as conn:
            first = import_income_csv(conn, csv_a, source_name="kartra", rules=rules, dry_run=False)
            second = import_income_csv(conn, csv_b, source_name="kartra", rules=rules, dry_run=False)
            count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

        assert first.inserted == 2
        assert second.inserted == 1
        assert second.skipped_duplicates == 1
        assert count == 3

    def test_overlapping_csv_legacy_date_format(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        csv_path = _write_dict_csv(
            tmp_path / "legacy_date.csv",
            _TXN_CSV_FIELDS,
            [_csv_row(date="2026-01-05", description="LEGACY DATE DUP", amount="-12.50")],
        )
        account_id = _account_id_for_source("Test Source", "1234")

        with connect(db_path) as conn:
            _insert_account(
                conn,
                account_id=account_id,
                institution_name="Test Source",
                account_type="credit_card",
                card_ending="1234",
            )
            _insert_transaction(
                conn,
                txn_id="legacy_txn",
                account_id=account_id,
                date="01/05/2026",
                amount_cents=-1250,
                description="LEGACY DATE DUP",
                dedupe_key="legacy-dedupe",
            )
            conn.commit()

            report = import_csv(conn, csv_path, source_name="Test Source")
            count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

        assert report.inserted == 0
        assert report.skipped_duplicates == 1
        assert count == 1

    def test_overlapping_income_csv_dry_run(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        rules = self._kartra_rules()
        csv_a = _write_dict_csv(
            tmp_path / "income_dry_a.csv",
            ["Date", "Revenue (USD)", "Product"],
            [{"Date": "2026-01-01", "Revenue (USD)": "100.00", "Product": "Course A"}],
        )
        csv_b = _write_dict_csv(
            tmp_path / "income_dry_b.csv",
            ["Date", "Revenue (USD)", "Product"],
            [{"Date": "2026-01-01", "Revenue (USD)": "100.00", "Product": "Course A"}],
        )
        platform_hash_id = _account_id_for_source("Kartra", "")

        with connect(db_path) as conn:
            first = import_income_csv(conn, csv_a, source_name="kartra", rules=rules, dry_run=False)
            _insert_account(
                conn,
                account_id="plaid_kartra",
                plaid_account_id="plaid_ext_kartra",
                institution_name="Kartra",
                account_type="checking",
            )
            upsert_account_alias(conn, hash_account_id=platform_hash_id, canonical_id="plaid_kartra")
            conn.commit()

            dry_run = import_income_csv(conn, csv_b, source_name="kartra", rules=rules, dry_run=True)
            count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
            row = conn.execute("SELECT account_id FROM transactions").fetchone()

        assert first.inserted == 1
        assert dry_run.inserted == 0
        assert dry_run.skipped_duplicates == 1
        assert count == 1
        assert row["account_id"] == "plaid_kartra"

    def test_overlapping_csv_dedupe_key_precheck(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        csv_a = _write_dict_csv(
            tmp_path / "precheck_a.csv",
            _TXN_CSV_FIELDS,
            [_csv_row(date="2026-01-20", description="DELTA", amount="-88.40")],
        )
        csv_b = _write_dict_csv(
            tmp_path / "precheck_b.csv",
            _TXN_CSV_FIELDS,
            [
                _csv_row(date="2026-01-20", description="DELTA", amount="-88.40"),
                _csv_row(date="2026-01-20", description="DELTA", amount="-88.40", transaction_id="AAA"),
            ],
        )

        with connect(db_path) as conn:
            first = import_csv(conn, csv_a, source_name="Test Source")
            second = import_csv(conn, csv_b, source_name="Test Source")
            count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

        assert first.inserted == 1
        assert second.inserted == 1
        assert second.skipped_duplicates == 1
        assert count == 2

    def test_overlapping_csv_dedupe_key_inactive_match(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        csv_path = _write_dict_csv(
            tmp_path / "inactive_match.csv",
            _TXN_CSV_FIELDS,
            [
                _csv_row(date="2026-01-30", description="MATCH TEST", amount="-50.00"),
                _csv_row(date="2026-01-30", description="MATCH TEST", amount="-50.00", transaction_id="BBB"),
            ],
        )
        account_id = _account_id_for_source("Test Source", "1234")

        with connect(db_path) as conn:
            _insert_account(
                conn,
                account_id=account_id,
                institution_name="Test Source",
                account_type="credit_card",
                card_ending="1234",
            )
            _insert_transaction(
                conn,
                txn_id="inactive_exact",
                account_id=account_id,
                date="2026-01-30",
                amount_cents=-5000,
                description="MATCH TEST",
                dedupe_key=_csv_dedupe_key(
                    cli_source="Test Source",
                    card_ending="1234",
                    date_value="2026-01-30",
                    description="MATCH TEST",
                    amount_cents=-5000,
                ),
                is_active=0,
            )
            _insert_transaction(
                conn,
                txn_id="active_existing",
                account_id=account_id,
                date="2026-01-30",
                amount_cents=-5000,
                description="MATCH TEST",
                dedupe_key=_csv_dedupe_key(
                    cli_source="Test Source",
                    card_ending="1234",
                    date_value="2026-01-30",
                    description="MATCH TEST",
                    amount_cents=-5000,
                    external_ref="AAA",
                ),
            )
            conn.commit()

            report = import_csv(conn, csv_path, source_name="Test Source")
            total = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
            active = conn.execute("SELECT COUNT(*) AS n FROM transactions WHERE is_active = 1").fetchone()["n"]

        assert report.inserted == 0
        assert report.skipped_duplicates == 2
        assert total == 2
        assert active == 1

    def test_overlapping_csv_dedupe_key_split_child_match(self, tmp_path: Path) -> None:
        db_path = _setup_db(tmp_path)
        csv_path = _write_dict_csv(
            tmp_path / "split_child_match.csv",
            _TXN_CSV_FIELDS,
            [
                _csv_row(date="2026-01-31", description="MATCH TEST", amount="-50.00"),
                _csv_row(date="2026-01-31", description="MATCH TEST", amount="-50.00", transaction_id="BBB"),
            ],
        )
        account_id = _account_id_for_source("Test Source", "1234")

        with connect(db_path) as conn:
            _insert_account(
                conn,
                account_id=account_id,
                institution_name="Test Source",
                account_type="credit_card",
                card_ending="1234",
            )
            _insert_transaction(
                conn,
                txn_id="parent_txn",
                account_id=account_id,
                date="2026-01-31",
                amount_cents=-10000,
                description="PARENT",
            )
            _insert_transaction(
                conn,
                txn_id="split_child",
                account_id=account_id,
                date="2026-01-31",
                amount_cents=-5000,
                description="MATCH TEST",
                dedupe_key=_csv_dedupe_key(
                    cli_source="Test Source",
                    card_ending="1234",
                    date_value="2026-01-31",
                    description="MATCH TEST",
                    amount_cents=-5000,
                ),
                parent_transaction_id="parent_txn",
            )
            _insert_transaction(
                conn,
                txn_id="active_parentless",
                account_id=account_id,
                date="2026-01-31",
                amount_cents=-5000,
                description="MATCH TEST",
                dedupe_key=_csv_dedupe_key(
                    cli_source="Test Source",
                    card_ending="1234",
                    date_value="2026-01-31",
                    description="MATCH TEST",
                    amount_cents=-5000,
                    external_ref="AAA",
                ),
            )
            conn.commit()

            report = import_csv(conn, csv_path, source_name="Test Source")
            matching_rows = conn.execute(
                "SELECT COUNT(*) AS n FROM transactions WHERE amount_cents = -5000"
            ).fetchone()["n"]

        assert report.inserted == 0
        assert report.skipped_duplicates == 2
        assert matching_rows == 2


# -----------------------------------------------------------------------------
# Core row parsing and tolerance in import_csv/_import_row_iter
# -----------------------------------------------------------------------------


def test_import_csv_parses_truthy_is_payment(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "truthy_is_payment.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Is Payment
        2026-01-01,Payment One,-10.00,1111,checking,Test Source,true
        2026-01-02,Payment Two,-20.00,1111,checking,Test Source,1
        2026-01-03,Payment Three,-30.00,1111,checking,Test Source,Yes
        """,
    )

    with connect(db_path) as conn:
        report = import_csv(conn, csv_path, source_name="Test Source")
        flags = conn.execute(
            "SELECT is_payment FROM transactions ORDER BY date ASC"
        ).fetchall()

    assert report.inserted == 3
    assert report.errors == 0
    assert [row["is_payment"] for row in flags] == [1, 1, 1]


def test_import_csv_parses_parentheses_and_currency_amounts(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "currency_amount.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Is Payment
        2026-01-01,Large Purchase,"($1,234.56)",1111,credit_card,Test Source,false
        """,
    )

    with connect(db_path) as conn:
        report = import_csv(conn, csv_path, source_name="Test Source")
        row = conn.execute(
            "SELECT amount_cents FROM transactions WHERE description = 'Large Purchase'"
        ).fetchone()

    assert report.inserted == 1
    assert row["amount_cents"] == -123456


def test_import_csv_bad_amount_increments_errors(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "bad_amount.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Is Payment
        2026-01-01,Bad Row,not-a-number,1111,checking,Test Source,false
        2026-01-02,Good Row,-5.00,1111,checking,Test Source,false
        """,
    )

    with connect(db_path) as conn:
        report = import_csv(conn, csv_path, source_name="Test Source")
        count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        kept = conn.execute(
            "SELECT description, amount_cents FROM transactions"
        ).fetchone()

    assert report.inserted == 1
    assert report.errors == 1
    assert count == 1
    assert kept["description"] == "Good Row"
    assert kept["amount_cents"] == -500


def test_import_csv_missing_row_source_falls_back(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "missing_source_column.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Is Payment
        2026-01-01,Fallback Source Row,-12.00,0001,checking,false
        """,
    )
    expected_account_id = _account_id_for_source("Fallback Source", "0001")

    with connect(db_path) as conn:
        report = import_csv(conn, csv_path, source_name="Fallback Source")
        txn = conn.execute(
            "SELECT account_id, source FROM transactions WHERE description = 'Fallback Source Row'"
        ).fetchone()
        account = conn.execute(
            "SELECT id FROM accounts WHERE id = ?",
            (expected_account_id,),
        ).fetchone()

    assert report.inserted == 1
    assert txn["account_id"] == expected_account_id
    assert txn["source"] == "csv_import"
    assert account is not None


def test_import_csv_uses_pipeline_and_preserves_source_category(tmp_path: Path, monkeypatch) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "pipeline.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Use Type,Category,Is Payment
        2026-01-01,ACME PAYROLL,-100.00,0001,checking,Test Source,Personal,Bank Label,false
        """,
    )

    with connect(db_path) as conn:
        income_id = _seed_category(conn, "Income: Salary")
        rule_id = uuid.uuid4().hex
        conn.execute(
            """
            INSERT INTO vendor_memory (
                id, description_pattern, category_id, use_type, confidence, priority, is_enabled, is_confirmed, match_count
            ) VALUES (?, 'acme payroll', ?, 'Any', 1.0, 0, 1, 1, 0)
            """,
            (rule_id, income_id),
        )
        conn.commit()

    calls: list[tuple[str, str | None, str | None, bool]] = []

    def _fake_match(conn, description, use_type, source_category=None, is_payment=False, rules=None):
        calls.append((description, use_type, source_category, bool(is_payment)))
        return MatchResult(
            category_id=income_id,
            category_source="vendor_memory",
            category_confidence=1.0,
            category_rule_id=rule_id,
            matched_rule_id=rule_id,
        )

    monkeypatch.setattr("finance_cli.importers.match_transaction", _fake_match)

    with connect(db_path) as conn:
        report = import_csv(conn, csv_path, source_name="Test Source", dry_run=False)
        row = conn.execute(
            """
            SELECT source_category, category_id, category_source, category_confidence, category_rule_id
              FROM transactions
             WHERE description = 'ACME PAYROLL'
            """
        ).fetchone()

    assert report.inserted == 1
    assert calls == [("ACME PAYROLL", "Personal", "Bank Label", False)]
    assert row["source_category"] == "Bank Label"
    assert row["category_id"] == income_id
    assert row["category_source"] == "vendor_memory"
    assert row["category_confidence"] == 1.0
    assert row["category_rule_id"] == rule_id


def test_import_csv_pipeline_propagates_payment_flag_from_match_result(tmp_path: Path, monkeypatch) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "payment_flag.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Use Type,Category,Is Payment
        2026-01-01,BANK OF AMERICA CREDIT CARD BILL PAYMENT,-100.00,0001,checking,Test Source,Personal,Bank Label,false
        """,
    )

    with connect(db_path) as conn:
        payments_id = _seed_category(conn, "Payments & Transfers")
        conn.commit()

    def _fake_match(conn, description, use_type, source_category=None, is_payment=False, rules=None):
        return MatchResult(
            category_id=payments_id,
            category_source="keyword_rule",
            category_confidence=0.9,
            category_rule_id=None,
            matched_rule_id=None,
            is_payment=True,
        )

    monkeypatch.setattr("finance_cli.importers.match_transaction", _fake_match)

    with connect(db_path) as conn:
        report = import_csv(conn, csv_path, source_name="Test Source", dry_run=False)
        row = conn.execute(
            """
            SELECT category_id, category_source, is_payment
              FROM transactions
             WHERE description = 'BANK OF AMERICA CREDIT CARD BILL PAYMENT'
            """
        ).fetchone()

    assert report.inserted == 1
    assert row["category_id"] == payments_id
    assert row["category_source"] == "keyword_rule"
    assert row["is_payment"] == 1


def test_import_csv_dry_run_previews_categories_without_writing(tmp_path: Path, monkeypatch) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "dryrun_preview_match.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Use Type,Category,Is Payment
        2026-01-01,PREVIEW MATCH CALL,-5.00,0001,checking,Test Source,Personal,Bank Label,false
        """,
    )

    with connect(db_path) as conn:
        dining_id = _seed_category(conn, "Dining")
        conn.commit()

    calls: list[str] = []

    def _fake_match(conn, description, use_type, source_category=None, is_payment=False, rules=None):
        calls.append(description)
        return MatchResult(
            category_id=dining_id,
            category_source="keyword_rule",
            category_confidence=0.9,
            category_rule_id=None,
            matched_rule_id=None,
        )

    monkeypatch.setattr("finance_cli.importers.match_transaction", _fake_match)

    with connect(db_path) as conn:
        report = import_csv(conn, csv_path, source_name="Test Source", dry_run=True)
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

    # The (read-only) categorizer runs so the preview shows the category the import will assign;
    # nothing is written.
    assert calls == ["PREVIEW MATCH CALL"]
    assert report.inserted == 1
    assert report.errors == 0
    assert [(row["description"], row["category"], row["status"]) for row in report.preview_rows] == [
        ("PREVIEW MATCH CALL", "Dining", "new")
    ]
    assert txn_count == 0


def test_import_csv_redacts_description_when_match_transaction_fails(
    tmp_path: Path,
    monkeypatch,
    caplog,
) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "redacted_match_failure.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Use Type,Category,Is Payment
        2026-01-01,VERY PRIVATE MERCHANT,-5.00,0001,checking,Private Import,Personal,Bank Label,false
        """,
    )

    def _boom(*_args, **_kwargs):
        raise RuntimeError("categorizer boom")

    monkeypatch.setattr("finance_cli.importers.match_transaction", _boom)
    logger = logging.getLogger("finance_cli.importers")
    original_level = logger.level
    original_propagate = logger.propagate
    logger.addHandler(caplog.handler)
    logger.setLevel(logging.WARNING)
    logger.propagate = False

    try:
        with connect(db_path) as conn:
            report = import_csv(conn, csv_path, source_name="Private Import", dry_run=False)
    finally:
        logger.propagate = original_propagate
        logger.setLevel(original_level)
        logger.removeHandler(caplog.handler)

    messages = [record.getMessage() for record in caplog.records]

    assert report.inserted == 1
    assert any("match_transaction() failed for Private Import row 1: categorizer boom" in message for message in messages)
    assert all("VERY PRIVATE MERCHANT" not in message for message in messages)


def test_import_csv_invalid_rules_skips_pipeline_and_continues(tmp_path: Path, monkeypatch) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "rules_invalid.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Use Type,Category,Is Payment
        2026-01-01,ROW ONE,-10.00,0001,checking,Test Source,Personal,Bank A,false
        2026-01-02,ROW TWO,-20.00,0001,checking,Test Source,Personal,Bank B,false
        """,
    )

    monkeypatch.setattr("finance_cli.importers.load_rules", lambda *_args, **_kwargs: (_ for _ in ()).throw(ValueError("bad rules")))

    def _unexpected(*_args, **_kwargs):
        raise AssertionError("match_transaction should be skipped when rules preload fails")

    monkeypatch.setattr("finance_cli.importers.match_transaction", _unexpected)

    with connect(db_path) as conn:
        report = import_csv(conn, csv_path, source_name="Test Source", dry_run=False)
        rows = conn.execute(
            """
            SELECT description, source_category, category_id, category_source, category_confidence, category_rule_id
              FROM transactions
             ORDER BY date
            """
        ).fetchall()

    assert report.inserted == 2
    assert report.errors == 0
    assert [row["source_category"] for row in rows] == ["Bank A", "Bank B"]
    assert all(row["category_id"] is None for row in rows)
    assert all(row["category_source"] is None for row in rows)
    assert all(row["category_confidence"] is None for row in rows)
    assert all(row["category_rule_id"] is None for row in rows)


# -----------------------------------------------------------------------------
# Account alias backfill behavior
# -----------------------------------------------------------------------------


def test_backfill_aliases_unchanged_and_stale_kept(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)

    hash_chase = _account_id_for_source("Chase", "1234")
    hash_stale = _account_id_for_source("Unknown Bank", "0000")
    with connect(db_path) as conn:
        _insert_account(
            conn,
            account_id="plaid_chase_1234",
            plaid_account_id="plaid_ext_chase_1234",
            institution_name="Chase",
            account_type="credit_card",
            card_ending="1234",
        )
        _insert_account(
            conn,
            account_id=hash_chase,
            institution_name="Chase",
            account_type="credit_card",
            card_ending="1234",
        )
        conn.execute(
            "INSERT INTO account_aliases (hash_account_id, canonical_id) VALUES (?, ?)",
            (hash_chase, "plaid_chase_1234"),
        )

        _insert_account(
            conn,
            account_id="plaid_other",
            plaid_account_id="plaid_ext_other",
            institution_name="Other Bank",
            account_type="checking",
            card_ending="9999",
        )
        _insert_account(
            conn,
            account_id=hash_stale,
            institution_name="Unknown Bank",
            account_type="loan",
            card_ending="0000",
        )
        conn.execute(
            "INSERT INTO account_aliases (hash_account_id, canonical_id) VALUES (?, ?)",
            (hash_stale, "plaid_other"),
        )

        report = backfill_account_aliases(conn, dry_run=False)
        aliases = dict(conn.execute("SELECT hash_account_id, canonical_id FROM account_aliases").fetchall())

    assert report["scanned"] == 2
    assert report["aliased"] == 0
    assert report["ambiguous"] == []
    assert report["unchanged"] == 2
    assert aliases == {hash_chase: "plaid_chase_1234", hash_stale: "plaid_other"}


def test_get_or_create_account_returns_existing_account_and_hash_without_an_alias(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_account(
            conn,
            account_id="plaid_chase_1234",
            plaid_account_id="plaid_ext_chase_1234",
            institution_name="Chase",
            account_type="credit_card",
            card_ending="1234",
        )

        effective_id, hash_id = _get_or_create_account(
            conn,
            "Chase",
            "1234",
            account_type="credit_card",
        )
        alias = conn.execute(
            "SELECT canonical_id FROM account_aliases WHERE hash_account_id = ?",
            (hash_id,),
        ).fetchone()
        hash_row = conn.execute("SELECT 1 FROM accounts WHERE id = ?", (hash_id,)).fetchone()

    assert effective_id == "plaid_chase_1234"
    assert hash_id == _account_id_for_source("Chase", "1234")
    assert alias is None
    assert hash_row is None


def test_get_or_create_account_returns_hash_tuple_when_no_alias(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        effective_id, hash_id = _get_or_create_account(
            conn,
            "Unknown Bank",
            "7777",
            account_type="credit_card",
        )

    assert effective_id == _account_id_for_source("Unknown Bank", "7777")
    assert hash_id == _account_id_for_source("Unknown Bank", "7777")


def test_import_csv_dedupe_key_stays_stable_after_alias_creation(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "alias_stability.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Use Type,Category,Is Payment
        2026-02-10,SPOTIFY,-11.99,1234,credit_card,Chase,Personal,Entertainment,false
        """,
    )
    hash_account_id = _account_id_for_source("Chase", "1234")

    with connect(db_path) as conn:
        first = import_csv(conn, csv_path, source_name="Chase", dry_run=False)
        first_row = conn.execute(
            "SELECT account_id, dedupe_key FROM transactions WHERE description = 'SPOTIFY'"
        ).fetchone()

        _insert_account(
            conn,
            account_id="plaid_chase_1234",
            plaid_account_id="plaid_ext_chase_1234",
            institution_name="Chase",
            account_type="credit_card",
            card_ending="1234",
        )
        conn.commit()

        second = import_csv(conn, csv_path, source_name="Chase", dry_run=False)
        second_row = conn.execute(
            "SELECT account_id, dedupe_key FROM transactions WHERE description = 'SPOTIFY'"
        ).fetchone()
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]
        alias = conn.execute(
            "SELECT canonical_id FROM account_aliases WHERE hash_account_id = ?",
            (hash_account_id,),
        ).fetchone()

    assert first.inserted == 1
    assert first.skipped_duplicates == 0
    assert first_row["account_id"] == hash_account_id
    assert second.inserted == 0
    assert second.skipped_duplicates == 1
    assert second_row["account_id"] == "plaid_chase_1234"
    assert second_row["dedupe_key"] == first_row["dedupe_key"]
    assert txn_count == 1
    assert alias is not None
    assert alias["canonical_id"] == "plaid_chase_1234"


def test_pdf_import_uses_canonical_account_when_alias_exists(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")

    extracted = ExtractResult(
        transactions=[
            {
                "date": "2026-02-10",
                "description": "SPOTIFY",
                "amount_cents": -1199,
                "card_ending": "1234",
                "source": "Chase",
            }
        ],
        extracted_total_cents=-1199,
        reconciled=True,
        warnings=[],
        statement_card_ending="1234",
    )

    with connect(db_path) as conn:
        _insert_account(
            conn,
            account_id="plaid_chase_1234",
            plaid_account_id="plaid_ext_chase_1234",
            institution_name="Chase",
            account_type="credit_card",
            card_ending="1234",
        )
        conn.commit()

        result = import_extracted_statement(
            conn,
            extracted=extracted,
            file_path=pdf_path,
            bank_parser="chase_credit",
        )
        row = conn.execute(
            "SELECT account_id FROM transactions WHERE source = 'pdf_import'"
        ).fetchone()

    assert result["inserted"] == 1
    assert row["account_id"] == "plaid_chase_1234"


def test_pdf_import_applies_match_transaction_before_insert(tmp_path: Path, monkeypatch) -> None:
    db_path = _setup_db(tmp_path)
    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")

    extracted = ExtractResult(
        transactions=[
            {
                "date": "2026-02-10",
                "description": "BLOOMINGDALES DES:AUTO PYMT",
                "amount_cents": -1199,
                "card_ending": "1234",
                "source": "Chase",
            }
        ],
        extracted_total_cents=-1199,
        reconciled=True,
        warnings=[],
        statement_card_ending="1234",
        statement_account_type="credit_card",
    )

    calls: list[tuple[str, str | None, bool]] = []

    with connect(db_path) as conn:
        payments_row = conn.execute(
            "SELECT id FROM categories WHERE name = 'Payments & Transfers'"
        ).fetchone()
        payments_id = str(payments_row["id"]) if payments_row else _seed_category(conn, "Payments & Transfers")
        conn.commit()

    def _fake_match(conn, description, use_type=None, source_category=None, is_payment=False):
        calls.append((description, use_type, bool(is_payment)))
        return MatchResult(
            category_id=payments_id,
            category_source="keyword_rule",
            category_confidence=0.9,
            category_rule_id=None,
            matched_rule_id=None,
            is_payment=True,
        )

    monkeypatch.setattr("finance_cli.importers.pdf.match_transaction", _fake_match)

    with connect(db_path) as conn:
        result = import_extracted_statement(
            conn,
            extracted=extracted,
            file_path=pdf_path,
            bank_parser="chase_credit",
        )
        row = conn.execute(
            """
            SELECT category_id, category_source, category_confidence, category_rule_id, is_payment
              FROM transactions
             WHERE source = 'pdf_import'
            """
        ).fetchone()

    assert result["inserted"] == 1
    assert calls == [("BLOOMINGDALES DES:AUTO PYMT", None, False)]
    assert row["category_id"] == payments_id
    assert row["category_source"] == "keyword_rule"
    assert row["category_confidence"] == 0.9
    assert row["category_rule_id"] is None
    assert row["is_payment"] == 1


def test_pdf_import_creates_liability_row_for_credit_card_apr(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")

    extracted = ExtractResult(
        transactions=[
            {
                "date": "2026-02-10",
                "description": "STORE PURCHASE",
                "amount_cents": -1199,
                "card_ending": "1234",
                "source": "Chase",
            }
        ],
        extracted_total_cents=-1199,
        reconciled=True,
        warnings=[],
        statement_card_ending="1234",
        statement_account_type="credit_card",
        statement_period_end="2026-02-28",
        new_balance_cents=120000,
        apr_purchase=24.99,
    )

    with connect(db_path) as conn:
        result = import_extracted_statement(
            conn,
            extracted=extracted,
            file_path=pdf_path,
            bank_parser="ai:claude",
        )
        row = conn.execute(
            """
            SELECT liability_type,
                   is_active,
                   apr_purchase,
                   apr_balance_transfer,
                   apr_cash_advance,
                   last_statement_balance_cents,
                   last_statement_issue_date
              FROM liabilities
            """
        ).fetchone()

    assert result["inserted"] == 1
    assert row["liability_type"] == "credit"
    assert row["is_active"] == 1
    assert row["apr_purchase"] == 24.99
    assert row["apr_balance_transfer"] is None
    assert row["apr_cash_advance"] is None
    assert row["last_statement_balance_cents"] == 120000
    assert row["last_statement_issue_date"] == "2026-02-28"


def test_pdf_import_liability_upsert_supplements_existing_values(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")
    account_id = "acct_pdf_apr_1"

    extracted = ExtractResult(
        transactions=[
            {
                "date": "2026-03-10",
                "description": "PAYMENT",
                "amount_cents": 5000,
                "card_ending": "1234",
                "source": "Chase",
            }
        ],
        extracted_total_cents=5000,
        reconciled=True,
        warnings=[],
        statement_card_ending="1234",
        statement_account_type="credit card",
        statement_period_end="2026-03-31",
        new_balance_cents=95000,
        apr_balance_transfer=15.5,
    )

    with connect(db_path) as conn:
        _insert_account(
            conn,
            account_id=account_id,
            plaid_account_id="plaid_pdf_apr_1",
            institution_name="Chase",
            account_type="credit_card",
            card_ending="1234",
        )
        conn.execute(
            """
            INSERT INTO liabilities (
                id,
                account_id,
                liability_type,
                is_active,
                apr_purchase,
                apr_balance_transfer,
                apr_cash_advance,
                raw_plaid_json
            ) VALUES (?, ?, 'credit', 0, 21.99, 17.25, 29.99, '{}')
            """,
            (uuid.uuid4().hex, account_id),
        )
        conn.commit()

        import_extracted_statement(
            conn,
            extracted=extracted,
            file_path=pdf_path,
            bank_parser="ai:claude",
            account_id=account_id,
        )
        row = conn.execute(
            """
            SELECT is_active,
                   apr_purchase,
                   apr_balance_transfer,
                   apr_cash_advance,
                   last_statement_balance_cents,
                   last_statement_issue_date
              FROM liabilities
             WHERE account_id = ?
               AND liability_type = 'credit'
            """,
            (account_id,),
        ).fetchone()

    assert row["is_active"] == 1
    assert row["apr_purchase"] == 21.99
    assert row["apr_balance_transfer"] == 15.5
    assert row["apr_cash_advance"] == 29.99
    assert row["last_statement_balance_cents"] == 95000
    assert row["last_statement_issue_date"] == "2026-03-31"


def test_pdf_import_does_not_create_liability_for_non_credit_statement(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")

    extracted = ExtractResult(
        transactions=[
            {
                "date": "2026-02-10",
                "description": "DIRECT DEPOSIT",
                "amount_cents": 200000,
                "source": "Wells Fargo",
            }
        ],
        extracted_total_cents=200000,
        reconciled=True,
        warnings=[],
        statement_account_type="checking",
        statement_period_end="2026-02-28",
        new_balance_cents=350000,
        apr_purchase=9.99,
    )

    with connect(db_path) as conn:
        import_extracted_statement(
            conn,
            extracted=extracted,
            file_path=pdf_path,
            bank_parser="ai:claude",
        )
        row = conn.execute("SELECT COUNT(*) AS n FROM liabilities").fetchone()

    assert row["n"] == 0


def test_pdf_import_dry_run_does_not_touch_liabilities(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")

    extracted = ExtractResult(
        transactions=[
            {
                "date": "2026-02-10",
                "description": "STORE PURCHASE",
                "amount_cents": -1199,
                "card_ending": "1234",
                "source": "Chase",
            }
        ],
        extracted_total_cents=-1199,
        reconciled=True,
        warnings=[],
        statement_card_ending="1234",
        statement_account_type="credit_card",
        statement_period_end="2026-02-28",
        new_balance_cents=120000,
        apr_purchase=24.99,
    )

    with connect(db_path) as conn:
        import_extracted_statement(
            conn,
            extracted=extracted,
            file_path=pdf_path,
            bank_parser="ai:claude",
            dry_run=True,
        )
        row = conn.execute("SELECT COUNT(*) AS n FROM liabilities").fetchone()

    assert row["n"] == 0


def test_pdf_apr_survives_later_plaid_sync_with_null_apr(tmp_path: Path, monkeypatch) -> None:
    db_path = _setup_db(tmp_path)
    pdf_path = tmp_path / "statement.pdf"
    pdf_path.write_bytes(b"dummy")
    account_id = "acct_cross_source_apr"
    plaid_item_id = "item_cross_source_apr"

    extracted = ExtractResult(
        transactions=[
            {
                "date": "2026-02-10",
                "description": "STORE PURCHASE",
                "amount_cents": -1199,
                "card_ending": "1234",
                "source": "Chase",
            }
        ],
        extracted_total_cents=-1199,
        reconciled=True,
        warnings=[],
        statement_card_ending="1234",
        statement_account_type="credit_card",
        statement_period_end="2026-02-28",
        new_balance_cents=120000,
        apr_purchase=24.99,
    )

    class _Resp:
        def __init__(self, payload):
            self._payload = payload

        def to_dict(self):
            return self._payload

    class _Client:
        def liabilities_get(self, _request):
            return _Resp(
                {
                    "accounts": [
                        {
                            "account_id": "cross_source_acct",
                            "name": "Card",
                            "type": "credit",
                            "subtype": "credit card",
                            "balances": {"current": 100.0, "limit": 2000.0, "iso_currency_code": "USD"},
                        }
                    ],
                    "liabilities": {
                        "credit": [
                            {
                                "account_id": "cross_source_acct",
                                "minimum_payment_amount": 25.0,
                                "next_payment_due_date": "2026-03-01",
                                "aprs": [{"apr_type": "purchase_apr", "apr_percentage": None}],
                            }
                        ],
                        "student": [],
                        "mortgage": [],
                    },
                }
            )

    with connect(db_path) as conn:
        _seed_plaid_liabilities_item(conn, plaid_item_id=plaid_item_id)
        conn.execute(
            """
            INSERT INTO accounts (
                id,
                plaid_account_id,
                plaid_item_id,
                institution_name,
                account_name,
                account_type,
                card_ending,
                is_active
            ) VALUES (?, 'cross_source_acct', ?, 'Chase', 'Chase 1234', 'credit_card', '1234', 1)
            """,
            (account_id, plaid_item_id),
        )
        conn.commit()

        import_extracted_statement(
            conn,
            extracted=extracted,
            file_path=pdf_path,
            bank_parser="ai:claude",
            account_id=account_id,
        )
        before = conn.execute(
            "SELECT apr_purchase FROM liabilities WHERE account_id = ? AND liability_type = 'credit'",
            (account_id,),
        ).fetchone()
        assert before["apr_purchase"] == 24.99

        monkeypatch.setattr(
            "finance_cli.plaid_client.config_status",
            lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
        )
        monkeypatch.setattr("finance_cli.plaid_client._create_plaid_api_client", lambda: _Client())
        monkeypatch.setattr("finance_cli.plaid_client._get_access_token_for_item", lambda item, region_name=None, **kwargs: "access-token")

        fetch_liabilities(conn, item_id=plaid_item_id, force_refresh=True)
        after = conn.execute(
            "SELECT apr_purchase FROM liabilities WHERE account_id = ? AND liability_type = 'credit'",
            (account_id,),
        ).fetchone()

    assert after["apr_purchase"] == 24.99


# -----------------------------------------------------------------------------
# Name validation bypass
# -----------------------------------------------------------------------------


def test_import_csv_bypass_name_validation(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_csv(
        tmp_path / "unknown_source.csv",
        """
        Date,Description,Amount,Card Ending,Account Type,Source,Use Type,Category,Is Payment
        2026-02-10,UBER TRIP,-12.50,1234,credit_card,Unknown Credit Union,Business,Travel,false
        """,
    )

    with connect(db_path) as conn:
        report = import_csv(conn, csv_path, source_name="Unknown Credit Union")
        txn_count = conn.execute("SELECT COUNT(*) AS n FROM transactions").fetchone()["n"]

    assert report.inserted == 1
    assert report.errors == 0
    assert txn_count == 1


@pytest.mark.parametrize("descending", [False, True])
@pytest.mark.parametrize("broken", [False, True])
def test_running_balance_chain(tmp_path: Path, descending: bool, broken: bool) -> None:
    import json

    from finance_cli.importers import import_normalized_rows

    db_path = _setup_db(tmp_path)
    rows = [
        {**_csv_row(date="2026-01-01", description="Opening deposit", amount="100.00", account_type="checking"),
         "Running Balance": "1000.00"},
        {**_csv_row(date="2026-01-02", description="Groceries", amount="-25.50", account_type="checking"),
         "Running Balance": "974.50"},
        {**_csv_row(date="2026-01-03", description="Refund", amount="5.25", account_type="checking"),
         "Running Balance": "980.75" if broken else "979.75"},
    ]
    if descending:
        rows.reverse()
    file_path = _write_dict_csv(
        tmp_path / "running_balance.csv", _TXN_CSV_FIELDS + ["Running Balance"], rows,
    )
    with connect(db_path) as conn:
        report = import_normalized_rows(conn, rows, "Test Source", file_path=file_path)
        batch = conn.execute("SELECT * FROM import_batches WHERE source_type = 'csv'").fetchone()
        account_id = conn.execute("SELECT account_id FROM transactions LIMIT 1").fetchone()["account_id"]

    assert report.inserted == 3
    assert report.errors == 0
    assert report.reconciled == (0 if broken else 1)
    assert batch["account_id"] == account_id
    assert batch["opening_balance_cents"] == 90_000
    assert batch["new_balance_cents"] == (98_075 if broken else 97_975)
    assert batch["tieout_method"] == "csv_running_balance"
    tieout = json.loads(batch["tieout_json"])
    assert tieout == report.as_dict()["tieout"]
    assert tieout["net_cents"] == 7_975
    assert tieout["expected_closing_cents"] == 97_975
    if broken:
        assert report.reconcile_status == batch["reconcile_status"] == "mismatch"
        assert tieout["status"] == "mismatch"
        assert tieout["delta_cents"] == 100
        assert tieout["breaks"] == [{
            "row_index": 0 if descending else 2,
            "date": "2026-01-03",
            "expected_balance_cents": 97_975,
            "actual_balance_cents": 98_075,
            "delta_cents": 100,
        }]
    else:
        assert report.reconcile_status == batch["reconcile_status"] == "matched"
        assert tieout["status"] == "matched"
        assert tieout["delta_cents"] == 0
        assert tieout["breaks"] == []


@pytest.mark.parametrize(
    ("balances", "status", "delta", "break_indexes"),
    [
        (["1000.00", "975.50", "979.75"], "mismatch", 0, [1, 2]),
        (["1000.00", None, "979.75"], "mismatch", -2550, [2]),
        (["1000.00", "invalid", "979.75"], "mismatch", 0, [1, 2]),
        (["1000.00"], "matched", 0, []),
        ([None, None, None], "no_totals", None, []),
    ],
)
def test_running_balance_chain_preview_edge_cases(
    tmp_path: Path, balances: list[str | None], status: str, delta: int | None, break_indexes: list[int],
) -> None:
    from finance_cli.importers import import_normalized_rows

    db_path = _setup_db(tmp_path)
    amounts = ["100.00", "-25.50", "5.25"]
    rows = []
    for index, balance in enumerate(balances):
        row = _csv_row(
            date=f"2026-01-{index + 1:02}", description=f"Row {index}", amount=amounts[index],
            account_type="checking",
        )
        if balance is not None:
            row["Running Balance"] = balance
        rows.append(row)
    file_path = _write_dict_csv(tmp_path / "preview.csv", _TXN_CSV_FIELDS + ["Running Balance"], rows)
    with connect(db_path) as conn:
        report = import_normalized_rows(conn, rows, "Test Source", dry_run=True, file_path=file_path)
        assert conn.execute("SELECT COUNT(*) FROM import_batches").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0] == 0
    assert report.reconcile_status == status
    assert report.reconciled is (status == "matched")
    assert report.tieout["delta_cents"] == delta
    assert [item["row_index"] for item in report.tieout["breaks"]] == break_indexes
    assert report.tieout_method == ("no_totals" if status == "no_totals" else "csv_running_balance")


@pytest.mark.parametrize("descending", [False, True])
def test_running_balance_chain_same_day(tmp_path: Path, descending: bool) -> None:
    from finance_cli.importers import import_normalized_rows

    db_path = _setup_db(tmp_path)
    rows = [
        {**_csv_row(date="2026-01-01", description="Deposit", amount="100.00"), "Running Balance": "1000.00"},
        {**_csv_row(date="2026-01-01", description="Debit", amount="-25.50"), "Running Balance": "974.50"},
        {**_csv_row(date="2026-01-01", description="Refund", amount="5.25"), "Running Balance": "979.75"},
    ]
    if descending:
        rows.reverse()
    with connect(db_path) as conn:
        report = import_normalized_rows(conn, rows, "Test Source", dry_run=True)
    assert report.reconciled is True
    assert report.tieout["opening_cents"] == 90_000
    assert report.tieout["closing_cents"] == 97_975
    assert report.tieout["net_cents"] == 7_975
    assert report.tieout["breaks"] == []


# -----------------------------------------------------------------------------
# Account identity: institution + ending, whatever created the account
# -----------------------------------------------------------------------------


def _northwind_statement(*, card_ending: str = "4401", account_type: str | None = "checking") -> ExtractResult:
    return ExtractResult(
        transactions=[
            {"date": "2025-01-05", "description": "SYNTHETIC GROCER", "amount_cents": -6400,
             "card_ending": card_ending, "source": "Northwind Bank"},
            {"date": "2025-01-09", "description": "SYNTHETIC PAYROLL", "amount_cents": 420000,
             "card_ending": card_ending, "source": "Northwind Bank"},
        ],
        extracted_total_cents=413600,
        reconciled=True,
        warnings=[],
        statement_card_ending=card_ending,
        statement_account_type=account_type,
    )


def _visible_accounts(conn) -> list[str]:
    return [
        str(row["id"])
        for row in conn.execute(
            """SELECT id FROM accounts
                WHERE is_active = 1 AND id NOT IN (SELECT hash_account_id FROM account_aliases)
                ORDER BY id"""
        )
    ]


@pytest.mark.parametrize("dry_run", [True, False])
def test_statement_import_lands_in_existing_manual_account(tmp_path: Path, dry_run: bool) -> None:
    db_path = _setup_db(tmp_path)
    pdf_path = tmp_path / "northwind.pdf"
    pdf_path.write_bytes(b"synthetic")
    with connect(db_path) as conn:
        _insert_account(conn, account_id="manual_northwind", institution_name="Northwind Bank",
                        account_type="checking", card_ending="4401")
        conn.commit()
        result = import_extracted_statement(
            conn, extracted=_northwind_statement(), file_path=pdf_path, bank_parser="ai:claude",
            dry_run=dry_run,
        )
        landed = {str(row[0]) for row in conn.execute("SELECT DISTINCT account_id FROM transactions")}
        visible = _visible_accounts(conn)
        batch_account = conn.execute("SELECT account_id FROM import_batches").fetchone()

    assert result["inserted"] == 2
    assert visible == ["manual_northwind"]
    if not dry_run:
        assert landed == {"manual_northwind"}
        assert batch_account["account_id"] == "manual_northwind"


def test_statement_import_keeps_checking_and_card_with_same_ending_apart(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    pdf_path = tmp_path / "northwind_card.pdf"
    pdf_path.write_bytes(b"synthetic")
    with connect(db_path) as conn:
        _insert_account(conn, account_id="manual_northwind", institution_name="Northwind Bank",
                        account_type="checking", card_ending="4401")
        _insert_account(conn, account_id="manual_northwind_card", institution_name="Northwind Bank",
                        account_type="credit_card", card_ending="4401")
        conn.commit()
        import_extracted_statement(
            conn, extracted=_northwind_statement(account_type="credit_card"), file_path=pdf_path,
            bank_parser="ai:claude",
        )
        landed = {str(row[0]) for row in conn.execute("SELECT DISTINCT account_id FROM transactions")}

    assert landed == {"manual_northwind_card"}


def test_ambiguous_existing_account_asks_instead_of_creating_one(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    pdf_path = tmp_path / "northwind.pdf"
    pdf_path.write_bytes(b"synthetic")
    with connect(db_path) as conn:
        _insert_account(conn, account_id="manual_northwind", institution_name="Northwind Bank",
                        account_type="checking", card_ending="4401")
        _insert_account(conn, account_id="plaid_northwind", plaid_account_id="plaid_ext_northwind",
                        institution_name="Northwind Bank", account_type="checking", card_ending="4401")
        conn.commit()
        with pytest.raises(ValidationError) as excinfo:
            import_extracted_statement(
                conn, extracted=_northwind_statement(), file_path=pdf_path, bank_parser="ai:claude",
            )
        conn.rollback()
        accounts = [str(row[0]) for row in conn.execute("SELECT id FROM accounts ORDER BY id")]
        txns = conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0]

    assert excinfo.value.error_code == "ambiguous_account"
    assert {c["account_id"] for c in excinfo.value.context["candidates"]} == {"manual_northwind", "plaid_northwind"}
    assert "account_id" in excinfo.value.next_steps[0]
    assert accounts == ["manual_northwind", "plaid_northwind"]
    assert txns == 0


def test_csv_import_ambiguity_stops_the_batch_not_each_row(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    csv_path = _write_dict_csv(
        tmp_path / "northwind.csv",
        _TXN_CSV_FIELDS,
        [_csv_row(date="2025-01-05", description="GROCER", amount="-64.00", card_ending="4401",
                  source="Northwind Bank", account_type="checking")],
    )
    with connect(db_path) as conn:
        _insert_account(conn, account_id="a_manual", institution_name="Northwind Bank",
                        account_type="checking", card_ending="4401")
        _insert_account(conn, account_id="b_manual", institution_name="Northwind Bank",
                        account_type="checking", card_ending="4401")
        conn.commit()
        with pytest.raises(ValidationError, match="More than one account matches Northwind Bank 4401"):
            import_csv(conn, csv_path, source_name="Northwind Bank")


def test_reimport_folds_an_earlier_duplicate_account_into_the_existing_one(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        hash_id = _account_id_for_source("Northwind Bank", "4401")
        # The duplicate an earlier import created beside the manual account.
        _insert_account(conn, account_id=hash_id, institution_name="Northwind Bank",
                        account_type="checking", card_ending="4401")
        _insert_account(conn, account_id="manual_northwind", institution_name="Northwind Bank",
                        account_type="checking", card_ending="4401")
        conn.commit()
        report = backfill_account_aliases(conn, dry_run=False)
        visible = _visible_accounts(conn)

    assert report["scanned"] == 1
    assert report["aliased"] == 1
    assert report["ambiguous"] == []
    assert visible == ["manual_northwind"]


def test_csv_category_column_sets_the_category(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    rules_path = tmp_path / "rules.yaml"
    rules_path.write_text("category_aliases:\n  Food & Drink: Dining\n  Payment: null\n", encoding="utf-8")
    csv_path = _write_dict_csv(
        tmp_path / "categories.csv",
        _TXN_CSV_FIELDS,
        [
            _csv_row(date="2026-01-02", description="SYNTHETIC GROCER", amount="-64.00", category="Groceries"),
            _csv_row(date="2026-01-03", description="SYNTHETIC BISTRO", amount="-38.00", category="Food & Drink"),
            _csv_row(date="2026-01-04", description="SYNTHETIC THING", amount="-9.00", category="Payment"),
        ],
    )
    with connect(db_path) as conn:
        _seed_category(conn, "Groceries")
        _seed_category(conn, "Dining")
        conn.commit()
        import_csv(conn, csv_path, source_name="Test Source", rules_path=rules_path)
        rows = {
            row["description"]: (row["name"], row["category_source"])
            for row in conn.execute(
                """SELECT t.description, c.name, t.category_source
                     FROM transactions t LEFT JOIN categories c ON c.id = t.category_id"""
            )
        }

    assert rows == {
        "SYNTHETIC GROCER": ("Groceries", "category_mapping"),
        "SYNTHETIC BISTRO": ("Dining", "category_mapping"),
        "SYNTHETIC THING": (None, None),
    }


def _insert_maple(conn, *, is_active: int) -> None:
    conn.execute(
        "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending, is_active, created_at, "
        "updated_at, is_business) VALUES ('maple', 'Maple Street Cooperative', 'Maple Street Cooperative 2201', "
        "'checking', '2201', ?, '2026-01-01', '2026-01-01', 0)",
        (is_active,),
    )


@pytest.mark.parametrize(
    "spelling",
    ["Maple Street Co-operative", "MAPLE STREET COOPERATIVE.", "Maple Street Co\u2011operative", "Maplé Street Cooperative"],
)
def test_institution_spellings_fold_to_one_account(tmp_path: Path, spelling: str) -> None:
    from finance_cli.importers import _resolve_statement_account

    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_maple(conn, is_active=1)
        destination = _resolve_statement_account(conn, spelling, "2201", account_type="checking")
    assert destination["account_id"] == "maple"


def test_institution_words_are_not_folded(tmp_path: Path) -> None:
    from finance_cli.importers import _resolve_statement_account

    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_maple(conn, is_active=1)
        destination = _resolve_statement_account(conn, "Maple Street Credit Union", "2201", account_type="checking")
    assert destination["account_id"] != "maple" and destination["is_new"] is True


def test_a_closed_destination_says_so(tmp_path: Path) -> None:
    from finance_cli.importers import _resolve_statement_account

    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_maple(conn, is_active=0)
        destination = _resolve_statement_account(conn, "Maple Street Cooperative", "2201", account_type="checking")
    assert (destination["account_id"], destination["closed"], destination["is_new"]) == ("maple", True, False)


_CHASE_CARD_CSV = """
Transaction Date,Post Date,Description,Category,Type,Amount,Memo
11/12/2026,11/12/2026,GRIDCO POWER,Bills & Utilities,Sale,-80.00,
11/14/2026,11/14/2026,FRESHMART MARKET #12,Groceries,Sale,-60.00,
"""
_CHASE_CHECKING_CSV = """
Details,Posting Date,Description,Amount,Type,Balance,Check or Slip #
DEBIT,11/20/2026,QUILLSPARK STATIONERY 4471,-23.50,DEBIT_CARD,1000.00,
CREDIT,11/21/2026,ACME PAYROLL,1500.00,ACH_CREDIT,2500.00,
"""


def test_chase_checking_export_never_lands_in_the_chase_card_account(tmp_path: Path) -> None:
    """Neither Chase export names a card ending, so both hash to the same institution identity; the checking rows
    still go to a checking account, preview and commit alike, with their signs as the bank states them."""
    db_path = _setup_db(tmp_path)
    card_csv = _write_csv(tmp_path / "activity.csv", _CHASE_CARD_CSV)
    checking_csv = _write_csv(tmp_path / "statement.csv", _CHASE_CHECKING_CSV)
    with connect(db_path) as conn:
        import_csv(conn, card_csv, source_name="Chase")
        preview = import_csv(conn, checking_csv, source_name="Chase", dry_run=True)
        import_csv(conn, checking_csv, source_name="Chase")
        again = import_csv(conn, checking_csv, source_name="Chase")
        landed = conn.execute(
            """
            SELECT a.account_type, SUM(t.amount_cents) AS total, COUNT(*) AS n
              FROM transactions t JOIN accounts a ON a.id = t.account_id
             GROUP BY a.id ORDER BY a.account_type
            """
        ).fetchall()

    assert [(a["account_type"], a["is_new"]) for a in preview.accounts] == [("checking", True)]
    assert [tuple(row) for row in landed] == [("checking", -2350 + 150000, 2), ("credit_card", -8000 - 6000, 2)]
    assert again.inserted == 0


def test_shipped_rules_map_chase_bills_and_utilities_to_utilities(tmp_path: Path) -> None:
    from finance_cli.config import PACKAGE_TEMPLATE_DIR

    db_path = _setup_db(tmp_path)
    card_csv = _write_csv(tmp_path / "activity.csv", _CHASE_CARD_CSV)
    with connect(db_path) as conn:
        for name in ("Utilities", "Bank Charges & Fees"):
            _seed_category(conn, name)
        import_csv(conn, card_csv, source_name="Chase", rules_path=PACKAGE_TEMPLATE_DIR / "rules_template.yaml")
        category = conn.execute(
            "SELECT c.name FROM transactions t JOIN categories c ON c.id = t.category_id WHERE t.description = 'GRIDCO POWER'"
        ).fetchone()

    assert category["name"] == "Utilities"
