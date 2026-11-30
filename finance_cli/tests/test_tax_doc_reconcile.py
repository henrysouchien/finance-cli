from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from finance_cli import tax_profile, taxdocs
from finance_cli.db import connect
from finance_cli.exceptions import ValidationError
from finance_cli.tests.test_tax_doc_cmd import (
    ISSUER,
    ORDINARY,
    QUALIFIED,
    TRADE,
    YEAR,
    _assert_preview,
    _import,
    _line,
    _payload,
    _run_command,
    _write_pdf,
    db_path,
)


TABLES = (
    "accounts", "categories", "transactions", "tax_sources", "tax_source_accounts",
    "tax_source_evidence", "tax_profile", "tax_documents", "tax_document_boxes",
    "tax_document_lines", "agent_artifacts", "ledger_batches", "ledger_batch_rows",
)


def _snapshot(conn) -> dict:
    rows = {
        table: [dict(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY id")]
        for table in TABLES
    }
    rows["settings"] = [dict(row) for row in conn.execute("SELECT * FROM settings ORDER BY key")]
    return rows


def _account(conn, account_id: str = "broker-account") -> str:
    conn.execute(
        "INSERT INTO accounts (id, institution_name, account_type, card_ending) "
        "VALUES (?, 'Test Broker', 'investment', '1234')",
        (account_id,),
    )
    conn.commit()
    return account_id


def _source(conn, source_id: str, institution: str, kind: str, *, account_id=None, year=YEAR) -> str:
    conn.execute(
        "INSERT INTO tax_sources (id, tax_year, institution_name, kind) VALUES (?, ?, ?, ?)",
        (source_id, year, institution, kind),
    )
    if account_id is not None:
        conn.execute(
            "INSERT INTO tax_source_accounts (id, source_id, account_id) VALUES (?, ?, ?)",
            (f"link-{source_id}-{account_id}", source_id, account_id),
        )
    conn.commit()
    return source_id


def _category(conn, name: str) -> str:
    existing = conn.execute("SELECT id FROM categories WHERE name = ?", (name,)).fetchone()
    if existing is not None:
        return existing["id"]
    category_id = f"reconcile-{name.lower().replace(' ', '-')}"
    conn.execute(
        "INSERT INTO categories (id, name, is_income) VALUES (?, ?, 1)",
        (category_id, name),
    )
    conn.commit()
    return category_id


def _transaction(
    conn, transaction_id: str, account_id: str, amount_cents: int, *,
    date="2025-06-01", category_id=None, source_category=None, is_active=1,
    is_payment=0, parent_transaction_id=None, split_group_id=None,
) -> str:
    conn.execute(
        """
        INSERT INTO transactions (
            id, account_id, date, description, amount_cents, category_id,
            source_category, source, is_active, is_payment,
            parent_transaction_id, split_group_id
        ) VALUES (?, ?, ?, ?, ?, ?, ?, 'manual', ?, ?, ?, ?)
        """,
        (transaction_id, account_id, date, transaction_id, amount_cents, category_id,
         source_category, is_active, is_payment, parent_transaction_id, split_group_id),
    )
    conn.commit()
    return transaction_id


def _reconciled(result: dict, document_id: str) -> dict:
    documents = result["data"]["documents"]
    matches = [document for document in documents if document["document_id"] == document_id]
    assert len(matches) == 1, documents
    return matches[0]


def _boxes(result: dict, document_id: str) -> dict:
    return {box["box_code"]: box for box in _reconciled(result, document_id)["boxes"]}


def _expectations(conn) -> list[dict]:
    result = _run_command(conn, ["expected", "--year", str(YEAR)])
    assert {"data", "summary", "cli_report"} <= result.keys()
    return result["data"]["expectations"]


def _expectation_args(issuer=ISSUER, doc_type="composite", *, account_id=None, after="2026-03-15") -> list[str]:
    args = [
        "expectations", "add", "--year", str(YEAR), "--issuer-key", issuer,
        "--type", doc_type, "--fetch-recipe", "custom-tax-download",
        "--corrected-check-after", after,
    ]
    if account_id is not None:
        args.extend(["--account-id", account_id])
    return args


def _add_expectation(conn, *args, **kwargs) -> dict:
    return _run_command(
        conn, [*_expectation_args(*args, **kwargs), "--commit", "--reason", "configure expected form"],
    )["data"]


def _attest_args() -> list[str]:
    return ["attest-none", "--year", str(YEAR), "--issuer-key", "stripe", "--type", "1099-K"]


def test_reconcile_explained(db_path: Path, tmp_path: Path) -> None:
    pdf = _write_pdf(tmp_path / "dividends.pdf")
    explanation = "Margin-interest adjustment documented on the broker statement"
    with connect(db_path) as conn:
        account = _account(conn)
        _transaction(conn, "ordinary", account, 9000, source_category="Dividend Income")
        document = _import(conn, pdf, account_id=account)["document"]
        command = ["reconcile", "--year", str(YEAR), "--doc", document["id"]]
        before = _snapshot(conn)

        initial = _run_command(conn, command)
        assert initial["data"]["next"] == (
            f"finance_cli tax doc reconcile --year {YEAR} --doc {document['id']} --commit"
        )
        box = _boxes(initial, document["id"])["1a"]
        assert {"box_code", "page", "document_cents", "ledger_cents", "delta_cents",
                "status", "candidate_rows", "explanation"} <= box.keys()
        assert (box["document_cents"], box["ledger_cents"], box["delta_cents"]) == (10000, 9000, 1000)
        assert box["status"] == "unexplained"
        assert box["explanation"] is None
        assert {row["id"] for row in box["candidate_rows"] if row["matched"]} == {"ordinary"}
        assert _snapshot(conn) == before

        preview = _run_command(conn, [*command, "--explain", f"1a={explanation}"])
        _assert_preview(preview["data"])
        assert _boxes(preview, document["id"])["1a"]["status"] == "explained"
        assert _snapshot(conn) == before

        committed = _run_command(conn, [
            *command, "--explain", f"1a={explanation}", "--commit", "--reason", "document margin adjustment",
        ])
        assert committed["data"]["dry_run"] is False
        assert committed["data"]["batch_id"] and committed["data"]["backup_path"]
        assert committed["data"]["would_change"] == 1
        persisted = taxdocs.get_document(conn, document["id"])
        checks = [check for check in persisted["checks"] if check["code"] == "ledger_reconcile"]
        assert len([check for check in checks if check["box_code"] == "1a"]) == 1
        check = next(check for check in checks if check["box_code"] == "1a")
        assert check["status"] == "explained" and check["explanation"] == explanation
        assert check["delta_cents"] == 1000
        assert [check for check in persisted["checks"] if check["code"] != "ledger_reconcile"] == document["checks"]
        audit = conn.execute(
            "SELECT * FROM ledger_batch_rows WHERE batch_id = ?", (committed["data"]["batch_id"],),
        ).fetchall()
        assert len(audit) == 1 and audit[0]["table_name"] == "tax_documents"
        assert audit[0]["row_pk"] == document["id"]
        reread = _boxes(_run_command(conn, command), document["id"])["1a"]
        assert reread["status"] == "explained" and reread["explanation"] == explanation
        assert reread["delta_cents"] == 1000
        assert _snapshot(conn)["transactions"] == before["transactions"]


def test_document_qualified_explanation_only_changes_named_document(db_path: Path, tmp_path: Path) -> None:
    with connect(db_path) as conn:
        account = _account(conn)
        first = _import(conn, _write_pdf(tmp_path / "first.pdf"), account_id=account)["document"]
        second = _import(
            conn, _write_pdf(tmp_path / "second.pdf", [f"{ORDINARY}\n{QUALIFIED}\nSecond issuer"]),
            _payload(issuer_key="second-broker"), issuer_key="second-broker", account_id=account,
        )["document"]
        result = _run_command(conn, [
            "reconcile", "--year", str(YEAR), "--explain", f"{first['id']}:1a=Broker adjustment",
            "--commit", "--reason", "explain only the named form",
        ])
        assert _boxes(result, first["id"])["1a"]["status"] == "explained"
        assert _boxes(result, second["id"])["1a"]["status"] == "unexplained"
        assert taxdocs.get_document(conn, second["id"])["checks"] == second["checks"]


def test_reconcile_filters_account_year_inactive_payments_and_split_parents(db_path: Path, tmp_path: Path) -> None:
    with connect(db_path) as conn:
        account = _account(conn)
        other = _account(conn, "other-account")
        category = _category(conn, "Dividend Income")
        _transaction(conn, "first-day", account, 3000, date="2025-01-01", category_id=category)
        _transaction(conn, "last-day", account, 5000, date="2025-12-31", source_category="DIVIDEND_INCOME")
        _transaction(conn, "split-parent", account, 2000, category_id=category, split_group_id="split-1")
        _transaction(conn, "split-child", account, 2000, category_id=category,
                     parent_transaction_id="split-parent", split_group_id="split-1")
        _transaction(conn, "other-account", other, 70000, category_id=category)
        _transaction(conn, "prior-year", account, 70000, date="2024-12-31", category_id=category)
        _transaction(conn, "next-year", account, 70000, date="2026-01-01", category_id=category)
        _transaction(conn, "inactive", account, 70000, category_id=category, is_active=0)
        _transaction(conn, "payment", account, 70000, category_id=category, is_payment=1)
        _transaction(conn, "unrelated-category", account, 70000, source_category="Salary")
        document = _import(conn, _write_pdf(tmp_path / "filtered.pdf"), account_id=account)["document"]
        before = _snapshot(conn)
        result = _run_command(conn, ["reconcile", "--year", str(YEAR)])
        ordinary = _boxes(result, document["id"])["1a"]
        assert (ordinary["ledger_cents"], ordinary["delta_cents"], ordinary["status"]) == (10000, 0, "tie")
        matched = {row["id"] for row in ordinary["candidate_rows"] if row["matched"]}
        assert matched == {"first-day", "last-day", "split-child"}
        candidates = {row["id"] for row in ordinary["candidate_rows"]}
        assert candidates.isdisjoint({"other-account", "prior-year", "next-year", "inactive", "payment", "split-parent"})
        assert _snapshot(conn) == before


@pytest.mark.parametrize("ordinary_cents,total_cents", [(6000, 10000), (10000, 14000)])
def test_qualified_dividends_are_subset_not_ordinary_total(
    db_path: Path, tmp_path: Path, ordinary_cents: int, total_cents: int,
) -> None:
    ordinary_text = f"Ordinary dividends {total_cents // 100}.00"
    with connect(db_path) as conn:
        account = _account(conn)
        category = _category(conn, "Income: Other")
        _transaction(conn, "ordinary-only", account, ordinary_cents, category_id=category,
                     source_category="investment:cash:dividend")
        _transaction(conn, "qualified", account, 4000, category_id=category,
                     source_category="investment:cash:qualified dividend")
        document = _import(
            conn, _write_pdf(tmp_path / "subset.pdf", [f"{ordinary_text}\n{QUALIFIED}"]),
            _payload(boxes=[
                {"code": "1a", "value_cents": total_cents, "page": 1, "text": ordinary_text},
                {"code": "1b", "value_cents": 4000, "page": 1, "text": QUALIFIED},
            ]), account_id=account,
        )["document"]
        boxes = _boxes(_run_command(conn, ["reconcile", "--year", str(YEAR)]), document["id"])
        for code, amount in (("1a", total_cents), ("1b", 4000)):
            box = boxes[code]
            assert (box["document_cents"], box["ledger_cents"], box["delta_cents"], box["status"]) == (
                amount, amount, 0, "tie",
            )
        assert {row["id"] for row in boxes["1a"]["candidate_rows"] if row["matched"]} == {
            "ordinary-only", "qualified",
        }
        assert {row["id"] for row in boxes["1b"]["candidate_rows"] if row["matched"]} == {"qualified"}


@pytest.mark.parametrize("source_category,category_name", [
    ("Dividend Income", None),
    ("investment:cash:non-qualified dividend", "Income: Other"),
    ("investment:cash:non qualified dividend", "Income: Other"),
    ("investment:cash:non-qualified dividend", "Qualified Dividends"),
    ("investment:cash:non qualified dividend", "Qualified Dividends"),
    ("Qualified Dividends", "Non-qualified Dividends"),
])
def test_ordinary_dividends_do_not_falsely_tie_qualified_box(
    db_path: Path, tmp_path: Path, source_category: str, category_name: str | None,
) -> None:
    with connect(db_path) as conn:
        account = _account(conn)
        category = _category(conn, category_name) if category_name else None
        _transaction(conn, "ordinary", account, 4000, category_id=category, source_category=source_category)
        document = _import(conn, _write_pdf(tmp_path / "not-qualified.pdf"), account_id=account)["document"]
        boxes = _boxes(_run_command(conn, ["reconcile", "--year", str(YEAR)]), document["id"])
        assert boxes["1a"]["ledger_cents"] == 4000
        box = boxes["1b"]
        assert box["ledger_cents"] == 0 and box["delta_cents"] == 4000
        assert box["status"] == "unexplained"
        assert not any(row["matched"] for row in box["candidate_rows"])


@pytest.mark.parametrize("doc_type,code,category", [
    ("1099-INT", "1", "Interest Income"),
    ("1099-MISC", "3", "Other Income"),
])
def test_interest_and_misc_income_reconcile(db_path: Path, tmp_path: Path, doc_type: str, code: str, category: str) -> None:
    text = f"{doc_type} box {code} income 25.00"
    with connect(db_path) as conn:
        account = _account(conn)
        _transaction(conn, "income", account, 2500, source_category=category)
        document = _import(conn, _write_pdf(tmp_path / "income.pdf", [text]), _payload(
            doc_type=doc_type, boxes=[{"code": code, "value_cents": 2500, "page": 1, "text": text}],
        ), account_id=account)["document"]
        box = _boxes(_run_command(conn, ["reconcile", "--year", str(YEAR)]), document["id"])[code]
        assert (box["document_cents"], box["ledger_cents"], box["delta_cents"], box["status"]) == (2500, 2500, 0, "tie")


def test_unlinked_zero_box_is_not_a_false_tie(db_path: Path, tmp_path: Path) -> None:
    text = "Interest income 0.00"
    with connect(db_path) as conn:
        account = _account(conn)
        _transaction(conn, "unrelated", account, 2500, source_category="Interest Income")
        document = _import(conn, _write_pdf(tmp_path / "unlinked.pdf", [text]), _payload(
            doc_type="1099-INT", boxes=[{"code": "1", "value_cents": 0, "page": 1, "text": text}],
        ))["document"]
        box = _boxes(_run_command(conn, ["reconcile", "--year", str(YEAR)]), document["id"])["1"]
        assert box["status"] == "unexplained"
        assert box["ledger_cents"] is None and box["delta_cents"] is None
        assert box["candidate_rows"] == []


def test_composite_prefixed_boxes_keep_income_types_separate(db_path: Path, tmp_path: Path) -> None:
    interest = "Interest income 25.00"
    with connect(db_path) as conn:
        account = _account(conn)
        _transaction(conn, "dividend", account, 10000, source_category="Dividend Income")
        _transaction(conn, "interest", account, 2500, source_category="Interest Income")
        boxes = [
            {"code": "1099-DIV:1a", "value_cents": 10000, "page": 1, "text": ORDINARY},
            {"code": "1099-INT:1", "value_cents": 2500, "page": 1, "text": interest},
        ]
        document = _import(conn, _write_pdf(tmp_path / "composite.pdf", [f"{ORDINARY}\n{interest}"]),
                           _payload(doc_type="composite", boxes=boxes), account_id=account)["document"]
        result = _boxes(_run_command(conn, ["reconcile", "--year", str(YEAR)]), document["id"])
        assert result["1099-DIV:1a"]["ledger_cents"] == 10000
        assert result["1099-INT:1"]["ledger_cents"] == 2500
        assert {box["status"] for box in result.values()} == {"tie"}


@pytest.mark.parametrize("gain", [2000, 2001], ids=["crossfoot-tie", "crossfoot-failure"])
def test_1099b_crossfoots_without_ledger_reconciliation(db_path: Path, tmp_path: Path, gain: int) -> None:
    boxes = [
        {"code": f"category:A:{field}", "value_cents": value, "page": 2, "text": TRADE}
        for field, value in (("proceeds", 8000), ("basis", 6000), ("gain", gain))
    ]
    with connect(db_path) as conn:
        account = _account(conn)
        _transaction(conn, "irrelevant-income", account, 8000, source_category="Dividend Income")
        document = _import(conn, _write_pdf(tmp_path / "trades.pdf"), _payload(
            doc_type="1099-B", boxes=boxes, lines=[_line()],
        ), account_id=account)["document"]
        before = _snapshot(conn)
        result = _reconciled(_run_command(conn, ["reconcile", "--year", str(YEAR)]), document["id"])
        assert result["doc_type"] == "1099-B"
        assert result["boxes"] == []
        crossfoots = [check for check in result["crossfoot_checks"] if check["code"] == "category_totals"]
        assert len(crossfoots) == 3
        assert all(check["passed"] for check in crossfoots) is (gain == 2000)
        assert not any(check["code"] == "ledger_reconcile" for check in taxdocs.get_document(conn, document["id"])["checks"])
        assert _snapshot(conn) == before


def test_expected_matrix(db_path: Path, tmp_path: Path) -> None:
    with connect(db_path) as conn:
        account = _account(conn)
        _source(conn, "broker-source", "Test Broker", "brokerage", account_id=account)
        _source(conn, "bank-source", "Test Bank", "bank")
        _source(conn, "processor-source", "Stripe", "payment_processor")
        _source(conn, "old-source", "Old Bank", "bank", year=YEAR - 1)
        document = _import(conn, _write_pdf(tmp_path / "composite.pdf"), _payload(doc_type="composite"), account_id=account)["document"]
        attested = _run_command(conn, [*_attest_args(), "--commit", "--reason", "dashboard checked"])["data"]["document"]
        before = _snapshot(conn)
        rows = _expectations(conn)
        assert rows
        required = {"tax_year", "source_id", "issuer_key", "account_id", "doc_type", "status",
                    "document_ids", "fetch_recipe", "corrected_check_after", "condition", "question"}
        assert all(required <= row.keys() for row in rows)
        assert all(row["tax_year"] == YEAR and row["source_id"] != "old-source" for row in rows)
        broker = {row["doc_type"]: row for row in rows if row["source_id"] == "broker-source"}
        assert broker["composite"]["status"] == "received"
        assert broker["composite"]["document_ids"] == [document["id"]]
        assert broker["composite"]["account_id"] == account
        assert broker["composite"]["issuer_key"] == ISSUER
        assert broker["composite"]["corrected_check_after"] == "2026-03-15"
        for doc_type, fact in (
            ("5498", "retirement.has_ira"), ("8949-worksheet", "investments.has_trades"),
            ("1256-worksheet", "investments.has_options"), ("fx-worksheet", "investments.has_forex"),
        ):
            assert broker[doc_type]["status"] == "conditional"
            assert broker[doc_type]["condition"] == fact
            assert broker[doc_type]["question"]
            assert broker[doc_type]["fetch_recipe"] and broker[doc_type]["corrected_check_after"]
        bank = next(row for row in rows if row["source_id"] == "bank-source" and row["doc_type"] == "1099-INT")
        assert bank["status"] == "missing" and bank["document_ids"] == []
        processor = next(row for row in rows if row["issuer_key"] == "stripe" and row["doc_type"] == "1099-K")
        assert processor["status"] == "attested" and processor["document_ids"] == [attested["id"]]
        assert _snapshot(conn) == before


def test_expected_conditions_true_missing_false_omitted_and_year_scoped(db_path: Path) -> None:
    with connect(db_path) as conn:
        _source(conn, "broker-source", "Test Broker", "brokerage")
        tax_profile.set_fact(conn, YEAR - 1, "retirement.has_ira", False)
        tax_profile.set_fact(conn, YEAR, "retirement.has_ira", True)
        tax_profile.set_fact(conn, YEAR, "investments.has_trades", True)
        tax_profile.set_fact(conn, YEAR, "investments.has_options", False)
        tax_profile.set_fact(conn, YEAR, "investments.has_forex", False)
        before = _snapshot(conn)
        rows = {row["doc_type"]: row for row in _expectations(conn) if row["source_id"] == "broker-source"}
        assert rows["composite"]["status"] == "missing"
        assert rows["5498"]["status"] == "missing" and rows["5498"]["corrected_check_after"] == "2026-06-01"
        assert rows["8949-worksheet"]["status"] == "missing"
        assert "1256-worksheet" not in rows and "fx-worksheet" not in rows
        assert _snapshot(conn) == before


def test_expectation_add_preview_then_settings_only_single_batch_commit(db_path: Path) -> None:
    defaults = Path(__file__).parents[1] / "data" / "tax_document_expectations.yaml"
    packaged_before = defaults.read_bytes()
    with connect(db_path) as conn:
        account = _account(conn)
        _source(conn, "broker-source", "Test Broker", "brokerage", account_id=account)
        before = _snapshot(conn)
        args = _expectation_args(account_id=account, after="2026-04-01")
        preview = _run_command(conn, args)
        _assert_preview(preview["data"])
        assert preview["data"]["would_change"] == 1
        assert _snapshot(conn) == before
        committed = _run_command(conn, [*args, "--commit", "--reason", "broker correction window"])["data"]
        assert committed["dry_run"] is False and committed["would_change"] == 1
        assert committed["batch_id"] and committed["backup_path"]
        setting = conn.execute("SELECT value FROM settings WHERE key = 'tax_documents.expected'").fetchone()
        assert setting is not None
        stored = json.loads(setting["value"])
        expected = {"tax_year": YEAR, "issuer_key": ISSUER, "doc_type": "composite", "account_id": account,
                    "fetch_recipe": "custom-tax-download", "corrected_check_after": "2026-04-01"}
        assert len(stored) == 1 and expected.items() <= stored[0].items()
        after = _snapshot(conn)
        assert len(after["ledger_batches"]) == len(before["ledger_batches"]) + 1
        batch_rows = conn.execute("SELECT * FROM ledger_batch_rows WHERE batch_id = ?", (committed["batch_id"],)).fetchall()
        assert len(batch_rows) == 1
        assert batch_rows[0]["table_name"] == "settings" and batch_rows[0]["row_pk"] == "tax_documents.expected"
        for table in TABLES:
            if table not in {"ledger_batches", "ledger_batch_rows"}:
                assert after[table] == before[table], table
        matches = [row for row in _expectations(conn) if row["issuer_key"] == ISSUER
                   and row["account_id"] == account and row["doc_type"] == "composite"]
        assert len(matches) == 1
        assert matches[0]["fetch_recipe"] == "custom-tax-download"
        assert matches[0]["corrected_check_after"] == "2026-04-01"
    assert defaults.read_bytes() == packaged_before


@pytest.mark.parametrize("legacy_nulls,fetch_recipe", [
    (False, "custom-tax-download"),
    (True, "custom-tax-download"),
    (True, None),
], ids=["fetch-only", "legacy-null-scope-and-date", "legacy-all-null-options"])
def test_global_expectation_override_preserves_account_defaults_and_due_reminders(
    db_path: Path, tmp_path: Path, monkeypatch, legacy_nulls: bool, fetch_recipe: str | None,
) -> None:
    class AfterCorrectionWindow(date):
        @classmethod
        def today(cls):
            return cls(2026, 3, 16)

    monkeypatch.setattr("finance_cli.tax_doc_reconcile.date", AfterCorrectionWindow)
    with connect(db_path) as conn:
        first_account = _account(conn)
        second_account = _account(conn, "second-broker-account")
        conn.execute("UPDATE accounts SET card_ending = '5678' WHERE id = ?", (second_account,))
        _source(conn, "broker-source", "Test Broker", "brokerage", account_id=first_account)
        conn.execute(
            "INSERT INTO tax_source_accounts (id, source_id, account_id) VALUES (?, ?, ?)",
            ("second-broker-link", "broker-source", second_account),
        )
        conn.commit()
        documents = {}
        for account, last4 in ((first_account, "1234"), (second_account, "5678")):
            document = _import(
                conn, _write_pdf(tmp_path / f"{account}.pdf", [f"{ORDINARY}\n{QUALIFIED}\nAccount {last4}"]),
                _payload(doc_type="composite", recipient_account_last4=last4), account_id=account,
            )["document"]
            documents[account] = document["id"]
        defaults = [row for row in _expectations(conn) if row["doc_type"] == "composite"]
        assert len(defaults) == 2
        assert {row["account_id"] for row in defaults} == set(documents)
        assert {row["fetch_recipe"] for row in defaults} == {"brokerage-tax-documents"}
        assert {row["corrected_check_after"] for row in defaults} == {"2026-03-15"}

        args = ["expectations", "add", "--year", str(YEAR), "--issuer-key", ISSUER, "--type", "composite"]
        expected_rule = {"tax_year": YEAR, "issuer_key": ISSUER, "doc_type": "composite"}
        if fetch_recipe is not None:
            args.extend(["--fetch-recipe", fetch_recipe])
            expected_rule["fetch_recipe"] = fetch_recipe
        _run_command(conn, [*args, "--commit", "--reason", "customize issuer download"])
        setting = conn.execute("SELECT value FROM settings WHERE key = 'tax_documents.expected'").fetchone()
        assert json.loads(setting["value"]) == [expected_rule]
        if legacy_nulls:
            legacy_rule = {**expected_rule, "account_id": None, "corrected_check_after": None}
            legacy_rule.setdefault("fetch_recipe", None)
            conn.execute(
                "UPDATE settings SET value = ? WHERE key = 'tax_documents.expected'",
                (json.dumps([legacy_rule]),),
            )
            conn.commit()

        before = _snapshot(conn)
        rows = [row for row in _expectations(conn) if row["doc_type"] == "composite"]
        assert len(rows) == 2
        assert {row["account_id"] for row in rows} == set(documents)
        for row in rows:
            assert row["source_id"] == "broker-source"
            assert row["document_ids"] == [documents[row["account_id"]]]
            assert row["status"] == "received"
            assert row["fetch_recipe"] == (fetch_recipe or "brokerage-tax-documents")
            assert row["corrected_check_after"] == "2026-03-15"
        due = _run_command(conn, ["recheck-corrected", "--year", str(YEAR)])["data"]["due"]
        assert {row["id"] for row in due} == set(documents.values())
        assert {row["account_id"] for row in due} == set(documents)
        assert {row["corrected_check_after"] for row in due} == {"2026-03-15"}
        assert {row["fetch_recipe"] for row in due} == {fetch_recipe or "brokerage-tax-documents"}
        assert _snapshot(conn) == before


def test_repeated_expectation_updates_preserve_previously_supplied_fields(db_path: Path) -> None:
    with connect(db_path) as conn:
        account = _account(conn)
        _source(conn, "broker-source", "Test Broker", "brokerage", account_id=account)
        _add_expectation(conn, account_id=account, after="2026-04-01")
        identity_args = [
            "expectations", "add", "--year", str(YEAR), "--issuer-key", ISSUER,
            "--type", "composite", "--account-id", account,
        ]
        expected = {
            "tax_year": YEAR, "issuer_key": ISSUER, "doc_type": "composite", "account_id": account,
            "fetch_recipe": "custom-tax-download", "corrected_check_after": "2026-04-01",
        }
        for flag, field, value in (
            ("--fetch-recipe", "fetch_recipe", "updated-download"),
            ("--corrected-check-after", "corrected_check_after", "2026-05-01"),
        ):
            expected[field] = value
            before = _snapshot(conn)
            preview = _run_command(conn, [*identity_args, flag, value])
            _assert_preview(preview["data"])
            assert preview["data"]["expectation"] == expected
            assert _snapshot(conn) == before
            committed = _run_command(conn, [
                *identity_args, flag, value, "--commit", "--reason", "update one expectation field",
            ])
            assert committed["data"]["expectation"] == expected
            setting = conn.execute("SELECT value FROM settings WHERE key = 'tax_documents.expected'").fetchone()
            assert json.loads(setting["value"]) == [expected]
            rows = [row for row in _expectations(conn) if row["issuer_key"] == ISSUER
                    and row["account_id"] == account and row["doc_type"] == "composite"]
            assert len(rows) == 1
            assert rows[0]["fetch_recipe"] == expected["fetch_recipe"]
            assert rows[0]["corrected_check_after"] == expected["corrected_check_after"]


@pytest.mark.parametrize("operation", ["expectation", "attestation", "explanation"])
@pytest.mark.parametrize("reason", [None, "   "], ids=["missing", "blank"])
def test_mutators_reject_commit_without_reason(db_path: Path, tmp_path: Path, operation: str, reason: str | None) -> None:
    with connect(db_path) as conn:
        if operation == "expectation":
            args = _expectation_args()
        elif operation == "attestation":
            args = _attest_args()
        else:
            document = _import(conn, _write_pdf(tmp_path / "reason.pdf"))["document"]
            args = ["reconcile", "--year", str(YEAR), "--doc", document["id"], "--explain", "1a=Adjustment"]
        before = _snapshot(conn)
        args.append("--commit")
        if reason is not None:
            args.extend(["--reason", reason])
        with pytest.raises(ValidationError, match="reason"):
            _run_command(conn, args)
        assert _snapshot(conn) == before


def test_attest_none_1099k(db_path: Path) -> None:
    reason = "User confirmed dashboard checked; no 1099-K issued"
    with connect(db_path) as conn:
        _source(conn, "stripe-source", "Stripe", "payment_processor")
        before = _snapshot(conn)
        preview = _run_command(conn, [*_attest_args(), "--reason", reason])
        _assert_preview(preview["data"])
        assert preview["data"]["document"]["status"] == "attested_none"
        assert _snapshot(conn) == before
        result = _run_command(conn, [*_attest_args(), "--reason", reason, "--commit"])
        data = result["data"]
        assert data["dry_run"] is False and data["would_change"] == 1
        assert data["batch_id"] and data["backup_path"]
        document = taxdocs.get_document(conn, data["document"]["id"])
        assert document["tax_year"] == YEAR and document["issuer_key"] == "stripe"
        assert document["doc_type"] == "1099-K" and document["status"] == "attested_none"
        assert document["extraction_method"] == "attestation"
        assert document["file_sha256"] is None and document["file_relpath"] is None
        assert document["attested_by"] and document["attested_at"]
        assert document["note"] == reason
        assert document["version"] == 1 and document["supersedes_id"] is None
        assert document["boxes"] == [] and document["lines"] == []
        assert _snapshot(conn)["agent_artifacts"] == before["agent_artifacts"]
        row = next(row for row in _expectations(conn) if row["source_id"] == "stripe-source")
        assert row["status"] == "attested" and row["document_ids"] == [document["id"]]


def test_attestation_versions_and_imported_form_replace_without_erasing_history(db_path: Path, tmp_path: Path) -> None:
    with connect(db_path) as conn:
        _source(conn, "stripe-source", "Stripe", "payment_processor")
        first = _run_command(conn, [*_attest_args(), "--commit", "--reason", "First dashboard check"])["data"]["document"]
        second = _run_command(conn, [*_attest_args(), "--commit", "--reason", "Second dashboard check"])["data"]["document"]
        assert second["id"] != first["id"] and second["version"] == 2
        assert second["supersedes_id"] == first["id"]
        first_stored = taxdocs.get_document(conn, first["id"])
        assert first_stored["status"] == "attested_none"
        assert first_stored["note"] == "First dashboard check"
        assert first_stored["attested_by"] == first["attested_by"]
        assert first_stored["attested_at"] == first["attested_at"]
        text = "Gross payment amount 500.00"
        imported = _import(conn, _write_pdf(tmp_path / "1099k.pdf", [text]), _payload(
            doc_type="1099-K", issuer_key="stripe", recipient_account_last4=None,
            boxes=[{"code": "1a", "value_cents": 50000, "page": 1, "text": text}],
        ), issuer_key="stripe")["document"]
        assert imported["version"] == 3 and imported["supersedes_id"] == second["id"]
        assert imported["status"] == "verified" and imported["file_sha256"]
        assert taxdocs.get_document(conn, second["id"])["status"] == "attested_none"
        assert taxdocs.get_document(conn, second["id"])["note"] == "Second dashboard check"
        assert conn.execute("SELECT COUNT(*) FROM tax_documents").fetchone()[0] == 3
        row = next(row for row in _expectations(conn) if row["source_id"] == "stripe-source")
        assert row["status"] == "received" and row["document_ids"] == [imported["id"]]


def test_recheck_corrected_surfaces_due_date_without_claiming_dashboard_check(db_path: Path, tmp_path: Path) -> None:
    with connect(db_path) as conn:
        account = _account(conn)
        document = _import(conn, _write_pdf(tmp_path / "due.pdf"), account_id=account)["document"]
        _add_expectation(conn, doc_type="1099-DIV", account_id=account, after="2000-03-15")
        conn.execute("UPDATE tax_documents SET last_checked_at = '2000-03-14T12:00:00Z' WHERE id = ?", (document["id"],))
        conn.commit()
        before = _snapshot(conn)
        command = ["recheck-corrected", "--year", str(YEAR)]
        result = _run_command(conn, command)
        due = result["data"]["due"]
        assert len(due) == 1 and due[0]["id"] == document["id"]
        assert due[0]["corrected_check_after"] == "2000-03-15"
        assert due[0]["last_checked_at"] == "2000-03-14T12:00:00Z"
        assert _snapshot(conn) == before
        committed_request = _run_command(conn, [*command, "--commit", "--reason", "request corrected-form recheck"])
        assert committed_request["data"]["dry_run"] is True
        assert committed_request["data"]["would_change"] == 0
        assert committed_request["data"]["batch_id"] is None
        assert [row["id"] for row in committed_request["data"]["due"]] == [document["id"]]
        assert _snapshot(conn) == before


@pytest.mark.parametrize("last_checked", ["2000-03-15", "2000-03-15T09:00:00Z", "2000-03-16T00:00:00Z"])
def test_recheck_corrected_omits_document_checked_on_or_after_threshold(db_path: Path, tmp_path: Path, last_checked: str) -> None:
    with connect(db_path) as conn:
        document = _import(conn, _write_pdf(tmp_path / "already-checked.pdf"))["document"]
        _add_expectation(conn, doc_type="1099-DIV", after="2000-03-15")
        conn.execute("UPDATE tax_documents SET last_checked_at = ? WHERE id = ?", (last_checked, document["id"]))
        conn.commit()
        before = _snapshot(conn)
        assert _run_command(conn, ["recheck-corrected", "--year", str(YEAR)])["data"]["due"] == []
        assert _snapshot(conn) == before


def test_recheck_corrected_omits_future_threshold_and_superseded_versions(db_path: Path, tmp_path: Path) -> None:
    with connect(db_path) as conn:
        first = _import(conn, _write_pdf(tmp_path / "original.pdf"))["document"]
        corrected = _import(conn, _write_pdf(tmp_path / "corrected.pdf", [f"{ORDINARY}\n{QUALIFIED}\nCORRECTED"]),
                            _payload(corrected=True))["document"]
        _add_expectation(conn, doc_type="1099-DIV", after="2999-03-15")
        assert _run_command(conn, ["recheck-corrected", "--year", str(YEAR)])["data"]["due"] == []
        _add_expectation(conn, doc_type="1099-DIV", after="2000-03-15")
        before = _snapshot(conn)
        due = _run_command(conn, ["recheck-corrected", "--year", str(YEAR)])["data"]["due"]
        assert [row["id"] for row in due] == [corrected["id"]]
        assert first["id"] not in {row["id"] for row in due}
        assert _snapshot(conn) == before


@pytest.mark.parametrize("reference", ["hash", "path"])
@pytest.mark.parametrize("stage", ["document_insert", "record_batch"])
def test_failed_import_preserves_new_pdf_referenced_by_source_evidence(
    db_path: Path, tmp_path: Path, monkeypatch, reference: str, stage: str,
) -> None:
    from finance_cli import agent_artifacts

    pdf = _write_pdf(tmp_path / "shared-source-evidence.pdf")
    content = pdf.read_bytes()
    with connect(db_path) as conn:
        preview = _import(conn, pdf, commit=False)
        digest, relpath = preview["sha256"], preview["file_relpath"]
        _source(conn, "shared-pdf-source", "Test Broker", "brokerage")
        conn.execute(
            "INSERT INTO tax_source_evidence "
            "(id, source_id, evidence_kind, period, state, artifact_sha256, artifact_relpath) "
            "VALUES ('shared-pdf-evidence', 'shared-pdf-source', 'tax_form', ?, 'acquired', ?, ?)",
            (str(YEAR), digest if reference == "hash" else None,
             relpath if reference == "path" else None),
        )
        conn.commit()
        before = _snapshot(conn)
        with pytest.raises(ValueError, match="artifact bytes unavailable"):
            agent_artifacts.read_artifact_bytes(conn, {"rel_path": relpath})

        target = "_insert" if stage == "document_insert" else "record_batch"
        original = getattr(taxdocs, target)

        def fail_after_write(*args, **kwargs):
            original(*args, **kwargs)
            assert agent_artifacts.read_artifact_bytes(conn, {"rel_path": relpath}) == content
            assert conn.execute(
                "SELECT 1 FROM tax_documents WHERE file_sha256 = ?", (digest,),
            ).fetchone() is not None
            assert conn.execute(
                "SELECT 1 FROM agent_artifacts WHERE sha256 = ?", (digest,),
            ).fetchone() is not None
            raise RuntimeError("injected shared PDF import failure")

        monkeypatch.setattr(taxdocs, target, fail_after_write)
        with pytest.raises(RuntimeError, match="injected shared PDF import failure"):
            _import(conn, pdf)

        assert _snapshot(conn) == before
        assert conn.execute("SELECT COUNT(*) FROM tax_documents").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM agent_artifacts").fetchone()[0] == 0
        assert agent_artifacts.read_artifact_bytes(conn, {"rel_path": relpath}) == content


@pytest.mark.parametrize(
    "command",
    [["reconcile"], ["recheck-corrected"], ["attest-none"], ["expectations", "add"]],
    ids=["reconcile", "recheck-corrected", "attest-none", "expectations-add"],
)
def test_bare_reconcile_commands_preview_without_writes(
    db_path: Path, tmp_path: Path, command: list[str],
) -> None:
    from finance_cli.tests.test_tax_doc_cmd import _files

    with connect(db_path) as conn:
        before, before_files = _snapshot(conn), _files(tmp_path)
        result = _run_command(conn, command)
        data = result["data"]
        assert data["dry_run"] is True
        assert data["would_change"] == 0
        assert data["batch_id"] is None and data["backup_path"] is None
        assert isinstance(data["plan_hash"], str) and data["plan_hash"].startswith("sha256:")
        assert len(data["plan_hash"].removeprefix("sha256:")) == 64
        assert data["next"] == f"finance_cli tax doc {' '.join(command)} --commit"
        assert data["side_effects"] == []
        assert result["summary"]["dry_run"] is True
        assert result["summary"]["would_change"] == 0
        assert _snapshot(conn) == before
        assert _files(tmp_path) == before_files


@pytest.mark.parametrize(
    "command",
    [["reconcile"], ["recheck-corrected"], ["attest-none"], ["expectations", "add"]],
    ids=["reconcile", "recheck-corrected", "attest-none", "expectations-add"],
)
def test_explicit_year_preview_next_preserves_year_without_explanation(
    db_path: Path, command: list[str],
) -> None:
    with connect(db_path) as conn:
        before = _snapshot(conn)
        args = [*command, "--year", str(YEAR)]
        if command[0] in {"attest-none", "expectations"}:
            args.extend(["--issuer-key", ISSUER])
        result = _run_command(conn, args)
        data = result["data"]
        assert data["dry_run"] is True and data["would_change"] == 0
        assert data["next"] == f"finance_cli tax doc {' '.join(command)} --year {YEAR} --commit"
        assert _snapshot(conn) == before
