from __future__ import annotations

import json
from pathlib import Path

import pytest

from finance_cli import rulings, tax_intake, tax_profile, transfer_pairs
from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.user_rules import invalidate_rules_cache


@pytest.fixture(scope="module")
def expense_policy_contract():
    # The same schema fixture is consumed by Plan 03's test_tax_intake.py.
    fixture = Path(__file__).parent / "fixtures" / "tax" / "expense_policy_v1.json"
    return json.loads(fixture.read_text(encoding="utf-8"))


@pytest.fixture
def db_path(tmp_path, monkeypatch):
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    (tmp_path / "rules.yaml").write_text("{}\n", encoding="utf-8")
    invalidate_rules_cache()
    initialize_database(path)
    with connect(path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_type) VALUES ('bank', 'Bank', 'checking')"
        )
        conn.executemany(
            "INSERT INTO categories (id, name, is_income) VALUES (?, ?, ?)",
            [
                ("utilities", "Utilities", 0),
                ("rent", "Rent & Lease", 0),
                ("shared-rent", "Rent", 0),
                ("groceries", "Groceries", 0),
                ("income", "Income: Business", 1),
            ],
        )
        conn.execute(
            """INSERT INTO schedule_c_map
               (id, category_id, schedule_c_line, line_number, tax_year, deduction_pct)
               VALUES ('utilities-map', 'utilities', 'Utilities', '25', 2025, 1.0)"""
        )
        conn.commit()
    yield path
    invalidate_rules_cache()


def _cli(capsys, *args):
    code = main(list(args))
    captured = capsys.readouterr()
    assert code == 0, captured.out + captured.err
    result = json.loads(captured.out)
    assert result["status"] == "success", result
    return result["data"]


def _txn(conn, txn_id, description, amount_cents, *, account_id="bank", use_type=None,
         category_id=None, date="2025-03-01"):
    conn.execute(
        """INSERT INTO transactions
           (id, account_id, dedupe_key, date, description, amount_cents, use_type, category_id, source)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'manual')""",
        (txn_id, account_id, f"intake-contract:{txn_id}", date, description, amount_cents,
         use_type, category_id),
    )


def _rows(conn, table):
    return [dict(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY id")]


@pytest.mark.parametrize("policy_index", [0, 1, 2], ids=["phone", "home-rent", "personal-only"])
def test_shared_expense_policy_v1_round_trips_into_rulings(
    db_path, expense_policy_contract, policy_index, capsys,
):
    contract = expense_policy_contract
    assert contract["schema_version"] == "ExpensePolicyV1"
    case = contract["valid_policies"][policy_index]
    normalized = tax_intake.normalize_and_validate_expense_policy(
        case["fact_key"], case["input"], home_office_method=case["home_office_method"],
    )
    assert normalized["treatment"] == case["expected_treatment"]
    facts = {
        **contract["valid_facts"],
        contract["canonical_fact_keys"]["home_office_method"]: case["home_office_method"],
        case["fact_key"]: case["input"],
    }
    with connect(db_path) as conn:
        answered = tax_intake.answer_questions(
            conn, 2025, [{"fact_key": key, "value": value} for key, value in facts.items()],
            commit=True, reason="shared Plan 01 / Plan 03 ExpensePolicyV1 contract",
        )
        assert answered["rejected"] == []
        stored = tax_profile.get_fact(conn, 2025, case["fact_key"])
        assert stored["value"] == normalized
        assert stored["source"] == "user"
        assert stored["answered_at"]
        assert tax_profile.list_facts(conn, 2025, "expense_policy.") == [stored]
        keys = {fact["fact_key"] for fact in tax_profile.list_facts(conn, 2025)}
        assert not keys.intersection(contract["forbidden_legacy_ledger_keys"])

    proposed = _cli(
        capsys, "rulings", "propose", "--from-intake", "--year", "2025", "--commit",
        "--reason", "propose shared policy",
    )
    policy = next(row for row in proposed["proposed"] if row["intake_fact_key"] == case["fact_key"])
    assert policy["status"] == "proposed"
    assert policy["business_pct_bp"] == normalized["business_pct_bp"]
    assert policy["treatment"] == case["expected_treatment"]
    assert policy["evidence"]["intake_fact"]["value"] == normalized
    assert policy["evidence"]["intake_fact"]["captured_at"] == stored["answered_at"]
    if normalized["business_pct_bp"] == 0:
        assert policy["use_type"] == "Personal"


def test_intake_rulings_filing_adjustments_staleness_and_health_contract(
    db_path, expense_policy_contract, capsys,
):
    shared = expense_policy_contract
    phone, rent, groceries = [case["input"] for case in shared["valid_policies"]]
    # tax_profile also accepts the task-shaped policies that rulings consumes;
    # the canonical intake schema is exercised without translation above.
    facts = {
        "commingling.business_on_personal": True,
        "business.revenue_platforms": ["Stripe", "PayPal"],
        "business.income_matchers": [
            {"label": "Client ACH", "description_contains": ["acme client ach"]},
        ],
        "home_office.method": "simplified",
        "expense_policy.phone": {
            "business_pct_bp": phone["business_pct_bp"],
            "description_contains": ["carrier-x"], "category": "Utilities",
            "personal_category": "Utilities", "rationale": phone["rationale"],
        },
        "expense_policy.rent": {
            "business_pct_bp": 2000, "description_contains": ["home landlord"],
            "category": "Rent & Lease", "personal_category": "Utilities",
            "rationale": rent["rationale"],
        },
        "expense_policy.groceries": {
            "business_pct_bp": groceries["business_pct_bp"],
            "description_contains": ["family groceries"], "category": "Groceries",
            "rationale": groceries["rationale"],
        },
    }
    with connect(db_path) as conn:
        for key, value in facts.items():
            written = tax_profile.set_fact(conn, 2025, key, value)
            assert tax_profile.get_fact(conn, 2025, key) == written
            assert written["value"] == value
            assert written["source"] == "user"
            assert written["created_at"]
        assert {row["fact_key"]: row["value"] for row in tax_profile.list_facts(conn, 2025)} == facts
        assert {row["fact_key"] for row in tax_profile.list_facts(conn, 2025, "expense_policy.")} == {
            "expense_policy.phone", "expense_policy.rent", "expense_policy.groceries",
        }
        _txn(conn, "phone", "CARRIER-X mobile bill", -10001)
        # Filing adjustments must not reclassify or split this personal ledger row.
        _txn(conn, "rent", "Home Landlord March", -150003, use_type="Personal", category_id="rent")
        _txn(conn, "old-rent", "Home Landlord December", -90000, use_type="Personal",
             category_id="rent", date="2024-12-01")
        _txn(conn, "groceries", "Family groceries", -7000)
        _txn(conn, "income", "ACME CLIENT ACH payment", 125000)
        _txn(conn, "income-debit", "ACME CLIENT ACH reversal", -3000, use_type="Personal")
        _txn(conn, "paypal-payout", "PayPal transfer payout", 45000, use_type="Personal")
        conn.execute(
            """INSERT INTO tax_sources (id, tax_year, kind, institution_name)
               VALUES ('stripe-source', 2025, 'payment_processor', 'Stripe')"""
        )
        conn.execute(
            """INSERT INTO tax_source_evidence (id, source_id, evidence_kind, period, state)
               VALUES ('stripe-export', 'stripe-source', 'activity_export', '2025', 'acquired')"""
        )
        conn.commit()
        rent_before = dict(conn.execute("SELECT * FROM transactions WHERE id='rent'").fetchone())
        adjustments_before = _rows(conn, "tax_adjustments")

    initial = _cli(capsys, "ledger", "health", "--year", "2025")
    assert initial["ok"] is False
    assert initial["checks"]["null_use_type_active"]["count"] == 3
    missing = next(row for row in initial["blockers"] if row["id"] == "revenue_platform_unaccounted")
    assert missing["detail"]["platforms"] == [{"name": "PayPal", "key": "paypal", "deposit_ids": ["paypal-payout"]}]

    args = ("rulings", "propose", "--from-intake", "--year", "2025")
    preview = _cli(capsys, *args)
    assert preview["dry_run"] is True
    assert preview["count"] == 4
    with connect(db_path) as conn:
        assert _rows(conn, "rulings") == []
        assert rulings.list_filing_adjustments(conn, 2025) == []
    proposed = _cli(
        capsys, *args, "--commit", "--expect-plan", preview["plan_hash"], "--reason", "capture intake policies",
    )
    by_key = {row["intake_fact_key"]: row for row in proposed["proposed"]}
    assert set(by_key) == {"expense_policy.phone", "expense_policy.rent", "expense_policy.groceries",
                           "business.income_matchers"}
    assert all(row["status"] == "proposed" for row in by_key.values())
    for key, row in by_key.items():
        assert row["evidence"]["intake_fact"]["value"] == facts[key]
    assert by_key["expense_policy.phone"]["business_pct_bp"] == 5000
    assert by_key["expense_policy.phone"]["category_id"] == "utilities"
    assert by_key["expense_policy.phone"]["personal_category_id"] == "utilities"
    assert by_key["expense_policy.rent"]["treatment"] == "filing_adjustment"
    assert by_key["expense_policy.rent"]["business_pct_bp"] == 2000
    assert by_key["expense_policy.groceries"]["use_type"] == "Personal"
    assert by_key["business.income_matchers"]["match_spec"]["amount_sign"] == "credit"
    assert by_key["business.income_matchers"]["category_id"] == "income"
    pending = _cli(capsys, "ledger", "health", "--year", "2025")
    assert pending["ok"] is False
    assert pending["checks"]["rulings_proposed_pending"]["count"] == 4
    with connect(db_path) as conn:
        assert rulings.list_filing_adjustments(conn, 2025) == []

    confirmed = _cli(
        capsys, "rulings", "confirm", "--all-proposed", "--commit", "--reason", "approve intake policies",
    )
    assert set(confirmed["confirmed_ids"]) == {row["id"] for row in by_key.values()}
    with connect(db_path) as conn:
        assert {row["status"] for row in rulings.list_rulings(conn, year=2025)} == {"active"}
    applied = _cli(
        capsys, "rulings", "apply", "--year", "2025", "--commit", "--reason", "apply approved policies",
    )
    assert applied["dry_run"] is False
    with connect(db_path) as conn:
        parent = dict(conn.execute("SELECT * FROM transactions WHERE id='phone'").fetchone())
        assert parent["is_active"] == 0
        assert parent["inactive_reason"] == "split_parent"
        children = [dict(row) for row in conn.execute(
            "SELECT * FROM transactions WHERE parent_transaction_id='phone' ORDER BY use_type"
        )]
        assert [(row["use_type"], row["amount_cents"], row["category_id"]) for row in children] == [
            ("Business", -5001, "utilities"), ("Personal", -5000, "utilities"),
        ]
        assert all(row["is_active"] == 1 and row["split_group_id"] == parent["split_group_id"]
                   for row in children)
        assert sum(row["amount_cents"] for row in children) == parent["amount_cents"]
        assert dict(conn.execute("SELECT * FROM transactions WHERE id='rent'").fetchone()) == rent_before
        assert conn.execute("SELECT COUNT(*) FROM transactions WHERE parent_transaction_id='rent'").fetchone()[0] == 0
        assert conn.execute("SELECT use_type FROM transactions WHERE id='groceries'").fetchone()[0] == "Personal"
        income = conn.execute("SELECT use_type, category_id FROM transactions WHERE id='income'").fetchone()
        assert tuple(income) == ("Business", "income")
        assert conn.execute("SELECT use_type FROM transactions WHERE id='income-debit'").fetchone()[0] == "Personal"
        transactions_before = _rows(conn, "transactions")
        changes_before = conn.total_changes
        filing = rulings.list_filing_adjustments(conn, 2025)
        assert len(filing) == 1
        adjustment = filing[0]
        assert adjustment["ruling_id"] == by_key["expense_policy.rent"]["id"]
        assert adjustment["intake_fact_key"] == "expense_policy.rent"
        assert adjustment["matched_txn_ids"] == ["rent"]
        assert adjustment["gross_amount_cents"] == -150003
        assert adjustment["allocated_business_cents"] == -30001
        assert adjustment["conflicts"] == []
        assert conn.total_changes == changes_before
        assert _rows(conn, "transactions") == transactions_before
        assert _rows(conn, "tax_adjustments") == adjustments_before

        # PayPal is a declared revenue platform whose own activity is not ingested: its deposit is a sale arriving,
        # not one side of a transfer, so the detector asks nothing about it.
        detected = transfer_pairs.detect_transfers(
            conn, "2025-01-01", "2025-12-31", commit=True, reason="identify unpaired processor payout",
        )
        assert detected["review_count"] == 0
        assert conn.execute("SELECT COUNT(*) FROM tax_sources WHERE institution_name='PayPal'").fetchone()[0] == 0

    blocked = _cli(capsys, "ledger", "health", "--year", "2025")
    assert blocked["ok"] is False
    assert {row["id"] for row in blocked["blockers"]} == {"revenue_platform_unaccounted"}
    unaccounted = blocked["blockers"][0]
    assert unaccounted["count"] == 1
    assert unaccounted["sample_ids"] == ["platform:paypal"]
    with connect(db_path) as conn:
        conn.execute(
            """INSERT INTO tax_sources (id, tax_year, kind, institution_name)
               VALUES ('paypal-source', 2025, 'payment_processor', 'PayPal')"""
        )
        conn.commit()
    inventory_only = _cli(capsys, "ledger", "health", "--year", "2025")
    assert inventory_only["ok"] is False
    assert inventory_only["checks"]["revenue_platform_unaccounted"]["count"] == 1

    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_type) VALUES ('paypal', 'PayPal', 'checking')"
        )
        conn.execute(
            """INSERT INTO tax_source_accounts (id, source_id, account_id)
               VALUES ('paypal-account', 'paypal-source', 'paypal')"""
        )
        _txn(conn, "paypal-counterpart", "PayPal transfer to bank", -45000,
             account_id="paypal", use_type="Personal")
        conn.commit()
        paired = transfer_pairs.detect_transfers(
            conn, "2025-01-01", "2025-12-31", commit=True, reason="pair newly ingested PayPal activity",
        )
        assert paired["matched_count"] == 1
        assert paired["review_count"] == 0
        assert conn.execute("SELECT COUNT(*) FROM transfer_links WHERE status='review'").fetchone()[0] == 0
        legs = conn.execute(
            "SELECT is_payment FROM transactions WHERE id IN ('paypal-payout', 'paypal-counterpart')"
        ).fetchall()
        assert [row["is_payment"] for row in legs] == [1, 1]

    clean = _cli(capsys, "ledger", "health", "--year", "2025")
    assert clean["ok"] is True, clean["blockers"]
    assert clean["blockers"] == []
    assert all(row["ok"] and row["count"] == 0 for row in clean["checks"].values())
    assert _cli(capsys, "rulings", "list", "--stale-vs-intake", "--year", "2025")["rulings"] == []
    with connect(db_path) as conn:
        updated = {**facts["expense_policy.phone"], "business_pct_bp": 7000}
        tax_profile.set_fact(conn, 2025, "expense_policy.phone", updated)
        assert tax_profile.get_fact(conn, 2025, "expense_policy.phone")["value"] == updated
        assert len(tax_profile.list_facts(conn, 2025, "expense_policy.phone")) == 1
    stale = _cli(capsys, "rulings", "list", "--stale-vs-intake", "--year", "2025")["rulings"]
    assert len(stale) == 1
    assert stale[0]["id"] == by_key["expense_policy.phone"]["id"]
    assert stale[0]["stale"] is True
    assert stale[0]["stale_reason"] == "fact_changed"
    assert stale[0]["recorded_snapshot"]["value"]["business_pct_bp"] == 5000
    assert stale[0]["current_fact"]["value"]["business_pct_bp"] == 7000
