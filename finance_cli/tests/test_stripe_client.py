from __future__ import annotations

import sqlite3
import uuid
from argparse import Namespace
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from finance_cli.commands import txn as txn_cmd
from finance_cli.commands.biz_cmd import _schedule_c_snapshot
from finance_cli.stripe_client import (
    StripeConfigStatus,
    StripeUnavailableError,
    _dedup_payout_against_plaid,
    config_status,
    run_sync,
)


class _FakeStripe:
    def __init__(self, pages: list[dict], account_payload: dict | None = None, balance_payload: dict | None = None):
        self.api_key = None
        self._pages = pages
        self._page_index = 0
        self._account_payload = account_payload or {
            "id": "acct_test_123",
            "business_profile": {"name": "Acme LLC"},
        }
        self._balance_payload = balance_payload or {
            "available": [{"currency": "usd", "amount": 0}],
            "pending": [{"currency": "usd", "amount": 0}],
        }
        self.list_calls: list[dict] = []

        self.BalanceTransaction = SimpleNamespace(list=self._list)
        self.Account = SimpleNamespace(retrieve=self._account_retrieve)
        self.Balance = SimpleNamespace(retrieve=self._balance_retrieve)

    def _list(self, **kwargs):
        self.list_calls.append(dict(kwargs))
        if not self._pages:
            return {"data": [], "has_more": False}
        idx = min(self._page_index, len(self._pages) - 1)
        self._page_index += 1
        return self._pages[idx]

    def _account_retrieve(self):
        return self._account_payload

    def _balance_retrieve(self):
        return self._balance_payload


@pytest.fixture()
def conn(tmp_path: Path):
    # File-backed: payout linking commits through the ledger guard, which takes a DB backup.
    from finance_cli.db import connect, initialize_database

    path = tmp_path / "finance.db"
    initialize_database(path)
    c = connect(path)
    try:
        yield c
    finally:
        c.close()


def _seed_account(
    conn: sqlite3.Connection,
    *,
    institution_name: str,
    account_name: str,
    source: str,
    is_business: int,
) -> str:
    account_id = uuid.uuid4().hex
    conn.execute(
        """
        INSERT INTO accounts (
            id, institution_name, account_name, account_type, source, is_active, is_business
        ) VALUES (?, ?, ?, 'checking', ?, 1, ?)
        """,
        (account_id, institution_name, account_name, source, is_business),
    )
    return account_id


def _seed_plaid_deposit(
    conn: sqlite3.Connection,
    *,
    amount_cents: int,
    txn_date: str,
    is_business: int = 1,
    notes: str | None = None,
    source: str = "plaid",
) -> str:
    account_id = _seed_account(
        conn,
        institution_name="Chase",
        account_name="Business Checking" if is_business else "Personal Checking",
        source=source,
        is_business=is_business,
    )
    txn_id = uuid.uuid4().hex
    conn.execute(
        """
        INSERT INTO transactions (
            id, account_id, dedupe_key, date, description, amount_cents, source, is_active, notes
        ) VALUES (?, ?, ?, ?, 'ORIG CO NAME:STRIPE', ?, ?, 1, ?)
        """,
        (txn_id, account_id, f"{source}:{txn_id}", txn_date, int(amount_cents), source, notes),
    )
    return txn_id


def _seed_stripe_connection(
    conn: sqlite3.Connection,
    *,
    sync_cursor: str | None = None,
    last_sync_at: str | None = None,
    status: str = "active",
) -> None:
    conn.execute(
        """
        INSERT INTO stripe_connections (
            id, account_id, account_name, api_key_ref, sync_cursor, last_sync_at, status
        ) VALUES ('default', 'acct_test_123', 'Acme LLC', 'STRIPE_API_KEY', ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            sync_cursor = excluded.sync_cursor,
            last_sync_at = excluded.last_sync_at,
            status = excluded.status,
            updated_at = datetime('now')
        """,
        (sync_cursor, last_sync_at, status),
    )


def _seed_schedule_map(conn: sqlite3.Connection, category_name: str, line_number: str) -> None:
    row = conn.execute(
        "SELECT id FROM categories WHERE lower(trim(name)) = lower(trim(?)) LIMIT 1",
        (category_name,),
    ).fetchone()
    assert row is not None
    conn.execute(
        """
        INSERT INTO schedule_c_map (
            id, category_id, schedule_c_line, line_number, deduction_pct, tax_year, notes
        ) VALUES (?, ?, ?, ?, 1.0, 2025, NULL)
        ON CONFLICT(category_id, tax_year) DO UPDATE SET
            line_number = excluded.line_number,
            schedule_c_line = excluded.schedule_c_line
        """,
        (uuid.uuid4().hex, str(row["id"]), category_name, line_number),
    )


def _txn_rows(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute(
        """
        SELECT t.*, c.name AS category_name
          FROM transactions t
          LEFT JOIN categories c ON c.id = t.category_id
         WHERE t.source = 'stripe'
         ORDER BY t.date ASC, t.description ASC, t.id ASC
        """
    ).fetchall()


def _charge_txn(
    *,
    txn_id: str = "txn_charge_1",
    created: int = 1_738_368_000,
    amount: int = 10_000,
    fee: int = 329,
    currency: str = "usd",
    description: str = "Course sale",
) -> dict:
    return {
        "id": txn_id,
        "created": created,
        "currency": currency,
        "reporting_category": "charge",
        "type": "charge",
        "amount": amount,
        "fee": fee,
        "description": description,
        "source": {"id": "ch_123"},
    }


def _fee_txn(
    *,
    txn_id: str = "txn_fee_1",
    created: int = 1_738_368_100,
    amount: int = -300,
) -> dict:
    return {
        "id": txn_id,
        "created": created,
        "currency": "usd",
        "reporting_category": "fee",
        "type": "stripe_fee",
        "amount": amount,
        "fee": 0,
        "description": "Stripe processing fee",
        "source": {"id": "fee_123"},
    }


def _refund_txn(
    *,
    txn_id: str = "txn_refund_1",
    created: int = 1_738_368_200,
    amount: int = -2500,
    reporting_category: str = "refund",
) -> dict:
    return {
        "id": txn_id,
        "created": created,
        "currency": "usd",
        "reporting_category": reporting_category,
        "type": reporting_category,
        "amount": amount,
        "fee": 0,
        "description": f"Stripe {reporting_category}",
        "source": {"id": "re_123"},
    }


def _payout_txn(
    *,
    txn_id: str = "txn_payout_1",
    created: int = 1_738_368_300,
    amount: int = -9671,
    payout_id: str = "po_123",
) -> dict:
    return {
        "id": txn_id,
        "created": created,
        "currency": "usd",
        "reporting_category": "payout",
        "type": "payout",
        "amount": amount,
        "fee": 0,
        "description": "Stripe payout",
        "source": {"id": payout_id},
    }


def _patch_stripe(monkeypatch, fake: _FakeStripe) -> None:
    monkeypatch.setenv("STRIPE_API_KEY", "sk_test_123")
    monkeypatch.setattr("finance_cli.stripe_client._has_stripe_sdk", lambda: True)
    monkeypatch.setattr("finance_cli.stripe_client._import_stripe", lambda: fake)


def test_config_status_sdk_missing(monkeypatch) -> None:
    monkeypatch.delenv("STRIPE_API_KEY", raising=False)
    monkeypatch.setattr("finance_cli.stripe_client._has_stripe_sdk", lambda: False)

    status = config_status()
    assert status == StripeConfigStatus(
        configured=False,
        has_sdk=False,
        missing_env=["STRIPE_API_KEY"],
        account_name=None,
        connection_count=0,
    )


def test_config_status_configured_with_connection(conn, monkeypatch) -> None:
    monkeypatch.setenv("STRIPE_API_KEY", "sk_test_123")
    monkeypatch.setattr("finance_cli.stripe_client._has_stripe_sdk", lambda: True)
    _seed_stripe_connection(conn)
    conn.commit()

    status = config_status(conn)
    assert status.configured is True
    assert status.has_sdk is True
    assert status.missing_env == []
    assert status.connection_count == 1
    assert status.account_name == "Acme LLC"


def test_run_sync_charge_creates_two_rows(conn, monkeypatch) -> None:
    fake = _FakeStripe([{"data": [_charge_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    result = run_sync(conn)
    rows = _txn_rows(conn)

    assert result["charges_added"] == 1
    assert result["fees_added"] == 1
    assert len(rows) == 2

    charge_row = next(r for r in rows if r["dedupe_key"].endswith(":charge"))
    fee_row = next(r for r in rows if r["dedupe_key"].endswith(":fee"))

    assert charge_row["amount_cents"] == 10_000
    assert charge_row["category_name"] == "Income: Business"
    assert charge_row["stripe_txn_id"] == "txn_charge_1"
    assert charge_row["use_type"] == "Business"
    assert charge_row["source"] == "stripe"

    assert fee_row["amount_cents"] == -329
    assert fee_row["category_name"] == "Cost of Goods Sold"
    assert fee_row["stripe_txn_id"] is None
    assert fee_row["use_type"] == "Business"
    assert fee_row["source"] == "stripe"


def test_run_sync_fee_categorized_cogs(conn, monkeypatch) -> None:
    fake = _FakeStripe([{"data": [_fee_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    result = run_sync(conn)
    rows = _txn_rows(conn)

    assert result["fees_added"] == 1
    assert len(rows) == 1
    assert rows[0]["category_name"] == "Cost of Goods Sold"
    assert rows[0]["amount_cents"] == -300
    assert rows[0]["dedupe_key"] == "stripe:txn_fee_1:fee"


def test_run_sync_refund_negative_income(conn, monkeypatch) -> None:
    fake = _FakeStripe([{"data": [_refund_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    result = run_sync(conn)
    rows = _txn_rows(conn)

    assert result["refunds_added"] == 1
    assert len(rows) == 1
    assert rows[0]["category_name"] == "Income: Business"
    assert rows[0]["amount_cents"] == -2500
    assert rows[0]["dedupe_key"] == "stripe:txn_refund_1"


def test_run_sync_dispute_and_reversal(conn, monkeypatch) -> None:
    fake = _FakeStripe(
        [
            {
                "data": [
                    _refund_txn(txn_id="txn_dispute_1", amount=-5000, reporting_category="dispute"),
                    _refund_txn(txn_id="txn_dispute_rev_1", amount=5000, reporting_category="dispute_reversal"),
                ],
                "has_more": False,
            }
        ]
    )
    _patch_stripe(monkeypatch, fake)

    result = run_sync(conn)
    rows = _txn_rows(conn)

    assert result["adjustments_added"] == 2
    assert len(rows) == 2
    assert {int(r["amount_cents"]) for r in rows} == {-5000, 5000}
    assert all(r["category_name"] == "Income: Business" for r in rows)


def _assert_payout_linked(conn: sqlite3.Connection, txn_id: str, payout_id: str) -> None:
    row = conn.execute(
        """
        SELECT t.is_active, t.is_payment, t.category_source, c.name AS category_name
          FROM transactions t LEFT JOIN categories c ON c.id = t.category_id
         WHERE t.id = ?
        """,
        (txn_id,),
    ).fetchone()
    assert row["is_active"] == 1
    assert row["is_payment"] == 1
    assert row["category_name"] == "Payments & Transfers"
    assert row["category_source"] == "keyword_rule"
    link = conn.execute("SELECT * FROM transfer_links WHERE external_ref = ?", (payout_id,)).fetchone()
    assert link["kind"] == "processor_payout"
    assert link["status"] == "matched"
    assert link["leg_a_txn_id"] == txn_id
    assert link["leg_b_txn_id"] is None


def _line_1_cents(conn: sqlite3.Connection) -> int:
    snapshot = _schedule_c_snapshot(conn, start=date(2025, 1, 1), end=date(2025, 12, 31), tax_year=2025)
    return int(snapshot["line_1_gross_receipts_cents"])


def test_run_sync_payout_matched_links_and_keeps_deposit_active(conn, monkeypatch) -> None:
    txn_id = _seed_plaid_deposit(conn, amount_cents=9671, txn_date="2025-01-31", is_business=1)
    income_id = uuid.uuid4().hex
    conn.execute(
        "INSERT INTO categories (id, name, is_income, is_system) VALUES (?, 'Test Gross Receipts', 1, 0)",
        (income_id,),
    )
    conn.execute(
        "UPDATE transactions SET use_type = 'Business', category_id = ? WHERE id = ?",
        (income_id, txn_id),
    )
    conn.commit()
    assert _line_1_cents(conn) == 9671
    fake = _FakeStripe([{"data": [_payout_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    result = run_sync(conn)

    assert result["payouts_matched"] == 1
    assert result["payouts_ambiguous"] == 0
    assert result["payouts_unmatched"] == 0
    _assert_payout_linked(conn, txn_id, "po_123")
    assert "Deduped" not in str(conn.execute("SELECT notes FROM transactions WHERE id = ?", (txn_id,)).fetchone()[0] or "")
    assert conn.execute("SELECT COUNT(*) FROM ledger_batches WHERE op = 'transfers.link_candidates'").fetchone()[0] == 1
    assert _line_1_cents(conn) == 0


def test_run_sync_payout_ambiguous_goes_to_review(conn, monkeypatch) -> None:
    first = _seed_plaid_deposit(conn, amount_cents=9671, txn_date="2025-01-30", is_business=1)
    second = _seed_plaid_deposit(conn, amount_cents=9671, txn_date="2025-02-01", is_business=1)
    fake = _FakeStripe([{"data": [_payout_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    result = run_sync(conn)

    rows = conn.execute(
        "SELECT is_active, is_payment FROM transactions WHERE id IN (?, ?)", (first, second)
    ).fetchall()
    link = conn.execute("SELECT * FROM transfer_links WHERE external_ref = 'po_123'").fetchone()
    assert result["payouts_ambiguous"] == 1
    assert result["payouts_matched"] == 0
    assert [(r["is_active"], r["is_payment"]) for r in rows] == [(1, 0), (1, 0)]
    assert link["status"] == "review"
    assert link["kind"] == "processor_payout"


def test_run_sync_payout_unmatched(conn, monkeypatch) -> None:
    fake = _FakeStripe([{"data": [_payout_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    result = run_sync(conn)

    assert result["payouts_matched"] == 0
    assert result["payouts_unmatched"] == 1
    assert conn.execute("SELECT COUNT(*) FROM transfer_links").fetchone()[0] == 0


def test_run_sync_payout_resync_is_idempotent(conn, monkeypatch) -> None:
    txn_id = _seed_plaid_deposit(conn, amount_cents=9671, txn_date="2025-01-31", is_business=1)
    fake = _FakeStripe([{"data": [_payout_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    first = run_sync(conn)
    second = run_sync(conn, force=True, backfill=True)

    assert first["payouts_matched"] == 1
    assert second["payouts_matched"] == 1
    assert conn.execute("SELECT COUNT(*) FROM transfer_links").fetchone()[0] == 1
    _assert_payout_linked(conn, txn_id, "po_123")


def test_dedup_sign_normalization_abs_match(conn) -> None:
    txn_id = _seed_plaid_deposit(conn, amount_cents=5000, txn_date="2025-01-31", is_business=1)
    status = _dedup_payout_against_plaid(
        conn,
        payout_amount_cents=-5000,
        payout_date="2025-01-31",
        payout_id="po_sign_test",
    )

    assert status == "matched"
    _assert_payout_linked(conn, txn_id, "po_sign_test")


def test_stripe_balance_account_rows_are_never_payout_deposits(conn) -> None:
    stripe_account = _seed_account(
        conn, institution_name="Stripe", account_name="Stripe Balance", source="stripe", is_business=1
    )
    txn_id = uuid.uuid4().hex
    conn.execute(
        """
        INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source, is_active)
        VALUES (?, ?, ?, '2025-01-31', 'Course sale', 9671, 'stripe', 1)
        """,
        (txn_id, stripe_account, f"stripe:{txn_id}"),
    )
    conn.commit()

    status = _dedup_payout_against_plaid(
        conn, payout_amount_cents=-9671, payout_date="2025-01-31", payout_id="po_self"
    )

    assert status == "unmatched"
    assert conn.execute("SELECT is_payment FROM transactions WHERE id = ?", (txn_id,)).fetchone()[0] == 0


def _seed_legacy_deduped(conn: sqlite3.Connection, payout_id: str, *, txn_date: str, amount_cents: int) -> str:
    txn_id = _seed_plaid_deposit(
        conn,
        amount_cents=amount_cents,
        txn_date=txn_date,
        is_business=1,
        notes=f"Deduped: Stripe payout {payout_id}",
    )
    conn.execute(
        "UPDATE transactions SET is_active = 0, inactive_reason = 'stripe_legacy' WHERE id = ?", (txn_id,)
    )
    conn.commit()
    return txn_id


def test_migrate_stripe_dedup_previews_by_default_then_commits(conn) -> None:
    first = _seed_legacy_deduped(conn, "po_legacy1", txn_date="2025-01-31", amount_cents=9671)
    second = _seed_legacy_deduped(conn, "po_legacy2", txn_date="2025-02-10", amount_cents=4200)

    preview = txn_cmd.handle_transfers_migrate_stripe_dedup(
        Namespace(commit=False, reason=None, expect_plan=None), conn
    )["data"]

    assert preview["dry_run"] is True
    assert preview["legacy_count"] == 2
    assert preview["batch_id"] is None
    assert conn.execute("SELECT COUNT(*) FROM transfer_links").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM transactions WHERE is_active = 1").fetchone()[0] == 0

    with pytest.raises(Exception, match="--reason"):
        txn_cmd.handle_transfers_migrate_stripe_dedup(Namespace(commit=True, reason=None, expect_plan=None), conn)

    committed = txn_cmd.handle_transfers_migrate_stripe_dedup(
        Namespace(commit=True, reason="legacy stripe dedup", expect_plan=preview["plan_hash"]), conn
    )["data"]

    assert committed["dry_run"] is False and committed["batch_id"]
    for txn_id, payout_id in ((first, "po_legacy1"), (second, "po_legacy2")):
        row = conn.execute(
            "SELECT is_active, inactive_reason, removed_at FROM transactions WHERE id = ?", (txn_id,)
        ).fetchone()
        assert (row["is_active"], row["inactive_reason"], row["removed_at"]) == (1, None, None)
        _assert_payout_linked(conn, txn_id, payout_id)
    amounts = {r["external_ref"]: r["amount_cents"] for r in conn.execute("SELECT * FROM transfer_links")}
    assert amounts == {"po_legacy1": 9671, "po_legacy2": 4200}

    again = txn_cmd.handle_transfers_migrate_stripe_dedup(
        Namespace(commit=False, reason=None, expect_plan=None), conn
    )["data"]
    assert again["legacy_count"] == 0 and again["would_change"] == 0


def test_migrate_stripe_dedup_is_undoable(conn) -> None:
    from finance_cli.ledger_guard import undo_batch

    txn_id = _seed_legacy_deduped(conn, "po_legacy1", txn_date="2025-01-31", amount_cents=9671)
    committed = txn_cmd.handle_transfers_migrate_stripe_dedup(
        Namespace(commit=True, reason="legacy stripe dedup", expect_plan=None), conn
    )["data"]

    undo_batch(conn, committed["batch_id"], commit=True, reason="undo migrate")

    row = conn.execute(
        "SELECT is_active, inactive_reason, is_payment FROM transactions WHERE id = ?", (txn_id,)
    ).fetchone()
    assert (row["is_active"], row["inactive_reason"], row["is_payment"]) == (0, "stripe_legacy", 0)
    assert conn.execute("SELECT COUNT(*) FROM transfer_links").fetchone()[0] == 0


def test_run_sync_high_water_mark_cursor(conn, monkeypatch) -> None:
    _seed_stripe_connection(conn, sync_cursor="1738367900", last_sync_at="2020-01-01 00:00:00")
    conn.commit()

    fake = _FakeStripe(
        [
            {
                "data": [_charge_txn(created=1_738_367_915, txn_id="txn_charge_cursor")],
                "has_more": False,
            }
        ]
    )
    _patch_stripe(monkeypatch, fake)

    result = run_sync(conn)
    cursor_row = conn.execute("SELECT sync_cursor FROM stripe_connections WHERE id = 'default'").fetchone()

    assert fake.list_calls[0]["created"]["gte"] == 1_738_367_900
    assert result["max_created"] == 1_738_367_915
    assert cursor_row["sync_cursor"] == "1738367915"


def test_run_sync_cooldown_skips(conn, monkeypatch) -> None:
    _seed_stripe_connection(conn, sync_cursor="0", last_sync_at="2999-01-01 00:00:00")
    conn.commit()
    fake = _FakeStripe([{"data": [_charge_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    result = run_sync(conn)

    assert result["skipped_cooldown"] is True
    assert fake.list_calls == []


def test_run_sync_force_bypasses_cooldown(conn, monkeypatch) -> None:
    _seed_stripe_connection(conn, sync_cursor="0", last_sync_at="2999-01-01 00:00:00")
    conn.commit()
    fake = _FakeStripe([{"data": [_charge_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    result = run_sync(conn, force=True)

    assert result["skipped_cooldown"] is False
    assert len(fake.list_calls) == 1


def test_run_sync_backfill_ignores_cursor(conn, monkeypatch) -> None:
    _seed_stripe_connection(conn, sync_cursor="1739999999", last_sync_at="2020-01-01 00:00:00")
    conn.commit()
    fake = _FakeStripe([{"data": [_charge_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    run_sync(conn, backfill=True)

    assert fake.list_calls[0]["created"]["gte"] == 0


def test_run_sync_idempotent(conn, monkeypatch) -> None:
    fake = _FakeStripe([{"data": [_charge_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    first = run_sync(conn)
    second = run_sync(conn, force=True)
    rows = _txn_rows(conn)

    assert first["charges_added"] == 1
    assert first["fees_added"] == 1
    assert second["charges_added"] == 0
    assert second["fees_added"] == 0
    assert second["skipped_existing"] >= 2
    assert len(rows) == 2


def test_run_sync_unknown_reporting_category_skipped(conn, monkeypatch, caplog) -> None:
    fake = _FakeStripe(
        [
            {
                "data": [
                    {
                        "id": "txn_unknown_1",
                        "created": 1_738_368_000,
                        "currency": "usd",
                        "reporting_category": "mystery",
                        "type": "adjustment",
                        "amount": 100,
                        "fee": 0,
                        "description": "Unknown event",
                        "source": {"id": "src_1"},
                    }
                ],
                "has_more": False,
            }
        ]
    )
    _patch_stripe(monkeypatch, fake)

    with caplog.at_level("WARNING"):
        result = run_sync(conn)

    assert result["skipped_unknown_type"] == 1


def test_run_sync_non_usd_skipped(conn, monkeypatch, caplog) -> None:
    fake = _FakeStripe(
        [
            {
                "data": [
                    _charge_txn(txn_id="txn_eur", currency="eur", amount=5000, fee=100),
                ],
                "has_more": False,
            }
        ]
    )
    _patch_stripe(monkeypatch, fake)

    with caplog.at_level("WARNING"):
        result = run_sync(conn)

    assert result["skipped_non_usd"] == 1
    assert len(_txn_rows(conn)) == 0


def test_run_sync_payout_personal_account_matched_and_linked(conn, monkeypatch) -> None:
    txn_id = _seed_plaid_deposit(conn, amount_cents=9671, txn_date="2025-01-31", is_business=0)
    fake = _FakeStripe([{"data": [_payout_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    result = run_sync(conn)

    assert result["payouts_matched"] == 1
    assert result["payouts_unmatched"] == 0
    _assert_payout_linked(conn, txn_id, "po_123")


def test_run_sync_payout_pdf_ingested_deposit_matched_and_linked(conn, monkeypatch) -> None:
    txn_id = _seed_plaid_deposit(
        conn, amount_cents=9671, txn_date="2025-01-31", is_business=0, source="pdf_import"
    )
    fake = _FakeStripe([{"data": [_payout_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    result = run_sync(conn)

    assert result["payouts_matched"] == 1
    _assert_payout_linked(conn, txn_id, "po_123")


def test_dedup_date_window_uses_transfer_lag(conn) -> None:
    # Default transfers.config lag_days is 5: 4 days apart links, 6 days apart does not.
    txn_id = _seed_plaid_deposit(conn, amount_cents=1000, txn_date="2025-01-05", is_business=1)
    status = _dedup_payout_against_plaid(
        conn,
        payout_amount_cents=-1000,
        payout_date="2025-01-01",
        payout_id="po_window",
    )

    assert status == "matched"
    _assert_payout_linked(conn, txn_id, "po_window")

    txn_id_far = _seed_plaid_deposit(conn, amount_cents=2000, txn_date="2025-01-07", is_business=1)
    status_far = _dedup_payout_against_plaid(
        conn,
        payout_amount_cents=-2000,
        payout_date="2025-01-01",
        payout_id="po_window_far",
    )

    row_far = conn.execute(
        "SELECT is_active, is_payment FROM transactions WHERE id = ?", (txn_id_far,)
    ).fetchone()
    assert status_far == "unmatched"
    assert (row_far["is_active"], row_far["is_payment"]) == (1, 0)
    assert conn.execute("SELECT COUNT(*) AS n FROM transfer_links WHERE external_ref = 'po_window_far'").fetchone()["n"] == 0


def test_run_sync_auto_creates_business_stripe_balance_account(conn, monkeypatch) -> None:
    fake = _FakeStripe([{"data": [_charge_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    run_sync(conn)

    account = conn.execute(
        """
        SELECT institution_name, account_name, source, is_business
          FROM accounts
         WHERE institution_name = 'Stripe' AND account_name = 'Stripe Balance'
        """
    ).fetchone()
    assert account is not None
    assert account["source"] == "stripe"
    assert int(account["is_business"] or 0) == 1


def test_schedule_c_e2e_after_stripe_sync(conn, monkeypatch) -> None:
    fake = _FakeStripe([{"data": [_charge_txn(amount=10_000, fee=300)], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    run_sync(conn)

    _seed_schedule_map(conn, "Cost of Goods Sold", "42")
    conn.commit()

    snapshot = _schedule_c_snapshot(
        conn,
        start=date(2025, 1, 1),
        end=date(2025, 12, 31),
        tax_year=2025,
    )

    assert snapshot["line_1_gross_receipts_cents"] == 10_000
    assert snapshot["line_4_cogs_cents"] == 300


def test_run_sync_raises_when_not_configured(conn, monkeypatch) -> None:
    monkeypatch.delenv("STRIPE_API_KEY", raising=False)
    monkeypatch.setattr("finance_cli.stripe_client._has_stripe_sdk", lambda: True)

    with pytest.raises(StripeUnavailableError):
        run_sync(conn)


def _stripe_cost_rows(conn: sqlite3.Connection) -> list[tuple[str, str, int, int]]:
    rows = conn.execute(
        "SELECT provider, operation, cost_usd6, cost_known FROM cost_ledger ORDER BY id"
    ).fetchall()
    return [(r["provider"], r["operation"], r["cost_usd6"], r["cost_known"]) for r in rows]


def test_link_connection_records_account_retrieve_call(conn, monkeypatch) -> None:
    from finance_cli.stripe_client import link_connection

    _patch_stripe(monkeypatch, _FakeStripe([]))

    link_connection(conn)

    assert _stripe_cost_rows(conn) == [("stripe", "account_retrieve", 0, 1)]


def test_balance_status_records_balance_retrieve_call(conn, monkeypatch) -> None:
    from finance_cli.stripe_client import balance_status

    _patch_stripe(monkeypatch, _FakeStripe([]))

    result = balance_status(conn)

    assert result == {"available_cents": 0, "pending_cents": 0}
    assert _stripe_cost_rows(conn) == [("stripe", "balance_retrieve", 0, 1)]


def test_run_sync_records_one_ledger_row_per_api_call(conn, monkeypatch) -> None:
    fake = _FakeStripe(
        [
            {"data": [_charge_txn(txn_id="txn_page_1", created=1_738_368_000)], "has_more": True},
            {"data": [_charge_txn(txn_id="txn_page_2", created=1_738_368_500)], "has_more": False},
        ]
    )
    _patch_stripe(monkeypatch, fake)

    result = run_sync(conn)

    assert result["charges_added"] == 2
    assert len(fake.list_calls) == 2
    assert _stripe_cost_rows(conn) == [
        ("stripe", "account_retrieve", 0, 1),
        ("stripe", "balance_transactions_list", 0, 1),
        ("stripe", "balance_transactions_list", 0, 1),
    ]


def test_balance_status_survives_ledger_failure(conn, monkeypatch) -> None:
    from finance_cli import cost_tracking
    from finance_cli.stripe_client import balance_status

    _patch_stripe(monkeypatch, _FakeStripe([]))

    def _boom(*args, **kwargs):
        raise RuntimeError("ledger boom")

    monkeypatch.setattr(cost_tracking, "record_cost", _boom)
    monkeypatch.setattr(cost_tracking, "_record_cost_strict", _boom)

    assert balance_status(conn) == {"available_cents": 0, "pending_cents": 0}
    assert _stripe_cost_rows(conn) == []


def test_run_sync_survives_ledger_failure(conn, monkeypatch) -> None:
    from finance_cli import cost_tracking

    fake = _FakeStripe([{"data": [_charge_txn()], "has_more": False}])
    _patch_stripe(monkeypatch, fake)

    def _boom(*args, **kwargs):
        raise RuntimeError("ledger boom")

    monkeypatch.setattr(cost_tracking, "record_cost", _boom)
    monkeypatch.setattr(cost_tracking, "_record_cost_strict", _boom)

    result = run_sync(conn)

    assert result["charges_added"] == 1
    assert len(_txn_rows(conn)) == 2
    assert _stripe_cost_rows(conn) == []


def test_run_sync_first_sync_mid_page_failure_preserves_cost_ledger_rows(conn, monkeypatch) -> None:
    from finance_cli.stripe_client import StripeSyncError

    fake = _FakeStripe(
        [
            {"data": [_charge_txn(txn_id="txn_page_1", created=1_738_368_000)], "has_more": True},
        ]
    )
    real_list = fake._list

    def _list_fail_on_second_page(**kwargs):
        if kwargs.get("starting_after"):
            raise RuntimeError("page 2 network failure")
        return real_list(**kwargs)

    fake.BalanceTransaction = SimpleNamespace(list=_list_fail_on_second_page)
    _patch_stripe(monkeypatch, fake)

    with pytest.raises(StripeSyncError, match="page 2 network failure"):
        run_sync(conn)

    assert _stripe_cost_rows(conn) == [
        ("stripe", "account_retrieve", 0, 1),
        ("stripe", "balance_transactions_list", 0, 1),
        ("stripe", "balance_transactions_list", 0, 1),
    ]
