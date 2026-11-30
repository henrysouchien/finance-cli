"""dedup.provider_identity_transfer: a dedup survivor adopts the retired Plaid row's identity, undoably."""

from __future__ import annotations

import uuid
from pathlib import Path

import pytest

from finance_cli.db import connect, initialize_database
from finance_cli.dedup import provider_identity_transfer
from finance_cli.ledger_guard import LedgerPlan, LedgerRowChange, commit_plan, undo_batch
from finance_cli.plaid_client import apply_sync_updates

ACCOUNTS = [{"account_id": "plaid_acct_1", "name": "Checking", "type": "depository", "subtype": "checking", "mask": "1234"}]


def _tx(txn_id: str, *, pending_of: str | None = None, amount: float = 12.34, day: str = "2025-02-10") -> dict:
    tx = {
        "transaction_id": txn_id,
        "account_id": "plaid_acct_1",
        "date": day,
        "amount": amount,
        "name": "CORNER CAFE",
        "pending": pending_of is None,
        "personal_finance_category": {"primary": "FOOD_AND_DRINK", "detailed": "FOOD_AND_DRINK_COFFEE"},
    }
    if pending_of is not None:
        tx["pending_transaction_id"] = pending_of
    return tx


@pytest.fixture()
def world(tmp_path: Path):
    """A pending Plaid row P1 and a reviewed statement row for the same charge on the same account."""
    path = tmp_path / "finance.db"
    initialize_database(path)
    with connect(path) as conn:
        conn.execute(
            "INSERT INTO plaid_items (id, plaid_item_id, institution_name, access_token_ref, status, consented_products, sync_cursor)"
            " VALUES (?, 'item_dedup', 'Test Bank', 'secret/ref', 'active', '[\"transactions\"]', NULL)",
            (uuid.uuid4().hex,),
        )
        conn.commit()
        item = conn.execute("SELECT * FROM plaid_items WHERE plaid_item_id = 'item_dedup'").fetchone()
        apply_sync_updates(conn, item, [_tx("P1")], [], [], ACCOUNTS, next_cursor="c0")
        plaid_row = dict(conn.execute("SELECT * FROM transactions WHERE plaid_txn_id = 'P1'").fetchone())
        conn.execute(
            "INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source, use_type, notes, is_reviewed)"
            " VALUES ('stmt1', ?, 'pdf:test:abc:0', '2025-02-10', 'CORNER CAFE #12', -1234, 'pdf_import', 'Business', 'client lunch', 1)",
            (plaid_row["account_id"],),
        )
        conn.commit()
        yield conn, item


def _row(conn, txn_id: str) -> dict:
    return dict(conn.execute("SELECT * FROM transactions WHERE id = ?", (txn_id,)).fetchone())


def _retire_into_survivor(conn, survivor: dict, retired: dict) -> str:
    """The consumer's shape: one ledger batch, the retired row (deactivated + released) before the survivor."""
    retired_new, survivor_new = provider_identity_transfer(survivor, retired)
    retire = {"is_active": 0, "inactive_reason": "dedup", "removed_at": "2025-02-11 00:00:00", **retired_new}
    plan = LedgerPlan(
        op="test.dedup-identity",
        reason="test",
        rows=[
            LedgerRowChange(table_name="transactions", row_pk=retired["id"], old={k: retired[k] for k in retire}, new=retire),
            LedgerRowChange(table_name="transactions", row_pk=survivor["id"], old={k: survivor[k] for k in survivor_new}, new=survivor_new),
        ],
    )
    return commit_plan(conn, plan, reuse_backup_minutes=0)["batch_id"]


def test_survivor_adopts_the_plaid_identity_in_one_batch_and_undo_restores_both(world) -> None:
    conn, _item = world
    plaid_row = dict(conn.execute("SELECT * FROM transactions WHERE plaid_txn_id = 'P1'").fetchone())
    before = {"plaid": plaid_row, "stmt": _row(conn, "stmt1")}

    batch_id = _retire_into_survivor(conn, before["stmt"], plaid_row)

    stmt, retired = _row(conn, "stmt1"), _row(conn, plaid_row["id"])
    assert (stmt["plaid_txn_id"], stmt["raw_plaid_json"]) == ("P1", plaid_row["raw_plaid_json"])
    assert (retired["plaid_txn_id"], retired["raw_plaid_json"], retired["is_active"], retired["inactive_reason"]) == (None, None, 0, "dedup")

    undo_batch(conn, batch_id, commit=True, reason="test undo", reuse_backup_minutes=0)

    after = {"plaid": _row(conn, plaid_row["id"]), "stmt": _row(conn, "stmt1")}
    volatile = {"updated_at"}
    assert {s: {k: v for k, v in r.items() if k not in volatile} for s, r in after.items()} == {
        s: {k: v for k, v in r.items() if k not in volatile} for s, r in before.items()
    }


def test_the_posted_transaction_then_lands_on_the_survivor_once(world) -> None:
    conn, item = world
    plaid_row = dict(conn.execute("SELECT * FROM transactions WHERE plaid_txn_id = 'P1'").fetchone())
    _retire_into_survivor(conn, _row(conn, "stmt1"), plaid_row)

    apply_sync_updates(conn, item, [_tx("T1", pending_of="P1", amount=15.0, day="2025-02-12")], [], [{"transaction_id": "P1"}], ACCOUNTS, next_cursor="c1")
    conn.commit()

    active = [dict(r) for r in conn.execute("SELECT * FROM transactions WHERE is_active = 1")]
    assert [r["id"] for r in active] == ["stmt1"]
    (stmt,) = active
    assert (stmt["plaid_txn_id"], stmt["amount_cents"], stmt["date"]) == ("T1", -1500, "2025-02-12")
    assert (stmt["use_type"], stmt["notes"], stmt["is_reviewed"], stmt["dedupe_key"]) == ("Business", "client lunch", 1, "pdf:test:abc:0")
    assert _row(conn, plaid_row["id"])["plaid_txn_id"] is None


def test_a_survivor_with_another_plaid_id_is_refused(world) -> None:
    conn, _item = world
    plaid_row = dict(conn.execute("SELECT * FROM transactions WHERE plaid_txn_id = 'P1'").fetchone())
    with pytest.raises(ValueError, match="already carries Plaid id"):
        provider_identity_transfer({**_row(conn, "stmt1"), "plaid_txn_id": "OTHER"}, plaid_row)
    assert provider_identity_transfer(_row(conn, "stmt1"), _row(conn, "stmt1")) == ({}, {})
