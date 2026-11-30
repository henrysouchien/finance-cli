"""Plaid pending→posted: the posted transaction re-keys the pending row in place (PLAID-PENDING-POSTED-REKEY)."""

from __future__ import annotations

import json
import uuid
from pathlib import Path

import pytest

from finance_cli.db import connect, initialize_database
from finance_cli.plaid_client import apply_sync_updates

ACCOUNTS = [{"account_id": "plaid_acct_1", "name": "Checking", "type": "depository", "subtype": "checking", "mask": "1234"}]


def _tx(txn_id: str, *, pending_of: str | None = None, pending: bool = False, amount: float = 12.34, day: str = "2025-02-10") -> dict:
    tx = {
        "transaction_id": txn_id,
        "account_id": "plaid_acct_1",
        "date": day,
        "amount": amount,
        "name": "CORNER CAFE",
        "merchant_name": "Corner Cafe",
        "payment_channel": "in store",
        "pending": pending,
        "personal_finance_category": {"primary": "FOOD_AND_DRINK", "detailed": "FOOD_AND_DRINK_COFFEE"},
    }
    if pending_of is not None:
        tx["pending_transaction_id"] = pending_of
    return tx


@pytest.fixture()
def db(tmp_path: Path):
    path = tmp_path / "finance.db"
    initialize_database(path)
    with connect(path) as conn:
        conn.execute(
            "INSERT INTO plaid_items (id, plaid_item_id, institution_name, access_token_ref, status, consented_products, sync_cursor)"
            " VALUES (?, 'item_rekey', 'Test Bank', 'secret/ref', 'active', '[\"transactions\"]', NULL)",
            (uuid.uuid4().hex,),
        )
        conn.commit()
        item = conn.execute("SELECT * FROM plaid_items WHERE plaid_item_id = 'item_rekey'").fetchone()
        yield conn, item


def _sync(conn, item, added=(), modified=(), removed=()) -> dict:
    counts = apply_sync_updates(conn, item, list(added), list(modified), [{"transaction_id": r} for r in removed], ACCOUNTS, next_cursor="c")
    conn.commit()
    return counts


def _rows(conn) -> list[dict]:
    return [dict(r) for r in conn.execute("SELECT * FROM transactions ORDER BY created_at, id")]


def _user_edit_pending(conn, item) -> dict:
    """A pending charge the user has categorised, typed, annotated and reviewed."""
    _sync(conn, item, added=[_tx("P1", pending=True)])
    category_id = conn.execute("SELECT id FROM categories ORDER BY name LIMIT 1").fetchone()[0]
    conn.execute(
        "UPDATE transactions SET category_id = ?, category_source = 'user', use_type = 'Business', notes = 'client lunch',"
        " is_reviewed = 1 WHERE plaid_txn_id = 'P1'",
        (category_id,),
    )
    conn.commit()
    return dict(conn.execute("SELECT * FROM transactions WHERE plaid_txn_id = 'P1'").fetchone())


_USER_FIELDS = ("id", "category_id", "category_source", "use_type", "notes", "is_reviewed")


def test_posted_rekeys_the_pending_row_in_place_and_the_paired_removed_matches_nothing(db) -> None:
    conn, item = db
    before = _user_edit_pending(conn, item)

    counts = _sync(conn, item, added=[_tx("T1", pending_of="P1", amount=15.0, day="2025-02-12")], removed=["P1"])

    (row,) = _rows(conn)
    assert {k: row[k] for k in _USER_FIELDS} == {k: before[k] for k in _USER_FIELDS}
    assert (row["plaid_txn_id"], row["dedupe_key"], row["amount_cents"], row["date"]) == ("T1", "plaid:T1", -1500, "2025-02-12")
    assert (row["is_active"], row["inactive_reason"], row["removed_at"]) == (1, None, None)
    assert (counts["added"], counts["modified"], counts["removed"], counts["skipped"]) == (0, 1, 0, 1)


def test_removed_in_a_later_batch_is_a_no_op(db) -> None:
    conn, item = db
    _user_edit_pending(conn, item)
    _sync(conn, item, added=[_tx("T1", pending_of="P1")])

    counts = _sync(conn, item, removed=["P1"])

    (row,) = _rows(conn)
    assert (row["plaid_txn_id"], row["is_active"], row["inactive_reason"]) == ("T1", 1, None)
    assert (counts["removed"], counts["skipped"]) == (0, 1)


def test_removed_before_the_posted_transaction_reactivates_the_same_row(db) -> None:
    conn, item = db
    before = _user_edit_pending(conn, item)
    _sync(conn, item, removed=["P1"])
    assert _rows(conn)[0]["inactive_reason"] == "plaid_removed"

    counts = _sync(conn, item, added=[_tx("T1", pending_of="P1")])

    (row,) = _rows(conn)
    assert {k: row[k] for k in _USER_FIELDS} == {k: before[k] for k in _USER_FIELDS}
    assert (row["plaid_txn_id"], row["is_active"], row["inactive_reason"], row["removed_at"]) == ("T1", 1, None, None)
    assert counts["would_reactivate"] == 1


@pytest.mark.parametrize("reason", ["user", "dedup", "split_parent"])
def test_posted_never_resurrects_a_pending_row_inactive_for_a_blocking_reason(db, reason: str) -> None:
    conn, item = db
    _user_edit_pending(conn, item)
    conn.execute("UPDATE transactions SET is_active = 0, inactive_reason = ?, removed_at = '2025-02-11 00:00:00' WHERE plaid_txn_id = 'P1'", (reason,))
    conn.commit()

    counts = _sync(conn, item, added=[_tx("T1", pending_of="P1")], removed=["P1"])

    (row,) = _rows(conn)
    assert (row["plaid_txn_id"], row["is_active"], row["inactive_reason"]) == ("T1", 0, reason)
    assert counts["reactivation_blocked"] == 1 and counts["added"] == 0


def test_posted_id_that_already_has_a_row_keeps_the_ordinary_update(db) -> None:
    conn, item = db
    _sync(conn, item, added=[_tx("P1", pending=True), _tx("T1", amount=20.0)])

    _sync(conn, item, modified=[_tx("T1", pending_of="P1", amount=21.0)])

    rows = {r["plaid_txn_id"]: r for r in _rows(conn)}
    assert set(rows) == {"P1", "T1"}
    assert rows["T1"]["amount_cents"] == -2100 and rows["P1"]["amount_cents"] == -1234


def test_ordinary_sync_without_pending_ids_is_unchanged(db) -> None:
    conn, item = db
    added = _sync(conn, item, added=[_tx("A1"), _tx("B1", amount=3.0), _tx("C1", pending_of="UNKNOWN", amount=4.0)])
    modified = _sync(conn, item, modified=[_tx("A1", amount=13.0)])
    removed = _sync(conn, item, removed=["B1"])

    rows = {r["plaid_txn_id"]: r for r in _rows(conn)}
    assert set(rows) == {"A1", "B1", "C1"}
    assert rows["A1"]["amount_cents"] == -1300 and rows["A1"]["dedupe_key"] == "plaid:A1"
    assert (rows["B1"]["is_active"], rows["B1"]["inactive_reason"]) == (0, "plaid_removed")
    assert (rows["C1"]["is_active"], rows["C1"]["dedupe_key"]) == (1, "plaid:C1")
    assert (added["added"], modified["modified"], removed["removed"]) == (3, 1, 1)


def _link(conn, plaid_txn_id: str) -> str | None:
    raw = conn.execute("SELECT raw_plaid_json FROM transactions WHERE plaid_txn_id = ?", (plaid_txn_id,)).fetchone()[0]
    return json.loads(raw).get("pending_transaction_id")


def test_posted_rows_record_the_pending_id_they_replace(db) -> None:
    conn, item = db
    _user_edit_pending(conn, item)

    _sync(conn, item, added=[_tx("T1", pending_of="P1"), _tx("T2", pending_of="NEVER-SEEN", amount=3.0), _tx("A1", amount=4.0)])

    assert (_link(conn, "T1"), _link(conn, "T2"), _link(conn, "A1")) == ("P1", "NEVER-SEEN", None)


def test_a_later_payload_without_the_link_keeps_the_recorded_one(db) -> None:
    conn, item = db
    _user_edit_pending(conn, item)
    _sync(conn, item, added=[_tx("T1", pending_of="P1")])

    _sync(conn, item, modified=[_tx("T1", amount=13.0)])

    assert _link(conn, "T1") == "P1"


_KEPT = ("id", "plaid_txn_id", "dedupe_key", "account_id", "date", "description", "amount_cents", "category_id", "category_source",
         "use_type", "notes", "is_reviewed", "is_active", "inactive_reason", "removed_at", "is_payment", "source")


@pytest.mark.parametrize("blocked", [False, True])
def test_identical_redelivery_onto_a_user_edited_row_keeps_its_edits_and_adds_the_link(db, blocked: bool) -> None:
    """A row posted before the link was recorded gains it when Plaid re-delivers the same transaction (a backfill);
    the user's category/use_type/notes/review and lifecycle stay, and so do the provider fields, which are unchanged."""
    conn, item = db
    _sync(conn, item, added=[_tx("T1")])
    category_id = conn.execute("SELECT id FROM categories ORDER BY name LIMIT 1").fetchone()[0]
    conn.execute(
        "UPDATE transactions SET category_id = ?, category_source = 'user', use_type = 'Business', notes = 'client lunch', is_reviewed = 1"
        + (", is_active = 0, inactive_reason = 'user', removed_at = '2025-02-11 00:00:00'" if blocked else "")
        + " WHERE plaid_txn_id = 'T1'",
        (category_id,),
    )
    conn.commit()
    before = dict(conn.execute("SELECT * FROM transactions WHERE plaid_txn_id = 'T1'").fetchone())
    cents = conn.execute("SELECT SUM(amount_cents) FROM transactions WHERE is_active = 1").fetchone()[0]
    assert _link(conn, "T1") is None

    _sync(conn, item, added=[_tx("T1", pending_of="P1")])

    after = dict(conn.execute("SELECT * FROM transactions WHERE plaid_txn_id = 'T1'").fetchone())
    assert {k: after[k] for k in _KEPT} == {k: before[k] for k in _KEPT}
    assert conn.execute("SELECT SUM(amount_cents) FROM transactions WHERE is_active = 1").fetchone()[0] == cents
    assert _link(conn, "T1") == "P1"


@pytest.mark.parametrize("dry_run", [True, False])
def test_plaid_sync_reports_the_pending_row_a_posted_transaction_reactivates(tmp_path: Path, monkeypatch, capsys, dry_run: bool) -> None:
    from finance_cli.__main__ import main
    from finance_cli.tests.test_plaid_sync_logic import _insert_account_row, _mock_access_token, _mock_plaid_ready, _seed_plaid_item

    path = tmp_path / "finance.db"
    initialize_database(path)
    with connect(path) as conn:
        item = _seed_plaid_item(conn, "item_report")
        _insert_account_row(conn, account_id="local_1", plaid_account_id="plaid_acct_1", plaid_item_id="item_report", is_active=1)
        apply_sync_updates(conn, item, [_tx("P1", pending=True)], [], [{"transaction_id": "P1"}], ACCOUNTS, next_cursor="c0")
        conn.commit()
        (pending_row,) = [dict(r) for r in conn.execute("SELECT id, is_active, inactive_reason FROM transactions")]
    assert (pending_row["is_active"], pending_row["inactive_reason"]) == (0, "plaid_removed")
    _mock_plaid_ready(monkeypatch)
    _mock_access_token(monkeypatch)
    monkeypatch.setattr("finance_cli.plaid_client._create_plaid_api_client", lambda: object())
    monkeypatch.setattr(
        "finance_cli.plaid_client._fetch_sync_page",
        lambda *_a, **_kw: {"added": [_tx("T1", pending_of="P1")], "modified": [], "removed": [], "accounts": ACCOUNTS, "next_cursor": "c1", "has_more": False},
    )
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("CASHNERD_DISABLE_TELEMETRY", "1")

    assert main(["plaid", "sync", "--format", "json", *(["--dry-run"] if dry_run else [])]) == 0
    result = json.loads(capsys.readouterr().out)["data"]

    assert result["would_reactivate"] == [{"txn_id": pending_row["id"], "reason": "plaid_removed"}]
    with connect(path) as conn:
        (row,) = [dict(r) for r in conn.execute("SELECT id, plaid_txn_id, is_active FROM transactions")]
    assert row == ({"id": pending_row["id"], "plaid_txn_id": "P1", "is_active": 0} if dry_run else {"id": pending_row["id"], "plaid_txn_id": "T1", "is_active": 1})
