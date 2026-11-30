from __future__ import annotations

import json
import sqlite3
import uuid
from argparse import Namespace
from dataclasses import replace
from pathlib import Path

import pytest

from finance_cli.categorizer import _apply_split_rule
from finance_cli.commands.txn import handle_deactivate
from finance_cli.db import connect, initialize_database
from finance_cli.dedup import (
    DedupMatch,
    DedupReport,
    apply_dedup,
    apply_same_source_dedup,
    find_same_source_duplicates,
)
from finance_cli.plaid_client import (
    PlaidConfigStatus,
    _apply_investment_transaction,
    apply_sync_updates,
    run_sync,
)
from finance_cli.user_rules import SplitRule, _empty_rules

ACCOUNTS = [
    {
        "account_id": "plaid_acct_1",
        "name": "Checking",
        "type": "depository",
        "subtype": "checking",
        "mask": "1234",
    }
]


def _plaid_tx(txn_id: str, *, amount: float = 12.34, name: str = "ORIGINAL NAME") -> dict:
    return {
        "transaction_id": txn_id,
        "account_id": "plaid_acct_1",
        "date": "2025-02-10",
        "amount": amount,
        "name": name,
        "merchant_name": name,
        "payment_channel": "in store",
        "pending": False,
        "personal_finance_category": {
            "primary": "FOOD_AND_DRINK",
            "detailed": "FOOD_AND_DRINK_COFFEE",
            "confidence_level": "HIGH",
            "version": "v2",
        },
    }


def _seed_item(conn, plaid_item_id: str = "item_guard"):
    conn.execute(
        """
        INSERT INTO plaid_items (
            id, plaid_item_id, institution_name, access_token_ref, status,
            consented_products, sync_cursor
        ) VALUES (?, ?, 'Test Bank', 'secret/ref', 'active', '["transactions"]', NULL)
        """,
        (uuid.uuid4().hex, plaid_item_id),
    )
    conn.commit()
    return conn.execute("SELECT * FROM plaid_items WHERE plaid_item_id = ?", (plaid_item_id,)).fetchone()


def _add_plaid_txn(conn, item, plaid_txn_id: str) -> str:
    apply_sync_updates(conn, item, [_plaid_tx(plaid_txn_id)], [], [], ACCOUNTS, next_cursor="c0")
    conn.commit()
    return str(
        conn.execute("SELECT id FROM transactions WHERE plaid_txn_id = ?", (plaid_txn_id,)).fetchone()["id"]
    )


def _row(conn, txn_id: str) -> sqlite3.Row:
    return conn.execute("SELECT * FROM transactions WHERE id = ?", (txn_id,)).fetchone()


def _insert_manual_account(conn, account_id: str = "acct_manual") -> None:
    conn.execute(
        """
        INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending)
        VALUES (?, 'Test Bank', 'Test Card', 'credit_card', '1234')
        """,
        (account_id,),
    )


def _insert_txn(
    conn,
    txn_id: str,
    *,
    account_id: str,
    source: str = "csv_import",
    description: str = "ACME COFFEE",
    amount_cents: int = -500,
    date: str = "2026-01-10",
    created_at: str | None = None,
) -> None:
    conn.execute(
        """
        INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, COALESCE(?, datetime('now')))
        """,
        (txn_id, account_id, f"dedupe:{txn_id}", date, description, amount_cents, source, created_at),
    )


def _mock_ready(monkeypatch) -> None:
    monkeypatch.setattr(
        "finance_cli.plaid_client.config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )


@pytest.fixture()
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "finance.db"
    initialize_database(path)
    return path


# ---------------------------------------------------------------------------
# Every deactivation site stamps inactive_reason
# ---------------------------------------------------------------------------


def test_txn_deactivate_stamps_user(db_path: Path) -> None:
    with connect(db_path) as conn:
        _insert_manual_account(conn)
        _insert_txn(conn, "t_user", account_id="acct_manual", source="manual")
        conn.commit()
        result = handle_deactivate(Namespace(id="t_user", dry_run=False), conn)
        assert result["data"]["deactivated"] is True
        row = _row(conn, "t_user")
    assert row["is_active"] == 0
    assert row["inactive_reason"] == "user"
    assert row["removed_at"] is not None


def test_apply_dedup_stamps_dedup(db_path: Path) -> None:
    with connect(db_path) as conn:
        _insert_manual_account(conn)
        _insert_txn(conn, "keep", account_id="acct_manual", source="plaid")
        _insert_txn(conn, "lose", account_id="acct_manual", source="csv_import")
        conn.commit()
        report = DedupReport(
            matches=[
                DedupMatch(
                    keep_id="keep",
                    remove_id="lose",
                    sources=("plaid", "csv_import"),
                    date="2026-01-10",
                    amount_cents=-500,
                    match_type="exact",
                )
            ],
            scan_count=2,
        )
        assert apply_dedup(conn, report) == 1
        lose = _row(conn, "lose")
        keep = _row(conn, "keep")
    assert lose["is_active"] == 0
    assert lose["inactive_reason"] == "dedup"
    assert keep["is_active"] == 1
    assert keep["inactive_reason"] is None


def test_apply_same_source_dedup_stamps_dedup(db_path: Path) -> None:
    with connect(db_path) as conn:
        _insert_manual_account(conn)
        _insert_txn(
            conn, "ss_keep", account_id="acct_manual", description="BILL PAYMENT",
            amount_cents=-10800, created_at="2026-02-22 17:05:00",
        )
        _insert_txn(
            conn, "ss_dup", account_id="acct_manual", description="BILL PAYMENT",
            amount_cents=-10800, created_at="2026-02-22 17:06:00",
        )
        conn.commit()
        groups = find_same_source_duplicates(conn)
        assert len(groups) == 1
        deactivated, rejected = apply_same_source_dedup(conn, ["ss_dup"], {"ss_dup"}, groups)
        assert (deactivated, rejected) == (1, [])
        dup = _row(conn, "ss_dup")
    assert dup["is_active"] == 0
    assert dup["inactive_reason"] == "dedup"


def test_split_parent_deactivation_stamps_split_parent(db_path: Path) -> None:
    rules = replace(
        _empty_rules(),
        split_rules=[
            SplitRule(
                match_category=None,
                match_keywords=["split me"],
                business_pct=50.0,
                business_category="Dining",
                personal_category="Groceries",
                note="50/50",
                rule_index=0,
            )
        ],
    )
    with connect(db_path) as conn:
        _insert_manual_account(conn)
        for name in ("Dining", "Groceries"):
            conn.execute("INSERT INTO categories (id, name) VALUES (?, ?)", (uuid.uuid4().hex, name))
        _insert_txn(conn, "parent", account_id="acct_manual", source="manual", description="SPLIT ME CAFE", amount_cents=-1001)
        conn.commit()
        _apply_split_rule(conn, "parent", rules)
        conn.commit()
        parent = _row(conn, "parent")
        children = conn.execute(
            "SELECT id, is_active, inactive_reason FROM transactions WHERE parent_transaction_id = 'parent'"
        ).fetchall()
    assert parent["is_active"] == 0
    assert parent["inactive_reason"] == "split_parent"
    assert parent["split_group_id"]
    assert len(children) == 2
    assert all(child["is_active"] == 1 and child["inactive_reason"] is None for child in children)


def test_plaid_removal_stamps_plaid_removed_and_preserves_other_reasons(db_path: Path) -> None:
    with connect(db_path) as conn:
        item = _seed_item(conn)
        plain_id = _add_plaid_txn(conn, item, "p_plain")
        user_id = _add_plaid_txn(conn, item, "p_user")
        conn.execute(
            "UPDATE transactions SET is_active = 0, inactive_reason = 'user' WHERE id = ?", (user_id,)
        )
        conn.commit()
        counts = apply_sync_updates(
            conn, item, [], [], [{"transaction_id": "p_plain"}, {"transaction_id": "p_user"}],
            ACCOUNTS, next_cursor="c1",
        )
        conn.commit()
        plain = _row(conn, plain_id)
        user = _row(conn, user_id)
    assert counts["removed"] == 2
    assert plain["is_active"] == 0
    assert plain["inactive_reason"] == "plaid_removed"
    assert plain["removed_at"] is not None
    assert user["inactive_reason"] == "user"


# ---------------------------------------------------------------------------
# Replay never resurrects user/dedup/split/stripe rows
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("reason", ["user", "dedup", "split_parent", "stripe_legacy"])
def test_replay_keeps_blocked_reason_inactive_and_refreshes_raw_fields(db_path: Path, reason: str) -> None:
    plaid_txn_id = f"p_{reason}"
    with connect(db_path) as conn:
        item = _seed_item(conn)
        txn_id = _add_plaid_txn(conn, item, plaid_txn_id)
        conn.execute(
            "UPDATE transactions SET is_active = 0, inactive_reason = ?, removed_at = '2025-03-01 00:00:00' WHERE id = ?",
            (reason, txn_id),
        )
        conn.commit()

        counts = apply_sync_updates(
            conn, item, [], [_plaid_tx(plaid_txn_id, amount=99.99, name="REFRESHED NAME")], [],
            ACCOUNTS, next_cursor="c2",
        )
        conn.commit()
        row = _row(conn, txn_id)

    assert counts["reactivation_blocked"] == 1
    assert counts["modified"] == 0
    assert row["is_active"] == 0
    assert row["inactive_reason"] == reason
    assert row["removed_at"] == "2025-03-01 00:00:00"
    assert row["description"] == "REFRESHED NAME"
    assert row["amount_cents"] == -9999
    assert json.loads(row["raw_plaid_json"])  # refreshed raw payload still present
    assert "REFRESHED NAME" in row["raw_plaid_json"]
    assert row["source"] == "plaid"


def test_replay_added_mode_also_blocked(db_path: Path) -> None:
    with connect(db_path) as conn:
        item = _seed_item(conn)
        txn_id = _add_plaid_txn(conn, item, "p_added_mode")
        conn.execute("UPDATE transactions SET is_active = 0, inactive_reason = 'dedup' WHERE id = ?", (txn_id,))
        conn.commit()
        counts = apply_sync_updates(conn, item, [_plaid_tx("p_added_mode")], [], [], ACCOUNTS, next_cursor="c2")
        conn.commit()
        row = _row(conn, txn_id)
    assert counts["added"] == 0
    assert counts["reactivation_blocked"] == 1
    assert row["is_active"] == 0
    assert row["inactive_reason"] == "dedup"


def test_replay_blocks_row_with_split_children_even_when_reason_null(db_path: Path) -> None:
    with connect(db_path) as conn:
        item = _seed_item(conn)
        parent_id = _add_plaid_txn(conn, item, "p_split_null")
        conn.execute("UPDATE transactions SET is_active = 0, inactive_reason = NULL WHERE id = ?", (parent_id,))
        conn.execute(
            """
            INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source,
                                      parent_transaction_id, split_group_id)
            SELECT 'child_1', account_id, 'split:child_1', date, description, -600, 'plaid', id, 'grp'
              FROM transactions WHERE id = ?
            """,
            (parent_id,),
        )
        conn.commit()
        counts = apply_sync_updates(
            conn, item, [], [_plaid_tx("p_split_null", name="REFRESHED")], [], ACCOUNTS, next_cursor="c2"
        )
        conn.commit()
        row = _row(conn, parent_id)
    assert counts["reactivation_blocked"] == 1
    assert row["is_active"] == 0
    assert row["inactive_reason"] == "split_parent"
    assert row["description"] == "REFRESHED"


def test_plaid_removed_row_reactivates(db_path: Path) -> None:
    with connect(db_path) as conn:
        item = _seed_item(conn)
        txn_id = _add_plaid_txn(conn, item, "p_gone")
        apply_sync_updates(conn, item, [], [], [{"transaction_id": "p_gone"}], ACCOUNTS, next_cursor="c1")
        conn.commit()
        removed = _row(conn, txn_id)
        assert removed["is_active"] == 0
        assert removed["inactive_reason"] == "plaid_removed"

        counts = apply_sync_updates(
            conn, item, [], [_plaid_tx("p_gone", name="BACK AGAIN")], [], ACCOUNTS, next_cursor="c2"
        )
        conn.commit()
        row = _row(conn, txn_id)
    assert counts["reactivation_blocked"] == 0
    assert counts["modified"] == 1
    assert row["is_active"] == 1
    assert row["inactive_reason"] is None
    assert row["removed_at"] is None
    assert row["description"] == "BACK AGAIN"


def test_null_reason_without_children_reactivates(db_path: Path) -> None:
    with connect(db_path) as conn:
        item = _seed_item(conn)
        txn_id = _add_plaid_txn(conn, item, "p_null")
        conn.execute("UPDATE transactions SET is_active = 0, inactive_reason = NULL WHERE id = ?", (txn_id,))
        conn.commit()
        counts = apply_sync_updates(conn, item, [], [_plaid_tx("p_null")], [], ACCOUNTS, next_cursor="c2")
        conn.commit()
        row = _row(conn, txn_id)
    assert counts["reactivation_blocked"] == 0
    assert row["is_active"] == 1


def test_blocked_replay_respects_protected_category_source(db_path: Path) -> None:
    with connect(db_path) as conn:
        item = _seed_item(conn)
        txn_id = _add_plaid_txn(conn, item, "p_cat")
        category_id = uuid.uuid4().hex
        conn.execute("INSERT INTO categories (id, name) VALUES (?, 'Coffee Test')", (category_id,))
        conn.execute(
            """
            UPDATE transactions
               SET is_active = 0, inactive_reason = 'user', category_id = ?, category_source = 'user'
             WHERE id = ?
            """,
            (category_id, txn_id),
        )
        conn.commit()
        apply_sync_updates(conn, item, [], [_plaid_tx("p_cat")], [], ACCOUNTS, next_cursor="c2")
        conn.commit()
        row = _row(conn, txn_id)
    assert row["category_id"] == category_id
    assert row["category_source"] == "user"
    assert row["is_active"] == 0


# ---------------------------------------------------------------------------
# run_sync(backfill=True) summary
# ---------------------------------------------------------------------------


def test_run_sync_backfill_reports_reactivation_blocked(db_path: Path, monkeypatch) -> None:
    _mock_ready(monkeypatch)
    monkeypatch.setattr(
        "finance_cli.plaid_client._get_access_token_for_item",
        lambda item, region_name=None, **kwargs: "access-token",
    )
    monkeypatch.setattr("finance_cli.plaid_client._create_plaid_api_client", lambda: object())

    def _fetch_page(client, access_token, cursor, days_requested, db_path_or_conn=None, item_id=None):
        del client, access_token, cursor, days_requested, db_path_or_conn, item_id
        return {
            "added": [_plaid_tx("bf_user"), _plaid_tx("bf_gone"), _plaid_tx("bf_dedup")],
            "modified": [],
            "removed": [],
            "accounts": ACCOUNTS,
            "next_cursor": "cursor_bf",
            "has_more": False,
        }

    monkeypatch.setattr("finance_cli.plaid_client._fetch_sync_page", _fetch_page)

    with connect(db_path) as conn:
        item = _seed_item(conn)
        user_id = _add_plaid_txn(conn, item, "bf_user")
        gone_id = _add_plaid_txn(conn, item, "bf_gone")
        dedup_id = _add_plaid_txn(conn, item, "bf_dedup")
        conn.execute("UPDATE transactions SET is_active = 0, inactive_reason = 'user' WHERE id = ?", (user_id,))
        conn.execute("UPDATE transactions SET is_active = 0, inactive_reason = 'plaid_removed' WHERE id = ?", (gone_id,))
        conn.execute("UPDATE transactions SET is_active = 0, inactive_reason = 'dedup' WHERE id = ?", (dedup_id,))
        conn.commit()

        out = run_sync(conn, item_id="item_guard", backfill=True)

        assert out["items_synced"] == 1
        assert out["reactivation_blocked"] == 2
        assert out["items"][0]["reactivation_blocked"] == 2
        assert _row(conn, user_id)["is_active"] == 0
        assert _row(conn, dedup_id)["is_active"] == 0
        gone = _row(conn, gone_id)
        assert gone["is_active"] == 1
        assert gone["inactive_reason"] is None
        assert gone["removed_at"] is None


def test_run_sync_zero_items_includes_reactivation_blocked_key(db_path: Path, monkeypatch) -> None:
    _mock_ready(monkeypatch)
    monkeypatch.setattr("finance_cli.plaid_client._create_plaid_api_client", lambda: object())
    with connect(db_path) as conn:
        out = run_sync(conn)
    assert out["items_requested"] == 0
    assert out["reactivation_blocked"] == 0


# ---------------------------------------------------------------------------
# Investment feed guard
# ---------------------------------------------------------------------------


def _inv_txn(inv_id: str, *, amount: float = 25.0, name: str = "Dividend payment") -> dict:
    return {
        "investment_transaction_id": inv_id,
        "account_id": "plaid_inv_1",
        "security_id": None,
        "date": "2025-03-01",
        "name": name,
        "amount": amount,
        "type": "cash",
        "subtype": "dividend",
    }


def _apply_inv(conn, item, inv: dict) -> str:
    account_map = {
        "plaid_inv_1": {"account_id": "plaid_inv_1", "name": "Brokerage", "type": "investment", "subtype": "brokerage", "mask": "9999"},
    }
    local_ids: dict[str, str | None] = {}
    return _apply_investment_transaction(conn, item, inv, {}, account_map, local_ids, consumed_crossfeed_ids=set())


@pytest.mark.parametrize("reason", ["user", "dedup", "split_parent", "stripe_legacy"])
def test_investment_feed_replay_blocked(db_path: Path, reason: str) -> None:
    with connect(db_path) as conn:
        item = _seed_item(conn)
        assert _apply_inv(conn, item, _inv_txn("inv_1")) == "added"
        txn_id = conn.execute("SELECT id FROM transactions WHERE plaid_txn_id = 'inv_1'").fetchone()["id"]
        conn.execute(
            "UPDATE transactions SET is_active = 0, inactive_reason = ?, removed_at = '2025-04-01 00:00:00' WHERE id = ?",
            (reason, txn_id),
        )
        conn.commit()
        status = _apply_inv(conn, item, _inv_txn("inv_1", amount=40.0, name="Dividend refreshed"))
        row = _row(conn, txn_id)
    assert status == "reactivation_blocked"
    assert row["is_active"] == 0
    assert row["inactive_reason"] == reason
    assert row["removed_at"] == "2025-04-01 00:00:00"
    assert row["amount_cents"] == -4000
    assert "Dividend refreshed" in row["description"]


def test_investment_feed_blocks_split_children_and_reactivates_plaid_removed(db_path: Path) -> None:
    with connect(db_path) as conn:
        item = _seed_item(conn)
        _apply_inv(conn, item, _inv_txn("inv_split"))
        _apply_inv(conn, item, _inv_txn("inv_gone"))
        split_id = conn.execute("SELECT id FROM transactions WHERE plaid_txn_id = 'inv_split'").fetchone()["id"]
        gone_id = conn.execute("SELECT id FROM transactions WHERE plaid_txn_id = 'inv_gone'").fetchone()["id"]
        conn.execute("UPDATE transactions SET is_active = 0, inactive_reason = NULL WHERE id = ?", (split_id,))
        conn.execute(
            """
            INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source,
                                      parent_transaction_id)
            SELECT 'inv_child', account_id, 'split:inv_child', date, description, -100, 'plaid', id
              FROM transactions WHERE id = ?
            """,
            (split_id,),
        )
        conn.execute(
            "UPDATE transactions SET is_active = 0, inactive_reason = 'plaid_removed', removed_at = datetime('now') WHERE id = ?",
            (gone_id,),
        )
        conn.commit()

        assert _apply_inv(conn, item, _inv_txn("inv_split")) == "reactivation_blocked"
        assert _apply_inv(conn, item, _inv_txn("inv_gone")) == "modified"
        split = _row(conn, split_id)
        gone = _row(conn, gone_id)
    assert split["is_active"] == 0
    assert split["inactive_reason"] == "split_parent"
    assert gone["is_active"] == 1
    assert gone["inactive_reason"] is None
    assert gone["removed_at"] is None

def test_plaid_sync_backfill_dry_run_reports_would_reactivate_and_leaves_db_identical(
    db_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import hashlib
    import json
    from finance_cli import plaid_client
    from finance_cli.__main__ import main
    from finance_cli.sync.cli_proxy import local_sync_proxy_spec

    with connect(db_path) as conn:
        item = _seed_item(conn)
        split_id = _add_plaid_txn(conn, item, "p_dry_split")
        dedup_id = _add_plaid_txn(conn, item, "p_dry_dedup")
        removed_id = _add_plaid_txn(conn, item, "p_dry_removed")
        conn.execute(
            "UPDATE transactions SET is_active = 0, inactive_reason = 'split_parent', split_group_id = 'grp_dry' WHERE id = ?",
            (split_id,),
        )
        conn.execute(
            "UPDATE transactions SET is_active = 0, inactive_reason = 'dedup', notes = 'cross-format-dedup: kept x' WHERE id = ?",
            (dedup_id,),
        )
        conn.execute(
            "UPDATE transactions SET is_active = 0, inactive_reason = 'plaid_removed' WHERE id = ?",
            (removed_id,),
        )
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    # Verify local_sync_proxy_spec never proxies plaid.sync when dry_run=True.
    monkeypatch.setattr("finance_cli.sync.cli_proxy._using_local_sync_db", lambda: True)
    assert local_sync_proxy_spec(Namespace(command_name="plaid.sync", dry_run=True)) is None
    # Exercise the real run_sync(..., dry_run=True) savepoint + apply_sync_updates + rollback path.
    _mock_ready(monkeypatch)
    monkeypatch.setattr(plaid_client, "_create_plaid_api_client", lambda: object())
    monkeypatch.setattr(plaid_client, "_get_access_token_for_item", lambda *a, **kw: "access-sandbox-dry")
    monkeypatch.setattr(
        plaid_client,
        "_fetch_sync_page",
        lambda *_a, **_kw: {
            "added": [],
            "modified": [
                _plaid_tx("p_dry_split", name="VERIZON REFRESH"),
                _plaid_tx("p_dry_dedup", name="AMEX REFRESH"),
                _plaid_tx("p_dry_removed", name="RESURRECTED IF NOT DRY RUN"),
            ],
            "removed": [],
            "accounts": ACCOUNTS,
            "next_cursor": "cursor_dry_after",
            "has_more": False,
        },
    )

    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("CASHNERD_DISABLE_TELEMETRY", "1")

    sha_before = hashlib.sha256(db_path.read_bytes()).hexdigest()
    rc = main(["plaid", "sync", "--backfill", "--dry-run"])
    captured = capsys.readouterr().out
    sha_after = hashlib.sha256(db_path.read_bytes()).hexdigest()

    assert rc == 0
    assert sha_before == sha_after
    payload = json.loads(captured)
    assert payload["status"] == "success"
    assert payload["data"]["dry_run"] is True
    assert payload["data"]["backfill"] is True
    assert payload["data"]["would_reactivate"] == [{"txn_id": removed_id, "reason": "plaid_removed"}]
    assert payload["data"]["reactivation_blocked"] == 2
    with connect(db_path) as conn:
        assert _row(conn, removed_id)["is_active"] == 0
        assert _row(conn, split_id)["description"] != "VERIZON REFRESH"

def test_stripe_payout_dedup_links_processor_payout_and_keeps_deposit_active(db_path: Path) -> None:
    from finance_cli.stripe_client import _dedup_payout_against_plaid

    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO accounts (id, institution_name, account_name, account_type, is_business, is_active)
            VALUES ('acct_biz', 'Chase', 'Biz Checking', 'checking', 1, 1)
            """
        )
        conn.execute(
            """
            INSERT INTO transactions (id, account_id, plaid_txn_id, dedupe_key, date, description, amount_cents, source, is_active)
            VALUES ('txn_stripe_plaid', 'acct_biz', 'ptxn_stripe_1', 'plaid:ptxn_stripe_1', '2025-03-10', 'STRIPE TRANSFER', 25000, 'plaid', 1)
            """
        )
        conn.commit()
        outcome = _dedup_payout_against_plaid(
            conn,
            payout_id="po_test_1",
            payout_amount_cents=25000,
            payout_date="2025-03-10",
        )
        conn.commit()
        row = _row(conn, "txn_stripe_plaid")
        link = conn.execute(
            "SELECT kind, status, external_ref FROM transfer_links WHERE leg_a_txn_id = 'txn_stripe_plaid'"
        ).fetchone()
    assert outcome == "matched"
    assert row["is_active"] == 1
    assert row["is_payment"] == 1
    assert link is not None
    assert (link["kind"], link["status"], link["external_ref"]) == ("processor_payout", "matched", "po_test_1")
