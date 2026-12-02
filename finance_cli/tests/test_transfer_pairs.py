from __future__ import annotations

import json
import shlex
from argparse import Namespace
from datetime import date
from pathlib import Path

import pytest

from finance_cli import transfer_pairs
from finance_cli.__main__ import build_parser
from finance_cli.commands import biz_cmd, txn as txn_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.ledger_guard import undo_batch
from finance_cli.transfer_pairs import (
    detect_transfers,
    link_transfer,
    link_transfer_candidates,
    reject_transfer,
    review_transfers,
    set_transfer_config,
    unlink_transfer,
)


@pytest.fixture()
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "finance.db"
    initialize_database(path)
    return path


def _account(conn, account_id: str, account_type: str = "checking", *, name: str | None = None, is_business: int = 0) -> None:
    conn.execute(
        """
        INSERT INTO accounts (id, institution_name, account_name, account_type, is_business)
        VALUES (?, 'Test Bank', ?, ?, ?)
        """,
        (account_id, name or account_id, account_type, is_business),
    )


def _txn(
    conn,
    txn_id: str,
    account_id: str,
    day: str,
    amount_cents: int,
    description: str = "ACME TRANSFER",
    *,
    use_type: str | None = None,
    category_id: str | None = None,
    source: str = "csv_import",
) -> None:
    conn.execute(
        """
        INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source, use_type, category_id)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (txn_id, account_id, f"dk:{txn_id}", day, description, amount_cents, source, use_type, category_id),
    )


def _fetch(conn, txn_id: str):
    return conn.execute(
        """
        SELECT t.is_payment, t.is_active, t.use_type, t.category_source, c.name AS category_name
          FROM transactions t LEFT JOIN categories c ON c.id = t.category_id
         WHERE t.id = ?
        """,
        (txn_id,),
    ).fetchone()


def _links(conn, status: str | None = None):
    sql = "SELECT * FROM transfer_links"
    params: tuple = ()
    if status:
        sql += " WHERE status = ?"
        params = (status,)
    return conn.execute(sql + " ORDER BY id", params).fetchall()


def _assert_payment(conn, txn_id: str, *, use_type: str | None) -> None:
    row = _fetch(conn, txn_id)
    assert row["is_payment"] == 1
    assert row["category_name"] == "Payments & Transfers"
    assert row["category_source"] == "keyword_rule"
    assert row["use_type"] == use_type
    assert row["is_active"] == 1


def _commit(conn, **kwargs):
    return detect_transfers(conn, commit=True, reason="test", **kwargs)


def test_own_account_sweep_matches_one_to_one(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _txn(conn, "out", "chk", "2025-03-03", -250_000, "Online transfer to savings", use_type="Personal")
        _txn(conn, "in", "sav", "2025-03-04", 250_000, "Online transfer from checking", use_type="Personal")
        conn.commit()

        preview = detect_transfers(conn, "2025-01-01", "2025-12-31")
        assert preview["dry_run"] is True
        assert preview["batch_id"] is None and preview["backup_path"] is None
        assert preview["matched_count"] == 1 and preview["review_count"] == 0
        assert preview["matched"][0]["kind"] == "own_account"
        assert preview["would_change"] >= 3
        assert preview["plan_hash"].startswith("sha256:")
        assert _links(conn) == []
        assert _fetch(conn, "out")["is_payment"] == 0

        result = _commit(conn, date_from="2025-01-01", date_to="2025-12-31", expect_plan=preview["plan_hash"])
        assert result["dry_run"] is False and result["batch_id"]
        links = _links(conn, "matched")
        assert len(links) == 1
        assert (links[0]["leg_a_txn_id"], links[0]["leg_b_txn_id"], links[0]["amount_cents"]) == ("out", "in", 250_000)
        assert links[0]["kind"] == "own_account"
        _assert_payment(conn, "out", use_type="Personal")
        _assert_payment(conn, "in", use_type="Personal")

        again = detect_transfers(conn, "2025-01-01", "2025-12-31")
        assert again["would_change"] == 0 and again["matched_count"] == 0


def test_card_payment_matches_credit_card_leg(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "card", "credit_card")
        _txn(conn, "pay", "chk", "2025-04-10", -41_233, "Whatever autopay")
        _txn(conn, "credit", "card", "2025-04-11", 41_233, "Statement credit")
        conn.commit()
        _commit(conn, date_from="2025-04-01", date_to="2025-04-30")
        link = _links(conn, "matched")[0]
        assert link["kind"] == "card_payment"
        _assert_payment(conn, "pay", use_type=None)
        _assert_payment(conn, "credit", use_type=None)


def test_a_card_credit_the_issuer_labels_a_purchase_category_is_no_card_payment(db_path: Path, monkeypatch) -> None:
    # ImportCheck: a store purchase on checking and an unrelated shoe refund on the card share an amount.
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    (db_path.parent / "rules.yaml").write_text("{}\n", encoding="utf-8")
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "card", "credit_card")
        conn.execute("INSERT OR IGNORE INTO categories (id, name) VALUES ('shop', 'Shopping')")
        _txn(conn, "store", "chk", "2026-11-10", -4_711, "SYNTH HARDWARE STORE")
        _txn(conn, "refund", "card", "2026-11-12", 4_711, "SYNTH SHOES REFUND")
        _txn(conn, "pay", "chk", "2026-12-01", -61_234, "SYNTH CARDCO EPAY 9034")
        _txn(conn, "thanks", "card", "2026-12-01", 61_234, "Payment Thank You-Mobile")
        conn.execute("UPDATE transactions SET source_category = 'Shopping' WHERE id = 'refund'")
        conn.commit()

        preview = detect_transfers(conn, "2026-11-01", "2026-12-31")
        assert [(m["leg_a_txn_id"], m["leg_b_txn_id"]) for m in preview["matched"]] == [("pay", "thanks")]
        assert preview["review_count"] == 0


def test_processor_payout_via_hook_in_personal_pdf_account(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "personal")
        _txn(conn, "dep", "personal", "2025-03-16", 50_000, "Deposit", use_type="Personal", source="csv_import")
        conn.commit()
        legs = [{"external_ref": "po_1", "kind": "processor_payout", "amount_cents": 50_000, "date": "2025-03-15"}]

        preview = link_transfer_candidates(conn, legs, kind="processor_payout")
        assert preview["dry_run"] is True and preview["matched_count"] == 1
        assert _links(conn) == []

        result = link_transfer_candidates(conn, legs, kind="processor_payout", commit=True, reason="payout")
        assert result["batch_id"]
        link = _links(conn, "matched")[0]
        assert (link["leg_a_txn_id"], link["leg_b_txn_id"], link["external_ref"]) == ("dep", None, "po_1")
        assert link["kind"] == "processor_payout"
        _assert_payment(conn, "dep", use_type="Personal")

        repeat = link_transfer_candidates(conn, legs, kind="processor_payout")
        assert repeat["would_change"] == 0 and repeat["skipped"][0]["external_ref"] == "po_1"


def test_processor_payout_via_detect_external_legs_excluded_from_schedule_c_line_1(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "biz", name="Biz checking", is_business=1)
        income_id = "cat_income_biz"
        conn.execute("INSERT INTO categories (id, name, is_income, is_system) VALUES (?, 'Income: Business', 1, 1)", (income_id,))
        _txn(conn, "dep", "biz", "2025-05-02", 120_000, "Deposit", use_type="Business", category_id=income_id)
        conn.commit()
        start, end = date(2025, 1, 1), date(2025, 12, 31)
        before = biz_cmd._schedule_c_snapshot(conn, start=start, end=end, tax_year=2025)
        assert before["line_1_gross_receipts_cents"] == 120_000

        legs = [{"external_ref": "po_9", "amount_cents": 120_000, "date": "2025-05-01"}]
        result = detect_transfers(
            conn, "2025-01-01", "2025-12-31", commit=True, reason="payout", external_legs=legs
        )
        assert result["matched_count"] == 1
        _assert_payment(conn, "dep", use_type="Business")
        after = biz_cmd._schedule_c_snapshot(conn, start=start, end=end, tax_year=2025)
        assert after["line_1_gross_receipts_cents"] == 0


def test_ambiguous_candidates_go_to_review_not_match(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _account(conn, "mm", "savings")
        _txn(conn, "out", "chk", "2025-06-10", -10_000, "Online transfer")
        _txn(conn, "in1", "sav", "2025-06-11", 10_000, "Online transfer")
        _txn(conn, "in2", "mm", "2025-06-12", 10_000, "Online transfer")
        conn.commit()
        result = _commit(conn, date_from="2025-06-01", date_to="2025-06-30")
        assert result["matched_count"] == 0 and result["review_count"] == 1
        review = _links(conn, "review")[0]
        evidence = json.loads(review["evidence"])
        assert evidence["reason"] == "ambiguous_candidates"
        assert {c["txn_id"] for c in evidence["candidates"]} == {"in1", "in2"}
        assert _links(conn, "matched") == []
        assert _fetch(conn, "out")["is_payment"] == 0

        queue = review_transfers(conn, year=2025)
        assert queue["count"] == 1
        item = queue["items"][0]
        assert item["reason"] == "ambiguous_candidates"
        assert any("txn transfers link --a out --b in1" in cmd for cmd in item["next"])
        assert review_transfers(conn, year=2024)["count"] == 0


def test_ambiguous_external_payout_candidates_review(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "biz", is_business=1)
        _txn(conn, "d1", "chk", "2025-03-15", 50_000, "Deposit")
        _txn(conn, "d2", "biz", "2025-03-16", 50_000, "Deposit")
        conn.commit()
        legs = [{"external_ref": "po_2", "amount_cents": 50_000, "date": "2025-03-15"}]
        result = link_transfer_candidates(conn, legs, commit=True, reason="payout")
        assert result["matched_count"] == 0 and result["review_count"] == 1
        row = _links(conn, "review")[0]
        evidence = json.loads(row["evidence"])
        assert evidence["reason"] == "ambiguous_candidates"
        assert [c["txn_id"] for c in evidence["candidates"]] == ["d1", "d2"]
        assert row["external_ref"] == "po_2"
        assert _fetch(conn, "d1")["is_payment"] == 0


def test_external_payout_and_internal_ambiguous_reviews_survive_overlap(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _account(conn, "mm", "savings")
        _txn(conn, "out", "chk", "2025-03-15", -50_000, "Online transfer")
        _txn(conn, "d1", "sav", "2025-03-15", 50_000, "Online transfer")
        _txn(conn, "d2", "mm", "2025-03-16", 50_000, "Online transfer")
        conn.commit()

        leg = {"external_ref": "po_1", "amount_cents": 50_000, "date": "2025-03-15"}
        first = link_transfer_candidates(conn, [leg], commit=True, reason="payout")
        payout_id = first["review"][0]["id"]

        detected = _commit(conn, date_from="2025-03-01", date_to="2025-03-31")
        internal_id = detected["review"][0]["id"]
        reviews = {row["id"]: row for row in _links(conn, "review")}
        assert set(reviews) == {payout_id, internal_id}
        assert reviews[payout_id]["kind"] == "processor_payout"
        assert reviews[internal_id]["kind"] == "own_account"

        second = link_transfer_candidates(
            conn, [{**leg, "external_ref": "po_2"}], commit=True, reason="another payout"
        )
        reviews = {row["id"]: row for row in _links(conn, "review")}
        assert set(reviews) == {payout_id, internal_id, second["review"][0]["id"]}
        assert {row["external_ref"] for row in reviews.values()} == {None, "po_1", "po_2"}
        assert _links(conn, "matched") == []
        assert all(_fetch(conn, txn_id)["is_payment"] == 0 for txn_id in ("out", "d1", "d2"))


def test_payout_and_counterpart_reviews_survive_overlap_in_both_directions(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _txn(conn, "d1", "chk", "2025-03-15", 50_000, "STRIPE TRANSFER")
        _txn(conn, "d2", "sav", "2025-03-16", 50_000, "STRIPE TRANSFER")
        conn.commit()

        leg = {"external_ref": "po_1", "amount_cents": 50_000, "date": "2025-03-15"}
        first = link_transfer_candidates(conn, [leg], commit=True, reason="payout")
        payout_id = first["review"][0]["id"]
        detected = _commit(conn, date_from="2025-03-01", date_to="2025-03-31")
        assert detected["review_count"] == 2
        assert {row["evidence"]["reason"] for row in detected["review"]} == {"counterpart_not_ingested"}
        expected_ids = {payout_id, *(row["id"] for row in detected["review"])}
        assert {row["id"] for row in _links(conn, "review")} == expected_ids

        second = link_transfer_candidates(
            conn, [{**leg, "external_ref": "po_2"}], commit=True, reason="another payout"
        )
        expected_ids.add(second["review"][0]["id"])
        reviews = _links(conn, "review")
        assert {row["id"] for row in reviews} == expected_ids
        assert {row["kind"] for row in reviews} == {"processor_payout"}


def test_account_hint_breaks_external_tie(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk", name="Everyday")
        _account(conn, "biz", name="Biz Main", is_business=1)
        _txn(conn, "d1", "chk", "2025-03-15", 50_000, "Deposit")
        _txn(conn, "d2", "biz", "2025-03-16", 50_000, "Deposit")
        conn.commit()
        legs = [{"external_ref": "po_3", "amount_cents": 50_000, "date": "2025-03-15", "account_hint": "biz main"}]
        result = link_transfer_candidates(conn, legs, commit=True, reason="payout")
        assert result["matched_count"] == 1
        assert _links(conn, "matched")[0]["leg_a_txn_id"] == "d2"


def test_external_leg_without_deposit_is_unmatched(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        conn.commit()
        legs = [{"external_ref": "po_4", "amount_cents": 777, "date": "2025-03-15"}]
        result = link_transfer_candidates(conn, legs)
        assert result["matched_count"] == 0
        assert result["unmatched"][0]["reason"] == "counterpart_not_ingested"


def test_one_to_one_assignment_with_multiple_legs(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        # Two identical sweeps far apart, each pairs only with its own inflow.
        _txn(conn, "o1", "chk", "2025-01-05", -5_000, "Online transfer")
        _txn(conn, "i1", "sav", "2025-01-06", 5_000, "Online transfer")
        _txn(conn, "o2", "chk", "2025-02-20", -5_000, "Online transfer")
        _txn(conn, "i2", "sav", "2025-02-21", 5_000, "Online transfer")
        # Different amount, no counterpart and no pattern: untouched.
        _txn(conn, "lonely", "chk", "2025-03-01", -1_234, "Hardware store")
        conn.commit()
        result = _commit(conn, date_from="2025-01-01", date_to="2025-12-31")
        assert result["matched_count"] == 2 and result["review_count"] == 0
        pairs = {(r["leg_a_txn_id"], r["leg_b_txn_id"]) for r in _links(conn, "matched")}
        assert pairs == {("o1", "i1"), ("o2", "i2")}
        assert _fetch(conn, "lonely")["is_payment"] == 0


def test_same_account_same_sign_and_inexact_cents_never_pair(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _txn(conn, "o", "chk", "2025-01-05", -5_000, "Purchase")
        _txn(conn, "same_acct", "chk", "2025-01-05", 5_000, "Refund")
        _txn(conn, "off_by_cent", "sav", "2025-01-05", 5_001, "Deposit")
        _txn(conn, "same_sign", "sav", "2025-01-05", -5_001, "Purchase")
        conn.commit()
        result = detect_transfers(conn, "2025-01-01", "2025-12-31")
        assert result["matched_count"] == 0 and result["review_count"] == 0


def test_lag_config_respected(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _txn(conn, "out", "chk", "2025-03-01", -9_900, "Online transfer")
        _txn(conn, "in", "sav", "2025-03-09", 9_900, "Online transfer")
        conn.commit()
        assert detect_transfers(conn, "2025-03-01", "2025-03-31")["matched_count"] == 0
        assert detect_transfers(conn, "2025-03-01", "2025-03-31", cfg={"lag_days": 8})["matched_count"] == 1

        set_transfer_config(conn, config_updates={"lag_days": 10}, commit=True, reason="wider lag")
        assert detect_transfers(conn, "2025-03-01", "2025-03-31")["matched_count"] == 1
        # Per-kind lag beats the global lag.
        set_transfer_config(
            conn, config_updates={"kind_lag_days": {"own_account": 2}}, commit=True, reason="tight own-account lag"
        )
        assert detect_transfers(conn, "2025-03-01", "2025-03-31")["matched_count"] == 0

        with pytest.raises(ValueError):
            set_transfer_config(conn, config_updates={"lag_days": -1})
        with pytest.raises(ValueError):
            set_transfer_config(conn, config_updates={"nonsense": 1})


def test_detect_asks_nothing_of_a_declared_revenue_platforms_deposits(db_path: Path) -> None:
    # TaxPass5: Tallyho Payments is where her card sales arrive; its payouts are sales, not transfers to review.
    with connect(db_path) as conn:
        _account(conn, "chk")
        conn.execute(
            """INSERT INTO tax_profile (id, tax_year, fact_key, value_json, status, source)
               VALUES ('platforms', 2025, 'business.revenue_platforms', '["Tallyho Payments"]', 'asserted', 'user')"""
        )
        _txn(conn, "payout", "chk", "2025-01-07", 95_000, "TALLYHO PAYMENTS PAYOUT")
        _txn(conn, "other", "chk", "2025-01-08", 40_000, "ACME PAYOUT")
        conn.commit()
        args = Namespace(year=2025, date_from=None, date_to=None, commit=False, reason=None, expect_plan=None)
        preview = txn_cmd.handle_transfers_detect(args, conn)
        assert [row["leg_a_txn_id"] for row in preview["data"]["review"]] == ["other"]
        assert "TALLYHO" not in preview["cli_report"]

        # Once Tallyho's own activity is ingested its payouts are transfers from it, and an unpaired one is a question.
        conn.execute(
            "INSERT INTO tax_sources (id, tax_year, kind, institution_name) "
            "VALUES ('tallyho', 2025, 'payment_processor', 'Tallyho Payments, Inc.')"
        )
        conn.execute(
            "INSERT INTO tax_source_evidence (id, source_id, evidence_kind, period, state) "
            "VALUES ('export', 'tallyho', 'activity_export', '2025', 'acquired')"
        )
        conn.commit()
        again = txn_cmd.handle_transfers_detect(args, conn)
        assert sorted(row["leg_a_txn_id"] for row in again["data"]["review"]) == ["other", "payout"]


def test_counterpart_not_ingested_lands_in_review(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _txn(conn, "wallet", "chk", "2025-07-01", -3_000, "Venmo cashout reference 123")
        _txn(conn, "plain", "chk", "2025-07-02", -1_500, "Coffee shop")
        conn.commit()
        result = _commit(conn, date_from="2025-07-01", date_to="2025-07-31")
        assert result["matched_count"] == 0 and result["review_count"] == 1
        row = _links(conn, "review")[0]
        evidence = json.loads(row["evidence"])
        assert row["leg_a_txn_id"] == "wallet" and row["leg_b_txn_id"] is None
        assert evidence["reason"] == "counterpart_not_ingested"
        assert evidence["pattern"] == "venmo cashout"
        assert row["kind"] == "wallet_funding"
        assert _fetch(conn, "wallet")["is_payment"] == 0

        # Re-running does not duplicate the review item.
        again = detect_transfers(conn, "2025-07-01", "2025-07-31")
        assert again["would_change"] == 0 and again["review_count"] == 1


def test_user_pattern_from_settings_drives_counterpart_review(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _txn(conn, "x", "chk", "2025-07-01", -3_000, "Acme Brokerage Funding")
        conn.commit()
        assert detect_transfers(conn, "2025-07-01", "2025-07-31")["review_count"] == 0
        transfer_pairs.add_transfer_pattern(
            conn, kind="wallet_funding", contains="Brokerage Funding", commit=True, reason="new hint"
        )
        result = detect_transfers(conn, "2025-07-01", "2025-07-31")
        assert result["review_count"] == 1
        assert result["review"][0]["kind"] == "wallet_funding"


def test_rejected_pair_is_persisted_and_never_reproposed(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _account(conn, "mm", "savings")
        _txn(conn, "out", "chk", "2025-06-10", -10_000, "Online transfer")
        _txn(conn, "in1", "sav", "2025-06-11", 10_000, "Online transfer")
        _txn(conn, "in2", "mm", "2025-06-12", 10_000, "Online transfer")
        conn.commit()
        _commit(conn, date_from="2025-06-01", date_to="2025-06-30")
        review_id = _links(conn, "review")[0]["id"]

        preview = reject_transfer(conn, link_id=review_id, reason="not a transfer", dry_run=True)
        assert preview["dry_run"] is True and _links(conn, "review")
        result = reject_transfer(conn, link_id=review_id, reason="not a transfer")
        assert result["dry_run"] is False and result["batch_id"]
        assert [r["id"] for r in _links(conn, "rejected")] == [review_id]

        rerun = detect_transfers(conn, "2025-06-01", "2025-06-30")
        assert rerun["would_change"] == 0
        assert rerun["matched_count"] == 0 and rerun["review_count"] == 0
        assert [r["status"] for r in _links(conn)] == ["rejected"]


def test_reject_pair_by_legs_blocks_a_unique_match(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _txn(conn, "out", "chk", "2025-06-10", -10_000, "Online transfer")
        _txn(conn, "in", "sav", "2025-06-11", 10_000, "Online transfer")
        conn.commit()
        reject_transfer(conn, a="in", b="out", reason="coincidence")
        row = _links(conn, "rejected")[0]
        assert (row["leg_a_txn_id"], row["leg_b_txn_id"]) == ("out", "in")
        result = detect_transfers(conn, "2025-06-01", "2025-06-30")
        assert result["matched_count"] == 0
        # Counterpart-not-ingested noise is also suppressed for rejected legs.
        assert result["review_count"] == 0


def test_link_and_unlink_end_to_end(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _account(conn, "mm", "savings")
        _txn(conn, "out", "chk", "2025-06-10", -10_000, "Online transfer", use_type="Personal")
        _txn(conn, "in1", "sav", "2025-06-11", 10_000, "Online transfer", use_type="Personal")
        _txn(conn, "in2", "mm", "2025-06-12", 10_000, "Online transfer", use_type="Personal")
        conn.commit()
        _commit(conn, date_from="2025-06-01", date_to="2025-06-30")
        assert len(_links(conn, "review")) == 1

        dry = link_transfer(conn, a="out", b="in2", reason="manual", dry_run=True)
        assert dry["dry_run"] is True and not _links(conn, "matched")
        committed = link_transfer(conn, a="out", b="in2", reason="manual")
        assert committed["dry_run"] is False and committed["batch_id"]
        links = _links(conn)
        assert [r["status"] for r in links] == ["matched"]  # review row superseded
        link = links[0]
        assert link["created_by"] == "agent"
        _assert_payment(conn, "out", use_type="Personal")
        _assert_payment(conn, "in2", use_type="Personal")
        assert _fetch(conn, "in1")["is_payment"] == 0

        with pytest.raises(ValueError, match="already in a matched"):
            link_transfer(conn, a="out", b="in1", reason="again")

        preview = unlink_transfer(conn, link["id"])
        assert preview["dry_run"] is True and len(_links(conn)) == 1
        with pytest.raises(ValueError, match="reason"):
            unlink_transfer(conn, link["id"], commit=True)
        done = unlink_transfer(conn, link["id"], commit=True, reason="mistake", expect_plan=preview["plan_hash"])
        assert done["batch_id"]
        assert _links(conn) == []
        for leg in ("out", "in2"):
            row = _fetch(conn, leg)
            assert row["is_payment"] == 0 and row["category_name"] is None
            assert row["is_active"] == 1 and row["use_type"] == "Personal"


def test_link_with_external_ref_and_validation(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _txn(conn, "dep", "chk", "2025-06-10", 7_500, "Deposit")
        _txn(conn, "other", "sav", "2025-06-10", -7_400, "Withdrawal")
        _txn(conn, "dep3", "chk", "2025-06-10", 7_500, "Deposit")
        conn.commit()
        link_transfer(conn, a="dep", external_ref="po_77", reason="payout")
        row = _links(conn, "matched")[0]
        assert (row["leg_a_txn_id"], row["external_ref"], row["kind"]) == ("dep", "po_77", "processor_payout")
        with pytest.raises(ValueError, match="exactly one"):
            link_transfer(conn, a="other", reason="x")
        with pytest.raises(ValueError, match="exact cents"):
            link_transfer(conn, a="other", b="dep3", reason="x")


def test_unlink_after_ledger_undo_of_detect_is_consistent(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _txn(conn, "out", "chk", "2025-03-03", -1_000, "Online transfer")
        _txn(conn, "in", "sav", "2025-03-04", 1_000, "Online transfer")
        conn.commit()
        committed = _commit(conn, date_from="2025-03-01", date_to="2025-03-31")
        batch_id = committed["batch_id"]
        link_id = committed["matched"][0]["id"]
        undo = undo_batch(conn, batch_id, commit=True, reason="undo detect")
        assert undo["dry_run"] is False
        assert _links(conn) == []
        assert _fetch(conn, "out")["is_payment"] == 0
        assert _fetch(conn, "out")["category_name"] is None
        with pytest.raises(ValueError, match="not found"):
            unlink_transfer(conn, link_id, commit=True, reason="after undo")


def test_window_boundary_ambiguous_component_and_card_purchase_and_matched_reject(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _account(conn, "brok", "checking")
        _account(conn, "card", "credit_card")
        # P2-1: 3-leg component straddling 2024-12-31 / 2025-01-02 must stay review in 2025 window.
        _txn(conn, "chk_out", "chk", "2024-12-31", -50_000, "Online transfer")
        _txn(conn, "sav_in", "sav", "2025-01-02", 50_000, "Online transfer")
        _txn(conn, "brok_in", "brok", "2024-12-29", 50_000, "Online transfer")
        # P2-2: Card purchase (-$45 on credit_card) + checking inflow (+$45) must NOT match as card_payment.
        _txn(conn, "card_purchase", "card", "2025-03-03", -4_500, "UBER TRIP")
        _txn(conn, "zelle_in", "chk", "2025-03-04", 4_500, "ZELLE FROM JOHN")
        conn.commit()

        res = detect_transfers(conn, date_from="2025-01-01", date_to="2025-12-31")
        assert res["matched_count"] == 0
        assert res["review_count"] == 1
        assert res["review"][0]["evidence"]["reason"] == "ambiguous_candidates"

        # P2-3: Rejecting a matched link restores legs and prevents re-matching.
        _txn(conn, "sweep_a", "chk", "2025-05-01", -12_000, "Online transfer")
        _txn(conn, "sweep_b", "sav", "2025-05-01", 12_000, "Online transfer")
        conn.commit()
        committed = _commit(conn, date_from="2025-05-01", date_to="2025-05-10")
        assert committed["matched_count"] == 1
        matched_link_id = committed["matched"][0]["id"]
        assert _fetch(conn, "sweep_a")["is_payment"] == 1
        rej = reject_transfer(conn, link_id=matched_link_id, reason="not a transfer")
        assert rej["link"]["status"] == "rejected"
        assert _fetch(conn, "sweep_a")["is_payment"] == 0
        again = detect_transfers(conn, date_from="2025-05-01", date_to="2025-05-10")
        assert again["matched_count"] == 0

        # P2-4: Deactivating a pending leg releases the counterpart for the posted replacement.
        _txn(conn, "pend_a", "chk", "2025-06-01", -8_000, "Online transfer")
        _txn(conn, "post_b", "sav", "2025-06-01", 8_000, "Online transfer")
        conn.commit()
        _commit(conn, date_from="2025-06-01", date_to="2025-06-05")
        conn.execute("UPDATE transactions SET is_active = 0, inactive_reason = 'plaid_removed' WHERE id = 'pend_a'")
        _txn(conn, "post_a2", "chk", "2025-06-02", -8_000, "Online transfer")
        conn.commit()
        re_detect = _commit(conn, date_from="2025-06-01", date_to="2025-06-05")
        assert re_detect["matched_count"] == 1
        assert re_detect["matched"][0]["leg_a_txn_id"] == "post_a2"
        assert re_detect["matched"][0]["leg_b_txn_id"] == "post_b"

        # P3-6: Duplicate external_ref or negative/zero deposit leg rejected in link_transfer.
        _txn(conn, "dep_p1", "chk", "2025-07-01", 9_000, "STRIPE TRANSFER")
        _txn(conn, "dep_p2", "chk", "2025-07-02", 9_000, "STRIPE TRANSFER")
        _txn(conn, "out_neg", "chk", "2025-07-02", -9_000, "FEE")
        conn.commit()
        link_transfer(conn, a="dep_p1", external_ref="po_dup_1", reason="first")
        with pytest.raises(ValueError, match="already linked"):
            link_transfer(conn, a="dep_p2", external_ref="po_dup_1", reason="second")
        with pytest.raises(ValueError, match="positive inflow"):
            link_transfer(conn, a="out_neg", external_ref="po_neg_1", reason="neg")


@pytest.mark.parametrize("description, payer, names", [
    ("TALLYHO PAYMENTS PAYOUT", "Tallyho Payments, Inc.", True),
    ("TAMARACK HEALTH SYS AP PAYMENT", "Tamarack Health Systems", True),
    ("TAMARACKHEALTHSYSTEMS ACH", "Tamarack Health Systems", True),
    # Two payers that share a word keep their own deposits.
    ("TAMARACK HOLDINGS ACH", "Tamarack Health Systems", False),
    ("TAMARACK HEALTH SYS AP PAYMENT", "Tamarack Holdings LLC", False),
    ("NORTHWIND SUP PMT", "Northwind Services", False),
    ("NORTHWIND SUP PMT", "Northwind Supply Co", True),
    # The first word stands in full and truncations are at least three characters.
    ("TAM HEALTH SYS", "Tamarack Health Systems", False),
    ("TAMARACK H S PAYMENT", "Tamarack Health Systems", False),
    ("MOBILE CHECK DEPOSIT REF 0211", "Tamarack Health Systems", False),
    # A one-word payer is named only in full.
    ("COR PAYROLL", "Corvid", False),
])
def test_description_names_payer_reads_truncations_without_false_matches(description, payer, names) -> None:
    assert transfer_pairs.description_names_payer(description, payer) is names


def test_cli_transfers_detect_preview_then_commit(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "card", "credit_card")
        _txn(conn, "pay", "chk", "2025-04-10", -2_500, "Payment")
        _txn(conn, "credit", "card", "2025-04-10", 2_500, "Payment thank you")
        conn.commit()
        preview_args = Namespace(year=2025, date_from=None, date_to=None, commit=False, reason=None, expect_plan=None)
        preview = txn_cmd.handle_transfers_detect(preview_args, conn)
        assert preview["data"]["dry_run"] is True
        assert _links(conn) == []
        assert preview["cli_report"].splitlines()[1:4] == [
            "To link:",
            "  card payment (0 day(s) apart):",
            "    out: 2025-04-10 · Payment · -$25.00 · chk",
        ]
        assert "    in:  2025-04-10 · Payment thank you · +$25.00 · card" in preview["cli_report"]
        bad = Namespace(year=2025, date_from=None, date_to=None, commit=True, reason=None, expect_plan=None)
        with pytest.raises(Exception, match="--reason"):
            txn_cmd.handle_transfers_detect(bad, conn)
        # The printed commit selects the year as the preview did and runs as printed (the user's reason filled in).
        printed = preview["data"]["next"]
        plan_hash = preview["data"]["plan_hash"]
        assert printed.startswith(f"finance_cli txn transfers detect --year 2025 --expect-plan {plan_hash} --commit")
        ok = build_parser().parse_args(shlex.split(printed.replace('"..."', '"pair 2025 card payments"'))[1:])
        result = ok.func(ok, conn)
        assert result["data"]["batch_id"] and len(_links(conn, "matched")) == 1
        assert "Linked:\n  card payment (0 day(s) apart):" in result["cli_report"]


def test_cli_transfers_detect_lists_each_review_question_with_its_rows(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk", name="Chase Checking")
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending) "
            "VALUES ('card', 'Chase', 'Chase Card', 'credit_card', '9034')"
        )
        _txn(conn, "epay_a", "chk", "2026-11-20", -30_000, "SYNTH CARDCO EPAY A")
        _txn(conn, "epay_b", "chk", "2026-11-21", -30_000, "SYNTH CARDCO EPAY B")
        _txn(conn, "web", "card", "2026-11-21", 30_000, "Payment Thank You-Web")
        _txn(conn, "lone", "chk", "2026-11-25", -5_000, "Online transfer to savings")
        conn.commit()
        args = Namespace(year=None, date_from="2026-11-01", date_to="2026-11-30", commit=False, reason=None,
                         expect_plan=None)
        lines = txn_cmd.handle_transfers_detect(args, conn)["cli_report"].splitlines()
    review = lines[lines.index("For review:") + 1:]
    assert review[0].startswith("  card payment, tl_") and "more than one row could be the other side" in review[0]
    assert sorted(review[1:4]) == [
        "    2026-11-20 · SYNTH CARDCO EPAY A · -$300.00 · Chase Checking",
        "    2026-11-21 · Payment Thank You-Web · +$300.00 · Chase Card ••9034",
        "    2026-11-21 · SYNTH CARDCO EPAY B · -$300.00 · Chase Checking",
    ]
    assert review[4].startswith("  own account, tl_") and "no row for the other side is in the ledger" in review[4]
    assert review[5:7] == [
        '    matched the description pattern "online transfer"',
        "    2026-11-25 · Online transfer to savings · -$50.00 · Chase Checking",
    ]


def test_stale_link_superseded_then_unlink_restores_shared_leg_pre_match(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        conn.execute(
            "INSERT INTO categories (id, name, is_income, is_system) VALUES ('c_rent', 'Rent', 0, 0)"
        )
        _txn(conn, "pend_a", "chk", "2025-06-01", -8_000, "Online transfer")
        _txn(conn, "post_b", "sav", "2025-06-01", 8_000, "Online transfer", category_id="c_rent")
        conn.execute(
            "UPDATE transactions SET category_source = 'user' WHERE id = 'post_b'"
        )
        conn.commit()

        first = _commit(conn, date_from="2025-06-01", date_to="2025-06-05")
        assert first["matched_count"] == 1
        assert _fetch(conn, "post_b")["category_name"] == "Payments & Transfers"
        assert _fetch(conn, "post_b")["is_payment"] == 1

        conn.execute(
            "UPDATE transactions SET is_active = 0, inactive_reason = 'plaid_removed' WHERE id = 'pend_a'"
        )
        _txn(conn, "post_a2", "chk", "2025-06-02", -8_000, "Online transfer")
        conn.commit()

        second = _commit(conn, date_from="2025-06-01", date_to="2025-06-05")
        assert second["matched_count"] == 1
        matched = _links(conn, "matched")
        assert len(matched) == 1
        assert (matched[0]["leg_a_txn_id"], matched[0]["leg_b_txn_id"]) == ("post_a2", "post_b")
        new_link_id = matched[0]["id"]

        done = unlink_transfer(conn, new_link_id, commit=True, reason="mistake")
        assert done["batch_id"]
        assert _links(conn) == []
        restored = _fetch(conn, "post_b")
        assert restored["is_payment"] == 0
        assert restored["category_name"] == "Rent"
        assert restored["category_source"] == "user"
        # The category_id itself must be the original Rent category.
        row = conn.execute(
            "SELECT category_id FROM transactions WHERE id = 'post_b'"
        ).fetchone()
        assert row["category_id"] == "c_rent"


def test_cross_month_ambiguous_group_yields_single_review_row(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _txn(conn, "a1", "chk", "2025-01-30", -5_000, "Online transfer")
        _txn(conn, "a2", "chk", "2025-02-02", -5_000, "Online transfer")
        _txn(conn, "b", "sav", "2025-02-01", 5_000, "Online transfer")
        conn.commit()

        jan = _commit(conn, date_from="2025-01-01", date_to="2025-01-31")
        assert jan["review_count"] == 1
        assert len(_links(conn, "review")) == 1

        feb = _commit(conn, date_from="2025-02-01", date_to="2025-02-28")
        assert feb["review_count"] == 1
        reviews = _links(conn, "review")
        assert len(reviews) == 1
        assert reviews[0]["leg_a_txn_id"] == "a1"


def test_ambiguous_review_identity_tracks_outflow_anchor_as_group_grows(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _txn(conn, "x2", "chk", "2025-06-10", -10_000, "Online transfer")
        _txn(conn, "x3", "chk", "2025-06-11", -10_000, "Online transfer")
        _txn(conn, "b0", "sav", "2025-06-11", 10_000, "Online transfer")
        conn.commit()

        first = _commit(conn, date_from="2025-06-01", date_to="2025-06-30")
        assert first["review_count"] == 1
        original = _links(conn, "review")[0]
        assert original["leg_a_txn_id"] == "x2"
        assert original["id"] == transfer_pairs._link_id("x2", None, None, "review:ambiguous")
        assert {c["txn_id"] for c in json.loads(original["evidence"])["candidates"]} == {"b0", "x3"}

        _txn(conn, "x1", "chk", "2025-06-10", -10_000, "Online transfer")
        conn.commit()
        second = _commit(conn, date_from="2025-06-01", date_to="2025-06-30")
        assert second["review_count"] == 1
        reviews = _links(conn, "review")
        assert len(reviews) == 1
        current = reviews[0]
        assert current["leg_a_txn_id"] == "x1"
        assert current["id"] == transfer_pairs._link_id("x1", None, None, "review:ambiguous")
        assert current["id"] != original["id"]
        candidates = {c["txn_id"] for c in json.loads(current["evidence"])["candidates"]}
        assert candidates == {"b0", "x2", "x3"}
        assert current["leg_a_txn_id"] not in candidates
        queue = review_transfers(conn, year=2025)
        assert queue["count"] == 1
        assert [leg["txn_id"] for leg in queue["items"][0]["legs"]] == ["x1"]

        # Matching the remaining pair still supersedes its open review.
        conn.execute("UPDATE transactions SET is_active = 0 WHERE id IN ('x2', 'x3')")
        conn.commit()
        matched = _commit(conn, date_from="2025-06-01", date_to="2025-06-30")
        assert matched["matched_count"] == 1
        assert _links(conn, "review") == []
        assert len(_links(conn, "matched")) == 1


@pytest.mark.parametrize("new_outflow_id", ["x1", "x4"])
def test_grown_ambiguous_review_supersedes_prior_kind_and_anchor(db_path: Path, new_outflow_id: str) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "other_chk")
        _account(conn, "sav", "savings")
        _txn(conn, "x2", "chk", "2025-06-10", -10_000, "Venmo transfer")
        _txn(conn, "x3", "chk", "2025-06-11", -10_000, "Venmo transfer")
        _txn(conn, "b0", "sav", "2025-06-11", 10_000, "Deposit")
        conn.commit()

        first = _commit(conn, date_from="2025-06-01", date_to="2025-06-30")
        assert first["review_count"] == 1
        original = _links(conn, "review")[0]
        assert original["kind"] == "wallet_funding"
        assert original["leg_a_txn_id"] == "x2"

        _txn(conn, new_outflow_id, "other_chk", "2025-06-10", -10_000, "debit")
        conn.commit()
        grown = _commit(conn, date_from="2025-06-01", date_to="2025-06-30")
        assert grown["matched_count"] == 0 and grown["review_count"] == 1
        reviews = _links(conn, "review")
        assert len(reviews) == 1
        current = reviews[0]
        anchor = min("x2", new_outflow_id)
        assert current["kind"] == "own_account"
        assert current["leg_a_txn_id"] == anchor
        assert current["id"] == transfer_pairs._link_id(anchor, None, None, "review:ambiguous")
        assert {c["txn_id"] for c in json.loads(current["evidence"])["candidates"]} == {
            "b0", "x2", "x3", new_outflow_id
        } - {anchor}
        assert review_transfers(conn, year=2025)["count"] == 1
        assert detect_transfers(conn, "2025-06-01", "2025-06-30")["would_change"] == 0
        assert _links(conn, "matched") == []
        assert all(_fetch(conn, txn_id)["is_payment"] == 0 for txn_id in ("b0", "x2", "x3", new_outflow_id))


def test_counterpart_review_becomes_ambiguous_without_superseding_external_reviews(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _account(conn, "mm", "savings")
        _txn(conn, "out", "chk", "2025-03-15", -50_000, "Online transfer")
        conn.commit()

        first = _commit(conn, date_from="2025-03-01", date_to="2025-03-31")
        assert first["review_count"] == 1
        original = _links(conn, "review")[0]
        assert json.loads(original["evidence"])["reason"] == "counterpart_not_ingested"

        _txn(conn, "d1", "sav", "2025-03-15", 50_000, "Deposit")
        _txn(conn, "d2", "mm", "2025-03-16", 50_000, "Deposit")
        conn.commit()
        leg = {"external_ref": "po_1", "amount_cents": 50_000, "date": "2025-03-15"}
        payout = link_transfer_candidates(conn, [leg], commit=True, reason="payout")
        payout_id = payout["review"][0]["id"]

        detected = _commit(conn, date_from="2025-03-01", date_to="2025-03-31")
        assert detected["matched_count"] == 0 and detected["review_count"] == 1
        internal_id = detected["review"][0]["id"]
        reviews = {row["id"]: row for row in _links(conn, "review")}
        assert set(reviews) == {internal_id, payout_id}
        assert original["id"] not in reviews
        assert reviews[internal_id]["external_ref"] is None
        assert json.loads(reviews[internal_id]["evidence"])["reason"] == "ambiguous_candidates"
        assert {c["txn_id"] for c in json.loads(reviews[internal_id]["evidence"])["candidates"]} == {"d1", "d2"}
        assert reviews[payout_id]["external_ref"] == "po_1"
        assert review_transfers(conn, year=2025)["count"] == 2

        second_payout = link_transfer_candidates(
            conn, [{**leg, "external_ref": "po_2"}], commit=True, reason="another payout"
        )
        assert {row["id"] for row in _links(conn, "review")} == {
            internal_id, payout_id, second_payout["review"][0]["id"]
        }
        assert detect_transfers(conn, "2025-03-01", "2025-03-31")["would_change"] == 0
        assert _links(conn, "matched") == []
        assert all(_fetch(conn, txn_id)["is_payment"] == 0 for txn_id in ("out", "d1", "d2"))


@pytest.mark.parametrize("detach", ["lag_days", "amount"])
def test_new_counterpart_review_preserves_out_of_window_ambiguous_review(db_path: Path, detach: str) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _account(conn, "mm", "savings")
        _txn(conn, "a1", "chk", "2025-02-26", -10_000, "Online transfer")
        _txn(conn, "b1", "sav", "2025-02-27", 10_000, "Deposit")
        _txn(conn, "b2", "mm", "2025-02-27", 10_000, "Deposit")
        _txn(conn, "t", "chk", "2025-03-03", -10_000, "Online transfer")
        conn.commit()

        first = _commit(conn, date_from="2025-02-01", date_to="2025-02-28")
        assert first["matched_count"] == 0 and first["review_count"] == 1
        original = _links(conn, "review")[0]
        evidence = json.loads(original["evidence"])
        assert original["leg_a_txn_id"] == "a1"
        assert evidence["reason"] == "ambiguous_candidates"
        assert {candidate["txn_id"] for candidate in evidence["candidates"]} == {"b1", "b2", "t"}

        if detach == "lag_days":
            set_transfer_config(conn, config_updates={"lag_days": 3}, commit=True, reason="test")
        else:
            conn.execute("UPDATE transactions SET amount_cents = -20_000 WHERE id = 't'")
            conn.commit()

        february = detect_transfers(conn, "2025-02-01", "2025-02-28")
        assert february["review_count"] == 1
        assert february["review"][0]["id"] == original["id"]
        assert {candidate["txn_id"] for candidate in february["review"][0]["evidence"]["candidates"]} == {"b1", "b2"}

        march = _commit(conn, date_from="2025-03-01", date_to="2025-03-31")
        assert march["matched_count"] == 0 and march["review_count"] == 1
        counterpart = march["review"][0]
        assert counterpart["leg_a_txn_id"] == "t"
        assert counterpart["evidence"]["reason"] == "counterpart_not_ingested"
        reviews = {row["id"]: row for row in _links(conn, "review")}
        assert set(reviews) == {original["id"], counterpart["id"]}
        assert reviews[original["id"]]["evidence"] == original["evidence"]
        assert review_transfers(conn, year=2025)["count"] == 2


@pytest.mark.parametrize("new_reason", ["ambiguous_candidates", "counterpart_not_ingested"])
def test_counterpart_review_survives_candidate_only_overlap(db_path: Path, new_reason: str) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _account(conn, "mm", "savings")
        _txn(conn, "old", "chk", "2025-02-01", -5_000, "Online transfer")
        conn.commit()
        first = _commit(conn, date_from="2025-02-01", date_to="2025-02-28")
        assert first["review_count"] == 1
        original = _links(conn, "review")[0]
        evidence = json.loads(original["evidence"])
        assert evidence["reason"] == "counterpart_not_ingested"

        _txn(conn, "new", "chk", "2025-03-15", -10_000, "Online transfer")
        if new_reason == "ambiguous_candidates":
            _txn(conn, "in1", "sav", "2025-03-15", 10_000, "Deposit")
            _txn(conn, "in2", "mm", "2025-03-16", 10_000, "Deposit")
        # Candidate evidence alone must not turn a missing-counterpart question into a component.
        evidence["candidates"] = [{"txn_id": "new", "side": "outflow"}]
        conn.execute(
            "UPDATE transfer_links SET evidence = ? WHERE id = ?",
            (json.dumps(evidence, sort_keys=True), original["id"]),
        )
        conn.commit()

        march = _commit(conn, date_from="2025-03-01", date_to="2025-03-31")
        assert march["matched_count"] == 0 and march["review_count"] == 1
        current = march["review"][0]
        assert current["leg_a_txn_id"] == "new"
        assert current["evidence"]["reason"] == new_reason
        reviews = {row["id"]: row for row in _links(conn, "review")}
        assert set(reviews) == {original["id"], current["id"]}
        assert json.loads(reviews[original["id"]]["evidence"]) == evidence
        assert review_transfers(conn, year=2025)["count"] == 2


def test_counterpart_review_replaces_ambiguous_review_with_same_anchor(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _account(conn, "mm", "savings")
        _txn(conn, "out", "chk", "2025-03-15", -10_000, "Online transfer")
        _txn(conn, "in1", "sav", "2025-03-15", 10_000, "Deposit")
        _txn(conn, "in2", "mm", "2025-03-16", 10_000, "Deposit")
        conn.commit()

        first = _commit(conn, date_from="2025-03-01", date_to="2025-03-31")
        assert first["review_count"] == 1
        original = _links(conn, "review")[0]
        assert json.loads(original["evidence"])["reason"] == "ambiguous_candidates"
        conn.execute("UPDATE transactions SET is_active = 0 WHERE id IN ('in1', 'in2')")
        conn.commit()

        second = _commit(conn, date_from="2025-03-01", date_to="2025-03-31")
        assert second["matched_count"] == 0 and second["review_count"] == 1
        current = second["review"][0]
        assert current["id"] != original["id"]
        assert current["leg_a_txn_id"] == original["leg_a_txn_id"] == "out"
        assert current["evidence"]["reason"] == "counterpart_not_ingested"
        assert [row["id"] for row in _links(conn, "review")] == [current["id"]]
        assert review_transfers(conn, year=2025)["count"] == 1
        assert detect_transfers(conn, "2025-03-01", "2025-03-31")["would_change"] == 0


def test_ambiguous_review_replaces_counterpart_review_on_component_member(db_path: Path) -> None:
    with connect(db_path) as conn:
        _account(conn, "chk")
        _account(conn, "sav", "savings")
        _txn(conn, "z_out", "chk", "2025-03-15", -10_000, "Online transfer")
        conn.commit()

        first = _commit(conn, date_from="2025-03-01", date_to="2025-03-31")
        assert first["review_count"] == 1
        original = _links(conn, "review")[0]
        assert original["leg_a_txn_id"] == "z_out"
        assert json.loads(original["evidence"])["reason"] == "counterpart_not_ingested"

        _txn(conn, "a_out", "chk", "2025-03-15", -10_000, "Online transfer")
        _txn(conn, "in", "sav", "2025-03-16", 10_000, "Deposit")
        conn.commit()
        second = _commit(conn, date_from="2025-03-01", date_to="2025-03-31")
        assert second["matched_count"] == 0 and second["review_count"] == 1
        current = second["review"][0]
        assert current["leg_a_txn_id"] == "a_out"
        assert current["evidence"]["reason"] == "ambiguous_candidates"
        assert {candidate["txn_id"] for candidate in current["evidence"]["candidates"]} == {"z_out", "in"}
        assert [row["id"] for row in _links(conn, "review")] == [current["id"]]
        assert review_transfers(conn, year=2025)["count"] == 1
