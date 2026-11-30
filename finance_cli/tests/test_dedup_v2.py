from __future__ import annotations

import json
from argparse import Namespace
from pathlib import Path

import pytest
from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.dedup import (
    SETTINGS_KEY_DEDUP_CONFIG,
    apply_dedup,
    compute_source_overlay,
    find_cross_format_duplicates,
    load_dedup_config,
    set_dedup_config,
)
from finance_cli.ledger_guard import undo_batch


def _setup_db(tmp_path: Path) -> Path:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    return db_path


def _insert_account(conn, account_id: str = "acct_a") -> None:
    conn.execute(
        "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending) VALUES (?, 'Test Bank', 'Test Card', 'credit_card', '1234')",
        (account_id,),
    )


def _insert_txn(conn, *, txn_id, account_id="acct_a", date="2025-01-10", amount_cents=-5000, description="AMAZON", source="csv_import", **extra) -> None:
    cols = ["id", "account_id", "dedupe_key", "date", "description", "amount_cents", "source", "is_active"]
    vals: list[object] = [txn_id, account_id, f"dedupe:{txn_id}", date, description, amount_cents, source, 1]
    for k, v in extra.items():
        cols.append(k)
        vals.append(v)
    ph = ", ".join("?" for _ in vals)
    conn.execute(f"INSERT INTO transactions ({', '.join(cols)}) VALUES ({ph})", tuple(vals))


def test_short_6char_descriptor_lag1_likely_with_reasons(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_account(conn)
        _insert_txn(conn, txn_id="csv_1", date="2025-01-10", description="AMAZON", source="csv_import")
        _insert_txn(conn, txn_id="pdf_1", date="2025-01-11", description="AMAZON", source="pdf_import")
        report = find_cross_format_duplicates(conn)
    assert len(report.matches) == 1
    m = report.matches[0]
    assert m.tier == "likely"
    assert m.date_diff_days == 1
    assert {"signal": "amount_exact"} in m.reasons
    assert {"signal": "date_lag", "days": 1} in m.reasons
    assert {"signal": "desc", "type": "exact"} in m.reasons
    assert any(r.get("signal") == "competitors" for r in m.reasons)
    d = m.as_dict()
    assert d["tier"] == "likely" and d["keep_id"] == "csv_1" and d["remove_id"] == "pdf_1"
    assert d["keep"] == "csv_1" and d["protections"] == []


def test_24_short_pairs(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_account(conn)
        for i in range(24):
            amt = -(1000 + i)
            _insert_txn(conn, txn_id=f"csv_{i}", date="2025-02-10", amount_cents=amt, description="AMAZON", source="csv_import")
            _insert_txn(conn, txn_id=f"pdf_{i}", date="2025-02-11", amount_cents=amt, description="AMAZON", source="pdf_import")
        report = find_cross_format_duplicates(conn)
    assert len(report.matches) == 24
    assert all(m.tier == "likely" for m in report.matches)


def test_config_defaults_and_show(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        cfg = load_dedup_config(conn)
    assert cfg["date_lag_days"] == 2
    assert cfg["min_desc_chars"] == 3
    assert cfg["review_amount_only_lag_days"] == 4
    assert cfg["per_account"] == {}
    assert cfg["source_priority"]["csv_import"] == 1


def test_config_set_preview_commit_and_undo(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        preview = set_dedup_config(conn, date_lag_days=5)
        assert preview["dry_run"] is True and preview["would_change"] == 1
        assert preview["plan_hash"] and preview["batch_id"] is None and preview["backup_path"] is None and preview["next"]
        assert conn.execute("SELECT COUNT(*) c FROM settings WHERE key=?", (SETTINGS_KEY_DEDUP_CONFIG,)).fetchone()["c"] == 0
        assert conn.execute("SELECT COUNT(*) c FROM ledger_batches").fetchone()["c"] == 0
        with pytest.raises(ValueError):
            set_dedup_config(conn, date_lag_days=3, commit=True)
        committed = set_dedup_config(conn, date_lag_days=5, commit=True, reason="widen lag", expect_plan=None)
        assert committed["dry_run"] is False and committed["batch_id"]
        row = conn.execute("SELECT value FROM settings WHERE key=?", (SETTINGS_KEY_DEDUP_CONFIG,)).fetchone()
        assert json.loads(row["value"])["date_lag_days"] == 5
        assert conn.execute("SELECT COUNT(*) c FROM ledger_batches").fetchone()["c"] == 1
        batch_id = committed["batch_id"]
        undo_batch(conn, batch_id, commit=True, reason="undo config")
        assert conn.execute("SELECT COUNT(*) c FROM settings WHERE key=?", (SETTINGS_KEY_DEDUP_CONFIG,)).fetchone()["c"] == 0


def test_config_set_cli_preview_and_commit(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path)
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    with connect(db_path) as conn:
        _insert_account(conn)
        conn.commit()
    code = main(["dedup", "config", "set", "--date-lag-days", "4"])
    payload = json.loads(capsys.readouterr().out)
    assert code == 0
    assert payload["data"]["dry_run"] is True
    assert payload["data"]["plan_hash"]
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) c FROM settings WHERE key=?", (SETTINGS_KEY_DEDUP_CONFIG,)).fetchone()["c"] == 0
    code = main(["dedup", "config", "show"])
    payload = json.loads(capsys.readouterr().out)
    assert payload["data"]["config"]["date_lag_days"] == 2


def test_per_account_lag_override_via_config_set(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_account(conn)
        _insert_txn(conn, txn_id="csv_1", date="2025-01-10", description="NETFLIX SUBSCRIPTION", source="csv_import")
        _insert_txn(conn, txn_id="pdf_1", date="2025-01-13", description="NETFLIX SUBSCRIPTION", source="pdf_import")
        conn.commit()
        before = find_cross_format_duplicates(conn)
        assert before.matches[0].tier == "review"  # lag 3 > default 2
        result = set_dedup_config(conn, account_id="acct_a", date_lag_days=5, commit=True, reason="per-account lag")
        assert result["dry_run"] is False
        after = find_cross_format_duplicates(conn)
    assert after.matches[0].tier == "likely"
    assert load_dedup_config(conn)["per_account"]["acct_a"]["date_lag_days"] == 5


def test_one_to_one_among_three_twins(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_account(conn)
        _insert_txn(conn, txn_id="csv_a", description="TARGET STORE", source="csv_import")
        _insert_txn(conn, txn_id="pdf_a", description="TARGET STORE", source="pdf_import")
        _insert_txn(conn, txn_id="pdf_b", description="TARGET STORE", source="pdf_import")
        report = find_cross_format_duplicates(conn)
    assert len(report.matches) == 1
    m = report.matches[0]
    assert m.keep_id == "csv_a" and m.remove_id in ("pdf_a", "pdf_b")
    comp = [r for r in m.reasons if r.get("signal") == "competitors"][0]
    assert comp["n"] >= 1


def test_classification_conflict_forces_review(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_account(conn)
        conn.execute("INSERT INTO categories (id, name) VALUES ('cat_a', 'A'), ('cat_b', 'B')")
        _insert_txn(conn, txn_id="csv_1", description="COFFEE SHOP", source="csv_import", category_id="cat_a", category_source="user", use_type="Personal")
        _insert_txn(conn, txn_id="pdf_1", description="COFFEE SHOP", source="pdf_import", category_id="cat_b", category_source="user", use_type="Business")
        report = find_cross_format_duplicates(conn)
    assert len(report.matches) == 1
    assert report.matches[0].tier == "review"
    assert "classification_conflict" in report.matches[0].protections


def test_split_and_transfer_protected_and_not_applied(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_account(conn)
        _insert_txn(conn, txn_id="csv_split", description="SPLIT THING", source="csv_import", split_group_id="grp1")
        _insert_txn(conn, txn_id="pdf_split", description="SPLIT THING", source="pdf_import")
        _insert_txn(conn, txn_id="csv_tr", date="2025-01-12", amount_cents=-7000, description="TRANSFER THING", source="csv_import")
        _insert_txn(conn, txn_id="pdf_tr", date="2025-01-12", amount_cents=-7000, description="TRANSFER THING", source="pdf_import")
        conn.execute(
            "INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, leg_b_txn_id, amount_cents) VALUES ('link1', 'own_account', 'matched', 'csv_tr', 'pdf_tr', 7000)"
        )
        conn.commit()
        report = find_cross_format_duplicates(conn)
        by_keep = {m.keep_id: m for m in report.matches}
        assert "split_family" in by_keep["csv_split"].protections
        assert "transfer_link" in by_keep["csv_tr"].protections
        assert all(m.tier == "review" for m in report.matches)
        removed = apply_dedup(conn, report)
        assert removed == 0
        rows = conn.execute("SELECT id, is_active FROM transactions WHERE id IN ('pdf_split','pdf_tr')").fetchall()
        assert all(r["is_active"] == 1 for r in rows)
        # forced applies
        assert apply_dedup(conn, report, force=True) == 2


def test_keeper_inherits_user_state(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_account(conn)
        conn.execute("INSERT INTO categories (id, name) VALUES ('cat_food', 'Food')")
        _insert_txn(conn, txn_id="csv_keep", description="GROCERY MART", source="csv_import")
        _insert_txn(conn, txn_id="pdf_remove", description="GROCERY MART", source="pdf_import", category_id="cat_food", category_source="user", use_type="Business", is_reviewed=1)
        conn.commit()
        report = find_cross_format_duplicates(conn)
        assert apply_dedup(conn, report) == 1
        keep = conn.execute("SELECT category_id, category_source, use_type, is_reviewed FROM transactions WHERE id='csv_keep'").fetchone()
        remove = conn.execute("SELECT is_active, inactive_reason FROM transactions WHERE id='pdf_remove'").fetchone()
    assert keep["category_id"] == "cat_food" and keep["category_source"] == "user"
    assert keep["use_type"] == "Business" and keep["is_reviewed"] == 1
    assert remove["is_active"] == 0 and remove["inactive_reason"] == "dedup"


def test_overlay(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_account(conn)
        _insert_txn(conn, txn_id="csv_1", date="2025-01-05", amount_cents=-1000, description="STORE ONE", source="csv_import")
        _insert_txn(conn, txn_id="pdf_1", date="2025-01-05", amount_cents=-1000, description="STORE ONE", source="pdf_import")
        _insert_txn(conn, txn_id="csv_lonely", date="2025-01-06", amount_cents=-2000, description="LONELY CSV", source="csv_import")
        _insert_txn(conn, txn_id="pdf_lonely", date="2025-01-06", amount_cents=-3000, description="LONELY PDF", source="pdf_import")
        result = compute_source_overlay(conn, account_id="acct_a", year=2025)
    assert result["sources"]["csv_import"]["min_date"] == "2025-01-05"
    assert len(result["overlaps"]) == 1
    pair = result["overlaps"][0]
    assert pair["paired"] == 1
    assert "csv_lonely" in pair["unpaired_a"]
    assert "pdf_lonely" in pair["unpaired_b"]
    assert "csv_lonely" in pair["overlap_unpaired"]


def test_overlay_and_explain_cli(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path)
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    with connect(db_path) as conn:
        _insert_account(conn)
        _insert_txn(conn, txn_id="csv_1", date="2025-01-05", amount_cents=-1000, description="STORE ONE", source="csv_import")
        _insert_txn(conn, txn_id="pdf_1", date="2025-01-05", amount_cents=-1000, description="STORE ONE", source="pdf_import")
        conn.commit()
    code = main(["dedup", "overlay", "--account-id", "acct_a", "--year", "2025"])
    payload = json.loads(capsys.readouterr().out)
    assert code == 0 and payload["data"]["overlaps"][0]["paired"] == 1
    code = main(["dedup", "cross-format", "--explain"])
    payload = json.loads(capsys.readouterr().out)
    assert code == 0
    assert payload["data"]["tier_counts"] == {"auto": 1}
    m = payload["data"]["matches"][0]
    assert m["tier"] == "auto" and m["reasons"] and m["protections"] == []


def test_keep_both_decision_skips_pair(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_account(conn)
        _insert_txn(conn, txn_id="csv_1", description="RENT CHECK", source="csv_import")
        _insert_txn(conn, txn_id="pdf_1", description="RENT CHECK", source="pdf_import")
        conn.execute(
            "INSERT INTO dedup_pair_decisions (id, txn_a, txn_b, decision, reason) "
            "VALUES ('keep_rent_pair', 'csv_1', 'pdf_1', 'keep_both', 'Separate rent transactions')"
        )
        report = find_cross_format_duplicates(conn)
    assert report.matches == []


def test_cross_format_commit_never_deactivates_review_tier(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = _setup_db(tmp_path)
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    with connect(db_path) as conn:
        _insert_account(conn)
        # Exact match, lag 4 days > date_lag_days=2 (within review window) -> review.
        _insert_txn(conn, txn_id="plaid_jan1", date="2025-01-01", amount_cents=-1500, description="UBER TRIP", source="plaid")
        _insert_txn(conn, txn_id="csv_jan5", date="2025-01-05", amount_cents=-1500, description="UBER TRIP", source="csv_import")
        # Substring match, lag 3 days > date_lag_days=2 -> review.
        _insert_txn(conn, txn_id="plaid_sub", date="2025-01-01", amount_cents=-2000, description="STARBUCKS COFFEE", source="plaid")
        _insert_txn(conn, txn_id="csv_sub", date="2025-01-04", amount_cents=-2000, description="STARBUCKS", source="csv_import")
        # Amount-only (key_only) pair 4 days apart, unrelated descriptions -> review.
        _insert_txn(conn, txn_id="plaid_lyft", date="2025-01-01", amount_cents=-3000, description="LYFT RIDE", source="plaid")
        _insert_txn(conn, txn_id="csv_shop", date="2025-01-05", amount_cents=-3000, description="STARBUCKS STORE", source="csv_import")
        conn.commit()
        report = find_cross_format_duplicates(conn)
        assert len(report.matches) == 3
        assert all(m.tier == "review" for m in report.matches)
        assert {m.match_type for m in report.matches} == {"exact", "substring", "key_only"}
        # Direct apply (default tiers) also refuses review pairs.
        assert apply_dedup(conn, report) == 0
    code = main(["dedup", "cross-format", "--commit", "--reason", "Apply automatic duplicate matches"])
    payload = json.loads(capsys.readouterr().out)
    assert code == 0
    assert payload["data"]["removed"] == 0
    assert payload["data"]["tier_counts"] == {"review": 3}
    assert "tier=review" in payload["cli_report"]
    # Explicitly selecting the automatic tier still leaves review pairs active.
    code = main(["dedup", "cross-format", "--tier", "auto", "--commit", "--reason", "Apply automatic duplicate matches"])
    payload = json.loads(capsys.readouterr().out)
    assert code == 0
    assert payload["data"]["removed"] == 0
    with connect(db_path) as conn:
        rows = conn.execute("SELECT id, is_active FROM transactions WHERE id IN ('plaid_jan1','plaid_sub','plaid_lyft','csv_jan5','csv_sub','csv_shop')").fetchall()
        assert all(r["is_active"] == 1 for r in rows)
        # Explicit force is the only default-path override.
        report = find_cross_format_duplicates(conn)
        assert apply_dedup(conn, report, force=True) == 3


def test_user_category_overrides_auto_category_on_keeper(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_account(conn)
        conn.execute("INSERT INTO categories (id, name) VALUES ('cat_auto', 'Auto'), ('cat_user', 'User')")
        _insert_txn(conn, txn_id="csv_keep", description="GROCERY MART", source="csv_import", category_id="cat_auto", category_source="keyword_rule")
        _insert_txn(conn, txn_id="pdf_remove", description="GROCERY MART", source="pdf_import", category_id="cat_user", category_source="user")
        conn.commit()
        report = find_cross_format_duplicates(conn)
        assert apply_dedup(conn, report) == 1
        keep = conn.execute("SELECT category_id, category_source FROM transactions WHERE id='csv_keep'").fetchone()
    assert keep["category_id"] == "cat_user" and keep["category_source"] == "user"


def test_ledger_path_inheritance_recorded_and_undoable(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_account(conn)
        conn.execute("INSERT INTO categories (id, name) VALUES ('cat_auto', 'Auto'), ('cat_user', 'User')")
        _insert_txn(conn, txn_id="csv_keep", description="GROCERY MART", source="csv_import", category_id="cat_auto", category_source="keyword_rule")
        _insert_txn(conn, txn_id="pdf_remove", description="GROCERY MART", source="pdf_import", category_id="cat_user", category_source="user", use_type="Business", is_reviewed=1)
        conn.commit()
        report = find_cross_format_duplicates(conn)
        assert apply_dedup(conn, report, use_ledger=True, ledger_reason="test ledger dedup") == 1
        keep = conn.execute("SELECT category_id, category_source, use_type, is_reviewed FROM transactions WHERE id='csv_keep'").fetchone()
        assert keep["category_id"] == "cat_user" and keep["category_source"] == "user"
        batch = conn.execute("SELECT id FROM ledger_batches").fetchone()
        assert batch is not None
        batch_id = batch["id"]
        rows = conn.execute("SELECT row_pk, new_json FROM ledger_batch_rows WHERE batch_id=? ORDER BY seq", (batch_id,)).fetchall()
        by_pk = {r["row_pk"]: json.loads(r["new_json"]) for r in rows}
        assert by_pk["csv_keep"]["category_id"] == "cat_user"
        assert by_pk["pdf_remove"]["is_active"] == 0
        undo_batch(conn, batch_id, commit=True, reason="undo dedup test")
        keep = conn.execute("SELECT category_id, category_source FROM transactions WHERE id='csv_keep'").fetchone()
        remove = conn.execute("SELECT is_active FROM transactions WHERE id='pdf_remove'").fetchone()
    assert keep["category_id"] == "cat_auto" and keep["category_source"] == "keyword_rule"
    assert remove["is_active"] == 1


def test_inherited_auto_category_not_relabelled_user(tmp_path: Path) -> None:
    db_path = _setup_db(tmp_path)
    with connect(db_path) as conn:
        _insert_account(conn)
        conn.execute("INSERT INTO categories (id, name) VALUES ('cat_auto', 'Auto')")
        _insert_txn(conn, txn_id="csv_keep", description="GROCERY MART", source="csv_import")
        _insert_txn(conn, txn_id="pdf_remove", description="GROCERY MART", source="pdf_import", category_id="cat_auto")
        conn.commit()
        report = find_cross_format_duplicates(conn)
        assert apply_dedup(conn, report) == 1
        keep = conn.execute("SELECT category_id, category_source FROM transactions WHERE id='csv_keep'").fetchone()
    assert keep["category_id"] == "cat_auto"
    assert keep["category_source"] != "user"
