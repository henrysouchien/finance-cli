from __future__ import annotations

import json
import sqlite3
from itertools import combinations
from pathlib import Path

import pytest

from finance_cli.__main__ import main
from finance_cli.db import (
    PREFERENCE_TABLES,
    RESERVED_MIGRATION_ASSIGNMENTS,
    _SYNC_CHANGELOG_TRACKED_TABLES,
    connect,
    initialize_database,
)
from finance_cli.dedup import (
    decide_dedup_pairs,
    find_cross_format_duplicates,
    find_same_source_duplicates,
    review_dedup_pairs,
)
from finance_cli.ledger_guard import undo_batch
from finance_cli.sync_protocol import REPLICATED_TABLES


@pytest.fixture
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    initialize_database(path)
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    with connect(path) as conn:
        _account(conn, "acct_a")
        conn.commit()
    return path


def _account(conn, account_id: str) -> None:
    conn.execute(
        "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending) "
        "VALUES (?, 'Test Bank', 'Test Card', 'credit_card', '1234')",
        (account_id,),
    )


def _txn(conn, txn_id: str, *, account_id="acct_a", date="2025-01-10",
         amount_cents=-5000, description="AMAZON", source="csv_import", **extra) -> None:
    values = {
        "id": txn_id, "account_id": account_id, "dedupe_key": f"dedupe:{txn_id}",
        "date": date, "description": description, "amount_cents": amount_cents,
        "source": source, "is_active": 1, **extra,
    }
    conn.execute(
        f"INSERT INTO transactions ({', '.join(values)}) "
        f"VALUES ({', '.join('?' for _ in values)})",
        tuple(values.values()),
    )


def _pairs(conn, count: int = 1, *, likely: bool = True) -> None:
    for i in range(count):
        _txn(conn, f"csv_{i}", amount_cents=-(1000 + i), date="2025-02-10")
        _txn(conn, f"pdf_{i}", amount_cents=-(1000 + i),
             date="2025-02-11" if likely else "2025-02-10", source="pdf_import")
    conn.commit()


def _decision(keep: str, remove: str, choice="keep_both", reason="Separate purchases") -> dict:
    return {"keep_id": keep, "remove_id": remove, "decision": choice, "reason": reason}


def _snapshot(conn) -> dict:
    return {
        table: [dict(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY rowid")]
        for table in ("transactions", "dedup_pair_decisions", "ledger_batches", "ledger_batch_rows")
    }


def _d0_preview(data: dict, *, changes: int) -> None:
    assert data["dry_run"] is True
    assert data["would_change"] == changes
    assert data["plan_hash"].startswith("sha256:")
    assert data["batch_id"] is None
    assert data["backup_path"] is None
    assert data["next"]


def _cli(capsys, args: list[str]) -> dict:
    assert main(args) == 0
    return json.loads(capsys.readouterr().out)["data"]


def _cli_rejected(capsys, args: list[str]) -> None:
    # Parser errors raise SystemExit; command validation returns a nonzero code.
    try:
        code = main(args)
    except SystemExit as exc:
        code = exc.code
    assert code not in (None, 0)
    capsys.readouterr()


@pytest.mark.parametrize("same_source", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
def test_keep_both_never_reproposed_in_either_id_order(db_path, same_source, reverse) -> None:
    with connect(db_path) as conn:
        _txn(conn, "a", source="csv_import")
        _txn(conn, "z", source="csv_import" if same_source else "pdf_import")
        conn.commit()
        if same_source:
            assert len(find_same_source_duplicates(conn)) == 1
        else:
            assert len(find_cross_format_duplicates(conn).matches) == 1
        keep, remove = ("z", "a") if reverse else ("a", "z")
        result = decide_dedup_pairs(conn, [_decision(keep, remove)], commit=True, reason="Both are real")
        assert result["removed"] == 0
        row = conn.execute("SELECT * FROM dedup_pair_decisions").fetchone()
        assert (row["txn_a"], row["txn_b"], row["decision"]) == ("a", "z", "keep_both")
        assert row["keeper_id"] is None
        assert find_cross_format_duplicates(conn).matches == []
        assert find_same_source_duplicates(conn) == []
        assert review_dedup_pairs(conn)["pair_count"] == 0
        assert conn.execute("SELECT SUM(is_active) FROM transactions").fetchone()[0] == 2
    # The exclusion is persisted, not just held in the matcher or connection.
    with connect(db_path) as conn:
        assert find_cross_format_duplicates(conn).matches == []
        assert find_same_source_duplicates(conn) == []


@pytest.mark.parametrize("blocked", [("a", "b"), ("b", "c"), ("a", "c")])
def test_same_source_three_rows_never_groups_a_blocked_pair(db_path, blocked) -> None:
    with connect(db_path) as conn:
        for txn_id in ("a", "b", "c"):
            _txn(conn, txn_id, created_at="2025-01-10 12:00:00")
        conn.commit()
        assert find_same_source_duplicates(conn)[0].count == 3
        decide_dedup_pairs(conn, [_decision(*reversed(blocked))], commit=True, reason="Keep distinct charges")
        groups = find_same_source_duplicates(conn)
        assert len(groups) == 1
        assert groups[0].count == 2
        assert groups[0].excess == 1
        for group in groups:
            ids = {row.transaction_id for row in group.rows}
            assert not set(blocked) <= ids
            assert sum(row.keep for row in group.rows) == 1
            assert all(tuple(sorted(pair)) != blocked for pair in combinations(sorted(ids), 2))


def test_decide_preview_is_read_only_d0_and_plan_is_order_stable(db_path) -> None:
    with connect(db_path) as conn:
        _pairs(conn, 2)
        decisions = [_decision("csv_0", "pdf_0"), _decision("csv_1", "pdf_1", "duplicate")]
        before = _snapshot(conn)
        changes = conn.total_changes
        preview = decide_dedup_pairs(conn, decisions, reason="Reviewed pairs")
        again = decide_dedup_pairs(conn, list(reversed(decisions)), reason="Reviewed pairs")
        _d0_preview(preview, changes=3)
        assert preview["pair_count"] == 2
        assert preview["would_remove"] == 1
        assert preview["saved"] is False and "removed" not in preview
        assert again["plan_hash"] == preview["plan_hash"]
        assert conn.total_changes == changes
        assert _snapshot(conn) == before
        committed = decide_dedup_pairs(
            conn, decisions, commit=True, reason="Reviewed pairs", expect_plan=preview["plan_hash"],
        )
        assert committed["plan_hash"] == preview["plan_hash"]
        assert committed["dry_run"] is False
        assert committed["batch_id"] and committed["backup_path"]


def test_cross_format_likely_24_preview_commit_one_batch_and_cli_undo(db_path, capsys) -> None:
    with connect(db_path) as conn:
        _pairs(conn, 24)
        before = _snapshot(conn)
    args = ["dedup", "cross-format", "--tier", "likely", "--expect-pairs", "24", "--reason", "Review 24 pairs"]
    preview = _cli(capsys, args)
    _d0_preview(preview, changes=48)
    assert preview["would_remove"] == 24
    assert preview["saved"] is False and "removed" not in preview
    assert preview["tier_counts"] == {"likely": 24}
    assert _cli(capsys, args)["plan_hash"] == preview["plan_hash"]
    with connect(db_path) as conn:
        assert _snapshot(conn) == before
    result = _cli(capsys, args + ["--commit", "--expect-plan", preview["plan_hash"]])
    assert result["removed"] == result["pair_count"] == 24
    assert result["dry_run"] is False
    assert result["plan_hash"] == preview["plan_hash"]
    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM dedup_pair_decisions WHERE decision='duplicate'").fetchone()[0] == 24
        rows = conn.execute("SELECT * FROM ledger_batch_rows").fetchall()
        assert len(rows) == 48
        assert {row["batch_id"] for row in rows} == {result["batch_id"]}
        inactive = conn.execute("SELECT id, inactive_reason FROM transactions WHERE is_active=0").fetchall()
        assert {row["id"] for row in inactive} == {f"pdf_{i}" for i in range(24)}
        assert all(row["inactive_reason"] == "dedup" for row in inactive)
    _cli(capsys, ["ledger", "undo", result["batch_id"], "--commit", "--reason", "Undo duplicate review"])
    with connect(db_path) as conn:
        restored = _snapshot(conn)
        assert restored["transactions"] == before["transactions"]
        assert restored["dedup_pair_decisions"] == []


@pytest.mark.parametrize("tier_args", [["--tier", "auto,likely"], ["--tier", "auto", "--tier", "likely"]])
def test_cross_format_tier_accepts_comma_and_repeated_flags(db_path, capsys, tier_args) -> None:
    with connect(db_path) as conn:
        _pairs(conn)
        _txn(conn, "csv_auto", amount_cents=-9000)
        _txn(conn, "pdf_auto", amount_cents=-9000, source="pdf_import")
        conn.commit()
    result = _cli(capsys, ["dedup", "cross-format", *tier_args, "--expect-pairs", "2"])
    assert result["pair_count"] == 2
    assert result["would_remove"] == 2
    assert result["tier_counts"] == {"auto": 1, "likely": 1}


@pytest.mark.parametrize("selection", ["file", "flags"])
def test_cross_format_explicit_pairs_are_selected_only_and_override_tier(db_path, tmp_path, capsys, selection) -> None:
    with connect(db_path) as conn:
        _pairs(conn, 3)
    if selection == "file":
        path = tmp_path / "pairs.json"
        path.write_text(json.dumps([{"keep_id": "csv_1", "remove_id": "pdf_1"}]))
        selected = ["--pairs", str(path)]
        expected = {"pdf_1"}
    else:
        selected = ["--pair", "csv_0:pdf_0", "--pair", "csv_2:pdf_2"]
        expected = {"pdf_0", "pdf_2"}
    result = _cli(capsys, ["dedup", "cross-format", "--tier", "auto", *selected,
                           "--expect-pairs", str(len(expected)), "--commit", "--reason", "Selected only"])
    assert result["removed"] == len(expected)
    with connect(db_path) as conn:
        inactive = {row[0] for row in conn.execute("SELECT id FROM transactions WHERE is_active=0")}
        assert inactive == expected
        assert conn.execute("SELECT COUNT(*) FROM dedup_pair_decisions").fetchone()[0] == len(expected)


@pytest.mark.parametrize("protection", ["split_family", "transfer_link"])
def test_explicit_pair_cannot_override_structural_protections(db_path, capsys, protection) -> None:
    with connect(db_path) as conn:
        _pairs(conn)
        if protection == "split_family":
            conn.execute("UPDATE transactions SET split_group_id='split_a' WHERE id='csv_0'")
        else:
            conn.execute(
                "INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, leg_b_txn_id, amount_cents) "
                "VALUES ('link_a', 'own_account', 'matched', 'csv_0', 'pdf_0', 1000)"
            )
        conn.commit()
        before = _snapshot(conn)
    _cli_rejected(capsys, ["dedup", "cross-format", "--pair", "csv_0:pdf_0", "--commit", "--reason", "Explicit review"])
    with connect(db_path) as conn:
        assert _snapshot(conn) == before
        with pytest.raises(ValueError, match=protection):
            decide_dedup_pairs(conn, [_decision("csv_0", "pdf_0", "duplicate")], commit=True, reason="Explicit review")
        assert _snapshot(conn) == before


@pytest.mark.parametrize("guard", ["count", "stale", "reason"])
def test_cross_format_guards_leave_transactions_decisions_and_ledger_unchanged(db_path, capsys, guard) -> None:
    with connect(db_path) as conn:
        _pairs(conn)
    args = ["dedup", "cross-format", "--tier", "likely"]
    preview = _cli(capsys, args + ["--reason", "Review pairs"])
    if guard == "count":
        commit_args = ["--commit", "--reason", "Review pairs", "--expect-pairs", "24"]
    elif guard == "stale":
        with connect(db_path) as conn:
            conn.execute("UPDATE transactions SET is_reviewed=1 WHERE id='pdf_0'")
            conn.commit()
        commit_args = ["--commit", "--reason", "Review pairs", "--expect-plan", preview["plan_hash"]]
    else:
        commit_args = ["--commit"]
    with connect(db_path) as conn:
        before = _snapshot(conn)
    _cli_rejected(capsys, args + commit_args)
    with connect(db_path) as conn:
        assert _snapshot(conn) == before


@pytest.mark.parametrize("guard", ["stale", "reason"])
def test_decide_commit_guards_leave_no_partial_decisions(db_path, guard) -> None:
    with connect(db_path) as conn:
        _pairs(conn, 2)
        decisions = [_decision("csv_0", "pdf_0"), _decision("csv_1", "pdf_1", "duplicate")]
        preview = decide_dedup_pairs(conn, decisions, reason="Reviewed")
        if guard == "stale":
            conn.execute("UPDATE transactions SET is_reviewed=1 WHERE id='pdf_1'")
            conn.commit()
            options = {"reason": "Reviewed", "expect_plan": preview["plan_hash"]}
        else:
            options = {}
        before = _snapshot(conn)
        with pytest.raises(ValueError):
            decide_dedup_pairs(conn, decisions, commit=True, **options)
        assert _snapshot(conn) == before


def test_review_groups_account_year_details_reasons_protections_and_template(db_path, capsys) -> None:
    with connect(db_path) as conn:
        _account(conn, "acct_b")
        for account, year, suffix in (("acct_a", 2025, "a"), ("acct_b", 2025, "b"), ("acct_a", 2024, "old")):
            _txn(conn, f"csv_{suffix}", account_id=account, date=f"{year}-03-01", description="REVIEW STORE", split_group_id=f"split_{suffix}")
            _txn(conn, f"pdf_{suffix}", account_id=account, date=f"{year}-03-01", description="REVIEW STORE", source="pdf_import")
        _txn(conn, "csv_auto", amount_cents=-9000)
        _txn(conn, "pdf_auto", amount_cents=-9000, source="pdf_import")
        conn.commit()
        before = _snapshot(conn)
        all_review = review_dedup_pairs(conn, year=2025)
        assert [group["account_id"] for group in all_review["groups"]] == ["acct_a", "acct_b"]
        assert all_review["pair_count"] == 2
        filtered = review_dedup_pairs(conn, account_id="acct_a", year=2025)
        assert _snapshot(conn) == before
    result = _cli(capsys, ["dedup", "review", "--account-id", "acct_a", "--year", "2025"])
    assert result == filtered
    assert result["account_id"] == "acct_a"
    assert result["year"] == 2025
    assert result["pair_count"] == 1
    assert len(result["groups"]) == 1
    group = result["groups"][0]
    assert group["account_id"] == "acct_a"
    pair = group["pairs"][0]
    assert pair["keep_id"] == "csv_a" and pair["remove_id"] == "pdf_a"
    assert pair["tier"] == "review"
    assert "split_family" in pair["protections"]
    assert pair["reasons"] and {"signal": "amount_exact"} in pair["reasons"]
    fields = {"id", "date", "amount_cents", "description", "source", "category_id", "use_type", "is_reviewed"}
    for side, txn_id, source in (("keep", "csv_a", "csv_import"), ("remove", "pdf_a", "pdf_import")):
        assert fields <= pair[side].keys()
        assert pair[side]["id"] == txn_id
        assert pair[side]["source"] == source
        assert pair[side]["date"] == "2025-03-01"
        assert pair[side]["amount_cents"] == -5000
        assert pair[side]["description"] == "REVIEW STORE"
    assert result["decision_template"] == [{
        "keep_id": "csv_a", "remove_id": "pdf_a", "decision": "duplicate|keep_both", "reason": "...",
    }]
    with connect(db_path) as conn:
        assert _snapshot(conn) == before


def test_decide_cli_mixed_decisions_inherit_user_state_one_batch_and_undo(db_path, tmp_path, capsys) -> None:
    with connect(db_path) as conn:
        _pairs(conn, 2)
        conn.execute("INSERT INTO categories (id, name) VALUES ('auto', 'Automatic'), ('user', 'User choice')")
        conn.execute("UPDATE transactions SET category_id='auto', category_source='keyword_rule' WHERE id='csv_1'")
        conn.execute(
            "UPDATE transactions SET category_id='user', category_source='user', use_type='Business', is_reviewed=1 "
            "WHERE id='pdf_1'"
        )
        conn.commit()
        before = _snapshot(conn)
    path = tmp_path / "decisions.json"
    path.write_text(json.dumps([
        _decision("pdf_0", "csv_0", reason="Both legitimate"),
        _decision("csv_1", "pdf_1", "duplicate", "Same receipt"),
    ]))
    args = ["dedup", "decide", "--pairs", str(path), "--reason", "Adjudicate reviewed pairs"]
    preview = _cli(capsys, args)
    _d0_preview(preview, changes=4)
    with connect(db_path) as conn:
        assert _snapshot(conn) == before
    result = _cli(capsys, args + ["--commit", "--expect-plan", preview["plan_hash"]])
    assert result["removed"] == 1
    assert result["pair_count"] == 2
    with connect(db_path) as conn:
        keep = conn.execute("SELECT * FROM transactions WHERE id='csv_1'").fetchone()
        assert (keep["category_id"], keep["category_source"], keep["use_type"], keep["is_reviewed"]) == ("user", "user", "Business", 1)
        remove = conn.execute("SELECT * FROM transactions WHERE id='pdf_1'").fetchone()
        assert remove["is_active"] == 0 and remove["inactive_reason"] == "dedup"
        assert conn.execute("SELECT SUM(is_active) FROM transactions WHERE id IN ('csv_0', 'pdf_0')").fetchone()[0] == 2
        decisions = conn.execute("SELECT * FROM dedup_pair_decisions ORDER BY txn_a").fetchall()
        assert [(row["txn_a"], row["txn_b"], row["decision"], row["reason"]) for row in decisions] == [
            ("csv_0", "pdf_0", "keep_both", "Both legitimate"),
            ("csv_1", "pdf_1", "duplicate", "Same receipt"),
        ]
        assert decisions[1]["keeper_id"] == "csv_1"
        assert conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0] == 1
        rows = conn.execute("SELECT * FROM ledger_batch_rows").fetchall()
        assert len(rows) == 4
        assert {row["batch_id"] for row in rows} == {result["batch_id"]}
        assert {row["row_pk"] for row in rows} == {"csv_1", "pdf_1", *(row["id"] for row in decisions)}
    _cli(capsys, ["ledger", "undo", result["batch_id"], "--commit", "--reason", "Restore review"])
    with connect(db_path) as conn:
        restored = _snapshot(conn)
        assert restored["transactions"] == before["transactions"]
        assert restored["dedup_pair_decisions"] == before["dedup_pair_decisions"]


def test_keep_both_upsert_preserves_identity_and_undo_restores_previous_decision(db_path) -> None:
    with connect(db_path) as conn:
        _pairs(conn)
        decide_dedup_pairs(conn, [_decision("csv_0", "pdf_0", reason="Initial review")],
                          commit=True, reason="Initial review", actor="user")
        previous = dict(conn.execute("SELECT * FROM dedup_pair_decisions").fetchone())
        result = decide_dedup_pairs(conn, [_decision("pdf_0", "csv_0", reason="Updated rationale")],
                                   commit=True, reason="Correct rationale", actor="agent")
        updated = dict(conn.execute("SELECT * FROM dedup_pair_decisions").fetchone())
        assert updated["id"] == previous["id"]
        assert updated["created_at"] == previous["created_at"]
        assert updated["reason"] == "Updated rationale"
        assert updated["decided_by"] == "agent"
        assert conn.execute("SELECT COUNT(*) FROM dedup_pair_decisions").fetchone()[0] == 1
        assert result["would_change"] == 1 and result["removed"] == 0
        undo_batch(conn, result["batch_id"], commit=True, reason="Restore initial review")
        assert dict(conn.execute("SELECT * FROM dedup_pair_decisions").fetchone()) == previous
        assert conn.execute("SELECT SUM(is_active) FROM transactions").fetchone()[0] == 2


def test_removed_include_key_only_flag_is_rejected_without_writes(db_path, capsys) -> None:
    with connect(db_path) as conn:
        _pairs(conn)
        before = _snapshot(conn)
    _cli_rejected(capsys, ["dedup", "cross-format", "--include-key-only", "--commit", "--reason", "Old unsafe option"])
    with connect(db_path) as conn:
        assert _snapshot(conn) == before


def test_decision_migration_canonical_constraints_sync_and_reset_registries(db_path) -> None:
    assert RESERVED_MIGRATION_ASSIGNMENTS[83] == "dedup_pair_decisions"
    assert "dedup_pair_decisions" in PREFERENCE_TABLES
    assert "dedup_pair_decisions" in _SYNC_CHANGELOG_TRACKED_TABLES
    assert "dedup_pair_decisions" in REPLICATED_TABLES
    with connect(db_path) as conn:
        _pairs(conn)
        triggers = {row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name='dedup_pair_decisions'"
        )}
        assert {f"_sync_log_dedup_pair_decisions_{op}" for op in ("insert", "update", "delete")} <= triggers
        for txn_a, txn_b, decision in (("pdf_0", "csv_0", "keep_both"), ("csv_0", "csv_0", "keep_both"),
                                      ("csv_0", "pdf_0", "not_duplicate")):
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "INSERT INTO dedup_pair_decisions (id, txn_a, txn_b, decision, reason) VALUES ('invalid', ?, ?, ?, 'review')",
                    (txn_a, txn_b, decision),
                )
        conn.execute(
            "INSERT INTO dedup_pair_decisions (id, txn_a, txn_b, decision, reason) "
            "VALUES ('valid', 'csv_0', 'pdf_0', 'keep_both', 'review')"
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO dedup_pair_decisions (id, txn_a, txn_b, decision, reason) "
                "VALUES ('another', 'csv_0', 'pdf_0', 'duplicate', 'review')"
            )
