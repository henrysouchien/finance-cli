from __future__ import annotations

import argparse
import sqlite3
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from finance_cli.commands import cat
from finance_cli.ledger_guard import count_key
from finance_cli.exceptions import ValidationError

from finance_cli.categorizer import (
    MatchResult,
    _resolve_prefix_match,
    apply_match,
    lookup_category_mapping,
    map_plaid_pfc_to_category,
    match_transaction,
    normalize_description,
)
from finance_cli.db import connect, initialize_database


def _seed_category(conn, name: str) -> str:
    category_id = uuid.uuid4().hex
    conn.execute(
        "INSERT INTO categories (id, name, is_system) VALUES (?, ?, 0)",
        (category_id, name),
    )
    conn.commit()
    return category_id


def _category_id_for_name(conn, name: str) -> str:
    row = conn.execute(
        "SELECT id FROM categories WHERE lower(name) = lower(?) ORDER BY rowid ASC LIMIT 1",
        (name,),
    ).fetchone()
    if row:
        return str(row["id"])
    return _seed_category(conn, name)


def _write_rules(path: Path, content: str) -> Path:
    rules_path = path / "rules.yaml"
    rules_path.write_text(content, encoding="utf-8")
    return rules_path


def _seed_rule(
    conn,
    pattern: str,
    category_id: str,
    use_type: str = "Any",
    priority: int = 0,
    confidence: float = 1.0,
    match_count: int = 0,
    is_confirmed: int = 1,
) -> str:
    rule_id = uuid.uuid4().hex
    conn.execute(
        """
        INSERT INTO vendor_memory (
            id, description_pattern, category_id, use_type, confidence,
            priority, is_enabled, is_confirmed, match_count
        ) VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?)
        """,
        (rule_id, normalize_description(pattern), category_id, use_type, confidence, priority, is_confirmed, match_count),
    )
    conn.commit()
    return rule_id


def _seed_transaction(conn, txn_id: str, description: str, is_payment: int = 0) -> None:
    conn.execute(
        """
        INSERT INTO transactions (
            id,
            date,
            description,
            amount_cents,
            source,
            is_active,
            is_payment
        ) VALUES (?, '2025-01-01', ?, -1000, 'manual', 1, ?)
        """,
        (txn_id, description, is_payment),
    )
    conn.commit()


def test_categorization_determinism(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        dining_id = _seed_category(conn, "Dining")
        _seed_rule(conn, "uber", dining_id, use_type="Any", priority=10, confidence=1.0, match_count=3)

        first = match_transaction(conn, "UBER TRIP 123456", use_type="Business")
        second = match_transaction(conn, "UBER TRIP 999999", use_type="Business")

    assert first is not None
    assert second is not None
    assert first.category_id == second.category_id
    assert first.category_source == "auto_prefix"


def test_prefix_tie_break_priority_confidence_match_count(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        dining_id = _seed_category(conn, "Dining")
        groceries_id = _seed_category(conn, "Groceries")

        _seed_rule(conn, "amazon", dining_id, use_type="Any", priority=1, confidence=0.5, match_count=1)
        _seed_rule(conn, "amaz", groceries_id, use_type="Any", priority=9, confidence=0.9, match_count=10)

        result = match_transaction(conn, "amazon market", use_type="Personal")

    assert result is not None
    assert result.category_id == dining_id


def test_ambiguity_guard_for_true_tie() -> None:
    rows = [
        {
            "id": "r1",
            "description_pattern": "uber",
            "category_id": "c1",
            "use_type": "Any",
            "confidence": 0.8,
            "priority": 1,
            "match_count": 5,
        },
        {
            "id": "r2",
            "description_pattern": "uber",
            "category_id": "c2",
            "use_type": "Any",
            "confidence": 0.8,
            "priority": 1,
            "match_count": 5,
        },
    ]

    result = _resolve_prefix_match(rows, "uber ride")
    assert result is not None
    assert result.category_source == "ambiguous"
    assert result.category_id is None


def test_prefix_tie_break_confidence_wins() -> None:
    rows = [
        {
            "id": "r1",
            "description_pattern": "uber",
            "category_id": "c1",
            "use_type": "Any",
            "confidence": 0.6,
            "priority": 5,
            "match_count": 10,
        },
        {
            "id": "r2",
            "description_pattern": "uber",
            "category_id": "c2",
            "use_type": "Any",
            "confidence": 0.9,
            "priority": 5,
            "match_count": 1,
        },
    ]

    result = _resolve_prefix_match(rows, "uber trip")
    assert result is not None
    assert result.category_source == "auto_prefix"
    assert result.category_id == "c2"
    assert result.category_rule_id == "r2"


def test_prefix_tie_break_match_count_wins() -> None:
    rows = [
        {
            "id": "r1",
            "description_pattern": "uber",
            "category_id": "c1",
            "use_type": "Any",
            "confidence": 0.8,
            "priority": 5,
            "match_count": 3,
        },
        {
            "id": "r2",
            "description_pattern": "uber",
            "category_id": "c2",
            "use_type": "Any",
            "confidence": 0.8,
            "priority": 5,
            "match_count": 12,
        },
    ]

    result = _resolve_prefix_match(rows, "uber trip")
    assert result is not None
    assert result.category_source == "auto_prefix"
    assert result.category_id == "c2"
    assert result.category_rule_id == "r2"


def test_unconfirmed_vendor_memory_confidence_is_capped(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        dining_id = _seed_category(conn, "Dining")
        _seed_rule(conn, "uber", dining_id, use_type="Any", is_confirmed=0)

        exact = match_transaction(conn, "UBER", use_type="Personal")
        prefix = match_transaction(conn, "UBER TRIP", use_type="Personal")

    assert exact is not None
    assert exact.category_source == "vendor_memory"
    assert exact.category_confidence == 0.7

    assert prefix is not None
    assert prefix.category_source == "auto_prefix"
    assert prefix.category_confidence == 0.7


def test_match_transaction_payment_keyword_short_circuits_vendor_memory(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    rules_path = _write_rules(
        tmp_path,
        "payment_keywords:\n"
        "- CREDIT CARD BILL PAYMENT\n",
    )
    initialize_database(db_path)

    with connect(db_path) as conn:
        payments_id = _category_id_for_name(conn, "Payments & Transfers")
        dining_id = _seed_category(conn, "Dining")
        _seed_rule(conn, "credit card bill payment", dining_id, use_type="Any")

        result = match_transaction(
            conn,
            "BANK OF AMERICA CREDIT CARD BILL PAYMENT",
            use_type="Personal",
            rules_path=rules_path,
        )

    assert result is not None
    assert result.category_id == payments_id
    assert result.category_source == "keyword_rule"
    assert result.category_rule_id is None
    assert result.is_payment is True


def test_match_transaction_auto_pymt_keyword_marks_payment(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    rules_path = _write_rules(
        tmp_path,
        "payment_keywords:\n"
        "- AUTO PYMT\n",
    )
    initialize_database(db_path)

    with connect(db_path) as conn:
        payments_id = _category_id_for_name(conn, "Payments & Transfers")
        result = match_transaction(
            conn,
            "BLOOMINGDALES DES:AUTO PYMT",
            use_type="Personal",
            rules_path=rules_path,
        )

    assert result is not None
    assert result.category_id == payments_id
    assert result.category_source == "keyword_rule"
    assert result.is_payment is True


def test_match_transaction_uses_explicit_rules_path(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(db_path)

    (tmp_path / "rules.yaml").write_text(
        'keyword_rules:\n  - keywords: ["AMZN"]\n    category: "Workspace Category"\n    priority: 0\n',
        encoding="utf-8",
    )
    explicit_rules_path = tmp_path / "web_rules.yaml"
    explicit_rules_path.write_text(
        'keyword_rules:\n  - keywords: ["AMZN"]\n    category: "Explicit Category"\n    priority: 0\n',
        encoding="utf-8",
    )

    with connect(db_path) as conn:
        workspace_category_id = _seed_category(conn, "Workspace Category")
        explicit_category_id = _seed_category(conn, "Explicit Category")

        default_result = match_transaction(conn, "AMZN MARKET", use_type="Personal")
        explicit_result = match_transaction(
            conn,
            "AMZN MARKET",
            use_type="Personal",
            rules_path=explicit_rules_path,
        )

    assert default_result is not None
    assert explicit_result is not None
    assert default_result.category_id == workspace_category_id
    assert explicit_result.category_id == explicit_category_id


def test_match_transaction_is_payment_input_short_circuits_before_normalize(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        payments_id = _seed_category(conn, "Payments & Transfers")
        result = match_transaction(conn, "", use_type="Personal", is_payment=True)

    assert result is not None
    assert result.category_id == payments_id
    assert result.category_source == "keyword_rule"
    assert result.is_payment is True


def test_apply_match_sets_is_payment_when_result_marks_payment(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        category_id = _seed_category(conn, "Payments & Transfers")
        txn_id = uuid.uuid4().hex
        _seed_transaction(conn, txn_id, "Payment transaction", is_payment=0)

        applied = apply_match(
            conn,
            txn_id,
            MatchResult(
                category_id=category_id,
                category_source="keyword_rule",
                category_confidence=0.9,
                category_rule_id=None,
                is_payment=True,
            ),
        )
        row = conn.execute("SELECT is_payment FROM transactions WHERE id = ?", (txn_id,)).fetchone()

    assert applied is True
    assert row["is_payment"] == 1


def test_apply_match_clears_is_payment_when_result_is_not_payment(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        category_id = _seed_category(conn, "Dining")
        txn_id = uuid.uuid4().hex
        _seed_transaction(conn, txn_id, "Already payment", is_payment=1)

        applied = apply_match(
            conn,
            txn_id,
            MatchResult(
                category_id=category_id,
                category_source="keyword_rule",
                category_confidence=0.9,
                category_rule_id=None,
                is_payment=False,
            ),
        )
        row = conn.execute("SELECT is_payment FROM transactions WHERE id = ?", (txn_id,)).fetchone()

    assert applied is True
    assert row["is_payment"] == 0


def test_keyword_categorization_does_not_execute_legacy_yaml_split(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    rules_path = _write_rules(
        tmp_path,
        "keyword_rules:\n"
        "- keywords: [COWORKING]\n"
        "  category: Rent\n"
        "  use_type: Business\n"
        "split_rules:\n"
        "- match:\n"
        "    keywords: [COWORKING]\n"
        "  business_pct: 25\n"
        "  business_category: Rent\n"
        "  personal_category: Rent\n",
    )

    with connect(db_path) as conn:
        category_id = _category_id_for_name(conn, "Rent")
        txn_id = uuid.uuid4().hex
        _seed_transaction(conn, txn_id, "COWORKING MEMBERSHIP")

        result = match_transaction(conn, "COWORKING MEMBERSHIP", rules_path=rules_path)
        assert result is not None
        assert result.category_source == "keyword_rule"
        assert apply_match(conn, txn_id, result, rules_path=rules_path) is True

        row = conn.execute(
            """
            SELECT category_id, category_source, use_type, amount_cents,
                   is_active, split_group_id, parent_transaction_id
              FROM transactions
             WHERE id = ?
            """,
            (txn_id,),
        ).fetchone()
        assert row["category_id"] == category_id
        assert row["category_source"] == "keyword_rule"
        assert row["use_type"] == "Business"
        assert row["amount_cents"] == -1000
        assert row["is_active"] == 1
        assert row["split_group_id"] is None
        assert row["parent_transaction_id"] is None
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 1


def test_lookup_category_mapping_exact_match_is_read_only(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        dining_id = _seed_category(conn, "Dining")
        conn.execute(
            """
            INSERT INTO category_mappings (
                id, source_category, source, category_id, created_by, match_count, is_enabled
            ) VALUES (?, ?, ?, ?, 'system', 0, 1)
            """,
            (uuid.uuid4().hex, "Restaurant-Restaurant", "plaid", dining_id),
        )
        conn.commit()

        resolved = lookup_category_mapping(conn, "restaurant-restaurant", "plaid")
        row = conn.execute(
            """
            SELECT match_count
              FROM category_mappings
             WHERE lower(source_category) = lower(?) AND source = 'plaid'
            """,
            ("Restaurant-Restaurant",),
        ).fetchone()

    assert resolved == dining_id
    assert row["match_count"] == 0


def test_lookup_category_mapping_uses_universal_fallback(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        travel_id = _seed_category(conn, "Travel")
        conn.execute(
            """
            INSERT INTO category_mappings (
                id, source_category, source, category_id, created_by, match_count, is_enabled
            ) VALUES (?, ?, NULL, ?, 'system', 0, 1)
            """,
            (uuid.uuid4().hex, "Airlines", travel_id),
        )
        conn.commit()

        resolved = lookup_category_mapping(conn, "airlines", "csv_import")
        row = conn.execute(
            """
            SELECT match_count
              FROM category_mappings
             WHERE lower(source_category) = lower(?) AND source IS NULL
            """,
            ("Airlines",),
        ).fetchone()

    assert resolved == travel_id
    assert row["match_count"] == 0


def test_map_plaid_pfc_gas_maps_to_transportation() -> None:
    category_name, is_payment = map_plaid_pfc_to_category(
        {"primary": "TRANSPORTATION", "detailed": "TRANSPORTATION_GAS"}
    )
    assert category_name == "Transportation"
    assert is_payment is False


def _cat_args(command: str, *options: str):
    parser = argparse.ArgumentParser()
    cat.register(parser.add_subparsers(dest="command", required=True), argparse.ArgumentParser(add_help=False))
    return parser.parse_args(["cat", command, *options])


def _category_snapshot(conn):
    tables = ["transactions", "categories", "vendor_memory", "category_mappings", "ai_categorization_log", "ledger_batches", "ledger_batch_rows"]
    return {table: [dict(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY id")] for table in tables}


@pytest.mark.parametrize(
    ("date_options", "expected_ids", "date_from", "date_to"),
    [
        (("--from", "2025-01-10", "--to", "2025-01-20"), {"start", "inside", "end"}, "2025-01-10", "2025-01-20"),
        (("--from", "2025-01-10"), {"start", "inside", "end", "after"}, "2025-01-10", None),
        (("--to", "2025-01-20"), {"before", "start", "inside", "end"}, None, "2025-01-20"),
    ],
)
@pytest.mark.parametrize("reason", [None, "  Reviewed monthly classifications  "])
def test_classify_use_type_inclusive_dates_and_optional_reason(
    tmp_path, date_options, expected_ids, date_from, date_to, reason
):
    path = tmp_path / "finance.db"
    initialize_database(path)
    rules = _write_rules(
        tmp_path,
        "category_overrides:\n"
        "- categories: [Travel]\n"
        "  force_use_type: Personal\n",
    )
    dates = {
        "before": "2025-01-09",
        "start": "2025-01-10",
        "inside": "2025-01-15",
        "end": "2025-01-20",
        "after": "2025-01-21",
    }
    reason_options = () if reason is None else ("--reason", reason)
    expected_reason = None if reason is None else reason.strip()
    with connect(path) as conn:
        category_id = _category_id_for_name(conn, "Travel")
        for txn_id, date in dates.items():
            _seed_transaction(conn, txn_id, "TRAVEL")
            conn.execute(
                "UPDATE transactions SET date = ?, category_id = ?, category_source = 'plaid' WHERE id = ?",
                (date, category_id, txn_id),
            )
        conn.commit()
        before = _category_snapshot(conn)
        changes_before = conn.total_changes

        preview_args = _cat_args("classify-use-type", *date_options, *reason_options)
        assert preview_args.func is cat.handle_classify_use_type
        preview = preview_args.func(preview_args, conn, rules)
        assert conn.total_changes == changes_before
        assert _category_snapshot(conn) == before
        assert preview["data"] == {
            "commit": False,
            "reason": expected_reason,
            "date_from": date_from,
            "date_to": date_to,
            "scanned_null_use_type": len(expected_ids),
            "candidate_updates": len(expected_ids),
            "saved": False,
            "would_update": len(expected_ids),
            "by_reason": {"keyword_rule": 0, "category_override": len(expected_ids)},
        }

        commit_args = _cat_args("classify-use-type", "--commit", *date_options, *reason_options)
        committed = commit_args.func(commit_args, conn, rules)
        commit_data = {k: v for k, v in preview["data"].items() if k != "would_update"}
        assert committed["data"] == {**commit_data, "commit": True, "saved": True, "updated": len(expected_ids)}
        assert {
            row["id"]: row["use_type"]
            for row in conn.execute("SELECT id, use_type FROM transactions")
        } == {
            txn_id: "Personal" if txn_id in expected_ids else None
            for txn_id in dates
        }


@pytest.mark.parametrize("reason", ["...", "<reason>", "'...'", '"<reason>"'])
def test_classify_use_type_rejects_placeholder_reason_without_writes(tmp_path, reason):
    path = tmp_path / "finance.db"
    initialize_database(path)
    rules = _write_rules(
        tmp_path,
        "category_overrides:\n"
        "- categories: [Travel]\n"
        "  force_use_type: Personal\n",
    )
    with connect(path) as conn:
        category_id = _category_id_for_name(conn, "Travel")
        _seed_transaction(conn, "travel", "TRAVEL")
        conn.execute(
            "UPDATE transactions SET category_id = ?, category_source = 'plaid' WHERE id = 'travel'",
            (category_id,),
        )
        conn.commit()
        before = _category_snapshot(conn)
        changes_before = conn.total_changes
        args = _cat_args("classify-use-type", "--commit", "--reason", reason)
        with pytest.raises(ValidationError, match="--reason.*placeholder"):
            args.func(args, conn, rules)
        assert conn.total_changes == changes_before
        assert _category_snapshot(conn) == before


@pytest.mark.parametrize("command", ["auto-categorize", "normalize"])
def test_category_cli_preview_default_and_explicit_commit_flags(command):
    args = _cat_args(command)
    assert args.commit is False
    assert not hasattr(args, "dry_run")
    assert args.reason is None
    assert args.expect_plan is None
    with pytest.raises(SystemExit):
        _cat_args(command, "--dry-run")


@pytest.mark.parametrize("command", ["auto-categorize", "normalize"])
def test_category_commit_requires_reason_before_mutation(tmp_path, command):
    path = tmp_path / "finance.db"
    initialize_database(path)
    with connect(path) as conn:
        before = _category_snapshot(conn)
        with pytest.raises(ValidationError, match="--reason"):
            _cat_args(command, "--commit").func(_cat_args(command, "--commit"), conn)
        assert _category_snapshot(conn) == before


def test_auto_preview_count_hash_and_shared_counter_commit(tmp_path):
    path = tmp_path / "finance.db"
    initialize_database(path)
    rules = _write_rules(tmp_path, "{}\n")
    with connect(path) as conn:
        category_id = _category_id_for_name(conn, "Groceries")
        rule_id = _seed_rule(conn, "market", category_id, match_count=4)
        _seed_transaction(conn, "a", "MARKET")
        _seed_transaction(conn, "b", "MARKET")
        before = _category_snapshot(conn)
        changes_before = conn.total_changes
        preview = cat.handle_auto_categorize(_cat_args("auto-categorize"), conn, rules)
        again = cat.handle_auto_categorize(_cat_args("auto-categorize"), conn, rules)
        assert conn.total_changes == changes_before
        assert _category_snapshot(conn) == before
        assert preview["data"]["dry_run"] is True
        assert preview["data"]["saved"] is False
        assert preview["data"]["would_update"] == preview["data"]["would_categorize"] == 2
        assert preview["data"]["would_change_rows"] == preview["data"]["would_change"] == 2
        assert "updated" not in preview["data"] and "rows_changed" not in preview["data"]
        assert preview["data"]["plan_hash"] == again["data"]["plan_hash"]
        assert "--commit --expect-plan " in preview["data"]["next"]
        assert "--reason " in preview["data"]["next"]
        args = _cat_args("auto-categorize", "--commit", "--reason", "Reviewed", "--expect-plan", preview["data"]["plan_hash"])
        committed = cat.handle_auto_categorize(args, conn, rules)
        assert committed["data"]["saved"] is True
        assert committed["data"]["updated"] == preview["data"]["would_update"]
        assert committed["data"]["rows_changed"] == preview["data"]["would_change_rows"]
        assert committed["data"]["plan_hash"] == preview["data"]["plan_hash"]
        assert conn.execute("SELECT match_count FROM vendor_memory WHERE id = ?", (rule_id,)).fetchone()[0] == 6
        batch = conn.execute("SELECT * FROM ledger_batches WHERE id = ?", (committed["data"]["batch_id"],)).fetchone()
        assert batch["rows_changed"] == 3
        assert batch["reason"] == "Reviewed"


@pytest.mark.parametrize("command", ["auto-categorize", "normalize"])
def test_category_stale_hash_rejects_without_mutation(tmp_path, command):
    path = tmp_path / "finance.db"
    initialize_database(path)
    rules = _write_rules(tmp_path, "{}\n")
    with connect(path) as conn:
        category_id = _category_id_for_name(conn, "Groceries")
        _seed_rule(conn, "market", category_id)
        _seed_transaction(conn, "a", "MARKET")
        before = _category_snapshot(conn)
        args = _cat_args(command, "--commit", "--reason", "Reviewed", "--expect-plan", "sha256:stale")
        with pytest.raises(ValueError, match="Nothing was saved"):
            args.func(args, conn, rules)
        assert _category_snapshot(conn) == before


def test_auto_commit_rolls_back_transactions_and_counters_on_failure(tmp_path):
    path = tmp_path / "finance.db"
    initialize_database(path)
    rules = _write_rules(tmp_path, "{}\n")
    with connect(path) as conn:
        category_id = _category_id_for_name(conn, "Groceries")
        _seed_rule(conn, "market", category_id, match_count=2)
        _seed_transaction(conn, "a", "MARKET")
        _seed_transaction(conn, "b", "MARKET")
        conn.execute("CREATE TRIGGER reject_second BEFORE UPDATE ON transactions WHEN NEW.id = 'b' BEGIN SELECT RAISE(ABORT, 'forced failure'); END")
        conn.commit()
        before = _category_snapshot(conn)
        with pytest.raises(sqlite3.IntegrityError, match="forced failure"):
            cat.handle_auto_categorize(_cat_args("auto-categorize", "--commit", "--reason", "Reviewed"), conn, rules)
        assert _category_snapshot(conn) == before


def test_normalize_read_only_plan_count_parity_and_atomic_commit(tmp_path):
    path = tmp_path / "finance.db"
    initialize_database(path)
    rules = _write_rules(tmp_path, "category_aliases:\n  Legacy food: Groceries\n")
    with connect(path) as conn:
        old_id = _seed_category(conn, "Legacy food")
        _seed_transaction(conn, "a", "OLD MERCHANT")
        conn.execute("UPDATE transactions SET source = 'csv_import', category_id = ? WHERE id = 'a'", (old_id,))
        conn.commit()
        before = _category_snapshot(conn)
        changes_before = conn.total_changes
        preview = cat.handle_normalize(_cat_args("normalize"), conn, rules)
        again = cat.handle_normalize(_cat_args("normalize"), conn, rules)
        assert conn.total_changes == changes_before
        assert _category_snapshot(conn) == before
        assert preview["data"]["plan_hash"] == again["data"]["plan_hash"]
        assert preview["data"]["saved"] is False
        assert preview["data"]["would_backfill_source_category"]["csv_pdf"] == 1
        assert preview["data"]["would_move_transactions"] == 1
        assert preview["data"]["would_remap_categories"] == 1
        assert preview["data"]["would_normalize"] == preview["data"]["would_change_rows"] == preview["data"]["would_change"]
        args = _cat_args("normalize", "--commit", "--reason", "Canonicalize", "--expect-plan", preview["data"]["plan_hash"])
        system_before = dict(conn.execute("SELECT id, is_system FROM categories").fetchall())
        committed = cat.handle_normalize(args, conn, rules)
        for field in ("normalized", "categories_remapped", "transactions_moved", "mappings_seeded", "canonical_marked", "rows_changed"):
            assert committed["data"][field] == preview["data"][count_key(field, saved=False)]
        system_after = dict(conn.execute("SELECT id, is_system FROM categories").fetchall())
        marked = sum(1 for pk, flag in system_after.items() if flag == 1 and system_before.get(pk) != 1)
        assert committed["data"]["canonical_marked"] == marked
        assert committed["data"]["plan_hash"] == preview["data"]["plan_hash"]
        txn = conn.execute("SELECT * FROM transactions WHERE id = 'a'").fetchone()
        assert txn["source_category"] == "Legacy food"
        assert txn["category_id"] == _category_id_for_name(conn, "Groceries")
        assert conn.execute("SELECT 1 FROM categories WHERE id = ?", (old_id,)).fetchone() is None


def test_normalize_commit_failure_rolls_back_all_planned_changes(tmp_path):
    path = tmp_path / "finance.db"
    initialize_database(path)
    rules = _write_rules(tmp_path, "category_aliases:\n  Legacy food: Groceries\n")
    with connect(path) as conn:
        old_id = _seed_category(conn, "Legacy food")
        _seed_transaction(conn, "a", "OLD MERCHANT")
        conn.execute("UPDATE transactions SET category_id = ? WHERE id = 'a'", (old_id,))
        conn.execute("CREATE TRIGGER reject_category_delete BEFORE DELETE ON categories BEGIN SELECT RAISE(ABORT, 'forced failure'); END")
        conn.commit()
        before = _category_snapshot(conn)
        with pytest.raises(sqlite3.IntegrityError, match="forced failure"):
            cat.handle_normalize(_cat_args("normalize", "--commit", "--reason", "Reviewed"), conn, rules)
        assert _category_snapshot(conn) == before


@pytest.mark.parametrize("command", ["auto-categorize", "normalize"])
def test_legacy_internal_category_namespace_still_commits(tmp_path, command):
    path = tmp_path / "finance.db"
    initialize_database(path)
    rules = _write_rules(tmp_path, "{}\n")
    with connect(path) as conn:
        category_id = _category_id_for_name(conn, "Groceries")
        _seed_rule(conn, "market", category_id)
        _seed_transaction(conn, "a", "MARKET")
        args = SimpleNamespace(dry_run=False, ai=False)
        handler = cat.handle_auto_categorize if command == "auto-categorize" else cat.handle_normalize
        result = handler(args, conn, rules)
        assert result["data"]["dry_run"] is False
        batch = conn.execute("SELECT reason FROM ledger_batches WHERE id = ?", (result["data"]["batch_id"],)).fetchone()
        assert batch["reason"] == f"Legacy internal cat.{command}"


@pytest.mark.parametrize("fail_log", [False, True])
def test_auto_ai_plan_is_read_only_and_all_changes_commit_atomically(tmp_path, monkeypatch, fail_log):
    from finance_cli import ai_categorizer

    path = tmp_path / "finance.db"
    initialize_database(path)
    rules = _write_rules(tmp_path, "ai_categorizer:\n  provider: claude\n  auto_remember: true\n")
    requested = []

    def batch(transactions, categories, **kwargs):
        requested.append([row["id"] for row in transactions])
        return ai_categorizer.BatchResult(
            results=[
                ai_categorizer.AICategorization(row["id"], "Groceries", "Personal", 0.9, "Food")
                for row in transactions
            ],
            provider="claude", model="claude-sonnet-4-6", prompt_hash="deterministic",
        )

    monkeypatch.setattr(ai_categorizer, "categorize_batch", batch)
    monkeypatch.setattr(ai_categorizer, "_resolve_categorizer_request", lambda **kwargs: None)
    monkeypatch.setattr(ai_categorizer, "_categorizer_user_id_for_billing", lambda: None)
    with connect(path) as conn:
        category_id = _category_id_for_name(conn, "Groceries")
        rule_id = _seed_rule(conn, "market", category_id)
        _seed_transaction(conn, "rule", "MARKET")
        _seed_transaction(conn, "ai", "UNFAMILIAR FOOD SELLER")
        _seed_transaction(conn, "reviewed", "REVIEWED SELLER")
        conn.execute("UPDATE transactions SET is_reviewed = 1 WHERE id = 'reviewed'")
        if fail_log:
            conn.execute("CREATE TRIGGER reject_ai_log BEFORE INSERT ON ai_categorization_log BEGIN SELECT RAISE(ABORT, 'forced failure'); END")
        conn.commit()
        before = _category_snapshot(conn)
        changes_before = conn.total_changes
        preview = cat.handle_auto_categorize(_cat_args("auto-categorize", "--ai"), conn, rules)
        assert conn.total_changes == changes_before
        assert _category_snapshot(conn) == before
        assert preview["data"]["saved"] is False
        assert preview["data"]["by_source"] == {"vendor_memory": 1}
        assert [row["id"] for row in preview["data"]["ai"]["sent_rows"]] == ["ai"]
        assert requested == []  # the preview names the rows it would send and calls no provider
        args = _cat_args("auto-categorize", "--ai", "--commit", "--reason", "Reviewed AI suggestions", "--expect-plan", preview["data"]["plan_hash"])
        if fail_log:
            with pytest.raises(Exception):
                cat.handle_auto_categorize(args, conn, rules)
            assert _category_snapshot(conn) == before
        else:
            committed = cat.handle_auto_categorize(args, conn, rules)
            assert requested == [["ai"]]
            assert committed["data"]["categorized"] == 2
            assert committed["data"]["by_source"] == {"vendor_memory": 1, "ai": 1}
            assert conn.execute("SELECT category_source FROM transactions WHERE id = 'ai'").fetchone()[0] == "ai"
            assert conn.execute("SELECT category_id FROM transactions WHERE id = 'reviewed'").fetchone()[0] is None
            assert conn.execute("SELECT COUNT(*) FROM ai_categorization_log").fetchone()[0] == 1
            assert conn.execute("SELECT COUNT(*) FROM vendor_memory").fetchone()[0] == 2
            assert conn.execute("SELECT match_count FROM vendor_memory WHERE id = ?", (rule_id,)).fetchone()[0] == 1
            assert conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0] == 1


@pytest.mark.parametrize("dry_run", [None, False])
def test_apply_match_dry_run_reports_real_change_without_writes(tmp_path, dry_run):
    path = tmp_path / "finance.db"
    initialize_database(path)
    with connect(path) as conn:
        category_id = _category_id_for_name(conn, "Groceries")
        rule_id = _seed_rule(conn, "MARKET", category_id)
        _seed_transaction(conn, "a", "MARKET")
        result = MatchResult(category_id, "vendor_memory", 1.0, rule_id, rule_id)
        before = _category_snapshot(conn)
        changes_before = conn.total_changes
        for _ in range(2):
            assert apply_match(conn, "a", result, dry_run=True) is True
            assert conn.total_changes == changes_before
            assert _category_snapshot(conn) == before

        commit_kwargs = {} if dry_run is None else {"dry_run": dry_run}
        assert apply_match(conn, "a", result, **commit_kwargs) is True
        assert conn.execute(
            "SELECT match_count FROM vendor_memory WHERE id = ?", (rule_id,)
        ).fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0] == 1

        committed = _category_snapshot(conn)
        changes_after_commit = conn.total_changes
        assert apply_match(conn, "a", result, dry_run=True) is False
        assert apply_match(conn, "a", result, **commit_kwargs) is False
        assert conn.total_changes == changes_after_commit
        assert _category_snapshot(conn) == committed


def test_auto_mapping_counter_is_planned_and_aggregated(tmp_path):
    path = tmp_path / "finance.db"
    initialize_database(path)
    rules = _write_rules(tmp_path, "{}\n")
    with connect(path) as conn:
        category_id = _category_id_for_name(conn, "Groceries")
        conn.execute(
            "INSERT INTO category_mappings (id, source_category, category_id, match_count) VALUES ('map', 'custom-source', ?, 7)",
            (category_id,),
        )
        _seed_transaction(conn, "a", "UNKNOWN ONE")
        _seed_transaction(conn, "b", "UNKNOWN TWO")
        conn.execute("UPDATE transactions SET source_category = 'custom-source' WHERE id IN ('a', 'b')")
        conn.commit()
        before = _category_snapshot(conn)
        preview = cat.handle_auto_categorize(_cat_args("auto-categorize"), conn, rules)
        assert _category_snapshot(conn) == before
        assert preview["data"]["would_categorize"] == preview["data"]["would_change"] == 2
        args = _cat_args("auto-categorize", "--commit", "--reason", "Mapped sources", "--expect-plan", preview["data"]["plan_hash"])
        committed = cat.handle_auto_categorize(args, conn, rules)
        assert committed["data"]["rows_changed"] == 2
        mapping = conn.execute("SELECT match_count, last_matched FROM category_mappings WHERE id = 'map'").fetchone()
        assert mapping["match_count"] == 9
        assert mapping["last_matched"] == "2025-01-01"


def test_auto_categorization_counts_only_rows_categorized_without_the_users_hand(tmp_path):
    from datetime import date

    from finance_cli.categorizer import auto_categorization

    path = tmp_path / "finance.db"
    initialize_database(path)
    with connect(path) as conn:
        category_id = _category_id_for_name(conn, "Groceries")
        rows = [
            # (id, date, category, source, is_payment, is_active)
            ("nov-vendor", "2026-11-03", category_id, "vendor_memory", 0, 1),
            ("nov-ai", "2026-11-04", category_id, "ai", 0, 1),
            ("nov-user", "2026-11-05", category_id, "user", 0, 1),
            ("nov-ruling", "2026-11-06", category_id, "ruling", 0, 1),
            ("nov-unsorted", "2026-11-07", None, None, 0, 1),
            ("nov-payment", "2026-11-08", category_id, "keyword_rule", 1, 1),
            ("nov-inactive", "2026-11-09", category_id, "keyword_rule", 0, 0),
            ("sep-plaid", "2026-09-10", category_id, "plaid", 0, 1),
            ("sep-user", "2026-09-11", category_id, "user", 0, 1),
            ("dec-next-month", "2026-12-01", category_id, "ai", 0, 1),
        ]
        for txn_id, txn_date, category, source, is_payment, is_active in rows:
            conn.execute(
                """INSERT INTO transactions (id, date, description, amount_cents, source, is_active, is_payment,
                                             category_id, category_source)
                   VALUES (?, ?, ?, -1000, 'manual', ?, ?, ?, ?)""",
                (txn_id, txn_date, txn_id, is_active, is_payment, category, source),
            )
        conn.commit()

        result = auto_categorization(conn, date(2026, 11, 29), months=3)
        # Mid-month the future-dated Dec 1 row does not complete November: its rate is not compared.
        mid_month = auto_categorization(conn, date(2026, 11, 20), months=3)

    assert result["months"] == [
        {"month": "2026-09", "transaction_count": 2, "auto_count": 1, "rate": 0.5},
        # October has no transactions: no rate, so no month-over-month comparison exists.
        {"month": "2026-10", "transaction_count": 0, "auto_count": 0, "rate": None},
        {"month": "2026-11", "transaction_count": 5, "auto_count": 2, "rate": 0.4},
    ]
    assert result["handled_count"] == 4
    # October holds no transaction: it is no data, not a complete month.
    assert result["complete_months"] == ["2026-09", "2026-11"]
    assert result["partial_month_labels"] == {}
    assert mid_month["complete_months"] == ["2026-09"]
    assert mid_month["partial_month_labels"] == {"2026-11": "through Nov 20"}
