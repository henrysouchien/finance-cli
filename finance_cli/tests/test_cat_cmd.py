from __future__ import annotations

import json
import uuid
from pathlib import Path

import pytest

from finance_cli.__main__ import main
from finance_cli.categorizer import MatchResult
from finance_cli.db import connect, initialize_database


def _write_rules(path: Path) -> None:
    path.write_text(
        (
            "category_aliases:\n"
            '  "Restaurant-Restaurant": "Dining"\n'
            '  "Miscellaneous": null\n'
        ),
        encoding="utf-8",
    )


def _seed_legacy_categories_and_transactions(db_path: Path) -> dict[str, str]:
    ids = {
        "legacy_restaurant": uuid.uuid4().hex,
        "legacy_other": uuid.uuid4().hex,
        "txn_csv": uuid.uuid4().hex,
        "txn_other": uuid.uuid4().hex,
        "txn_plaid": uuid.uuid4().hex,
    }
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO categories (id, name, is_system) VALUES (?, 'Restaurant-Restaurant', 0)",
            (ids["legacy_restaurant"],),
        )
        conn.execute(
            "INSERT INTO categories (id, name, is_system) VALUES (?, 'Miscellaneous', 0)",
            (ids["legacy_other"],),
        )
        conn.execute(
            """
            INSERT INTO transactions (
                id,
                date,
                description,
                amount_cents,
                category_id,
                source,
                is_active
            ) VALUES (?, '2026-01-01', 'CSV Legacy Restaurant', -1500, ?, 'csv_import', 1)
            """,
            (ids["txn_csv"], ids["legacy_restaurant"]),
        )
        conn.execute(
            """
            INSERT INTO transactions (
                id,
                date,
                description,
                amount_cents,
                category_id,
                source,
                is_active
            ) VALUES (?, '2026-01-02', 'CSV Misc', -900, ?, 'csv_import', 1)
            """,
            (ids["txn_other"], ids["legacy_other"]),
        )
        conn.execute(
            """
            INSERT INTO transactions (
                id,
                date,
                description,
                amount_cents,
                source,
                raw_plaid_json,
                is_active
            ) VALUES (?, '2026-01-03', 'Plaid Txn', -700, 'plaid', ?, 1)
            """,
            (
                ids["txn_plaid"],
                json.dumps({"personal_finance_category": {"detailed": "FOOD_AND_DRINK_RESTAURANT"}}),
            ),
        )
        conn.commit()
    return ids


def test_cat_normalize_dry_run_reports_counts(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)
    _write_rules(tmp_path / "rules.yaml")
    ids = _seed_legacy_categories_and_transactions(db_path)

    code = main(["cat", "normalize"])
    assert code == 0
    payload = json.loads(capsys.readouterr().out)

    assert payload["status"] == "success"
    assert payload["cli_report"].splitlines()[0] == "[PREVIEW] Would normalize categories"
    assert payload["data"]["dry_run"] is True
    assert payload["data"]["saved"] is False
    assert payload["data"]["would_backfill_source_category"]["plaid"] == 1
    assert payload["data"]["would_backfill_source_category"]["csv_pdf"] == 2
    assert payload["data"]["would_seed_mappings"] == 2
    assert payload["data"]["would_remap_categories"] == 2
    assert payload["data"]["would_move_transactions"] == 1
    assert payload["data"]["would_null_transactions"] == 1

    with connect(db_path) as conn:
        legacy = conn.execute(
            "SELECT id FROM categories WHERE id IN (?, ?)",
            (ids["legacy_restaurant"], ids["legacy_other"]),
        ).fetchall()
        assert len(legacy) == 2

        source_row = conn.execute(
            "SELECT source_category FROM transactions WHERE id = ?",
            (ids["txn_plaid"],),
        ).fetchone()
        assert source_row["source_category"] is None


def test_cat_normalize_remaps_and_deletes_legacy_categories(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)
    _write_rules(tmp_path / "rules.yaml")
    ids = _seed_legacy_categories_and_transactions(db_path)

    code = main(["cat", "normalize", "--commit", "--reason", "Normalize legacy categories"])
    assert code == 0
    payload = json.loads(capsys.readouterr().out)

    assert payload["status"] == "success"
    assert payload["cli_report"].splitlines()[0] == "Normalized categories"
    assert payload["data"]["dry_run"] is False
    assert payload["data"]["transactions_moved"] == 1
    assert payload["data"]["transactions_nulled"] == 1

    with connect(db_path) as conn:
        legacy = conn.execute(
            "SELECT id FROM categories WHERE id IN (?, ?)",
            (ids["legacy_restaurant"], ids["legacy_other"]),
        ).fetchall()
        assert legacy == []

        dining = conn.execute("SELECT id, is_system FROM categories WHERE name = 'Dining'").fetchone()
        assert dining is not None
        assert dining["is_system"] == 1

        csv_txn = conn.execute(
            "SELECT category_id, source_category FROM transactions WHERE id = ?",
            (ids["txn_csv"],),
        ).fetchone()
        assert csv_txn["category_id"] == dining["id"]
        assert csv_txn["source_category"] == "Restaurant-Restaurant"

        other_txn = conn.execute(
            "SELECT category_id, source_category FROM transactions WHERE id = ?",
            (ids["txn_other"],),
        ).fetchone()
        assert other_txn["category_id"] is None
        assert other_txn["source_category"] == "Miscellaneous"

        plaid_txn = conn.execute(
            "SELECT source_category FROM transactions WHERE id = ?",
            (ids["txn_plaid"],),
        ).fetchone()
        assert plaid_txn["source_category"] == "FOOD_AND_DRINK_RESTAURANT"


def test_cat_auto_categorize_reprocesses_mapping_sources_and_skips_reviewed(tmp_path: Path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    category_id = uuid.uuid4().hex
    txn_ids = {
        "null": uuid.uuid4().hex,
        "ambiguous": uuid.uuid4().hex,
        "institution": uuid.uuid4().hex,
        "plaid": uuid.uuid4().hex,
        "category_mapping": uuid.uuid4().hex,
        "user": uuid.uuid4().hex,
        "keyword_rule": uuid.uuid4().hex,
        "vendor_memory": uuid.uuid4().hex,
        "ai": uuid.uuid4().hex,
        "inactive_institution": uuid.uuid4().hex,
        "reviewed_null": uuid.uuid4().hex,
        "reviewed_category_mapping": uuid.uuid4().hex,
    }

    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO categories (id, name, is_system) VALUES (?, 'Dining', 1)",
            (category_id,),
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, category_source, source, is_active)
            VALUES (?, '2026-01-01', 'ROW NULL', -100, NULL, NULL, 'manual', 1)
            """,
            (txn_ids["null"],),
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, category_source, source, is_active)
            VALUES (?, '2026-01-01', 'ROW AMBIGUOUS', -100, ?, 'ambiguous', 'manual', 1)
            """,
            (txn_ids["ambiguous"], category_id),
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, category_source, source, is_active)
            VALUES (?, '2026-01-01', 'ROW INSTITUTION', -100, ?, 'institution', 'csv_import', 1)
            """,
            (txn_ids["institution"], category_id),
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, category_source, source, is_active)
            VALUES (?, '2026-01-01', 'ROW PLAID', -100, ?, 'plaid', 'plaid', 1)
            """,
            (txn_ids["plaid"], category_id),
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, category_source, source, is_active)
            VALUES (?, '2026-01-01', 'ROW CATEGORY_MAPPING', -100, ?, 'category_mapping', 'csv_import', 1)
            """,
            (txn_ids["category_mapping"], category_id),
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, category_source, source, is_active)
            VALUES (?, '2026-01-01', 'ROW USER', -100, ?, 'user', 'manual', 1)
            """,
            (txn_ids["user"], category_id),
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, category_source, source, is_active)
            VALUES (?, '2026-01-01', 'ROW KEYWORD', -100, ?, 'keyword_rule', 'manual', 1)
            """,
            (txn_ids["keyword_rule"], category_id),
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, category_source, source, is_active)
            VALUES (?, '2026-01-01', 'ROW MEMORY', -100, ?, 'vendor_memory', 'manual', 1)
            """,
            (txn_ids["vendor_memory"], category_id),
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, category_source, source, is_active)
            VALUES (?, '2026-01-01', 'ROW AI', -100, ?, 'ai', 'manual', 1)
            """,
            (txn_ids["ai"], category_id),
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, category_source, source, is_active)
            VALUES (?, '2026-01-01', 'ROW INACTIVE INSTITUTION', -100, ?, 'institution', 'csv_import', 0)
            """,
            (txn_ids["inactive_institution"], category_id),
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, category_source, source, is_active, is_reviewed)
            VALUES (?, '2026-01-01', 'ROW REVIEWED NULL', -100, NULL, NULL, 'manual', 1, 1)
            """,
            (txn_ids["reviewed_null"],),
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, category_source, source, is_active, is_reviewed)
            VALUES (?, '2026-01-01', 'ROW REVIEWED CATEGORY_MAPPING', -100, ?, 'category_mapping', 'manual', 1, 1)
            """,
            (txn_ids["reviewed_category_mapping"], category_id),
        )
        conn.commit()

    seen: list[str] = []

    def _fake_match(conn, description, use_type, source_category=None, is_payment=False):
        seen.append(str(description))
        return None

    monkeypatch.setattr("finance_cli.commands.cat.match_transaction", _fake_match)

    code = main(["cat", "auto-categorize"])
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "success"

    assert set(seen) == {
        "ROW NULL",
        "ROW AMBIGUOUS",
        "ROW INSTITUTION",
        "ROW PLAID",
        "ROW CATEGORY_MAPPING",
    }


def test_cat_auto_categorize_summary_total_amount_matches_previewed_rows(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)

    category_id = uuid.uuid4().hex
    matched_expense_id = uuid.uuid4().hex
    matched_refund_id = uuid.uuid4().hex
    unmatched_id = uuid.uuid4().hex

    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO categories (id, name, is_system) VALUES (?, 'Dining', 1)",
            (category_id,),
        )
        for txn_id, description, amount_cents in (
            (matched_expense_id, "MATCHED EXPENSE", -1234),
            (matched_refund_id, "MATCHED REFUND", 500),
            (unmatched_id, "UNMATCHED ROW", -999),
        ):
            conn.execute(
                """
                INSERT INTO transactions (
                    id, date, description, amount_cents, source, is_active
                ) VALUES (?, '2026-01-01', ?, ?, 'manual', 1)
                """,
                (txn_id, description, amount_cents),
            )
        conn.commit()

    def _fake_match(conn, description, use_type, source_category=None, is_payment=False):
        if not str(description).startswith("MATCHED"):
            return None
        return MatchResult(
            category_id=category_id,
            category_source="keyword_rule",
            category_confidence=1.0,
            category_rule_id=None,
        )

    monkeypatch.setattr("finance_cli.commands.cat.match_transaction", _fake_match)

    code = main(["cat", "auto-categorize"])
    assert code == 0
    payload = json.loads(capsys.readouterr().out)

    assert payload["status"] == "success"
    assert payload["data"]["would_update"] == 2 and payload["data"]["saved"] is False
    assert payload["summary"] == {
        "total_transactions": 2,
        "total_amount": -7.34,
    }
    assert payload["cli_report"].splitlines()[0] == "[PREVIEW] Would auto-categorize 2 transactions"

    with connect(db_path) as conn:
        rows = conn.execute(
            """
            SELECT id, category_id
              FROM transactions
             WHERE id IN (?, ?, ?)
             ORDER BY id
            """,
            (matched_expense_id, matched_refund_id, unmatched_id),
        ).fetchall()

    assert all(row["category_id"] is None for row in rows)

    code = main(["cat", "auto-categorize", "--commit", "--reason", "Apply matched categories"])
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "success"
    assert payload["data"]["updated"] == 2
    assert payload["cli_report"].splitlines()[0] == "Auto-categorized 2 transactions"


def test_cat_auto_categorize_ai_preview_lists_the_rows_it_would_send_without_calling_the_provider(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    import shlex
    from finance_cli import ai_categorizer

    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)
    (tmp_path / "rules.yaml").write_text(
        "ai_categorizer:\n  provider: claude\n  auto_remember: true\n",
        encoding="utf-8",
    )

    with connect(db_path) as conn:
        dining_id = uuid.uuid4().hex
        plaid_cat_id = uuid.uuid4().hex
        conn.execute("INSERT INTO categories (id, name, is_system) VALUES (?, 'Dining', 1)", (dining_id,))
        conn.execute("INSERT INTO categories (id, name, is_system) VALUES (?, 'Shopping', 1)", (plaid_cat_id,))
        conn.execute(
            "INSERT INTO vendor_memory (id, description_pattern, use_type, category_id, confidence, is_enabled, is_confirmed) "
            "VALUES ('deleted_cat_mem', 'stale memory vendor', 'Any', NULL, 1.0, 1, 1)"
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, source, is_active)
            VALUES ('txn_ai_1', '2026-01-10', 'NOVEL BISTRO', -2500, 'manual', 1)
            """
        )
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, category_source, source, is_active)
            VALUES ('txn_rule_nulled', '2026-01-11', 'STALE MEMORY VENDOR', -1800, ?, 'plaid', 'plaid', 1)
            """,
            (plaid_cat_id,),
        )
        conn.commit()

    # Non-AI preview still pins --expect-plan in next.
    code = main(["cat", "auto-categorize"])
    assert code == 0
    non_ai_preview = json.loads(capsys.readouterr().out)
    assert "--expect-plan " in non_ai_preview["data"]["next"]

    call_num = {"n": 0}

    def _varying_batch(transactions, categories, **kwargs):
        call_num["n"] += 1
        n = call_num["n"]
        return ai_categorizer.BatchResult(
            results=[
                ai_categorizer.AICategorization(
                    transaction_id=str(row["id"]),
                    category_name="Dining",
                    use_type="Personal",
                    confidence=0.93 if n == 1 else 0.64,
                    reasoning=f"Meal pass {n}",
                )
                for row in transactions
            ],
            provider="claude",
            model="claude-sonnet-4-6",
            prompt_hash=f"hash_{n}",
            input_tokens=10 + n,
            output_tokens=5 + n,
        )

    monkeypatch.setattr(ai_categorizer, "categorize_batch", _varying_batch)
    monkeypatch.setattr(ai_categorizer, "_resolve_categorizer_request", lambda **kwargs: None)
    monkeypatch.setattr(ai_categorizer, "_categorizer_user_id_for_billing", lambda: None)
    monkeypatch.setattr(ai_categorizer, "record_and_settle_cost", lambda *args, **kwargs: None)

    code = main(["cat", "auto-categorize", "--ai"])
    assert code == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["status"] == "success"
    assert preview["data"]["dry_run"] is True and preview["data"]["saved"] is False
    # The preview names what the AI pass would send and calls nothing: no provider call, no spend.
    assert call_num["n"] == 0
    assert preview["data"]["ai"]["would_send"] == 2
    assert {row["id"] for row in preview["data"]["ai"]["sent_rows"]} == {"txn_ai_1", "txn_rule_nulled"}
    assert "--expect-plan " in preview["data"]["next"]
    assert "--commit" in preview["data"]["next"]

    with connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM ai_categorization_log").fetchone()[0] == 0

    next_argv = shlex.split(preview["data"]["next"])[1:]
    code = main(next_argv)
    assert code == 0
    committed = json.loads(capsys.readouterr().out)
    assert committed["status"] == "success"
    assert committed["data"]["dry_run"] is False
    assert committed["data"]["updated"] == 2
    assert call_num["n"] == 1

    with connect(db_path) as conn:
        rows = {
            row["id"]: dict(row)
            for row in conn.execute("SELECT id, category_id, category_source, category_confidence FROM transactions")
        }
        assert rows["txn_ai_1"]["category_id"] == dining_id
        assert rows["txn_ai_1"]["category_source"] == "ai"
        assert rows["txn_rule_nulled"]["category_id"] == dining_id
        assert rows["txn_rule_nulled"]["category_source"] == "ai"
        logs = [
            dict(row)
            for row in conn.execute(
                "SELECT transaction_id, confidence, reasoning FROM ai_categorization_log ORDER BY transaction_id"
            )
        ]
        assert len(logs) == 2
        assert all(log["reasoning"] == "Meal pass 1" for log in logs)

        # A row that needs a category arrives after the preview: the approved commit would send rows its preview did
        # not list, so it sends and saves nothing.
        conn.execute(
            "INSERT INTO transactions (id, date, description, amount_cents, source, is_active) "
            "VALUES ('txn_ai_late', '2026-01-12', 'LATE CAFE', -1500, 'manual', 1)"
        )
        conn.execute("UPDATE transactions SET category_id = NULL, category_source = NULL WHERE id = 'txn_ai_1'")
        conn.commit()

    code = main(["cat", "auto-categorize", "--ai"])
    assert code == 0
    stale_preview = json.loads(capsys.readouterr().out)
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO transactions (id, date, description, amount_cents, source, is_active) "
            "VALUES ('txn_ai_drift', '2026-01-13', 'DRIFT CAFE', -1500, 'manual', 1)"
        )
        conn.commit()
    sent_before = call_num["n"]
    code = main(shlex.split(stale_preview["data"]["next"])[1:])
    assert code != 0
    drift_err = json.loads(capsys.readouterr().out)
    assert "Nothing was sent or saved" in drift_err["error"]
    assert call_num["n"] == sent_before
    with connect(db_path) as conn:
        for txn_id in ("txn_ai_1", "txn_ai_late", "txn_ai_drift"):
            assert conn.execute("SELECT category_id FROM transactions WHERE id = ?", (txn_id,)).fetchone()[0] is None
        assert conn.execute("SELECT 1 FROM vendor_memory WHERE description_pattern = 'drift cafe'").fetchone() is None

def test_cat_auto_categorize_date_bounds_filter_rule_and_ai_candidates_inclusively(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    from finance_cli import ai_categorizer

    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)
    (tmp_path / "rules.yaml").write_text(
        "ai_categorizer:\n  provider: claude\n  auto_remember: false\n",
        encoding="utf-8",
    )

    with connect(db_path) as conn:
        dining_id = uuid.uuid4().hex
        conn.execute("INSERT INTO categories (id, name, is_system) VALUES (?, 'Dining', 1)", (dining_id,))
        conn.execute(
            "INSERT INTO vendor_memory (id, description_pattern, use_type, category_id, confidence, is_enabled, is_confirmed) "
            "VALUES ('mem_cafe', 'known cafe', 'Any', ?, 1.0, 1, 1)",
            (dining_id,),
        )
        seeded = [
            ("rule_before", "2026-01-09", "KNOWN CAFE"),
            ("rule_start", "2026-01-10", "KNOWN CAFE"),
            ("ai_inside", "2026-01-15", "MYSTERY DINER"),
            ("rule_end", "2026-01-20", "KNOWN CAFE"),
            ("ai_after", "2026-01-21", "MYSTERY DINER"),
        ]
        for txn_id, txn_date, desc in seeded:
            conn.execute(
                """
                INSERT INTO transactions (id, date, description, amount_cents, source, is_active)
                VALUES (?, ?, ?, -1000, 'manual', 1)
                """,
                (txn_id, txn_date, desc),
            )
        conn.commit()

    ai_seen: list[list[str]] = []

    def _fake_batch(transactions, categories, **kwargs):
        ai_seen.append([str(row["id"]) for row in transactions])
        return ai_categorizer.BatchResult(
            results=[
                ai_categorizer.AICategorization(
                    transaction_id=str(row["id"]),
                    category_name="Dining",
                    use_type="Personal",
                    confidence=0.8,
                    reasoning="Diner",
                )
                for row in transactions
            ],
            provider="claude",
            model="claude-sonnet-4-6",
            prompt_hash="date_scoped",
        )

    monkeypatch.setattr(ai_categorizer, "categorize_batch", _fake_batch)
    monkeypatch.setattr(ai_categorizer, "_resolve_categorizer_request", lambda **kwargs: None)
    monkeypatch.setattr(ai_categorizer, "_categorizer_user_id_for_billing", lambda: None)

    code = main(["cat", "auto-categorize", "--from", "2026-01-10", "--to", "2026-01-20", "--ai"])
    assert code == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["status"] == "success"
    assert preview["data"]["would_update"] == 2 and preview["data"]["saved"] is False
    assert preview["data"]["by_source"] == {"vendor_memory": 2}
    assert [row["id"] for row in preview["data"]["ai"]["sent_rows"]] == ["ai_inside"]
    assert "--from 2026-01-10 --to 2026-01-20" in preview["data"]["next"]
    assert ai_seen == []

    code = main([
        "cat", "auto-categorize",
        "--from", "2026-01-10", "--to", "2026-01-20", "--ai",
        "--commit", "--expect-plan", preview["data"]["plan_hash"],
        "--reason", "Categorize mid-January window",
    ])
    assert code == 0
    committed = json.loads(capsys.readouterr().out)
    assert committed["status"] == "success"
    assert committed["data"]["updated"] == 3
    assert ai_seen == [["ai_inside"]]

    with connect(db_path) as conn:
        by_id = {
            row["id"]: row["category_id"]
            for row in conn.execute("SELECT id, category_id FROM transactions")
        }
        assert by_id == {
            "rule_before": None,
            "rule_start": dining_id,
            "ai_inside": dining_id,
            "rule_end": dining_id,
            "ai_after": None,
        }


def test_cat_normalize_prevents_self_parent_and_deletes_children_before_parents(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)
    (tmp_path / "rules.yaml").write_text(
        (
            "category_aliases:\n"
            '  "Food": "Dining"\n'
            '  "Hobbies": "Entertainment"\n'
            '  "Woodworking": "Entertainment"\n'
        ),
        encoding="utf-8",
    )

    with connect(db_path) as conn:
        conn.execute("DELETE FROM categories WHERE name IN ('Food', 'Dining', 'Groceries', 'Hobbies', 'Woodworking', 'Entertainment')")
        conn.execute("INSERT INTO categories (id, name, parent_id, is_system) VALUES ('food_parent', 'Food', NULL, 0)")
        conn.execute("INSERT INTO categories (id, name, parent_id, is_system) VALUES ('dining_id', 'Dining', 'food_parent', 1)")
        conn.execute("INSERT INTO categories (id, name, parent_id, is_system) VALUES ('groceries_id', 'Groceries', 'food_parent', 1)")
        # Parent id 'aaa' sorts before child id 'bbb'; deleting 'aaa' first would fire ON DELETE SET NULL on 'bbb'.
        conn.execute("INSERT INTO categories (id, name, parent_id, is_system) VALUES ('aaa', 'Hobbies', NULL, 0)")
        conn.execute("INSERT INTO categories (id, name, parent_id, is_system) VALUES ('bbb', 'Woodworking', 'aaa', 0)")
        conn.execute("INSERT INTO categories (id, name, parent_id, is_system) VALUES ('ent_id', 'Entertainment', NULL, 1)")
        conn.execute(
            """
            INSERT INTO transactions (id, date, description, amount_cents, category_id, source, is_active)
            VALUES ('txn_wood', '2026-01-05', 'LUMBER YARD', -4500, 'bbb', 'manual', 1)
            """
        )
        conn.commit()

    code = main(["cat", "normalize"])
    assert code == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["status"] == "success"
    assert preview["data"]["dry_run"] is True

    code = main([
        "cat", "normalize",
        "--commit", "--expect-plan", preview["data"]["plan_hash"],
        "--reason", "Normalize parent-child aliases",
    ])
    assert code == 0
    committed = json.loads(capsys.readouterr().out)
    assert committed["status"] == "success"
    assert committed["data"]["dry_run"] is False
    assert committed["data"]["plan_hash"] == preview["data"]["plan_hash"]

    with connect(db_path) as conn:
        dining = conn.execute("SELECT id, parent_id FROM categories WHERE id = 'dining_id'").fetchone()
        groceries = conn.execute("SELECT id, parent_id FROM categories WHERE id = 'groceries_id'").fetchone()
        assert dining["parent_id"] is None
        assert groceries["parent_id"] == "dining_id"
        remapped = conn.execute("SELECT id FROM categories WHERE id IN ('food_parent', 'aaa', 'bbb')").fetchall()
        assert remapped == []
        txn_wood = conn.execute("SELECT category_id FROM transactions WHERE id = 'txn_wood'").fetchone()
        assert txn_wood["category_id"] == "ent_id"

    code = main(["cat", "tree"])
    assert code == 0
    tree_payload = json.loads(capsys.readouterr().out)
    root_names = {node["name"] for node in tree_payload["data"]["tree"]}
    assert "Dining" in root_names


def test_cat_auto_categorize_ai_ids_changes_only_the_imported_uncategorized_rows_and_undoes(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    """An import's "Categorize with AI" (`--ids <its uncategorized_ids>`): AI changes only those rows, never their use
    type, leaves a row the user decided, says what it left, and `ledger undo` restores them."""
    from finance_cli import ai_categorizer
    from finance_cli.importers import import_normalized_rows

    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)
    (tmp_path / "rules.yaml").write_text("ai_categorizer:\n  provider: claude\n", encoding="utf-8")

    with connect(db_path) as conn:
        conn.execute("INSERT INTO categories (id, name, is_system) VALUES (?, 'Dining', 1)", (uuid.uuid4().hex,))
        conn.execute(
            "INSERT INTO transactions (id, date, description, amount_cents, source, is_active)"
            " VALUES ('older', '2026-01-02', 'OLD MYSTERY SHOP', -500, 'manual', 1)"
        )
        conn.commit()
        rows = [
            {"Date": f"2026-02-{day:02d}", "Description": desc, "Amount": "-12.00", "Card Ending": "1111",
             "Account Type": "credit_card", "Source": "Test Bank", "Is Payment": "false"}
            for day, desc in ((3, "MYSTERY DINER"), (4, "CORNER BISTRO"), (5, "USER DECIDED THING"))
        ]
        report = import_normalized_rows(conn, rows, source_name="Test Bank")
        imported = list(report.uncategorized_ids)
        assert len(imported) == report.uncategorized == 3
        decided = conn.execute(
            "SELECT id FROM transactions WHERE description = 'USER DECIDED THING'"
        ).fetchone()["id"]
        conn.execute("UPDATE transactions SET is_reviewed = 1 WHERE id = ?", (decided,))
        conn.commit()

    seen: list[str] = []

    def _fake_batch(transactions, categories, **kwargs):
        seen.extend(str(row["id"]) for row in transactions)
        return ai_categorizer.BatchResult(
            results=[
                ai_categorizer.AICategorization(
                    transaction_id=str(row["id"]), category_name="Dining", use_type="Business",
                    confidence=0.9, reasoning="food",
                )
                for row in transactions
            ],
            provider="claude", model="claude-sonnet-4-6", prompt_hash="ids_scoped",
        )

    monkeypatch.setattr(ai_categorizer, "categorize_batch", _fake_batch)
    monkeypatch.setattr(ai_categorizer, "_resolve_categorizer_request", lambda **kwargs: None)
    monkeypatch.setattr(ai_categorizer, "_categorizer_user_id_for_billing", lambda: None)

    code = main([
        "cat", "auto-categorize", "--ai", "--ids", ",".join(imported),
        "--commit", "--reason", "Categorize the imported rows with AI",
    ])
    assert code == 0
    data = json.loads(capsys.readouterr().out)["data"]
    assert data["saved"] is True and data["categorized"] == 2
    assert sorted(seen) == sorted(set(imported) - {decided})
    assert {row["category"] for row in data["rows"]} == {"Dining"}
    assert data["left"]["decided_by_you"]["rows"] == [{"id": decided, "description": "USER DECIDED THING"}]
    assert "older" not in json.dumps(data["left"])

    with connect(db_path) as conn:
        after = {r["id"]: dict(r) for r in conn.execute("SELECT id, category_id, category_source, use_type FROM transactions")}
    assert after["older"]["category_id"] is None
    assert after[decided]["category_id"] is None
    for txn_id in set(imported) - {decided}:
        assert after[txn_id]["category_source"] == "ai" and after[txn_id]["use_type"] is None

    assert main(["ledger", "undo", data["batch_id"], "--commit", "--reason", "Undo AI categorization"]) == 0
    capsys.readouterr()
    with connect(db_path) as conn:
        restored = conn.execute(
            "SELECT COUNT(*) FROM transactions WHERE category_id IS NOT NULL OR category_source = 'ai'"
        ).fetchone()[0]
    assert restored == 0


@pytest.mark.parametrize("ids", ["", " , "])
def test_cat_auto_categorize_ai_with_an_empty_selection_sends_nothing_and_changes_nothing(
    tmp_path: Path, monkeypatch, capsys, ids: str,
) -> None:
    """`--ids` given but empty (an import that left nothing uncategorized) is zero rows, never the rest of the ledger."""
    from finance_cli import ai_categorizer

    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)
    (tmp_path / "rules.yaml").write_text("ai_categorizer:\n  provider: claude\n", encoding="utf-8")
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO transactions (id, date, description, amount_cents, source, is_active)"
            " VALUES ('older', '2026-01-02', 'OLD MYSTERY SHOP', -500, 'manual', 1)"
        )
        conn.commit()

    sent: list[str] = []
    monkeypatch.setattr(
        ai_categorizer, "categorize_batch",
        lambda transactions, categories, **kwargs: sent.extend(str(row["id"]) for row in transactions),
    )
    monkeypatch.setattr(ai_categorizer, "_resolve_categorizer_request", lambda **kwargs: None)
    monkeypatch.setattr(ai_categorizer, "_categorizer_user_id_for_billing", lambda: None)

    assert main(["cat", "auto-categorize", "--ai", "--ids", ids, "--commit", "--reason", "Nothing was left"]) == 0
    assert json.loads(capsys.readouterr().out)["data"]["categorized"] == 0
    assert sent == []
    with connect(db_path) as conn:
        row = conn.execute("SELECT category_id, category_source FROM transactions WHERE id = 'older'").fetchone()
    assert row["category_id"] is None and row["category_source"] is None
