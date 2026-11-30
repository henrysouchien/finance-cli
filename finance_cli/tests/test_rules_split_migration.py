from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.user_rules import invalidate_rules_cache


@pytest.fixture
def split_workspace(tmp_path: Path, monkeypatch):
    db_path = tmp_path / "finance.db"
    rules_path = tmp_path / "rules.yaml"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    initialize_database(db_path)
    categories = {}
    with connect(db_path) as conn:
        for index, name in enumerate(("Dining", "Professional Fees", "Software & Subscriptions", "Shopping")):
            row = conn.execute("SELECT id FROM categories WHERE name = ?", (name,)).fetchone()
            category_id = row["id"] if row else f"migration-category-{index}"
            if row is None:
                conn.execute(
                    "INSERT INTO categories (id, name, is_system) VALUES (?, ?, 0)",
                    (category_id, name),
                )
            categories[name] = category_id
        rows = [
            ("meal-one", "2025-01-10", "CAFE NORTH", -10001, "Dining", "Personal", 1),
            ("meal-two", "2025-02-10", "CAFE NORTH", 501, "Dining", "Business", 1),
            ("meal-three", "2025-03-10", "CAFE SOUTH", -2000, "Dining", None, 1),
            ("cloud-one", "2025-04-10", "CLOUD ALPHA", -1601, "Shopping", "Business", 1),
            ("cloud-two", "2025-05-10", "CLOUD BETA", -800, "Shopping", "Personal", 1),
            ("inactive-meal", "2025-06-10", "CAFE INACTIVE", -90000, "Dining", "Personal", 0),
            ("old-meal", "2024-01-10", "CAFE OLD", -70000, "Dining", "Personal", 1),
            ("inactive-cloud", "2025-06-10", "CLOUD INACTIVE", -80000, "Shopping", "Personal", 0),
            ("old-cloud", "2024-01-10", "CLOUD OLD", -60000, "Shopping", "Personal", 1),
            ("unmatched", "2025-07-10", "UNRELATED VENDOR", -999, "Shopping", None, 1),
        ]
        conn.executemany(
            """
            INSERT INTO transactions (
                id, date, description, amount_cents, category_id, use_type,
                source, category_source, is_active
            ) VALUES (?, ?, ?, ?, ?, ?, 'manual', 'user', ?)
            """,
            [(txn_id, date, description, cents, categories[category], use_type, active)
             for txn_id, date, description, cents, category, use_type, active in rows],
        )
        conn.commit()
    payload = {
        "keyword_rules": [
            {"keywords": ["CAFE"], "category": "Dining", "use_type": "Business"},
            {"keywords": ["CLOUD"], "category": "Software & Subscriptions", "use_type": "Business"},
        ],
        "payment_keywords": ["AUTOPAY PAYMENT"],
        "split_rules": [
            {
                "match": {"category": "Dining"},
                "business_pct": 37.5,
                "business_category": "Professional Fees",
                "personal_category": "Dining",
                "note": "Original meal evidence",
            },
            {
                "match": {"keywords": ["CLOUD"]},
                "business_pct": 62.5,
                "business_category": "Software & Subscriptions",
                "personal_category": "Shopping",
                "note": "Original cloud evidence",
            },
        ],
    }
    rules_path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    invalidate_rules_cache()
    yield SimpleNamespace(db_path=db_path, rules_path=rules_path, payload=payload, categories=categories)
    invalidate_rules_cache()


def _run_cli(capsys, *argv):
    code = main(list(argv))
    return code, json.loads(capsys.readouterr().out)


def _database_dump(db_path: Path) -> str:
    with connect(db_path) as conn:
        return "\n".join(conn.iterdump())


def _migration_rows(db_path: Path):
    with connect(db_path) as conn:
        return {
            table: [dict(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY id")]
            for table in ("transactions", "rulings", "ledger_batches", "ledger_batch_rows")
        }


@pytest.mark.parametrize("empty_key", [False, True])
def test_validate_rejects_present_split_rules_and_names_migration(split_workspace, capsys, empty_key):
    workspace = split_workspace
    if empty_key:
        workspace.rules_path.write_text("split_rules: []\n", encoding="utf-8")
    before = workspace.rules_path.read_bytes()

    code, payload = _run_cli(capsys, "rules", "validate")

    assert code != 0
    assert payload["status"] == "partial_error"
    assert payload["command"] == "rules.validate"
    assert payload["data"]["valid"] is False
    assert "migrate-splits" in " ".join(payload["data"]["errors"])
    assert payload["data"]["next_step"] == "finance_cli rules migrate-splits"
    assert "migrate-splits" in payload["cli_report"]
    assert workspace.rules_path.read_bytes() == before


def test_migration_defaults_to_pure_canonical_preview_with_integer_impacts(split_workspace, capsys):
    workspace = split_workspace
    before_db = _database_dump(workspace.db_path)
    before_yaml = workspace.rules_path.read_bytes()

    code, payload = _run_cli(capsys, "rules", "migrate-splits", "--year", "2025")

    assert code == 0
    assert payload["status"] == "success"
    assert payload["command"] == "rules.migrate-splits"
    data = payload["data"]
    assert data["dry_run"] is True
    assert data["would_change"] == 2
    assert data["split_rule_count"] == 2
    assert data["batch_id"] is None
    assert data["backup_path"] is None
    assert data["plan_hash"].startswith("sha256:")
    assert len(data["plan_hash"]) == 71
    assert data["next"] == (
        'finance_cli rules migrate-splits --year 2025 --commit --reason "..." '
        f'--expect-plan {data["plan_hash"]}'
    )
    expected_impacts = [
        {"distinct_vendors": 2, "matched_rows": 3, "sum_cents": -11500, "business_delta_cents": -4813},
        {"distinct_vendors": 2, "matched_rows": 2, "sum_cents": -2401, "business_delta_cents": 100},
    ]
    for index, (proposal, expected) in enumerate(zip(data["rules"], expected_impacts, strict=True)):
        assert proposal["rule_index"] == index
        for key, value in expected.items():
            assert proposal[key] == value
            assert type(proposal[key]) is int
        ruling = proposal["ruling"]
        assert ruling["status"] == "proposed"
        assert ruling["source"] == "migrated_yaml"
        assert ruling["business_pct_bp"] == (3750, 6250)[index]
        assert type(ruling["business_pct_bp"]) is int
        assert ruling["evidence"]["raw_rule"] == workspace.payload["split_rules"][index]
        assert ruling["evidence"]["year"] == 2025
        assert ruling["evidence"]["origin"] == "rules.yaml"
        for key, value in expected.items():
            assert ruling["evidence"][key] == value
    assert data["rules"][0]["vendors"] == ["cafe north", "cafe south"]
    assert data["rules"][1]["vendors"] == ["cloud alpha", "cloud beta"]
    assert _database_dump(workspace.db_path) == before_db
    assert workspace.rules_path.read_bytes() == before_yaml

    code, repeated = _run_cli(
        capsys, "rules", "migrate-splits", "--year", "2025", "--reason", "Preview annotation",
        "--expect-plan", data["plan_hash"],
    )
    assert code == 0
    assert repeated["data"]["plan_hash"] == data["plan_hash"]
    assert repeated["data"]["rules"] == data["rules"]
    assert _database_dump(workspace.db_path) == before_db
    assert workspace.rules_path.read_bytes() == before_yaml


def test_commit_preserves_preview_hash_and_records_proposed_rulings_and_batch(split_workspace, capsys):
    workspace = split_workspace
    before_transactions = _migration_rows(workspace.db_path)["transactions"]
    code, preview = _run_cli(capsys, "rules", "migrate-splits", "--year", "2025")
    assert code == 0
    plan_hash = preview["data"]["plan_hash"]

    code, committed = _run_cli(
        capsys, "rules", "migrate-splits", "--year", "2025", "--commit",
        "--reason", "Retire YAML split custody", "--expect-plan", plan_hash,
    )

    assert code == 0
    data = committed["data"]
    assert data["dry_run"] is False
    assert data["would_change"] == 2
    assert data["plan_hash"] == plan_hash
    assert data["rules"] == preview["data"]["rules"]
    assert data["batch_id"]
    assert data["backup_path"]
    assert data["next"] == "finance_cli rulings list --status proposed"
    remaining = yaml.safe_load(workspace.rules_path.read_text(encoding="utf-8"))
    assert remaining == {key: value for key, value in workspace.payload.items() if key != "split_rules"}
    rows = _migration_rows(workspace.db_path)
    assert rows["transactions"] == before_transactions
    assert len(rows["rulings"]) == 2
    by_id = {row["id"]: row for row in rows["rulings"]}
    for proposal in preview["data"]["rules"]:
        public = proposal["ruling"]
        stored = by_id[public["id"]]
        assert stored["status"] == "proposed"
        assert stored["source"] == "migrated_yaml"
        assert stored["confirmed_at"] is None
        assert stored["business_pct_bp"] == public["business_pct_bp"]
        assert stored["category_id"] == public["category_id"]
        assert stored["personal_category_id"] == public["personal_category_id"]
        assert json.loads(stored["match_spec"]) == public["match_spec"]
        assert json.loads(stored["evidence"]) == public["evidence"]
    assert len(rows["ledger_batches"]) == 1
    batch = rows["ledger_batches"][0]
    assert batch["id"] == data["batch_id"]
    assert batch["op"] == "rules.migrate-splits"
    assert batch["surface"] == "cli"
    assert batch["actor"] == "user"
    assert batch["reason"] == "Retire YAML split custody"
    assert batch["plan_hash"] == plan_hash
    assert batch["rows_changed"] == 2
    assert batch["status"] == "committed"
    assert json.loads(batch["selector_json"]) == {"year": 2025, "origin": "rules.yaml"}
    assert len(rows["ledger_batch_rows"]) == 2
    for row in rows["ledger_batch_rows"]:
        assert row["batch_id"] == batch["id"]
        assert row["table_name"] == "rulings"
        assert row["old_json"] is None
        assert json.loads(row["new_json"])["status"] == "proposed"

    code, validated = _run_cli(capsys, "rules", "validate")
    assert code == 0
    assert validated["data"]["valid"] is True


@pytest.mark.parametrize("reason_args", [[], ["--reason", "   "]])
def test_migration_commit_requires_nonblank_reason_without_mutating(split_workspace, capsys, reason_args):
    workspace = split_workspace
    before = _migration_rows(workspace.db_path)
    before_yaml = workspace.rules_path.read_bytes()

    code, payload = _run_cli(capsys, "rules", "migrate-splits", "--commit", *reason_args)

    assert code != 0
    assert payload["status"] == "error"
    assert "--reason is required" in json.dumps(payload)
    assert _migration_rows(workspace.db_path) == before
    assert workspace.rules_path.read_bytes() == before_yaml


def test_migration_rejects_stale_plan_before_database_or_yaml_changes(split_workspace, capsys):
    workspace = split_workspace
    code, preview = _run_cli(capsys, "rules", "migrate-splits", "--year", "2025")
    assert code == 0
    with connect(workspace.db_path) as conn:
        conn.execute("UPDATE transactions SET amount_cents = -20001 WHERE id = 'meal-one'")
        conn.commit()
    before = _migration_rows(workspace.db_path)
    before_yaml = workspace.rules_path.read_bytes()

    code, payload = _run_cli(
        capsys, "rules", "migrate-splits", "--year", "2025", "--commit",
        "--reason", "Retire splits", "--expect-plan", preview["data"]["plan_hash"],
    )

    assert code != 0
    assert payload["status"] == "error"
    assert "Nothing was saved" in json.dumps(payload)
    assert _migration_rows(workspace.db_path) == before
    assert workspace.rules_path.read_bytes() == before_yaml


def test_auto_categorize_after_migration_never_executes_proposed_splits(split_workspace, capsys):
    workspace = split_workspace
    code, preview = _run_cli(capsys, "rules", "migrate-splits", "--year", "2025")
    assert code == 0
    code, _ = _run_cli(
        capsys, "rules", "migrate-splits", "--year", "2025", "--commit",
        "--reason", "Retire splits without activating", "--expect-plan", preview["data"]["plan_hash"],
    )
    assert code == 0
    with connect(workspace.db_path) as conn:
        conn.execute(
            """INSERT INTO transactions (id, date, description, amount_cents, source, is_active)
               VALUES ('new-meal', '2025-09-01', 'CAFE NORTH', -10001, 'manual', 1)"""
        )
        conn.commit()
        before_count = conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0]

    code, payload = _run_cli(
        capsys, "cat", "auto-categorize", "--commit", "--reason", "Categorize without YAML splits",
    )

    assert code == 0
    assert payload["data"]["updated"] == 1
    with connect(workspace.db_path) as conn:
        row = conn.execute("SELECT * FROM transactions WHERE id = 'new-meal'").fetchone()
        assert row["category_id"] == workspace.categories["Dining"]
        assert row["use_type"] == "Business"
        assert row["amount_cents"] == -10001
        assert row["is_active"] == 1
        assert row["parent_transaction_id"] is None
        assert row["split_group_id"] is None
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == before_count
        assert conn.execute("SELECT COUNT(*) FROM transactions WHERE parent_transaction_id IS NOT NULL").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM rulings WHERE status = 'proposed'").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM rulings WHERE status = 'active'").fetchone()[0] == 0


@pytest.mark.parametrize("group,command", [("rules", "add-split"), ("cat", "apply-splits")])
def test_retired_split_cli_commands_are_not_registered(split_workspace, capsys, group, command):
    code, payload = _run_cli(capsys, group, command)

    assert code != 0
    assert payload["status"] == "error"
    assert "invalid choice" in json.dumps(payload)
    assert command in json.dumps(payload)
