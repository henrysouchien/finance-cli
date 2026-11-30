"""Tests for scripts/merge_legacy_db.py (PLAN_LEGACY_DB_MERGE.md).

Covers the pure remap/dedup/journal logic plus a local end-to-end merge with
changelog triggers installed, crash-recovery reconciliation, and a rollback
round-trip through the local command-line entry point.
"""

from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
from pathlib import Path

import pytest

from finance_cli import tax_profile

_ROOT = Path(__file__).resolve().parents[2]
_SPEC = importlib.util.spec_from_file_location(
    "merge_legacy_db", _ROOT / "scripts" / "merge_legacy_db.py"
)
merge_mod = importlib.util.module_from_spec(_SPEC)
sys.modules.setdefault("merge_legacy_db", merge_mod)
_SPEC.loader.exec_module(merge_mod)


CORE_SCHEMA = """
CREATE TABLE categories (id TEXT PRIMARY KEY, name TEXT NOT NULL, parent_id TEXT,
    is_income INTEGER DEFAULT 0, is_system INTEGER DEFAULT 1, sort_order INTEGER, level INTEGER);
CREATE TABLE accounts (id TEXT PRIMARY KEY, plaid_account_id TEXT, plaid_item_id TEXT,
    institution_name TEXT, account_name TEXT, account_type TEXT, card_ending TEXT,
    is_active INTEGER DEFAULT 1, created_at TEXT, updated_at TEXT,
    balance_current_cents INTEGER, balance_available_cents INTEGER,
    balance_limit_cents INTEGER, iso_currency_code TEXT, unofficial_currency_code TEXT,
    balance_updated_at TEXT, source TEXT, account_type_override TEXT, is_business INTEGER DEFAULT 0);
CREATE TABLE vendor_memory (id TEXT PRIMARY KEY, description_pattern TEXT, canonical_name TEXT,
    category_id TEXT REFERENCES categories(id) ON DELETE SET NULL,
    use_type TEXT, confidence REAL, priority INTEGER, is_enabled INTEGER DEFAULT 1,
    is_confirmed INTEGER DEFAULT 0, match_count INTEGER DEFAULT 0);
CREATE TABLE projects (id TEXT PRIMARY KEY, name TEXT);
CREATE TABLE transactions (id TEXT PRIMARY KEY,
    account_id TEXT REFERENCES accounts(id) ON DELETE SET NULL,
    plaid_txn_id TEXT, stripe_txn_id TEXT, dedupe_key TEXT UNIQUE,
    date TEXT, description TEXT, amount_cents INTEGER,
    category_id TEXT REFERENCES categories(id) ON DELETE SET NULL,
    source_category TEXT, category_source TEXT, category_confidence REAL,
    category_rule_id TEXT REFERENCES vendor_memory(id) ON DELETE SET NULL,
    use_type TEXT, is_payment INTEGER DEFAULT 0, is_recurring INTEGER DEFAULT 0,
    is_reviewed INTEGER DEFAULT 0, is_active INTEGER DEFAULT 1, removed_at TEXT,
    project_id TEXT REFERENCES projects(id) ON DELETE SET NULL, notes TEXT, source TEXT,
    raw_plaid_json TEXT, split_group_id TEXT,
    parent_transaction_id TEXT REFERENCES transactions(id) ON DELETE SET NULL,
    split_pct REAL, split_note TEXT, created_at TEXT, updated_at TEXT, idempotency_key TEXT);
CREATE TABLE account_aliases (hash_account_id TEXT PRIMARY KEY REFERENCES accounts(id),
    canonical_id TEXT NOT NULL REFERENCES accounts(id));
CREATE TABLE subscriptions (id TEXT PRIMARY KEY, vendor_name TEXT,
    category_id TEXT REFERENCES categories(id), amount_cents INTEGER, frequency TEXT,
    next_expected TEXT, account_id TEXT REFERENCES accounts(id), is_active INTEGER DEFAULT 1,
    use_type TEXT, is_auto_detected INTEGER DEFAULT 0, sub_type TEXT, idempotency_key TEXT);
CREATE TABLE budgets (id TEXT PRIMARY KEY, category_id TEXT REFERENCES categories(id),
    period TEXT, amount_cents INTEGER, effective_from TEXT, effective_to TEXT, use_type TEXT);
CREATE TABLE goals (id TEXT PRIMARY KEY, name TEXT, metric TEXT, target_cents INTEGER,
    target_pct REAL, starting_cents INTEGER, starting_pct REAL, direction TEXT,
    deadline TEXT, is_active INTEGER DEFAULT 1, created_at TEXT, updated_at TEXT);
CREATE TABLE liabilities (id TEXT PRIMARY KEY, account_id TEXT REFERENCES accounts(id) ON DELETE CASCADE,
    name TEXT, balance_cents INTEGER);
CREATE TABLE balance_snapshots (id TEXT PRIMARY KEY,
    account_id TEXT REFERENCES accounts(id) ON DELETE CASCADE,
    snapshot_date TEXT, balance_cents INTEGER);
CREATE TABLE monthly_plans (id TEXT PRIMARY KEY, month TEXT, body TEXT);
CREATE TABLE biz_section_budgets (id TEXT PRIMARY KEY, pl_section TEXT, amount_cents INTEGER,
    period TEXT, effective_from TEXT, effective_to TEXT, category_id TEXT);
CREATE TABLE contractors (id TEXT PRIMARY KEY, name TEXT);
CREATE TABLE contractor_payments (id TEXT PRIMARY KEY,
    contractor_id TEXT REFERENCES contractors(id),
    transaction_id TEXT REFERENCES transactions(id));
CREATE TABLE mileage_log (id TEXT PRIMARY KEY, log_date TEXT, miles REAL);
CREATE TABLE mileage_rates (id TEXT PRIMARY KEY, tax_year INTEGER, rate_cents_per_mile INTEGER);
CREATE TABLE tax_config (tax_year INTEGER NOT NULL, config_key TEXT NOT NULL,
    config_value TEXT, PRIMARY KEY (tax_year, config_key));
CREATE TABLE import_batches (id TEXT PRIMARY KEY, file_hash_sha256 TEXT, imported_at TEXT);
CREATE TABLE category_mappings (id TEXT PRIMARY KEY, source_category TEXT, source TEXT,
    category_id TEXT REFERENCES categories(id), created_by TEXT, confidence REAL,
    match_count INTEGER, is_enabled INTEGER DEFAULT 1);
CREATE TABLE recurring_flows (id TEXT PRIMARY KEY, name TEXT);
CREATE TABLE pl_section_map (id TEXT PRIMARY KEY, category_id TEXT, pl_section TEXT,
    display_order INTEGER);
CREATE TABLE schedule_c_map (id TEXT PRIMARY KEY, category_id TEXT, schedule_c_line TEXT,
    line_number INTEGER, deduction_pct REAL, tax_year INTEGER, notes TEXT);
CREATE TABLE manual_loans (id TEXT PRIMARY KEY, name TEXT);
CREATE TABLE settings (id INTEGER PRIMARY KEY, payload TEXT);
CREATE TABLE schema_version (version INTEGER, applied_at TEXT, filename TEXT);
"""

CHANGELOG_SCHEMA = """
CREATE TABLE _sync_changelog (id INTEGER PRIMARY KEY AUTOINCREMENT, table_name TEXT,
    op TEXT, pk_json TEXT, old_json TEXT, new_json TEXT, origin_session_id TEXT,
    created_at TEXT DEFAULT (datetime('now')));
CREATE TRIGGER _sync_log_transactions_insert AFTER INSERT ON transactions FOR EACH ROW
WHEN current_session_id() != '__STREAM__'
BEGIN
    INSERT INTO _sync_changelog (table_name, op, pk_json, old_json, new_json, origin_session_id)
    VALUES ('transactions', 'INSERT', json_object('id', NEW.id), NULL,
            json_object('id', NEW.id), current_session_id());
END;
"""


def _mk_db(path, schema_extra: str = "") -> sqlite3.Connection:
    conn = sqlite3.connect(str(path))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.create_function("current_session_id", 0, lambda: "test-session")
    conn.executescript(CORE_SCHEMA + schema_extra)
    return conn


CATEGORIES = [("Dining", "dining"), ("Shopping", "shopping"), ("Income", "income")]


def _seed_categories(conn: sqlite3.Connection, prefix: str) -> dict[str, str]:
    ids = {}
    for i, (name, slug) in enumerate(CATEGORIES):
        cid = f"{prefix}-cat-{slug}"
        conn.execute(
            "INSERT INTO categories (id, name, sort_order, level) VALUES (?,?,?,1)",
            (cid, name, i),
        )
        ids[name] = cid
    return ids


@pytest.fixture()
def dbs(tmp_path):
    legacy = _mk_db(tmp_path / "legacy.db")
    current = _mk_db(tmp_path / "current.db", CHANGELOG_SCHEMA)
    current.execute("DROP TABLE tax_config")
    current.executescript(
        (_ROOT / "finance_cli" / "migrations" / "090_tax_profile.sql").read_text(
            encoding="utf-8"
        )
    )
    tax_profile.set_legacy_tax_config_key(
        current,
        2025,
        "filing_status",
        "single",
        evidence={"reason": "current confirmed filing status"},
    )

    lcat = _seed_categories(legacy, "L")
    ccat = _seed_categories(current, "C")

    # Legacy: one Merrill account (mapped), one Chase account (imported).
    legacy.execute(
        "INSERT INTO accounts (id, institution_name, account_name, source) "
        "VALUES ('L-acc-merrill', 'Merrill', 'Adv Plus Banking', 'plaid')"
    )
    legacy.execute(
        "INSERT INTO accounts (id, institution_name, account_name, source) "
        "VALUES ('L-acc-chase', 'Chase', 'CREDIT CARD', 'plaid')"
    )
    legacy.execute(
        "INSERT INTO accounts (id, institution_name, account_name, source, card_ending) "
        "VALUES ('L-acc-hash', 'Chase', 'Chase 0567', 'csv_import', '0567')"
    )
    legacy.execute(
        "INSERT INTO account_aliases (hash_account_id, canonical_id) "
        "VALUES ('L-acc-hash', 'L-acc-merrill')"
    )
    legacy.execute(
        "INSERT INTO vendor_memory (id, description_pattern, category_id) "
        "VALUES ('L-vm-1', 'COFFEE SHOP', ?)",
        (lcat["Dining"],),
    )
    legacy.execute(
        "INSERT INTO mileage_rates (id, tax_year, rate_cents_per_mile) VALUES ('r1', 2025, 67)"
    )
    current.execute(
        "INSERT INTO mileage_rates (id, tax_year, rate_cents_per_mile) VALUES ('r1', 2025, 67)"
    )

    # Current: the mapped account.
    current.execute(
        "INSERT INTO accounts (id, institution_name, account_name, source) "
        "VALUES ('C-acc-bofa', 'Bank of America', 'Adv Plus Banking', 'plaid')"
    )

    # Transactions: one exact dup, one ±1day substring dup, one surplus,
    # one pre-window row, one split pair on the imported account.
    txns = [
        # (id, account, date, desc, cents, parent)
        ("L-t-dup1", "L-acc-merrill", "2026-02-05", "STARBUCKS #123", -450, None),
        ("L-t-dup2", "L-acc-merrill", "2026-02-10", "AMAZON MKTP US", -2000, None),
        ("L-t-surplus", "L-acc-merrill", "2026-02-20", "LOCAL BAKERY", -600, None),
        ("L-t-old", "L-acc-merrill", "2025-12-01", "OLD ROW", -100, None),
        ("L-t-parent", "L-acc-chase", "2025-11-05", "SPLIT PARENT", -5000, None),
        ("L-t-child", "L-acc-chase", "2025-11-05", "SPLIT CHILD", -2500, "L-t-parent"),
    ]
    for tid, acc, date, desc, cents, parent in txns:
        legacy.execute(
            "INSERT INTO transactions (id, account_id, dedupe_key, date, description, "
            "amount_cents, category_id, source, parent_transaction_id) "
            "VALUES (?,?,?,?,?,?,?,?,?)",
            (tid, acc, f"key-{tid}", date, desc, cents, lcat["Dining"], "plaid", parent),
        )
    current_txns = [
        ("C-t-dup1", "C-acc-bofa", "2026-02-05", "STARBUCKS #123", -450),
        ("C-t-dup2", "C-acc-bofa", "2026-02-11", "AMAZON MKTP US AMZN.COM/BILL", -2000),
    ]
    for tid, acc, date, desc, cents in current_txns:
        current.execute(
            "INSERT INTO transactions (id, account_id, dedupe_key, date, description, "
            "amount_cents, source) VALUES (?,?,?,?,?,?, 'plaid')",
            (tid, acc, f"key-{tid}", date, desc, cents),
        )

    legacy.execute(
        "INSERT INTO budgets (id, category_id, period, amount_cents, effective_from, use_type) "
        "VALUES ('L-b-1', ?, 'monthly', 40000, '2026-01-01', 'Personal')",
        (lcat["Dining"],),
    )
    legacy.execute(
        "INSERT INTO subscriptions (id, vendor_name, category_id, account_id, amount_cents, "
        "frequency, is_active) VALUES ('L-s-1', 'Netflix', ?, 'L-acc-merrill', 1599, 'monthly', 1)",
        (lcat["Shopping"],),
    )
    legacy.execute("INSERT INTO goals (id, name, metric) VALUES ('L-g-1', 'EF', 'balance')")
    legacy.execute(
        "INSERT INTO balance_snapshots (id, account_id, snapshot_date, balance_cents) "
        "VALUES ('L-snap-1', 'L-acc-merrill', '2026-02-01', 100)"
    )
    current.execute(
        "INSERT INTO balance_snapshots (id, account_id, snapshot_date, balance_cents) "
        "VALUES ('C-snap-1', 'C-acc-bofa', '2026-05-01', 200)"
    )
    legacy.execute("INSERT INTO recurring_flows (id, name) VALUES ('L-rf-1', 'rent')")
    legacy.execute(
        "INSERT INTO pl_section_map (id, category_id, pl_section) VALUES ('L-pl-1', ?, 'COGS')",
        (lcat["Shopping"],),
    )
    legacy.execute(
        "INSERT INTO tax_config (tax_year, config_key, config_value) VALUES (2025, 'entity', 'sole_prop')"
    )
    legacy.commit()
    current.commit()
    account_map = {"L-acc-merrill": "C-acc-bofa"}
    return legacy, current, account_map, lcat, ccat


def test_target_fixture_uses_profile_only(dbs):
    legacy, current, *_ = dbs
    assert legacy.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='tax_config'"
    ).fetchone() is not None
    assert current.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='tax_config'"
    ).fetchone() is None
    assert current.execute(
        "SELECT name FROM sqlite_master WHERE type='index' "
        "AND name='idx_tax_profile_live_year_key'"
    ).fetchone() is not None


@pytest.mark.parametrize(
    ("legacy_key", "raw_value", "fact_key", "expected_value"),
    [
        ("home_office_method", "simplified", "home_office.method", "simplified"),
        ("home_office_sqft", " 00150 ", "home_office.office_sqft", 150),
        ("home_total_sqft", "1200", "home_office.total_sqft", 1200),
        ("filing_status", "married_filing_jointly", "identity.filing_status", "married_filing_jointly"),
        ("state", "CA", "identity.state", "CA"),
        ("health_insurance_monthly_cents", "45000", "health.insurance_monthly_cents", 45000),
        ("w2_wages_cents", "1234567", "income.w2_wages_cents", 1234567),
        ("mileage_method", "standard", "business.mileage_method", "standard"),
        ("analysis_salary_override_cents", "0", "business.analysis_salary_override_cents", 0),
        ("custom_tax_setting", "00123", "legacy.custom_tax_setting", "00123"),
        ("home_office_sqft", "150.5", "home_office.office_sqft", "150.5"),
    ],
)
def test_legacy_tax_config_becomes_profile_fact(
    dbs, tmp_path, legacy_key, raw_value, fact_key, expected_value
):
    legacy, current, account_map, *_ = dbs
    legacy.execute(
        "INSERT INTO tax_config (tax_year, config_key, config_value) VALUES (?, ?, ?)",
        (2024, legacy_key, raw_value),
    )
    legacy.commit()
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    assert plan.dispositions["tax_config"] == {
        "count": 2,
        "class": "import_replicated",
        "target_table": "tax_profile",
    }
    assert "tax_config" not in merge_mod.IMPORT_TABLES
    assert plan.table_plan("tax_profile").pk_cols == ["id"]
    planned = next(
        row for row in plan.table_plan("tax_profile").rows if row["tax_year"] == 2024
    )
    assert planned["id"] == f"legacy-2024-{fact_key}"
    assert planned["fact_key"] == fact_key
    assert json.loads(planned["value_json"]) == expected_value

    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    stats = merge_mod.execute_import(current, plan, journal, batch_size=2)
    fact = current.execute(
        "SELECT * FROM tax_profile WHERE tax_year=? AND fact_key=?",
        (2024, fact_key),
    ).fetchone()
    assert fact["id"] == f"legacy-2024-{fact_key}"
    value = json.loads(fact["value_json"])
    assert value == expected_value
    assert type(value) is type(expected_value)
    assert fact["status"] == "needs_reconfirm"
    assert fact["source"] == "legacy_config"
    assert json.loads(fact["evidence_json"]) == {"legacy_config_key": legacy_key}
    assert fact["supersedes_id"] is None
    assert fact["answered_at"] is None
    assert stats["inserted"]["tax_profile"] == 2


def test_profile_plan_rebuild_is_idempotent_and_rollback_preserves_live_fact(dbs, tmp_path):
    legacy, current, account_map, *_ = dbs
    current_fact = dict(current.execute("SELECT * FROM tax_profile").fetchone())
    legacy.execute(
        "INSERT INTO tax_config (tax_year, config_key, config_value) "
        "VALUES (2025, 'filing_status', 'married_filing_jointly')"
    )
    legacy.commit()
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    profile_rows = plan.table_plan("tax_profile").rows
    assert {row["id"] for row in profile_rows} == {
        current_fact["id"], "legacy-2025-legacy.entity",
    }
    assert next(
        row for row in profile_rows if row["fact_key"] == "identity.filing_status"
    )["id"] == current_fact["id"]
    assert merge_mod.build_merge_plan(
        legacy, current, account_map
    ).table_plan("tax_profile").rows == profile_rows

    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    stats = merge_mod.execute_import(current, plan, journal, batch_size=1)
    assert stats["inserted"]["tax_profile"] == 1
    assert stats["skipped"]["tax_profile"] == 1
    assert journal.inserted_pk_sets()["tax_profile"] == {("legacy-2025-legacy.entity",)}
    assert dict(current.execute(
        "SELECT * FROM tax_profile WHERE id=?", (current_fact["id"],)
    ).fetchone()) == current_fact

    rebuilt = merge_mod.build_merge_plan(
        legacy, current, account_map, journal_inserted=journal.inserted_pk_sets()
    )
    assert rebuilt.table_plan("tax_profile").rows == profile_rows
    before_rerun = [
        dict(row) for row in current.execute("SELECT * FROM tax_profile ORDER BY id")
    ]
    rerun_journal = merge_mod.MergeJournal(tmp_path / "rerun-journal.json")
    rerun_journal.advance("fingerprint_ok")
    rerun_stats = merge_mod.execute_import(current, rebuilt, rerun_journal, batch_size=1)
    assert rerun_stats["inserted"]["tax_profile"] == 0
    assert rerun_stats["skipped"]["tax_profile"] == 2
    assert "tax_profile" not in rerun_journal.inserted_pk_sets()
    assert [
        dict(row) for row in current.execute("SELECT * FROM tax_profile ORDER BY id")
    ] == before_rerun

    report = merge_mod.execute_rollback(current, journal)
    assert report["deleted"]["tax_profile"] == 1
    assert [dict(row) for row in current.execute("SELECT * FROM tax_profile")] == [
        current_fact
    ]


def test_suggest_account_map(dbs):
    legacy, current, _map, _l, _c = dbs
    suggestion = merge_mod.suggest_account_map(legacy, current)
    assert suggestion == {"L-acc-merrill": "C-acc-bofa"}


def test_category_map_by_name(dbs):
    legacy, current, _map, lcat, ccat = dbs
    mapping = merge_mod.build_category_map(legacy, current)
    assert mapping[lcat["Dining"]] == ccat["Dining"]
    assert len(mapping) == len(CATEGORIES)


def test_dispositions_abort_on_unknown_table(dbs, tmp_path):
    legacy, current, account_map, *_ = dbs
    legacy.execute("CREATE TABLE mystery_user_data (id TEXT PRIMARY KEY)")
    legacy.execute("INSERT INTO mystery_user_data VALUES ('x')")
    with pytest.raises(merge_mod.MergeError, match="mystery_user_data"):
        merge_mod.sweep_dispositions(legacy)


def test_dispositions_abort_on_nonzero_assert_zero(dbs):
    legacy, *_ = dbs
    legacy.execute("INSERT INTO manual_loans (id, name) VALUES ('m1', 'loan')")
    with pytest.raises(merge_mod.MergeError, match="manual_loans"):
        merge_mod.sweep_dispositions(legacy)


def test_dedup_pairing_and_surplus(dbs):
    legacy, current, account_map, *_ = dbs
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    dedup = plan.dedup
    assert dedup.paired.get("L-t-dup1") == "C-t-dup1"  # exact date+desc
    assert dedup.paired.get("L-t-dup2") == "C-t-dup2"  # ±1 day, substring desc
    surplus_ids = {s["legacy_id"] for s in dedup.surplus}
    assert "L-t-surplus" in surplus_ids
    assert "L-t-old" not in surplus_ids  # pre-window rows aren't candidates
    assert not dedup.ambiguous


def test_adjudication_forces_import(dbs):
    legacy, current, account_map, *_ = dbs
    plan = merge_mod.build_merge_plan(
        legacy, current, account_map, adjudications={"L-t-dup1": "import"}
    )
    assert "L-t-dup1" not in plan.dedup.paired
    txn_plan = plan.table_plan("transactions")
    assert any(r["id"] == "L-t-dup1" for r in txn_plan.rows)


def test_end_to_end_merge_local(dbs, tmp_path):
    legacy, current, account_map, _l, ccat = dbs
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    stats = merge_mod.execute_import(current, plan, journal, batch_size=2)

    # Accounts: mapped account NOT imported; other two are.
    accounts = {r["id"] for r in current.execute("SELECT id FROM accounts").fetchall()}
    assert "L-acc-merrill" not in accounts
    assert {"L-acc-chase", "L-acc-hash", "C-acc-bofa"} <= accounts

    # Alias canonical remapped to the current account.
    alias = current.execute(
        "SELECT canonical_id FROM account_aliases WHERE hash_account_id='L-acc-hash'"
    ).fetchone()
    assert alias["canonical_id"] == "C-acc-bofa"

    # Transactions: dups skipped, surplus + pre-window + split pair imported
    # with account/category remap and restored parent link.
    ids = {r["id"] for r in current.execute("SELECT id FROM transactions").fetchall()}
    assert "L-t-dup1" not in ids and "L-t-dup2" not in ids
    assert {"L-t-surplus", "L-t-old", "L-t-parent", "L-t-child"} <= ids
    surplus = current.execute(
        "SELECT account_id, category_id FROM transactions WHERE id='L-t-surplus'"
    ).fetchone()
    assert surplus["account_id"] == "C-acc-bofa"
    assert surplus["category_id"] == ccat["Dining"]
    child = current.execute(
        "SELECT parent_transaction_id FROM transactions WHERE id='L-t-child'"
    ).fetchone()
    assert child["parent_transaction_id"] == "L-t-parent"

    # Changelog trigger fired for imported transactions.
    ops = current.execute(
        "SELECT COUNT(*) FROM _sync_changelog WHERE table_name='transactions' AND op='INSERT'"
    ).fetchone()[0]
    assert ops >= 4

    # FK integrity.
    assert current.execute("PRAGMA foreign_key_check").fetchall() == []
    assert journal.state == "parent_updates_done"
    assert stats["inserted"]["transactions"] == 4
    assert stats["inserted"]["tax_profile"] == 1
    imported_fact = current.execute(
        "SELECT * FROM tax_profile WHERE id='legacy-2025-legacy.entity'"
    ).fetchone()
    assert imported_fact["fact_key"] == "legacy.entity"
    assert json.loads(imported_fact["value_json"]) == "sole_prop"
    assert imported_fact["status"] == "needs_reconfirm"
    assert imported_fact["source"] == "legacy_config"
    assert json.loads(imported_fact["evidence_json"]) == {"legacy_config_key": "entity"}


def test_idempotent_rerun_and_pending_reconciliation(dbs, tmp_path):
    legacy, current, account_map, *_ = dbs
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    merge_mod.execute_import(current, plan, journal, batch_size=2)

    # Simulate crash: mark one committed batch back to pending, then reconcile.
    batch = journal.data["batches"][0]
    inserted_before = list(batch["inserted"])
    batch["status"] = "pending"
    del batch["inserted"]
    journal._flush()
    journal.reconcile_pending(current)
    batch = journal.data["batches"][0]
    assert batch["status"] == "committed"
    assert sorted(map(tuple, batch["inserted"])) == sorted(map(tuple, inserted_before))


def test_preexisting_rows_never_classified_inserted(dbs, tmp_path):
    legacy, current, account_map, _l, ccat = dbs
    # Seed a row that also exists in legacy (same PK) BEFORE the merge.
    current.execute(
        "INSERT INTO goals (id, name, metric) VALUES ('L-g-1', 'EF-preexisting', 'balance')"
    )
    current.commit()
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    stats = merge_mod.execute_import(current, plan, journal, batch_size=2)
    assert stats["skipped"]["goals"] == 1
    inserted = journal.inserted_pks()
    assert "goals" not in inserted  # pre-existing row is not rollback-eligible
    row = current.execute("SELECT name FROM goals WHERE id='L-g-1'").fetchone()
    assert row["name"] == "EF-preexisting"  # ON CONFLICT DO NOTHING kept original


def test_rollback_round_trip(dbs, tmp_path):
    legacy, current, account_map, *_ = dbs
    current_fact = dict(current.execute("SELECT * FROM tax_profile").fetchone())
    before = {
        t: current.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        for t in merge_mod.IMPORT_TABLES
    }
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    merge_mod.execute_import(current, plan, journal, batch_size=2)

    report = merge_mod.execute_rollback(current, journal)
    after = {
        t: current.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        for t in merge_mod.IMPORT_TABLES
    }
    assert after == before
    assert report["deleted"]["transactions"] == 4
    assert report["deleted"]["tax_profile"] == 1
    assert [dict(row) for row in current.execute("SELECT * FROM tax_profile")] == [
        current_fact
    ]


def test_rollback_blocks_on_external_cascade_reference(dbs, tmp_path):
    legacy, current, account_map, *_ = dbs
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    merge_mod.execute_import(current, plan, journal, batch_size=2)

    # A post-merge snapshot on an imported account: CASCADE dependent that is
    # NOT in the journal must block rollback.
    current.execute(
        "INSERT INTO balance_snapshots (id, account_id, snapshot_date, balance_cents) "
        "VALUES ('post-merge-snap', 'L-acc-chase', '2026-07-01', 5)"
    )
    current.commit()
    with pytest.raises(merge_mod.MergeError, match="blocked"):
        merge_mod.execute_rollback(current, journal)


def test_ambiguous_dedup_blocks_commit(dbs, tmp_path):
    legacy, current, account_map, _l, _c = dbs
    # Two identical current rows -> the legacy row multi-matches at equal score.
    current.execute(
        "INSERT INTO transactions (id, account_id, dedupe_key, date, description, "
        "amount_cents, source) VALUES ('C-t-dup1b', 'C-acc-bofa', 'key-dup1b', "
        "'2026-02-05', 'STARBUCKS #123', -450, 'plaid')"
    )
    current.commit()
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    assert any(e["legacy_id"] == "L-t-dup1" for e in plan.dedup.ambiguous)
    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    with pytest.raises(merge_mod.MergeError, match="unadjudicated"):
        merge_mod.execute_import(current, plan, journal)


def test_budget_overlap_detected(dbs):
    legacy, current, account_map, _l, ccat = dbs
    current.execute(
        "INSERT INTO budgets (id, category_id, period, amount_cents, effective_from, use_type) "
        "VALUES ('C-b-1', ?, 'monthly', 10000, '2026-01-15', 'Personal')",
        (ccat["Dining"],),
    )
    current.commit()
    with pytest.raises(merge_mod.MergeError, match="budget overlap"):
        merge_mod.build_merge_plan(legacy, current, account_map)


def test_merge_state_machine_forward_only(tmp_path):
    journal = merge_mod.MergeJournal(tmp_path / "j.json")
    journal.advance("fingerprint_ok")
    with pytest.raises(merge_mod.MergeError):
        journal.advance("created")


def test_journal_survives_reload(tmp_path):
    journal = merge_mod.MergeJournal(tmp_path / "j.json")
    journal.begin_batch("goals", ["id"], [["g1"]], [])
    reloaded = merge_mod.MergeJournal(tmp_path / "j.json")
    assert reloaded.data["batches"][0]["status"] == "pending"
    assert not reloaded.has_inserted_rows()


def test_account_map_completeness_required(dbs):
    legacy, current, _map, *_ = dbs
    with pytest.raises(merge_mod.MergeError, match="incomplete"):
        merge_mod.validate_account_map(legacy, current, {})
    with pytest.raises(merge_mod.MergeError, match="incomplete"):
        merge_mod.build_merge_plan(legacy, current, {})


def test_global_greedy_pairing_strong_match_wins(dbs):
    legacy, current, account_map, lcat, _c = dbs
    # A weaker substring match inserted BEFORE the exact match in row order:
    # per-legacy-order pairing would let it consume the current row first.
    legacy.execute(
        "INSERT INTO transactions (id, account_id, dedupe_key, date, description, "
        "amount_cents, category_id, source) VALUES "
        "('L-t-weak', 'L-acc-merrill', 'key-weak', '2026-02-05', 'STARB', -450, ?, 'plaid')",
        (lcat["Dining"],),
    )
    legacy.commit()
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    assert plan.dedup.paired.get("L-t-dup1") == "C-t-dup1"  # exact wins
    surplus_ids = {s["legacy_id"] for s in plan.dedup.surplus}
    assert "L-t-weak" in surplus_ids


def test_key_only_match_is_blocking_ambiguity(dbs):
    legacy, current, account_map, lcat, _c = dbs
    # Same account/date/amount, unrelated description -> key-only ambiguity.
    legacy.execute(
        "INSERT INTO transactions (id, account_id, dedupe_key, date, description, "
        "amount_cents, category_id, source) VALUES "
        "('L-t-keyonly', 'L-acc-merrill', 'key-ko', '2026-02-10', 'TOTALLY DIFFERENT VENDOR', "
        "-2000, ?, 'plaid')",
        (lcat["Dining"],),
    )
    legacy.commit()
    current.execute(
        "INSERT INTO transactions (id, account_id, dedupe_key, date, description, "
        "amount_cents, source) VALUES ('C-t-keyonly', 'C-acc-bofa', 'key-c-ko', "
        "'2026-02-10', 'SOMETHING ELSE ENTIRELY', -2000, 'plaid')"
    )
    current.commit()
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    kinds = {e["legacy_id"]: e.get("kind") for e in plan.dedup.ambiguous}
    assert kinds.get("L-t-keyonly") == "key_only"
    # Adjudicating it clears the block.
    plan2 = merge_mod.build_merge_plan(
        legacy, current, account_map, adjudications={"L-t-keyonly": "import"}
    )
    assert all(e["legacy_id"] != "L-t-keyonly" for e in plan2.dedup.ambiguous)


def test_adjudication_values_validated(dbs):
    legacy, current, account_map, *_ = dbs
    with pytest.raises(merge_mod.MergeError, match="skip|import"):
        merge_mod.build_merge_plan(
            legacy, current, account_map, adjudications={"L-t-dup1": "keep"}
        )
    with pytest.raises(merge_mod.MergeError, match="not a dedup candidate"):
        merge_mod.build_merge_plan(
            legacy, current, account_map, adjudications={"not-a-txn": "skip"}
        )


def test_dedupe_key_collision_fails_loud(dbs, tmp_path):
    legacy, current, account_map, lcat, _c = dbs
    # Legacy row with a dedupe_key already used by a DIFFERENT current row id.
    legacy.execute(
        "INSERT INTO transactions (id, account_id, dedupe_key, date, description, "
        "amount_cents, category_id, source) VALUES "
        "('L-t-keyclash', 'L-acc-chase', 'key-C-t-dup1', '2025-06-01', 'CLASH', -1, ?, 'plaid')",
        (lcat["Dining"],),
    )
    legacy.commit()
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    with pytest.raises(sqlite3.IntegrityError):
        merge_mod.execute_import(current, plan, journal, batch_size=2)


class _CrashingTarget:
    """Proxy that raises once when a SQL needle is first seen."""

    def __init__(self, conn, crash_table: str | None = None, needle: str | None = None):
        self._conn = conn
        self._needle = needle or f'INSERT INTO "{crash_table}"'
        self._armed = True

    def __getattr__(self, name):
        return getattr(self._conn, name)

    def execute(self, sql, params=()):
        if self._armed and self._needle in sql:
            self._armed = False
            raise RuntimeError("simulated crash")
        return self._conn.execute(sql, params)


def test_resume_after_midrun_crash(dbs, tmp_path):
    legacy, current, account_map, *_ = dbs
    current_fact = dict(current.execute("SELECT * FROM tax_profile").fetchone())
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    crashing = _CrashingTarget(current, "budgets")
    with pytest.raises(RuntimeError, match="simulated crash"):
        merge_mod.execute_import(crashing, plan, journal, batch_size=2)

    # Resume: reload journal, reconcile, rebuild plan journal-aware (the
    # vendor_memory/snapshot/budget checks must NOT flag our own rows), rerun.
    journal2 = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal2.reconcile_pending(current)
    plan2 = merge_mod.build_merge_plan(
        legacy, current, account_map, journal_inserted=journal2.inserted_pk_sets()
    )
    assert plan2.table_plan("tax_profile").rows == plan.table_plan("tax_profile").rows
    merge_mod.execute_import(current, plan2, journal2, batch_size=2)
    assert journal2.state == "parent_updates_done"
    counts = {
        t: current.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        for t in ("transactions", "budgets", "subscriptions", "goals", "accounts", "tax_profile")
    }
    assert counts == {
        "transactions": 2 + 4,
        "budgets": 1,
        "subscriptions": 1,
        "goals": 1,
        "accounts": 3,
        "tax_profile": 2,
    }
    assert current.execute("PRAGMA foreign_key_check").fetchall() == []
    # Rollback after resume still restores the pre-merge state exactly.
    merge_mod.execute_rollback(current, journal2)
    assert current.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 2
    assert current.execute("SELECT COUNT(*) FROM accounts").fetchone()[0] == 1
    assert [dict(row) for row in current.execute("SELECT * FROM tax_profile")] == [
        current_fact
    ]


def test_verify_import_gate(dbs, tmp_path):
    legacy, current, account_map, *_ = dbs
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    pre_counts = dict(plan.fingerprint["table_counts"])
    baseline = plan.fingerprint["max_changelog_op_id"]
    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    stats = merge_mod.execute_import(current, plan, journal, batch_size=2)
    # Fixture has a changelog but no txn_fts: strict must therefore FAIL...
    with pytest.raises(merge_mod.MergeError, match="txn_fts check unavailable"):
        merge_mod.verify_import(
            current, plan, stats, pre_counts, strict=True, baseline_op_id=baseline
        )
    # ...and non-strict passes with the changelog still enforced.
    evidence = merge_mod.verify_import(
        current, plan, stats, pre_counts, strict=False, baseline_op_id=baseline
    )
    assert evidence["post_counts"]["transactions"] == 6
    assert evidence["changelog_txn_inserts"] == 4
    # Tamper: delete an imported row -> the gate must fail.
    current.execute("DELETE FROM transactions WHERE id='L-t-surplus'")
    current.commit()
    with pytest.raises(merge_mod.MergeError, match="verification failed"):
        merge_mod.verify_import(
            current, plan, stats, pre_counts, strict=False, baseline_op_id=baseline
        )


def test_verify_import_windows_changelog_to_this_run(dbs, tmp_path):
    legacy, current, account_map, *_ = dbs
    # Historical changelog rows (incl. __STREAM__) must not mask or fail
    # this run's checks — only rows after the baseline op id count.
    current.execute(
        "INSERT INTO _sync_changelog (table_name, op, pk_json, new_json, origin_session_id) "
        "VALUES ('transactions','INSERT','{}','{}','__STREAM__')"
    )
    current.commit()
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    pre_counts = dict(plan.fingerprint["table_counts"])
    baseline = plan.fingerprint["max_changelog_op_id"]
    assert baseline >= 1
    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    stats = merge_mod.execute_import(current, plan, journal, batch_size=2)
    evidence = merge_mod.verify_import(
        current, plan, stats, pre_counts, strict=False, baseline_op_id=baseline
    )
    assert "__STREAM__" not in evidence["changelog_origins"]
    assert evidence["changelog_txn_inserts"] == 4


def test_main_local_rollback_from_completed_journal(dbs, tmp_path, capsys):
    legacy, current, account_map, *_ = dbs
    legacy.commit()
    current.commit()
    before = {
        table: [tuple(row) for row in current.execute(f"SELECT * FROM {table} ORDER BY rowid")]
        for table in merge_mod.IMPORT_TABLES
    }
    map_file = _write_json(tmp_path / "map.json", account_map)
    journal_path = tmp_path / "completed_journal.json"
    argv = [
        "--legacy", str(tmp_path / "legacy.db"),
        "--local-target", str(tmp_path / "current.db"),
        "--account-map", map_file,
        "--journal", str(journal_path),
    ]

    assert merge_mod.main([*argv, "--commit"]) == 0
    committed = json.loads(capsys.readouterr().out)
    assert committed["stats"]["inserted"]["transactions"] == 4
    assert committed["verification"]["post_counts"]["transactions"] == 6
    assert merge_mod.MergeJournal(journal_path, must_exist=True).state == "verified"

    assert merge_mod.main([*argv, "--rollback", str(journal_path)]) == 0
    rolled_back = json.loads(capsys.readouterr().out)
    assert rolled_back["deleted"]["transactions"] == 4
    assert rolled_back["blocked"] == []
    after = {
        table: [tuple(row) for row in current.execute(f"SELECT * FROM {table} ORDER BY rowid")]
        for table in merge_mod.IMPORT_TABLES
    }
    assert after == before
    assert current.execute("PRAGMA foreign_key_check").fetchall() == []


def test_resume_preserves_mapped_account_parent_links(dbs, tmp_path):
    """Diff-review-2 B2: a split pair on a MAPPED account inside the dedup
    window must keep its parent link across a crash-resume — our own imported
    rows must not become dedup 'current' rows and self-pair."""

    legacy, current, account_map, lcat, _c = dbs
    legacy.execute(
        "INSERT INTO transactions (id, account_id, dedupe_key, date, description, "
        "amount_cents, category_id, source) VALUES "
        "('L-t-mparent', 'L-acc-merrill', 'key-mp', '2026-02-25', 'MAPPED SPLIT PARENT', -900, ?, 'plaid')",
        (lcat["Dining"],),
    )
    legacy.execute(
        "INSERT INTO transactions (id, account_id, dedupe_key, date, description, "
        "amount_cents, category_id, source, parent_transaction_id) VALUES "
        "('L-t-mchild', 'L-acc-merrill', 'key-mc', '2026-02-25', 'MAPPED SPLIT CHILD', -450, ?, 'plaid', 'L-t-mparent')",
        (lcat["Dining"],),
    )
    legacy.commit()

    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    assert ("L-t-mchild", "L-t-mparent") in plan.parent_ops
    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    # Crash AFTER transactions insert (budgets is a later table) so the
    # imported rows are present in the target when the plan is rebuilt.
    crashing = _CrashingTarget(current, "budgets")
    with pytest.raises(RuntimeError, match="simulated crash"):
        merge_mod.execute_import(crashing, plan, journal, batch_size=2)

    journal2 = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal2.reconcile_pending(current)
    plan2 = merge_mod.build_merge_plan(
        legacy, current, account_map, journal_inserted=journal2.inserted_pk_sets()
    )
    # The rebuilt plan must regenerate the SAME dedup + parent ops, not
    # self-pair against our own imported rows.
    assert plan2.dedup.paired == plan.dedup.paired
    assert ("L-t-mchild", "L-t-mparent") in plan2.parent_ops
    merge_mod.execute_import(current, plan2, journal2, batch_size=2)
    row = current.execute(
        "SELECT parent_transaction_id FROM transactions WHERE id='L-t-mchild'"
    ).fetchone()
    assert row["parent_transaction_id"] == "L-t-mparent"


def test_resumed_plan_must_match_journaled_plan(dbs, tmp_path):
    legacy, current, account_map, *_ = dbs
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    journal = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal.advance("fingerprint_ok")
    crashing = _CrashingTarget(current, "budgets")
    with pytest.raises(RuntimeError, match="simulated crash"):
        merge_mod.execute_import(crashing, plan, journal, batch_size=2)

    # Resume with a DIFFERENT adjudication set -> different planned rows ->
    # must refuse to run under the original journal (diff-review-2 M6).
    journal2 = merge_mod.MergeJournal(tmp_path / "journal.json")
    journal2.reconcile_pending(current)
    plan2 = merge_mod.build_merge_plan(
        legacy,
        current,
        account_map,
        adjudications={"L-t-dup1": "import"},
        journal_inserted=journal2.inserted_pk_sets(),
    )
    with pytest.raises(merge_mod.MergeError, match="differs from the journaled plan"):
        merge_mod.execute_import(current, plan2, journal2, batch_size=2)


def _write_json(path, payload):
    path.write_text(json.dumps(payload), encoding="utf-8")
    return str(path)


def test_main_local_commit_fresh_then_refuse_then_resume(dbs, tmp_path):
    """Diff-review-2 B1: a fresh --commit must not refuse itself; a second
    --commit must refuse; --resume must complete idempotently (B3 guard)."""

    legacy, current, account_map, *_ = dbs
    legacy_path = tmp_path / "legacy.db"
    # Re-open the fixture DBs from disk via main(); they were created there.
    current.commit()
    legacy.commit()
    map_file = _write_json(tmp_path / "map.json", account_map)
    journal_path = tmp_path / "run_journal.json"
    argv = [
        "--legacy", str(legacy_path.parent / "legacy.db"),
        "--local-target", str(legacy_path.parent / "current.db"),
        "--account-map", map_file,
        "--journal", str(journal_path),
    ]
    assert merge_mod.main([*argv, "--commit"]) == 0
    assert journal_path.exists()
    with pytest.raises(merge_mod.MergeError, match="use --resume or --force-rerun"):
        merge_mod.main([*argv, "--commit"])
    # Resume after completion is a no-op that exits cleanly (idempotent
    # forward-only transitions — nothing advances backwards).
    assert merge_mod.main([*argv, "--resume"]) == 0


def test_main_resume_requires_existing_journal(dbs, tmp_path):
    legacy, current, account_map, *_ = dbs
    map_file = _write_json(tmp_path / "map.json", account_map)
    with pytest.raises(merge_mod.MergeError, match="requires an existing journal"):
        merge_mod.main([
            "--legacy", str(tmp_path / "legacy.db"),
            "--local-target", str(tmp_path / "current.db"),
            "--account-map", map_file,
            "--journal", str(tmp_path / "missing_journal.json"),
            "--resume",
        ])


def test_main_rollback_requires_existing_journal(dbs, tmp_path):
    legacy, current, account_map, *_ = dbs
    map_file = _write_json(tmp_path / "map.json", account_map)
    with pytest.raises(merge_mod.MergeError, match="journal not found"):
        merge_mod.main([
            "--legacy", str(tmp_path / "legacy.db"),
            "--local-target", str(tmp_path / "current.db"),
            "--account-map", map_file,
            "--rollback", str(tmp_path / "nope.json"),
        ])


def _crash_in_parent_phase_via_main(dbs, tmp_path, monkeypatch):
    """Run main --commit but crash during the parent-update phase, leaving
    the journal at inserts_done with a properly journaled baseline."""

    legacy, current, account_map, *_ = dbs
    legacy.commit()
    current.commit()
    map_file = _write_json(tmp_path / "map.json", account_map)
    journal_path = tmp_path / "late_journal.json"
    argv = [
        "--legacy", str(tmp_path / "legacy.db"),
        "--local-target", str(tmp_path / "current.db"),
        "--account-map", map_file,
        "--journal", str(journal_path),
    ]
    real_open = merge_mod.open_local_target

    def crashing_open(path):
        return _CrashingTarget(
            real_open(path), needle="UPDATE transactions SET parent_transaction_id"
        )

    monkeypatch.setattr(merge_mod, "open_local_target", crashing_open)
    with pytest.raises(RuntimeError, match="simulated crash"):
        merge_mod.main([*argv, "--commit"])
    monkeypatch.setattr(merge_mod, "open_local_target", real_open)

    journal = merge_mod.MergeJournal(journal_path, must_exist=True)
    assert journal.state == "inserts_done"
    assert journal.data.get("baseline")
    return argv, journal_path


def test_late_resume_completes_with_journaled_baseline(dbs, tmp_path, monkeypatch):
    """Diff-review-3 B1: resume from inserts_done must verify against the
    journaled pre-counts/baseline and cumulative inserted counts."""

    argv, journal_path = _crash_in_parent_phase_via_main(dbs, tmp_path, monkeypatch)
    assert merge_mod.main([*argv, "--resume"]) == 0
    # Parent link applied on resume; journal completed to verified.
    conn = sqlite3.connect(str(tmp_path / "current.db"))
    row = conn.execute(
        "SELECT parent_transaction_id FROM transactions WHERE id='L-t-child'"
    ).fetchone()
    assert row[0] == "L-t-parent"
    journal = merge_mod.MergeJournal(journal_path, must_exist=True)
    assert journal.state == "verified"


def test_late_resume_detects_missing_imported_rows(dbs, tmp_path, monkeypatch):
    """Diff-review-3 B1: post == journaled_pre + cumulative_inserted must
    FAIL on late resume if an imported row vanished."""

    argv, _journal_path = _crash_in_parent_phase_via_main(dbs, tmp_path, monkeypatch)
    conn = sqlite3.connect(str(tmp_path / "current.db"))
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("DELETE FROM transactions WHERE id='L-t-surplus'")
    conn.commit()
    conn.close()
    with pytest.raises(merge_mod.MergeError, match="verification failed"):
        merge_mod.main([*argv, "--resume"])


def test_late_resume_validates_plan_identity(dbs, tmp_path, monkeypatch):
    """Diff-review-3 M2: a late resume with a different adjudication set must
    refuse even though execute_import is skipped."""

    argv, _journal_path = _crash_in_parent_phase_via_main(dbs, tmp_path, monkeypatch)
    adj_file = _write_json(tmp_path / "adj.json", {"L-t-dup1": "import"})
    with pytest.raises(merge_mod.MergeError, match="differs from the journaled plan"):
        merge_mod.main([*argv, "--adjudications", adj_file, "--resume"])


def test_report_render_shape(dbs):
    legacy, current, account_map, *_ = dbs
    plan = merge_mod.build_merge_plan(legacy, current, account_map)
    report = merge_mod.render_report(plan)
    payload = json.dumps(report, default=str)
    assert "dispositions" in report and "fingerprint" in report
    assert report["import_totals"]["transactions"] == 4
    assert report["dedup"]["paired_count"] == 2
    assert json.loads(payload)["parent_link_ops"] == 1
