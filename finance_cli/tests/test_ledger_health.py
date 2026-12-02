from __future__ import annotations

import json
import shlex
from types import SimpleNamespace

import pytest

from finance_cli.__main__ import build_parser
from finance_cli.commands import ledger_cmd, setup_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.user_rules import invalidate_rules_cache


CHECK_IDS = {
    "null_use_type_active", "transfer_unpaired", "revenue_platform_unaccounted", "transfer_linked_counted",
    "dedup_unresolved", "rules_armed_unconfirmed", "rulings_proposed_pending",
    "ruling_conflicts", "seed_rows", "schedule_c_unmapped", "schedule_c_map_disagrees", "uncategorized_business",
}


@pytest.fixture
def ledger(tmp_path, monkeypatch):
    path = tmp_path / "finance.db"
    rules = tmp_path / "rules.yaml"
    rules.write_text("{}\n", encoding="utf-8")
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    invalidate_rules_cache()
    initialize_database(path)
    with connect(path) as conn:
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct', 'Bank', 'checking')")
        conn.execute("INSERT INTO categories (id, name) VALUES ('expense', 'Health unmapped expense')")
        conn.execute("INSERT INTO categories (id, name, is_income) VALUES ('income', 'Health revenue', 1)")
        conn.commit()
        yield conn
    invalidate_rules_cache()


def txn(conn, tid="t", **overrides):
    values = dict(id=tid, account_id="acct", dedupe_key=f"health:{tid}", date="2025-03-01",
                  description="Health fixture", amount_cents=-1200, use_type="Personal", source="plaid")
    values.update(overrides)
    conn.execute(f"INSERT INTO transactions ({','.join(values)}) VALUES ({','.join('?' for _ in values)})",
                 tuple(values.values()))


def ruling(conn, rid, **overrides):
    values = dict(id=rid, label=rid, status="active", match_scope="vendor",
                  match_spec='{"description_contains":["Health"]}', use_type="Business",
                  category_id="expense", source="agent", effective_from="2025-01-01")
    values.update(overrides)
    conn.execute(f"INSERT INTO rulings ({','.join(values)}) VALUES ({','.join('?' for _ in values)})",
                 tuple(values.values()))


def health(conn):
    result = ledger_cmd.compute_ledger_health(conn, 2025)
    parser = build_parser()
    assert set(result["checks"]) == CHECK_IDS
    for row in [*result["checks"].values(), *result["blockers"], *result["warnings"]]:
        assert shlex.split(row["next"])[0] == "finance_cli"
        parser.parse_args(shlex.split(row["next"])[1:])
    assert result["ok"] == (not result["blockers"])
    assert all(row["id"] == "seed_candidates" for row in result["warnings"])
    return result


def blocked(conn, check_id, count=1):
    result = health(conn)
    assert not result["ok"]
    assert result["checks"][check_id]["count"] == count
    return next(row for row in result["blockers"] if row["id"] == check_id)


def clean(conn):
    result = health(conn)
    assert result["ok"], result["blockers"]
    assert all(row["ok"] and row["count"] == 0 for row in result["checks"].values())


def test_clean_health_cli_and_provider(ledger):
    clean(ledger)
    args = build_parser().parse_args(["ledger", "health", "--year", "2025"])
    assert args.func is ledger_cmd.handle_health
    assert args.func(args, ledger)["data"]["ok"]
    provider = next(p for p in setup_cmd.get_tax_check_providers() if p.check_id == "ledger_health")
    row = provider.fn(conn=ledger, db_path=None, year=2025, probe=False)
    assert row["status"] == "OK"
    txn(ledger, use_type=None)
    row = provider.fn(conn=ledger, db_path=None, year=2025, probe=False)
    assert row["status"] == "FAIL"
    assert row["blockers"][0]["id"] == "null_use_type_active"


def _source(conn, sid, role, institution="Bank", link=None):
    conn.execute("INSERT INTO tax_sources (id, tax_year, kind, institution_name, profile_label, role) "
                 "VALUES (?, 2025, 'bank', ?, ?, ?)", (sid, institution, sid, role))
    if link:
        conn.execute("INSERT INTO tax_source_accounts (id, source_id, account_id) VALUES (?, ?, ?)",
                     (f"link-{sid}", sid, link))


def _run_next(conn, row):
    conn.commit()
    args = build_parser().parse_args(shlex.split(row["next"])[1:])
    preview = args.func(args, conn)["data"]
    args = build_parser().parse_args(shlex.split(preview["next"])[1:])
    args.func(args, conn)
    return preview


@pytest.mark.parametrize("role, use_type", [("personal", "Personal"), ("business", "Business")])
def test_null_use_type_next_follows_the_account_source_role_and_clears(ledger, role, use_type):
    txn(ledger, use_type=None)
    _source(ledger, "src", role)
    row = blocked(ledger, "null_use_type_active")
    assert row["sample_ids"] == ["t"]
    assert row["detail"]["by_account_type"] == {"checking": 1}
    assert row["detail"]["by_account"] == [
        {"account_id": "acct", "count": 1, "role": role, "is_business": False, "use_type": use_type}]
    assert row["next"] == (
        "finance_cli txn set-use-type --from 2025-01-01 --to 2025-12-31 --current NULL "
        f'--use-type {use_type} --reason "classify missing use type as the account is declared"'
    )
    assert _run_next(ledger, row)["would_change"] == 1
    assert ledger.execute("SELECT use_type FROM transactions WHERE id='t'").fetchone()[0] == use_type
    assert health(ledger)["checks"]["null_use_type_active"]["ok"]


def test_null_use_type_next_goes_account_by_account_when_roles_differ(ledger):
    ledger.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('card', 'Card Co', 'credit_card')")
    txn(ledger, "a", use_type=None)
    txn(ledger, "b", account_id="card", use_type=None)
    _source(ledger, "bank-src", "personal", link="acct")
    _source(ledger, "card-src", "business", institution="Card Co")
    row = blocked(ledger, "null_use_type_active", count=2)
    assert row["next"].startswith("finance_cli txn set-use-type --account-id acct ")
    assert "--use-type Personal" in row["next"]
    _run_next(ledger, row)
    # The rows left are all on the business account: one step for the year.
    row = blocked(ledger, "null_use_type_active")
    assert row["next"].startswith("finance_cli txn set-use-type --from 2025-01-01 --to 2025-12-31 ")
    assert "--use-type Business" in row["next"]
    _run_next(ledger, row)
    rows = ledger.execute("SELECT id, use_type FROM transactions ORDER BY id").fetchall()
    assert [tuple(row) for row in rows] == [("a", "Personal"), ("b", "Business")]


@pytest.mark.parametrize("role", [None, "mixed", "unknown"])
def test_null_use_type_without_a_declared_role_lists_the_rows_to_decide(ledger, role):
    txn(ledger, use_type=None)
    if role:
        _source(ledger, "src", role)
    row = blocked(ledger, "null_use_type_active")
    assert row["next"] == "finance_cli txn list --use-type NULL --from 2025-01-01 --to 2025-12-31"
    assert row["detail"]["by_account"][0]["use_type"] is None


def test_null_use_type_next_follows_the_account_business_flag(ledger):
    txn(ledger, use_type=None)
    ledger.execute("UPDATE accounts SET is_business = 1 WHERE id = 'acct'")
    row = blocked(ledger, "null_use_type_active")
    assert "--use-type Business" in row["next"]
    _source(ledger, "src", "personal")
    # The flag and the source disagree: the user decides.
    assert blocked(ledger, "null_use_type_active")["next"].startswith("finance_cli txn list --use-type NULL")


def test_unpaired_transfer_clears_on_rejection(ledger):
    txn(ledger)
    ledger.execute("""INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, amount_cents, evidence)
                    VALUES ('link','processor_payout','review','t',1200,'{"reason":"counterpart_not_ingested"}')""")
    assert blocked(ledger, "transfer_unpaired")["sample_ids"] == ["link"]
    ledger.execute("UPDATE transfer_links SET status='rejected'")
    clean(ledger)


def test_matched_transfer_with_counted_leg_clears(ledger):
    txn(ledger, use_type=None)
    ledger.execute("""INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, amount_cents)
                    VALUES ('link','own_account','matched','t',1200)""")
    result = health(ledger)
    assert result["checks"]["null_use_type_active"]["ok"]
    assert blocked(ledger, "transfer_linked_counted")["sample_ids"] == ["t"]
    ledger.execute("UPDATE transactions SET is_payment=1 WHERE id='t'")
    clean(ledger)


def test_cross_format_duplicates_clear_on_decision(ledger):
    txn(ledger, "csv", source="csv_import")
    txn(ledger, "plaid", source="plaid")
    assert blocked(ledger, "dedup_unresolved")["sample_ids"] == ["csv", "plaid"]
    ledger.execute(
        "INSERT INTO dedup_pair_decisions (id, txn_a, txn_b, decision, reason) "
        "VALUES ('reviewed-pair', 'csv', 'plaid', 'keep_both', 'Separate transactions')"
    )
    clean(ledger)


@pytest.mark.parametrize("memory_id", ["memory", "proposal ' one"])
def test_unconfirmed_memory_clears_on_confirmation(ledger, memory_id):
    ledger.execute("""INSERT INTO vendor_memory (id, description_pattern, use_type, is_confirmed)
                    VALUES (?,'Health','Any',0)""", (memory_id,))
    row = blocked(ledger, "rules_armed_unconfirmed")
    assert row["sample_ids"] == [memory_id]
    args = build_parser().parse_args(shlex.split(row["next"])[1:])
    assert args.command_name == "cat.memory.confirm"
    assert args.id == memory_id
    args.func(args, ledger)
    clean(ledger)


def test_yaml_split_rules_clear_when_migrated(ledger, monkeypatch):
    rules = SimpleNamespace(split_rules=[object()])
    monkeypatch.setattr(ledger_cmd, "load_rules", lambda path=None: rules)
    row = blocked(ledger, "rules_armed_unconfirmed")
    args = build_parser().parse_args(shlex.split(row["next"])[1:])
    assert args.command_name == "rules.migrate-splits"
    assert args.commit
    assert args.reason == "migrate split rules"
    rules.split_rules.clear()
    clean(ledger)


def test_proposed_ruling_clears_on_confirmation(ledger):
    ruling(ledger, "proposed", status="proposed")
    assert blocked(ledger, "rulings_proposed_pending")["sample_ids"] == ["proposed"]
    ledger.execute("UPDATE rulings SET status='active'")
    clean(ledger)


def test_ruling_conflict_clears_on_retirement(ledger):
    txn(ledger)
    ruling(ledger, "business")
    ruling(ledger, "personal", use_type="Personal")
    assert blocked(ledger, "ruling_conflicts")["sample_ids"] == ["t"]
    ledger.execute("UPDATE rulings SET status='retired' WHERE id='personal'")
    clean(ledger)


@pytest.mark.parametrize("origin", ["seed", "demo"])
def test_marked_seed_contractor_clears_after_purge(ledger, origin):
    ledger.execute("INSERT INTO contractors (id, name, data_origin) VALUES ('contractor','Real name',?)", (origin,))
    row = blocked(ledger, "seed_rows")
    assert row["sample_ids"] == ["contractor"]
    assert row["next"] == 'finance_cli db seed purge --year 2025 --commit --reason "purge seed data"'
    ledger.commit()
    args = build_parser().parse_args(shlex.split(row["next"])[1:])
    args.func(args, ledger)
    clean(ledger)
    assert setup_cmd._check_seed_data(conn=ledger, db_path=None, year=2025, probe=False)["status"] == "OK"


def test_schedule_c_unmapped_clears_when_category_mapped(ledger):
    txn(ledger, use_type="Business", category_id="expense")
    ledger.execute("""INSERT INTO schedule_c_map
                    (id,category_id,schedule_c_line,line_number,tax_year,deduction_pct)
                    VALUES ('map','expense','Other expenses','27a',2024,1)""")
    row = blocked(ledger, "schedule_c_unmapped")
    assert row["sample_ids"] == ["t"]
    assert row["next"] == "finance_cli tax map rollover --to 2025"
    ledger.commit()
    args = build_parser().parse_args(shlex.split(row["next"])[1:])
    assert args.func(args, ledger)["data"]["would_copy"] >= 1
    args = build_parser().parse_args(
        [*shlex.split(row["next"])[1:], "--commit", "--reason", "rollover mapping"]
    )
    args.func(args, ledger)
    clean(ledger)


def test_business_income_tax_payment_needs_no_schedule_c_line_but_business_taxes_do(ledger):
    """An estimated income-tax debit from the business account ('Taxes') is credited as a payment, not deducted."""
    for name in ("Taxes", "Taxes & Licenses"):
        ledger.execute("INSERT OR IGNORE INTO categories (id, name) VALUES (?, ?)", (f"cat-{name}", name))
    category = {name: ledger.execute("SELECT id FROM categories WHERE name = ?", (name,)).fetchone()["id"]
                for name in ("Taxes", "Taxes & Licenses")}
    txn(ledger, "irs", use_type="Business", category_id=category["Taxes"], description="IRS USATAXPYMT",
        amount_cents=-15_000)
    clean(ledger)
    txn(ledger, "license", use_type="Business", category_id=category["Taxes & Licenses"], amount_cents=-5_000)
    assert blocked(ledger, "schedule_c_unmapped")["sample_ids"] == ["license"]


def test_uncategorized_business_clears_on_categorization(ledger):
    txn(ledger, use_type="Business")
    assert blocked(ledger, "uncategorized_business")["sample_ids"] == ["t"]
    assert blocked(ledger, "schedule_c_unmapped")["sample_ids"] == ["t"]
    ledger.execute("UPDATE transactions SET category_id='income' WHERE id='t'")
    clean(ledger)


@pytest.mark.parametrize("state", ["acquired", "reconciled"])
def test_processor_inventory_requires_ingestion_evidence(ledger, state):
    ledger.execute("""INSERT INTO tax_profile (id,tax_year,fact_key,value_json,status,source)
                    VALUES ('platforms',2025,'business.revenue_platforms','["Stripe"]','asserted','user')""")
    row = blocked(ledger, "revenue_platform_unaccounted")
    assert row["detail"]["platforms"] == [{"name": "Stripe", "key": "stripe", "deposit_ids": []}]
    # Nothing of Stripe is in the ledger: the step adds it as a source, whose activity export then accounts for it.
    assert row["next"] == (
        "finance_cli tax sources add --year 2025 --kind payment_processor --institution Stripe --role business"
    )
    ledger.execute("""INSERT INTO tax_sources (id,tax_year,kind,institution_name)
                    VALUES ('stripe',2025,'payment_processor','Stripe')""")
    blocked(ledger, "revenue_platform_unaccounted")
    ledger.execute("""INSERT INTO tax_source_evidence
                    (id,source_id,evidence_kind,period,state)
                    VALUES ('evidence','stripe','activity_export','2025',?)""", (state,))
    clean(ledger)


def test_revenue_platform_deposits_counted_as_income_account_for_it(ledger):
    # TaxPass5: card sales arrive as "TALLYHO PAYMENTS PAYOUT" deposits in checking; Tallyho's own activity is not
    # ingested. Those deposits are the sales, not transfers whose other side is missing.
    ledger.execute("INSERT INTO categories (id, name, is_income) VALUES ('biz_income', 'Income: Business', 1)")
    ledger.execute("""INSERT INTO tax_profile (id,tax_year,fact_key,value_json,status,source)
                    VALUES ('platforms',2025,'business.revenue_platforms','["Tallyho Payments, Inc."]',
                            'asserted','user')""")
    txn(ledger, "payout", description="TALLYHO PAYMENTS PAYOUT", amount_cents=95_000, use_type="Business",
        category_id="expense")
    txn(ledger, "fees", description="TALLYHO PAYMENTS MONTHLY FEES", amount_cents=-6_960, use_type="Business",
        category_id="expense")
    row = blocked(ledger, "revenue_platform_unaccounted")
    assert row["detail"]["platforms"] == [
        {"name": "Tallyho Payments, Inc.", "key": "tallyhopayments", "deposit_ids": ["payout"]}
    ]
    assert row["next"].startswith("finance_cli txn categorize --bulk --ids payout --category 'Income: Business' ")
    # The printed step runs as printed, the user's reason in place of the placeholder (preview, then the commit it
    # prints), and clears the blocker.
    reason = "<why these Tallyho Payments, Inc. deposits are business income>"
    assert reason in row["next"]
    _run_next(ledger, {**row, "next": row["next"].replace(reason, "card sales paid out by Tallyho (1099-K)")})
    assert ledger.execute("SELECT category_id FROM transactions WHERE id='payout'").fetchone()[0] == "biz_income"
    assert health(ledger)["checks"]["revenue_platform_unaccounted"]["ok"]


def test_outside_year_inactive_payment_and_income_rows_do_not_block(ledger):
    txn(ledger, "old", date="2024-12-31", use_type=None)
    txn(ledger, "future", date="2026-01-01", use_type=None)
    txn(ledger, "inactive", is_active=0, use_type=None)
    txn(ledger, "payment", is_payment=1, use_type=None)
    txn(ledger, "revenue", category_id="income", use_type="Business", amount_cents=5000)
    ruling(ledger, "future-rule", status="proposed", effective_from="2026-01-01")
    ruling(ledger, "old-rule", status="proposed", effective_to="2024-12-31")
    ledger.execute("INSERT INTO contractors (id,name,data_origin,is_active) VALUES ('purged','John Doe','seed',0)")
    clean(ledger)


def test_manual_transactions_are_report_only_for_seed_provider(ledger):
    txn(ledger, source="manual")
    row = setup_cmd._check_seed_data(conn=ledger, db_path=None, year=2025, probe=False)
    assert row["manual_unbatched_transactions"]
    assert row["status"] == "OK"
    clean(ledger)


def test_health_is_read_only_and_deterministic(ledger):
    txn(ledger, use_type=None)
    changes = ledger.total_changes
    first = health(ledger)
    assert health(ledger) == first
    assert ledger.total_changes == changes


@pytest.mark.parametrize("tier", ["auto", "likely", "review"])
def test_every_unresolved_dedup_tier_blocks(ledger, monkeypatch, tier):
    txn(ledger, "a", source="plaid")
    txn(ledger, "b", source="csv_import")
    match = ledger_cmd.dedup.DedupMatch(
        keep_id="a", remove_id="b", sources=("plaid", "csv_import"),
        date="2025-01-01", amount_cents=-100, match_type="exact", tier=tier,
    )
    report = ledger_cmd.dedup.DedupReport(matches=[match], scan_count=2)
    monkeypatch.setattr(ledger_cmd.dedup, "find_cross_format_duplicates", lambda *a, **kw: report)
    blocked(ledger, "dedup_unresolved")
    ledger.execute(
        "INSERT INTO dedup_pair_decisions (id, txn_a, txn_b, decision, reason) "
        "VALUES ('reviewed-pair', 'a', 'b', 'keep_both', 'Separate transactions')"
    )
    clean(ledger)


def test_explicit_memory_source_filters_ai_only(ledger):
    ledger.execute("ALTER TABLE vendor_memory ADD COLUMN source TEXT")
    ledger.execute("""INSERT INTO vendor_memory (id, description_pattern, use_type, is_confirmed, source)
                    VALUES ('user-memory','Health','Any',0,'user')""")
    clean(ledger)
    ledger.execute("UPDATE vendor_memory SET source='ai'")
    blocked(ledger, "rules_armed_unconfirmed")
    ledger.execute("UPDATE vendor_memory SET is_confirmed=1")
    clean(ledger)


def test_placeholder_candidates_and_marked_trips_are_counted_separately(ledger):
    ledger.execute("INSERT INTO contractors (id,name) VALUES ('shared','John Doe')")
    ledger.execute("""INSERT INTO mileage_log
                    (id,trip_date,miles,destination,business_purpose,tax_year,data_origin)
                    VALUES ('shared','2025-01-01',1,'Office','Work',2025,'demo')""")
    row = blocked(ledger, "seed_rows", count=1)
    assert row["sample_ids"] == ["shared"]
    warning = health(ledger)["warnings"][0]
    assert warning["count"] == 1
    assert warning["detail"] == [{"table": "contractors", "id": "shared"}]
    assert warning["next"] == "finance_cli db seed scan --year 2025"
    ledger.execute("UPDATE contractors SET is_active=0")
    ledger.execute("DELETE FROM mileage_log")
    clean(ledger)
    assert setup_cmd._check_seed_data(conn=ledger, db_path=None, year=2025, probe=False)["status"] == "OK"


def test_superseded_processor_evidence_does_not_cover_ingestion(ledger):
    ledger.execute("""INSERT INTO tax_profile (id,tax_year,fact_key,value_json,status,source)
                    VALUES ('platforms',2025,'business.revenue_platforms','["Stripe"]','asserted','user')""")
    ledger.execute("""INSERT INTO tax_sources (id,tax_year,kind,institution_name)
                    VALUES ('stripe',2025,'payment_processor','Stripe')""")
    ledger.execute("""INSERT INTO tax_source_evidence (id,source_id,evidence_kind,period,state)
                    VALUES ('current','stripe','activity_export','2025','requested')""")
    ledger.execute("""INSERT INTO tax_source_evidence
                    (id,source_id,evidence_kind,period,state,supersedes_id)
                    VALUES ('old','stripe','activity_export','2025','acquired','current')""")
    blocked(ledger, "revenue_platform_unaccounted")
    ledger.execute("UPDATE tax_source_evidence SET state='reconciled' WHERE id='current'")
    clean(ledger)


@pytest.mark.parametrize("explicit_source", [False, True])
@pytest.mark.parametrize("command", ["disable", "delete"])
def test_rejected_memory_proposals_do_not_block(ledger, explicit_source, command):
    if explicit_source:
        ledger.execute("ALTER TABLE vendor_memory ADD COLUMN source TEXT")
    ledger.execute("""INSERT INTO vendor_memory (id,description_pattern,use_type,is_confirmed)
                    VALUES ('proposal','Health','Any',0)""")
    if explicit_source:
        ledger.execute("UPDATE vendor_memory SET source='ai'")
    blocked(ledger, "rules_armed_unconfirmed")
    args = build_parser().parse_args(["cat", "memory", command, "proposal"])
    args.func(args, ledger)
    clean(ledger)
    row = ledger.execute("SELECT is_enabled,is_confirmed FROM vendor_memory WHERE id='proposal'").fetchone()
    assert row["is_enabled"] == 0
    assert row["is_confirmed"] == 0


def test_user_seed_lookalikes_warn_without_blocking(ledger):
    ledger.execute("INSERT INTO contractors (id,name) VALUES ('contractor','Acme Plumbing LLC')")
    ledger.execute("""INSERT INTO mileage_log
                    (id,trip_date,miles,destination,business_purpose,tax_year)
                    VALUES ('trip','2025-02-01',1,'Demo office','Work',2025)""")
    ledger.execute("""INSERT INTO mileage_log
                    (id,trip_date,miles,destination,business_purpose,tax_year)
                    VALUES ('old','2024-02-01',1,'Demo office','Work',2024)""")
    clean(ledger)
    warning, = health(ledger)["warnings"]
    assert warning["count"] == 2
    assert warning["sample_ids"] == ["contractor", "trip"]
    assert warning["detail"] == [
        {"table": "contractors", "id": "contractor"},
        {"table": "mileage_log", "id": "trip"},
    ]
    args = build_parser().parse_args(shlex.split(warning["next"])[1:])
    assert args.func(args, ledger)["data"]["total_candidates"] == 2


def test_seed_purge_is_year_scoped_and_preserves_user_lookalikes(ledger):
    ledger.execute("INSERT INTO contractors (id,name) VALUES ('user','Acme Plumbing LLC')")
    ledger.executemany("""INSERT INTO mileage_log
                         (id,trip_date,miles,destination,business_purpose,tax_year,data_origin)
                         VALUES (?,?,1,'Office','Work',?,'seed')""",
                       [("current", "2025-02-01", 2025), ("old", "2024-02-01", 2024)])
    row = blocked(ledger, "seed_rows")
    assert row["sample_ids"] == ["current"]
    ledger.commit()
    args = build_parser().parse_args(shlex.split(row["next"])[1:])
    args.func(args, ledger)
    clean(ledger)
    assert ledger.execute("SELECT id FROM mileage_log").fetchone()["id"] == "old"
    assert ledger.execute("SELECT is_active FROM contractors WHERE id='user'").fetchone()["is_active"] == 1
    assert health(ledger)["warnings"][0]["sample_ids"] == ["user"]


def test_health_inspects_ruling_conflicts_beyond_apply_batch_cap(ledger, monkeypatch):
    ledger.executemany("""INSERT INTO transactions
                         (id,account_id,dedupe_key,date,description,amount_cents,use_type,source)
                         VALUES (?,'acct',?,'2025-03-01','Health bulk',-1200,'Personal','plaid')""",
                       [(f"bulk-{i}", f"health:bulk-{i}") for i in range(5001)])
    txn(ledger, "conflict", description="Health conflict")
    ruling(ledger, "business")
    ruling(ledger, "personal", use_type="Personal",
           match_spec='{"description_contains":["Health conflict"]}')
    # Isolate ruling inspection from the independent duplicate scan at this volume.
    monkeypatch.setattr(ledger_cmd.dedup, "find_cross_format_duplicates",
                        lambda *a, **kw: ledger_cmd.dedup.DedupReport(matches=[], scan_count=5002))
    before = ledger.total_changes
    row = blocked(ledger, "ruling_conflicts")
    assert row["sample_ids"] == ["conflict"]
    assert ledger.total_changes == before


def test_ruling_inspection_errors_are_not_suppressed(ledger, monkeypatch):
    def invalid_rulings(*args, **kwargs):
        raise ValueError("invalid ruling input")

    monkeypatch.setattr(ledger_cmd.rulings, "match_rulings_for_year", invalid_rulings)
    with pytest.raises(ValueError, match="invalid ruling input"):
        ledger_cmd.compute_ledger_health(ledger, 2025)


@pytest.mark.parametrize("entrypoint", ["compute", "handle", "provider"])
def test_explicit_user_rules_path_controls_split_blocker(ledger, tmp_path, entrypoint):
    split_path = tmp_path / "split-rules.yaml"
    split_path.write_text(
        "split_rules:\n"
        "  - match:\n"
        "      category: Rent\n"
        "    business_pct: 25\n"
        "    business_category: Rent\n"
        "    personal_category: Rent\n",
        encoding="utf-8",
    )
    clean_path = tmp_path / "clean-rules.yaml"
    clean_path.write_text("{}\n", encoding="utf-8")

    def check(path):
        if entrypoint == "compute":
            return ledger_cmd.compute_ledger_health(ledger, 2025, rules_path=path)
        if entrypoint == "handle":
            args = build_parser().parse_args(["ledger", "health", "--year", "2025"])
            return args.func(args, ledger, rules_path=path)["data"]
        provider = next(p for p in setup_cmd.get_tax_check_providers() if p.check_id == "ledger_health")
        return provider.fn(conn=ledger, db_path=None, year=2025, probe=False, rules_path=path)

    result = check(split_path)
    assert next(row for row in result["blockers"] if row["id"] == "rules_armed_unconfirmed")["count"] == 1
    assert check(clean_path)["blockers"] == []


@pytest.mark.parametrize("platforms", [
    [{"name": "Stripe"}, "PayPal"],
    [{"platform": " S.t.r.i.p.e "}, {"name": "", "platform": "Pay-Pal"}],
])
def test_processor_names_and_platform_objects_are_normalized(ledger, platforms):
    ledger.execute("""INSERT INTO tax_profile (id,tax_year,fact_key,value_json,status,source)
                    VALUES ('platforms',2025,'business.revenue_platforms',?,'asserted','user')""",
                   (json.dumps(platforms),))
    row = blocked(ledger, "revenue_platform_unaccounted", count=2)
    assert [platform["key"] for platform in row["detail"]["platforms"]] == ["paypal", "stripe"]
    ledger.executemany("""INSERT INTO tax_sources (id,tax_year,kind,institution_name)
                         VALUES (?,2025,'payment_processor',?)""",
                       [("stripe", " STRIPE "), ("paypal", "Pay Pal")])
    ledger.executemany("""INSERT INTO tax_source_evidence (id,source_id,evidence_kind,period,state)
                         VALUES (?,?,'activity_export','2025','reconciled')""",
                       [("stripe-evidence", "stripe"), ("paypal-evidence", "paypal")])
    clean(ledger)


def test_null_use_type_names_transfer_detect_when_unlinked_pair_is_touched(ledger):
    ledger.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('card', 'Card Co', 'credit_card')")
    txn(ledger, "debit", use_type=None, amount_cents=-50000, description="PAYMENT TO CARD CO")
    txn(ledger, "credit", account_id="card", use_type=None, amount_cents=50000, description="PAYMENT THANK YOU")
    _source(ledger, "src", "personal")
    ledger.commit()
    batches = ledger.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0]
    row = blocked(ledger, "null_use_type_active", count=2)
    assert {(p["leg_a_txn_id"], p["leg_b_txn_id"]) for p in row["detail"]["transfer_candidates"]} <= {
        ("debit", "credit"), ("credit", "debit")}
    assert row["detail"]["transfer_candidates"]
    assert "finance_cli txn transfers detect --year 2025" in ledger_cmd.blocker_text(row, 2025)
    assert row["next"].startswith("finance_cli txn set-use-type")
    assert ledger.execute("SELECT COUNT(*) FROM transfer_links").fetchone()[0] == 0
    assert ledger.execute("SELECT COUNT(*) FROM ledger_batches").fetchone()[0] == batches


def test_null_use_type_without_transfer_pair_has_no_transfer_step(ledger):
    txn(ledger, use_type=None)
    row = blocked(ledger, "null_use_type_active")
    assert "transfers_first" not in row["detail"]
