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
    "null_use_type_active", "transfer_unpaired", "transfer_linked_counted",
    "dedup_unresolved", "rules_armed_unconfirmed", "rulings_proposed_pending",
    "ruling_conflicts", "seed_rows", "schedule_c_unmapped", "uncategorized_business",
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


def test_null_use_type_groups_account_type_and_clears(ledger):
    txn(ledger, use_type=None)
    row = blocked(ledger, "null_use_type_active")
    assert row["sample_ids"] == ["t"]
    assert row["detail"]["by_account_type"] == {"checking": 1}
    assert row["next"] == (
        'finance_cli txn set-use-type --from 2025-01-01 --to 2025-12-31 --current NULL '
        '--use-type Personal --reason "classify missing use type"'
    )
    ledger.commit()
    args = build_parser().parse_args(shlex.split(row["next"])[1:])
    preview = args.func(args, ledger)["data"]
    assert preview["would_change"] == 1
    args = build_parser().parse_args(shlex.split(preview["next"])[1:])
    args.func(args, ledger)
    clean(ledger)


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
    row = blocked(ledger, "transfer_unpaired")
    assert row["detail"]["counterpart_not_ingested"] == ["stripe"]
    ledger.execute("""INSERT INTO tax_sources (id,tax_year,kind,institution_name)
                    VALUES ('stripe',2025,'payment_processor','Stripe')""")
    blocked(ledger, "transfer_unpaired")
    ledger.execute("""INSERT INTO tax_source_evidence
                    (id,source_id,evidence_kind,period,state)
                    VALUES ('evidence','stripe','activity_export','2025',?)""", (state,))
    clean(ledger)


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
    blocked(ledger, "transfer_unpaired")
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
    row = blocked(ledger, "transfer_unpaired", count=2)
    assert row["detail"]["counterpart_not_ingested"] == ["paypal", "stripe"]
    ledger.executemany("""INSERT INTO tax_sources (id,tax_year,kind,institution_name)
                         VALUES (?,2025,'payment_processor',?)""",
                       [("stripe", " STRIPE "), ("paypal", "Pay Pal")])
    ledger.executemany("""INSERT INTO tax_source_evidence (id,source_id,evidence_kind,period,state)
                         VALUES (?,?,'activity_export','2025','reconciled')""",
                       [("stripe-evidence", "stripe"), ("paypal-evidence", "paypal")])
    clean(ledger)
