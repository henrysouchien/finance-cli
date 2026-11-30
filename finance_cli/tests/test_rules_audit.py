from __future__ import annotations

import argparse
import json
from types import SimpleNamespace

import pytest

from finance_cli.commands import rules as rules_cmd
from finance_cli.db import connect, initialize_database


@pytest.fixture
def audit_env(tmp_path):
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    path = tmp_path / "rules.yaml"
    path.write_text(
        "keyword_rules:\n"
        "  - keywords: [ACME]\n    category: Audit test\n"
        "  - keywords: [ABSENT]\n    category: Audit test\n"
        "  - keywords: [OTHER]\n    category: Audit test\n"
        "category_overrides:\n"
        "  - categories: [Audit test]\n    force_use_type: Business\n",
        encoding="utf-8",
    )
    with connect(db_path) as conn:
        conn.execute("INSERT INTO categories (id,name,is_system) VALUES ('audit-cat','Audit test',0)")
        for txn_id, description, date, active in [
            ("alpha", "ACME alpha", "2025-01-01", 1),
            ("alpha-repeat", "ACME alpha 123456", "2025-02-01", 1),
            ("beta", "ACME beta", "2025-03-01", 1),
            ("gamma", "ACME gamma", "2025-04-01", 1),
            ("other", "OTHER vendor", "2025-04-01", 1),
            ("old", "OLD vendor", "2024-04-01", 1),
            ("inactive", "ABSENT vendor", "2025-05-01", 0),
        ]:
            conn.execute(
                "INSERT INTO transactions "
                "(id,date,description,amount_cents,source,is_active,category_id,category_source) "
                "VALUES (?,?,?,-1000,'manual',?,'audit-cat','plaid')",
                (txn_id, date, description, active),
            )
        conn.commit()
        yield conn, path


def _audit(conn, path, year=2025):
    return rules_cmd.handle_rules_audit(SimpleNamespace(year=year), conn, path)


def _row(out, kind, rule_id):
    return next(row for row in out["data"]["rules"] if row["kind"] == kind and row["id"] == rule_id)


def _vendor(conn, rule_id, pattern, *, enabled=1, confirmed=1, count=0, last=None, use_type="Any"):
    conn.execute(
        "INSERT INTO vendor_memory "
        "(id,description_pattern,category_id,use_type,is_enabled,is_confirmed,match_count,last_matched) "
        "VALUES (?,?,'audit-cat',?,?,?,?,?)",
        (rule_id, pattern, use_type, enabled, confirmed, count, last),
    )


def test_audit_parser_registers_readonly_command():
    parser = argparse.ArgumentParser()
    parent = argparse.ArgumentParser(add_help=False)
    rules_cmd.register(parser.add_subparsers(), parent)
    args = parser.parse_args(["rules", "audit", "--year", "2025"])
    assert args.func is rules_cmd.handle_rules_audit
    assert args.command_name == "rules.audit"
    assert args.year == 2025


def test_audit_keyword_flags_normalize_vendor_families_and_ignore_inactive(audit_env):
    conn, path = audit_env
    before = conn.total_changes
    out = _audit(conn, path)
    broad = _row(out, "keyword_rule", 0)
    assert broad["would_match_now"] == 4
    assert broad["distinct_vendor_families"] == 3
    assert broad["vendors"] == ["acme alpha", "acme beta", "acme gamma"]
    assert broad["flags"] == ["broad"]
    assert broad["match_count"] == 0
    assert broad["armed"] is True
    assert _row(out, "keyword_rule", 1)["flags"] == ["never_matched"]
    assert _row(out, "keyword_rule", 2)["flags"] == []
    assert out["data"]["active_transaction_count"] == 5
    assert conn.total_changes == before
    assert all(
        {"kind", "id", "pattern", "last_matched", "match_count", "would_match_now",
         "distinct_vendor_families", "vendors", "armed", "flags"} <= row.keys()
        for row in out["data"]["rules"]
    )


def test_broad_threshold_requires_three_families(audit_env):
    conn, path = audit_env
    conn.execute("UPDATE transactions SET is_active=0 WHERE id='gamma'")
    out = _audit(conn, path)
    row = _row(out, "keyword_rule", 0)
    assert row["distinct_vendor_families"] == 2
    assert "broad" not in row["flags"]


def test_audit_includes_armed_unconfirmed_and_disabled_vendor_memory(audit_env):
    conn, path = audit_env
    _vendor(conn, "ai", "acme", confirmed=0)
    _vendor(conn, "disabled-ai", "other", enabled=0, confirmed=0)
    _vendor(conn, "never", "unseen")
    conn.commit()
    before = conn.total_changes
    out = _audit(conn, path)
    ai = _row(out, "vendor_memory", "ai")
    assert ai["would_match_now"] == 4
    assert ai["flags"] == ["broad", "unconfirmed_armed"]
    assert ai["armed"] is True
    disabled = _row(out, "vendor_memory", "disabled-ai")
    assert disabled["armed"] is False
    assert disabled["would_match_now"] == 1
    assert "unconfirmed_armed" in disabled["flags"]
    assert "never_matched" not in disabled["flags"]
    assert _row(out, "vendor_memory", "never")["flags"] == ["never_matched"]
    assert out["summary"]["unconfirmed_armed"] == 2
    assert conn.total_changes == before


def test_vendor_memory_respects_use_type_scope(audit_env):
    conn, path = audit_env
    _vendor(conn, "business", "acme", use_type="Business")
    conn.execute("UPDATE transactions SET use_type='Business' WHERE id='alpha'")
    conn.execute("UPDATE transactions SET use_type='Personal' WHERE id='beta'")
    conn.commit()
    row = _row(_audit(conn, path), "vendor_memory", "business")
    assert row["would_match_now"] == 1
    assert row["vendors"] == ["acme alpha"]


def test_audit_stale_uses_history_and_selected_year(audit_env):
    conn, path = audit_env
    _vendor(conn, "old", "old", count=7, last="2024-04-02 12:00:00")
    conn.commit()
    out = _audit(conn, path)
    row = _row(out, "vendor_memory", "old")
    assert row["match_count"] == 7
    assert row["last_matched"] == "2024-04-02 12:00:00"
    assert row["flags"] == ["stale"]
    assert "stale" not in _row(_audit(conn, path, 2024), "vendor_memory", "old")["flags"]
    all_years = _audit(conn, path, None)
    assert all_years["data"]["year"] is None
    assert _row(all_years, "vendor_memory", "old")["would_match_now"] == 1
    assert "stale" not in _row(all_years, "vendor_memory", "old")["flags"]


def test_override_reports_category_diversity_and_excludes_user_keyword_sources(audit_env):
    conn, path = audit_env
    conn.execute("UPDATE transactions SET category_source='user' WHERE id='other'")
    conn.execute("UPDATE transactions SET category_source='keyword_rule' WHERE id='gamma'")
    conn.commit()
    override = _row(_audit(conn, path), "category_override", 0)
    assert override["armed"] is True
    assert override["would_match_now"] == 3
    assert override["distinct_vendor_families"] == 2
    assert "broad" not in override["flags"]
    conn.execute("UPDATE transactions SET category_source='plaid' WHERE id='gamma'")
    assert "broad" in _row(_audit(conn, path), "category_override", 0)["flags"]


def test_ruling_audit_includes_all_statuses_and_application_history(audit_env):
    conn, path = audit_env
    for rule_id, status, pattern, scope in [
        ("active", "active", {"description_contains": ["ACME"]}, "vendor"),
        ("proposed", "proposed", {"description_contains": ["ACME"]}, "vendor"),
        ("retired", "retired", {"description_contains": ["OLD"]}, "vendor"),
        ("never", "active", {"description_contains": ["MISSING"]}, "vendor"),
        ("ids", "active", {"txn_ids": ["alpha", "beta", "gamma"]}, "txn_ids"),
    ]:
        conn.execute(
            "INSERT INTO rulings (id,label,status,match_scope,match_spec,use_type,source) "
            "VALUES (?,?,?,?,?,'Business','user')",
            (rule_id, rule_id, status, scope, json.dumps(pattern)),
        )
    conn.execute(
        "INSERT INTO ruling_applications (id,ruling_id,txn_id,action,created_at) "
        "VALUES ('application','retired','old','set_use_type','2024-04-02 00:00:00')"
    )
    conn.commit()
    before = conn.total_changes
    out = _audit(conn, path)
    assert _row(out, "ruling", "active")["armed"] is True
    assert _row(out, "ruling", "active")["flags"] == ["broad"]
    proposed = _row(out, "ruling", "proposed")
    assert proposed["armed"] is False
    assert proposed["would_match_now"] == 4
    assert "unconfirmed_armed" not in proposed["flags"]
    retired = _row(out, "ruling", "retired")
    assert retired["armed"] is False
    assert retired["match_count"] == 1
    assert retired["last_matched"] == "2024-04-02 00:00:00"
    assert retired["flags"] == ["stale"]
    assert _row(out, "ruling", "never")["flags"] == ["never_matched"]
    assert _row(out, "ruling", "ids")["distinct_vendor_families"] == 3
    assert "broad" not in _row(out, "ruling", "ids")["flags"]
    assert conn.total_changes == before


def test_ruling_audit_uses_effective_dates_signs_and_transfer_eligibility(audit_env):
    conn, path = audit_env
    conn.execute(
        "INSERT INTO rulings (id,label,status,match_scope,match_spec,use_type,source,effective_from,effective_to) "
        "VALUES ('filtered','filtered','active','vendor',?,'Business','user','2025-02-01','2025-03-31')",
        (json.dumps({"description_contains": ["ACME"], "amount_sign": "debit"}),),
    )
    conn.execute(
        "INSERT INTO transfer_links (id,kind,status,leg_a_txn_id,amount_cents) "
        "VALUES ('linked','own_account','matched','beta',1000)"
    )
    conn.commit()
    assert _row(_audit(conn, path), "ruling", "filtered")["would_match_now"] == 1
    conn.execute("UPDATE transactions SET amount_cents=1000 WHERE id='alpha-repeat'")
    assert _row(_audit(conn, path), "ruling", "filtered")["would_match_now"] == 0


@pytest.mark.parametrize("year", [0, 10000])
def test_audit_rejects_invalid_year(audit_env, year):
    conn, path = audit_env
    with pytest.raises(ValueError, match="year"):
        _audit(conn, path, year)


def test_yaml_history_is_explicitly_inferred_and_can_be_stale(audit_env):
    conn, path = audit_env
    conn.execute(
        "UPDATE transactions SET category_source='keyword_rule' WHERE id='old'"
    )
    path.write_text(
        "keyword_rules:\n  - keywords: [OLD]\n    category: Audit test\n"
        "category_overrides:\n  - categories: [Audit test]\n    force_use_type: Business\n",
        encoding="utf-8",
    )
    conn.commit()
    row = _row(_audit(conn, path), "keyword_rule", 0)
    assert row["match_count"] == 1
    assert row["last_matched"] == "2024-04-01"
    assert row["flags"] == ["stale"]
    assert row["history_basis"] == "active_transaction_provenance_inferred"
    assert "stale" not in _row(_audit(conn, path, 2024), "keyword_rule", 0)["flags"]


@pytest.mark.parametrize("keyword_location", ["keywords", "keyword", "legacy_keyword"])
def test_split_migration_preserves_category_or_keyword_with_per_ruling_impacts(
    audit_env, monkeypatch, keyword_location,
):
    from finance_cli.rulings import _candidate_txns, _ruling_matches_txn

    conn, path = audit_env
    monkeypatch.setenv("FINANCE_CLI_DB", str(path.parent / "finance.db"))
    for category_id, name in [
        ("selector-cat", "Selector category"),
        ("split-business", "Split business"),
        ("split-personal", "Split personal"),
    ]:
        conn.execute(
            "INSERT INTO categories (id,name,is_system) VALUES (?,?,0)", (category_id, name),
        )
    for txn_id, description, category_id, amount, use_type, date, active, payment in [
        ("category-only", "CATEGORY only", "selector-cat", -1000, "Personal", "2025-01-01", 1, 0),
        ("keyword-only", "KEYWORD only", "audit-cat", -2000, "Business", "2025-01-02", 1, 0),
        ("both", "KEYWORD combined", "selector-cat", -3000, "Personal", "2025-01-03", 1, 0),
        ("old-keyword", "KEYWORD old", "selector-cat", -9000, "Personal", "2024-01-01", 1, 0),
        ("inactive-keyword", "KEYWORD inactive", "selector-cat", -9000, "Personal", "2025-01-01", 0, 0),
        ("payment-keyword", "KEYWORD payment", "selector-cat", -9000, "Personal", "2025-01-01", 1, 1),
    ]:
        conn.execute(
            "INSERT INTO transactions "
            "(id,date,description,category_id,amount_cents,use_type,source,is_active,is_payment) "
            "VALUES (?,?,?,?,?,?,'manual',?,?)",
            (txn_id, date, description, category_id, amount, use_type, active, payment),
        )
    legacy_rule = {
        "match": {"category": "Selector category"},
        "business_pct": 50,
        "business_category": "Split business",
        "personal_category": "Split personal",
    }
    if keyword_location == "legacy_keyword":
        legacy_rule["keyword"] = "KEYWORD"
    else:
        legacy_rule["match"][keyword_location] = (
            ["KEYWORD"] if keyword_location == "keywords" else "KEYWORD"
        )
    path.write_text(json.dumps({"split_rules": [legacy_rule], "keyword_rules": []}), encoding="utf-8")
    conn.commit()
    before_yaml = path.read_bytes()
    before_changes = conn.total_changes
    preview = rules_cmd.handle_migrate_splits(SimpleNamespace(year=2025), conn, path)["data"]
    assert conn.total_changes == before_changes
    assert path.read_bytes() == before_yaml
    assert preview["split_rule_count"] == 1
    assert preview["would_change"] == 2
    proposals = {item["ruling"]["match_scope"]: item for item in preview["rules"]}
    assert set(proposals) == {"category", "vendor"}
    assert proposals["category"]["ruling"]["match_spec"] == {"category": "selector-cat"}
    assert proposals["vendor"]["ruling"]["match_spec"] == {"description_contains": ["KEYWORD"]}
    expected = {
        "category": ({"category-only", "both"}, -4000, -2000),
        "vendor": ({"keyword-only", "both"}, -5000, -500),
    }
    matched_union = set()
    for scope, (txn_ids, sum_cents, business_delta) in expected.items():
        proposal = proposals[scope]
        ruling = proposal["ruling"]
        assert ruling["status"] == "proposed"
        assert ruling["source"] == "migrated_yaml"
        matched_ids = {
            txn["id"] for txn in _candidate_txns(conn, 2025)
            if _ruling_matches_txn(ruling, txn, conn)
        }
        assert matched_ids == txn_ids
        matched_union.update(matched_ids)
        for key, value in {
            "matched_rows": 2, "distinct_vendors": 2,
            "sum_cents": sum_cents, "business_delta_cents": business_delta,
        }.items():
            assert proposal[key] == value
            assert ruling["evidence"][key] == value
        assert ruling["evidence"]["raw_rule"] == legacy_rule
    assert matched_union == {"category-only", "keyword-only", "both"}
    committed = rules_cmd.handle_migrate_splits(
        SimpleNamespace(
            year=2025, commit=True, reason="Preserve legacy OR selectors",
            expect_plan=preview["plan_hash"],
        ),
        conn,
        path,
    )["data"]
    assert committed["plan_hash"] == preview["plan_hash"]
    assert committed["would_change"] == 2
    assert {row["status"] for row in conn.execute(
        "SELECT status FROM rulings WHERE source='migrated_yaml'"
    ).fetchall()} == {"proposed"}
    assert conn.execute(
        "SELECT COUNT(*) FROM rulings WHERE source='migrated_yaml'"
    ).fetchone()[0] == 2
    assert "split_rules" not in path.read_text(encoding="utf-8")
