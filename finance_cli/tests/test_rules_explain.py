from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from types import SimpleNamespace

import pytest

from finance_cli.categorizer import match_transaction
from finance_cli.commands import rules as rules_cmd
from finance_cli.db import connect, initialize_database


TIERS = [
    "payment_keyword", "exclusion", "vendor_memory_exact", "vendor_memory_prefix",
    "pfc", "keyword", "mapping", "category_override", "rulings", "transfer_links",
]


@pytest.fixture
def explain_env(tmp_path):
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    rules_path = tmp_path / "rules.yaml"
    rules_path.write_text("{}\n", encoding="utf-8")
    with connect(db_path) as conn:
        conn.execute("INSERT INTO categories (id,name,is_system) VALUES ('explain-cat','Explain test',0)")
        conn.execute(
            "INSERT INTO transactions (id,date,description,amount_cents,source,is_active) "
            "VALUES ('txn','2025-06-01','ACME MARKET',-1000,'manual',1)"
        )
        conn.commit()
        yield conn, rules_path


def _parser():
    parser = argparse.ArgumentParser()
    parent = argparse.ArgumentParser(add_help=False)
    rules_cmd.register(parser.add_subparsers(), parent)
    return parser


@pytest.mark.parametrize("argv", [["rules", "explain", "--txn", "txn"], ["rules", "explain", "txn"]])
def test_explain_parser_accepts_option_and_positional(argv):
    args = _parser().parse_args(argv)
    assert args.func is rules_cmd.handle_rules_explain
    assert args.command_name == "rules.explain"


def test_explain_returns_every_waterfall_tier_without_writes(explain_env):
    conn, path = explain_env
    before = conn.total_changes
    out = rules_cmd.handle_rules_explain(SimpleNamespace(txn="txn"), conn, path)
    assert conn.total_changes == before
    data = out["data"]
    assert data["txn_id"] == "txn"
    assert [entry["tier"] for entry in data["waterfall"]] == TIERS
    for entry in data["waterfall"]:
        assert isinstance(entry["matched"], bool)
        assert isinstance(entry["why"], str) and entry["why"]
        assert "would_set" in entry
        assert isinstance(entry["candidates"], list)
        assert entry["tier"] in out["cli_report"]


def test_explain_includes_losing_exact_vendor_memory_and_use_type_tiebreak(explain_env):
    conn, path = explain_env
    conn.execute("UPDATE transactions SET use_type='Business' WHERE id='txn'")
    for rule_id, use_type, priority in [("general", "Any", 100), ("specific", "Business", 1)]:
        conn.execute(
            "INSERT INTO vendor_memory (id,description_pattern,category_id,use_type,priority,confidence,match_count) "
            "VALUES (?,'acme market','explain-cat',?,?,0.9,4)",
            (rule_id, use_type, priority),
        )
    conn.commit()
    before = conn.total_changes
    out = rules_cmd.handle_rules_explain(SimpleNamespace(txn_id="txn"), conn, path)
    exact = next(entry for entry in out["data"]["waterfall"] if entry["tier"] == "vendor_memory_exact")
    candidates = {candidate["id"]: candidate for candidate in exact["candidates"]}
    assert set(candidates) == {"general", "specific"}
    assert candidates["specific"]["selected"] is True
    assert candidates["general"]["selected"] is False
    assert candidates["general"]["why"]
    for candidate in candidates.values():
        assert {"priority", "confidence", "match_count", "is_confirmed"} <= candidate.keys()
    assert "general" in out["cli_report"]
    assert "specific" in out["cli_report"]
    assert conn.total_changes == before


def test_explain_prefix_losers_and_unconfirmed_confidence(explain_env):
    conn, path = explain_env
    conn.execute("UPDATE transactions SET description='ACME MARKET PURCHASE' WHERE id='txn'")
    for rule_id, pattern, priority, confirmed in [
        ("short", "acme", 100, 1), ("long", "acme market", 0, 0),
    ]:
        conn.execute(
            "INSERT INTO vendor_memory (id,description_pattern,category_id,use_type,priority,is_confirmed) "
            "VALUES (?,?,'explain-cat','Any',?,?)",
            (rule_id, pattern, priority, confirmed),
        )
    conn.commit()
    data = rules_cmd.handle_rules_explain(SimpleNamespace(txn="txn"), conn, path)["data"]
    prefix = next(entry for entry in data["waterfall"] if entry["tier"] == "vendor_memory_prefix")
    candidates = {candidate["id"]: candidate for candidate in prefix["candidates"]}
    assert candidates["long"]["selected"] is True
    assert candidates["short"]["selected"] is False
    assert candidates["short"]["why"]
    assert data["winner"] == "vendor_memory_prefix"
    assert data["result"]["category_confidence"] <= 0.7


@pytest.mark.parametrize(
    "description,patterns,case_sensitive,expected_candidates,expected_rule,expected_winner",
    [
        ("ACMEX STORE", ["acme", "acm_x"], False, ["memory-0", "memory-1"], None, "keyword"),
        ("ACMEX STORE", ["acme", "acme%"], False, ["memory-0", "memory-1"], None, "keyword"),
        ("ACMEX STORE", ["acme", "ACMEX"], False, ["memory-0", "memory-1"], None, "keyword"),
        ("ACMEX STORE", ["acme", "ACMEX"], True, ["memory-0"], "memory-0", "vendor_memory_prefix"),
        ("ACMEX STORE", ["acmex", "acm_x"], False, ["memory-0", "memory-1"], "memory-0", "vendor_memory_prefix"),
        ("ACMEX STORE", ["acme", "acme%not"], False, ["memory-0"], "memory-0", "vendor_memory_prefix"),
        ("ÆCME STORE", ["æcm", "ÆCME"], False, ["memory-0"], "memory-0", "vendor_memory_prefix"),
    ],
)
def test_explain_prefix_sql_candidates_and_winner_match_actual_waterfall(
    explain_env, description, patterns, case_sensitive,
    expected_candidates, expected_rule, expected_winner,
):
    conn, path = explain_env
    path.write_text(
        "keyword_rules:\n  - keywords: [STORE]\n    category: Explain test\n",
        encoding="utf-8",
    )
    conn.execute(f"PRAGMA case_sensitive_like={int(case_sensitive)}")
    conn.execute("UPDATE transactions SET description=? WHERE id='txn'", (description,))
    conn.execute(
        "INSERT INTO categories (id,name,is_system) VALUES ('memory-cat','Memory test',0)"
    )
    for index, pattern in enumerate(patterns):
        conn.execute(
            "INSERT INTO vendor_memory "
            "(id,description_pattern,category_id,use_type,priority) "
            "VALUES (?,?,'memory-cat','Any',?)",
            (f"memory-{index}", pattern, index * 100),
        )
    conn.commit()
    before = conn.total_changes
    actual = match_transaction(conn, description, rules_path=path)
    data = rules_cmd.handle_rules_explain(SimpleNamespace(txn="txn"), conn, path)["data"]
    prefix = next(entry for entry in data["waterfall"] if entry["tier"] == "vendor_memory_prefix")

    assert actual is not None
    assert actual.category_source == ("auto_prefix" if expected_rule else "keyword_rule")
    assert actual.matched_rule_id == expected_rule
    assert actual.category_id == ("memory-cat" if expected_rule else "explain-cat")
    assert data["result"] == asdict(actual)
    assert data["winner"] == expected_winner
    assert [candidate["id"] for candidate in prefix["candidates"]] == expected_candidates
    assert [candidate["id"] for candidate in prefix["candidates"] if candidate["selected"]] == (
        [expected_rule] if expected_rule else []
    )
    if expected_rule is None:
        assert prefix["would_set"] is None
    else:
        assert prefix["would_set"]["category_rule_id"] == expected_rule
        assert prefix["would_set"]["category_id"] == actual.category_id
    assert conn.total_changes == before


def test_explain_shows_active_and_proposed_rulings(explain_env):
    conn, path = explain_env
    for rule_id, status in [("active-rule", "active"), ("proposed-rule", "proposed")]:
        conn.execute(
            "INSERT INTO rulings (id,label,status,match_scope,match_spec,use_type,source) "
            "VALUES (?,?,?,'vendor','{\"description_contains\":[\"ACME\"]}','Business','user')",
            (rule_id, rule_id, status),
        )
    conn.commit()
    before = conn.total_changes
    data = rules_cmd.handle_rules_explain(SimpleNamespace(txn="txn"), conn, path)["data"]
    ruling = next(entry for entry in data["waterfall"] if entry["tier"] == "rulings")
    assert ruling["matched"] is True
    candidates = {candidate["ruling_id"]: candidate for candidate in ruling["candidates"]}
    assert set(candidates) == {"active-rule", "proposed-rule"}
    assert candidates["active-rule"]["status"] == "active"
    assert candidates["active-rule"]["eligible"] is True
    assert candidates["active-rule"]["is_winner"] is True
    assert candidates["proposed-rule"]["status"] == "proposed"
    assert candidates["proposed-rule"]["eligible"] is False
    assert candidates["proposed-rule"]["is_winner"] is False
    assert conn.total_changes == before


def test_explain_matched_transfer_protects_transaction(explain_env):
    conn, path = explain_env
    conn.execute(
        "INSERT INTO transfer_links (id,kind,status,leg_a_txn_id,amount_cents) "
        "VALUES ('linked-payment','own_account','matched','txn',1000)"
    )
    conn.commit()
    before = conn.total_changes
    data = rules_cmd.handle_rules_explain(SimpleNamespace(txn="txn"), conn, path)["data"]
    transfer = next(entry for entry in data["waterfall"] if entry["tier"] == "transfer_links")
    assert transfer["matched"] is True
    assert len(transfer["candidates"]) == 1
    candidate = transfer["candidates"][0]
    assert candidate["id"] == "linked-payment"
    assert candidate["status"] == "matched"
    assert candidate["leg_a_txn_id"] == "txn"
    assert candidate["amount_cents"] == 1000
    assert transfer["would_set"] == {"is_payment": True}
    assert data["winner"] == "transfer_links"
    assert data["protected"] is True
    assert data["protection_reasons"] == ["transfer_link"]
    assert conn.total_changes == before


def test_explain_payment_winner_still_shows_shadowed_keyword_and_memory(explain_env):
    conn, path = explain_env
    path.write_text(
        "payment_keywords: [ACME]\n"
        "keyword_rules:\n  - keywords: [ACME MARKET]\n    category: Explain test\n",
        encoding="utf-8",
    )
    conn.execute(
        "INSERT INTO categories (id,name,is_system) VALUES ('explain-payments','Payments & Transfers',1)"
    )
    conn.execute(
        "INSERT INTO vendor_memory (id,description_pattern,category_id,use_type) "
        "VALUES ('shadowed','acme market','explain-cat','Any')"
    )
    conn.commit()
    data = rules_cmd.handle_rules_explain(SimpleNamespace(txn="txn"), conn, path)["data"]
    entries = {entry["tier"]: entry for entry in data["waterfall"]}
    assert data["winner"] == "payment_keyword"
    assert entries["keyword"]["matched"] is True
    assert entries["vendor_memory_exact"]["matched"] is True
    assert entries["keyword"]["would_set"]["category_id"] == "explain-cat"
    assert entries["vendor_memory_exact"]["candidates"][0]["id"] == "shadowed"


def test_explain_reviewed_user_edit_remains_protected(explain_env):
    conn, path = explain_env
    conn.execute(
        "UPDATE transactions SET is_reviewed=1,category_source='user',category_id='explain-cat' WHERE id='txn'"
    )
    conn.commit()
    before = conn.total_changes
    data = rules_cmd.handle_rules_explain(SimpleNamespace(txn="txn"), conn, path)["data"]
    assert data["protected"] is True
    assert data["winner"] == "user_edit"
    assert "reviewed_user_edit" in data["protection_reasons"]
    assert conn.total_changes == before


@pytest.mark.parametrize("args", [SimpleNamespace(), SimpleNamespace(txn="txn", txn_id="other")])
def test_explain_rejects_missing_or_conflicting_ids(explain_env, args):
    conn, path = explain_env
    with pytest.raises(ValueError):
        rules_cmd.handle_rules_explain(args, conn, path)


def test_explain_rejects_unknown_transaction(explain_env):
    conn, path = explain_env
    with pytest.raises(ValueError, match="(?i)(transaction|txn)"):
        rules_cmd.handle_rules_explain(SimpleNamespace(txn="missing"), conn, path)


@pytest.mark.parametrize(
    "exact,priority,confidence,match_count,expected",
    [
        (False, 2, 0.1, 0, "b"),
        (False, 1, 0.95, 0, "b"),
        (False, 1, 0.9, 5, "b"),
        (False, 1, 0.9, 4, None),
        (True, 1, 0.9, 4, "a"),
    ],
)
def test_explain_vendor_tie_breaks_and_unresolved_prefixes(
    explain_env, exact, priority, confidence, match_count, expected,
):
    conn, path = explain_env
    # Legacy/imported data can contain duplicate candidates even though the
    # current persistent schema prevents them. A temporary shadow table lets
    # the real evaluator exercise ties without weakening the production DB.
    conn.execute("CREATE TEMP TABLE vendor_memory AS SELECT * FROM main.vendor_memory WHERE 0")
    pattern = "acme market" if exact else "acme"
    for rule_id, rank, score, count in [
        ("a", 1, 0.9, 4), ("b", priority, confidence, match_count),
    ]:
        conn.execute(
            "INSERT INTO vendor_memory "
            "(id,description_pattern,category_id,use_type,priority,confidence,match_count,is_enabled,is_confirmed) "
            "VALUES (?,?,'explain-cat','Any',?,?,?,1,1)",
            (rule_id, pattern, rank, score, count),
        )
    data = rules_cmd.handle_rules_explain(SimpleNamespace(txn="txn"), conn, path)["data"]
    tier = "vendor_memory_exact" if exact else "vendor_memory_prefix"
    entry = next(entry for entry in data["waterfall"] if entry["tier"] == tier)
    candidates = {candidate["id"]: candidate for candidate in entry["candidates"]}
    assert set(candidates) == {"a", "b"}
    assert [candidate["id"] for candidate in candidates.values() if candidate["selected"]] == (
        [expected] if expected else []
    )
    assert all(candidate["why"] for candidate in candidates.values())
    if expected is None:
        assert data["result"]["category_source"] == "ambiguous"
        assert all("tie" in candidate["why"] for candidate in candidates.values())
    else:
        assert "tie" in candidates["a" if expected == "b" else "b"]["why"]


def test_explain_ambiguous_prefix_labels_only_equal_top_candidates_as_ties(explain_env):
    conn, path = explain_env
    conn.execute("CREATE TEMP TABLE vendor_memory AS SELECT * FROM main.vendor_memory WHERE 0")
    for rule_id, priority in [("top-a", 5), ("top-b", 5), ("lower", 1)]:
        conn.execute(
            "INSERT INTO vendor_memory "
            "(id,description_pattern,category_id,use_type,priority,confidence,match_count,is_enabled,is_confirmed) "
            "VALUES (?,'acme','explain-cat','Any',?,0.9,4,1,1)",
            (rule_id, priority),
        )
    before = conn.total_changes
    data = rules_cmd.handle_rules_explain(SimpleNamespace(txn="txn"), conn, path)["data"]
    prefix = next(entry for entry in data["waterfall"] if entry["tier"] == "vendor_memory_prefix")
    candidates = {candidate["id"]: candidate for candidate in prefix["candidates"]}
    assert all(not candidate["selected"] for candidate in candidates.values())
    for rule_id in ("top-a", "top-b"):
        assert "unresolved" in candidates[rule_id]["why"].lower()
        assert "tie" in candidates[rule_id]["why"].lower()
    assert "unresolved" not in candidates["lower"]["why"].lower()
    assert "loses" in candidates["lower"]["why"].lower()
    assert data["result"]["category_source"] == "ambiguous"
    assert conn.total_changes == before


@pytest.mark.parametrize("primary,is_payment,exclude", [
    ("UNMAPPED_CATEGORY", 0, False),
    ("TRANSFER_OUT", 1, True),
])
def test_explain_nonactionable_raw_pfc_is_not_a_match(explain_env, primary, is_payment, exclude):
    conn, path = explain_env
    path.write_text("payment_exclusions: [ACME]\n" if exclude else "{}\n", encoding="utf-8")
    conn.execute(
        "UPDATE transactions SET raw_plaid_json=?,is_payment=? WHERE id='txn'",
        (json.dumps({"personal_finance_category": {"primary": primary}}), is_payment),
    )
    conn.commit()
    before = conn.total_changes
    data = rules_cmd.handle_rules_explain(SimpleNamespace(txn="txn"), conn, path)["data"]
    entries = {entry["tier"]: entry for entry in data["waterfall"]}
    assert entries["pfc"]["matched"] is False
    assert entries["pfc"]["would_set"] is None
    if exclude:
        assert entries["exclusion"]["matched"] is True
    assert conn.total_changes == before


def test_explain_filing_adjustment_only_ruling_reports_its_winning_treatment(explain_env):
    conn, path = explain_env
    conn.execute(
        "INSERT INTO rulings (id,label,status,match_scope,match_spec,use_type,treatment,source) "
        "VALUES ('filing-only','Filing only','active','vendor',"
        "'{\"description_contains\":[\"ACME\"]}','Business','filing_adjustment','user')"
    )
    conn.commit()
    before = conn.total_changes
    data = rules_cmd.handle_rules_explain(SimpleNamespace(txn="txn"), conn, path)["data"]
    entry = next(entry for entry in data["waterfall"] if entry["tier"] == "rulings")
    candidate = next(item for item in entry["candidates"] if item.get("ruling_id") == "filing-only")
    assert candidate["is_winner"] is True
    assert candidate["treatment"] == "filing_adjustment"
    assert entry["matched"] is True
    assert entry["would_set"]["use_type"] == "Business"
    assert entry["would_set"]["treatment"] == "filing_adjustment"
    assert "filing_adjustment" in entry["why"]
    assert "filing-only" in entry["why"]
    assert data["winner"] == "rulings"
    assert conn.total_changes == before


def test_explain_payment_keyword_prevents_matching_ruling_from_taking_over(explain_env):
    conn, path = explain_env
    path.write_text("payment_keywords: [ACME]\n", encoding="utf-8")
    conn.execute(
        "INSERT INTO categories (id,name,is_system) VALUES ('ruling-payments','Payments & Transfers',1)"
    )
    conn.execute(
        "INSERT INTO rulings (id,label,status,match_scope,match_spec,use_type,source) "
        "VALUES ('payment-shadowed-ruling','Payment shadowed ruling','active','vendor',"
        "'{\"description_contains\":[\"ACME\"]}','Business','user')"
    )
    conn.execute("UPDATE transactions SET is_payment=0 WHERE id='txn'")
    conn.commit()
    before = conn.total_changes
    data = rules_cmd.handle_rules_explain(SimpleNamespace(txn="txn"), conn, path)["data"]
    entry = next(entry for entry in data["waterfall"] if entry["tier"] == "rulings")
    assert any(item.get("ruling_id") == "payment-shadowed-ruling" for item in entry["candidates"])
    assert entry["would_set"] is None
    assert data["result"]["is_payment"] is True
    assert data["winner"] == "payment_keyword"
    assert conn.total_changes == before


def test_explain_existing_institution_category_can_trigger_override_without_auto_match(explain_env):
    conn, path = explain_env
    path.write_text(
        "category_overrides:\n"
        "  - categories: [Explain test]\n    force_use_type: Business\n",
        encoding="utf-8",
    )
    conn.execute(
        "UPDATE transactions SET category_id='explain-cat',category_source='institution',use_type=NULL WHERE id='txn'"
    )
    conn.commit()
    before = conn.total_changes
    data = rules_cmd.handle_rules_explain(SimpleNamespace(txn="txn"), conn, path)["data"]
    assert data["result"] is None
    entry = next(entry for entry in data["waterfall"] if entry["tier"] == "category_override")
    assert entry["matched"] is True
    assert entry["candidates"][0]["category"] == "Explain test"
    assert entry["candidates"][0]["use_type"] == "Business"
    assert entry["would_set"] == {"use_type": "Business"}
    assert conn.total_changes == before
