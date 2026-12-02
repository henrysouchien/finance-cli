from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from finance_cli.__main__ import main
from finance_cli.commands import biz_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError
from finance_cli.rulings import (
    apply_rulings,
    confirm_ruling,
    compute_vendors_ack_hash,
    create_ruling,
    explain_ruling_for_txn,
    export_rulings,
    import_rulings,
    list_filing_adjustments,
    list_rulings,
    propose_rulings_from_intake,
    retire_ruling,
)
from finance_cli.tax_profile import set_fact


def _run_cli(args: list[str], capsys) -> dict:
    code = main(args)
    assert code == 0, capsys.readouterr()
    return json.loads(capsys.readouterr().out)


def _setup(tmp_path: Path) -> Path:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct','Bank','checking')")
        for cid, name in (("cat-util", "Utilities"), ("cat-pers", "Personal Cat"), ("cat-other", "Other")):
            conn.execute("INSERT INTO categories (id, name) VALUES (?,?)", (cid, name))
        conn.execute(
            "INSERT INTO schedule_c_map (id, category_id, schedule_c_line, line_number, tax_year, deduction_pct) "
            "VALUES ('m-util','cat-util','Utilities','25',2025,1.0)"
        )
        conn.execute(
            """INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents,
               category_id, use_type, is_payment, is_reviewed, category_source, is_active, source)
               VALUES ('t1','acct','dk:t1','2025-03-01','Phone Co',-10001,NULL,NULL,0,0,NULL,1,'manual')"""
        )
        conn.commit()
    return db_path


def _snapshot(db_path: Path) -> dict:
    with connect(db_path) as conn:
        return biz_cmd._schedule_c_snapshot(
            conn, start=date(2025, 1, 1), end=date(2025, 12, 31), tax_year=2025, config={}
        )


def test_apply_50pct_split_reports_half_in_schedule_c(tmp_path, monkeypatch, capsys):
    db_path = _setup(tmp_path)
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))

    added = _run_cli(
        [
            "rulings", "add", "--label", "Phone", "--description-contains", "phone",
            "--business-pct", "50", "--business-category", "Utilities",
            "--personal-category", "Personal Cat", "--source", "user",
            "--evidence", '{"quote":"phone is mixed, 50%","origin":"chat","captured_at":"2026-10-16"}',
            "--effective-from", "2025-01-01", "--commit", "--reason", "user statement",
        ],
        capsys,
    )
    assert added["status"] == "success"
    assert added["command"] == "rulings.add"
    assert added["data"]["status"] == "active"
    assert added["data"]["ruling"]["business_pct_bp"] == 5000

    preview = _run_cli(["rulings", "preview", "--year", "2025"], capsys)
    applied = _run_cli(
        [
            "rulings", "apply", "--year", "2025", "--commit",
            "--expect-plan", preview["data"]["plan_hash"], "--reason", "apply rulings",
        ],
        capsys,
    )
    assert applied["command"] == "rulings.apply"
    assert applied["data"]["dry_run"] is False

    snapshot = _snapshot(db_path)
    util_lines = [li for li in snapshot["line_items"] if li["line_number"] == "25"]
    assert util_lines, snapshot
    # Parent was -10001; the Business (Schedule C) child is exactly the 50% share.
    assert util_lines[0]["actual_cents"] == 5001
    assert util_lines[0]["deductible_cents"] == 5001

    # Idempotent re-apply changes 0 rows.
    again = _run_cli(
        ["rulings", "apply", "--year", "2025", "--commit", "--reason", "apply again"], capsys
    )
    assert again["data"]["would_change"] == 0


def test_preview_cli_lists_each_transaction_it_would_change(tmp_path, monkeypatch, capsys):
    db_path = _setup(tmp_path)
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    with connect(db_path) as conn:
        _insert_ruling(conn, "r-phone")
        conn.commit()

    assert main(["rulings", "preview", "--year", "2025", "--format", "cli"]) == 0
    out = capsys.readouterr().out

    assert "would change 1 transaction(s)" in out
    row = next(line for line in out.splitlines() if line.strip().startswith("t1 "))
    assert "2025-03-01" in row and "Phone Co" in row and "-100.01" in row
    assert "category none, use none -> category Utilities, use Business" in row
    assert "(rule: Phone)" in row


def _insert_ruling(conn, rid, **over):
    vals = {"id": rid, "label": "Phone", "status": "active", "match_scope": "vendor",
            "match_spec": '{"description_contains":["phone"]}', "category_id": "cat-util",
            "personal_category_id": "cat-pers", "use_type": "Business", "business_pct_bp": None,
            "treatment": "ledger", "schedule_c_line": None, "effective_from": "2025-01-01",
            "effective_to": None, "source": "agent", "evidence": None,
            "intake_fact_key": None, "priority": 0}
    vals.update(over)
    cols = list(vals)
    conn.execute(f"INSERT INTO rulings ({','.join(cols)}) VALUES ({','.join('?' * len(cols))})",
                 tuple(vals[c] for c in cols))


def test_equal_precedence_conflicts_block_commit(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _insert_ruling(conn, "r1")
        _insert_ruling(conn, "r2", label="Other", use_type="Personal", category_id="cat-other")
        conn.commit()
        preview = apply_rulings(conn, 2025, commit=False, reason="preview")
        assert preview["conflicts"]
        with pytest.raises(ValidationError):
            apply_rulings(conn, 2025, commit=True, reason="apply")
        assert conn.execute("SELECT use_type FROM transactions WHERE id='t1'").fetchone()[0] is None


def test_agent_ruling_cannot_be_created_active(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        with pytest.raises(ValidationError, match="cannot be created with status='active'"):
            create_ruling(
                conn, label="Phone", match_scope="vendor",
                match_spec={"description_contains": ["phone"]},
                category_id="cat-util", source="agent", status="active",
                commit=True, reason="bypass attempt",
            )
        with pytest.raises(ValidationError, match="cannot be created with status='active'"):
            create_ruling(
                conn, label="Phone", match_scope="vendor",
                match_spec={"description_contains": ["phone"]},
                category_id="cat-util", source="migrated_yaml", status="active",
                commit=True, reason="bypass attempt",
            )
        assert conn.execute("SELECT COUNT(*) FROM rulings").fetchone()[0] == 0


def test_confirm_preview_plan_hash_survives_to_commit(tmp_path, monkeypatch):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        created = create_ruling(
            conn, label="Phone", match_scope="vendor",
            match_spec={"description_contains": ["phone"]},
            category_id="cat-util", use_type="Business", source="agent",
            commit=True, reason="propose",
        )
        rid = created["ruling_id"]
        # Simulate wall-clock time passing between preview and commit: the
        # plan must not embed a volatile timestamp, so hashes stay equal.
        import finance_cli.rulings as rulings_mod

        real_now = rulings_mod._now
        monkeypatch.setattr(rulings_mod, "_now", lambda: "2025-01-01 00:00:00")
        prev = confirm_ruling(conn, rid, commit=False)
        monkeypatch.setattr(rulings_mod, "_now", lambda: "2030-06-06 06:06:06")
        prev2 = confirm_ruling(conn, rid, commit=False)
        monkeypatch.setattr(rulings_mod, "_now", real_now)
        assert prev["plan_hash"] == prev2["plan_hash"]
        done = confirm_ruling(conn, rid, commit=True, expect_plan=prev["plan_hash"], reason="confirm")
        assert done["dry_run"] is False
        row = conn.execute("SELECT status, confirmed_at FROM rulings WHERE id=?", (rid,)).fetchone()
        assert row["status"] == "active"
        assert row["confirmed_at"] is not None


def test_filing_adjustments_single_winner_and_year_filter(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        conn.execute(
            """INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents,
               category_id, use_type, is_payment, is_reviewed, category_source, is_active, source)
               VALUES ('t2','acct','dk:t2','2025-04-01','Landlord LLC',-20000,'cat-util',NULL,0,0,NULL,1,'manual')"""
        )
        # Vendor scope (rank wins) at 50% vs category scope at 100%: only vendor allocates.
        _insert_ruling(
            conn, "rf-vendor", label="Rent vendor", treatment="filing_adjustment",
            match_spec='{"description_contains":["landlord"]}', business_pct_bp=5000, use_type=None,
            category_id="cat-util",
        )
        _insert_ruling(
            conn, "rf-cat", label="Rent category", treatment="filing_adjustment",
            match_scope="category", match_spec='{"category":"Utilities"}',
            business_pct_bp=10000, use_type=None, category_id="cat-util",
        )
        conn.commit()
        out = list_filing_adjustments(conn, 2025)
        by_id = {r["ruling_id"]: r for r in out}
        assert by_id["rf-vendor"]["matched_txn_ids"] == ["t2"]
        assert by_id["rf-vendor"]["allocated_business_cents"] == -10000
        assert by_id["rf-cat"]["matched_txn_ids"] == []
        assert by_id["rf-cat"]["allocated_business_cents"] == 0
        assert sum(r["allocated_business_cents"] for r in out) == -10000
        # Strict year filter: both rulings are effective from 2025, so 2024 excludes them.
        assert list_filing_adjustments(conn, 2024) == []


def test_filing_adjustments_equal_precedence_conflict_allocates_nothing(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        conn.execute(
            """INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents,
               category_id, use_type, is_payment, is_reviewed, category_source, is_active, source)
               VALUES ('t2','acct','dk:t2','2025-04-01','Landlord LLC',-20000,'cat-util',NULL,0,0,NULL,1,'manual')"""
        )
        _insert_ruling(
            conn, "rf1", label="Rent A", treatment="filing_adjustment",
            match_spec='{"description_contains":["landlord"]}', business_pct_bp=5000, use_type=None,
        )
        _insert_ruling(
            conn, "rf2", label="Rent B", treatment="filing_adjustment",
            match_spec='{"description_contains":["landlord"]}', business_pct_bp=8000, use_type=None,
            category_id="cat-other",
        )
        conn.commit()
        out = list_filing_adjustments(conn, 2025)
        assert sum(r["allocated_business_cents"] for r in out) == 0
        assert all(r["matched_txn_ids"] == [] for r in out)
        flagged = [r for r in out if r["conflicts"]]
        assert flagged and flagged[0]["conflict_txn_ids"] == ["t2"]


def _category_policy():
    return {
        "match_kind": "category", "match_spec": "Utilities",
        "business_pct_bp": 5000, "category": "Utilities",
        "personal_category": "Personal Cat", "rationale": "mixed utility use",
    }


def _category_vendors(conn):
    conn.execute("UPDATE transactions SET category_id='cat-util' WHERE id='t1'")
    for tid, description, category, active in (
        ("t2", "Phone Co", "cat-util", 1),
        ("t3", "Internet Co", "cat-util", 1),
        ("t4", "Unrelated Co", "cat-other", 1),
        ("t5", "Inactive Co", "cat-util", 0),
    ):
        conn.execute(
            """INSERT INTO transactions
               (id, account_id, dedupe_key, date, description, amount_cents, category_id, is_active, source)
               VALUES (?, 'acct', ?, '2025-03-02', ?, -2000, ?, ?, 'manual')""",
            (tid, f"dk:{tid}", description, category, active),
        )
    conn.commit()
    return ["Internet Co", "Phone Co"]


def test_category_percent_intake_proposal_automatically_acknowledges_matched_vendors(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        vendors = _category_vendors(conn)
        set_fact(conn, 2025, "expense_policy.utilities", _category_policy())
        preview = propose_rulings_from_intake(conn, 2025)
        assert preview["count"] == 1
        assert conn.execute("SELECT COUNT(*) FROM rulings").fetchone()[0] == 0
        proposed = preview["proposed"][0]
        assert proposed["match_scope"] == "category"
        assert proposed["business_pct_bp"] == 5000
        assert proposed["status"] == "proposed"
        committed = propose_rulings_from_intake(
            conn, 2025, commit=True, reason="intake policy", expect_plan=preview["plan_hash"],
        )
        rid = committed["proposed"][0]["id"]
        assert conn.execute("SELECT status FROM rulings WHERE id=?", (rid,)).fetchone()[0] == "proposed"
        confirm_ruling(conn, rid, commit=True, reason="approve mixed utilities")
        evaluated = apply_rulings(conn, 2025)
        summary = next(r for r in evaluated["rulings"] if r["ruling_id"] == rid)
        assert summary["distinct_vendors"] == vendors
        assert summary["ack_vendors"] == compute_vendors_ack_hash(vendors)


def test_category_percent_export_import_round_trip_and_manual_ack_requirement(tmp_path):
    source_dir = tmp_path / "source"
    source_dir.mkdir()
    source_db = _setup(source_dir)
    with connect(source_db) as conn:
        vendors = _category_vendors(conn)
        data = {
            "label": "Mixed utilities", "match_scope": "category",
            "match_spec": {"category": "Utilities"}, "business_pct_bp": 5000,
            "category_id": "cat-util", "personal_category_id": "cat-pers",
            "source": "user", "effective_from": "2025-01-01",
            "evidence": {"quote": "utilities are half business", "origin": "chat", "captured_at": "2026-10-22"},
        }
        with pytest.raises(ValidationError, match="requires --ack-vendors"):
            create_ruling(conn, data)
        with pytest.raises(ValidationError, match="requires --ack-vendors"):
            create_ruling(conn, data, ack_vendors=compute_vendors_ack_hash(["Unrelated Co"]))
        created = create_ruling(
            conn, data, ack_vendors=compute_vendors_ack_hash(vendors), commit=True, reason="user policy",
        )
        payload = export_rulings(conn, year=2025)

    destination_dir = tmp_path / "destination"
    destination_dir.mkdir()
    destination_db = _setup(destination_dir)
    with connect(destination_db) as conn:
        _category_vendors(conn)
        preview = import_rulings(conn, payload)
        assert preview["count"] == 1
        assert conn.execute("SELECT COUNT(*) FROM rulings").fetchone()[0] == 0
        imported = import_rulings(
            conn, payload, commit=True, reason="restore exported policy", expect_plan=preview["plan_hash"],
        )
        assert imported["imported_ids"] == [created["ruling_id"]]
        restored = list_rulings(conn)[0]
        for key in ("label", "match_scope", "match_spec", "business_pct_bp", "category_id",
                    "personal_category_id", "source", "status", "evidence"):
            assert restored[key] == payload["rulings"][0][key]
        assert restored["status"] == "active"
        assert import_rulings(conn, payload)["count"] == 0


def test_retired_intake_policy_is_not_reproposed_or_blocking_new_facts(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        set_fact(conn, 2025, "expense_policy.phone", {
            "description_contains": ["Phone"], "business_pct_bp": 5000,
            "category": "Utilities", "rationale": "mixed phone",
        })
        created = propose_rulings_from_intake(conn, 2025, commit=True, reason="intake policy")
        retired_id = created["proposed"][0]["id"]
        retire_ruling(conn, retired_id, commit=True, reason="reject policy")
        empty = propose_rulings_from_intake(conn, 2025)
        assert empty["count"] == 0
        assert empty["would_change"] == 0
        propose_rulings_from_intake(
            conn, 2025, commit=True, reason="no duplicate proposal", expect_plan=empty["plan_hash"],
        )
        set_fact(conn, 2025, "expense_policy.software", {
            "description_contains": ["Software"], "business_pct_bp": 10000,
            "category": "Utilities", "rationale": "business software",
        })
        preview = propose_rulings_from_intake(conn, 2025)
        assert [r["intake_fact_key"] for r in preview["proposed"]] == ["expense_policy.software"]
        propose_rulings_from_intake(
            conn, 2025, commit=True, reason="new policy", expect_plan=preview["plan_hash"],
        )
        assert conn.execute("SELECT status FROM rulings WHERE id=?", (retired_id,)).fetchone()[0] == "retired"
        assert conn.execute("SELECT COUNT(*) FROM rulings").fetchone()[0] == 2


@pytest.mark.parametrize("retired", [False, True])
def test_idless_import_skips_existing_deterministic_id(tmp_path, retired):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        data = {
            "label": "Phone", "match_scope": "vendor",
            "match_spec": '{"description_contains":["Phone"]}',
            "business_pct_bp": "5000", "category_id": "cat-util",
            "effective_from": "2025-01-01",
        }
        created = create_ruling(conn, data, commit=True, reason="initial proposal")
        rid = created["ruling_id"]
        if retired:
            retire_ruling(conn, rid, commit=True, reason="reject policy")
        preview = import_rulings(conn, [data])
        assert preview["count"] == 0
        assert preview["would_change"] == 0
        assert preview["skipped"] == [{"ruling_id": rid, "reason": "already_exists"}]
        committed = import_rulings(
            conn, [data], commit=True, reason="skip existing", expect_plan=preview["plan_hash"],
        )
        assert committed["skipped"] == preview["skipped"]
        assert conn.execute("SELECT COUNT(*) FROM rulings").fetchone()[0] == 1


def test_explain_evaluates_treatments_independently_and_preserves_ledger_conflicts(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _insert_ruling(conn, "ledger-low", priority=-1, use_type="Personal", category_id="cat-other")
        _insert_ruling(conn, "ledger-win")
        _insert_ruling(
            conn, "filing-win", treatment="filing_adjustment", business_pct_bp=2500, use_type=None,
        )
        conn.commit()
        explained = explain_ruling_for_txn(conn, "t1")
        assert explained["winning_ruling_id"] == "ledger-win"
        assert explained["winner"]["is_winner"] is True
        assert explained["conflicts"] == []
        assert explained["treatments"]["ledger"]["winning_ruling_id"] == "ledger-win"
        assert explained["treatments"]["filing_adjustment"]["winning_ruling_id"] == "filing-win"
        assert explained["treatments"]["filing_adjustment"]["conflicts"] == []
        assert {m["ruling_id"] for m in explained["matches"] if m["is_winner"]} == {"ledger-win", "filing-win"}
        assert {m["ruling_id"] for m in apply_rulings(conn, 2025)["matches"]} == {"ledger-win"}
        assert next(r for r in list_filing_adjustments(conn, 2025) if r["ruling_id"] == "filing-win")["matched_txn_ids"] == ["t1"]

        _insert_ruling(conn, "ledger-tie", use_type="Personal", category_id="cat-other")
        conn.commit()
        explained = explain_ruling_for_txn(conn, "t1")
        assert explained["winning_ruling_id"] is None
        assert explained["winner"] is None
        assert explained["reason"] == explained["treatments"]["ledger"]["reason"]
        assert explained["reason"] == "equal-precedence active rulings conflict; no ruling wins"
        assert {rid for c in explained["conflicts"] for rid in c["ruling_ids"]} == {"ledger-win", "ledger-tie"}
        assert not any(m["is_winner"] for m in explained["treatments"]["ledger"]["matches"])
        assert apply_rulings(conn, 2025)["matches"] == []
        assert explained["treatments"]["filing_adjustment"]["winning_ruling_id"] == "filing-win"
        assert explained["treatments"]["filing_adjustment"]["conflicts"] == []


@pytest.mark.parametrize("exclusion", ["payment", "inactive", "split_child", "matched_transfer", "reviewed_user"])
def test_explain_uses_apply_transaction_eligibility(tmp_path, exclusion):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _insert_ruling(conn, "ledger")
        _insert_ruling(conn, "filing", treatment="filing_adjustment", business_pct_bp=5000, use_type=None)
        if exclusion == "payment":
            conn.execute("UPDATE transactions SET is_payment=1 WHERE id='t1'")
        elif exclusion == "inactive":
            conn.execute("UPDATE transactions SET is_active=0 WHERE id='t1'")
        elif exclusion == "reviewed_user":
            conn.execute("UPDATE transactions SET is_reviewed=1, category_source='user' WHERE id='t1'")
        else:
            conn.execute(
                """INSERT INTO transactions
                   (id, account_id, dedupe_key, date, description, amount_cents, is_active, source)
                   VALUES ('other', 'acct', 'dk:other', '2025-03-01', 'Other transaction', 10001, 1, 'manual')"""
            )
            if exclusion == "split_child":
                conn.execute("UPDATE transactions SET parent_transaction_id='other' WHERE id='t1'")
            else:
                conn.execute(
                    """INSERT INTO transfer_links
                       (id, kind, status, leg_a_txn_id, leg_b_txn_id, amount_cents)
                       VALUES ('link', 'own_account', 'matched', 't1', 'other', 10001)"""
                )
        conn.commit()
        explained = explain_ruling_for_txn(conn, "t1")
        assert explained["eligible"] is (exclusion == "reviewed_user")
        assert explained["winning_ruling_id"] is None
        assert explained["matches"]
        assert all(not m["is_winner"] and not m["eligible"] for m in explained["matches"])
        assert all(t["winning_ruling_id"] is None and t["conflicts"] == [] for t in explained["treatments"].values())
        assert apply_rulings(conn, 2025)["matches"] == []
        assert all(not r["matched_txn_ids"] for r in list_filing_adjustments(conn, 2025))


@pytest.mark.parametrize("extra_evidence", [{}, {"intake_fact_key": "expense_policy.phone"}])
def test_stale_intake_does_not_compare_manual_statement_capture_time(tmp_path, extra_evidence):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        policy = {
            "description_contains": ["Phone"], "business_pct_bp": 5000,
            "category": "Utilities", "rationale": "mixed phone",
        }
        set_fact(conn, 2025, "expense_policy.phone", policy, answered_at="2025-01-01 00:00:00")
        create_ruling(
            conn, label="Manual phone policy", match_scope="vendor",
            match_spec={"description_contains": ["Phone"]}, category_id="cat-util",
            business_pct_bp=5000, source="user", intake_fact_key="expense_policy.phone",
            effective_from="2025-01-01",
            evidence={"quote": "phone is half business", "origin": "chat", "captured_at": "2026-10-22",
                      **extra_evidence},
            commit=True, reason="manual policy",
        )
        assert list_rulings(conn, year=2025, stale_vs_intake=True) == []
        set_fact(conn, 2025, "expense_policy.phone", {**policy, "business_pct_bp": 2500})
        # With no recorded fact snapshot there is no comparable value or time.
        assert list_rulings(conn, year=2025, stale_vs_intake=True) == []


@pytest.mark.parametrize("snapshot_kind", ["intake_fact", "fact_value", "fact_captured_at"])
def test_stale_intake_compares_explicit_snapshots(tmp_path, snapshot_kind):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        policy = {
            "description_contains": ["Phone"], "business_pct_bp": 5000,
            "category": "Utilities", "rationale": "mixed phone",
        }
        captured_at = "2025-01-01 00:00:00"
        set_fact(conn, 2025, "expense_policy.phone", policy, answered_at=captured_at)
        evidence = {"quote": "phone is half business", "origin": "chat", "captured_at": "2026-10-22"}
        if snapshot_kind == "intake_fact":
            evidence["intake_fact"] = {"value": policy, "captured_at": captured_at}
        elif snapshot_kind == "fact_value":
            evidence.update(fact_value=policy, captured_at=captured_at)
        else:
            evidence["fact_captured_at"] = captured_at
        created = create_ruling(
            conn, label="Recorded phone policy", match_scope="vendor",
            match_spec={"description_contains": ["Phone"]}, category_id="cat-util",
            business_pct_bp=5000, source="user", intake_fact_key="expense_policy.phone",
            effective_from="2025-01-01", evidence=evidence,
            commit=True, reason="recorded policy",
        )
        assert list_rulings(conn, year=2025, stale_vs_intake=True) == []
        set_fact(
            conn, 2025, "expense_policy.phone", {**policy, "business_pct_bp": 2500},
            answered_at="2025-02-01 00:00:00",
        )
        stale = list_rulings(conn, year=2025, stale_vs_intake=True)
        assert [r["ruling_id"] for r in stale] == [created["ruling_id"]]
        assert stale[0]["stale_reason"] == "fact_changed"
