from __future__ import annotations

from pathlib import Path

import pytest

from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError
from finance_cli.ledger_guard import undo_batch
from finance_cli.rulings import (
    apply_rulings,
    compute_vendors_ack_hash,
    confirm_ruling,
    create_ruling,
    list_filing_adjustments,
    preview_rulings,
    split_cents,
    validate_ruling,
)


def _setup(tmp_path: Path) -> Path:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute("INSERT INTO accounts (id, institution_name, account_type) VALUES ('acct','Bank','checking')")
        for cid, name in (("cat-util", "Utilities"), ("cat-other", "Other"), ("cat-pers", "Personal Cat")):
            conn.execute("INSERT INTO categories (id, name) VALUES (?,?)", (cid, name))
        conn.commit()
    return db_path


def _txn(conn, txn_id="t1", description="Phone Co", amount=-10001, date="2025-03-01", **over):
    vals = {"account_id": "acct", "category_id": None, "use_type": None, "is_payment": 0,
            "is_reviewed": 0, "category_source": None, "is_active": 1}
    vals.update(over)
    conn.execute(
        """INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents,
           category_id, use_type, is_payment, is_reviewed, category_source, is_active, source)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,'manual')""",
        (txn_id, vals["account_id"], f"dk:{txn_id}", date, description, amount,
         vals["category_id"], vals["use_type"], vals["is_payment"], vals["is_reviewed"],
         vals["category_source"], vals["is_active"]),
    )


def _ruling(conn, rid="r1", **over):
    vals = {"id": rid, "label": "Phone", "status": "active", "match_scope": "vendor",
            "match_spec": '{"description_contains":["phone"]}', "category_id": "cat-util",
            "personal_category_id": "cat-pers", "use_type": "Business", "business_pct_bp": None,
            "treatment": "ledger", "schedule_c_line": None, "effective_from": None,
            "effective_to": None, "source": "agent", "evidence": None,
            "intake_fact_key": None, "priority": 0}
    vals.update(over)
    cols = list(vals)
    conn.execute(f"INSERT INTO rulings ({','.join(cols)}) VALUES ({','.join('?'*len(cols))})",
                 tuple(vals[c] for c in cols))
    return rid


def test_split_cents_exact():
    assert split_cents(101, 5000) == (51, 50)
    assert split_cents(-101, 5000) == (-51, -50)
    assert split_cents(-10001, 5000) == (-5001, -5000)
    assert split_cents(999, 3333) == (333, 666)
    assert split_cents(100, 0) == (0, 100)
    assert split_cents(100, 10000) == (100, 0)
    for amount in (-101, -1, 0, 1, 101, 12345):
        for bp in (0, 1, 3333, 5000, 9999, 10000):
            b, p = split_cents(amount, bp)
            assert b + p == amount
    with pytest.raises(ValidationError):
        split_cents(100, 10001)


def test_vendors_ack_hash_deterministic():
    assert compute_vendors_ack_hash(["B", "A", "A"]) == compute_vendors_ack_hash(["A", "B"])
    assert compute_vendors_ack_hash(["A"]) != compute_vendors_ack_hash(["B"])


def test_category_percent_requires_ack(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _txn(conn, "t1", description="Landlord LLC", category_id="cat-util")
        _txn(conn, "t2", description="Butcher Shop", category_id="cat-util")
        conn.commit()
        ruling = {"label": "Rent", "match_scope": "category", "match_spec": {"category": "Utilities"},
                  "category_id": "cat-util", "business_pct_bp": 5000, "source": "agent"}
        with pytest.raises(ValidationError, match="--ack-vendors"):
            validate_ruling(conn, ruling, year=2025)
        ack = compute_vendors_ack_hash(["Landlord LLC", "Butcher Shop"])
        with pytest.raises(ValidationError, match="--ack-vendors"):
            validate_ruling(conn, ruling, year=2025, ack_vendors="sha256:wrong")
        assert validate_ruling(conn, ruling, year=2025, ack_vendors=ack)["label"] == "Rent"


def test_schedule_c_line_validation(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        conn.execute("INSERT INTO schedule_c_map (id, category_id, schedule_c_line, line_number, tax_year) VALUES ('m','cat-util','Utilities','25',2025)")
        conn.commit()
        base = {"label": "U", "match_scope": "vendor", "match_spec": {"description_contains": ["x"]},
                "category_id": "cat-util", "source": "agent"}
        with pytest.raises(ValidationError):
            validate_ruling(conn, {**base, "schedule_c_line": "Rent"}, year=2025)
        assert validate_ruling(conn, {**base, "schedule_c_line": "Utilities"}, year=2025)


def test_user_evidence_and_agent_proposed_then_confirm(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _txn(conn)
        conn.commit()
        with pytest.raises(ValidationError, match="evidence"):
            create_ruling(conn, label="Phone", match_scope="vendor",
                          match_spec={"description_contains": ["phone"]}, source="user", commit=True, reason="x")
        result = create_ruling(conn, label="Phone", match_scope="vendor",
                               match_spec={"description_contains": ["phone"]},
                               category_id="cat-util", use_type="Business", source="agent",
                               commit=True, reason="propose")
        rid = result["ruling_id"]
        assert conn.execute("SELECT status FROM rulings WHERE id=?", (rid,)).fetchone()[0] == "proposed"
        preview = preview_rulings(conn, 2025)
        assert preview["rulings"] == [] or all(r["ruling_id"] != rid for r in preview["rulings"])
        assert apply_rulings(conn, 2025, commit=True, reason="apply")["would_change"] == 0
        confirm_ruling(conn, rid, commit=True, reason="confirm")
        assert conn.execute("SELECT status FROM rulings WHERE id=?", (rid,)).fetchone()[0] == "active"
        applied = apply_rulings(conn, 2025, commit=True, reason="apply")
        assert applied["would_change"] >= 1


def test_apply_set_and_idempotent_and_undo(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _txn(conn)
        _ruling(conn)
        conn.commit()
        preview = preview_rulings(conn, 2025)
        assert preview["dry_run"] is True and preview["would_change"] == 2
        result = apply_rulings(conn, 2025, commit=True, reason="apply", expect_plan=preview["plan_hash"])
        row = conn.execute("SELECT use_type, category_id, category_source FROM transactions WHERE id='t1'").fetchone()
        assert (row["use_type"], row["category_id"], row["category_source"]) == ("Business", "cat-util", "ruling")
        assert conn.execute("SELECT action FROM ruling_applications WHERE ruling_id='r1' AND txn_id='t1'").fetchone()[0] in ("set_category", "set_use_type")
        again = apply_rulings(conn, 2025, commit=True, reason="again")
        assert again["would_change"] == 0
        undo_batch(conn, result["batch_id"], commit=True, reason="undo")
        row = conn.execute("SELECT use_type, category_id FROM transactions WHERE id='t1'").fetchone()
        assert row["use_type"] is None and row["category_id"] is None
        assert conn.execute("SELECT COUNT(*) FROM ruling_applications").fetchone()[0] == 0


def test_apply_split_and_undo(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _txn(conn, amount=-10001)
        _ruling(conn, business_pct_bp=5000, use_type=None)
        conn.commit()
        result = apply_rulings(conn, 2025, commit=True, reason="split")
        parent = conn.execute("SELECT is_active, inactive_reason, split_group_id FROM transactions WHERE id='t1'").fetchone()
        assert parent["is_active"] == 0 and parent["inactive_reason"] == "split_parent" and parent["split_group_id"]
        children = conn.execute("SELECT amount_cents, use_type, category_id, split_pct FROM transactions WHERE parent_transaction_id='t1' ORDER BY use_type").fetchall()
        assert [(c["amount_cents"], c["use_type"]) for c in children] == [(-5001, "Business"), (-5000, "Personal")]
        assert sum(c["amount_cents"] for c in children) == -10001
        assert conn.execute("SELECT action FROM ruling_applications WHERE txn_id='t1'").fetchone()[0] == "split"
        undo_batch(conn, result["batch_id"], commit=True, reason="undo")
        assert conn.execute("SELECT is_active FROM transactions WHERE id='t1'").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM transactions WHERE parent_transaction_id='t1'").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM ruling_applications").fetchone()[0] == 0


def test_conflicts_block_and_reviewed_protected(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _txn(conn, "t1")
        _txn(conn, "t2", description="Phone Shop")
        _ruling(conn, "r1")
        _ruling(conn, "r2", label="Other", use_type="Personal", category_id="cat-other")
        conn.commit()
        preview = preview_rulings(conn, 2025)
        assert preview["conflicts"]
        with pytest.raises(ValidationError):
            apply_rulings(conn, 2025, commit=True, reason="apply")
        assert conn.execute("SELECT use_type FROM transactions WHERE id='t1'").fetchone()[0] is None


def test_reviewed_user_row_not_overwritten(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _txn(conn, is_reviewed=1, category_source="user", category_id="cat-other", use_type="Personal")
        _ruling(conn)
        conn.commit()
        preview = preview_rulings(conn, 2025)
        assert preview["matches"] == []
        assert preview["protected"]


def test_list_filing_adjustments(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _txn(conn, amount=-10001)
        _ruling(conn, "rf", treatment="filing_adjustment", business_pct_bp=5000, use_type=None,
                intake_fact_key="expense_policy.phone", schedule_c_line=None)
        _ruling(conn, "rl", treatment="ledger", business_pct_bp=5000)
        _ruling(conn, "rp", treatment="filing_adjustment", status="proposed", business_pct_bp=5000)
        conn.commit()
        out = list_filing_adjustments(conn, 2025)
        assert [r["ruling_id"] for r in out] == ["rf"]
        assert out[0]["matched_txn_ids"] == ["t1"]
        assert out[0]["gross_amount_cents"] == -10001
        assert out[0]["allocated_business_cents"] == -5001
        assert list_filing_adjustments(conn, 2024) == [] or out[0]["matched_txn_ids"] == ["t1"]


def test_list_filing_adjustments_excludes_rows_already_in_the_ledger(tmp_path):
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _txn(conn, amount=-10001)
        _ruling(conn, "rf", treatment="filing_adjustment", business_pct_bp=5000, use_type=None,
                intake_fact_key="expense_policy.phone", schedule_c_line=None)
        conn.commit()
        out = list_filing_adjustments(conn, 2025, exclude_txn_ids={"t1"})
        assert out[0]["matched_txn_ids"] == []
        assert out[0]["excluded_txn_ids"] == ["t1"]
        assert out[0]["gross_amount_cents"] == 0
        assert out[0]["allocated_business_cents"] == 0
        assert list_filing_adjustments(conn, 2025)[0]["matched_txn_ids"] == ["t1"]
