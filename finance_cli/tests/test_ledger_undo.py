from __future__ import annotations

import json
from argparse import Namespace
from pathlib import Path

import pytest
from finance_cli.commands import ledger_cmd
from finance_cli.db import connect, initialize_database
from finance_cli import tax_profile
from finance_cli.ledger_guard import LedgerDriftError, LedgerPlan, commit_plan, prune_old_batch_payloads, record_batch, resolve_backup, undo_batch


def _setup(tmp_path: Path) -> Path:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    return db_path


def _insert_account(conn, account_id: str = "acct1") -> None:
    conn.execute(
        "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending) VALUES (?, 'Bank', 'Card', 'credit_card', '1234')",
        (account_id,),
    )


def _insert_txn(conn, txn_id: str, *, amount: int = -1000, is_active: int = 1, parent: str | None = None, split_group: str | None = None) -> None:
    conn.execute(
        """
        INSERT INTO transactions (id, account_id, dedupe_key, date, description, amount_cents, source, is_active, parent_transaction_id, split_group_id)
        VALUES (?, 'acct1', ?, '2026-01-15', ?, ?, 'manual', ?, ?, ?)
        """,
        (txn_id, f"dedupe:{txn_id}", f"Txn {txn_id}", amount, is_active, parent, split_group),
    )


def _commit_update(db_path: Path, txn_id: str = "txn1") -> str:
    with connect(db_path) as conn:
        _insert_account(conn)
        _insert_txn(conn, txn_id)
        conn.commit()
        plan = LedgerPlan(
            op="test.update",
            selector={"id": txn_id},
            reason="update desc",
            rows=[("transactions", txn_id, {"description": f"Txn {txn_id}"}, {"description": "Changed"})],
        )
        result = commit_plan(conn, plan, reuse_backup_minutes=0)
        return str(result["batch_id"])


def test_undo_preview_no_db_change(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    batch_id = _commit_update(db_path)
    with connect(db_path) as conn:
        result = undo_batch(conn, batch_id, commit=False)
        assert result["dry_run"] is True
        assert result["batch_id"] is None
        assert result["target_batch_id"] == batch_id
        row = conn.execute("SELECT description FROM transactions WHERE id='txn1'").fetchone()
        assert row["description"] == "Changed"
        batch = conn.execute("SELECT status FROM ledger_batches WHERE id=?", (batch_id,)).fetchone()
        assert batch["status"] == "committed"


def test_undo_commit_restores_old_values(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    batch_id = _commit_update(db_path)
    with connect(db_path) as conn:
        result = undo_batch(conn, batch_id, commit=True, reuse_backup_minutes=0)
        assert result["dry_run"] is False
        assert result["batch_id"]
        assert result["backup_path"]
        row = conn.execute("SELECT description FROM transactions WHERE id='txn1'").fetchone()
        assert row["description"] == "Txn txn1"
        batch = conn.execute("SELECT status, undone_by FROM ledger_batches WHERE id=?", (batch_id,)).fetchone()
        assert batch["status"] == "undone"
        assert batch["undone_by"] == result["batch_id"]


def test_undo_refuses_on_drift(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    batch_id = _commit_update(db_path)
    with connect(db_path) as conn:
        conn.execute("UPDATE transactions SET description='Drifted' WHERE id='txn1'")
        conn.commit()
        with pytest.raises(ValueError, match="drift"):
            undo_batch(conn, batch_id, commit=True)
        row = conn.execute("SELECT description FROM transactions WHERE id='txn1'").fetchone()
        assert row["description"] == "Drifted"


def test_undo_unknown_and_already_undone(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    batch_id = _commit_update(db_path)
    with connect(db_path) as conn:
        with pytest.raises(ValueError, match="Unknown ledger batch"):
            undo_batch(conn, "batch_nope")
        undo_batch(conn, batch_id, commit=True, reuse_backup_minutes=0)
        with pytest.raises(ValueError, match="already undone"):
            undo_batch(conn, batch_id, commit=True)


def _make_split_batch(db_path: Path) -> str:
    with connect(db_path) as conn:
        _insert_account(conn)
        _insert_txn(conn, "parent1", amount=-10000, is_active=1)
        conn.commit()
        plan = LedgerPlan(
            op="test.split",
            selector={"id": "parent1"},
            reason="split parent",
            rows=[
                ("transactions", "parent1", {"is_active": 1, "split_group_id": None}, {"is_active": 0, "split_group_id": "grp1"}),
                ("transactions", "child1", None, {"account_id": "acct1", "dedupe_key": "dedupe:child1", "date": "2026-01-15", "description": "Child 1", "amount_cents": -6000, "source": "manual", "is_active": 1, "parent_transaction_id": "parent1", "split_group_id": "grp1"}),
                ("transactions", "child2", None, {"account_id": "acct1", "dedupe_key": "dedupe:child2", "date": "2026-01-15", "description": "Child 2", "amount_cents": -4000, "source": "manual", "is_active": 1, "parent_transaction_id": "parent1", "split_group_id": "grp1"}),
            ],
        )
        result = commit_plan(conn, plan, reuse_backup_minutes=0)
        return str(result["batch_id"])


def test_split_family_undo_deletes_children_and_reactivates_parent(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    batch_id = _make_split_batch(db_path)
    with connect(db_path) as conn:
        result = undo_batch(conn, batch_id, commit=True, reuse_backup_minutes=0)
        assert result["dry_run"] is False
        parent = conn.execute("SELECT is_active, split_group_id FROM transactions WHERE id='parent1'").fetchone()
        assert int(parent["is_active"]) == 1
        assert parent["split_group_id"] is None
        count = conn.execute("SELECT COUNT(*) AS c FROM transactions WHERE id IN ('child1','child2')").fetchone()["c"]
        assert int(count) == 0


def test_split_family_undo_refuses_if_child_modified(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    batch_id = _make_split_batch(db_path)
    with connect(db_path) as conn:
        conn.execute("UPDATE transactions SET notes = 'user note' WHERE id = 'child1'")
        conn.commit()
        with pytest.raises(ValueError, match="drift"):
            undo_batch(conn, batch_id, commit=True)
        # children still present, with the user's edit intact
        row = conn.execute("SELECT notes FROM transactions WHERE id='child1'").fetchone()
        assert row["notes"] == "user note"
        count = conn.execute("SELECT COUNT(*) AS c FROM transactions WHERE id IN ('child1','child2')").fetchone()["c"]
        assert int(count) == 2


def test_undo_refuses_when_batch_payloads_pruned(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    batch_id = _commit_update(db_path)
    with connect(db_path) as conn:
        conn.execute("UPDATE ledger_batches SET created_at = datetime('now', '-401 days') WHERE id = ?", (batch_id,))
        conn.commit()
        pruned = prune_old_batch_payloads(conn, retention_days=400)
        assert pruned == 1
        with pytest.raises(ValueError, match="payloads were pruned"):
            undo_batch(conn, batch_id, commit=True)
        batch = conn.execute("SELECT status FROM ledger_batches WHERE id = ?", (batch_id,)).fetchone()
        assert batch["status"] == "committed"
        row = conn.execute("SELECT description FROM transactions WHERE id='txn1'").fetchone()
        assert row["description"] == "Changed"


def test_undo_commit_reason_rules(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    batch_id = _commit_update(db_path)
    with connect(db_path) as conn:
        # MCP commits require a caller-supplied reason
        with pytest.raises(ValueError, match="reason is required"):
            undo_batch(conn, batch_id, commit=True, surface="mcp", reuse_backup_minutes=0)
        # An explicit empty reason is rejected on any surface
        with pytest.raises(ValueError, match="reason is required"):
            undo_batch(conn, batch_id, commit=True, reason="", reuse_backup_minutes=0)
        # CLI commits may omit --reason (defaults to "undo <batch_id>")
        result = undo_batch(conn, batch_id, commit=True, reuse_backup_minutes=0)
        assert result["dry_run"] is False
        undo_row = conn.execute("SELECT reason FROM ledger_batches WHERE id = ?", (result["batch_id"],)).fetchone()
        assert undo_row["reason"] == f"undo {batch_id}"


def test_cli_batches_show_apply_undo(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    plan_path = tmp_path / "plan.json"
    with connect(db_path) as conn:
        conn.execute("INSERT INTO settings (key, value) VALUES ('k1', 'old')")
        conn.commit()
        plan_path.write_text(json.dumps({
            "op": "test.cli",
            "selector": {"key": "k1"},
            "reason": "cli test",
            "rows": [["settings", "k1", {"value": "old"}, {"value": "new"}]],
        }), encoding="utf-8")
        preview = ledger_cmd.handle_apply(Namespace(from_file=str(plan_path), reason=None, expect_plan=None, expect_rows=None, reuse_backup_minutes=0, commit=False), conn)
        assert preview["data"]["dry_run"] is True
        assert preview["data"]["plan_hash"]
        committed = ledger_cmd.handle_apply(Namespace(from_file=str(plan_path), reason="cli test", expect_plan=preview["data"]["plan_hash"], expect_rows=1, reuse_backup_minutes=0, commit=True), conn)
        batch_id = committed["data"]["batch_id"]
        assert batch_id
        assert committed["data"]["backup_path"]
        assert conn.execute("SELECT value FROM settings WHERE key='k1'").fetchone()["value"] == "new"

        batches = ledger_cmd.handle_batches(Namespace(op=None, since=None, status=None, limit=50), conn)
        assert batches["data"]["count"] >= 1
        shown = ledger_cmd.handle_show(Namespace(batch_id=batch_id, id_opt=None), conn)
        assert shown["data"]["batch"]["id"] == batch_id
        assert len(shown["data"]["rows"]) == 1

        undo_preview = ledger_cmd.handle_undo(Namespace(batch_id=batch_id, id_opt=None, commit=False, reason=None, reuse_backup_minutes=0), conn)
        assert undo_preview["data"]["dry_run"] is True
        assert conn.execute("SELECT value FROM settings WHERE key='k1'").fetchone()["value"] == "new"
        undo_commit = ledger_cmd.handle_undo(Namespace(batch_id=batch_id, id_opt=None, commit=True, reason=None, reuse_backup_minutes=0), conn)
        assert undo_commit["data"]["dry_run"] is False
        assert conn.execute("SELECT value FROM settings WHERE key='k1'").fetchone()["value"] == "old"


def _recorded_tax_supersede(db_path: Path) -> tuple[dict, str, list[dict]]:
    with connect(db_path) as conn:
        original = tax_profile.set_fact(conn, 2025, "identity.filing_status", "single")
        backup_path = resolve_backup(conn, reuse_backup_minutes=0)
        applied: list[dict] = []
        try:
            if not conn.in_transaction:
                conn.execute("BEGIN")
            tax_profile.set_fact(conn, 2025, "identity.filing_status", "mfj", commit=False, applied_rows=applied)
            plan = LedgerPlan(
                op="tax.profile.set",
                selector={"tax_year": 2025, "fact_key": "identity.filing_status"},
                reason="recorded supersede",
                rows=[{"table": "tax_profile", "pk": "2025:identity.filing_status", "old": {"value": "single", "status": "asserted"}, "new": {"value": "mfj", "status": "asserted"}}],
            )
            batch_id = record_batch(conn, plan, applied, backup_path=backup_path)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return original, batch_id, applied


def test_record_batch_tax_profile_supersede_undoes_cleanly(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    original, batch_id, applied = _recorded_tax_supersede(db_path)
    assert len(applied) == 2
    new_id = applied[1]["pk"]
    with connect(db_path) as conn:
        live = tax_profile.get_fact(conn, 2025, "identity.filing_status")
        assert live is not None and live["value"] == "mfj" and live["id"] == new_id
        result = undo_batch(conn, batch_id, commit=True, reason="undo recorded supersede", reuse_backup_minutes=0)
        assert result["dry_run"] is False
        restored = tax_profile.get_fact(conn, 2025, "identity.filing_status")
        assert restored is not None
        assert restored["id"] == original["id"]
        assert restored["value"] == "single"
        assert restored["supersedes_id"] is None
        gone = conn.execute("SELECT COUNT(*) AS c FROM tax_profile WHERE id = ?", (new_id,)).fetchone()["c"]
        assert int(gone) == 0


def test_record_batch_tax_profile_undo_refuses_after_later_supersede(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    _original, batch_id, _applied = _recorded_tax_supersede(db_path)
    with connect(db_path) as conn:
        tax_profile.set_fact(conn, 2025, "identity.filing_status", "hoh")
        with pytest.raises(LedgerDriftError):
            undo_batch(conn, batch_id, commit=True, reason="undo recorded supersede", reuse_backup_minutes=0)
        live = tax_profile.get_fact(conn, 2025, "identity.filing_status")
        assert live is not None and live["value"] == "hoh"


def test_record_batch_tax_profile_double_undo_ignores_timestamp_drift(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        original = tax_profile.set_fact(conn, 2025, "identity.filing_status", "single")
        clock = ["2025-01-01 00:00:00"]
        conn.create_function("datetime", -1, lambda *args: clock[0])
        batch_ids = []
        inserted_ids = []
        for timestamp, value in [
            ("2025-01-01 00:00:00", "mfj"),
            ("2025-01-01 00:00:02", "hoh"),
        ]:
            clock[0] = timestamp
            backup_path = resolve_backup(conn, reuse_backup_minutes=0)
            applied: list[dict] = []
            fact = tax_profile.set_fact(
                conn, 2025, "identity.filing_status", value, commit=False, applied_rows=applied
            )
            plan = LedgerPlan(
                op="tax.profile.set",
                selector={"tax_year": 2025, "fact_key": "identity.filing_status"},
                reason="record successive tax fact",
                rows=applied,
            )
            batch_id = record_batch(conn, plan, applied, backup_path=backup_path)
            conn.commit()
            batch_ids.append(batch_id)
            inserted_ids.append(fact["id"])
            inserted = next(row for row in applied if row["old"] is None)
            assert inserted["new"]["updated_at"] == timestamp
            stored = conn.execute(
                "SELECT new_json FROM ledger_batch_rows WHERE batch_id = ? AND old_json IS NULL",
                (batch_id,),
            ).fetchone()
            assert {"created_at", "updated_at"}.isdisjoint(json.loads(stored["new_json"]))

        clock[0] = "2025-01-01 00:00:04"
        second_undo = undo_batch(
            conn, batch_ids[1], commit=True, reason="undo second fact", reuse_backup_minutes=0
        )
        assert second_undo["dry_run"] is False
        restored_first = tax_profile.get_fact(conn, 2025, "identity.filing_status")
        assert restored_first is not None and restored_first["value"] == "mfj"
        assert conn.execute(
            "SELECT updated_at FROM tax_profile WHERE id = ?", (inserted_ids[0],)
        ).fetchone()["updated_at"] == clock[0]

        first_undo = undo_batch(
            conn, batch_ids[0], commit=True, reason="undo first fact", reuse_backup_minutes=0
        )
        assert first_undo["dry_run"] is False
        restored_original = tax_profile.get_fact(conn, 2025, "identity.filing_status")
        assert restored_original is not None
        assert restored_original["id"] == original["id"]
        assert restored_original["value"] == "single"
        assert restored_original["supersedes_id"] is None
        assert conn.execute(
            "SELECT COUNT(*) AS c FROM tax_profile WHERE id IN (?, ?)", inserted_ids
        ).fetchone()["c"] == 0


def test_undo_drift_names_the_later_batch_to_undo_first(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    first = _commit_update(db_path)
    with connect(db_path) as conn:
        later = commit_plan(conn, LedgerPlan(
            op="test.rename", selector={"id": "txn1"}, reason="rename again",
            rows=[("transactions", "txn1", {"description": "Changed"}, {"description": "Renamed"})],
        ), reuse_backup_minutes=0)["batch_id"]
        with pytest.raises(LedgerDriftError) as exc:
            undo_batch(conn, first, commit=False)
        message = str(exc.value)
        assert f"later batch(es) changed its rows: {later} (test.rename," in message
        assert "reason: 'rename again'" in message
        assert f"finance_cli ledger undo {later} --commit --reason '" in message
        assert exc.value.drifted_rows == [{"table_name": "transactions", "row_pk": "txn1", "fields": ["description"]}]
        undo_batch(conn, later, commit=True, reason="undo later")
        assert undo_batch(conn, first, commit=True, reason="undo first")["batch_id"]
