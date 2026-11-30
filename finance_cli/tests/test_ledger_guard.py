from __future__ import annotations

from pathlib import Path

import pytest
from finance_cli import db as db_module
from finance_cli.db import connect, initialize_database
from finance_cli.ledger_guard import (
    MAX_BATCH_ROWS,
    LedgerPlan,
    LedgerRowChange,
    commit_plan,
    preview_plan,
    prune_old_batch_payloads,
)


def _setup(tmp_path: Path) -> Path:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    return db_path


def _seed_setting(conn, key: str, value: str) -> None:
    conn.execute("INSERT INTO settings (key, value) VALUES (?, ?)", (key, value))
    conn.commit()


def _get_setting(conn, key: str):
    row = conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else None


def test_plan_hash_deterministic_regardless_of_dict_key_order(tmp_path: Path) -> None:
    _setup(tmp_path)
    p1 = LedgerPlan(op="x", selector={}, reason="r", rows=[LedgerRowChange("settings", "k", {"a": 1, "b": 2}, {"b": 3, "a": 4})])
    p2 = LedgerPlan(op="x", selector={}, reason="r", rows=[("settings", "k", {"b": 2, "a": 1}, {"a": 4, "b": 3})])
    assert p1.hash == p2.hash
    assert p1.plan_hash == p1.hash
    assert p1.hash.startswith("sha256:")


def test_preview_enforces_row_cap(tmp_path: Path) -> None:
    _setup(tmp_path)
    rows = [LedgerRowChange("settings", f"k{i}", None, {"key": f"k{i}", "value": "v"}) for i in range(MAX_BATCH_ROWS + 1)]
    plan = LedgerPlan(op="bulk", selector={}, reason="r", rows=rows)
    with pytest.raises(ValueError, match="5,000"):
        preview_plan(plan)
    with pytest.raises(ValueError, match="--from/--to"):
        preview_plan(plan)


def test_commit_enforces_row_cap(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    rows = [LedgerRowChange("settings", f"k{i}", None, {"key": f"k{i}", "value": "v"}) for i in range(MAX_BATCH_ROWS + 1)]
    plan = LedgerPlan(op="bulk", selector={}, reason="r", rows=rows)
    with connect(db_path) as conn:
        with pytest.raises(ValueError, match="5,000"):
            commit_plan(conn, plan)


def test_commit_requires_reason(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    plan = LedgerPlan(op="x", selector={}, reason="  ", rows=[])
    with connect(db_path) as conn:
        with pytest.raises(ValueError, match="reason is required"):
            commit_plan(conn, plan)


def test_expect_plan_mismatch(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _seed_setting(conn, "k1", "old")
        plan = LedgerPlan(op="x", selector={}, reason="r", rows=[("settings", "k1", {"value": "old"}, {"value": "new"})])
        with pytest.raises(ValueError, match="Nothing was saved"):
            commit_plan(conn, plan, expect_plan="sha256:deadbeef")


def test_expect_rows_mismatch(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _seed_setting(conn, "k1", "old")
        plan = LedgerPlan(op="x", selector={}, reason="r", rows=[("settings", "k1", {"value": "old"}, {"value": "new"})])
        with pytest.raises(ValueError, match="expected 2 rows"):
            commit_plan(conn, plan, expect_rows=2)


def test_rowcount_mismatch_rolls_back_entire_transaction(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _seed_setting(conn, "k1", "old1")
        _seed_setting(conn, "k2", "old2")
        # second row old is stale
        plan = LedgerPlan(
            op="x",
            selector={},
            reason="r",
            rows=[
                ("settings", "k1", {"value": "old1"}, {"value": "new1"}),
                ("settings", "k2", {"value": "STALE"}, {"value": "new2"}),
            ],
        )
        with pytest.raises(ValueError, match="Nothing was saved"):
            commit_plan(conn, plan)
        assert _get_setting(conn, "k1") == "old1"
        assert _get_setting(conn, "k2") == "old2"
        count = conn.execute("SELECT COUNT(*) AS c FROM ledger_batches").fetchone()["c"]
        assert int(count) == 0


def test_backup_path_returned_and_reuse_window(tmp_path: Path, monkeypatch) -> None:
    db_path = _setup(tmp_path)
    calls: list[int] = []
    fake_backup = tmp_path / "backup.db"
    fake_backup.write_bytes(b"backup")

    def fake_backup_database(*, conn=None, db_path=None, destination=None):
        calls.append(1)
        return fake_backup

    monkeypatch.setattr(db_module, "backup_database", fake_backup_database)
    with connect(db_path) as conn:
        _seed_setting(conn, "k1", "old")
        plan1 = LedgerPlan(op="x", selector={}, reason="r1", rows=[("settings", "k1", {"value": "old"}, {"value": "new"})])
        result1 = commit_plan(conn, plan1)
        assert result1["backup_path"] == str(fake_backup)
        assert result1["batch_id"]
        assert result1["dry_run"] is False
        assert len(calls) == 1
        # second commit within reuse window reuses backup
        plan2 = LedgerPlan(op="x", selector={}, reason="r2", rows=[("settings", "k1", {"value": "new"}, {"value": "new2"})])
        result2 = commit_plan(conn, plan2)
        assert result2["backup_path"] == str(fake_backup)
        assert len(calls) == 1
        # reuse disabled forces new backup
        plan3 = LedgerPlan(op="x", selector={}, reason="r3", rows=[("settings", "k1", {"value": "new2"}, {"value": "new3"})])
        commit_plan(conn, plan3, reuse_backup_minutes=0)
        assert len(calls) == 2





def test_prune_old_batch_payloads_keeps_headers(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _seed_setting(conn, "k1", "old")
        plan = LedgerPlan(op="x", selector={}, reason="r", rows=[("settings", "k1", {"value": "old"}, {"value": "new"})])
        result = commit_plan(conn, plan, reuse_backup_minutes=0)
        batch_id = result["batch_id"]
        conn.execute("UPDATE ledger_batches SET created_at = datetime('now', '-401 days') WHERE id = ?", (batch_id,))
        conn.commit()
        pruned = prune_old_batch_payloads(conn, retention_days=400)
        assert pruned == 1
        header = conn.execute("SELECT id FROM ledger_batches WHERE id = ?", (batch_id,)).fetchone()
        assert header is not None
        rows = conn.execute("SELECT COUNT(*) AS c FROM ledger_batch_rows WHERE batch_id = ?", (batch_id,)).fetchone()["c"]
        assert int(rows) == 0


def test_preview_plan_envelope_shape(tmp_path: Path) -> None:
    _setup(tmp_path)
    plan = LedgerPlan(op="x", selector={}, reason="r", rows=[("settings", "k1", {"value": "a"}, {"value": "b"})])
    env = preview_plan(plan)
    assert env["dry_run"] is True
    assert env["would_change"] == 1
    assert env["plan_hash"] == plan.hash
    assert env["batch_id"] is None
    assert env["backup_path"] is None
    assert "next" in env



def test_commit_envelope_says_what_it_changed_and_preview_does_not(tmp_path: Path) -> None:
    db_path = _setup(tmp_path)
    with connect(db_path) as conn:
        _seed_setting(conn, "k1", "old")
        _seed_setting(conn, "k2", "old")
        plan = LedgerPlan(op="x", selector={}, reason="r", rows=[
            ("settings", "k1", {"value": "old"}, {"value": "new"}),
            ("settings", "k2", {"value": "old"}, {"value": "new"}),
        ])
        preview = preview_plan(plan)
        committed = commit_plan(conn, plan, expect_plan=preview["plan_hash"])
    assert preview["saved"] is False and "changed" not in preview and preview["would_change"] == 2
    assert committed["saved"] is True and committed["changed"] == 2
