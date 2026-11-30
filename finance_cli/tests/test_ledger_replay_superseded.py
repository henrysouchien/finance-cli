"""Superseded Plaid pending rows at the convergence gate (REPLAY-SUPERSEDED-PENDING).

The stale local ledger holds Plaid pending rows the record ledger has since posted under a new id. The record proves
the successor by the posted row's stored ``raw_plaid_json.pending_transaction_id``; compare lists such rows apart from
``local_only``/``edits_pending``, and replay carries their local field edits onto the posted row.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from finance_cli.__main__ import main
from finance_cli.db import connect
from finance_cli.tests.test_ledger_replay_delta import (
    CAT_FOOD,
    CAT_SOFTWARE,
    World,
    _build_world,
    _commit,
    _compare,
    _one,
    _replay,
    _txn,
)
from finance_cli.tests.test_ledger_replay_delta_guards import _regen

USER_EDITS = {"category_id": CAT_FOOD, "category_source": "user", "use_type": "Business", "notes": "client lunch"}


def _link(pending_id: str) -> str:
    return json.dumps({"pending": False, "pending_transaction_id": pending_id})


def _plaid(conn, txn_id: str, plaid_id: str, **fields) -> None:
    _txn(conn, txn_id, key=f"plaid:{plaid_id}", plaid=plaid_id, account_id="acct-c", date="2026-03-01", amount_cents=-4200, source="plaid", **fields)


@pytest.fixture()
def world(tmp_path: Path, monkeypatch) -> World:
    """Four local pending rows the record treats differently.

    P-1 was re-keyed in place on the record (posted T-1 names it); P-2 posted before the re-key existed (the record
    keeps P-2 as plaid_removed beside T-2, which names it after a backfill); P-3 has no successor on the record;
    P-4 is named by two active record rows.
    """
    w = _build_world(tmp_path)
    with connect(w.local) as conn:
        for n in (1, 2, 3, 4):
            _plaid(conn, f"local-p{n}", f"P-{n}", **USER_EDITS)
        conn.commit()
    with connect(w.remote) as conn:
        _plaid(conn, "rec-t1", "T-1", category_id=CAT_SOFTWARE, category_source="plaid", raw_plaid_json=_link("P-1"))
        _plaid(conn, "rec-p2", "P-2", is_active=0, inactive_reason="plaid_removed", removed_at="2026-03-02 00:00:00")
        _plaid(conn, "rec-t2", "T-2", category_id=CAT_SOFTWARE, category_source="plaid", raw_plaid_json=_link("P-2"))
        _plaid(conn, "rec-t4a", "T-4a", raw_plaid_json=_link("P-4"))
        _plaid(conn, "rec-t4b", "T-4b", raw_plaid_json=_link("P-4"))
        conn.commit()
    _regen(w)
    monkeypatch.setenv("FINANCE_CLI_DB", str(w.remote))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    return w


def _superseded(report: dict) -> dict[str, dict]:
    return {e["pending_key"]: e for e in report["superseded"]}


def test_compare_lists_proven_successors_apart_and_keeps_unproven_keys_counted(world: World) -> None:
    report = _compare(world)

    superseded = _superseded(report)
    assert {k: (e["posted_key"], e["record_pending_row"]) for k, e in superseded.items()} == {
        "plaid:P-1": ("plaid:T-1", "absent"),
        "plaid:P-2": ("plaid:T-2", "plaid_removed"),
    }
    assert superseded["plaid:P-1"]["evidence"] == {"posted_row_id": "rec-t1", "raw_plaid_json.pending_transaction_id": "P-1"}
    assert set(superseded["plaid:P-1"]["fields"]) == {"category_id", "category_source", "use_type", "notes"}
    assert report["superseded_edits_pending"] == 2
    local_only = set(report["transactions"]["local_only"])
    assert {"plaid:P-3", "plaid:P-4"} <= local_only and not {"plaid:P-1", "plaid:P-2"} & local_only
    assert "plaid:P-2" not in {e["key"] for e in report["edits_pending"]}
    assert [a["pending_key"] for a in report["superseded_ambiguous"]] == ["plaid:P-4"]
    assert not {"plaid:P-1", "plaid:P-2"} & {c["local_key"] for c in report["overlap_candidates"]}


def test_a_record_side_link_never_becomes_a_compared_field(world: World) -> None:
    before = _compare(world)
    with connect(world.remote) as conn:
        # A backfill rewrites the provider record on every Plaid row; give every non-successor row one.
        conn.execute("UPDATE transactions SET raw_plaid_json = ? WHERE raw_plaid_json IS NULL", (json.dumps({"pending": False, "pending_transaction_id": None}),))
        conn.commit()

    after = _compare(world)

    assert after["edits_pending"] == before["edits_pending"]
    assert after["transactions"] == before["transactions"] and after["superseded"] == before["superseded"]


def test_replay_carries_the_pending_rows_edits_onto_the_posted_rows_and_converges_them(world: World, capsys) -> None:
    active_before = _one(world.remote, "SELECT SUM(amount_cents) AS s FROM transactions WHERE is_active = 1")["s"]
    preview = _replay(world, capsys)["data"]
    assert [(e["pending_key"], e["status"]) for e in preview["superseded"]["entries"]] == [("plaid:P-1", "redirect"), ("plaid:P-2", "redirect")]

    data = _commit(world, capsys)

    assert data["superseded"]["apply"] == 8 and data["superseded"]["conflict"] == 0
    for posted in ("rec-t1", "rec-t2"):
        row = _one(world.remote, "SELECT category_id, category_source, use_type, notes, is_active FROM transactions WHERE id = ?", (posted,))
        assert row == {**USER_EDITS, "is_active": 1}
    assert _one(world.remote, "SELECT is_active, inactive_reason FROM transactions WHERE id = 'rec-p2'") == {"is_active": 0, "inactive_reason": "plaid_removed"}
    pdf_cents = _one(world.remote, "SELECT SUM(amount_cents) AS s FROM transactions WHERE is_active = 1 AND dedupe_key LIKE 'pdf:%'")["s"]
    edit_cents = -_one(world.local, "SELECT amount_cents FROM transactions WHERE dedupe_key = 'csv:c4'")["amount_cents"]
    assert _one(world.remote, "SELECT SUM(amount_cents) AS s FROM transactions WHERE is_active = 1")["s"] == active_before + pdf_cents + edit_cents
    report = _compare(world)
    assert report["superseded_edits_pending"] == 0 and report["superseded_count"] == 2
    assert {"plaid:P-3", "plaid:P-4"} <= set(report["transactions"]["local_only"])


def test_a_successor_changed_since_compare_is_a_reported_conflict(world: World, capsys) -> None:
    with connect(world.remote) as conn:
        conn.execute("UPDATE transactions SET use_type = 'Personal' WHERE id = 'rec-t1'")
        conn.commit()

    data = _commit(world, capsys)

    by_field = {(d["key"], d["field"]): d for d in data["superseded"]["dispositions"]}
    assert (by_field[("plaid:T-1", "use_type")]["status"], by_field[("plaid:T-1", "use_type")]["why"]) == ("conflict", "remote_changed")
    assert _one(world.remote, "SELECT use_type, category_id FROM transactions WHERE id = 'rec-t1'") == {"use_type": "Personal", "category_id": CAT_FOOD}


def test_a_successor_that_lost_its_proof_is_not_written(world: World, capsys) -> None:
    with connect(world.remote) as conn:
        conn.execute("UPDATE transactions SET raw_plaid_json = NULL WHERE id = 'rec-t1'")
        conn.commit()

    data = _commit(world, capsys)

    entries = {e["pending_key"]: e for e in data["superseded"]["entries"]}
    assert (entries["plaid:P-1"]["status"], entries["plaid:P-1"]["why"]) == ("conflict", "successor_unproven")
    assert _one(world.remote, "SELECT category_source, use_type FROM transactions WHERE id = 'rec-t1'") == {"category_source": "plaid", "use_type": None}


def test_a_competing_successor_after_compare_is_not_written(world: World, capsys) -> None:
    with connect(world.remote) as conn:
        _plaid(conn, "rec-t1-dup", "T-1-dup", raw_plaid_json=_link("P-1"))
        conn.commit()

    data = _commit(world, capsys)

    entries = {e["pending_key"]: e for e in data["superseded"]["entries"]}
    assert (entries["plaid:P-1"]["status"], entries["plaid:P-1"]["why"]) == ("conflict", "successor_ambiguous")
    for row_id in ("rec-t1", "rec-t1-dup"):
        assert _one(world.remote, "SELECT category_source, use_type, notes FROM transactions WHERE id = ?", (row_id,))["use_type"] is None


POSTED_USER = {"category_id": CAT_FOOD, "category_source": "user", "use_type": "Business", "notes": "client lunch"}


@pytest.mark.parametrize("local_pending_active", [False, True])
def test_a_posting_the_local_ledger_also_holds_is_never_overwritten_by_its_pending_row(world: World, capsys, local_pending_active: bool) -> None:
    """Both ledgers synced the posting (pending P-9 → posted T-9). The local pending row is retired (or, as a stale
    leftover, still active); the posted row's own state wins, and a direct local edit on it still applies."""
    pending = {"category_id": CAT_SOFTWARE, "category_source": "plaid"}
    if not local_pending_active:
        pending |= {"is_active": 0, "inactive_reason": "plaid_removed", "removed_at": "2026-03-02 00:00:00"}
    with connect(world.local) as conn:
        _plaid(conn, "l-p9", "P-9", **pending)
        _plaid(conn, "l-t9", "T-9", raw_plaid_json=_link("P-9"), **{**POSTED_USER, "notes": "client lunch, 4 people"})
        conn.commit()
    with connect(world.remote) as conn:
        _plaid(conn, "rec-p9", "P-9", category_id=CAT_SOFTWARE, category_source="plaid", is_active=0, inactive_reason="plaid_removed", removed_at="2026-03-02 00:00:00")
        _plaid(conn, "rec-t9", "T-9", raw_plaid_json=_link("P-9"), **POSTED_USER)
        conn.commit()
    _regen(world)
    report = _compare(world)
    assert _superseded(report)["plaid:P-9"]["fields"] == {}
    assert [e["fields"] for e in report["edits_pending"] if e["key"] == "plaid:T-9"] == [{"notes": {"local": "client lunch, 4 people", "remote": "client lunch"}}]

    _commit(world, capsys)

    assert _one(world.remote, "SELECT category_id, category_source, use_type, notes FROM transactions WHERE id = 'rec-t9'") == {**POSTED_USER, "notes": "client lunch, 4 people"}
    after = _compare(world)
    assert after["superseded_edits_pending"] == 0
    assert not {"plaid:P-9", "plaid:T-9"} & {e["key"] for e in after["edits_pending"]}


def test_undoing_the_edit_set_restores_the_posted_rows(world: World, capsys) -> None:
    before = _one(world.remote, "SELECT category_id, category_source, use_type, notes FROM transactions WHERE id = 'rec-t1'")
    data = _commit(world, capsys)
    (edits,) = [b["ledger_batch_id"] for b in data["ledger_batches"] if b["op"] == "ledger.replay-delta.edits"]

    assert main(["ledger", "undo", edits, "--commit", "--reason", "undo"]) == 0
    capsys.readouterr()

    assert _one(world.remote, "SELECT category_id, category_source, use_type, notes FROM transactions WHERE id = 'rec-t1'") == before
