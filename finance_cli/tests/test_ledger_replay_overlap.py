"""Replay overlap quarantine marker (REPLAY-OVERLAP-QUARANTINE) and undo ordering of replay ledger batches."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from finance_cli.__main__ import main
from finance_cli.categorizer import normalize_description
from finance_cli.db import connect
from finance_cli.replay_markers import overlap_pending_keys, strip_overlap_pending
from finance_cli.tests.test_ledger_replay_delta import (
    CAT_FOOD,
    CAT_LOCAL_ONLY,
    KEY_A,
    PLAID_COLLIDE,
    World,
    _build_world,
    _commit,
    _compare,
    _replay,
    _dispositions,
    _rows,
    _txn_by_key,
)
from finance_cli.tests.test_ledger_replay_delta_guards import _regen


@pytest.fixture()
def world(tmp_path: Path, monkeypatch) -> World:
    w = _build_world(tmp_path)
    monkeypatch.setenv("FINANCE_CLI_DB", str(w.remote))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    return w


def _snapshot(db: Path) -> dict[str, list[dict]]:
    return {t: _rows(db, f"SELECT * FROM {t} ORDER BY id") for t in ("transactions", "categories", "import_batches")}


def _undo(batch_id: str, capsys) -> None:
    assert main(["ledger", "undo", batch_id, "--commit", "--reason", "undo"]) == 0
    capsys.readouterr()


@pytest.mark.parametrize(
    ("notes", "keys"),
    [
        ("overlap_pending:plaid:abc", ["plaid:abc"]),
        ("receipt in drawer\noverlap_pending:k1\noverlap_pending:k2", ["k1", "k2"]),
        (" overlap_pending:k1", []),
        ("overlap_pending:", []),
        ("overlap_pending:k1 and more", []),
        ("see overlap_pending:k1", []),
        (None, []),
    ],
    ids=["one", "user-text-and-two", "indented", "empty-key", "trailing-text", "inline", "none"],
)
def test_marker_lines_are_parsed_exactly(notes: str | None, keys: list[str]) -> None:
    assert overlap_pending_keys(notes) == keys
    if keys:
        assert "overlap_pending:" not in (strip_overlap_pending(notes) or "")


def test_text_the_user_adds_to_a_quarantined_row_never_hides_it_from_compare(world: World, capsys) -> None:
    _commit(world, capsys)
    with connect(world.remote) as conn:
        conn.execute("UPDATE transactions SET notes = notes || char(10) || 'checked the statement' WHERE dedupe_key = ?", (KEY_A[1],))
        conn.commit()

    report = _compare(world)

    assert [(c["local_key"], c["remote_key"]) for c in report["overlap_candidates"]] == [(KEY_A[1], PLAID_COLLIDE)]


def test_a_field_edit_cannot_reactivate_a_quarantined_row(world: World, capsys) -> None:
    _commit(world, capsys)
    world.delta.write_text(
        json.dumps({
            "local_only_batches": [],
            "overlap_candidates": [],
            "edits_pending": [{"key": KEY_A[1], "fields": {"is_active": {"local": 1, "remote": 0}}}],
            "replica": {"tenant_id": "990099"},
        }),
        encoding="utf-8",
    )
    before = _txn_by_key(world.remote, KEY_A[1])

    data = _commit(world, capsys)

    assert _dispositions(data)[(KEY_A[1], "is_active")]["why"] == "overlap_pending"
    assert _txn_by_key(world.remote, KEY_A[1]) == before


def test_a_second_commit_leaves_the_quarantine_alone_and_undoing_the_import_removes_it(world: World, capsys) -> None:
    before = _snapshot(world.remote)
    first = _commit(world, capsys)
    quarantined = _txn_by_key(world.remote, KEY_A[1])

    second = _commit(world, capsys)

    assert second["would_change"] == 0 and second["ledger_batches"] == []
    assert _txn_by_key(world.remote, KEY_A[1]) == quarantined
    for batch in reversed(first["ledger_batches"]):
        _undo(batch["ledger_batch_id"], capsys)
    assert _snapshot(world.remote) == before


def test_undo_newest_first_restores_the_ledger_when_a_replayed_row_carries_an_added_category(world: World, capsys) -> None:
    with connect(world.local) as conn:
        conn.execute("UPDATE transactions SET category_id = ?, category_source = 'user' WHERE dedupe_key = ?", (CAT_LOCAL_ONLY, KEY_A[0]))
        conn.commit()
    _regen(world)
    before = _snapshot(world.remote)

    data = _commit(world, capsys, "--add-category", f"{CAT_LOCAL_ONLY}=Local Only Category")

    homes = [b for b in data["ledger_batches"] if CAT_LOCAL_ONLY in (_rows(world.remote, "SELECT selector_json FROM ledger_batches WHERE id = ?", (b["ledger_batch_id"],))[0]["selector_json"] or "")]
    assert [b["op"] for b in homes] == ["ledger.replay-delta.batch"]
    for batch in reversed(data["ledger_batches"]):
        _undo(batch["ledger_batch_id"], capsys)
    assert _snapshot(world.remote) == before


@pytest.mark.parametrize("decision", ["accept", "keep-remote", "reject"])
def test_a_decision_with_a_notes_edit_on_a_fresh_delta_clears_the_marker(world: World, capsys, decision: str) -> None:
    _commit(world, capsys)
    quarantined = _txn_by_key(world.remote, KEY_A[1])
    with connect(world.local) as conn:
        conn.execute("UPDATE transactions SET notes = 'reviewed later' WHERE dedupe_key = ?", (KEY_A[1],))
        conn.commit()
    _regen(world)
    flag = {
        "accept": ("--accept-overlap", KEY_A[1]),
        "keep-remote": ("--accept-overlap", f"{KEY_A[1]}={PLAID_COLLIDE}:keep-remote"),
        "reject": ("--reject-overlap", KEY_A[1]),
    }[decision]

    data = _commit(world, capsys, *flag)

    row = _txn_by_key(world.remote, KEY_A[1])
    assert overlap_pending_keys(row["notes"]) == []
    expected = "reviewed later" if decision != "keep-remote" else f"reviewed later | cross-format-dedup: kept {_txn_by_key(world.remote, PLAID_COLLIDE)['id']} (plaid)"
    assert row["notes"] == expected
    assert _compare(world)["overlap_candidates"] == []
    (edits,) = [b["ledger_batch_id"] for b in data["ledger_batches"] if b["op"] == "ledger.replay-delta.edits"]
    _undo(edits, capsys)
    assert _txn_by_key(world.remote, KEY_A[1]) == quarantined


def test_the_commit_reports_the_rows_it_imported_quarantined(world: World, capsys) -> None:
    data = _commit(world, capsys)

    assert data["overlaps"]["quarantined_on_import"] == [KEY_A[1]]
    assert data["overlaps"]["undecided"] == 1


@pytest.mark.parametrize("decision", ["accept", "keep-remote"])
def test_an_accept_on_a_row_this_commit_imports_counts_and_reports_the_rows_it_writes(world: World, capsys, decision: str) -> None:
    flag = KEY_A[1] if decision == "accept" else f"{KEY_A[1]}={PLAID_COLLIDE}:keep-remote"
    undecided = _replay(world, capsys)["data"]["would_change"]
    preview = _replay(world, capsys, "--accept-overlap", flag)["data"]
    (entry,) = preview["overlaps"]["candidates"]
    assert entry["pending_import"] is True
    if decision == "accept":
        assert entry["kept_key"] == KEY_A[1] and "kept" not in entry
    else:
        assert entry["kept"] == _txn_by_key(world.remote, PLAID_COLLIDE)["id"] and entry["inherited"] == []

    data = _commit(world, capsys, "--accept-overlap", flag)

    (edits,) = [b["ledger_batch_id"] for b in data["ledger_batches"] if b["op"] == "ledger.replay-delta.edits"]
    written = json.loads(_rows(world.remote, "SELECT selector_json FROM ledger_batches WHERE id = ?", (edits,))[0]["selector_json"])["overlap_rows"]
    assert preview["would_change"] - undecided == written
    assert data["would_change"] == preview["would_change"]
    (committed,) = data["overlaps"]["candidates"]
    assert committed["kept"] == _txn_by_key(world.remote, KEY_A[1] if decision == "accept" else PLAID_COLLIDE)["id"]
    if decision == "accept":
        assert written == 2


@pytest.mark.parametrize(("column", "value"), [("is_reviewed", 1), ("use_type", "Business")])
def test_a_keep_remote_preview_on_a_row_this_commit_imports_inherits_what_the_import_lands(world: World, capsys, column: str, value) -> None:
    # is_reviewed is not carried onto the imported row, so there is nothing to inherit; use_type is carried.
    with connect(world.local) as conn:
        conn.execute(f"UPDATE transactions SET {column} = ? WHERE dedupe_key = ?", (value, KEY_A[1]))
        conn.commit()
    _regen(world)
    flag = f"{KEY_A[1]}={PLAID_COLLIDE}:keep-remote"
    preview = _replay(world, capsys, "--accept-overlap", flag)["data"]

    data = _commit(world, capsys, "--accept-overlap", flag)

    (planned,) = preview["overlaps"]["candidates"]
    (committed,) = data["overlaps"]["candidates"]
    assert planned["inherited"] == committed["inherited"] == ([] if column == "is_reviewed" else [column])
    assert preview["would_change"] == data["would_change"]


def test_a_keep_remote_preview_plans_the_category_the_record_ledger_assigns_at_import(world: World, capsys) -> None:
    # The local category is missing from the record ledger, so the imported row keeps the matcher's category,
    # which the uncategorized remote row then inherits.
    description = "CORNER BAKERY"
    with connect(world.local) as conn:
        conn.execute("UPDATE transactions SET description = ?, category_id = ? WHERE dedupe_key = ?", (description, CAT_LOCAL_ONLY, KEY_A[1]))
        conn.commit()
    with connect(world.remote) as conn:
        conn.execute(
            "INSERT INTO vendor_memory (id, description_pattern, category_id, use_type) VALUES ('vm-bakery', ?, ?, 'Any')",
            (normalize_description(description), CAT_FOOD),
        )
        conn.execute("UPDATE transactions SET category_id = NULL, category_source = NULL WHERE dedupe_key = ?", (PLAID_COLLIDE,))
        conn.commit()
    _regen(world)
    flag = f"{KEY_A[1]}={PLAID_COLLIDE}:keep-remote"
    preview = _replay(world, capsys, "--accept-overlap", flag)["data"]

    data = _commit(world, capsys, "--accept-overlap", flag)

    (planned,) = preview["overlaps"]["candidates"]
    (committed,) = data["overlaps"]["candidates"]
    assert "category_id" in committed["inherited"]
    assert planned["inherited"] == committed["inherited"]
    assert preview["would_change"] == data["would_change"]
    assert _txn_by_key(world.remote, PLAID_COLLIDE)["category_id"] == CAT_FOOD
