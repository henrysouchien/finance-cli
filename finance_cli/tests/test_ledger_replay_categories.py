"""Resolving a `category_missing` conflict: the operator path that lets `compare` converge to 0/0."""

from __future__ import annotations

from pathlib import Path

import pytest

from finance_cli.db import connect
from finance_cli.tests.test_ledger_replay_delta import (
    CAT_LOCAL_ONLY,
    KEY_A,
    World,
    _build_world,
    _commit,
    _compare,
    _replay,
    _rows,
    _txn_by_key,
)


@pytest.fixture()
def world(tmp_path: Path, monkeypatch) -> World:
    w = _build_world(tmp_path)
    monkeypatch.setenv("FINANCE_CLI_DB", str(w.remote))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    return w


def _pending(w: World) -> list[dict]:
    return _compare(w)["edits_pending"]


def test_add_category_resolves_the_conflict_and_compare_converges(world: World, capsys) -> None:
    first = _commit(world, capsys)
    assert [m["local_id"] for m in first["missing_categories"]] == [CAT_LOCAL_ONLY]
    assert [e["key"] for e in _pending(world)] == ["csv:c5"]

    data = _commit(world, capsys, "--add-category", f"{CAT_LOCAL_ONLY}=Local Only Category")
    assert data["missing_categories"] == [] and data["categories_to_add"] == {CAT_LOCAL_ONLY: "Local Only Category"}
    assert _rows(world.remote, "SELECT id, name FROM categories WHERE id = ?", (CAT_LOCAL_ONLY,)) == [
        {"id": CAT_LOCAL_ONLY, "name": "Local Only Category"}
    ]
    assert _txn_by_key(world.remote, "csv:c5")["category_id"] == CAT_LOCAL_ONLY
    report = _compare(world)
    assert report["transactions"]["local_only"] == [] and report["edits_pending"] == []

    again = _commit(world, capsys)
    assert again["would_change"] == 0 and again["ledger_batches"] == []


def test_added_category_is_undone_with_its_edit_set(world: World, capsys) -> None:
    _commit(world, capsys)
    data = _commit(world, capsys, "--add-category", f"{CAT_LOCAL_ONLY}=Local Only Category")
    (edits,) = [b["ledger_batch_id"] for b in data["ledger_batches"]]
    from finance_cli.__main__ import main

    assert main(["ledger", "undo", edits, "--commit", "--reason", "undo"]) == 0
    capsys.readouterr()
    assert _rows(world.remote, "SELECT id FROM categories WHERE id = ?", (CAT_LOCAL_ONLY,)) == []
    assert _txn_by_key(world.remote, "csv:c5")["category_id"] is None


def test_a_replayed_batch_row_can_carry_a_category_added_in_the_same_commit(world: World, capsys) -> None:
    with connect(world.local) as conn:
        conn.execute("UPDATE transactions SET category_id = ?, category_source = 'user' WHERE dedupe_key = ?", (CAT_LOCAL_ONLY, KEY_A[0]))
        conn.commit()
    from finance_cli.tests.test_ledger_replay_delta_guards import _regen

    _regen(world)
    data = _commit(world, capsys, "--add-category", f"{CAT_LOCAL_ONLY}=Local Only Category")
    assert all(not b.get("carry_conflicts") for b in data["batches"])
    assert _txn_by_key(world.remote, KEY_A[0])["category_id"] == CAT_LOCAL_ONLY
    assert _compare(world)["edits_pending"] == []


@pytest.mark.parametrize(
    ("flag", "message"),
    [
        (f"{CAT_LOCAL_ONLY}=Food", "already exists"),
        ("cat-food=Food Again", "already exists in the record ledger"),
        (f"{CAT_LOCAL_ONLY}", "LOCAL_ID=NAME"),
    ],
    ids=["name-clash", "id-exists", "malformed"],
)
def test_add_category_refusals_write_nothing(world: World, capsys, flag: str, message: str) -> None:
    out = _replay(world, capsys, "--commit", "--reason", "r", "--add-category", flag, expect_code=1)
    assert out["error_code"] == "validation_error" and message in out["error"]
    assert _rows(world.remote, "SELECT COUNT(*) AS n FROM ledger_batches") == [{"n": 0}]
