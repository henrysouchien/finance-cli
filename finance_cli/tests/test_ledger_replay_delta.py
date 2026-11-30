from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.local_runtime import replication as repl

HASH_A = "a" * 64
HASH_B = "b" * 64
PARSER = "ai:gpt-4.1"
KEY_A = [f"pdf:ai:{HASH_A}:{i}" for i in range(3)]
KEY_B = [f"pdf:ai:{HASH_B}:{i}" for i in range(2)]
PLAID_COLLIDE = "plaid-collide"
PLAID_FREE = "plaid-free"

CAT_SOFTWARE = "cat-software"
CAT_FOOD = "cat-food"
CAT_LOCAL_ONLY = "cat-local-only"

ACCOUNTS = {"acct-a": "credit_card", "acct-b": "credit_card", "acct-c": "checking"}


@dataclass
class World:
    local: Path
    remote: Path
    delta: Path


def _ledger(path: Path, *, local: bool) -> None:
    initialize_database(path)
    with connect(path) as conn:
        for account_id, account_type in ACCOUNTS.items():
            conn.execute(
                "INSERT INTO accounts (id, institution_name, account_name, account_type) VALUES (?, 'Bank', ?, ?)",
                (account_id, account_id, account_type),
            )
        categories = [(CAT_SOFTWARE, "Software & Subscriptions"), (CAT_FOOD, "Food")]
        if local:
            categories.append((CAT_LOCAL_ONLY, "Local Only Category"))
        for category_id, name in categories:
            conn.execute("INSERT INTO categories (id, name, is_income, is_system) VALUES (?, ?, 0, 0)", (category_id, name))
        conn.execute("INSERT OR REPLACE INTO tenant_marker (singleton, user_id) VALUES (1, 990099)")
        conn.commit()


def _txn(conn: sqlite3.Connection, txn_id: str, *, key: str | None = None, plaid: str | None = None, **fields: Any) -> None:
    row = {
        "id": txn_id,
        "account_id": "acct-c",
        "dedupe_key": key,
        "plaid_txn_id": plaid,
        "date": "2026-01-10",
        "description": f"VENDOR {txn_id}",
        "amount_cents": -500,
        "source": "csv_import",
        **fields,
    }
    columns = ", ".join(row)
    conn.execute(f"INSERT INTO transactions ({columns}) VALUES ({', '.join('?' for _ in row)})", tuple(row.values()))


def _batch(conn: sqlite3.Connection, batch_id: str, file_hash: str, account_id: str, count: int) -> None:
    conn.execute(
        """
        INSERT INTO import_batches (id, source_type, file_path, file_hash_sha256, bank_parser,
                                    extracted_count, imported_count, account_id)
        VALUES (?, 'pdf', ?, ?, ?, ?, ?, ?)
        """,
        (batch_id, f"/stmts/{batch_id}.pdf", file_hash, PARSER, count, count, account_id),
    )


def _pdf_rows(conn: sqlite3.Connection, keys: list[str], account_id: str, *, day: int, base_cents: int, **per_row: dict) -> None:
    for idx, key in enumerate(keys):
        _txn(
            conn,
            f"local-{account_id}-{idx}",
            key=key,
            account_id=account_id,
            source="pdf_import",
            date=f"2026-02-{day + idx:02d}",
            description=f"PDF {account_id} {idx}",
            amount_cents=-(base_cents + idx),
            **per_row.get(str(idx), {}),
        )


def _build_world(tmp_path: Path) -> World:
    local, remote = tmp_path / "local.db", tmp_path / "remote.db"
    _ledger(local, local=True)
    _ledger(remote, local=False)
    common = {
        # key -> (remote fields, local fields)
        "csv:c1": ({}, {"use_type": "Business"}),
        "csv:c2": ({"is_reviewed": 1}, {"use_type": "Business"}),
        "csv:c3": (
            {"category_id": CAT_SOFTWARE, "category_source": "keyword_rule"},
            {"category_id": CAT_FOOD, "category_source": "user"},
        ),
        "csv:c4": ({}, {"is_active": 0}),
        "csv:c5": ({}, {"category_id": CAT_LOCAL_ONLY, "category_source": "user"}),
        "csv:c6": ({}, {"use_type": "Business"}),
    }
    for conn_path, side in ((remote, 0), (local, 1)):
        with connect(conn_path) as conn:
            for n, (key, fields) in enumerate(common.items(), start=1):
                _txn(conn, f"common-{n}", key=key, date=f"2026-01-{n:02d}", amount_cents=-100 * n, **fields[side])
            conn.commit()
    with connect(local) as conn:
        _batch(conn, "batch-a", HASH_A, "acct-a", 3)
        _batch(conn, "batch-b", HASH_B, "acct-b", 2)
        _pdf_rows(conn, KEY_A, "acct-a", day=1, base_cents=1000, **{"0": {"use_type": "Business"}, "2": {"category_id": CAT_FOOD, "category_source": "user"}})
        _pdf_rows(conn, KEY_B, "acct-b", day=10, base_cents=2000)
        conn.commit()
    with connect(remote) as conn:
        # Collides with batch-A row 1 (acct-a, 2026-02-02, -1001); the other does not collide with anything.
        _txn(conn, "remote-collide", plaid=PLAID_COLLIDE, account_id="acct-a", date="2026-02-02", amount_cents=-1001, source="plaid")
        _txn(conn, "remote-free", plaid=PLAID_FREE, account_id="acct-c", date="2026-03-15", amount_cents=-4242, source="plaid")
        conn.commit()
    delta = tmp_path / "delta.json"
    with connect(local) as lconn, connect(remote) as rconn:
        report = repl._compare_connections(lconn, rconn)
    delta.write_text(json.dumps(report, default=str), encoding="utf-8")
    return World(local, remote, delta)


@pytest.fixture()
def world(tmp_path: Path, monkeypatch) -> World:
    w = _build_world(tmp_path)
    monkeypatch.setenv("FINANCE_CLI_DB", str(w.remote))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    return w


def _run(argv: list[str], capsys, *, expect_code: int = 0) -> dict:
    code = main(argv)
    out = capsys.readouterr().out
    assert code == expect_code, out
    return json.loads(out)


def _replay(w: World, capsys, *flags: str, expect_code: int = 0) -> dict:
    return _run(["ledger", "replay-delta", str(w.delta), *flags], capsys, expect_code=expect_code)


def _commit(w: World, capsys, *flags: str) -> dict:
    return _replay(w, capsys, "--commit", "--reason", "replay local work", *flags)["data"]


def _rows(db: Path, sql: str, params: tuple = ()) -> list[dict]:
    with connect(db) as conn:
        return [dict(r) for r in conn.execute(sql, params)]


def _one(db: Path, sql: str, params: tuple = ()) -> dict:
    rows = _rows(db, sql, params)
    assert len(rows) == 1, rows
    return rows[0]


def _txn_by_key(db: Path, key: str) -> dict:
    return _one(db, "SELECT * FROM transactions WHERE dedupe_key = ? OR plaid_txn_id = ?", (key, key))


def _counts(db: Path) -> dict[str, int]:
    with connect(db) as conn:
        return {
            t: int(conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0])
            for t in ("transactions", "import_batches", "ledger_batches", "ledger_batch_rows")
        }


def _compare(w: World) -> dict:
    with connect(w.local) as lconn, connect(w.remote) as rconn:
        return json.loads(json.dumps(repl._compare_connections(lconn, rconn), default=str))


def _dispositions(data: dict) -> dict[tuple[str, str | None], dict]:
    return {(d["key"], d.get("field")): d for d in data["edits"]["dispositions"]}


def _batch_status(data: dict) -> dict[str, str]:
    return {b["id"]: b["status"] for b in data["batches"]}


def _candidate(data: dict, local_key: str) -> dict:
    (found,) = [c for c in data["overlaps"]["candidates"] if c["local_key"] == local_key]
    return found


# ---------------------------------------------------------------------------
# Fixture sanity: the delta has the shape the tests below rely on
# ---------------------------------------------------------------------------


def test_seeded_delta_shape(world: World) -> None:
    report = json.loads(world.delta.read_text(encoding="utf-8"))
    assert sorted(b["id"] for b in report["local_only_batches"]) == ["batch-a", "batch-b"]
    assert {e["key"] for e in report["edits_pending"]} == {"csv:c1", "csv:c2", "csv:c3", "csv:c4", "csv:c5", "csv:c6"}
    assert [c["local_key"] for c in report["overlap_candidates"]] == [KEY_A[1]]
    assert [c["remote_key"] for c in report["overlap_candidates"]] == [PLAID_COLLIDE]


# ---------------------------------------------------------------------------
# Preview
# ---------------------------------------------------------------------------


def test_preview_writes_nothing_and_plans_everything(world: World, capsys) -> None:
    before = _counts(world.remote)
    rows_before = _rows(world.remote, "SELECT * FROM transactions ORDER BY id")

    data = _replay(world, capsys)["data"]

    assert data["dry_run"] is True and data["batch_id"] is None
    assert _counts(world.remote) == before
    assert _rows(world.remote, "SELECT * FROM transactions ORDER BY id") == rows_before
    assert _batch_status(data) == {"batch-a": "replay", "batch-b": "replay"}
    # applied: c1/c2/c6 use_type, c3 category_id+category_source, c4 is_active; conflict: c5 id+source.
    assert data["edits"]["apply"] == 6
    assert data["edits"]["conflict"] == 2
    assert data["overlaps"]["undecided"] == 1
    assert data["would_change"] > 0 and data["plan_hash"]


def test_commit_without_reason_exits_1_and_writes_nothing(world: World, capsys) -> None:
    before = _counts(world.remote)
    _replay(world, capsys, "--commit", expect_code=1)
    assert _counts(world.remote) == before


# ---------------------------------------------------------------------------
# Commit: batches
# ---------------------------------------------------------------------------


def test_commit_reimports_batches_keeping_identity_and_keys(world: World, capsys) -> None:
    data = _commit(world, capsys)

    assert _batch_status(data) == {"batch-a": "replay", "batch-b": "replay"}
    for batch_id, hash_, keys, count in (("batch-a", HASH_A, KEY_A, 3), ("batch-b", HASH_B, KEY_B, 2)):
        batch = _one(world.remote, "SELECT * FROM import_batches WHERE id = ?", (batch_id,))
        assert batch["source_type"] == "pdf"
        assert batch["bank_parser"] == PARSER
        assert batch["extracted_count"] == count
        assert batch["file_hash_sha256"] == hash_
        got = _rows(world.remote, "SELECT dedupe_key FROM transactions WHERE dedupe_key LIKE ? ORDER BY dedupe_key", (f"pdf:ai:{hash_}:%",))
        assert [r["dedupe_key"] for r in got] == keys

    ops = sorted(b["op"] for b in data["ledger_batches"])
    assert ops == ["ledger.replay-delta.batch", "ledger.replay-delta.batch", "ledger.replay-delta.edits"]
    assert data["dry_run"] is False and data["batch_id"] and data["backup_path"]


def test_commit_carries_local_edit_fields_onto_reimported_rows(world: World, capsys) -> None:
    _commit(world, capsys)

    row0 = _txn_by_key(world.remote, KEY_A[0])
    assert row0["use_type"] == "Business"
    row2 = _txn_by_key(world.remote, KEY_A[2])
    assert row2["category_id"] == CAT_FOOD and row2["category_source"] == "user"
    untouched = _txn_by_key(world.remote, KEY_B[0])
    assert untouched["use_type"] is None and untouched["category_id"] is None
    assert untouched["is_active"] == 1


def test_commit_converges_local_and_remote(world: World, capsys) -> None:
    _commit(world, capsys, "--accept-overlap", KEY_A[1])
    report = _compare(world)

    assert report["transactions"]["local_only"] == []
    assert report["local_only_batches"] == []
    assert report["overlap_candidates"] == []
    # Only csv:c5's deliberately missing category remains; the accepted survivor matches its local row.
    assert {e["key"] for e in report["edits_pending"]} == {"csv:c5"}


def test_commit_with_no_deliberate_conflicts_leaves_no_pending_edits(world: World, capsys) -> None:
    # Drop the one edit that cannot replay (a category the record ledger lacks).
    with connect(world.local) as conn:
        conn.execute("UPDATE transactions SET category_id = NULL, category_source = NULL WHERE dedupe_key = 'csv:c5'")
        conn.commit()
    with connect(world.local) as lconn, connect(world.remote) as rconn:
        world.delta.write_text(json.dumps(repl._compare_connections(lconn, rconn), default=str), encoding="utf-8")

    _commit(world, capsys, "--reject-overlap", KEY_A[1])
    report = _compare(world)

    assert report["transactions"]["local_only"] == []
    assert report["local_only_batches"] == []
    assert report["edits_pending"] == []


def test_second_commit_is_a_no_op(world: World, capsys) -> None:
    first = _commit(world, capsys)
    after_first = _counts(world.remote)
    rows_after_first = _rows(world.remote, "SELECT * FROM transactions ORDER BY id")

    second = _commit(world, capsys)

    assert first["would_change"] > 0
    assert second["would_change"] == 0
    assert second["ledger_batches"] == []
    assert _batch_status(second) == {"batch-a": "present", "batch-b": "present"}
    dispositions = _dispositions(second)
    for key, field in (("csv:c1", "use_type"), ("csv:c2", "use_type"), ("csv:c3", "category_id"), ("csv:c4", "is_active")):
        assert dispositions[(key, field)]["status"] == "already_applied", (key, field)
    assert _counts(world.remote) == after_first
    assert _rows(world.remote, "SELECT * FROM transactions ORDER BY id") == rows_after_first


def test_undo_edits_then_batches_restores_prior_state(world: World, capsys) -> None:
    before = _counts(world.remote)
    rows_before = _rows(world.remote, "SELECT * FROM transactions ORDER BY id")
    batches_before = _rows(world.remote, "SELECT id FROM import_batches ORDER BY id")
    data = _commit(world, capsys)

    by_op: dict[str, list[str]] = {}
    for item in data["ledger_batches"]:
        by_op.setdefault(item["op"], []).append(item["ledger_batch_id"])
    (edits_id,) = by_op["ledger.replay-delta.edits"]
    batch_ids = by_op["ledger.replay-delta.batch"]
    assert len(batch_ids) == 2
    assert _counts(world.remote)["transactions"] == before["transactions"] + 5

    _run(["ledger", "undo", edits_id, "--commit", "--reason", "r"], capsys)
    for batch_id in batch_ids:
        _run(["ledger", "undo", batch_id, "--commit", "--reason", "r"], capsys)

    after = _counts(world.remote)
    assert after["transactions"] == before["transactions"]
    assert after["import_batches"] == before["import_batches"]
    assert _rows(world.remote, "SELECT id FROM import_batches ORDER BY id") == batches_before
    assert _rows(world.remote, "SELECT * FROM transactions ORDER BY id") == rows_before
    report = _compare(world)
    assert sorted(b["id"] for b in report["local_only_batches"]) == ["batch-a", "batch-b"]
    assert set(KEY_A + KEY_B) <= set(report["transactions"]["local_only"])


# ---------------------------------------------------------------------------
# Edits
# ---------------------------------------------------------------------------


def test_edits_applied_onto_common_rows(world: World, capsys) -> None:
    data = _commit(world, capsys)
    dispositions = _dispositions(data)

    assert _txn_by_key(world.remote, "csv:c1")["use_type"] == "Business"
    reviewed = _txn_by_key(world.remote, "csv:c2")
    assert reviewed["is_reviewed"] == 1 and reviewed["use_type"] == "Business"
    c3 = _txn_by_key(world.remote, "csv:c3")
    assert c3["category_id"] == CAT_FOOD and c3["category_source"] == "user"
    assert _txn_by_key(world.remote, "csv:c4")["is_active"] == 0
    for key, field in (("csv:c1", "use_type"), ("csv:c2", "use_type"), ("csv:c3", "category_id"), ("csv:c3", "category_source"), ("csv:c4", "is_active")):
        assert dispositions[(key, field)]["status"] == "apply", (key, field)
    assert dispositions[("csv:c6", "use_type")]["status"] == "apply"
    assert _txn_by_key(world.remote, "csv:c6")["use_type"] == "Business"
    assert data["edits"]["apply"] == 6 and data["edits"]["conflict"] == 2


def test_edit_with_changed_remote_value_is_conflict_and_not_applied(world: World, capsys) -> None:
    with connect(world.remote) as conn:
        conn.execute("UPDATE transactions SET use_type = 'Personal' WHERE dedupe_key = 'csv:c6'")
        conn.commit()

    data = _commit(world, capsys)

    disposition = _dispositions(data)[("csv:c6", "use_type")]
    assert disposition["status"] == "conflict" and disposition["why"] == "remote_changed"
    assert _txn_by_key(world.remote, "csv:c6")["use_type"] == "Personal"
    assert data["edits"]["apply"] == 5 and data["edits"]["conflict"] == 3


def test_local_category_missing_remotely_conflicts_for_id_and_source(world: World, capsys) -> None:
    data = _commit(world, capsys)
    dispositions = _dispositions(data)

    for field in ("category_id", "category_source"):
        assert dispositions[("csv:c5", field)]["status"] == "conflict"
        assert dispositions[("csv:c5", field)]["why"] == "category_missing"
    row = _txn_by_key(world.remote, "csv:c5")
    assert row["category_id"] is None and row["category_source"] is None


def test_use_type_business_on_matched_transfer_leg_is_conflict(world: World, capsys) -> None:
    with connect(world.remote) as conn:
        c1 = conn.execute("SELECT id, amount_cents FROM transactions WHERE dedupe_key = 'csv:c1'").fetchone()
        conn.execute(
            "INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, amount_cents) VALUES ('link-1', 'own_account', 'matched', ?, ?)",
            (c1["id"], abs(c1["amount_cents"])),
        )
        conn.commit()

    data = _commit(world, capsys)

    disposition = _dispositions(data)[("csv:c1", "use_type")]
    assert disposition["status"] == "conflict" and disposition["why"] == "transfer_link"
    assert _txn_by_key(world.remote, "csv:c1")["use_type"] is None
    # The other use_type edits still go through.
    assert _txn_by_key(world.remote, "csv:c2")["use_type"] == "Business"


# ---------------------------------------------------------------------------
# Overlaps
# ---------------------------------------------------------------------------


def _active_cents(db: Path) -> int:
    return int(_one(db, "SELECT COALESCE(SUM(amount_cents), 0) AS s FROM transactions WHERE is_active = 1")["s"])


def test_undecided_overlap_is_imported_quarantined_and_listed_by_compare(world: World, capsys) -> None:
    active_before = _active_cents(world.remote)
    preview = _replay(world, capsys)["data"]
    assert _candidate(preview, KEY_A[1])["decision"] == "undecided"
    assert preview["overlaps"]["quarantined_on_import"] == [KEY_A[1]]

    data = _commit(world, capsys)

    assert [(u["local_key"], u["remote_key"]) for u in data["overlaps"]["unresolved"]] == [(KEY_A[1], PLAID_COLLIDE)]
    replayed = _txn_by_key(world.remote, KEY_A[1])
    assert (replayed["is_active"], replayed["inactive_reason"]) == (0, "user")
    assert replayed["notes"].split("\n")[-1] == f"overlap_pending:{PLAID_COLLIDE}"
    assert _txn_by_key(world.remote, PLAID_COLLIDE)["is_active"] == 1
    # Every replayed row counts except the quarantined one, which the Plaid row already counts.
    imported = sum(r["amount_cents"] for r in _rows(world.local, "SELECT amount_cents FROM transactions WHERE dedupe_key LIKE 'pdf:%'"))
    assert _active_cents(world.remote) == active_before + imported - replayed["amount_cents"] + _edit_cents_delta(world)
    report = _compare(world)
    assert [(c["local_key"], c["remote_key"], c.get("unresolved")) for c in report["overlap_candidates"]] == [(KEY_A[1], PLAID_COLLIDE, "overlap_pending")]
    assert KEY_A[1] not in {e["key"] for e in report["edits_pending"]}


def _edit_cents_delta(world: World) -> int:
    """Active cents the edit set changes on common rows (csv:c4 is deactivated locally)."""
    return -int(_one(world.local, "SELECT amount_cents FROM transactions WHERE dedupe_key = 'csv:c4'")["amount_cents"])


def test_a_decision_on_a_fresh_delta_resolves_the_quarantine(world: World, capsys) -> None:
    _commit(world, capsys)
    with connect(world.local) as lconn, connect(world.remote) as rconn:
        world.delta.write_text(json.dumps(repl._compare_connections(lconn, rconn), default=str), encoding="utf-8")

    data = _commit(world, capsys, "--reject-overlap", KEY_A[1])

    assert _candidate(data, KEY_A[1])["decision"] == "keep_both"
    replayed = _txn_by_key(world.remote, KEY_A[1])
    assert (replayed["is_active"], replayed["inactive_reason"], replayed["removed_at"], replayed["notes"]) == (1, None, None, None)
    assert _compare(world)["overlap_candidates"] == []


def test_accept_overlap_keeps_the_replayed_row_and_it_adopts_the_plaid_identity(world: World, capsys) -> None:
    with connect(world.local) as conn:
        conn.execute("UPDATE transactions SET use_type = 'Business', notes = 'reviewed' WHERE dedupe_key = ?", (KEY_A[1],))
        conn.commit()
    with connect(world.local) as lconn, connect(world.remote) as rconn:
        world.delta.write_text(json.dumps(repl._compare_connections(lconn, rconn), default=str), encoding="utf-8")
    retired_id = _txn_by_key(world.remote, PLAID_COLLIDE)["id"]
    before = _counts(world.remote)
    preview = _replay(world, capsys, "--accept-overlap", KEY_A[1])["data"]
    assert preview["overlaps"]["merge"] == 1 and _candidate(preview, KEY_A[1])["survivor"] == "local"
    assert _counts(world.remote) == before

    data = _commit(world, capsys, "--accept-overlap", KEY_A[1])

    survivor = _txn_by_key(world.remote, KEY_A[1])
    retired = _one(world.remote, "SELECT * FROM transactions WHERE id = ?", (retired_id,))
    assert (survivor["is_active"], survivor["inactive_reason"], survivor["use_type"], survivor["notes"]) == (1, None, "Business", "reviewed")
    assert survivor["plaid_txn_id"] == PLAID_COLLIDE
    assert (retired["is_active"], retired["inactive_reason"], retired["plaid_txn_id"]) == (0, "dedup", None)
    assert retired["notes"].startswith(f"cross-format-dedup: kept {survivor['id']} (")
    assert _candidate(data, KEY_A[1])["kept"] == survivor["id"]


def test_keep_remote_retires_the_replayed_row_and_the_remote_row_inherits(world: World, capsys) -> None:
    with connect(world.local) as conn:
        conn.execute("UPDATE transactions SET category_id = ?, category_source = 'user' WHERE dedupe_key = ?", (CAT_FOOD, KEY_A[1]))
        conn.commit()
    with connect(world.local) as lconn, connect(world.remote) as rconn:
        world.delta.write_text(json.dumps(repl._compare_connections(lconn, rconn), default=str), encoding="utf-8")

    data = _commit(world, capsys, "--accept-overlap", f"{KEY_A[1]}={PLAID_COLLIDE}:keep-remote")

    kept = _txn_by_key(world.remote, PLAID_COLLIDE)
    replayed = _txn_by_key(world.remote, KEY_A[1])
    assert (kept["is_active"], kept["category_id"], kept["category_source"]) == (1, CAT_FOOD, "user")
    assert (replayed["is_active"], replayed["inactive_reason"]) == (0, "dedup")
    assert replayed["notes"] == f"cross-format-dedup: kept {kept['id']} (plaid)"
    assert _candidate(data, KEY_A[1])["inherited"] == ["category_id", "category_source"]
    assert data["overlaps"]["keep_remote"] == 1
    # A deliberate pending edit: the local row is active, the record ledger keeps the remote one.
    assert KEY_A[1] in {e["key"] for e in _compare(world)["edits_pending"]}
    assert _candidate(_commit(world, capsys, "--accept-overlap", f"{KEY_A[1]}={PLAID_COLLIDE}:keep-remote"), KEY_A[1])["decision"] == "already_merged"


def test_undoing_an_accepted_overlap_restores_the_quarantine(world: World, capsys) -> None:
    data = _commit(world, capsys, "--accept-overlap", KEY_A[1])
    (edits,) = [b for b in data["ledger_batches"] if b["op"] == "ledger.replay-delta.edits"]
    retired_id = _one(world.remote, "SELECT id FROM transactions WHERE inactive_reason = 'dedup'")["id"]

    _run(["ledger", "undo", edits["ledger_batch_id"], "--commit", "--reason", "r"], capsys)

    replayed = _txn_by_key(world.remote, KEY_A[1])
    assert (replayed["is_active"], replayed["inactive_reason"], replayed["plaid_txn_id"]) == (0, "user", None)
    assert replayed["notes"].split("\n")[-1] == f"overlap_pending:{PLAID_COLLIDE}"
    remote = _one(world.remote, "SELECT * FROM transactions WHERE id = ?", (retired_id,))
    assert (remote["is_active"], remote["plaid_txn_id"], remote["inactive_reason"]) == (1, PLAID_COLLIDE, None)


def test_reject_overlap_keeps_both_rows_active(world: World, capsys) -> None:
    data = _commit(world, capsys, "--reject-overlap", KEY_A[1])

    assert _candidate(data, KEY_A[1])["decision"] == "keep_both"
    assert data["overlaps"]["keep_both"] == 1 and data["overlaps"]["undecided"] == 0
    assert _txn_by_key(world.remote, KEY_A[1])["is_active"] == 1
    assert _txn_by_key(world.remote, PLAID_COLLIDE)["is_active"] == 1


def test_overlap_accepted_and_rejected_is_an_error(world: World, capsys) -> None:
    before = _counts(world.remote)
    _replay(world, capsys, "--accept-overlap", KEY_A[1], "--reject-overlap", KEY_A[1], expect_code=1)
    _replay(world, capsys, "--commit", "--reason", "r", "--accept-overlap", KEY_A[1], "--reject-overlap", KEY_A[1], expect_code=1)
    assert _counts(world.remote) == before


def test_accept_overlap_second_commit_reports_already_merged(world: World, capsys) -> None:
    _commit(world, capsys, "--accept-overlap", KEY_A[1])
    after_first = _counts(world.remote)

    second = _commit(world, capsys, "--accept-overlap", KEY_A[1])

    assert _candidate(second, KEY_A[1])["decision"] == "already_merged"
    assert second["would_change"] == 0 and second["ledger_batches"] == []
    assert _counts(world.remote) == after_first


# ---------------------------------------------------------------------------
# Plan hash
# ---------------------------------------------------------------------------


def test_expect_plan_with_matching_hash_commits(world: World, capsys) -> None:
    preview = _replay(world, capsys)["data"]
    data = _commit(world, capsys, "--expect-plan", preview["plan_hash"])
    assert data["ledger_batches"]


def test_expect_plan_with_stale_hash_errors_and_writes_nothing(world: World, capsys) -> None:
    preview = _replay(world, capsys)["data"]
    before = _counts(world.remote)
    rows_before = _rows(world.remote, "SELECT * FROM transactions ORDER BY id")

    stale = preview["plan_hash"][:-1] + ("0" if preview["plan_hash"][-1] != "0" else "1")
    _replay(world, capsys, "--commit", "--reason", "r", "--expect-plan", stale, expect_code=1)

    assert _counts(world.remote) == before
    assert _rows(world.remote, "SELECT * FROM transactions ORDER BY id") == rows_before


def test_plan_hash_changes_with_overlap_decision(world: World, capsys) -> None:
    plain = _replay(world, capsys)["data"]["plan_hash"]
    accepted = _replay(world, capsys, "--accept-overlap", KEY_A[1])["data"]["plan_hash"]
    assert plain != accepted
    _replay(world, capsys, "--commit", "--reason", "r", "--accept-overlap", KEY_A[1], "--expect-plan", plain, expect_code=1)


# ---------------------------------------------------------------------------
# Blocked batches
# ---------------------------------------------------------------------------


def _rewrite_delta(w: World, mutate) -> None:
    report = json.loads(w.delta.read_text(encoding="utf-8"))
    mutate(report)
    w.delta.write_text(json.dumps(report), encoding="utf-8")


def test_csv_batch_is_blocked_and_other_batches_still_replay(world: World, capsys) -> None:
    def add_csv(report: dict) -> None:
        report["local_only_batches"].append(
            {
                "id": "batch-csv",
                "source_type": "csv",
                "file_path": "/stmts/march.csv",
                "file_hash_sha256": "c" * 64,
                "bank_parser": None,
                "imported_count": 4,
                "id_collision": False,
                "transactions_linked_by": "unavailable",
                "transactions": [],
            }
        )

    _rewrite_delta(world, add_csv)
    before = _counts(world.remote)

    preview = _replay(world, capsys)["data"]
    assert _batch_status(preview)["batch-csv"] == "blocked"
    blocked = [b for b in preview["batches"] if b["id"] == "batch-csv"][0]
    assert blocked["reason"]

    data = _commit(world, capsys)

    assert _batch_status(data) == {"batch-a": "replay", "batch-b": "replay", "batch-csv": "blocked"}
    assert _rows(world.remote, "SELECT id FROM import_batches WHERE id = 'batch-csv'") == []
    assert _rows(world.remote, "SELECT id FROM import_batches WHERE file_hash_sha256 = ?", ("c" * 64,)) == []
    assert _counts(world.remote)["import_batches"] == before["import_batches"] + 2
    assert _txn_by_key(world.remote, KEY_A[0])["id"]


def test_batch_with_index_gap_is_blocked_and_imports_nothing(world: World, capsys) -> None:
    def drop_middle(report: dict) -> None:
        batch = next(b for b in report["local_only_batches"] if b["id"] == "batch-a")
        batch["transactions"] = [t for t in batch["transactions"] if not t["dedupe_key"].endswith(":1")]

    _rewrite_delta(world, drop_middle)

    data = _commit(world, capsys)

    assert _batch_status(data) == {"batch-a": "blocked", "batch-b": "replay"}
    assert [b for b in data["batches"] if b["id"] == "batch-a"][0]["reason"]
    assert _rows(world.remote, "SELECT id FROM import_batches WHERE id = 'batch-a'") == []
    assert _rows(world.remote, "SELECT id FROM transactions WHERE dedupe_key LIKE ?", (f"pdf:ai:{HASH_A}:%",)) == []
    assert len(_rows(world.remote, "SELECT id FROM transactions WHERE dedupe_key LIKE ?", (f"pdf:ai:{HASH_B}:%",))) == 2


def test_overlap_on_blocked_batch_is_not_replayed(world: World, capsys) -> None:
    def drop_middle(report: dict) -> None:
        batch = next(b for b in report["local_only_batches"] if b["id"] == "batch-a")
        batch["transactions"] = [t for t in batch["transactions"] if not t["dedupe_key"].endswith(":1")]

    _rewrite_delta(world, drop_middle)

    data = _commit(world, capsys, "--accept-overlap", KEY_A[1])

    assert _candidate(data, KEY_A[1])["decision"] == "not_replayed"
    assert _txn_by_key(world.remote, PLAID_COLLIDE)["is_active"] == 1


# ---------------------------------------------------------------------------
# MCP registry
# ---------------------------------------------------------------------------


def test_mcp_tool_is_registered_as_approval_gated_db_write() -> None:
    from finance_cli import mcp_server  # noqa: F401  (registers the tools)
    from finance_cli import tool_registry

    metadata = tool_registry.get("ledger_replay_delta")
    assert metadata is not None
    assert metadata.sync_behavior == "db_write"
    assert metadata.approval_required is True
    assert metadata.preview_arg == ("commit", False)

