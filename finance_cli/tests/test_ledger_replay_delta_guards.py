"""Guards for the repaired `ledger replay-delta` behaviours (consumer-visible invariants).

The baseline behaviours live in ``test_ledger_replay_delta.py``; this file pins the audit repairs:
split families, importer-refusal prediction, multi-candidate overlaps, category_source carry,
is_active lifecycle edits, plan-hash content binding, remote overlap guards, one-backup commits,
all-or-nothing commits, lifecycle carry, and the MCP uploads-dir guard.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from finance_cli import db as db_module
from finance_cli.categorizer import match_transaction, normalize_description
from finance_cli.db import connect
from finance_cli.ledger_replay import load_delta, replay_delta
from finance_cli.local_runtime import replication as repl
from finance_cli.tests.test_ledger_replay_delta import (
    CAT_FOOD,
    HASH_A,
    HASH_B,
    KEY_A,
    KEY_B,
    PARSER,
    PLAID_COLLIDE,
    PLAID_FREE,
    World,
    _batch_status,
    _build_world,
    _candidate,
    _commit,
    _compare,
    _counts,
    _dispositions,
    _one,
    _replay,
    _rewrite_delta,
    _rows,
    _txn,
    _txn_by_key,
)

PLAID_COLLIDE_2 = "plaid-collide-2"


@pytest.fixture()
def world(tmp_path: Path, monkeypatch) -> World:
    w = _build_world(tmp_path)
    monkeypatch.setenv("FINANCE_CLI_DB", str(w.remote))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    return w


def _regen(w: World) -> None:
    """Rewrite the delta from the current state of both ledgers."""
    with connect(w.local) as lconn, connect(w.remote) as rconn:
        w.delta.write_text(json.dumps(repl._compare_connections(lconn, rconn), default=str), encoding="utf-8")


def _all_txns(db: Path) -> list[dict]:
    return _rows(db, "SELECT * FROM transactions ORDER BY id")


def _batch_entry(data: dict, batch_id: str) -> dict:
    (found,) = [b for b in data["batches"] if b["id"] == batch_id]
    return found


# ---------------------------------------------------------------------------
# D1: a split family inside a batch blocks that batch only
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "mutation",
    [
        {"is_active": 0, "inactive_reason": "split_parent"},
        {"split_group_id": "grp-1"},
    ],
    ids=["split_parent", "split_group_id"],
)
def test_split_family_row_blocks_its_batch_and_nothing_from_it_imports(world: World, capsys, mutation: dict) -> None:
    def mutate(report: dict) -> None:
        batch = next(b for b in report["local_only_batches"] if b["id"] == "batch-b")
        batch["transactions"][0].update(mutation)

    _rewrite_delta(world, mutate)
    before = _counts(world.remote)

    preview = _replay(world, capsys)["data"]
    assert _batch_status(preview) == {"batch-a": "replay", "batch-b": "blocked"}
    assert "split" in _batch_entry(preview, "batch-b")["reason"].lower()
    assert _counts(world.remote) == before

    data = _commit(world, capsys)

    assert _batch_status(data) == _batch_status(preview)
    assert _batch_entry(data, "batch-b")["reason"] == _batch_entry(preview, "batch-b")["reason"]
    assert _rows(world.remote, "SELECT id FROM import_batches WHERE id = 'batch-b'") == []
    assert _rows(world.remote, "SELECT id FROM import_batches WHERE file_hash_sha256 = ?", (HASH_B,)) == []
    assert _rows(world.remote, "SELECT id FROM transactions WHERE dedupe_key LIKE ?", (f"pdf:ai:{HASH_B}:%",)) == []
    # The other batch still replays.
    assert len(_rows(world.remote, "SELECT id FROM transactions WHERE dedupe_key LIKE ?", (f"pdf:ai:{HASH_A}:%",))) == 3
    assert _one(world.remote, "SELECT id FROM import_batches WHERE id = 'batch-a'")


# ---------------------------------------------------------------------------
# D4: importer refusal is predicted in preview
# ---------------------------------------------------------------------------


def test_importer_content_hash_refusal_blocks_batch_in_preview_and_commit_succeeds(world: World, capsys) -> None:
    content_hash = "e" * 64
    _rewrite_delta(
        world,
        lambda report: next(b for b in report["local_only_batches"] if b["id"] == "batch-b").update(content_hash_sha256=content_hash),
    )
    with connect(world.remote) as conn:
        conn.execute(
            """
            INSERT INTO import_batches (id, source_type, file_path, file_hash_sha256, content_hash_sha256, bank_parser,
                                        extracted_count, imported_count, account_id)
            VALUES ('remote-dup', 'pdf', '/stmts/dup.pdf', ?, ?, ?, 2, 2, 'acct-b')
            """,
            ("d" * 64, content_hash, PARSER),
        )
        conn.commit()
    before = _counts(world.remote)

    preview = _replay(world, capsys)["data"]
    assert _batch_status(preview) == {"batch-a": "replay", "batch-b": "blocked"}
    assert _counts(world.remote) == before

    data = _commit(world, capsys)

    assert _batch_status(data) == {"batch-a": "replay", "batch-b": "blocked"}
    assert _one(world.remote, "SELECT id FROM import_batches WHERE id = 'batch-a'")
    assert len(_rows(world.remote, "SELECT id FROM transactions WHERE dedupe_key LIKE ?", (f"pdf:ai:{HASH_A}:%",))) == 3
    assert _rows(world.remote, "SELECT id FROM transactions WHERE dedupe_key LIKE ?", (f"pdf:ai:{HASH_B}:%",)) == []
    assert _rows(world.remote, "SELECT id FROM import_batches WHERE id = 'batch-b'") == []
    assert _counts(world.remote)["import_batches"] == before["import_batches"] + 1


def test_a_second_batch_with_a_content_hash_this_delta_already_imports_is_blocked_in_preview(world: World, capsys) -> None:
    content_hash = "f" * 64

    def same_content(report: dict) -> None:
        for batch in report["local_only_batches"]:
            batch["content_hash_sha256"] = content_hash

    _rewrite_delta(world, same_content)
    before = _counts(world.remote)

    preview = _replay(world, capsys)["data"]
    assert _batch_status(preview) == {"batch-a": "replay", "batch-b": "blocked"}
    assert _batch_entry(preview, "batch-b")["reason"].startswith("duplicate_content_hash_in_delta")
    assert _counts(world.remote) == before

    data = _commit(world, capsys)

    assert _batch_status(data) == _batch_status(preview)
    assert _one(world.remote, "SELECT id FROM import_batches WHERE id = 'batch-a'")
    assert _rows(world.remote, "SELECT id FROM transactions WHERE dedupe_key LIKE ?", (f"pdf:ai:{HASH_B}:%",)) == []
    assert _counts(world.remote)["import_batches"] == before["import_batches"] + 1


# ---------------------------------------------------------------------------
# D5: one local row, two remote candidates
# ---------------------------------------------------------------------------


@pytest.fixture()
def two_candidates(world: World) -> World:
    with connect(world.remote) as conn:
        _txn(conn, "remote-collide-2", plaid=PLAID_COLLIDE_2, account_id="acct-a", date="2026-02-02", amount_cents=-1001, source="plaid")
        conn.commit()
    _regen(world)
    report = json.loads(world.delta.read_text(encoding="utf-8"))
    assert sorted(c["remote_key"] for c in report["overlap_candidates"] if c["local_key"] == KEY_A[1]) == [PLAID_COLLIDE, PLAID_COLLIDE_2]
    return world


def _quarantined(w: World, *remote_keys: str) -> None:
    replayed = _txn_by_key(w.remote, KEY_A[1])
    assert (replayed["is_active"], replayed["inactive_reason"]) == (0, "user")
    assert [line for line in (replayed["notes"] or "").split("\n") if line.startswith("overlap_pending:")] == [f"overlap_pending:{k}" for k in remote_keys]


def test_accept_overlap_without_remote_key_is_refused_with_several_candidates(two_candidates: World, capsys) -> None:
    w = two_candidates
    before, rows_before = _counts(w.remote), _all_txns(w.remote)

    _replay(w, capsys, "--accept-overlap", KEY_A[1], expect_code=1)
    _replay(w, capsys, "--commit", "--reason", "r", "--accept-overlap", KEY_A[1], expect_code=1)

    assert _counts(w.remote) == before and _all_txns(w.remote) == rows_before


def test_undecided_row_with_several_candidates_carries_a_marker_per_candidate(two_candidates: World, capsys) -> None:
    w = two_candidates

    data = _commit(w, capsys)

    _quarantined(w, PLAID_COLLIDE, PLAID_COLLIDE_2)
    assert sorted(u["remote_key"] for u in data["overlaps"]["unresolved"]) == [PLAID_COLLIDE, PLAID_COLLIDE_2]
    assert sorted(c["remote_key"] for c in _compare(w)["overlap_candidates"] if c.get("unresolved")) == [PLAID_COLLIDE, PLAID_COLLIDE_2]


def test_accept_overlap_with_remote_key_merges_into_that_candidate_once(two_candidates: World, capsys) -> None:
    w = two_candidates
    chosen = _txn_by_key(w.remote, PLAID_COLLIDE_2)

    data = _commit(w, capsys, "--accept-overlap", f"{KEY_A[1]}={PLAID_COLLIDE_2}")

    entries = {c["remote_key"]: c for c in data["overlaps"]["candidates"] if c["local_key"] == KEY_A[1]}
    assert entries[PLAID_COLLIDE_2]["decision"] == "merge"
    assert entries[PLAID_COLLIDE]["decision"] == "not_chosen"
    assert "kept" not in entries[PLAID_COLLIDE]

    survivor = _txn_by_key(w.remote, KEY_A[1])
    assert (survivor["is_active"], survivor["notes"], survivor["plaid_txn_id"]) == (1, None, PLAID_COLLIDE_2)
    assert entries[PLAID_COLLIDE_2]["kept"] == survivor["id"]
    retired = _one(w.remote, "SELECT * FROM transactions WHERE id = ?", (chosen["id"],))
    assert (retired["is_active"], retired["inactive_reason"], retired["plaid_txn_id"]) == (0, "dedup", None)
    assert _txn_by_key(w.remote, PLAID_COLLIDE)["is_active"] == 1
    assert [r["id"] for r in _rows(w.remote, "SELECT id FROM transactions WHERE inactive_reason = 'dedup'")] == [chosen["id"]]


@pytest.mark.parametrize(
    "decision",
    [
        ("--accept-overlap", f"{KEY_A[1]}={PLAID_FREE}"),  # real remote row, but not a candidate of this local row
        ("--accept-overlap", f"{KEY_A[1]}=no-such-remote"),
        ("--accept-overlap", "not-a-candidate-key"),
        ("--accept-overlap", f"{KEY_B[0]}={PLAID_COLLIDE}"),  # a replayed row that has no candidates
        ("--reject-overlap", "not-a-candidate-key"),
    ],
    ids=["remote-not-a-candidate", "remote-unknown", "local-unknown", "local-without-candidates", "reject-unknown"],
)
def test_overlap_decision_naming_a_non_candidate_is_an_error(two_candidates: World, capsys, decision: tuple[str, str]) -> None:
    w = two_candidates
    before = _counts(w.remote)
    rows_before = _all_txns(w.remote)

    _replay(w, capsys, *decision, expect_code=1)
    _replay(w, capsys, "--commit", "--reason", "r", *decision, expect_code=1)

    assert _counts(w.remote) == before
    assert _all_txns(w.remote) == rows_before


# ---------------------------------------------------------------------------
# D6: category_source is carried even when the importer already assigned the same category id
# ---------------------------------------------------------------------------


def test_user_category_source_wins_over_vendor_memory_with_same_category(world: World, capsys) -> None:
    description = "JOES DINER"
    with connect(world.local) as conn:
        conn.execute(
            "UPDATE transactions SET description = ?, category_id = ?, category_source = 'user' WHERE dedupe_key = ?",
            (description, CAT_FOOD, KEY_B[0]),
        )
        conn.commit()
    with connect(world.remote) as conn:
        conn.execute(
            "INSERT INTO vendor_memory (id, description_pattern, category_id, use_type) VALUES ('vm-joes', ?, ?, 'Any')",
            (normalize_description(description), CAT_FOOD),
        )
        conn.commit()
        # The record ledger's own matcher resolves this description to the same category id via vendor_memory.
        match = match_transaction(conn, description)
        assert match is not None
        assert (match.category_id, match.category_source, match.category_rule_id) == (CAT_FOOD, "vendor_memory", "vm-joes")
    _regen(world)

    _commit(world, capsys)

    row = _txn_by_key(world.remote, KEY_B[0])
    assert row["category_id"] == CAT_FOOD
    assert row["category_source"] == "user"
    assert row["category_rule_id"] is None
    pending = [e for e in _compare(world)["edits_pending"] if e["key"] == KEY_B[0]]
    assert all("category_source" not in e["fields"] for e in pending), pending


# ---------------------------------------------------------------------------
# D7: is_active edits and their lifecycle columns
# ---------------------------------------------------------------------------


def test_deactivation_edit_sets_user_lifecycle_columns(world: World, capsys) -> None:
    before = _txn_by_key(world.remote, "csv:c4")
    assert before["is_active"] == 1 and before["inactive_reason"] is None and before["removed_at"] is None

    data = _commit(world, capsys)

    assert _dispositions(data)[("csv:c4", "is_active")]["status"] == "apply"
    row = _txn_by_key(world.remote, "csv:c4")
    assert row["is_active"] == 0
    assert row["inactive_reason"] == "user"
    assert row["removed_at"] is not None


def _reactivation_world(w: World) -> None:
    """Rows inactive on the record ledger but active locally (a local 0→1 edit), one per remote lifecycle state."""
    remote_inactive = {
        "split-parent": {"inactive_reason": "split_parent"},
        "split-child": {"inactive_reason": "plaid_removed", "parent_transaction_id": "r-parent"},
        "has-children": {"inactive_reason": "plaid_removed"},
        "user": {"inactive_reason": "user"},
        "plaid-removed": {"inactive_reason": "plaid_removed", "removed_at": "2026-01-01 00:00:00"},
        "no-reason": {"inactive_reason": None, "removed_at": "2026-01-01 00:00:00"},
    }
    for db, remote_side in ((w.remote, True), (w.local, False)):
        with connect(db) as conn:
            _txn(conn, "r-parent", key="csv:r-parent", date="2026-04-01", amount_cents=-7001)
            for n, (name, fields) in enumerate(remote_inactive.items()):
                extra = {"is_active": 0, **fields} if remote_side else {}
                _txn(conn, f"r-{name}", key=f"csv:r-{name}", date=f"2026-04-{n + 2:02d}", amount_cents=-7100 - n, **extra)
            conn.commit()
    with connect(w.remote) as conn:
        _txn(conn, "r-child-of-has-children", key="split:r-has-children:g:a", date="2026-04-20", amount_cents=-7300, parent_transaction_id="r-has-children")
        conn.commit()
    _regen(w)


@pytest.mark.parametrize(
    ("name", "why"),
    [
        ("split-parent", "split_family"),
        ("split-child", "split_family"),
        ("has-children", "split_family"),
        ("user", "reactivation_blocked"),
        # Plaid removed it on the record ledger (e.g. a pending charge since posted under a new id): reviving the
        # older local copy would count that charge twice.
        ("plaid-removed", "provider_removed"),
    ],
)
def test_reactivation_edit_is_a_conflict_and_leaves_the_row_untouched(world: World, capsys, name: str, why: str) -> None:
    _reactivation_world(world)
    key = f"csv:r-{name}"
    before = _txn_by_key(world.remote, key)
    assert before["is_active"] == 0

    data = _commit(world, capsys)

    disposition = _dispositions(data)[(key, "is_active")]
    assert disposition["status"] == "conflict" and disposition["why"] == why
    assert _txn_by_key(world.remote, key) == before


def test_reactivation_of_an_unprotected_inactive_row_clears_lifecycle_columns(world: World, capsys) -> None:
    _reactivation_world(world)
    key = "csv:r-no-reason"
    before = _txn_by_key(world.remote, key)
    assert before["is_active"] == 0 and before["inactive_reason"] is None and before["removed_at"] is not None

    data = _commit(world, capsys)

    assert _dispositions(data)[(key, "is_active")]["status"] == "apply"
    row = _txn_by_key(world.remote, key)
    assert row["is_active"] == 1
    assert row["inactive_reason"] is None
    assert row["removed_at"] is None


# ---------------------------------------------------------------------------
# D8: the plan hash binds content
# ---------------------------------------------------------------------------


def test_plan_hash_binds_delta_row_content(world: World, capsys) -> None:
    old = _replay(world, capsys)["data"]["plan_hash"]
    assert _replay(world, capsys)["data"]["plan_hash"] == old  # deterministic

    def bump(report: dict) -> None:
        batch = next(b for b in report["local_only_batches"] if b["id"] == "batch-a")
        batch["transactions"][0]["amount_cents"] -= 1

    _rewrite_delta(world, bump)
    new = _replay(world, capsys)["data"]["plan_hash"]
    assert new != old

    before = _counts(world.remote)
    rows_before = _all_txns(world.remote)
    _replay(world, capsys, "--commit", "--reason", "r", "--expect-plan", old, expect_code=1)
    assert _counts(world.remote) == before
    assert _all_txns(world.remote) == rows_before


def test_plan_hash_differs_between_accept_and_reject_overlap(world: World, capsys) -> None:
    accepted = _replay(world, capsys, "--accept-overlap", KEY_A[1])["data"]["plan_hash"]
    rejected = _replay(world, capsys, "--reject-overlap", KEY_A[1])["data"]["plan_hash"]
    assert accepted != rejected


# ---------------------------------------------------------------------------
# D3: one backup per commit, even with --reuse-backup-minutes 0
# ---------------------------------------------------------------------------


def test_commit_with_reuse_backup_zero_takes_exactly_one_backup(world: World, capsys, monkeypatch) -> None:
    calls: list[str] = []
    real_backup = db_module.backup_database

    def counting_backup(*args, **kwargs):
        # A backup taken inside the write transaction is the hang (conn.backup() waits on the open
        # transaction forever); refuse it here instead of hanging the suite.
        conn = kwargs.get("conn") or (args[0] if args else None)
        assert conn is None or not conn.in_transaction, "backup_database called inside the replay transaction"
        path = real_backup(*args, **kwargs)
        calls.append(str(path))
        return path

    monkeypatch.setattr(db_module, "backup_database", counting_backup)
    data = _commit(world, capsys, "--reuse-backup-minutes", "0")

    ops = sorted(b["op"] for b in data["ledger_batches"])
    assert ops == ["ledger.replay-delta.batch", "ledger.replay-delta.batch", "ledger.replay-delta.edits"]
    ids = [b["ledger_batch_id"] for b in data["ledger_batches"]]
    paths = {r["backup_path"] for r in _rows(world.remote, f"SELECT backup_path FROM ledger_batches WHERE id IN ({','.join('?' for _ in ids)})", tuple(ids))}
    assert len(paths) == 1 and None not in paths
    assert paths == {data["backup_path"]}
    assert len(calls) == 1


# ---------------------------------------------------------------------------
# Rollback: a failure mid-commit persists nothing
# ---------------------------------------------------------------------------


class _Boom(RuntimeError):
    pass


def test_failure_mid_commit_rolls_everything_back(world: World, monkeypatch) -> None:
    import finance_cli.ledger_replay as replay_module

    real_record = replay_module.record_batch
    calls = {"n": 0}

    def flaky_record(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            raise _Boom("injected failure on the second ledger batch")
        return real_record(*args, **kwargs)

    monkeypatch.setattr(replay_module, "record_batch", flaky_record)
    before = _counts(world.remote)
    rows_before = _all_txns(world.remote)

    with connect(world.remote) as conn:
        with pytest.raises(_Boom):
            replay_delta(conn, load_delta(world.delta), commit=True, reason="replay local work")

    assert calls["n"] == 2
    assert _counts(world.remote) == before
    assert _all_txns(world.remote) == rows_before
    assert _rows(world.remote, "SELECT id FROM import_batches WHERE id IN ('batch-a', 'batch-b')") == []


# ---------------------------------------------------------------------------
# Carry fields: a carried deactivation brings its lifecycle columns along
# ---------------------------------------------------------------------------


def test_carried_deactivation_carries_inactive_reason_and_removed_at(world: World, capsys) -> None:
    with connect(world.local) as conn:
        conn.execute(
            "UPDATE transactions SET is_active = 0, inactive_reason = 'plaid_removed', removed_at = '2026-02-20 10:30:00', notes = 'local note' WHERE dedupe_key = ?",
            (KEY_B[1],),
        )
        conn.commit()
    _regen(world)

    _commit(world, capsys)

    row = _txn_by_key(world.remote, KEY_B[1])
    assert row["is_active"] == 0
    assert row["inactive_reason"] == "plaid_removed"
    assert row["removed_at"] == "2026-02-20 10:30:00"
    assert row["notes"] == "local note"
    untouched = _txn_by_key(world.remote, KEY_B[0])
    assert untouched["is_active"] == 1 and untouched["inactive_reason"] is None and untouched["removed_at"] is None


# ---------------------------------------------------------------------------
# MCP: the delta file must live in the uploads dir outside local mode
# ---------------------------------------------------------------------------


def test_mcp_delta_file_must_be_inside_uploads_dir(world: World, tmp_path: Path, monkeypatch) -> None:
    from finance_cli import mcp_server

    uploads = tmp_path / "uploads"
    uploads.mkdir()
    monkeypatch.setattr(mcp_server, "current_local_mode", lambda: False)
    monkeypatch.setattr(mcp_server, "_get_uploads_dir", lambda: uploads.resolve())

    outside = world.delta
    assert uploads.resolve() not in outside.resolve().parents
    with pytest.raises(ValueError, match="uploads"):
        mcp_server._validate_upload_path(str(outside))
    # The registered tool wraps the ValueError into an error envelope instead of letting it escape.
    refused = mcp_server.ledger_replay_delta(delta_file=str(outside))
    assert refused["status"] == "error"
    assert refused["error_class"] == "ValueError"
    assert "uploads" in refused["error"]

    inside = uploads / "delta.json"
    inside.write_text(outside.read_text(encoding="utf-8"), encoding="utf-8")
    before = _counts(world.remote)
    result = mcp_server.ledger_replay_delta(delta_file=str(inside))

    assert result["data"]["dry_run"] is True
    assert _batch_status(result["data"]) == {"batch-a": "replay", "batch-b": "replay"}
    assert _counts(world.remote) == before


# ---------------------------------------------------------------------------
# Audit of 769dfc47: hash stable across seconds, no takeover of orphan rows, preview guards before import,
# any non-rejected transfer link protects
# ---------------------------------------------------------------------------


def test_plan_hash_is_stable_across_wall_clock_seconds_with_a_deactivation(world: World, capsys, monkeypatch) -> None:
    """csv:c4 is a 1→0 edit, which stamps removed_at at commit time; the stamp must not enter the hash."""
    import finance_cli.ledger_replay as replay_mod
    from datetime import datetime, timezone

    class Clock:
        now = datetime(2026, 10, 23, 12, 0, 0, tzinfo=timezone.utc)

        @classmethod
        def tick(cls, seconds: int) -> None:
            from datetime import timedelta

            cls.now += timedelta(seconds=seconds)

    class FakeDatetime(datetime):
        @classmethod
        def now(cls, tz=None):  # noqa: D401 - datetime API
            return Clock.now if tz is None else Clock.now.astimezone(tz)

    monkeypatch.setattr(replay_mod, "datetime", FakeDatetime)
    first = _replay(world, capsys)["data"]["plan_hash"]
    Clock.tick(61)
    second = _replay(world, capsys)["data"]["plan_hash"]
    assert first == second
    Clock.tick(61)
    data = _commit(world, capsys, "--expect-plan", first)
    assert data["would_change"] > 0 and data["ledger_batches"]
    assert _txn_by_key(world.remote, "csv:c4")["removed_at"] == "2026-10-23 12:02:02"


def test_orphan_rows_in_the_batch_namespace_block_it_and_are_never_recorded(world: World, capsys) -> None:
    orphan_key = f"pdf:ai:{HASH_A}:7"
    with connect(world.remote) as conn:
        _txn(conn, "remote-orphan", key=orphan_key, account_id="acct-a", date="2026-02-09", amount_cents=-77, source="pdf_import")
        conn.commit()
    _regen(world)
    assert _batch_status(_replay(world, capsys)["data"])["batch-a"] == "blocked"

    data = _commit(world, capsys)
    assert _batch_status(data) == {"batch-a": "blocked", "batch-b": "replay"}
    assert _rows(world.remote, "SELECT id FROM transactions WHERE dedupe_key = ?", (orphan_key,)) == [{"id": "remote-orphan"}]
    assert _rows(world.remote, "SELECT row_pk FROM ledger_batch_rows WHERE row_pk = 'remote-orphan'") == []
    namespace = _rows(world.remote, "SELECT dedupe_key FROM transactions WHERE dedupe_key LIKE ?", (f"pdf:ai:{HASH_A}:%",))
    assert namespace == [{"dedupe_key": orphan_key}]  # nothing from batch-a was imported


@pytest.mark.parametrize("hazard", ["inactive", "transfer_review"])
def test_preview_reports_remote_side_merge_conflicts_before_the_local_row_exists(world: World, capsys, hazard: str) -> None:
    with connect(world.remote) as conn:
        remote = conn.execute("SELECT id FROM transactions WHERE plaid_txn_id = ?", (PLAID_COLLIDE,)).fetchone()
        if hazard == "inactive":
            conn.execute("UPDATE transactions SET is_active = 0, inactive_reason = 'plaid_removed' WHERE id = ?", (remote["id"],))
        else:
            conn.execute(
                "INSERT INTO transfer_links (id, kind, status, leg_a_txn_id, amount_cents) VALUES ('link-r', 'own_account', 'review', ?, 1001)",
                (remote["id"],),
            )
        conn.commit()
    _regen(world)
    remote_before = _txn_by_key(world.remote, PLAID_COLLIDE)
    preview = _replay(world, capsys, "--accept-overlap", KEY_A[1])["data"]
    previewed = _candidate(preview, KEY_A[1])
    assert previewed["decision"] == "conflict" and previewed["why"] == ("remote_inactive" if hazard == "inactive" else "transfer_link")
    assert preview["overlaps"]["merge"] == 0

    data = _commit(world, capsys, "--accept-overlap", KEY_A[1], "--expect-plan", preview["plan_hash"])
    committed = _candidate(data, KEY_A[1])
    assert (committed["decision"], committed["why"]) == (previewed["decision"], previewed["why"])
    assert data["overlaps"]["merge"] == 0
    assert [u["why"] for u in data["overlaps"]["unresolved"]] == [previewed["why"]]
    _quarantined(world, PLAID_COLLIDE)
    assert _txn_by_key(world.remote, PLAID_COLLIDE) == remote_before
    assert _rows(world.remote, "SELECT id FROM transactions WHERE inactive_reason = 'dedup'") == []
