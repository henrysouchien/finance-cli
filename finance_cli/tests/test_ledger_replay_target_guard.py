"""`ledger replay-delta` writes only into the pinned record ledger of the delta's tenant.

The refusal runs before the CLI's migrate-on-open, so a DB that is not the record ledger (nothing pinned,
the platform-default directory, an empty or missing file, no tenant marker, another tenant's ledger) or a
delta that does not name its replica's tenant leaves the DB byte-identical — no schema migration, no backup.
The MCP tool takes the same guard through the handler.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path

import pytest

from finance_cli import config, db
from finance_cli.__main__ import main
from finance_cli.db import connect
from finance_cli.ledger_replay import RecordLedgerTargetError, check_record_ledger_target, load_delta
from finance_cli.tests.test_ledger_replay_delta import World, _build_world


@pytest.fixture()
def world(tmp_path: Path, monkeypatch) -> World:
    w = _build_world(tmp_path / "w")
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    monkeypatch.delenv("FINANCE_CLI_DB", raising=False)
    monkeypatch.delenv("FINANCE_CLI_DATA_DIR", raising=False)
    return w


def _decoy(dir_path: Path) -> Path:
    """An old-schema DB (schema_version 79, no tenant marker) with an untouched backups/ directory."""
    dir_path.mkdir(parents=True, exist_ok=True)
    (dir_path / "backups").mkdir()
    (dir_path / "backups" / ".keep").write_text("")
    path = dir_path / "finance.db"
    conn = sqlite3.connect(path)
    conn.executescript(
        "CREATE TABLE schema_version (version INTEGER PRIMARY KEY, applied_at TEXT); INSERT INTO schema_version (version) VALUES (79);"
        "CREATE TABLE transactions (id TEXT PRIMARY KEY, amount_cents INTEGER);"
    )
    conn.commit()
    conn.close()
    return path


def _snapshot(path: Path) -> tuple[str, list[str], int]:
    version = sqlite3.connect(path).execute("SELECT MAX(version) FROM schema_version").fetchone()[0]
    return hashlib.sha256(path.read_bytes()).hexdigest(), sorted(p.name for p in (path.parent / "backups").iterdir()), int(version)


def _platform_default(monkeypatch, dir_path: Path) -> None:
    monkeypatch.setattr(config, "_platform_data_dir", lambda: dir_path)
    monkeypatch.setattr(db, "_platform_data_dir", lambda: dir_path)


def _run(argv: list[str], capsys) -> tuple[int, dict]:
    code = main(argv)
    return code, json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("flags", [(), ("--commit", "--reason", "x")], ids=["preview", "commit"])
def test_nothing_pinned_refuses_before_migrating_the_default_db(world: World, tmp_path: Path, monkeypatch, capsys, flags) -> None:
    decoy = _decoy(tmp_path / "platform")
    _platform_default(monkeypatch, decoy.parent)
    monkeypatch.setattr(config, "get_db_path", lambda: decoy)
    monkeypatch.setattr(db, "get_db_path", lambda: decoy)
    before = _snapshot(decoy)
    code, out = _run(["ledger", "replay-delta", str(world.delta), *flags], capsys)
    assert code == 1 and out["error_code"] == "replay_target_refused"
    assert "FINANCE_CLI_DB" in out["next_steps"][0]
    assert _snapshot(decoy) == before  # sha256, backups/ listing and schema_version all unchanged


def test_a_db_pinned_inside_the_platform_default_dir_is_refused(world: World, tmp_path: Path, monkeypatch, capsys) -> None:
    decoy = _decoy(tmp_path / "platform")
    _platform_default(monkeypatch, decoy.parent)
    monkeypatch.setenv("FINANCE_CLI_DB", str(decoy))
    before = _snapshot(decoy)
    code, out = _run(["ledger", "replay-delta", str(world.delta), "--commit", "--reason", "x"], capsys)
    assert code == 1 and out["error_code"] == "replay_target_refused"
    assert "platform-default" in out["error"]
    assert _snapshot(decoy) == before


def test_empty_or_missing_pinned_db_is_refused_and_never_created(world: World, tmp_path: Path, monkeypatch, capsys) -> None:
    empty = tmp_path / "empty" / "finance.db"
    empty.parent.mkdir()
    sqlite3.connect(empty).execute("CREATE TABLE t (x)").connection.commit()
    before = hashlib.sha256(empty.read_bytes()).hexdigest()
    monkeypatch.setenv("FINANCE_CLI_DB", str(empty))
    code, out = _run(["ledger", "replay-delta", str(world.delta)], capsys)
    assert code == 1 and out["error_code"] == "replay_target_refused" and "no transactions" in out["error"]
    assert hashlib.sha256(empty.read_bytes()).hexdigest() == before
    assert sorted(p.name for p in empty.parent.iterdir()) == ["finance.db"]

    missing = tmp_path / "empty" / "nope.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(missing))
    code, out = _run(["ledger", "replay-delta", str(world.delta)], capsys)
    assert code == 1 and out["error_code"] == "replay_target_refused"
    assert not missing.exists()


def test_a_populated_ledger_without_tenant_marker_is_refused(world: World, monkeypatch, capsys) -> None:
    with connect(world.remote) as conn:
        conn.execute("DELETE FROM tenant_marker")
        conn.commit()
    monkeypatch.setenv("FINANCE_CLI_DB", str(world.remote))
    code, out = _run(["ledger", "replay-delta", str(world.delta)], capsys)
    assert code == 1 and out["error_code"] == "replay_target_refused" and "tenant marker" in out["error"]


def test_the_pinned_record_ledger_passes_and_is_echoed(world: World, monkeypatch, capsys) -> None:
    monkeypatch.setenv("FINANCE_CLI_DB", str(world.remote))
    code, out = _run(["ledger", "replay-delta", str(world.delta)], capsys)
    assert code == 0
    target = out["data"]["target"]
    assert target["db_path"] == str(world.remote.resolve()) and target["tenant_id"] == "990099" and target["txn_total"] > 0
    assert target["env_source"] == "env:FINANCE_CLI_DB"


def test_handler_guard_covers_a_connection_to_an_empty_ledger(world: World, tmp_path: Path) -> None:
    """The MCP path reaches the handler with an open connection; the same owner refuses it."""
    empty = tmp_path / "scratch" / "finance.db"
    empty.parent.mkdir()
    db.initialize_database(empty)
    with connect(empty) as conn:
        with pytest.raises(RecordLedgerTargetError, match="no transactions"):
            check_record_ledger_target(delta=load_delta(world.delta), conn=conn)
    with connect(world.remote) as conn:
        assert check_record_ledger_target(delta=load_delta(world.delta), conn=conn)["tenant_id"] == "990099"
        with pytest.raises(RecordLedgerTargetError, match="belongs to tenant 990099"):
            check_record_ledger_target(delta={"replica": {"tenant_id": "990098"}}, conn=conn)


def test_an_encrypted_record_ledger_is_admitted(tmp_path: Path, monkeypatch) -> None:
    """SQLCipher ledgers are read through the project's connection layer (audit of 0a89bf09)."""
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    monkeypatch.setenv("FINANCE_CLI_REQUIRE_DB_ENCRYPTION", "require")
    monkeypatch.setattr(db.db_keys, "get_user_db_key", lambda _user_id, **_kwargs: b"\x11" * 32)
    path = tmp_path / "users" / "alice" / "finance.db"
    path.parent.mkdir(parents=True)
    db.initialize_database(path)
    with connect(path) as conn:
        conn.execute("INSERT OR REPLACE INTO tenant_marker (singleton, user_id) VALUES (1, 'alice')")
        conn.execute("INSERT INTO accounts (id, institution_name, account_name, account_type) VALUES ('a', 'B', 'C', 'checking')")
        conn.execute("INSERT INTO transactions (id, account_id, date, description, amount_cents, source) VALUES ('t1', 'a', '2026-01-01', 'X', -1, 'manual')")
        conn.commit()
    with pytest.raises(sqlite3.DatabaseError):  # the file really is encrypted for plain sqlite
        sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True).execute("SELECT COUNT(*) FROM transactions")
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    target = check_record_ledger_target(delta={"replica": {"tenant_id": "alice"}}, db_path=path)
    assert (target["txn_total"], target["tenant_id"]) == (1, "alice")
    with connect(path) as conn:
        assert check_record_ledger_target(delta={"replica": {"tenant_id": "alice"}}, conn=conn)["tenant_id"] == "alice"


def test_a_db_anywhere_under_the_platform_default_dir_is_refused(world: World, tmp_path: Path, monkeypatch, capsys) -> None:
    platform = tmp_path / "Platform"
    decoy = _decoy(platform / "users" / "1")
    _platform_default(monkeypatch, platform)
    before = _snapshot(decoy)
    for pinned in (decoy, Path(str(decoy).replace("Platform", "platform"))):
        if pinned != decoy and not pinned.exists():
            continue  # case-sensitive filesystem: the variant is simply a missing file
        monkeypatch.setenv("FINANCE_CLI_DB", str(pinned))
        code, out = _run(["ledger", "replay-delta", str(world.delta), "--commit", "--reason", "x"], capsys)
        assert code == 1 and out["error_code"] == "replay_target_refused" and "platform-default" in out["error"]
    assert _snapshot(decoy) == before


def test_a_pinned_file_that_is_not_a_ledger_gets_the_typed_refusal(world: World, tmp_path: Path, monkeypatch, capsys) -> None:
    junk = tmp_path / "junk" / "finance.db"
    junk.parent.mkdir()
    junk.write_bytes(b"not sqlite at all, just bytes " * 40)
    before = hashlib.sha256(junk.read_bytes()).hexdigest()
    monkeypatch.setenv("FINANCE_CLI_DB", str(junk))
    code, out = _run(["ledger", "replay-delta", str(world.delta), "--commit", "--reason", "x"], capsys)
    assert code == 1 and out["error_code"] == "replay_target_refused" and "cannot read a ledger" in out["error"]
    assert "FINANCE_CLI_DB" in out["next_steps"][0]
    assert hashlib.sha256(junk.read_bytes()).hexdigest() == before
    assert sorted(p.name for p in junk.parent.iterdir()) == ["finance.db"]


def _with_pending_migration(path: Path) -> tuple[int, dict[str, str], list[str]]:
    """Drop the newest schema_version row, so a migrate-on-open would write; return the ledger's state."""
    conn = sqlite3.connect(path)
    try:
        conn.execute("DELETE FROM schema_version WHERE version = (SELECT MAX(version) FROM schema_version)")
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()
    return _state(path)


def _state(path: Path) -> tuple[int, dict[str, str], list[str]]:
    """Schema version, sha256 of the ledger and its WAL/lock files, and the backups/ listing.

    ``-shm`` is SQLite's shared-memory WAL index, rewritten by any reader; it carries no ledger content.
    """
    conn = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)
    try:
        version = int(conn.execute("SELECT MAX(version) FROM schema_version").fetchone()[0])
    finally:
        conn.close()
    files = {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in path.parent.glob(f"{path.name}*")
        if p.is_file() and not p.name.endswith("-shm")
    }
    backups = path.parent / "backups"
    return version, files, sorted(p.name for p in backups.iterdir()) if backups.is_dir() else []


def _rewrite_delta(delta: Path, **replica: str) -> None:
    payload = json.loads(delta.read_text(encoding="utf-8"))
    if replica:
        payload["replica"] = {**payload["replica"], **replica}
    else:
        payload.pop("replica")
    delta.write_text(json.dumps(payload), encoding="utf-8")


@pytest.mark.parametrize("flags", [(), ("--commit", "--reason", "x")], ids=["preview", "commit"])
def test_another_tenants_ledger_is_refused_before_migrating_it(world: World, monkeypatch, capsys, flags) -> None:
    _rewrite_delta(world.delta, tenant_id="990098")
    before = _with_pending_migration(world.remote)
    monkeypatch.setenv("FINANCE_CLI_DB", str(world.remote))
    code, out = _run(["ledger", "replay-delta", str(world.delta), *flags], capsys)
    assert code == 1 and out["error_code"] == "replay_target_refused"
    assert "belongs to tenant 990099" in out["error"] and "tenant 990098's replica" in out["error"]
    assert _state(world.remote) == before


@pytest.mark.parametrize("flags", [(), ("--commit", "--reason", "x")], ids=["preview", "commit"])
def test_a_delta_without_its_replica_tenant_is_refused_before_migrating(world: World, monkeypatch, capsys, flags) -> None:
    _rewrite_delta(world.delta)
    before = _with_pending_migration(world.remote)
    monkeypatch.setenv("FINANCE_CLI_DB", str(world.remote))
    code, out = _run(["ledger", "replay-delta", str(world.delta), *flags], capsys)
    assert code == 1 and "re-run `cashnerd replication compare --delta-out`" in out["error"]
    assert _state(world.remote) == before
