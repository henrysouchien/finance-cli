"""db.private_ledger_file: ledgers are private without disturbing SQLite's locks or failing on files not ours."""

from __future__ import annotations

import gc
import logging
import os
import sqlite3
import stat
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace

import pytest

from finance_cli import db
from finance_cli.db import connect, initialize_database

_OTHER_PROCESS = textwrap.dedent(
    """
    import sqlite3, sys
    conn = sqlite3.connect(sys.argv[1], timeout=0.2, isolation_level=None)
    try:
        conn.execute("BEGIN IMMEDIATE")
    except sqlite3.OperationalError as exc:
        print("locked" if "locked" in str(exc) else f"error: {exc}")
    else:
        conn.execute("ROLLBACK")
        print("acquired")
    """
)


def _other_process_write_lock(db_path: Path) -> str:
    result = subprocess.run(
        [sys.executable, "-c", _OTHER_PROCESS, str(db_path)],
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    return result.stdout.strip()


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


@pytest.fixture
def ledger(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    db_path = tmp_path / "data" / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_USER_ID", "default")
    monkeypatch.delenv("CASHNERD_LOCAL_READONLY", raising=False)
    initialize_database(db_path)
    return db_path


@pytest.mark.parametrize("journal_mode", ["delete", "wal"])
def test_second_connect_keeps_the_first_connections_write_lock(ledger: Path, journal_mode: str) -> None:
    """A connection mid-transaction keeps its lock when the same process opens the ledger again."""
    if journal_mode == "delete":
        gc.collect()  # initialize_database leaves an unclosed connection; the mode switch needs it gone
        with sqlite3.connect(ledger) as switch:
            assert switch.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
        holder = sqlite3.connect(ledger, isolation_level=None)  # connect() would switch it to WAL
    else:
        holder = connect(ledger)
        holder.isolation_level = None
        assert holder.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    try:
        holder.execute("CREATE TABLE IF NOT EXISTS lock_probe (x INTEGER)")
        holder.execute("BEGIN IMMEDIATE")
        holder.execute("INSERT INTO lock_probe VALUES (1)")
        assert _other_process_write_lock(ledger) == "locked"

        if journal_mode == "delete":
            # connect() switches a rollback-journal ledger to WAL, which waits on the held lock and is
            # refused; the file is still opened (and private_ledger_file run) on the way there.
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                connect(ledger)
        else:
            second = connect(ledger)
            second.execute("SELECT COUNT(*) FROM transactions").fetchone()
            second.close()

        assert _other_process_write_lock(ledger) == "locked"
        holder.execute("COMMIT")
    finally:
        holder.close()
    assert _other_process_write_lock(ledger) == "acquired"


def test_private_ledger_is_not_touched_on_open(ledger: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert _mode(ledger) == 0o600
    chmods: list[str] = []
    monkeypatch.setattr(db.os, "chmod", lambda path, mode: chmods.append(str(path)))

    with connect(ledger) as conn:
        conn.execute("SELECT 1").fetchone()

    assert chmods == []


def test_new_ledger_is_created_private_under_a_wide_umask(tmp_path: Path) -> None:
    previous = os.umask(0o022)
    try:
        created = db.private_ledger_file(tmp_path / "new.db")
    finally:
        os.umask(previous)

    assert _mode(created) == 0o600
    assert sorted(p.name for p in tmp_path.iterdir()) == ["new.db"]


def _assert_opens_for_reading_unchanged(ledger: Path, caplog: pytest.LogCaptureFixture) -> None:
    db._UNNARROWABLE_REPORTED.discard(ledger.resolve())
    with caplog.at_level(logging.WARNING, logger="finance_cli.db"):
        for _ in range(2):
            with connect(ledger) as conn:
                assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0
    assert _mode(ledger) == 0o644
    reports = [r.getMessage() for r in caplog.records if "cannot be narrowed" in r.getMessage()]
    assert len(reports) == 1
    assert str(ledger.resolve()) in reports[0] and "mode 644" in reports[0]


def test_ledger_owned_by_another_uid_opens_as_is_and_is_reported_once(
    ledger: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    os.chmod(ledger, 0o644)
    other_uid = os.geteuid() + 1
    monkeypatch.setattr(db.os, "geteuid", lambda: other_uid)

    _assert_opens_for_reading_unchanged(ledger, caplog)


def test_ledger_on_read_only_filesystem_opens_as_is_and_is_reported_once(
    ledger: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    os.chmod(ledger, 0o644)
    monkeypatch.setattr(db.os, "statvfs", lambda _path: SimpleNamespace(f_flag=os.ST_RDONLY))
    monkeypatch.setattr(db.os, "chmod", lambda *_a: pytest.fail("chmod on a read-only filesystem"))

    _assert_opens_for_reading_unchanged(ledger, caplog)


def test_offline_read_only_start_opens_and_reads(ledger: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``cashnerd start --offline-readonly`` opens the ledger query_only; narrowing is metadata, not a write."""
    os.chmod(ledger, 0o644)
    monkeypatch.setenv("CASHNERD_LOCAL_READONLY", "1")

    with connect(ledger) as conn:
        assert conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] == 0
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            conn.execute(
                "INSERT INTO transactions (id, date, description, amount_cents, source, is_active) "
                "VALUES ('x', '2026-11-29', 'X', -1, 'manual', 1)"
            )

    assert _mode(ledger) == 0o600
