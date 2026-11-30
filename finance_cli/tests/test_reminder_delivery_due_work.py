"""Reminder job selection/publish SQL against a fake PG cursor (no PostgreSQL needed).

The fake interprets exactly the job's two inline statements over an in-memory
``users`` + ``due_work_index`` model, so the 20-user / 2-due selection and the
post-delivery upsert are checked without a database server.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from finance_cli.db import connect as real_connect, initialize_database
from finance_cli.scripts import reminder_delivery_job as job
from finance_cli.scripts.reminder_delivery_job import ReminderDeliverySettings, run_delivery
from finance_cli.user_provisioning import ensure_tenant_marker, user_db_path

UTC = timezone.utc
NOW = datetime(2026, 10, 23, 12, 0, tzinfo=UTC)


def _norm(sql: str) -> str:
    return " ".join(sql.split())


class _PgState:
    def __init__(self) -> None:
        self.users: dict[int, dict[str, Any]] = {}
        self.index: dict[int, dict[str, Any]] = {}  # reminder rows keyed by user id
        self.events: list[tuple[str, Any]] = []
        self.connections_opened = 0
        self.connections_closed = 0


class _Cursor:
    def __init__(self, state: _PgState) -> None:
        self._state = state
        self._rows: list[dict[str, Any]] = []

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        normalized = _norm(sql)
        if normalized == _norm(job._SELECT_DUE_SQL):
            (now,) = params
            self._state.events.append(("select", now))
            rows = []
            for uid, user in sorted(self._state.users.items()):
                if user["deleted_at"] is not None:
                    continue
                row = self._state.index.get(uid)
                unindexed_ok = row is None and user["storage_mode"] != "private_runtime"
                due = row is not None and row["next_due_at"] is not None and row["next_due_at"] <= now
                if unindexed_ok or due:
                    rows.append(
                        {
                            "user_id": uid,
                            "storage_mode": user["storage_mode"],
                            "current_revision": 0 if row is None else row["current_revision"],
                        }
                    )
            self._rows = rows
            return
        if normalized == _norm(job._UPSERT_NEXT_DUE_SQL):
            user_id, next_due_at, revision, guard = params
            self._state.events.append(("upsert", user_id))
            row = self._state.index.get(user_id)
            if row is None:
                self._state.index[user_id] = {"next_due_at": next_due_at, "current_revision": revision}
            elif row["current_revision"] == guard:
                row["next_due_at"] = next_due_at
            self._rows = []
            return
        raise AssertionError(f"unexpected SQL: {normalized}")

    def fetchall(self) -> list[dict[str, Any]]:
        return self._rows


class _Connection:
    def __init__(self, state: _PgState) -> None:
        self._state = state
        state.connections_opened += 1

    def cursor(self) -> _Cursor:
        return _Cursor(self._state)

    def commit(self) -> None:
        return None

    def close(self) -> None:
        self._state.connections_closed += 1


@pytest.fixture()
def pg(monkeypatch) -> _PgState:
    state = _PgState()
    monkeypatch.setattr(job, "_postgres_connect", lambda database_url: _Connection(state))
    return state


def _add_user(pg: _PgState, uid: int, mode: str, next_due_at: datetime | None | str = "absent", revision: int = 0) -> None:
    pg.users[uid] = {"storage_mode": mode, "deleted_at": None}
    if next_due_at != "absent":
        pg.index[uid] = {"next_due_at": next_due_at, "current_revision": revision}


def _provision(data_root: Path, uid: int) -> None:
    initialize_database(user_db_path(data_root, uid))
    ensure_tenant_marker(data_root=data_root, user_id=uid)


def _instrument(monkeypatch, pg: _PgState) -> list[str]:
    opened: list[str] = []

    def counting_connect(*args, **kwargs):
        opened.append(str(kwargs["expected_user_id"]))
        pg.events.append(("open", str(kwargs["expected_user_id"])))
        return real_connect(*args, **kwargs)

    monkeypatch.setattr(job, "connect", counting_connect)
    return opened


def test_twenty_users_two_due_selects_and_opens_exactly_the_two(pg, tmp_path, monkeypatch) -> None:
    data_root = tmp_path / "users"
    for uid in range(1, 19):
        _add_user(pg, uid, "private_runtime", NOW + timedelta(hours=3))
    for uid in (19, 20):
        _add_user(pg, uid, "local", NOW - timedelta(minutes=1), revision=4)
        _provision(data_root, uid)
    opened = _instrument(monkeypatch, pg)

    summary = run_delivery(
        settings=ReminderDeliverySettings(data_root=data_root, database_url="postgresql://fake"),
        now=NOW.replace(tzinfo=None),
    )

    assert summary.user_count == 2
    assert summary.processed_users == 2
    assert summary.deferred_private_runtime == 0
    assert opened == ["19", "20"]
    assert pg.events[0] == ("select", NOW)


def test_upsert_runs_after_delivery_with_the_next_pending_time(pg, tmp_path, monkeypatch) -> None:
    data_root = tmp_path / "users"
    _add_user(pg, 7, "local", NOW - timedelta(minutes=1), revision=9)
    _provision(data_root, 7)
    with real_connect(user_db_path(data_root, 7), expected_user_id="7") as conn:
        conn.execute(
            "INSERT INTO reminders (id, kind, title, body, due_at, channel) "
            "VALUES ('later', 'custom', 't', 'b', '2026-10-23 12:05:00', 'telegram')"
        )
        conn.commit()
    _instrument(monkeypatch, pg)

    run_delivery(
        settings=ReminderDeliverySettings(data_root=data_root, database_url="postgresql://fake"),
        now=NOW.replace(tzinfo=None),
    )

    assert [event for event in pg.events if event[0] != "select"] == [("open", "7"), ("upsert", 7)]
    assert pg.index[7] == {"next_due_at": datetime(2026, 10, 23, 12, 5, tzinfo=UTC), "current_revision": 9}
    assert pg.connections_opened == pg.connections_closed == 2  # one select, one publish


def test_far_future_reminder_is_capped_at_the_fifteen_minute_recheck(pg, tmp_path, monkeypatch) -> None:
    # A reminder created through web routes after this run must not wait for next week's time.
    data_root = tmp_path / "users"
    _add_user(pg, 6, "local", NOW - timedelta(minutes=1), revision=2)
    _provision(data_root, 6)
    with real_connect(user_db_path(data_root, 6), expected_user_id="6") as conn:
        conn.execute(
            "INSERT INTO reminders (id, kind, title, body, due_at, channel) "
            "VALUES ('next-week', 'custom', 't', 'b', '2026-10-30 08:15:00', 'telegram')"
        )
        conn.commit()
    _instrument(monkeypatch, pg)

    run_delivery(
        settings=ReminderDeliverySettings(data_root=data_root, database_url="postgresql://fake"),
        now=NOW.replace(tzinfo=None),
    )

    assert pg.index[6]["next_due_at"] == NOW + timedelta(minutes=15)


def test_local_user_with_an_alert_rule_is_rechecked_within_fifteen_minutes(pg, tmp_path, monkeypatch) -> None:
    data_root = tmp_path / "users"
    _add_user(pg, 8, "remote", NOW - timedelta(minutes=1))
    _provision(data_root, 8)
    with real_connect(user_db_path(data_root, 8), expected_user_id="8") as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, balance_current_cents, is_active) "
            "VALUES ('chk', 'Bank', 'Checking', 'checking', 100000, 1)"
        )
        conn.commit()
        from finance_cli import account_alerts

        account_alerts.set_low_balance_alert(conn, account_id="chk", threshold_cents=50_000)
    _instrument(monkeypatch, pg)

    run_delivery(
        settings=ReminderDeliverySettings(data_root=data_root, database_url="postgresql://fake"),
        now=NOW.replace(tzinfo=None),
        dry_run=False,
    )

    assert pg.index[8]["next_due_at"] == NOW + timedelta(minutes=15)


def test_nothing_pending_publishes_the_fifteen_minute_recheck(pg, tmp_path, monkeypatch) -> None:
    data_root = tmp_path / "users"
    _add_user(pg, 9, "local", NOW - timedelta(minutes=1))
    _provision(data_root, 9)
    _instrument(monkeypatch, pg)

    run_delivery(
        settings=ReminderDeliverySettings(data_root=data_root, database_url="postgresql://fake"),
        now=NOW.replace(tzinfo=None),
    )

    assert pg.index[9]["next_due_at"] == NOW + timedelta(minutes=15)


def test_due_private_runtime_is_deferred_and_unindexed_non_private_is_backfilled(pg, tmp_path, monkeypatch) -> None:
    data_root = tmp_path / "users"
    _add_user(pg, 1, "private_runtime", NOW - timedelta(minutes=1))  # due, edge scheduler wakes it
    _add_user(pg, 2, "private_runtime")  # unindexed: its runtime publishes the row
    _add_user(pg, 3, "local")  # unindexed: one-time backfill
    _provision(data_root, 3)
    pg.users[4] = {"storage_mode": "local", "deleted_at": NOW}  # deleted: never selected
    opened = _instrument(monkeypatch, pg)

    summary = run_delivery(
        settings=ReminderDeliverySettings(data_root=data_root, database_url="postgresql://fake"),
        now=NOW.replace(tzinfo=None),
    )

    assert summary.deferred_private_runtime == 1
    assert summary.user_count == 1
    assert opened == ["3"]
    assert 3 in pg.index and pg.index[3]["next_due_at"] == NOW + timedelta(minutes=15)
    assert pg.index[1]["next_due_at"] == NOW - timedelta(minutes=1)
    assert 2 not in pg.index and 4 not in pg.index


def test_dry_run_publishes_nothing(pg, tmp_path, monkeypatch) -> None:
    data_root = tmp_path / "users"
    _add_user(pg, 5, "local", NOW - timedelta(minutes=1))
    _provision(data_root, 5)
    _instrument(monkeypatch, pg)

    run_delivery(
        settings=ReminderDeliverySettings(data_root=data_root, database_url="postgresql://fake"),
        now=NOW.replace(tzinfo=None),
        dry_run=True,
    )

    assert not [event for event in pg.events if event[0] == "upsert"]
    assert pg.index[5]["next_due_at"] == NOW - timedelta(minutes=1)


def test_a_failed_publish_is_counted_and_does_not_stop_the_run(pg, tmp_path, monkeypatch) -> None:
    data_root = tmp_path / "users"
    for uid in (5, 6):
        _add_user(pg, uid, "local", NOW - timedelta(minutes=1))
        _provision(data_root, uid)
    _instrument(monkeypatch, pg)

    def failing_publish(settings, user_id, next_due_at, revision):
        if user_id == "5":
            raise RuntimeError("pg down")
        pg.index[int(user_id)]["next_due_at"] = next_due_at

    monkeypatch.setattr(job, "_publish_next_due", failing_publish)

    summary = run_delivery(
        settings=ReminderDeliverySettings(data_root=data_root, database_url="postgresql://fake"),
        now=NOW.replace(tzinfo=None),
    )

    assert summary.processed_users == 2
    assert summary.index_errors == 1
    assert pg.index[6]["next_due_at"] == NOW + timedelta(minutes=15)
