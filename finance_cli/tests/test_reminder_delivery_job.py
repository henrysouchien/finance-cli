from __future__ import annotations

from argparse import Namespace
from contextlib import contextmanager
from datetime import datetime
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from finance_cli import account_alerts
from finance_cli.commands import reminder_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.scripts import reminder_delivery_job
from finance_cli.user_provisioning import ensure_tenant_marker, user_db_path


def test_reminder_delivery_job_processes_local_user_dry_run(tmp_path: Path, monkeypatch) -> None:
    data_root = tmp_path / "users"
    user_id = "1"
    db_path = user_db_path(data_root, user_id)
    initialize_database(db_path)
    ensure_tenant_marker(data_root=data_root, user_id=user_id)

    with connect(db_path, expected_user_id=user_id) as conn:
        conn.execute(
            """
            INSERT INTO accounts (
                id, institution_name, account_name, account_type, balance_current_cents, is_active
            ) VALUES ('card-zero', 'Promo Bank', 'Zero', 'credit_card', 0, 1)
            """
        )
        conn.execute(
            """
            INSERT INTO accounts (
                id, institution_name, account_name, account_type, balance_current_cents, is_active
            ) VALUES ('card-paydown', 'High Bank', 'Rewards', 'credit_card', 0, 1)
            """
        )
        conn.commit()
        reminder_cmd.handle_card_rotation_set(
            Namespace(
                zero_apr_account_id="card-zero",
                paydown_account_id="card-paydown",
                intro_apr_end_date="2026-05-16",
                avg_monthly_spend_cents=50_000,
                estimated_interest_saved_cents=7_500,
                channel="telegram",
                days_before=7,
                dry_run=False,
            ),
            conn,
        )
        conn.execute(
            """
            INSERT INTO accounts (
                id, institution_name, account_name, account_type, balance_current_cents, is_active
            ) VALUES ('checking-1', 'Test Bank', 'Checking', 'checking', 40000, 1)
            """
        )
        conn.commit()
        account_alerts.set_low_balance_alert(
            conn,
            account_id="checking-1",
            threshold_cents=50_000,
        )

    monkeypatch.setattr(reminder_delivery_job.storage_mode, "default_session_manager", lambda: None)
    monkeypatch.setattr(
        reminder_delivery_job.storage_mode,
        "storage_mode_for_user",
        lambda _user_id, *, session_manager=None: "local",
    )
    summary = reminder_delivery_job.run_delivery(
        settings=reminder_delivery_job.ReminderDeliverySettings(data_root=data_root, database_url=""),
        user_id=user_id,
        now=datetime.fromisoformat("2026-05-09T10:00:00"),
        dry_run=True,
    )

    assert summary.user_count == 1
    assert summary.processed_users == 1
    assert summary.error_users == 0
    assert summary.due_reminders == 1
    assert summary.preview_reminders == 1
    assert summary.checked_account_alerts == 1
    assert summary.preview_account_alerts == 1


@pytest.mark.parametrize("use_default_manager", [False, True])
def test_reminder_delivery_job_skips_private_runtime_before_ledger_access(
    tmp_path: Path, monkeypatch, use_default_manager: bool
) -> None:
    data_root = tmp_path / "users"
    user_id = "1"
    db_path = user_db_path(data_root, user_id)
    initialize_database(db_path)
    ensure_tenant_marker(data_root=data_root, user_id=user_id)
    manager = object()
    lookups: list[tuple[str, object]] = []

    def private_runtime_mode(current_user_id, *, session_manager=None):
        lookups.append((current_user_id, session_manager))
        return "private_runtime"

    def unexpected_ledger_access(*_args, **_kwargs):
        raise AssertionError("private-runtime users must not open a local ledger")

    monkeypatch.setattr(reminder_delivery_job.storage_mode, "default_session_manager", lambda: manager)
    monkeypatch.setattr(
        reminder_delivery_job.storage_mode, "storage_mode_for_user", private_runtime_mode
    )
    monkeypatch.setattr(reminder_delivery_job, "connect", unexpected_ledger_access)

    summary = reminder_delivery_job.run_delivery(
        settings=reminder_delivery_job.ReminderDeliverySettings(data_root=data_root, database_url=""),
        user_id=user_id,
        now=datetime.fromisoformat("2026-05-09T10:00:00"),
        dry_run=True,
        storage_session_manager=None if use_default_manager else manager,
    )

    assert lookups == [(user_id, manager)]
    assert summary.user_count == 1
    assert summary.processed_users == 0
    assert summary.skipped_users == 1
    assert summary.deferred_private_runtime == 1
    assert summary.error_users == 0
    assert summary.due_reminders == 0
    assert summary.checked_account_alerts == 0


@pytest.mark.parametrize("existing_db", [False, True])
@pytest.mark.parametrize("failure_source", ["lookup", "manager"])
def test_reminder_lookup_failure_never_opens_ledger_and_continues(
    tmp_path: Path, monkeypatch, capsys, existing_db: bool, failure_source: str
) -> None:
    data_root = tmp_path / "users"
    failed_path = user_db_path(data_root, "1")
    if existing_db:
        initialize_database(failed_path)
        ensure_tenant_marker(data_root=data_root, user_id="1")
    good_path = user_db_path(data_root, "2")
    initialize_database(good_path)
    ensure_tenant_marker(data_root=data_root, user_id="2")
    before = failed_path.read_bytes() if existing_db else None
    storage_modes = reminder_delivery_job.storage_mode
    storage_modes.clear_storage_mode_cache()
    lookups: list[str] = []

    class Manager:
        @contextmanager
        def get_db_session(self):
            def execute(_query, params):
                lookups.append(str(params[0]))
                if str(params[0]) == "1":
                    raise RuntimeError("pg unreachable")

            yield SimpleNamespace(cursor=lambda: SimpleNamespace(
                execute=execute, fetchone=lambda: {"storage_mode": "local"}
            ))

    manager = Manager()
    manager_calls: list[None] = []

    def default_manager():
        manager_calls.append(None)
        if failure_source == "manager" and len(manager_calls) == 1:
            raise storage_modes.StorageModeLookupUnavailable("manager unavailable")
        return manager

    monkeypatch.setattr(storage_modes, "default_session_manager", default_manager)
    monkeypatch.setattr(
        reminder_delivery_job,
        "_select_users",
        lambda *_args: reminder_delivery_job.DueSelection(
            user_ids=["1", "2"], revisions={}, deferred_private_runtime=0
        ),
    )
    connect_user = reminder_delivery_job.connect
    opened: list[Path] = []

    def record_connect(*args, **kwargs):
        opened.append(kwargs["db_path"])
        return connect_user(*args, **kwargs)

    monkeypatch.setattr(reminder_delivery_job, "connect", record_connect)
    try:
        summary = reminder_delivery_job.run_delivery(
            settings=reminder_delivery_job.ReminderDeliverySettings(
                data_root=data_root, database_url=""
            ),
            now=datetime.fromisoformat("2026-05-09T10:00:00"),
            dry_run=True,
        )
    finally:
        storage_modes.clear_storage_mode_cache()

    assert opened == [good_path]
    assert (summary.user_count, summary.processed_users, summary.skipped_users, summary.error_users) == (2, 1, 0, 1)
    assert failed_path.exists() is existing_db
    if existing_db:
        assert failed_path.read_bytes() == before
    errors = [
        json.loads(line) for line in capsys.readouterr().out.splitlines()
        if json.loads(line)["event"] == "reminder_delivery_user_error"
    ]
    assert [(row["user_id"], row["error_type"]) for row in errors] == [
        ("1", "StorageModeLookupUnavailable")
    ]
