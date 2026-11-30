from __future__ import annotations

from contextlib import contextmanager
import json
from types import SimpleNamespace

import pytest

from finance_cli import __main__ as cli_main
from finance_cli import db, storage_mode
from finance_cli.commands import ops_cmd


class _FakeConn:
    def __init__(self) -> None:
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.closed = True

    def execute(self, *_args, **_kwargs):
        return None

    def commit(self) -> None:
        return None


def test_ops_commands_skip_single_user_cli_db_bootstrap(monkeypatch, capsys) -> None:
    def fail_default_db(*_args, **_kwargs):
        raise AssertionError("ops command should not open the default CLI database")

    def fake_reseed(args, conn):
        assert conn is None
        assert args.user == "42"
        return {
            "data": {"results": []},
            "summary": {"users": 0, "reseeded": 0},
            "cli_report": "ok",
        }

    monkeypatch.setattr(cli_main, "initialize_database", fail_default_db)
    monkeypatch.setattr(cli_main, "connect", fail_default_db)
    monkeypatch.setattr(cli_main.ops_cmd, "handle_plan_caps_reseed", fake_reseed)

    code = cli_main.main(["ops", "plan-caps-reseed", "--user", "42", "--format", "json"])

    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "success"
    assert payload["command"] == "ops.plan-caps-reseed"


def test_connect_user_db_uses_expected_user_id(monkeypatch, tmp_path) -> None:
    settings = ops_cmd.OpsSettings(
        data_root=tmp_path / "users",
        database_url="postgres://example/db",
    )
    calls: list[tuple[str, object]] = []

    def fake_connect(db_path, **kwargs):
        calls.append(("connect", db_path, kwargs))
        return _FakeConn()

    monkeypatch.setattr(ops_cmd, "connect", fake_connect)

    with ops_cmd._connect_user_db(settings, "42"):
        pass

    assert calls[0][0] == "connect"
    assert calls[0][1] == tmp_path / "users" / "42" / "finance.db"
    assert calls[0][2]["expected_user_id"] == "42"
    assert calls[0][2]["busy_timeout"] == 5000


def test_plan_caps_reseed_all_users_skips_private_runtime_user(monkeypatch, tmp_path) -> None:
    settings = ops_cmd.OpsSettings(
        data_root=tmp_path / "users",
        database_url="postgres://example/db",
    )
    args = SimpleNamespace(all_users=True)
    opened_users: list[str] = []

    def fail_connect_user_db(_settings, user_id):
        opened_users.append(str(user_id))
        raise AssertionError("private runtime ledger must never be opened")

    monkeypatch.setattr(ops_cmd, "load_ops_settings", lambda: settings)
    monkeypatch.setattr(
        ops_cmd,
        "_fetch_all_users",
        lambda _settings: [{
            "id": "42",
            "tier": "paid",
            "lifetime_deal": False,
            "stripe_price_id": None,
            "storage_mode": "private_runtime",
        }],
    )
    monkeypatch.setattr(ops_cmd, "_connect_user_db", fail_connect_user_db)

    result = ops_cmd.handle_plan_caps_reseed(args, None)

    assert opened_users == []
    assert result["summary"] == {"users": 1, "reseeded": 0}
    assert result["data"]["results"] == [
        {"user_id": "42", "status": "skipped", "reason": "private_runtime"},
    ]


def test_plan_caps_reseed_reports_missing_local_db(monkeypatch, tmp_path) -> None:
    settings = ops_cmd.OpsSettings(
        data_root=tmp_path / "users",
        database_url="postgres://example/db",
    )
    args = SimpleNamespace(all_users=False, user="42")

    def fail_connect_user_db(*_args, **_kwargs):
        raise AssertionError("local missing DB should be reported before opening")

    monkeypatch.setattr(ops_cmd, "load_ops_settings", lambda: settings)
    monkeypatch.setattr(
        ops_cmd,
        "_fetch_user",
        lambda _settings, user_id: {
            "id": user_id,
            "tier": "paid",
            "lifetime_deal": False,
            "stripe_price_id": None,
            "storage_mode": "local",
        },
    )
    monkeypatch.setattr(ops_cmd, "_connect_user_db", fail_connect_user_db)

    result = ops_cmd.handle_plan_caps_reseed(args, None)

    assert result["summary"] == {"users": 1, "reseeded": 0}
    assert result["data"]["results"][0]["status"] == "missing_db"


@pytest.mark.parametrize("all_users", [False, True])
def test_plan_caps_reseed_lookup_failure_is_per_user_without_ledger_access(
    monkeypatch, tmp_path, all_users: bool
) -> None:
    settings = ops_cmd.OpsSettings(
        data_root=tmp_path / "users",
        database_url="postgres://example/db",
    )
    storage_mode.clear_storage_mode_cache()
    monkeypatch.setattr(storage_mode, "default_session_manager", lambda: None)
    paths = {
        user_id: ops_cmd.user_db_path(settings.data_root, user_id)
        for user_id in ("1", "2")
    }
    for user_id, path in paths.items():
        db.initialize_database(path)
        with db.connect(path) as conn:
            conn.execute(
                "INSERT OR REPLACE INTO tenant_marker (singleton, user_id) VALUES (1, ?)",
                (user_id,),
            )
            conn.commit()
    before = paths["1"].read_bytes()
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
    monkeypatch.setattr(storage_mode, "default_session_manager", lambda: manager)
    monkeypatch.setattr(ops_cmd, "load_ops_settings", lambda: settings)
    users = [
        {
            "id": user_id, "tier": "paid", "lifetime_deal": False,
            "stripe_price_id": None, "storage_mode": "local",
        }
        for user_id in ("1", "2")
    ]
    monkeypatch.setattr(ops_cmd, "_fetch_all_users", lambda _settings: users)
    monkeypatch.setattr(ops_cmd, "_fetch_user", lambda _settings, _user_id: users[0])
    opened: list[object] = []
    open_plaintext = db._open_plaintext_connection

    def record_open(path, **kwargs):
        opened.append(path)
        return open_plaintext(path, **kwargs)

    monkeypatch.setattr(db, "_open_plaintext_connection", record_open)
    try:
        result = ops_cmd.handle_plan_caps_reseed(
            SimpleNamespace(all_users=all_users, user="1"), None
        )
    finally:
        storage_mode.clear_storage_mode_cache()

    assert opened == ([paths["2"]] if all_users else [])
    assert lookups == (["1", "2"] if all_users else ["1"])
    assert paths["1"].read_bytes() == before
    results = result["data"]["results"]
    assert results[0]["user_id"] == "1"
    assert results[0]["status"] == "error"
    assert results[0]["error_type"] == "StorageModeLookupUnavailable"
    assert result["summary"] == {
        "users": 2 if all_users else 1, "reseeded": 1 if all_users else 0
    }
    if all_users:
        assert results[1]["user_id"] == "2"
        assert results[1]["status"] == "reseeded"
