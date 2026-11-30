from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from finance_cli import storage_mode


@pytest.fixture(autouse=True)
def _clear_mode_cache():
    storage_mode.clear_storage_mode_cache()
    yield
    storage_mode.clear_storage_mode_cache()


class Manager:
    def __init__(self, row=None, *, failure=None, failure_stage="session"):
        self.row = row
        self.failure = failure
        self.failure_stage = failure_stage
        self.lookups = 0

    @contextmanager
    def get_db_session(self):
        self.lookups += 1
        if self.failure is not None and self.failure_stage == "session":
            raise self.failure
        yield SimpleNamespace(cursor=lambda: self)

    def execute(self, query, params):
        assert "SELECT storage_mode FROM users" in query
        assert params == ("42",)
        if self.failure is not None and self.failure_stage == "query":
            raise self.failure

    def fetchone(self):
        if self.failure is not None and self.failure_stage == "fetch":
            raise self.failure
        return self.row


@pytest.mark.parametrize("failure_stage", ["session", "query", "fetch"])
def test_configured_lookup_failure_is_not_cached(failure_stage, caplog):
    failure = ConnectionError("PostgreSQL unavailable")
    manager = Manager(failure=failure, failure_stage=failure_stage)

    for _ in range(2):
        with pytest.raises(storage_mode.StorageModeLookupUnavailable) as caught:
            storage_mode.storage_mode_for_user("42", session_manager=manager, now=100)
        assert caught.value.__cause__ is failure
        assert storage_mode._storage_mode_cache == {}
    assert manager.lookups == 2
    records = [record for record in caplog.records if record.name == storage_mode.__name__]
    assert len(records) == 2
    assert all("fallback=local" not in record.message for record in records)


@pytest.mark.parametrize("database_url", [None, "", "   "])
def test_no_pg_configuration_is_local_without_constructing_default_manager(monkeypatch, database_url):
    from app_platform.db.session import SessionManager

    if database_url is None:
        monkeypatch.delenv("DATABASE_URL", raising=False)
    else:
        monkeypatch.setenv("DATABASE_URL", database_url)
    # A lazy SessionManager exists in a VM too; constructing one does not
    # establish PG availability and entering its session would raise ValueError.
    pool_lookups = []

    def unavailable_pool():
        pool_lookups.append(True)
        raise ValueError("DATABASE_URL is not set")

    manager = SessionManager(pool_getter=unavailable_pool)
    constructed = []

    def default_manager(cls):
        constructed.append(True)
        return manager

    monkeypatch.setattr(SessionManager, "_get_default_manager", classmethod(default_manager))
    assert storage_mode.default_session_manager() is None
    assert storage_mode.storage_mode_for_user("42") == "local"
    assert constructed == []
    assert pool_lookups == []
    assert storage_mode._storage_mode_cache == {}


def test_explicit_none_is_local_even_when_pg_is_configured(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://configured.invalid/cashnerd")
    manager = Manager({"storage_mode": "private_runtime"})
    monkeypatch.setattr(storage_mode, "default_session_manager", lambda: manager)
    assert storage_mode.storage_mode_for_user("42", session_manager=manager) == "private_runtime"
    assert storage_mode.storage_mode_for_user("42", session_manager=None) == "local"
    assert manager.lookups == 1


@pytest.mark.parametrize("mode", ["private_runtime", "local"])
def test_modes_are_cached_until_ttl_then_fail_closed(mode):
    manager = Manager({"storage_mode": mode})
    start = 100.0
    expiry = start + storage_mode.STORAGE_MODE_CACHE_TTL_SECONDS
    assert storage_mode.storage_mode_for_user(42, session_manager=manager, now=start) == mode
    manager.failure = ConnectionError("pool exhausted")
    assert storage_mode.storage_mode_for_user("42", session_manager=manager, now=expiry - 0.01) == mode
    assert manager.lookups == 1
    for now in (expiry, expiry + 1):
        with pytest.raises(storage_mode.StorageModeLookupUnavailable):
            storage_mode.storage_mode_for_user("42", session_manager=manager, now=now)
    assert manager.lookups == 3
    manager.failure = None
    manager.row = {"storage_mode": "local" if mode == "private_runtime" else "private_runtime"}
    assert storage_mode.storage_mode_for_user("42", session_manager=manager, now=expiry + 2) == manager.row["storage_mode"]
    assert manager.lookups == 4


@pytest.mark.parametrize("row", [
    {"storage_mode": "remote"},
    {"storage_mode": "migrating"},
    {"storage_mode": "replaying"},
    ("REMOTE",),
    None,
])
def test_legacy_rows_read_as_local_but_lookup_errors_do_not(row):
    manager = Manager(row)
    assert storage_mode.storage_mode_for_user("42", session_manager=manager, now=100) == "local"
    storage_mode.invalidate_storage_mode("42")
    manager.failure = ConnectionError("connection lost")
    with pytest.raises(storage_mode.StorageModeLookupUnavailable):
        storage_mode.storage_mode_for_user("42", session_manager=manager, now=101)


def test_configured_default_manager_lookup_failure_is_not_absence(monkeypatch):
    from app_platform.db.session import SessionManager

    monkeypatch.setenv("DATABASE_URL", "postgresql://configured.invalid/cashnerd")
    manager = Manager(failure=ValueError("invalid PostgreSQL pool configuration"))
    monkeypatch.setattr(SessionManager, "_get_default_manager", classmethod(lambda cls: manager))
    assert storage_mode.default_session_manager() is manager
    with pytest.raises(storage_mode.StorageModeLookupUnavailable):
        storage_mode.storage_mode_for_user("42")
    assert manager.lookups == 1
    assert storage_mode._storage_mode_cache == {}
