from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path

import pytest

from finance_cli import storage_mode
from finance_cli.db import SCHEMA_VERSION, connect, initialize_database
from finance_cli.scripts import migrate_user_dbs_job
from finance_cli.user_provisioning import user_db_path


@pytest.fixture(autouse=True)
def _isolated_storage_modes(monkeypatch):
    storage_mode.clear_storage_mode_cache()
    monkeypatch.setattr(storage_mode, "default_session_manager", lambda: None)
    yield
    storage_mode.clear_storage_mode_cache()


def _init_user_db(data_root: Path, user_id: str) -> Path:
    db_path = user_db_path(data_root, user_id)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    initialize_database(db_path)
    with connect(db_path) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO tenant_marker (singleton, user_id) VALUES (1, ?)",
            (user_id,),
        )
        conn.commit()
    return db_path


def test_user_db_migration_job_applies_pending_migration(tmp_path: Path) -> None:
    data_root = tmp_path / "users"
    db_path = _init_user_db(data_root, "1")
    with connect(db_path, expected_user_id="1") as conn:
        conn.execute("DROP TABLE telegram_link_attempts")
        conn.execute("DELETE FROM schema_version WHERE version = 62")
        conn.commit()

    summary = migrate_user_dbs_job.run_user_db_migrations(
        settings=migrate_user_dbs_job.UserDbMigrationSettings(data_root=data_root),
    )

    assert summary.user_count == 1
    assert summary.processed_users == 1
    assert summary.migrated_users == 1
    assert summary.error_users == 0
    with connect(db_path, expected_user_id="1") as conn:
        version = conn.execute("SELECT MAX(version) FROM schema_version").fetchone()[0]
        table = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'telegram_link_attempts'"
        ).fetchone()
        marker = conn.execute("SELECT user_id FROM tenant_marker WHERE singleton = 1").fetchone()[0]
    assert version == SCHEMA_VERSION
    assert table is not None
    assert marker == "1"


def test_user_db_migration_job_uses_per_user_paths_not_cli_default(tmp_path: Path, monkeypatch) -> None:
    data_root = tmp_path / "users"
    _init_user_db(data_root, "1")
    default_db = tmp_path / "default-cli" / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(default_db))
    monkeypatch.setenv("FINANCE_WEB_DATA_ROOT", str(data_root))

    summary = migrate_user_dbs_job.run_user_db_migrations(
        settings=migrate_user_dbs_job.load_settings(),
    )

    assert summary.processed_users == 1
    assert summary.error_users == 0
    assert not default_db.exists()


def test_user_db_migration_job_missing_single_user_db_is_skipped(tmp_path: Path) -> None:
    data_root = tmp_path / "users"

    summary = migrate_user_dbs_job.run_user_db_migrations(
        settings=migrate_user_dbs_job.UserDbMigrationSettings(data_root=data_root),
        user_id="missing",
    )

    assert summary.user_count == 1
    assert summary.processed_users == 0
    assert summary.skipped_users == 1
    assert summary.error_users == 0


def test_user_db_migration_job_migrates_pg_local_user(monkeypatch, tmp_path: Path) -> None:
    data_root = tmp_path / "users"
    db_path = _init_user_db(data_root, "42")
    with connect(db_path, expected_user_id="42") as conn:
        conn.execute("DROP TABLE telegram_link_attempts")
        conn.execute("DELETE FROM schema_version WHERE version = 62")
        conn.commit()
    settings = migrate_user_dbs_job.UserDbMigrationSettings(
        data_root=data_root,
        database_url="postgres://example/db",
    )
    manager = _StorageModes({"42": "local"})
    monkeypatch.setattr(
        migrate_user_dbs_job,
        "_fetch_pg_user_records",
        lambda _settings, _user_id=None: [{"user_id": "42"}],
    )

    summary = migrate_user_dbs_job.run_user_db_migrations(
        settings=settings,
        storage_session_manager=manager,
    )

    assert (summary.user_count, summary.processed_users, summary.migrated_users) == (1, 1, 1)
    assert (summary.skipped_users, summary.error_users) == (0, 0)
    assert manager.lookups == ["42"]
    with connect(db_path, expected_user_id="42") as conn:
        assert conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'telegram_link_attempts'"
        ).fetchone() is not None


def test_user_db_migration_job_reports_missing_pg_local_db(monkeypatch, tmp_path: Path) -> None:
    data_root = tmp_path / "users"
    settings = migrate_user_dbs_job.UserDbMigrationSettings(
        data_root=data_root,
        database_url="postgres://example/db",
    )

    monkeypatch.setattr(
        migrate_user_dbs_job,
        "_fetch_pg_user_records",
        lambda _settings, _user_id=None: [{"user_id": "42"}],
    )

    summary = migrate_user_dbs_job.run_user_db_migrations(settings=settings)

    assert summary.user_count == 1
    assert summary.processed_users == 0
    assert summary.skipped_users == 1
    assert summary.error_users == 0
    assert not user_db_path(data_root, "42").exists()


class _StorageModes:
    """Read-only PostgreSQL storage-mode lookup."""

    def __init__(self, modes: dict[str, str | Exception]) -> None:
        self.modes = modes
        self.lookups: list[str] = []

    @contextmanager
    def get_db_session(self):
        manager = self

        class Cursor:
            row = None

            def execute(self, query, params=()):
                assert " ".join(query.split()) == "SELECT storage_mode FROM users WHERE id::text = %s"
                user_id = str(params[0])
                manager.lookups.append(user_id)
                mode = manager.modes[user_id]
                if isinstance(mode, Exception):
                    raise mode
                self.row = {"storage_mode": mode}

            def fetchone(self):
                return self.row

        class Connection:
            def cursor(self):
                return Cursor()

        yield Connection()


@pytest.mark.parametrize("use_default_manager", [False, True])
@pytest.mark.parametrize("existing_db", [False, True])
def test_user_db_migration_job_skips_private_runtime_users(
    tmp_path: Path, monkeypatch, existing_db: bool, use_default_manager: bool
) -> None:
    data_root = tmp_path / "users"
    db_path = user_db_path(data_root, "9001")
    if existing_db:
        _init_user_db(data_root, "9001")
    manager = _StorageModes({"9001": "private_runtime"})
    if use_default_manager:
        monkeypatch.setattr(storage_mode, "default_session_manager", lambda: manager)

    def unexpected_migration(**_kwargs):
        raise AssertionError("private runtime ledger must not be opened")

    monkeypatch.setattr(migrate_user_dbs_job, "migrate_user_database", unexpected_migration)
    summary = migrate_user_dbs_job.run_user_db_migrations(
        settings=migrate_user_dbs_job.UserDbMigrationSettings(data_root=data_root),
        storage_session_manager=None if use_default_manager else manager,
        user_records=[{"user_id": "9001"}],
    )

    assert (summary.processed_users, summary.skipped_users, summary.error_users) == (0, 1, 0)
    assert manager.lookups == ["9001"]
    assert db_path.exists() is existing_db


class _UnavailableModeStore:
    def get_db_session(self):
        raise RuntimeError("pg unreachable")


def test_local_migrations_work_without_postgres(tmp_path: Path) -> None:
    data_root = tmp_path / "users"
    db_path = _init_user_db(data_root, "1")
    with connect(db_path, expected_user_id="1") as conn:
        conn.execute("DROP TABLE telegram_link_attempts")
        conn.execute("DELETE FROM schema_version WHERE version = 62")
        conn.commit()

    summary = migrate_user_dbs_job.run_user_db_migrations(
        settings=migrate_user_dbs_job.UserDbMigrationSettings(data_root=data_root),
        storage_session_manager=None,
    )

    assert (summary.processed_users, summary.migrated_users, summary.error_users) == (1, 1, 0)


def test_local_migrations_fail_closed_when_postgres_unavailable(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    data_root = tmp_path / "users"
    db_path = _init_user_db(data_root, "1")
    before = db_path.read_bytes()
    accesses: list[str] = []

    def unexpected_migration(**kwargs):
        accesses.append(kwargs["user_id"])
        raise AssertionError("failed lookup must not open the local ledger")

    monkeypatch.setattr(migrate_user_dbs_job, "migrate_user_database", unexpected_migration)
    summary = migrate_user_dbs_job.run_user_db_migrations(
        settings=migrate_user_dbs_job.UserDbMigrationSettings(data_root=data_root),
        storage_session_manager=_UnavailableModeStore(),
    )

    assert accesses == []
    assert (summary.processed_users, summary.migrated_users, summary.skipped_users, summary.error_users) == (0, 0, 0, 1)
    assert db_path.read_bytes() == before
    errors = [
        json.loads(line) for line in capsys.readouterr().out.splitlines()
        if json.loads(line)["event"] == "user_db_migration_user_error"
    ]
    assert [(row["user_id"], row["error_type"]) for row in errors] == [
        ("1", "StorageModeLookupUnavailable")
    ]


@pytest.mark.parametrize("existing_db", [False, True])
@pytest.mark.parametrize("use_default_manager", [False, True])
def test_private_runtime_lookup_failure_never_accesses_ledger(
    tmp_path: Path, monkeypatch, capsys, existing_db: bool, use_default_manager: bool
) -> None:
    data_root = tmp_path / "users"
    db_path = user_db_path(data_root, "9001")
    if existing_db:
        _init_user_db(data_root, "9001")
    before = db_path.read_bytes() if existing_db else None
    manager = _StorageModes({"9001": RuntimeError("pg unreachable")})
    monkeypatch.setattr(storage_mode, "default_session_manager", lambda: manager)
    accesses: list[str] = []

    def unexpected_migration(**kwargs):
        accesses.append(kwargs["user_id"])
        raise AssertionError("private runtime ledger must never be opened")

    monkeypatch.setattr(migrate_user_dbs_job, "migrate_user_database", unexpected_migration)
    summary = migrate_user_dbs_job.run_user_db_migrations(
        settings=migrate_user_dbs_job.UserDbMigrationSettings(data_root=data_root),
        user_records=[{"user_id": "9001", "storage_mode": "private_runtime"}],
        **({} if use_default_manager else {"storage_session_manager": manager}),
    )

    assert accesses == []
    assert manager.lookups == ["9001"]
    assert (summary.processed_users, summary.skipped_users, summary.error_users) == (0, 0, 1)
    assert db_path.exists() is existing_db
    if existing_db:
        assert db_path.read_bytes() == before
    errors = [
        json.loads(line) for line in capsys.readouterr().out.splitlines()
        if json.loads(line)["event"] == "user_db_migration_user_error"
    ]
    assert [row["error_type"] for row in errors] == ["StorageModeLookupUnavailable"]


def test_migration_lookup_failure_continues_other_users(tmp_path: Path, monkeypatch, capsys) -> None:
    data_root = tmp_path / "users"
    for user_id in ("1", "2"):
        _init_user_db(data_root, user_id)
    manager = _StorageModes({"1": RuntimeError("pg unreachable"), "2": "local"})
    migrate = migrate_user_dbs_job.migrate_user_database
    accessed: list[str] = []

    def record_migration(**kwargs):
        accessed.append(kwargs["user_id"])
        return migrate(**kwargs)

    monkeypatch.setattr(migrate_user_dbs_job, "migrate_user_database", record_migration)
    summary = migrate_user_dbs_job.run_user_db_migrations(
        settings=migrate_user_dbs_job.UserDbMigrationSettings(data_root=data_root),
        storage_session_manager=manager,
    )

    assert accessed == ["2"]
    assert manager.lookups == ["1", "2"]
    assert (summary.user_count, summary.processed_users, summary.skipped_users, summary.error_users) == (2, 1, 0, 1)
    assert "StorageModeLookupUnavailable" in capsys.readouterr().out


def test_current_local_database_is_not_counted_as_migrated(tmp_path: Path) -> None:
    data_root = tmp_path / "users"
    _init_user_db(data_root, "1")

    summary = migrate_user_dbs_job.run_user_db_migrations(
        settings=migrate_user_dbs_job.UserDbMigrationSettings(data_root=data_root),
    )

    assert (summary.processed_users, summary.migrated_users, summary.error_users) == (1, 0, 0)


def test_user_db_migration_job_continues_after_user_error(tmp_path: Path, monkeypatch) -> None:
    data_root = tmp_path / "users"
    _init_user_db(data_root, "1")
    _init_user_db(data_root, "2")
    migrate = migrate_user_dbs_job.migrate_user_database

    def migrate_with_one_error(**kwargs):
        if kwargs["user_id"] == "1":
            raise RuntimeError("migration failed")
        return migrate(**kwargs)

    monkeypatch.setattr(migrate_user_dbs_job, "migrate_user_database", migrate_with_one_error)
    summary = migrate_user_dbs_job.run_user_db_migrations(
        settings=migrate_user_dbs_job.UserDbMigrationSettings(data_root=data_root),
    )

    assert (summary.user_count, summary.processed_users, summary.error_users) == (2, 1, 1)
