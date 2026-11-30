from __future__ import annotations

import logging
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
FINANCE_WEB_ROOT = ROOT / "finance-web"
if str(FINANCE_WEB_ROOT) not in sys.path:
    sys.path.insert(0, str(FINANCE_WEB_ROOT))

from finance_cli.config import _platform_data_dir as _REAL_PLATFORM_DATA_DIR  # noqa: E402

_TEST_DEK = b"\x00" * 32


@pytest.fixture(scope="session", autouse=True)
def _stub_db_keys():
    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setenv("FINANCE_CLI_REQUIRE_DB_ENCRYPTION", "off")
    monkeypatch.setattr("finance_cli.db_keys.get_user_db_key", lambda _user_id, **_kwargs: _TEST_DEK)
    monkeypatch.setattr("finance_cli.db_keys.provision_user_db_key", lambda _user_id, **_kwargs: None)
    monkeypatch.setattr("finance_cli.db_keys.delete_user_db_key", lambda _user_id: None)
    monkeypatch.setattr(
        "finance_cli.user_provisioning.provision_user_db_key",
        lambda _user_id, **_kwargs: None,
    )
    yield
    monkeypatch.undo()


@pytest.fixture(autouse=True)
def _clean_data_dir_env(monkeypatch, tmp_path_factory):
    """Prevent .env and the machine's real data dir from polluting test state.

    Tests that call main() trigger load_dotenv(), which would set
    FINANCE_CLI_DATA_DIR from the project .env file.  Disable dotenv
    loading entirely and ensure FINANCE_CLI_DATA_DIR is clean. The platform
    default data dir (the real CLI ledger's folder, where per-ledger files such
    as taught normalizers live) and the legacy home those files are copied in
    from at local-program start (``FINANCE_CLI_HOME``, default ``~/.finance_cli``)
    are fresh temp dirs for every test.
    """
    monkeypatch.delenv("FINANCE_CLI_DATA_DIR", raising=False)
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    platform_dir = tmp_path_factory.mktemp("platform-data")
    monkeypatch.setattr("finance_cli.config._platform_data_dir", lambda: platform_dir)
    monkeypatch.setenv("FINANCE_CLI_HOME", str(tmp_path_factory.mktemp("legacy-home")))


@pytest.fixture
def real_platform_data_dir():
    """The unpatched ``finance_cli.config._platform_data_dir``: it computes a path under the fake ``HOME`` and creates nothing."""
    return _REAL_PLATFORM_DATA_DIR


@pytest.fixture
def supervisor_lock():
    """``supervisor_lock(state_dir)``: this process stands in for the state dir's running supervisor by holding its
    ``local.lock`` with its own pid (``instance_lock``), as a lease recording ``supervisor_pid=os.getpid()`` needs."""
    import os

    from finance_cli.local_runtime import instance_lock

    held: dict[Path, int] = {}

    def hold(state_dir: Path) -> None:
        state_dir = Path(state_dir).resolve()
        if state_dir not in held:
            state_dir.mkdir(parents=True, exist_ok=True)
            fd = instance_lock.acquire(state_dir, os.getpid())
            assert fd is not None, f"{state_dir / instance_lock.LOCK_FILE} is held by another process"
            held[state_dir] = fd

    yield hold
    for fd in held.values():
        instance_lock.release(fd)


@pytest.fixture(autouse=True)
def _reset_runtime_cli_settings():
    from finance_cli.config import set_runtime_cli_settings
    from finance_cli.db import set_db_encryption_mode_override

    previous_settings = set_runtime_cli_settings(None)
    previous_encryption_mode = set_db_encryption_mode_override(None)
    try:
        yield
    finally:
        set_runtime_cli_settings(previous_settings)
        set_db_encryption_mode_override(previous_encryption_mode)


@pytest.fixture(autouse=True)
def _reset_finance_cli_logging():
    logger = logging.getLogger("finance_cli")
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()
    logger.propagate = True
    logger.setLevel(logging.NOTSET)
    try:
        yield
    finally:
        for handler in logger.handlers[:]:
            logger.removeHandler(handler)
            handler.close()
        logger.propagate = True
        logger.setLevel(logging.NOTSET)


@pytest.fixture(autouse=True)
def _suppress_alerts(monkeypatch):
    """Prevent error-capture and cost-tracking alerts from firing during tests."""
    monkeypatch.setattr("finance_cli.error_capture._HAS_ALERTS", False)
    monkeypatch.setattr("finance_cli.cost_tracking._HAS_ALERTS", False)


