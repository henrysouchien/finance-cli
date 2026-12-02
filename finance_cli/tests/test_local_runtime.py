"""Tests for finance_cli.local_runtime (preflight refusals, migration backup, launchd, OMP MCP, supervisor policy)."""

from __future__ import annotations

import dataclasses
import fcntl
import json
import os
import plistlib
import signal
import sqlite3
import stat
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import boto3
import pytest
from moto import mock_aws

from finance_cli import backup as backup_module
from finance_cli import config as config_module
from finance_cli import db, secrets_backend
from finance_cli.local_runtime import cli, launchd, supervisor
from finance_cli.local_runtime import env as lr_env

_PINNED_ENV = (
    "CASHNERD_LOCAL_MODE",
    "CASHNERD_LOCAL_USER_ID",
    "CASHNERD_NO_BROWSER",
    "FINANCE_CLI_DB",
    "FINANCE_CLI_USER_ID",
    "DATABASE_URL",
)

TOKEN = "sk-test-anthropic-token"


_REAL_PORTS_IN_USE = supervisor._ports_in_use
_REAL_CHILD_LISTENS = supervisor.child_listens


@pytest.fixture(autouse=True)
def _no_port_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    # Supervise and status tests use the default ports (the operator's live program); only the port tests probe, on
    # their own ports. Their stand-in children listen nowhere: they count as the process answering on their ports.
    monkeypatch.setattr(supervisor, "_ports_in_use", lambda config, names=supervisor.CHILD_NAMES: [])
    monkeypatch.setattr(supervisor, "clear_leftovers", lambda state_dir, record: [])
    for module in (supervisor, cli):
        monkeypatch.setattr(module, "child_listens", lambda guard_pid, port: (guard_pid is not None, None))


@pytest.fixture
def local_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    # Register originals so direct os.environ writes done by the code under test are undone.
    for key in _PINNED_ENV:
        monkeypatch.setenv(key, "placeholder")
        monkeypatch.delenv(key)

    state = tmp_path / "state"
    data_dir = tmp_path / "ledger"
    data_dir.mkdir()
    env_file = tmp_path / "local.env"
    env_file.write_text(
        f"ANTHROPIC_AUTH_TOKEN={TOKEN}\nOPENAI_API_KEY=oa-test\nNOT_ALLOWLISTED=leak-me\n",
        encoding="utf-8",
    )
    mcp_path = tmp_path / "omp" / "mcp.json"
    plist_path = tmp_path / "LaunchAgents" / f"{lr_env.LAUNCHD_LABEL}.plist"

    monkeypatch.setenv("CASHNERD_LOCAL_STATE_DIR", str(state))
    monkeypatch.setenv("FINANCE_CLI_ENV_FILE", str(env_file))
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(data_dir))
    monkeypatch.setenv("CASHNERD_OMP_MCP_CONFIG", str(mcp_path))
    monkeypatch.setenv("CASHNERD_LAUNCHD_PLIST_PATH", str(plist_path))
    return SimpleNamespace(
        home=home,
        state=state,
        data_dir=data_dir,
        db_path=data_dir / "finance.db",
        env_file=env_file,
        mcp_path=mcp_path,
        plist_path=plist_path,
    )


def make_minimal_ledger(
    db_path: Path, *, tenant: str = "1", schema_version: int | None = None, active_txns: int = 2
) -> Path:
    schema_version = db.SCHEMA_VERSION if schema_version is None else schema_version
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE schema_version (version INTEGER PRIMARY KEY, applied_at TEXT, description TEXT);
        CREATE TABLE tenant_marker (
            singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
            user_id TEXT NOT NULL,
            stamped_at TEXT
        );
        CREATE TABLE transactions (id TEXT PRIMARY KEY, is_active INTEGER NOT NULL DEFAULT 1);
        """
    )
    expected_versions = sorted(v for v in lr_env._expected_migration_versions() if v <= schema_version)
    for version in {*expected_versions, schema_version}:
        conn.execute("INSERT INTO schema_version (version) VALUES (?)", (version,))
    conn.execute("INSERT INTO tenant_marker (singleton, user_id) VALUES (1, ?)", (tenant,))
    for index in range(active_txns):
        conn.execute("INSERT INTO transactions (id, is_active) VALUES (?, 1)", (f"t{index}",))
    conn.execute("INSERT INTO transactions (id, is_active) VALUES ('inactive', 0)")
    conn.commit()
    conn.close()
    return db_path


def _make_full_ledger(db_path: Path) -> Path:
    """The real schema (``initialize_database``) for tenant 1, for write paths that need it (ledger_guard, ingest)."""
    from finance_cli.user_provisioning import stamp_tenant_marker

    db.initialize_database(db_path)
    with db.connect(db_path) as conn:
        stamp_tenant_marker(conn, "1", db_path=db_path)
        conn.commit()
    return db_path


# ---------------------------------------------------------------------------
# State dir / config / secrets
# ---------------------------------------------------------------------------


def test_state_dir_is_private(local_env) -> None:
    state_dir = lr_env.get_state_dir()
    assert state_dir == local_env.state.resolve()
    assert stat.S_IMODE(state_dir.stat().st_mode) == 0o700


def test_config_defaults_and_persistence(local_env) -> None:
    config = lr_env.load_or_init_config(local_env.state)
    assert config["web_port"] == 18001
    assert config["gateway_port"] == 18002
    assert config["backup_at"] == "03:30"
    assert (local_env.state / "config.json").is_file()
    updated = lr_env.load_or_init_config(local_env.state, data_dir=local_env.data_dir)
    assert updated["data_dir"] == str(local_env.data_dir)
    assert updated["web_port"] == 18001


def test_secrets_minted_0600_reused_and_rebound(local_env) -> None:
    first = lr_env.load_or_mint_secrets("1", local_env.state)
    path = local_env.state / "secrets.json"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert "web_auth_token" not in first
    for key in (
        "session_secret",
        "gateway_jwt_secret",
        "gateway_web_key",
        "gateway_cli_key",
        "gateway_audit_hmac_secret",
    ):
        assert len(first[key]) == 64
    keys = json.loads(first["gateway_user_keys_json"])
    assert {entry["channel"] for entry in keys} == {"web", "cli"}
    assert {entry["user_id"] for entry in keys} == {"1"}
    assert all(entry["role"] == "owner" and entry["email"] == "local@cashnerd.local" for entry in keys)

    again = lr_env.load_or_mint_secrets("1", local_env.state)
    assert again == first

    rebound = lr_env.load_or_mint_secrets("7", local_env.state)
    assert rebound["session_secret"] == first["session_secret"]
    assert rebound["gateway_web_key"] == first["gateway_web_key"]
    assert {entry["user_id"] for entry in json.loads(rebound["gateway_user_keys_json"])} == {"7"}
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_retired_web_auth_token_is_removed_from_existing_secrets(local_env) -> None:
    path = local_env.state / "secrets.json"
    lr_env.load_or_mint_secrets("1", local_env.state)
    data = json.loads(path.read_text())
    path.write_text(json.dumps({**data, "web_auth_token": "ab" * 32}))

    reloaded = lr_env.load_or_mint_secrets("1", local_env.state)

    assert "web_auth_token" not in reloaded
    assert "web_auth_token" not in json.loads(path.read_text())
    assert reloaded["session_secret"] == data["session_secret"]
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_secret_added_later_is_minted_without_rotating_existing(local_env) -> None:
    first = lr_env.load_or_mint_secrets("1", local_env.state)
    path = local_env.state / "secrets.json"
    legacy = {key: value for key, value in first.items() if key != "gateway_audit_hmac_secret"}
    path.write_text(json.dumps(legacy))

    upgraded = lr_env.load_or_mint_secrets("1", local_env.state)

    assert len(upgraded["gateway_audit_hmac_secret"]) == 64
    assert {key: upgraded[key] for key in legacy} == legacy
    assert json.loads(path.read_text())["gateway_audit_hmac_secret"] == upgraded["gateway_audit_hmac_secret"]
    assert lr_env.load_or_mint_secrets("1", local_env.state) == upgraded
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


# ---------------------------------------------------------------------------
# Preflight refusals
# ---------------------------------------------------------------------------


def test_preflight_refuses_records_root(local_env, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    harness = tmp_path / "harness"
    nested = harness / "tenant" / "ledger"
    nested.mkdir(parents=True)
    (harness / "records-root.json").write_text("{}", encoding="utf-8")
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(nested))
    with pytest.raises(lr_env.PreflightError) as excinfo:
        lr_env.run_preflight(local_env.state)
    assert excinfo.value.code == "isolated_records_root"
    assert "records-root.json" in str(excinfo.value)
    assert not (nested / "finance.db").exists()


def test_preflight_refuses_evidence_root(local_env, monkeypatch: pytest.MonkeyPatch) -> None:
    evidence = local_env.home / ".local" / "state" / "cashnerd" / "evidence" / "run-1"
    evidence.mkdir(parents=True)
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(evidence))
    with pytest.raises(lr_env.PreflightError) as excinfo:
        lr_env.run_preflight(local_env.state)
    assert excinfo.value.code == "isolated_evidence_root"
    assert "~/.local/state/cashnerd/evidence/" in str(excinfo.value)


def test_preflight_refuses_platform_default(local_env, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FINANCE_CLI_DATA_DIR")
    platform_root = config_module._platform_data_dir().expanduser().resolve()
    with pytest.raises(lr_env.PreflightError) as excinfo:
        lr_env.run_preflight(local_env.state)
    assert excinfo.value.code == "platform_default_root"
    assert str(platform_root) in str(excinfo.value)
    assert "FINANCE_CLI_DATA_DIR" in str(excinfo.value)


def test_preflight_dotenv_data_dir_is_used(local_env, monkeypatch: pytest.MonkeyPatch) -> None:
    make_minimal_ledger(local_env.db_path, tenant="3")
    monkeypatch.delenv("FINANCE_CLI_DATA_DIR")
    local_env.env_file.write_text(
        f"ANTHROPIC_AUTH_TOKEN={TOKEN}\nFINANCE_CLI_DATA_DIR={local_env.data_dir}\n", encoding="utf-8"
    )
    result = lr_env.run_preflight(local_env.state)
    assert result.env_source == f"dotenv:{local_env.env_file.resolve()}"
    assert result.tenant_id == "3"


def test_preflight_missing_provider_key_names_key_and_file(local_env) -> None:
    make_minimal_ledger(local_env.db_path)
    local_env.env_file.write_text("OPENAI_API_KEY=oa-test\nANTHROPIC_AUTH_TOKEN=\n", encoding="utf-8")
    with pytest.raises(lr_env.PreflightError) as excinfo:
        lr_env.run_preflight(local_env.state)
    exc = excinfo.value
    assert exc.code == "missing_key"
    assert exc.missing_keys == ["ANTHROPIC_AUTH_TOKEN"]
    assert "ANTHROPIC_AUTH_TOKEN" in str(exc)
    assert str(local_env.env_file.resolve()) in str(exc)

    path = lr_env.write_last_error(exc, local_env.state)
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert path == local_env.state / "last-error.json"
    assert payload["code"] == "missing_key"
    assert payload["missing_keys"] == ["ANTHROPIC_AUTH_TOKEN"]
    assert payload["env_file"] == str(local_env.env_file.resolve())
    assert payload["timestamp"]
    assert "oa-test" not in path.read_text(encoding="utf-8")

    lr_env.clear_last_error(local_env.state)
    assert not path.exists()


def test_preflight_missing_or_empty_ledger_is_refused_not_provisioned(local_env) -> None:
    with pytest.raises(lr_env.PreflightError) as excinfo:
        lr_env.run_preflight(local_env.state)
    assert excinfo.value.code == "missing_ledger"
    assert not local_env.db_path.exists()

    local_env.db_path.write_bytes(b"")
    with pytest.raises(lr_env.PreflightError) as excinfo:
        lr_env.run_preflight(local_env.state)
    assert excinfo.value.code == "missing_ledger"
    assert local_env.db_path.stat().st_size == 0


def test_preflight_missing_tenant_marker_row(local_env) -> None:
    make_minimal_ledger(local_env.db_path)
    conn = sqlite3.connect(local_env.db_path)
    conn.execute("DELETE FROM tenant_marker")
    conn.commit()
    conn.close()
    with pytest.raises(lr_env.PreflightError) as excinfo:
        lr_env.run_preflight(local_env.state)
    assert excinfo.value.code == "missing_tenant_marker"


def test_start_refusal_exits_nonzero_and_writes_last_error(local_env, capsys, monkeypatch) -> None:
    make_minimal_ledger(local_env.db_path)
    local_env.env_file.write_text("OPENAI_API_KEY=oa-test\n", encoding="utf-8")

    def _no_spawn(*args, **kwargs):  # pragma: no cover - must never be reached
        raise AssertionError("start must refuse before spawning anything")

    monkeypatch.setattr(cli.subprocess, "Popen", _no_spawn)
    code = cli.main(["start"])
    captured = capsys.readouterr()
    assert code == 2
    assert "Error (missing_key)" in captured.err
    assert "ANTHROPIC_AUTH_TOKEN" in captured.err
    assert str(local_env.env_file.resolve()) in captured.err
    payload = json.loads((local_env.state / "last-error.json").read_text(encoding="utf-8"))
    assert payload["code"] == "missing_key"


def test_supervise_exits_zero_on_config_refusal(local_env) -> None:
    make_minimal_ledger(local_env.db_path)
    local_env.env_file.write_text("OPENAI_API_KEY=oa-test\n", encoding="utf-8")
    assert cli.main(["supervise"]) == 0
    payload = json.loads((local_env.state / "last-error.json").read_text(encoding="utf-8"))
    assert payload["code"] == "missing_key"
    # lock released: it can be acquired right after supervise exits
    with open(local_env.state / "local.lock", "a+") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fh, fcntl.LOCK_UN)
    # ... and a second invocation also refuses cleanly with exit 0
    assert cli.main(["supervise"]) == 0


@pytest.mark.parametrize(
    "config_text",
    [
        json.dumps({"web_port": "18001x"}),
        json.dumps({"web_port": 18001, "gateway_port": 18001}),
        json.dumps({"web_port": 70000}),
        json.dumps({"web_port": True}),
        json.dumps({"backup_at": "25:00"}),
        json.dumps({"backup_at": "3:7:1"}),
        json.dumps({"backup_at": 330}),
        "{not json",
        "[1, 2]",
    ],
)
def test_invalid_config_json_is_refused_cleanly(local_env, config_text: str) -> None:
    make_minimal_ledger(local_env.db_path)
    local_env.state.mkdir(parents=True, exist_ok=True)
    (local_env.state / "config.json").write_text(config_text, encoding="utf-8")

    with pytest.raises(lr_env.PreflightError) as excinfo:
        lr_env.run_preflight(local_env.state)
    assert excinfo.value.code == "invalid_config"
    assert str(local_env.state / "config.json") in str(excinfo.value)

    assert cli.main(["supervise"]) == 0
    payload = json.loads((local_env.state / "last-error.json").read_text(encoding="utf-8"))
    assert payload["code"] == "invalid_config"


def test_valid_config_passes_validation(local_env) -> None:
    make_minimal_ledger(local_env.db_path)
    (local_env.state).mkdir(parents=True, exist_ok=True)
    (local_env.state / "config.json").write_text(
        json.dumps({"web_port": "19001", "gateway_port": 19002, "backup_at": "04:05"}), encoding="utf-8"
    )
    assert lr_env.run_preflight(local_env.state).tenant_id == "1"
    assert lr_env.validate_config(
        {"web_port": "19001", "gateway_port": 19002, "backup_at": "04:05"}, state_dir=local_env.state
    ) == (19001, 19002, "04:05")


def test_status_reports_refusal_with_exit_one(local_env, capsys) -> None:
    code = cli.main(["status"])
    assert code == 1
    assert "Error (missing_ledger)" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# X1 header
# ---------------------------------------------------------------------------


def test_x1_header_format_includes_tenant() -> None:
    target = {"db_path": "/x/finance.db", "storage_mode": "local", "txn_total": 5, "env_source": "env:FINANCE_CLI_DATA_DIR"}
    assert lr_env.format_x1_header(target, "1") == (
        "DB target: path=/x/finance.db mode=local txn_total=5 env_source=env:FINANCE_CLI_DATA_DIR tenant=1"
    )


def test_preflight_result_header_and_counts(local_env) -> None:
    make_minimal_ledger(local_env.db_path, tenant="7", active_txns=3)
    result = lr_env.run_preflight(local_env.state)
    assert result.tenant_id == "7"
    assert result.applied_schema == db.SCHEMA_VERSION
    assert result.txn_active == 3
    assert result.env_source == "env:FINANCE_CLI_DATA_DIR"
    assert result.header.startswith(f"DB target: path={local_env.db_path.resolve()} mode=local txn_total=")
    assert "env_source=env:FINANCE_CLI_DATA_DIR" in result.header
    assert result.header.endswith("tenant=7")
    assert result.target["env_source"] == "env:FINANCE_CLI_DATA_DIR"


# ---------------------------------------------------------------------------
# Child env
# ---------------------------------------------------------------------------


def test_build_child_env_allowlist_and_topology(local_env, monkeypatch: pytest.MonkeyPatch) -> None:
    make_minimal_ledger(local_env.db_path, tenant="1")
    monkeypatch.setenv("SOME_AMBIENT_SECRET", "ambient-leak")
    monkeypatch.setenv("GOOGLE_CLIENT_ID", "google-from-shell")
    preflight = lr_env.run_preflight(local_env.state)
    secrets_data = lr_env.load_or_mint_secrets(preflight.tenant_id, local_env.state)
    child_env = lr_env.build_child_env(preflight, secrets_data, web_port=18001, gateway_port=18002)

    assert child_env["ANTHROPIC_AUTH_TOKEN"] == TOKEN
    assert child_env["OPENAI_API_KEY"] == "oa-test"
    assert "NOT_ALLOWLISTED" not in child_env
    assert "SOME_AMBIENT_SECRET" not in child_env
    assert child_env["GOOGLE_CLIENT_ID"] == ""
    assert child_env["CASHNERD_LOCAL_MODE"] == "1"
    assert child_env["CASHNERD_LOCAL_USER_ID"] == "1"
    assert "CASHNERD_LOCAL_AUTH_TOKEN" not in child_env
    assert child_env["FINANCE_CLI_DB"] == str(preflight.db_path)
    assert child_env["FINANCE_CLI_DATA_DIR"] == str(preflight.data_dir)
    assert child_env["FINANCE_CLI_USER_ID"] == "1"
    assert child_env["DATABASE_URL"] == ""
    assert child_env["GATEWAY_AUDIT_HMAC_SECRET"] == secrets_data["gateway_audit_hmac_secret"]
    assert child_env["GATEWAY_USER_KEYS"] == secrets_data["gateway_user_keys_json"]
    assert child_env["GATEWAY_URL"] == "http://127.0.0.1:18002"
    assert child_env["FINANCE_GATEWAY_PORT"] == "18002"
    assert child_env["PORT"] == "18001"
    assert child_env["HOST"] == "127.0.0.1"
    assert child_env["CORS_ORIGINS"] == "http://127.0.0.1:18001,http://localhost:18001"
    assert child_env["CASHNERD_LOCAL_STATE_DIR"] == str(local_env.state)
    assert str(config_module.PROJECT_ROOT / "finance-web") in child_env["PYTHONPATH"]


# ---------------------------------------------------------------------------
# Migration with pre-migration backup
# ---------------------------------------------------------------------------


@pytest.fixture
def backup_secrets(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("FINANCE_SECRETS_NAMESPACE", "finance-cli-test")
    monkeypatch.setenv("FINANCE_CLI_ENVELOPE_BACKEND", "file")
    secrets_backend._client = None
    with mock_aws():
        key_arn = boto3.client("kms", region_name="us-east-1").create_key(Description="test")["KeyMetadata"]["Arn"]
        monkeypatch.setenv("FINANCE_CLI_KMS_KEY_ARN", key_arn)
        yield
    secrets_backend._client = None


def test_pending_migration_takes_verified_backup_before_migrating(
    local_env, backup_secrets, monkeypatch: pytest.MonkeyPatch
) -> None:
    db.initialize_database(db_path=local_env.db_path)
    conn = sqlite3.connect(local_env.db_path)
    conn.execute("INSERT OR REPLACE INTO tenant_marker (singleton, user_id) VALUES (1, '1')")
    conn.execute("DELETE FROM schema_version WHERE version >= ?", (db.SCHEMA_VERSION,))
    conn.commit()
    conn.close()

    preflight = lr_env.run_preflight(local_env.state)
    assert preflight.applied_schema < db.SCHEMA_VERSION

    seen: dict[str, list[Path]] = {}

    def _fake_initialize(db_path=None, **kwargs):
        seen["bundles_at_migration"] = sorted((preflight.data_dir / "backups").glob("*.bundle"))

    monkeypatch.setattr(db, "initialize_database", _fake_initialize)
    bundle = supervisor.ensure_migrated_with_backup(preflight, local_env.state)

    assert bundle is not None
    bundle_path = Path(bundle)
    assert bundle_path.parent == preflight.data_dir / "backups"
    assert bundle_path.suffix == ".bundle"
    assert seen["bundles_at_migration"] == [bundle_path]
    assert backup_module.verify_backup(bundle_path).valid


def test_current_schema_skips_backup_and_initializes(local_env, monkeypatch: pytest.MonkeyPatch) -> None:
    make_minimal_ledger(local_env.db_path)
    preflight = lr_env.run_preflight(local_env.state)
    calls: list[Path | None] = []
    monkeypatch.setattr(db, "initialize_database", lambda db_path=None, **_kw: calls.append(db_path))
    assert supervisor.ensure_migrated_with_backup(preflight, local_env.state) is None
    assert calls == [preflight.db_path]
    assert not (preflight.data_dir / "backups").exists()


def test_a_start_with_no_migration_narrows_an_older_builds_backups_and_archive(
    local_env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An update from a build at the same schema writes no backup; the start itself narrows ``backups/``."""
    make_minimal_ledger(local_env.db_path)
    preflight = lr_env.run_preflight(local_env.state)
    monkeypatch.setattr(db, "initialize_database", lambda db_path=None, **_kw: None)
    for area in ("backups", "archive"):
        (preflight.data_dir / area).mkdir(mode=0o755)
        (preflight.data_dir / area).chmod(0o755)
    assert supervisor.ensure_migrated_with_backup(preflight, local_env.state) is None
    for area in ("backups", "archive"):
        assert stat.S_IMODE((preflight.data_dir / area).stat().st_mode) == 0o700


def test_log_lines_from_concurrent_threads_never_join(capsys) -> None:
    import threading

    threads = [
        threading.Thread(target=lambda n=n: [supervisor._log(f"thread {n} line {i}") for i in range(200)])
        for n in range(4)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 800
    assert all(line.count(" supervisor: ") == 1 for line in lines)


def test_out_of_order_missing_migration_takes_verified_backup(
    local_env, backup_secrets, monkeypatch: pytest.MonkeyPatch
) -> None:
    db.initialize_database(db_path=local_env.db_path)
    missing_version = 112
    assert missing_version in lr_env._expected_migration_versions()
    conn = sqlite3.connect(local_env.db_path)
    conn.execute("INSERT OR REPLACE INTO tenant_marker (singleton, user_id) VALUES (1, '1')")
    assert conn.execute("SELECT 1 FROM schema_version WHERE version = ?", (missing_version,)).fetchone()
    conn.execute("DELETE FROM schema_version WHERE version = ?", (missing_version,))
    conn.commit()
    conn.close()

    preflight = lr_env.run_preflight(local_env.state)
    assert preflight.applied_schema == db.SCHEMA_VERSION
    assert preflight.has_pending_migrations is True

    seen: dict[str, list[Path]] = {}

    def _fake_initialize(db_path=None, **kwargs):
        seen["bundles_at_migration"] = sorted((preflight.data_dir / "backups").glob("*.bundle"))

    monkeypatch.setattr(db, "initialize_database", _fake_initialize)
    bundle = supervisor.ensure_migrated_with_backup(preflight, local_env.state)

    assert bundle is not None
    assert seen["bundles_at_migration"] == [Path(bundle)]
    assert backup_module.verify_backup(Path(bundle)).valid


def test_fully_applied_ledger_has_no_pending_migrations(local_env) -> None:
    make_minimal_ledger(local_env.db_path)
    assert lr_env.run_preflight(local_env.state).has_pending_migrations is False


# ---------------------------------------------------------------------------
# Scheduled backup catch-up
# ---------------------------------------------------------------------------


def _schedule_inputs(started: datetime, *, now: datetime | None = None, backup_at: tuple[int, int] = (3, 30)):
    now = now or started
    target = now.replace(hour=backup_at[0], minute=backup_at[1], second=0, microsecond=0)
    return {
        "now_local": now,
        "target_local": target,
        "schedule_key": f"{now.date().isoformat()}@{backup_at[0]:02d}:{backup_at[1]:02d}",
        "supervisor_started_local": started,
    }


def test_scheduled_backup_catches_up_when_started_after_target() -> None:
    started = datetime(2026, 5, 4, 8, 0, 0)
    inputs = _schedule_inputs(started)
    assert supervisor.should_run_scheduled_backup(
        last_completed_schedule_key=None, last_backup_at=None, **inputs
    ) is True
    yesterday = (started - timedelta(days=1)).astimezone().isoformat()
    assert supervisor.should_run_scheduled_backup(
        last_completed_schedule_key=None, last_backup_at=yesterday, **inputs
    ) is True


def test_scheduled_backup_not_duplicated_when_already_ran_today() -> None:
    started = datetime(2026, 5, 4, 8, 0, 0)
    inputs = _schedule_inputs(started)
    earlier_today = datetime(2026, 5, 4, 6, 0, 0).astimezone().isoformat()
    assert supervisor.should_run_scheduled_backup(
        last_completed_schedule_key=None, last_backup_at=earlier_today, **inputs
    ) is False
    assert supervisor.should_run_scheduled_backup(
        last_completed_schedule_key=inputs["schedule_key"], last_backup_at=None, **inputs
    ) is False


def test_scheduled_backup_runs_when_target_is_just_ahead_of_start() -> None:
    started = datetime(2026, 5, 4, 3, 28, 0)
    before = _schedule_inputs(started)
    assert supervisor.should_run_scheduled_backup(
        last_completed_schedule_key=None,
        last_backup_at=datetime(2026, 5, 4, 1, 0, 0).astimezone().isoformat(),
        **before,
    ) is False  # target (03:30) not yet reached
    reached = _schedule_inputs(started, now=datetime(2026, 5, 4, 3, 30, 1))
    assert supervisor.should_run_scheduled_backup(
        last_completed_schedule_key=None,
        last_backup_at=datetime(2026, 5, 4, 1, 0, 0).astimezone().isoformat(),
        **reached,
    ) is True


def test_last_backup_local_date_handles_bad_values() -> None:
    assert supervisor._last_backup_local_date(None) is None
    assert supervisor._last_backup_local_date("  ") is None
    assert supervisor._last_backup_local_date("not-a-date") is None
    assert supervisor._last_backup_local_date("2026-05-04T06:00:00+00:00") is not None


# ---------------------------------------------------------------------------
# launchd
# ---------------------------------------------------------------------------


def test_plist_render_values_and_no_secrets(local_env) -> None:
    secrets_data = lr_env.load_or_mint_secrets("1", local_env.state)
    rendered = launchd.render_plist_dict(
        state_dir=local_env.state, data_dir=local_env.data_dir, env_file=local_env.env_file
    )
    # An alternate state dir gets its own agent, never the operator's com.cashnerd.local-runtime.
    assert rendered["Label"] == lr_env.launchd_label() != lr_env.LAUNCHD_LABEL
    assert rendered["Label"].startswith(f"{lr_env.LAUNCHD_LABEL}.")
    assert rendered["ProgramArguments"] == [sys.executable, "-m", "finance_cli.local_runtime.cli", "supervise"]
    assert rendered["RunAtLoad"] is True
    assert rendered["KeepAlive"] == {"SuccessfulExit": False}
    assert rendered["ThrottleInterval"] >= 30
    assert rendered["WorkingDirectory"] == str(config_module.PROJECT_ROOT)
    env_vars = rendered["EnvironmentVariables"]
    assert env_vars["FINANCE_CLI_DATA_DIR"] == str(local_env.data_dir)
    assert env_vars["FINANCE_CLI_ENV_FILE"] == str(local_env.env_file)
    assert env_vars["CASHNERD_LOCAL_STATE_DIR"] == str(local_env.state)
    assert rendered["StandardOutPath"] == str(local_env.state / "logs" / "launchd.out.log")

    throttled = launchd.render_plist_dict(
        state_dir=local_env.state, data_dir=local_env.data_dir, env_file=local_env.env_file, throttle_interval=5
    )
    assert throttled["ThrottleInterval"] == 30

    blob = plistlib.dumps(rendered).decode("utf-8")
    for key, value in secrets_data.items():
        if key != "tenant_id":
            assert str(value) not in blob
    assert TOKEN not in blob
    assert "ANTHROPIC" not in blob


def test_write_plist_roundtrip(local_env) -> None:
    path = launchd.write_plist(state_dir=local_env.state, data_dir=local_env.data_dir, env_file=local_env.env_file)
    assert path == local_env.plist_path.resolve()
    loaded = plistlib.loads(path.read_bytes())
    assert loaded["RunAtLoad"] is True
    assert loaded["KeepAlive"] == {"SuccessfulExit": False}
    assert loaded["ProgramArguments"][0] == sys.executable


def test_launchctl_commands(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("CASHNERD_LOCAL_STATE_DIR", raising=False)  # the default state dir keeps the fixed label
    calls: list[tuple[str, ...]] = []

    def _fake(*args: str) -> subprocess.CompletedProcess:
        calls.append(args)
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(launchd, "_launchctl", _fake)
    plist = tmp_path / "x.plist"
    plist.write_text("x")
    launchd.bootstrap_agent(plist)
    domain = launchd._domain()
    assert calls == [
        ("bootout", f"{domain}/{lr_env.LAUNCHD_LABEL}"),
        ("bootstrap", domain, str(plist)),
    ]
    calls.clear()
    launchd.bootout_agent(plist)
    assert calls == [("bootout", f"{domain}/{lr_env.LAUNCHD_LABEL}")]


def test_bootstrap_agent_retries_transient_exit_5(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls: list[tuple[str, ...]] = []
    bootstrap_results = [
        subprocess.CompletedProcess((), 5, "", "Bootstrap failed: 5: Input/output error"),
        subprocess.CompletedProcess((), 5, "", "Bootstrap failed: 5: Input/output error"),
        subprocess.CompletedProcess((), 0, "", ""),
    ]

    def _fake(*args: str) -> subprocess.CompletedProcess:
        calls.append(args)
        if args[0] == "bootstrap":
            return bootstrap_results.pop(0)
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(launchd, "_launchctl", _fake)
    monkeypatch.setattr(launchd.time, "sleep", lambda _s: None)
    plist = tmp_path / "x.plist"
    plist.write_text("x")
    launchd.bootstrap_agent(plist)
    assert [call[0] for call in calls] == ["bootout", "bootstrap", "bootstrap", "bootstrap"]
    assert bootstrap_results == []


def test_bootstrap_agent_raises_after_persistent_failure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(
        launchd, "_launchctl", lambda *a: subprocess.CompletedProcess(a, 5, "", "Input/output error")
    )
    monkeypatch.setattr(launchd.time, "sleep", lambda _s: None)
    with pytest.raises(RuntimeError, match="exit 5"):
        launchd.bootstrap_agent(tmp_path / "x.plist")


def test_agent_status_parses_launchctl_print(monkeypatch: pytest.MonkeyPatch) -> None:
    output = "com.cashnerd.local-runtime = {\n\tstate = running\n\truns = 3\n\tlast exit code = 0\n}\n"
    monkeypatch.setattr(launchd, "_launchctl", lambda *a: subprocess.CompletedProcess(a, 0, output, ""))
    status = launchd.agent_status()
    assert status == {"loaded": True, "runs": 3, "state": "running", "last_exit_code": "0"}
    monkeypatch.setattr(launchd, "_launchctl", lambda *a: subprocess.CompletedProcess(a, 113, "", "not found"))
    assert launchd.agent_status()["loaded"] is False


# ---------------------------------------------------------------------------
# OMP MCP stanza + uninstall
# ---------------------------------------------------------------------------


def test_mcp_stanza_write_and_uninstall_removal(local_env, monkeypatch: pytest.MonkeyPatch) -> None:
    make_minimal_ledger(local_env.db_path, tenant="1")
    local_env.mcp_path.parent.mkdir(parents=True)
    local_env.mcp_path.write_text(
        json.dumps({"mcpServers": {"other": {"type": "stdio", "command": "other"}}}), encoding="utf-8"
    )
    preflight = lr_env.run_preflight(local_env.state)
    written = lr_env.write_omp_mcp_stanza(preflight)
    assert written == local_env.mcp_path.resolve()

    data = json.loads(local_env.mcp_path.read_text(encoding="utf-8"))
    assert data["mcpServers"]["other"] == {"type": "stdio", "command": "other"}
    stanza = data["mcpServers"]["cashnerd-local"]
    assert stanza["type"] == "stdio"
    assert stanza["command"] == sys.executable
    assert stanza["args"] == ["-m", "finance_cli.mcp_server"]
    assert stanza["cwd"] == str(config_module.PROJECT_ROOT)
    assert stanza["env"] == {
        "FINANCE_CLI_DATA_DIR": str(preflight.data_dir),
        "FINANCE_CLI_DB": str(preflight.db_path),
        "FINANCE_CLI_ENV_FILE": str(preflight.env_file),
        "FINANCE_CLI_USER_ID": "1",
        "CASHNERD_LOCAL_MODE": "1",
        "CASHNERD_LOCAL_USER_ID": "1",
        "DB_POOL_MIN": "0",
        "DB_POOL_MAX": "1",
        "DATABASE_URL": "",
        # the fixture pins a non-default state dir; a default install writes no such key
        "CASHNERD_LOCAL_STATE_DIR": str(local_env.state.resolve()),
    }
    assert TOKEN not in local_env.mcp_path.read_text(encoding="utf-8")
    monkeypatch.delenv("CASHNERD_LOCAL_STATE_DIR")
    monkeypatch.setattr(lr_env, "get_state_dir", lambda: local_env.state)
    lr_env.write_omp_mcp_stanza(preflight)
    default_stanza = json.loads(local_env.mcp_path.read_text(encoding="utf-8"))["mcpServers"][lr_env.OMP_MCP_SERVER_NAME]
    assert "CASHNERD_LOCAL_STATE_DIR" not in default_stanza["env"]
    monkeypatch.setenv("CASHNERD_LOCAL_STATE_DIR", str(local_env.state))

    local_env.plist_path.parent.mkdir(parents=True)
    local_env.plist_path.write_bytes(plistlib.dumps({"Label": lr_env.LAUNCHD_LABEL}))
    booted_out: list[Path | None] = []
    monkeypatch.setattr(cli, "bootout_agent", lambda plist_path=None, label=lr_env.LAUNCHD_LABEL: booted_out.append(plist_path))

    assert cli.main(["uninstall"]) == 0
    assert booted_out == [local_env.plist_path.resolve()]
    assert not local_env.plist_path.exists()
    after = json.loads(local_env.mcp_path.read_text(encoding="utf-8"))
    assert "cashnerd-local" not in after["mcpServers"]
    assert "other" in after["mcpServers"]


def test_mcp_stanza_initializes_missing_file_and_remove_is_idempotent(local_env) -> None:
    make_minimal_ledger(local_env.db_path)
    preflight = lr_env.run_preflight(local_env.state)
    assert lr_env.remove_omp_mcp_stanza() is False
    lr_env.write_omp_mcp_stanza(preflight)
    data = json.loads(local_env.mcp_path.read_text(encoding="utf-8"))
    assert data["$schema"].endswith("mcp-schema.json")
    assert list(data["mcpServers"]) == ["cashnerd-local"]
    assert lr_env.remove_omp_mcp_stanza() is True
    assert lr_env.remove_omp_mcp_stanza() is False


def test_start_install_bootstraps_launch_agent_and_leaves_omp_config_untouched(
    local_env, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_minimal_ledger(local_env.db_path, tenant="1")
    local_env.mcp_path.parent.mkdir(parents=True)
    omp_config = json.dumps({"mcpServers": {"other": {"type": "stdio", "command": "other"}}})
    local_env.mcp_path.write_text(omp_config, encoding="utf-8")
    bootstrapped: list[Path] = []
    monkeypatch.setattr(cli, "bootstrap_agent", lambda plist_path: bootstrapped.append(plist_path))
    monkeypatch.setattr(cli, "stop_supervisor", lambda *_a, **_k: None)
    monkeypatch.setattr(cli, "_wait_healthy", lambda *a, **k: True)

    assert cli.main(["start", "--install"]) == 0

    assert bootstrapped == [local_env.plist_path.resolve()]
    assert plistlib.loads(local_env.plist_path.read_bytes())["Label"] == lr_env.launchd_label()
    assert local_env.mcp_path.read_text(encoding="utf-8") == omp_config
    assert "OMP MCP" not in capsys.readouterr().out


def test_mcp_install_and_uninstall_are_explicit_and_touch_only_cashnerd_local(local_env, capsys) -> None:
    make_minimal_ledger(local_env.db_path, tenant="1")
    local_env.mcp_path.parent.mkdir(parents=True)
    other = {"type": "stdio", "command": "other", "env": {"STORAGE_SERVER_URL": "kept: not ours"}}
    local_env.mcp_path.write_text(json.dumps({"mcpServers": {"other": other}}), encoding="utf-8")

    assert cli.main(["mcp", "install"]) == 0
    stanza = json.loads(local_env.mcp_path.read_text(encoding="utf-8"))["mcpServers"]["cashnerd-local"]
    assert stanza["args"] == ["-m", "finance_cli.mcp_server"]
    assert stanza["env"]["FINANCE_CLI_DB"] == str(lr_env.run_preflight(local_env.state).db_path)
    assert {"STORAGE_SERVER_URL", "FINANCE_CLI_STORAGE_CLIENT_ENABLED"}.isdisjoint(stanza["env"])

    assert cli.main(["mcp", "uninstall"]) == 0
    assert json.loads(local_env.mcp_path.read_text(encoding="utf-8")) == {"mcpServers": {"other": other}}
    assert cli.main(["mcp", "uninstall"]) == 0
    assert "No OMP MCP stanza cashnerd-local" in capsys.readouterr().out
    assert json.loads(local_env.mcp_path.read_text(encoding="utf-8")) == {"mcpServers": {"other": other}}


# ---------------------------------------------------------------------------
# Restart policy / circuit breaker
# ---------------------------------------------------------------------------


def test_child_tracker_backoff_then_circuit_breaker() -> None:
    tracker = supervisor.ChildTracker("web")
    results = [tracker.record_exit(float(i)) for i in range(5)]
    assert results == [(True, 0.2), (True, 0.4), (True, 0.8), (True, 1.6), (True, 2.0)]
    assert tracker.record_exit(5.0) == (False, 0.0)
    assert tracker.tripped is True
    assert len(tracker.exit_times) == 6


def test_child_tracker_window_prunes_old_exits() -> None:
    tracker = supervisor.ChildTracker("gateway")
    for i in range(5):
        assert tracker.record_exit(float(i))[0] is True
    should_restart, backoff = tracker.record_exit(1000.0)
    assert (should_restart, backoff) == (True, 0.2)
    assert tracker.exit_times == [1000.0]


def test_circuit_breaker_transitions_state_to_degraded() -> None:
    tracker = supervisor.ChildTracker("web")
    state = {"status": "healthy", "degraded_reason": None}
    for i in range(5):
        restart, _ = supervisor.handle_child_exit(state, tracker, float(i))
        assert restart is True
        assert state["status"] == "starting"
    restart, backoff = supervisor.handle_child_exit(state, tracker, 5.0)
    assert (restart, backoff) == (False, 0.0)
    assert state["status"] == "degraded"
    assert state["degraded_reason"] == "web exited 6 times in 10 minutes"

    other = supervisor.ChildTracker("gateway")
    assert supervisor.handle_child_exit(state, other, 6.0)[0] is True
    assert state["status"] == "degraded"  # degraded is sticky


def test_compute_status() -> None:
    assert cli.compute_status({}, True, True, True) == ("healthy", None)
    assert cli.compute_status({}, False, True, True) == ("stopped", None)
    status, reason = cli.compute_status({"status": "degraded", "degraded_reason": "web exited 6 times in 10 minutes"}, True, True, True)
    assert (status, reason) == ("degraded", "web exited 6 times in 10 minutes")
    status, reason = cli.compute_status({}, True, True, False)
    assert status == "degraded" and reason is not None and "gateway" in reason
    # A supervisor killed without its own stop: say so, with the last pid it recorded.
    status, reason = cli.compute_status({"status": "healthy", "pid": 4242}, False, False, False)
    assert status == "stopped" and reason.startswith("supervisor not running (last seen pid 4242, status healthy)")
    assert cli.compute_status({"status": "stopped", "pid": 4242}, False, False, False) == ("stopped", None)
    # supervisor.json may be stale (its state dir unwritable): the lease's refusal still keeps status off healthy.
    assert cli.compute_status({"status": "healthy"}, True, True, True, writes_paused="writes paused: …") == (
        "degraded",
        "writes paused: …",
    )


# ---------------------------------------------------------------------------
# Logs, open, stop
# ---------------------------------------------------------------------------


def test_rotate_log_if_needed(tmp_path: Path) -> None:
    log_path = tmp_path / "web.log"
    log_path.write_bytes(b"x" * 100)
    supervisor.rotate_log_if_needed(log_path, max_bytes=1000)
    assert log_path.stat().st_size == 100
    assert not (tmp_path / "web.log.1").exists()
    supervisor.rotate_log_if_needed(log_path, max_bytes=50)
    assert log_path.stat().st_size == 0
    assert (tmp_path / "web.log.1").read_bytes() == b"x" * 100


def test_open_with_a_browser_prints_the_public_url_and_without_one_prints_the_login_link(
    local_env, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    from finance_cli.local_runtime import login_codes

    lr_env.load_or_mint_secrets("1", local_env.state)
    ran: list[list[str]] = []
    monkeypatch.setattr(cli.subprocess, "run", lambda cmd, **kw: ran.append(list(cmd)))
    monkeypatch.setattr("webbrowser.open", lambda url, *a, **kw: ran.append(["webbrowser", url]))
    assert cli.main(["open", "--no-browser"]) == 0
    captured = capsys.readouterr()
    printed = captured.out.strip()
    prefix = "http://127.0.0.1:18001/api/auth/local-login?code="
    assert printed.startswith(prefix) and "\n" not in printed
    assert "token=" not in captured.out + captured.err
    assert ran == []
    assert login_codes.redeem_login_code(printed[len(prefix):], local_env.state) is True  # it logs one browser in

    assert cli.main(["open"]) == 0
    out = capsys.readouterr().out
    assert out == "http://127.0.0.1:18001/\n"
    ((*_, login_url),) = ran
    prefix = "http://127.0.0.1:18001/api/auth/local-login?code="
    assert login_url.startswith(prefix)
    # The browser link carries a single-use code; the program has no long-lived login token at all.
    assert "token=" not in login_url
    code = login_url[len(prefix):]
    assert login_codes.redeem_login_code(code, local_env.state) is True
    assert login_codes.redeem_login_code(code, local_env.state) is False


def test_logs_redacts_tokens(local_env, capsys) -> None:
    logs_dir = lr_env.get_state_dir() / "logs"
    logs_dir.mkdir()
    token = "ab" * 32
    (logs_dir / "web.log").write_text(f"one\nGET /api/auth/local-login?token={token} 303\n", encoding="utf-8")
    assert cli.main(["logs", "--lines", "5"]) == 0
    out = capsys.readouterr().out
    assert token not in out
    assert "token=***" in out


def test_stop_without_running_supervisor(local_env, capsys) -> None:
    assert cli.stop_supervisor(local_env.state) is False
    assert cli.main(["stop"]) == 0
    assert "not running" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# Replication (cutover-local-replication, local side)
# ---------------------------------------------------------------------------


def _desk_sync():
    root = str(config_module.PROJECT_ROOT)
    if root not in sys.path:
        sys.path.insert(0, root)
    from infra.user_runtime import cashnerd_desk_sync as ds

    return ds


class _FakeProc:
    """Stand-in child process; records its terminate order into ``events`` when given."""

    _pids = iter(range(50000, 60000))

    def __init__(self, name: str = "child", events: list[str] | None = None) -> None:
        self.pid = next(_FakeProc._pids)
        self.name = name
        self.events = events
        self.returncode: int | None = None

    def poll(self):
        return self.returncode

    def terminate(self) -> None:
        self.returncode = 0
        if self.events is not None:
            self.events.append(f"terminate:{self.name}")

    def kill(self) -> None:
        self.returncode = -9

    def wait(self, timeout=None):
        return self.returncode


@pytest.fixture
def restore_signals():
    saved = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT)}
    yield
    for sig, handler in saved.items():
        signal.signal(sig, handler)


def _enable_replication(local_env, tmp_path: Path) -> Path:
    replica_dir = tmp_path / "replica"
    replica_dir.mkdir(exist_ok=True)
    assert cli.main(["replication", "enable", "--local-replica-dir", str(replica_dir)]) == 0
    return replica_dir


def _patch_supervise(monkeypatch: pytest.MonkeyPatch, events: list[str], *, stop_on_first_probe: bool) -> list[dict]:
    """Patch everything that would spawn or touch the network; returns the recorded ``_spawn_child`` calls."""
    spawned: list[dict] = []

    def _spawn(name, env, logs_dir, web_port):
        spawned.append({"name": name, "env": dict(env)})
        return _FakeProc(name, events)

    def _http_ok(*_args, **_kwargs):
        if stop_on_first_probe:
            os.kill(os.getpid(), signal.SIGTERM)  # handler installed by the supervisor sets its stop event
        return False

    monkeypatch.setattr(supervisor, "_spawn_child", _spawn)
    monkeypatch.setattr(supervisor, "http_ok", _http_ok)
    monkeypatch.setattr(supervisor, "should_run_scheduled_backup", lambda **_kw: False)
    monkeypatch.setattr(db, "initialize_database", lambda db_path=None, **_kw: events.append("migrate"))
    return spawned


def _patch_status_probes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "http_ok", lambda *_a, **_k: False)
    monkeypatch.setattr(cli, "agent_status", lambda: {"loaded": False})


def test_config_roundtrip_keeps_replication_section(local_env, tmp_path: Path) -> None:
    section = {"enabled": True, "local_replica_dir": str(tmp_path / "replica"), "storage_id": "1"}
    local_env.state.mkdir(parents=True, exist_ok=True)
    (local_env.state / "config.json").write_text(json.dumps({"web_port": 19001, "replication": section}), encoding="utf-8")

    first = lr_env.load_or_init_config(local_env.state)
    assert first["replication"] == section
    updated = lr_env.load_or_init_config(local_env.state, data_dir=local_env.data_dir, env_file=local_env.env_file)
    assert updated["replication"] == section
    on_disk = json.loads((local_env.state / "config.json").read_text(encoding="utf-8"))
    assert on_disk["replication"] == section
    assert on_disk["web_port"] == 19001
    assert on_disk["backup_at"] == "03:30"


def test_invalid_replication_section_is_refused_by_preflight(local_env) -> None:
    make_minimal_ledger(local_env.db_path)
    local_env.state.mkdir(parents=True, exist_ok=True)
    (local_env.state / "config.json").write_text(json.dumps({"replication": "nope"}), encoding="utf-8")
    with pytest.raises(lr_env.PreflightError) as excinfo:
        lr_env.run_preflight(local_env.state)
    assert excinfo.value.code == "invalid_config"
    assert "replication" in str(excinfo.value)


def test_status_of_a_stopped_instance_probes_nothing(local_env, capsys, monkeypatch: pytest.MonkeyPatch) -> None:
    """No supervisor record: the default ports and the user's launchd agent belong to whatever else runs there."""
    make_minimal_ledger(local_env.db_path)
    monkeypatch.setattr(cli, "http_ok", lambda url, **_k: pytest.fail(f"status probed {url}"))
    monkeypatch.setattr(cli, "agent_status", lambda: pytest.fail("status queried launchd without an installed plist"))
    header = lr_env.run_preflight(local_env.state).header

    assert cli.main(["status"]) == 1
    assert capsys.readouterr().out.splitlines() == [
        header,
        "status: stopped",
        "supervisor_pid: None",
        "web: down (not running)",
        "gateway: down (not running)",
        f"launchd_agent: not-installed ({lr_env.launchd_label()})",
        "last_backup: none",
        "txn_active: 2",
    ]

    assert cli.main(["status", "--json"]) == 1
    payload = json.loads(capsys.readouterr().out)
    assert set(payload) == {
        "header",
        "status",
        "reason",
        "supervisor_pid",
        "web",
        "gateway",
        "launchd_agent",
        "last_backup",
        "txn_active",
    }
    assert payload["web"] == {"ok": False, "pid": None, "url": None}
    assert payload["launchd_agent"]["installed"] is False


def _guard_stand_in(parent_pid: int) -> subprocess.Popen:
    """A live process with the command line of a child's ``parent_guard`` wrapper naming ``parent_pid`` (the pid
    ``supervisor.json`` records for a child)."""
    return subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)", "finance_cli.local_runtime.parent_guard", "--parent-pid",
         str(parent_pid), "--", "child"]
    )


@pytest.fixture
def stand_ins():
    procs: list[subprocess.Popen] = []

    def spawn(parent_pid: int) -> int:
        procs.append(_guard_stand_in(parent_pid))
        return procs[-1].pid

    yield spawn
    for proc in procs:
        proc.kill()
        proc.wait()


def _dead_pid() -> int:
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait()
    return proc.pid


def test_status_probes_the_ports_its_own_supervisor_recorded(
    local_env, tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch, supervisor_lock, stand_ins
) -> None:
    """Two instances on one machine: each status reports its own record; the other's listeners are never probed."""
    a_web, a_gateway, b_web, b_gateway = 18061, 18062, 18063, 18064
    probed: list[str] = []
    asked: list[tuple[int, int]] = []  # (guard pid, port): whose child must be what listens there
    monkeypatch.setattr(cli, "http_ok", lambda url, **kw: probed.append(url) or True)
    monkeypatch.setattr(cli, "child_listens", lambda guard_pid, port: (asked.append((guard_pid, port)) or True, None))
    make_minimal_ledger(local_env.db_path)
    # Instance A: running (this process stands in for its supervisor, holding A's local.lock); config.json still
    # names the defaults.
    supervisor_lock(local_env.state)
    web_pid, gateway_pid = stand_ins(os.getpid()), stand_ins(os.getpid())
    supervisor.write_supervisor_state(
        local_env.state,
        {"status": "healthy", "pid": os.getpid(), "web_pid": web_pid, "gateway_pid": gateway_pid, "web_port": a_web,
         "gateway_port": a_gateway},
    )
    assert cli.main(["status"]) == 0
    out = capsys.readouterr().out
    assert "status: healthy" in out and f"supervisor_pid: {os.getpid()}" in out
    assert f"web: ok (pid={web_pid}, url=http://127.0.0.1:{a_web}/api/health)" in out
    assert f"gateway: ok (pid={gateway_pid}, url=http://127.0.0.1:{a_gateway}/api/health/ready)" in out
    assert probed == [f"http://127.0.0.1:{a_web}/api/health", f"http://127.0.0.1:{a_gateway}/api/health/ready"]
    assert asked == [(web_pid, a_web), (gateway_pid, a_gateway)]

    # Instance B: its config names B's ports, but it has no running supervisor: stopped, nothing probed.
    probed.clear()
    b_state = tmp_path / "state-b"
    monkeypatch.setenv("CASHNERD_LOCAL_STATE_DIR", str(b_state))
    b_state.mkdir()
    (b_state / "config.json").write_text(json.dumps({"web_port": b_web, "gateway_port": b_gateway}), encoding="utf-8")
    assert cli.main(["status"]) == 1
    out = capsys.readouterr().out
    assert "status: stopped" in out and "web: down (not running)" in out
    assert probed == []


def test_a_stale_record_naming_another_programs_processes_is_never_signalled(
    local_env, tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch, supervisor_lock, stand_ins
) -> None:
    """A's supervisor.json names pids that now belong to program B (B's running supervisor and its children):
    stop, status and start of A treat A as stopped and never touch B."""
    make_minimal_ledger(local_env.db_path)
    b_state = tmp_path / "state-b"
    supervisor_lock(b_state)  # program B runs: this process stands in for its supervisor
    b_record = {
        "status": "healthy", "pid": os.getpid(), "web_pid": stand_ins(os.getpid()), "gateway_pid": stand_ins(os.getpid()),
        "litestream_pid": stand_ins(os.getpid()), "web_port": 18065, "gateway_port": 18066,
    }
    supervisor.write_supervisor_state(b_state, b_record)
    local_env.state.mkdir(parents=True, exist_ok=True)
    supervisor.write_supervisor_state(local_env.state, dict(b_record))  # A's stale record: B's live pids
    signals: list[tuple[int, int]] = []
    monkeypatch.setattr(cli, "_signal", lambda pid, sig: signals.append((pid, sig)))
    monkeypatch.setattr(cli, "http_ok", lambda url, **_k: pytest.fail(f"status of A probed {url}"))
    monkeypatch.setattr(cli, "agent_status", lambda: {"loaded": False})

    assert cli.stop_supervisor(local_env.state) is False
    assert signals == []
    assert "Not signalling web pid" in capsys.readouterr().err
    assert cli.main(["stop"]) == 0
    assert signals == [] and "Local supervisor is not running." in capsys.readouterr().out

    assert cli.main(["status"]) == 1
    out = capsys.readouterr().out
    assert "status: stopped" in out and "supervisor_pid: None" in out and "web: down (not running)" in out

    spawned: list[list[str]] = []

    class _Supervisor:
        def __init__(self, command, **_kwargs) -> None:
            spawned.append(command)
            self.returncode = 0
            lr_env.write_last_error(RuntimeError("stand-in"), local_env.state, code="port_in_use")

        def poll(self):
            return 0

    monkeypatch.setattr(cli.subprocess, "Popen", _Supervisor)
    monkeypatch.setattr(cli, "ensure_migrated_with_backup", lambda *a, **k: None)
    cli.main(["start"])
    assert spawned and spawned[0][-1] == "supervise"  # not "Supervisor already running"
    assert signals == []
    assert supervisor.read_supervisor_state(b_state) == b_record


def test_stop_signals_its_own_supervisor_then_its_children_in_order(
    local_env, monkeypatch: pytest.MonkeyPatch, supervisor_lock, stand_ins
) -> None:
    local_env.state.mkdir(parents=True, exist_ok=True)
    supervisor_lock(local_env.state)  # this process is A's supervisor: signals to it are recorded, not delivered
    web_pid, gateway_pid = stand_ins(os.getpid()), stand_ins(os.getpid())
    supervisor.write_supervisor_state(
        local_env.state, {"status": "healthy", "pid": os.getpid(), "web_pid": web_pid, "gateway_pid": gateway_pid}
    )
    real_signal = cli._signal
    signals: list[tuple[int, int]] = []

    def spy(pid: int, sig: int) -> None:
        signals.append((pid, sig))
        if pid != os.getpid():
            real_signal(pid, sig)

    monkeypatch.setattr(cli, "_signal", spy)
    assert cli.stop_supervisor(local_env.state, timeout=0.3) is True
    assert signals == [
        (os.getpid(), signal.SIGTERM),
        (web_pid, signal.SIGTERM),
        (gateway_pid, signal.SIGTERM),
        (os.getpid(), signal.SIGKILL),
    ]


def test_stop_cleans_up_the_orphaned_children_of_its_dead_supervisor_only(
    local_env, monkeypatch: pytest.MonkeyPatch, stand_ins
) -> None:
    local_env.state.mkdir(parents=True, exist_ok=True)
    dead = _dead_pid()
    orphan, foreign = stand_ins(dead), stand_ins(os.getpid())  # foreign: guarded by a parent that is not A's
    supervisor.write_supervisor_state(
        local_env.state, {"status": "healthy", "pid": dead, "web_pid": orphan, "gateway_pid": foreign}
    )
    signals: list[tuple[int, int]] = []
    real_signal = cli._signal
    monkeypatch.setattr(cli, "_signal", lambda pid, sig: signals.append((pid, sig)) or real_signal(pid, sig))
    assert cli.stop_supervisor(local_env.state, timeout=5) is True
    assert signals == [(orphan, signal.SIGTERM)]


# A web or gateway stand-in: answers every GET with 200 on argv[1], writes its pid to argv[2]. With argv[3] it first
# forks a process of its own session that keeps the listening socket (and writes its pid there): not this program's.
_HTTP_STAND_IN = """
import http.server, os, sys, time
open(sys.argv[2], 'w').write(str(os.getpid()))
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
    def log_message(self, *args):
        pass
server = http.server.HTTPServer(('127.0.0.1', int(sys.argv[1])), Handler)
if len(sys.argv) > 3 and os.fork() == 0:
    os.setsid()
    open(sys.argv[3], 'w').write(str(os.getpid()))
    time.sleep(60)
    os._exit(0)
server.serve_forever()
"""


def _free_port() -> int:
    import socket

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _alive(pid: int) -> bool:
    return supervisor.pid_alive(pid)


def _pid_in(path: Path) -> int | None:
    text = path.read_text(encoding="utf-8").strip() if path.exists() else ""
    return int(text) if text else None


class _StandInProgram:
    """``supervise`` with real web and gateway stand-ins (``_HTTP_STAND_IN``) on free ports, ownership and port checks
    real. ``run(script)`` runs the supervisor in the main thread (it owns the signal handlers) and ``script(program)``
    beside it, then stops it; returns what ``script`` recorded, re-raising its failure."""

    def __init__(self, local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, leak_web: Path | None = None):
        make_minimal_ledger(local_env.db_path)
        self.state_dir = local_env.state
        self.pids = tmp_path / "pids"
        self.pids.mkdir()
        self.ports = {"web": _free_port(), "gateway": _free_port()}
        self.state_dir.mkdir(parents=True, exist_ok=True)
        (self.state_dir / "config.json").write_text(
            json.dumps({"web_port": self.ports["web"], "gateway_port": self.ports["gateway"]}), encoding="utf-8"
        )

        def command(name: str, _web_port: int) -> tuple[list[str], Path]:
            argv = [sys.executable, "-c", _HTTP_STAND_IN, str(self.ports[name]), str(self.pids / name)]
            if name == "web" and leak_web is not None and not leak_web.exists():
                argv.append(str(leak_web))  # the first web only
            return argv, tmp_path

        monkeypatch.setattr(supervisor, "_child_command", command)
        monkeypatch.setattr(supervisor, "_ports_in_use", _REAL_PORTS_IN_USE)
        monkeypatch.setattr(supervisor, "child_listens", _REAL_CHILD_LISTENS)
        monkeypatch.setattr(supervisor, "should_run_scheduled_backup", lambda **_kw: False)
        monkeypatch.setattr(db, "initialize_database", lambda db_path=None, **_kw: None)
        self.observed: dict = {}

    def state(self) -> dict:
        return supervisor.read_supervisor_state(self.state_dir)

    def child(self, name: str) -> int | None:
        return _pid_in(self.pids / name)

    def run(self, script) -> dict:
        import threading

        def body() -> None:
            try:
                script(self)
            except BaseException as exc:  # noqa: BLE001 - re-raised in the test's thread
                self.observed["error"] = exc
            finally:
                os.kill(os.getpid(), signal.SIGTERM)

        thread = threading.Thread(target=body)
        thread.start()
        assert cli.main(["supervise"]) == 0
        thread.join()
        if "error" in self.observed:
            raise self.observed["error"]
        return self.observed


def test_a_child_whose_guard_is_sigkilled_goes_with_it_and_a_new_child_serves(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    """SIGKILL of a child's ``parent_guard`` (the pid ``supervisor.json`` records) takes the child with it within a
    second; a new child, not a leftover, then answers on the port, and the stop leaves nothing listening."""
    program = _StandInProgram(local_env, tmp_path, monkeypatch)

    def script(program: _StandInProgram) -> None:
        _wait_for(lambda: program.state().get("status") == "healthy", 30, "healthy")
        guard, child = program.state()["web_pid"], program.child("web")
        os.kill(guard, signal.SIGKILL)
        began = time.monotonic()
        _wait_for(lambda: not _alive(child), 5, "the web child gone with its guard")
        program.observed["gone_after"] = time.monotonic() - began
        _wait_for(
            lambda: program.state().get("status") == "healthy" and program.state()["web_pid"] != guard,
            15,
            "a new web child serving",
        )
        program.observed.update(
            old=child, new=program.child("web"), guard=program.state()["web_pid"],
            listener_parents=[entry["ppid"] for entry in supervisor.port_listeners(program.ports["web"])],
        )

    observed = program.run(script)
    assert observed["gone_after"] < 1.5
    assert observed["new"] != observed["old"]
    assert observed["listener_parents"] == [observed["guard"]]  # what answers is the new guard's child
    assert not _alive(observed["new"])
    assert supervisor.port_listeners(program.ports["web"]) == []
    assert supervisor.port_listeners(program.ports["gateway"]) == []


def test_a_restart_waits_out_an_unrelated_process_on_the_port_without_signalling_it(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    """The port of a child that ended is held by a process that is not this program's: the supervisor does not
    restart into it (no breaker count), names it in ``status`` with the port_in_use wording, never signals it, and
    starts the child once the port is free."""
    leaker_file = tmp_path / "leaker.pid"
    program = _StandInProgram(local_env, tmp_path, monkeypatch, leak_web=leaker_file)

    def script(program: _StandInProgram) -> None:
        _wait_for(lambda: program.state().get("status") == "healthy" and leaker_file.exists(), 30, "healthy")
        leaker, guard = _pid_in(leaker_file), program.state()["web_pid"]
        os.kill(guard, signal.SIGKILL)
        wording = f"web port {program.ports['web']} is in use by pid {leaker}"
        _wait_for(lambda: wording in (program.state().get("degraded_reason") or ""), 10, "the holder named")
        time.sleep(2)  # several ticks of waiting
        program.observed.update(
            reason=program.state()["degraded_reason"], status=program.state()["status"], leaker_alive=_alive(leaker),
            web_pid=program.state()["web_pid"], exits=program.state()["last_exit"],
        )
        os.kill(leaker, signal.SIGKILL)
        _wait_for(lambda: program.state().get("status") == "healthy", 15, "web started once the port is free")
        program.observed["after"] = program.state()["web_pid"]

    try:
        observed = program.run(script)
    finally:
        leaker = _pid_in(leaker_file)
        if leaker and _alive(leaker):
            os.kill(leaker, signal.SIGKILL)
    assert observed["status"] == "degraded" and observed["leaker_alive"] is True
    assert observed["reason"].endswith("; web starts again once it is free")
    assert observed["web_pid"] is None and observed["after"] is not None
    assert (local_env.state / "last-error.json").exists() is False  # no crash loop, no refusal


def _orphan_of_a_killed_guard(tmp_path: Path, name: str) -> tuple[int, int, int]:
    """A guard stand-in leading its own process group, SIGKILLed once its listening child serves: ``(dead guard pid,
    which is the child's process group, orphaned child pid, port)``."""
    port, pidfile = _free_port(), tmp_path / f"{name}.pid"
    guard = subprocess.Popen(
        [sys.executable, "-c", "import subprocess, sys, time; subprocess.Popen(sys.argv[1:]); time.sleep(60)",
         sys.executable, "-c", _HTTP_STAND_IN, str(port), str(pidfile)],
        process_group=0,
    )
    _wait_for(lambda: supervisor.port_listeners(port), 15, f"{name} child listening")
    guard.kill()
    guard.wait()
    return guard.pid, _pid_in(pidfile), port


def test_stop_reaches_an_orphan_of_this_program_and_never_a_look_alike_of_another(
    local_env, tmp_path: Path, capsys
) -> None:
    """The supervisor and a child's guard were both killed: ``stop`` still ends the child left on this program's port
    (its process group is the recorded guard's), and leaves alone the same leftover of another program and an
    unrelated process on this program's other port."""
    import socket

    local_env.state.mkdir(parents=True, exist_ok=True)
    ours_guard, ours, ours_port = _orphan_of_a_killed_guard(tmp_path, "ours")
    theirs_guard, theirs, _theirs_port = _orphan_of_a_killed_guard(tmp_path, "theirs")
    try:
        with socket.socket() as unrelated:
            unrelated.bind(("127.0.0.1", 0))
            unrelated.listen(1)
            gateway_port = unrelated.getsockname()[1]
            supervisor.write_supervisor_state(
                local_env.state,
                {"status": "healthy", "pid": _dead_pid(), "web_pid": ours_guard, "gateway_pid": _dead_pid(),
                 "web_port": ours_port, "gateway_port": gateway_port},
            )
            assert cli.stop_supervisor(local_env.state) is True
            _wait_for(lambda: not _alive(ours) and supervisor.port_listeners(ours_port) == [], 5, "our orphan gone")
            assert f"Stopped web pid {ours} (" in capsys.readouterr().out
            assert _alive(theirs)
            assert [entry["pid"] for entry in supervisor.port_listeners(gateway_port)] == [os.getpid()]
            assert cli.stop_supervisor(local_env.state) is False
    finally:
        for group in (ours_guard, theirs_guard):
            try:
                os.killpg(group, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass


def test_status_never_reports_healthy_from_a_process_its_supervisor_does_not_own(
    local_env, capsys, monkeypatch: pytest.MonkeyPatch, supervisor_lock, stand_ins
) -> None:
    """Its children are running but something else answers on their ports: status says so instead of healthy."""
    import socket

    make_minimal_ledger(local_env.db_path)
    supervisor_lock(local_env.state)
    monkeypatch.setattr(cli, "http_ok", lambda *_a, **_k: True)  # whatever holds the ports answers health checks
    monkeypatch.setattr(cli, "child_listens", _REAL_CHILD_LISTENS)
    monkeypatch.setattr(cli, "agent_status", lambda: {"loaded": False})
    with socket.socket() as web, socket.socket() as gateway:
        for held in (web, gateway):
            held.bind(("127.0.0.1", 0))
            held.listen(1)
        web_port, gateway_port = web.getsockname()[1], gateway.getsockname()[1]
        supervisor.write_supervisor_state(
            local_env.state,
            {"status": "healthy", "pid": os.getpid(), "web_pid": stand_ins(os.getpid()),
             "gateway_pid": stand_ins(os.getpid()), "web_port": web_port, "gateway_port": gateway_port},
        )
        assert cli.main(["status"]) == 1
    out = capsys.readouterr().out
    assert "status: degraded" in out
    assert f"reason: health check failing: web (port {web_port} is answered by pid {os.getpid()} (" in out
    assert f"not this program's web), gateway (port {gateway_port} is answered by pid {os.getpid()} (" in out
    assert "web: down (" in out and "gateway: down (" in out


def test_instance_lock_probe_never_keeps_the_lock_and_never_fails_a_starting_supervisor(tmp_path: Path) -> None:
    import threading

    from finance_cli.local_runtime import instance_lock

    assert instance_lock.supervisor_pid(tmp_path) is None  # no lock file: nothing ran here, nothing created
    assert not (tmp_path / instance_lock.LOCK_FILE).exists()
    stop = threading.Event()

    def probe() -> None:
        while not stop.is_set():
            instance_lock.supervisor_pid(tmp_path)

    (tmp_path / instance_lock.LOCK_FILE).touch()
    prober = threading.Thread(target=probe)
    prober.start()
    try:
        for _ in range(30):  # a start racing a status or a ledger write's probe still takes the lock
            fd = instance_lock.acquire(tmp_path, 4242)
            assert fd is not None
            assert instance_lock.supervisor_pid(tmp_path) == 4242
            instance_lock.release(fd)
            assert instance_lock.supervisor_pid(tmp_path) is None
    finally:
        stop.set()
        prober.join()
    fd = instance_lock.acquire(tmp_path, 4242)
    assert instance_lock.acquire(tmp_path, 4343) is None  # a second supervisor is refused
    assert instance_lock.supervisor_pid(tmp_path) == 4242
    instance_lock.release(fd)


def test_a_supervisor_from_before_the_pid_record_is_still_found_by_its_open_lock(tmp_path: Path) -> None:
    """The running program's supervisor predates writing its pid into local.lock; status, stop and the lease checks
    run newer code beside it and must still find it (it holds the lock with the file empty)."""
    from finance_cli.local_runtime import instance_lock

    script = (
        "import fcntl, sys, time\n"
        f"h = open({str(tmp_path / instance_lock.LOCK_FILE)!r}, 'a+')\n"
        "fcntl.flock(h, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
        "print('locked', flush=True)\n"
        "time.sleep(60)\n"
    )
    old = subprocess.Popen([sys.executable, "-c", script], stdout=subprocess.PIPE, text=True)
    try:
        assert old.stdout.readline().strip() == "locked"
        assert instance_lock.supervisor_pid(tmp_path) == old.pid
        assert instance_lock.acquire(tmp_path, os.getpid()) is None
    finally:
        old.kill()
        old.wait()
    assert instance_lock.supervisor_pid(tmp_path) is None


def test_replication_enable_writes_section_and_status_reports_it(
    local_env, tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Reading the (empty) replica's writer needs ds.read_writer from the lease primitives.
    make_minimal_ledger(local_env.db_path)
    _patch_status_probes(monkeypatch)
    replica_dir = _enable_replication(local_env, tmp_path)
    capsys.readouterr()

    section = json.loads((local_env.state / "config.json").read_text(encoding="utf-8"))["replication"]
    assert section["enabled"] is True
    assert section["local_replica_dir"] == str(replica_dir.resolve())

    cli.main(["status", "--json"])
    payload = json.loads(capsys.readouterr().out)
    assert payload["replication"]["owner"] == "none"
    assert payload["replication"]["store"] == f"local:{replica_dir.resolve()}"

    cli.main(["status"])
    lines = capsys.readouterr().out.splitlines()
    assert lines[-1].startswith("replication: owner=none gen=0 rev=0 lag=")

    assert cli.main(["replication", "status", "--json"]) == 0
    status_payload = json.loads(capsys.readouterr().out)
    assert status_payload["enabled"] is True
    assert status_payload["replication"]["owner"] == "none"

    assert cli.main(["replication", "disable"]) == 0
    assert json.loads((local_env.state / "config.json").read_text(encoding="utf-8")).get("replication", {}).get("enabled") is not True
    capsys.readouterr()
    cli.main(["status", "--json"])
    assert "replication" not in json.loads(capsys.readouterr().out)


def test_replication_enable_rejects_bucket_with_local_dir(local_env, tmp_path: Path) -> None:
    with pytest.raises(SystemExit):
        cli.main(["replication", "enable", "--bucket", "b", "--local-replica-dir", str(tmp_path)])


def test_handoff_refuses_when_replication_disabled(local_env, capsys) -> None:
    assert cli.main(["handoff"]) != 0
    assert "replication_disabled" in capsys.readouterr().err


@pytest.mark.parametrize("subcommand", [["init", "--adopt-local"], ["compare"], ["adopt-replica"]])
def test_replication_ops_refuse_when_disabled(local_env, capsys, subcommand: list[str]) -> None:
    make_minimal_ledger(local_env.db_path)
    assert cli.main(["replication", *subcommand]) == 1
    assert "replication_disabled" in capsys.readouterr().err


def test_replication_enable_refuses_without_ledger(local_env, tmp_path: Path, capsys) -> None:
    assert cli.main(["replication", "enable", "--local-replica-dir", str(tmp_path / "replica")]) == 2
    assert "Error (missing_ledger)" in capsys.readouterr().err
    config_path = local_env.state / "config.json"
    assert not config_path.exists() or "replication" not in json.loads(config_path.read_text(encoding="utf-8"))


def test_replication_enable_on_a_new_machine_names_the_tenant_to_restore(local_env, tmp_path: Path, capsys) -> None:
    """A new machine has no ledger: `replication enable --storage-id` records the replica to restore from, and the
    next preflight is the restore-on-start case instead of a missing ledger."""
    replica = tmp_path / "replica"
    assert cli.main(["replication", "enable", "--storage-id", "7", "--local-replica-dir", str(replica)]) == 0
    capsys.readouterr()
    section = json.loads((local_env.state / "config.json").read_text(encoding="utf-8"))["replication"]
    assert section["enabled"] is True and section["storage_id"] == "7"

    preflight = lr_env.run_preflight(local_env.state)
    assert preflight.tenant_id == "7" and preflight.txn_active == 0
    assert not local_env.db_path.exists()


def test_supervise_with_empty_replica_refuses_no_replica(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    make_minimal_ledger(local_env.db_path)
    _enable_replication(local_env, tmp_path)
    events: list[str] = []
    spawned = _patch_supervise(monkeypatch, events, stop_on_first_probe=False)

    assert cli.main(["supervise"]) == 0
    payload = json.loads((local_env.state / "last-error.json").read_text(encoding="utf-8"))
    assert payload["code"] == "no_replica"
    assert spawned == []
    assert events == []  # refused before migrating or spawning anything
    with open(local_env.state / "local.lock", "a+") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fh, fcntl.LOCK_UN)


def test_start_prints_replication_refusal_and_exits_zero(
    local_env, tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_minimal_ledger(local_env.db_path)
    _enable_replication(local_env, tmp_path)
    capsys.readouterr()
    monkeypatch.setattr(cli, "http_ok", lambda *_a, **_k: False)
    monkeypatch.setattr(
        cli, "ensure_migrated_with_backup", lambda *a, **k: pytest.fail("replication start must not migrate in the CLI")
    )

    class _RefusingSupervisor(_FakeProc):
        def __init__(self, command, **kwargs) -> None:
            super().__init__("supervisor")
            self.returncode = 0
            lr_env.write_last_error(
                RuntimeError("no replica for tenant 1"), local_env.state, code="no_replica"
            )

    monkeypatch.setattr(cli.subprocess, "Popen", _RefusingSupervisor)
    assert cli.main(["start"]) == 0
    assert "Error (no_replica): no replica for tenant 1" in capsys.readouterr().err


def test_start_offline_readonly_passes_flag_to_supervise_and_skips_cli_migration(
    local_env, tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_minimal_ledger(local_env.db_path)
    _enable_replication(local_env, tmp_path)
    commands: list[list[str]] = []

    def _popen(command, **kwargs):
        commands.append(list(command))
        return _FakeProc("supervisor")

    monkeypatch.setattr(cli.subprocess, "Popen", _popen)
    monkeypatch.setattr(cli, "_wait_healthy", lambda *a, **k: True)
    monkeypatch.setattr(
        cli, "ensure_migrated_with_backup", lambda *a, **k: pytest.fail("offline-readonly start must not migrate")
    )

    assert cli.main(["start", "--offline-readonly"]) == 0
    assert len(commands) == 1
    assert commands[0][-2:] == ["supervise", "--offline-readonly"]

    assert cli.main(["start", "--install", "--offline-readonly"]) == 2
    assert "offline_readonly_unsupported" in capsys.readouterr().err


def test_build_child_env_offline_readonly_sets_flag(local_env) -> None:
    make_minimal_ledger(local_env.db_path)
    preflight = lr_env.run_preflight(local_env.state)
    secrets_data = lr_env.load_or_mint_secrets(preflight.tenant_id, local_env.state)
    default_env = lr_env.build_child_env(preflight, secrets_data, web_port=18001, gateway_port=18002)
    readonly_env = lr_env.build_child_env(
        preflight, secrets_data, web_port=18001, gateway_port=18002, offline_readonly=True
    )
    assert "CASHNERD_LOCAL_READONLY" not in default_env
    assert readonly_env["CASHNERD_LOCAL_READONLY"] == "1"


def test_supervise_offline_readonly_has_no_lease_litestream_or_migration(
    local_env, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    make_minimal_ledger(local_env.db_path)
    events: list[str] = []
    spawned = _patch_supervise(monkeypatch, events, stop_on_first_probe=True)

    assert cli.main(["supervise", "--offline-readonly"]) == 0
    assert [call["name"] for call in spawned] == ["gateway", "web"]
    assert all(call["env"]["CASHNERD_LOCAL_READONLY"] == "1" for call in spawned)
    assert all("FINANCE_GATEWAY_STATE_ROOT" not in call["env"] for call in spawned)  # replication disabled: unchanged
    assert "migrate" not in events
    assert json.loads((local_env.state / "supervisor.json").read_text(encoding="utf-8"))["status"] == "stopped"


class _StubSession:
    """Records the supervisor's calls; stands in for ReplicationSession so loop behavior is tested alone."""

    def __init__(self, events: list[str], *, heartbeat_error: Exception | None = None) -> None:
        self.events = events
        self.heartbeat_error = heartbeat_error
        self.offline_readonly = False
        self.state_dir = None
        self.storage_id = "1"
        self.generation = 3
        self.restored_revision: int | None = 7
        self.archive_dir: Path | None = Path("/tmp/pre-restore-x")
        self.workspace_archive: dict | None = None
        self.replica_lease_expires_at = None

    def litestream_command(self):
        return ["litestream", "replicate", "-config", "stub.yml"], {}, self.state_dir

    def lease_live(self) -> bool:
        return True

    def heartbeat_call_timeout(self, level: int) -> float:
        return 1.0

    def heartbeat_timeout_level(self, attempt_seconds: float) -> int:
        return 0

    def heartbeat(self, *, call_timeout: float | None = None) -> str | None:
        self.events.append("heartbeat")
        if self.heartbeat_error is not None:
            raise self.heartbeat_error
        return None

    def tier1_tick(self):
        return None

    def maybe_refresh_credentials(self, *, call_timeout: float | None = None) -> bool:
        return False

    def flush(self):
        self.events.append("flush")
        return {"status": "success", "durable": True}

    def release(self, *, flush: bool = True):
        self.events.append("release" if flush else "release_noflush")
        return {"status": "success", "durable": True} if flush else None


def _install_stub_session(monkeypatch: pytest.MonkeyPatch, session: _StubSession, events: list[str]) -> list[dict]:
    from finance_cli.local_runtime import replication

    start_calls: list[dict] = []

    def _start(**kwargs):
        start_calls.append(kwargs)
        events.append("session_start")
        return session

    monkeypatch.setattr(replication.ReplicationSession, "start", staticmethod(_start))
    monkeypatch.setattr(
        supervisor, "_spawn_litestream", lambda sess, logs_dir: _FakeProc("litestream", events)
    )
    return start_calls


def test_supervisor_stop_releases_lease_between_app_children_and_litestream(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals, capsys: pytest.CaptureFixture[str]
) -> None:
    make_minimal_ledger(local_env.db_path)
    _enable_replication(local_env, tmp_path)
    events: list[str] = []
    spawned = _patch_supervise(monkeypatch, events, stop_on_first_probe=True)
    session = _StubSession(events)
    start_calls = _install_stub_session(monkeypatch, session, events)

    assert cli.main(["supervise"]) == 0
    out = capsys.readouterr().out
    assert "supervisor: replication: session storage_id=1 generation=3 restored_revision=7 archive=/tmp/pre-restore-x\n" in out
    assert "supervisor: migrate: pending=False backup=none\n" in out

    assert len(start_calls) == 1
    call = start_calls[0]
    assert call["state_dir"] == local_env.state.resolve()
    assert call["data_dir"] == local_env.data_dir.resolve()
    assert call["tenant_id"] == "1"
    assert call["supervisor_pid"] == os.getpid()
    assert call["offline_readonly"] is False
    assert call["code_schema_version"] == db.SCHEMA_VERSION
    assert [c["name"] for c in spawned] == ["gateway", "web"]
    assert all("CASHNERD_LOCAL_READONLY" not in c["env"] for c in spawned)
    assert all(
        c["env"]["FINANCE_GATEWAY_STATE_ROOT"] == str(local_env.data_dir.resolve() / "gateway") for c in spawned
    )
    # restore/lease precede migration; stop order: gateway+web, litestream, then release (final flush + lease release)
    assert events.index("session_start") < events.index("migrate")
    tail = [event for event in events if event.startswith("terminate:") or event == "release"]
    assert tail == ["terminate:gateway", "terminate:web", "terminate:litestream", "release"]
    assert "heartbeat" not in events  # first beat is a full interval after the claim


def test_supervisor_flushes_migrated_schema_to_replica_before_serving(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals, capsys: pytest.CaptureFixture[str]
) -> None:
    make_minimal_ledger(local_env.db_path)
    _enable_replication(local_env, tmp_path)
    events: list[str] = []
    spawned = _patch_supervise(monkeypatch, events, stop_on_first_probe=True)
    real_preflight = supervisor.run_preflight
    monkeypatch.setattr(
        supervisor, "run_preflight", lambda *a, **k: dataclasses.replace(real_preflight(*a, **k), has_pending_migrations=True)
    )
    monkeypatch.setattr(supervisor, "ensure_migrated_with_backup", lambda *a, **k: events.append("migrate"))
    session = _StubSession(events)
    _install_stub_session(monkeypatch, session, events)

    assert cli.main(["supervise"]) == 0
    out = capsys.readouterr().out
    assert "supervisor: post-migration flush: {'status': 'success', 'durable': True}\n" in out
    assert events.index("migrate") < events.index("flush")
    assert events.count("flush") == 1  # the final flush belongs to release(), not a second explicit flush
    assert [c["name"] for c in spawned] == ["gateway", "web"]
    assert "release" in events and "release_noflush" not in events


def test_supervisor_without_pending_migrations_does_not_flush_after_migrate(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    make_minimal_ledger(local_env.db_path)
    _enable_replication(local_env, tmp_path)
    events: list[str] = []
    _patch_supervise(monkeypatch, events, stop_on_first_probe=True)
    session = _StubSession(events)
    _install_stub_session(monkeypatch, session, events)

    assert cli.main(["supervise"]) == 0
    assert "flush" not in events


def test_supervisor_migration_failure_releases_lease_without_flush(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    make_minimal_ledger(local_env.db_path)
    _enable_replication(local_env, tmp_path)
    events: list[str] = []
    spawned = _patch_supervise(monkeypatch, events, stop_on_first_probe=False)

    def _boom(*_a, **_k):
        raise RuntimeError("migration exploded")

    monkeypatch.setattr(supervisor, "ensure_migrated_with_backup", _boom)
    session = _StubSession(events)
    _install_stub_session(monkeypatch, session, events)

    assert cli.main(["supervise"]) == 0
    assert json.loads((local_env.state / "last-error.json").read_text(encoding="utf-8"))["code"] == "migration_failed"
    assert spawned == []
    assert "release_noflush" in events
    assert "release" not in events and "flush" not in events
    assert events.count("release_noflush") == 1  # the exit path must not release a second time


def test_supervisor_post_migration_flush_failure_releases_lease_without_flush(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    from finance_cli.local_runtime import replication

    make_minimal_ledger(local_env.db_path)
    _enable_replication(local_env, tmp_path)
    events: list[str] = []
    spawned = _patch_supervise(monkeypatch, events, stop_on_first_probe=False)
    real_preflight = supervisor.run_preflight
    monkeypatch.setattr(
        supervisor, "run_preflight", lambda *a, **k: dataclasses.replace(real_preflight(*a, **k), has_pending_migrations=True)
    )
    monkeypatch.setattr(supervisor, "ensure_migrated_with_backup", lambda *a, **k: None)
    session = _StubSession(events)

    def _fenced_flush():
        events.append("flush")
        raise replication.ReplicationRefusal("generation_fenced", "fenced during flush")

    session.flush = _fenced_flush
    _install_stub_session(monkeypatch, session, events)

    assert cli.main(["supervise"]) == 0
    assert json.loads((local_env.state / "last-error.json").read_text(encoding="utf-8"))["code"] == "generation_fenced"
    assert spawned == []
    assert events.count("release_noflush") == 1 and "release" not in events


def test_supervisor_litestream_spawn_failure_releases_lease_without_flush(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    make_minimal_ledger(local_env.db_path)
    _enable_replication(local_env, tmp_path)
    events: list[str] = []
    spawned = _patch_supervise(monkeypatch, events, stop_on_first_probe=False)
    session = _StubSession(events)
    _install_stub_session(monkeypatch, session, events)

    def _no_litestream(sess, logs_dir):
        raise FileNotFoundError("litestream: not found")

    monkeypatch.setattr(supervisor, "_spawn_litestream", _no_litestream)

    assert cli.main(["supervise"]) == 0
    assert json.loads((local_env.state / "last-error.json").read_text(encoding="utf-8"))["code"] == "litestream_unavailable"
    assert spawned == []
    assert events.count("release_noflush") == 1
    assert "release" not in events


def test_supervisor_litestream_spawn_refusal_releases_lease_without_flush(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    from finance_cli.local_runtime import replication

    make_minimal_ledger(local_env.db_path)
    _enable_replication(local_env, tmp_path)
    events: list[str] = []
    spawned = _patch_supervise(monkeypatch, events, stop_on_first_probe=False)
    session = _StubSession(events)
    _install_stub_session(monkeypatch, session, events)

    def _vanished(sess, logs_dir):
        raise replication.ReplicationRefusal("litestream_unavailable", "litestream binary not found")

    monkeypatch.setattr(supervisor, "_spawn_litestream", _vanished)

    assert cli.main(["supervise"]) == 0
    assert json.loads((local_env.state / "last-error.json").read_text(encoding="utf-8"))["code"] == "litestream_unavailable"
    assert spawned == []
    assert events.count("release_noflush") == 1
    assert "release" not in events


def test_cli_refusal_codes_derive_from_replication_module(
    local_env, tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    from finance_cli.local_runtime import replication

    assert not hasattr(cli, "_REPLICATION_REFUSAL_CODES")
    assert "litestream_unavailable" in replication.ReplicationRefusal.CODES
    make_minimal_ledger(local_env.db_path)
    _enable_replication(local_env, tmp_path)
    capsys.readouterr()
    for code in ("litestream_unavailable", "offline_readonly"):
        lr_env.write_last_error(RuntimeError(f"boom {code}"), local_env.state, code=code)
        assert cli._report_replication_refusal(local_env.state) is True
        assert f"Error ({code}): boom {code}" in capsys.readouterr().err
    lr_env.write_last_error(RuntimeError("unrelated"), local_env.state, code="migration_failed")
    assert cli._report_replication_refusal(local_env.state) is False


def test_cli_store_label_expands_and_resolves_local_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    local = SimpleNamespace(local_replica_dir="~/replica/../replica", bucket=None)
    assert cli._store_label(local) == f"local:{(tmp_path / 'replica').resolve()}"
    s3 = SimpleNamespace(local_replica_dir=None, bucket="desk-bucket")
    assert cli._store_label(s3) == "s3:desk-bucket"


def test_cli_replication_status_delegates_to_status_report(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from finance_cli.local_runtime import replication

    make_minimal_ledger(local_env.db_path)
    replica_dir = _enable_replication(local_env, tmp_path)
    calls: list[dict] = []
    sentinel = {"owner": "other:hosted", "generation": 4, "revision": 9, "lag_seconds": 2, "store": "x"}

    def _status_report(**kwargs):
        calls.append(kwargs)
        return sentinel

    monkeypatch.setattr(replication, "status_report", _status_report)
    assert cli._replication_status(local_env.state, "1") == sentinel
    assert len(calls) == 1
    assert calls[0]["state_dir"] == local_env.state
    assert calls[0]["storage_id"] == "1"
    assert calls[0]["cfg"].local_replica_dir == str(replica_dir.resolve())

    def _broken(**_kwargs):
        raise RuntimeError("replica unreadable")

    monkeypatch.setattr(replication, "status_report", _broken)
    degraded = cli._replication_status(local_env.state, "1")
    assert degraded["owner"] == "unknown"
    assert degraded["store"] == f"local:{replica_dir.resolve()}"


def test_supervisor_heartbeat_refusal_terminates_children_and_exits_zero(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    from finance_cli.local_runtime import replication

    make_minimal_ledger(local_env.db_path)
    _enable_replication(local_env, tmp_path)
    real_load = replication.load_config
    monkeypatch.setattr(
        replication, "load_config", lambda state_dir=None: dataclasses.replace(real_load(state_dir), heartbeat_seconds=0)
    )
    events: list[str] = []
    _patch_supervise(monkeypatch, events, stop_on_first_probe=False)
    session = _StubSession(events, heartbeat_error=replication.ReplicationRefusal("lease_lost", "lease lost to hosted"))
    _install_stub_session(monkeypatch, session, events)

    assert cli.main(["supervise"]) == 0

    payload = json.loads((local_env.state / "last-error.json").read_text(encoding="utf-8"))
    assert payload["code"] == "lease_lost"
    assert "lease lost to hosted" in payload["error"]
    assert {"terminate:gateway", "terminate:web", "terminate:litestream"} <= set(events)
    assert "release" not in events  # a lost lease is not released


def test_supervise_with_seeded_replica_starts_litestream_child(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    # Needs ds.claim_writer / release_writer / read_writer from the writer-lease primitives.
    ds = _desk_sync()
    make_minimal_ledger(local_env.db_path)
    replica_dir = _enable_replication(local_env, tmp_path)
    seed_dir = tmp_path / "seed"
    seed_dir.mkdir()
    make_minimal_ledger(seed_dir / "finance.db")
    store = ds.LocalReplicaStore(replica_dir)
    seeded = ds.flush_verify_restore(user_dir=seed_dir, storage_id="1", generation=1, replica_store=store, snapshot=True)
    assert seeded["status"] == "success"

    events: list[str] = []
    spawned = _patch_supervise(monkeypatch, events, stop_on_first_probe=True)
    popen_calls: list[dict] = []

    def _popen(argv, **kwargs):
        popen_calls.append({"argv": list(argv), "env": dict(kwargs.get("env") or {})})
        return _FakeProc("litestream", events)

    monkeypatch.setattr(supervisor, "GuardedChild", _popen)

    assert cli.main(["supervise"]) == 0

    assert not (local_env.state / "last-error.json").exists()
    assert [call["name"] for call in spawned] == ["gateway", "web"]
    assert len(popen_calls) == 1
    argv = popen_calls[0]["argv"]
    assert "replicate" in argv and "-config" in argv
    assert Path(argv[argv.index("-config") + 1]).is_file()
    assert "AWS_ACCESS_KEY_ID" not in popen_calls[0]["env"]  # directory mode carries no credentials
    writer, _etag = ds.read_writer(store, "1")
    assert writer is None or writer.get("released_at")  # released on stop (tombstone once the hosted side lands it)


# ---------------------------------------------------------------------------
# Writer lease across a replica outage (w-1bcb81) and a health probe that never waits on the replica (w-589d9b)
# ---------------------------------------------------------------------------


def _sigterm_supervisor(state_dir: Path) -> None:
    """SIGTERM this process once the supervisor's handler is in place (it writes supervisor.json after installing it)."""
    _wait_for(lambda: (state_dir / "supervisor.json").exists(), 15, "supervisor.json")
    os.kill(os.getpid(), signal.SIGTERM)


class _FlakyStore:
    """A directory replica whose every call fails like an unreachable S3 endpoint while ``down`` is set, and hangs
    like a stalled one (a hung connection, DNS, a long client timeout) while ``flowing`` is cleared."""

    def __init__(self, inner) -> None:
        import threading

        self.inner = inner
        self.down = False
        self.flowing = threading.Event()
        self.flowing.set()

    def __getattr__(self, name):
        attr = getattr(self.inner, name)
        if not callable(attr):
            return attr

        def call(*args, **kwargs):
            self.flowing.wait()
            if self.down:
                raise ConnectionError('Could not connect to the endpoint URL: "http://replica.invalid/"')
            return attr(*args, **kwargs)

        return call


def _wait_for(predicate, timeout: float, what: str) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise AssertionError(f"timed out after {timeout}s waiting for {what}")


class _LeaseRig:
    """``supervise`` over a seeded directory replica behind a ``_FlakyStore`` with a short lease TTL.

    ``run(script)`` runs the supervisor in the main thread (it owns the signal handlers) and ``script(rig)`` in a
    thread that ends it with SIGTERM.
    """

    def __init__(
        self, local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, ttl: int, beat: int, full_schema: bool = False
    ) -> None:
        from finance_cli.local_runtime import replication

        ds = _desk_sync()
        self.env = local_env
        self.events: list[str] = []
        self.litestream_stops: list[datetime] = []  # when each Litestream got its first SIGTERM
        make_ledger = _make_full_ledger if full_schema else make_minimal_ledger
        make_ledger(local_env.db_path)
        replica_dir = _enable_replication(local_env, tmp_path)
        seed_dir = tmp_path / "seed"
        seed_dir.mkdir()
        make_ledger(seed_dir / "finance.db")
        self.inner = ds.LocalReplicaStore(replica_dir)
        assert ds.flush_verify_restore(
            user_dir=seed_dir, storage_id="1", generation=1, replica_store=self.inner, snapshot=True
        )["status"] == "success"
        self.store = _FlakyStore(self.inner)

        real_load = replication.load_config
        monkeypatch.setattr(
            replication,
            "load_config",
            lambda state_dir=None: dataclasses.replace(
                real_load(state_dir), lease_ttl_seconds=ttl, heartbeat_seconds=beat, tier1_interval_seconds=1
            ),
        )
        monkeypatch.setattr(replication, "build_replica_store", lambda cfg, credentials=None: self.store)
        monkeypatch.setattr(replication.shutil, "which", lambda binary: binary)

        def _spawn_child(name, env, logs_dir, web_port):
            self.events.append(f"spawn:{name}")
            return _FakeProc(name, self.events)

        def _spawn_litestream(session, logs_dir):
            self.events.append("spawn:litestream")
            return _ClockedProc("litestream", self.events, self.litestream_stops)

        monkeypatch.setattr(supervisor, "_spawn_child", _spawn_child)
        monkeypatch.setattr(supervisor, "_spawn_litestream", _spawn_litestream)
        monkeypatch.setattr(supervisor, "http_ok", lambda *_a, **_k: True)
        monkeypatch.setattr(supervisor, "should_run_scheduled_backup", lambda **_kw: False)
        monkeypatch.setattr(db, "initialize_database", lambda db_path=None, **_kw: None)
        # The stand-in children are no processes: status counts them as serving.
        monkeypatch.setattr(cli, "_child_health", lambda run, found: {"web": (True, None), "gateway": (True, None)})
        monkeypatch.setattr(cli, "agent_status", lambda: {"loaded": False})

    def state(self) -> dict:
        path = self.env.state / "supervisor.json"
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}

    def writer(self) -> dict:
        writer, _etag = _desk_sync().read_writer(self.inner, "1")
        return writer

    def status_lines(self) -> list[str]:
        """What `cashnerd status` prints (its own lines only; supervisor log lines share stdout)."""
        import contextlib
        import io

        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            cli.main(["status"])
        return [line for line in buffer.getvalue().splitlines() if line.startswith(("status:", "reason:"))]

    def run(self, script) -> int:
        import threading

        failures: list[BaseException] = []

        def _drive() -> None:
            try:
                script(self)
            except BaseException as exc:  # surfaced in the main thread below
                failures.append(exc)
            finally:
                _sigterm_supervisor(self.env.state)

        driver = threading.Thread(target=_drive)
        driver.start()
        code = cli.main(["supervise"])
        driver.join()
        if failures:
            raise failures[0]
        return code


def _rows(db_path: Path) -> list[str]:
    conn = sqlite3.connect(db_path)
    try:
        return sorted(row[0] for row in conn.execute("SELECT id FROM transactions"))
    finally:
        conn.close()


def test_outage_shorter_than_the_lease_ttl_does_not_interrupt_service(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    from finance_cli import durability

    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=7, beat=1)  # local deadline: 4 s after each renewal
    seen: list[tuple[str, bool]] = []

    def script(rig: _LeaseRig) -> None:
        _wait_for(lambda: rig.state().get("status") == "healthy", 10, "healthy")
        time.sleep(1.2)  # at least one renewal before the outage
        rig.store.down = True
        deadline = time.monotonic() + 1.5
        while time.monotonic() < deadline:
            seen.append((rig.state()["status"], durability.local_writes_locked(local_env.db_path)))
            time.sleep(0.1)
        rig.store.down = False
        time.sleep(2.0)
        seen.append((rig.state()["status"], durability.local_writes_locked(local_env.db_path)))
        assert rig.status_lines() == ["status: healthy"]

    assert rig.run(script) == 0
    assert set(seen) == {("healthy", False)}  # never degraded, never read-only
    assert rig.events.count("spawn:litestream") == 1  # Litestream ran through the outage
    assert not (local_env.state / "last-error.json").exists()


def test_outage_longer_than_the_lease_ttl_serves_reads_then_resumes_by_itself(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    from finance_cli import durability

    ds = _desk_sync()
    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=2, beat=1)
    observed: dict = {}

    def script(rig: _LeaseRig) -> None:
        _wait_for(lambda: rig.state().get("status") == "healthy", 10, "healthy")
        observed["writer_before"] = rig.writer()
        conn = sqlite3.connect(local_env.db_path)
        conn.execute("INSERT INTO transactions (id, is_active) VALUES ('before-outage', 1)")
        conn.commit()
        conn.close()

        rig.store.down = True
        _wait_for(lambda: rig.state().get("status") == "degraded", 10, "degraded on lease expiry")
        observed["degraded_state"] = rig.state()
        observed["locked_during"] = durability.local_writes_locked(local_env.db_path)
        refusal = durability.writer_refusal(local_env.db_path)
        observed["refusal"] = (refusal.code, refusal.message, refusal.next_steps)
        observed["status_during"] = rig.status_lines()
        # The lease guard stops Litestream on its own tick, at most _GUARD_TICK_SECONDS after the status says so.
        _wait_for(lambda: "terminate:litestream" in rig.events, 2, "litestream stopped by the lease guard")
        observed["events_during"] = list(rig.events)

        rig.store.down = False
        _wait_for(lambda: rig.state().get("status") == "healthy", 20, "healthy again after the replica returns")
        observed["locked_after"] = durability.local_writes_locked(local_env.db_path)
        observed["writer_after"] = rig.writer()
        observed["status_after"] = rig.status_lines()
        conn = sqlite3.connect(local_env.db_path)
        conn.execute("INSERT INTO transactions (id, is_active) VALUES ('after-outage', 1)")
        conn.commit()
        conn.close()

    assert rig.run(script) == 0

    state = observed["degraded_state"]
    assert state["litestream_pid"] is None
    assert state["web_pid"] and state["gateway_pid"]  # reads keep being served
    assert state["degraded_reason"].startswith("writer lease expired: the replica could not be reached")
    assert "Could not connect to the endpoint URL" in state["degraded_reason"]
    assert observed["locked_during"] is True
    code, message, next_steps = observed["refusal"]
    assert code == "replica_unreachable"
    assert message.startswith("Read-only while the backup connection is down")
    assert "cashnerd start" not in message and next_steps == ["cashnerd status"]
    assert observed["status_during"][0] == "status: degraded"
    assert observed["status_during"][1].startswith("reason: writer lease expired")
    assert "terminate:litestream" in observed["events_during"]
    assert not any(e.startswith("terminate:") and e != "terminate:litestream" for e in observed["events_during"])

    # Renewed, not re-claimed: same holder and generation, so no other writer published in between.
    before, after = observed["writer_before"], observed["writer_after"]
    assert (after["holder_id"], after["generation"]) == (before["holder_id"], before["generation"])
    assert observed["locked_after"] is False
    assert observed["status_after"] == ["status: healthy"]
    assert rig.events.count("spawn:litestream") == 2
    assert not (local_env.state / "last-error.json").exists()

    # The final flush on stop carries both writes, each once, under the one generation.
    manifest, _etag = ds.read_replica_manifest(rig.inner, "1")
    assert manifest["generation"] == before["generation"]
    restored = tmp_path / "restored"
    restored.mkdir()
    ds.restore_from_replica(
        user_dir=restored, storage_id="1", generation=manifest["generation"], replica_store=rig.inner
    )
    assert _rows(restored / "finance.db") == ["after-outage", "before-outage", "inactive", "t0", "t1"]


def test_lease_taken_by_another_writer_is_a_hard_stop_with_a_clear_message(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    from finance_cli import durability

    ds = _desk_sync()
    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=2, beat=1)

    def script(rig: _LeaseRig) -> None:
        _wait_for(lambda: rig.state().get("status") == "healthy", 10, "healthy")
        future = datetime.now().astimezone() + timedelta(seconds=10_000)
        ds.claim_writer(replica_store=rig.inner, storage_id="1", kind="hosted", holder_id="hosted:c2", now=future)
        _wait_for(lambda: rig.state().get("status") == "stopped", 10, "stopped after the fence")

    assert rig.run(script) == 0

    payload = json.loads((local_env.state / "last-error.json").read_text(encoding="utf-8"))
    assert payload["code"] == "lease_lost"
    assert "lost to another writer" in payload["error"] and "hosted:c2" in payload["error"]
    assert {"terminate:gateway", "terminate:web", "terminate:litestream"} <= set(rig.events)
    assert rig.events.count("spawn:litestream") == 1  # no retry against a fenced lease
    assert rig.writer()["holder_id"] == "hosted:c2"  # never released or overwritten by this machine

    lines = rig.status_lines()
    assert lines[0] == "status: stopped"
    assert lines[1].startswith("reason: lease_lost: writer lease lost to another writer")
    refusal = durability.writer_refusal(local_env.db_path)
    assert refusal.code == "live_elsewhere" and "hosted:c2" in refusal.message


def test_health_probe_does_not_wait_behind_replica_sync_or_the_catch_up_backup(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    import threading

    make_minimal_ledger(local_env.db_path)
    _enable_replication(local_env, tmp_path)
    events: list[str] = []
    release = threading.Event()

    class _SlowSession(_StubSession):
        def tier1_tick(self):
            events.append("tier1")
            release.wait(10)  # a first full sidecar upload over a slow replica
            return None

    def _slow_backup(_preflight):
        events.append("backup")
        release.wait(10)  # export + verify + Secrets Manager round-trips
        return "/tmp/bundle", datetime.now().isoformat()

    _install_stub_session(monkeypatch, _SlowSession(events), events)
    monkeypatch.setattr(supervisor, "_spawn_child", lambda name, env, logs_dir, web_port: _FakeProc(name, events))
    monkeypatch.setattr(supervisor, "http_ok", lambda *_a, **_k: True)
    monkeypatch.setattr(supervisor, "should_run_scheduled_backup", lambda **_kw: True)
    monkeypatch.setattr(supervisor, "run_scheduled_backup", _slow_backup)
    monkeypatch.setattr(db, "initialize_database", lambda db_path=None, **_kw: None)
    observed: dict = {}

    def _drive() -> None:
        try:
            path = local_env.state / "supervisor.json"
            _wait_for(
                lambda: path.exists() and json.loads(path.read_text(encoding="utf-8")).get("status") == "healthy",
                3,
                "healthy while tier-1 and the backup are still running",
            )
            observed["blocked"] = {"tier1", "backup"} <= set(events)
        finally:
            release.set()
            _sigterm_supervisor(local_env.state)

    driver = threading.Thread(target=_drive)
    driver.start()
    assert cli.main(["supervise"]) == 0
    driver.join()
    assert observed.get("blocked") is True
    final = json.loads((local_env.state / "supervisor.json").read_text(encoding="utf-8"))
    assert final["last_backup_path"] == "/tmp/bundle"  # the off-loop backup's result still lands in state


# ---------------------------------------------------------------------------
# Ports, start wait, LaunchAgent label per state dir
# ---------------------------------------------------------------------------


def test_supervise_refuses_a_taken_port_naming_it_before_spawning_or_claiming(
    local_env, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    import socket

    make_minimal_ledger(local_env.db_path)
    with socket.socket() as holder:
        holder.bind(("127.0.0.1", 0))
        holder.listen(1)
        taken = holder.getsockname()[1]
        with socket.socket() as spare:
            spare.bind(("127.0.0.1", 0))
            free = spare.getsockname()[1]
        local_env.state.mkdir(parents=True, exist_ok=True)
        (local_env.state / "config.json").write_text(json.dumps({"web_port": taken, "gateway_port": free}))
        monkeypatch.setattr(supervisor, "_ports_in_use", _REAL_PORTS_IN_USE)
        spawned: list[str] = []
        monkeypatch.setattr(supervisor, "_spawn_child", lambda name, *a, **k: spawned.append(name))

        assert cli.main(["supervise"]) == 0

    payload = json.loads((local_env.state / "last-error.json").read_text(encoding="utf-8"))
    assert payload["code"] == "port_in_use"
    assert f"web port {taken} is in use by pid {os.getpid()}" in payload["error"]
    assert f"gateway port {free}" not in payload["error"]
    assert spawned == []


def test_start_stops_waiting_once_this_start_is_refused_or_crash_loops(
    local_env, monkeypatch: pytest.MonkeyPatch
) -> None:
    import threading

    local_env.state.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(cli, "http_ok", lambda *_a, **_k: False)
    since = supervisor.datetime.now(supervisor.timezone.utc).isoformat()
    time.sleep(0.01)

    lr_env.write_last_error(RuntimeError("an earlier run's error"), local_env.state, code="old")
    began = time.monotonic()
    assert cli._wait_healthy(1.2, None, local_env.state, "9999") is False  # written before this start
    assert time.monotonic() - began >= 1.0  # a stale last-error does not cut the wait short

    for code in ("port_in_use", "child_crash_loop"):  # a refusal, or the breaker (it writes last-error too)
        lr_env.clear_last_error(local_env.state)
        threading.Thread(
            target=lambda code=code: (time.sleep(0.2), lr_env.write_last_error(RuntimeError(code), local_env.state, code=code))
        ).start()
        began = time.monotonic()
        assert cli._wait_healthy(30, None, local_env.state, since) is False
        assert time.monotonic() - began < 5


def test_start_on_a_taken_port_prints_only_the_reason_and_exits_one(
    local_env, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_minimal_ledger(local_env.db_path)
    monkeypatch.setattr(cli, "http_ok", lambda *_a, **_k: False)
    monkeypatch.setattr(cli, "ensure_migrated_with_backup", lambda *a, **k: None)

    class _RefusingSupervisor(_FakeProc):
        def __init__(self, command, **kwargs) -> None:
            super().__init__("supervisor")
            self.returncode = 0
            lr_env.write_last_error(RuntimeError("web port 18001 is in use by pid 7 (python3)"), local_env.state, code="port_in_use")

    monkeypatch.setattr(cli.subprocess, "Popen", _RefusingSupervisor)
    capsys.readouterr()
    assert cli.main(["start"]) == 1
    err = capsys.readouterr().err
    assert err.strip() == "Error (port_in_use): web port 18001 is in use by pid 7 (python3)"


def test_launchd_label_is_the_fixed_one_only_for_the_default_state_dir(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("CASHNERD_LAUNCHD_PLIST_PATH", raising=False)
    monkeypatch.delenv("CASHNERD_LOCAL_STATE_DIR", raising=False)
    assert lr_env.launchd_label() == lr_env.LAUNCHD_LABEL
    monkeypatch.setenv("CASHNERD_LOCAL_STATE_DIR", str(tmp_path / ".cashnerd" / "local"))
    assert lr_env.launchd_label() == lr_env.LAUNCHD_LABEL

    monkeypatch.setenv("CASHNERD_LOCAL_STATE_DIR", str(tmp_path / "rehearsal" / "state"))
    label = lr_env.launchd_label()
    assert label != lr_env.LAUNCHD_LABEL and label.startswith(f"{lr_env.LAUNCHD_LABEL}.")
    assert lr_env.get_launchd_plist_path() == (tmp_path / "Library" / "LaunchAgents" / f"{label}.plist").resolve()
    queried: list[tuple[str, ...]] = []
    monkeypatch.setattr(launchd, "_launchctl", lambda *a: queried.append(a) or subprocess.CompletedProcess(a, 113, "", ""))
    assert launchd.agent_status()["loaded"] is False
    assert queried == [("print", f"{launchd._domain()}/{label}")]


# ---------------------------------------------------------------------------
# Write fence for connections opened before the lease lapsed (PRIVRUNTIME-LOCAL-WRITER-LEASE)
# ---------------------------------------------------------------------------


def test_connections_opened_under_the_lease_cannot_commit_once_it_lapses_and_can_after_renewal(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, supervisor_lock
) -> None:
    from finance_cli import durability
    from finance_cli.local_runtime import replication
    from finance_cli.telegram_bot.store import BotStore
    from finance_cli.user_provisioning import stamp_tenant_marker

    db.initialize_database(local_env.db_path)
    with db.connect(local_env.db_path) as conn:
        stamp_tenant_marker(conn, "1", db_path=local_env.db_path)
        conn.commit()
    replica_dir = _enable_replication(local_env, tmp_path)
    assert cli.main(["replication", "init", "--adopt-local"]) == 0
    store = _FlakyStore(_desk_sync().LocalReplicaStore(replica_dir))
    monkeypatch.setattr(replication, "build_replica_store", lambda cfg, credentials=None: store)
    monkeypatch.setattr(replication.shutil, "which", lambda binary: binary)
    # Local write deadline: 5 s after each renewal, 2 s before the replica's lease ends.
    cfg = dataclasses.replace(replication.load_config(local_env.state), lease_ttl_seconds=7, heartbeat_seconds=3)
    supervisor_lock(local_env.state)  # this process is the supervisor the session records
    session = replication.ReplicationSession.start(
        cfg=cfg,
        state_dir=local_env.state.resolve(),
        data_dir=local_env.data_dir.resolve(),
        tenant_id="1",
        supervisor_pid=os.getpid(),
        code_schema_version=db.SCHEMA_VERSION,
    )
    worker = supervisor._ReplicationWorker(session, cfg)
    worker.start()

    def messages() -> list[str]:
        with db.connect(local_env.db_path) as reader:
            return [row[0] for row in reader.execute("SELECT content FROM bot_chat_messages ORDER BY id")]

    try:
        # Opened while the lease is live, as a chat turn, a gateway turn or a raw sidecar would.
        bot_store = BotStore(local_env.db_path)
        bot_store.startup()
        held = db.connect(local_env.db_path, busy_timeout=200)
        raw = sqlite3.connect(local_env.db_path, timeout=0.2)
        reader_txn = db.connect(local_env.db_path, busy_timeout=200)
        reader_txn.execute("BEGIN")
        reader_txn.execute("SELECT COUNT(*) FROM bot_chat_messages").fetchone()  # a transaction that only read so far
        bot_store.save_user_message("before the outage", "r1")
        straddler = db.connect(local_env.db_path, busy_timeout=200)
        straddler.execute("INSERT INTO bot_chat_messages (role, content) VALUES ('user', 'open before the deadline')")

        store.down = True
        _wait_for(lambda: not session.lease_live(), 10, "local deadline")
        # A transaction already writing at the deadline is not waited out: its commit is refused and rolled back.
        with pytest.raises(sqlite3.OperationalError, match="readonly database") as lapsed:
            straddler.commit()
        assert not straddler.in_transaction
        refusal = durability.refusal_for_error(lapsed.value, local_env.db_path)
        assert refusal is not None and refusal.code == "replica_unreachable"
        assert datetime.now().astimezone() < session.replica_lease_expires_at  # refused before the replica lease expired

        bot_store.save_user_message("during the outage", "r2")  # BotStore logs and swallows the failure
        # Outside a transaction the lease gate switches the connection to query_only: refused at once, no busy wait.
        with pytest.raises(sqlite3.OperationalError, match="readonly database") as locked:
            held.execute("INSERT INTO bot_chat_messages (role, content) VALUES ('user', 'held during')")
        refusal = durability.refusal_for_error(locked.value, local_env.db_path)
        assert refusal is not None and refusal.code == "replica_unreachable"
        assert refusal.message.startswith("Read-only while the backup connection is down")
        # A db.connect() transaction that has only read cannot start writing on a snapshot others committed past.
        with pytest.raises(sqlite3.OperationalError, match="database is locked"):
            reader_txn.execute("INSERT INTO bot_chat_messages (role, content) VALUES ('user', 'read then write')")
        reader_txn.rollback()
        # A raw sqlite3 handle skips the gate and commits locally. Nobody claimed (the renewal below proves it), so
        # this machine was the only writer and the row is published after the renewal like any other.
        raw.execute("INSERT INTO bot_chat_messages (role, content) VALUES ('user', 'raw during')")
        raw.commit()
        fresh = db.connect(local_env.db_path)
        with pytest.raises(sqlite3.OperationalError, match="readonly database"):
            fresh.execute("INSERT INTO bot_chat_messages (role, content) VALUES ('user', 'fresh during')")
        fresh.close()
        assert held.execute("SELECT COUNT(*) FROM bot_chat_messages").fetchone()[0] == 2  # reads still served
        held.rollback()

        store.down = False
        _wait_for(session.lease_live, 15, "renewal")
        bot_store.save_user_message("after recovery", "r3")
        held.execute("INSERT INTO bot_chat_messages (role, content) VALUES ('user', 'held after')")
        held.commit()  # the same connection, no reopen needed
        raw.execute("INSERT INTO bot_chat_messages (role, content) VALUES ('user', 'raw after')")
        raw.commit()
        assert messages() == ["before the outage", "raw during", "after recovery", "held after", "raw after"]
    finally:
        worker.stop()
        bot_store.shutdown()
        for conn in (held, raw, reader_txn, straddler):
            conn.close()


class _SlowReplica:
    """A directory replica seen through the heartbeat's client: the heartbeat thread's calls take ``delay`` seconds
    (the first ``slow_calls`` of them; all when None), or never answer while ``hang`` is set. Like botocore with one
    attempt per call, a call that would take longer than the session's current per-call timeout fails at that timeout."""

    def __init__(self, inner, *, delay: float = 0.0, slow_calls: int | None = 0, hang: bool = False) -> None:
        self.inner = inner
        self.delay = delay
        self.slow_calls = slow_calls
        self.hang = hang
        self.session = None

    def __getattr__(self, name):
        import threading

        attr = getattr(self.inner, name)
        if not callable(attr):
            return attr

        def call(*args, **kwargs):
            if threading.current_thread().name == "replication-heartbeat":
                timeout = self.session.lease_call_timeout
                slow = self.slow_calls is None or self.slow_calls > 0
                if self.hang or (slow and self.delay > timeout):
                    if self.slow_calls:
                        self.slow_calls -= 1
                    time.sleep(timeout)
                    raise ConnectionError(f"Read timeout on endpoint URL (read timeout={timeout:.2f})")
                if slow:
                    if self.slow_calls:
                        self.slow_calls -= 1
                    time.sleep(self.delay)
            return attr(*args, **kwargs)

        return call


@pytest.mark.parametrize(
    ("case", "slow_calls"),
    [("one slow round trip", 1), ("every call slow", None), ("never answers", None)],
)
def test_a_slow_replica_renews_inside_the_headroom_and_a_silent_one_still_stops_litestream_on_time(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys, case: str, slow_calls: int | None, supervisor_lock
) -> None:
    """90/30 scaled by 1/5 (18/6): a "3 s" call is 0.6 s, the first per-call timeout 0.375 s (heartbeat/16), prompt
    retries every 0.75 s (heartbeat/8), local deadline 12 s after a renewal, replica expiry 6 s later.

    Slow calls: attempt 1 fails at its 0.375 s timeout, attempt 2 (0.75 s later) gets min(0.75, 1.5,
    remaining/6) = 0.75 s per call and its three 0.6 s calls succeed: renewed about 3 s after the beat, 9 s before the
    deadline, whatever the number of slow calls. A replica that never answers is retried until the deadline, and
    Litestream is stopped then, before the replica's expiry."""
    import threading

    from finance_cli.local_runtime import replication
    from finance_cli.user_provisioning import stamp_tenant_marker

    db.initialize_database(local_env.db_path)
    with db.connect(local_env.db_path) as conn:
        stamp_tenant_marker(conn, "1", db_path=local_env.db_path)
        conn.commit()
    replica_dir = _enable_replication(local_env, tmp_path)
    assert cli.main(["replication", "init", "--adopt-local"]) == 0
    store = _SlowReplica(_desk_sync().LocalReplicaStore(replica_dir))
    monkeypatch.setattr(replication, "build_replica_store", lambda cfg, credentials=None: store)
    cfg = dataclasses.replace(replication.load_config(local_env.state), lease_ttl_seconds=18, heartbeat_seconds=6)
    supervisor_lock(local_env.state)  # this process is the supervisor the session records
    session = replication.ReplicationSession.start(
        cfg=cfg,
        state_dir=local_env.state.resolve(),
        data_dir=local_env.data_dir.resolve(),
        tenant_id="1",
        supervisor_pid=os.getpid(),
        code_schema_version=db.SCHEMA_VERSION,
    )
    store.session = session
    worker = supervisor._ReplicationWorker(session, cfg)
    stops: list[datetime] = []
    children = {supervisor.LITESTREAM_CHILD: _ClockedProc("litestream", [], stops)}
    guard = supervisor._LeaseGuard(session, children, threading.Lock())
    first_deadline = session.lease_expires_at
    store.delay, store.slow_calls, store.hang = 0.6, slow_calls, case == "never answers"
    guard.start()
    worker.start()
    try:
        if case == "never answers":
            _wait_for(lambda: stops, 20, "litestream stopped at the local deadline")
            assert first_deadline <= stops[0] < session.replica_lease_expires_at
        else:
            _wait_for(lambda: session.lease_expires_at > first_deadline, 12, "a renewal through the slow calls")
            renewed_by = datetime.now().astimezone()
            assert renewed_by < first_deadline and not stops
            if slow_calls is None:  # and the next beat, slow again, renews too
                second_deadline = session.lease_expires_at
                _wait_for(lambda: session.lease_expires_at > second_deadline, 12, "a second renewal")
                assert datetime.now().astimezone() < second_deadline and not stops
    finally:
        store.hang, store.slow_calls = False, 0
        worker.stop()
        guard.stop()
    log = capsys.readouterr().out
    assert "heartbeat failed: " in log and "(attempt 1, took " in log and "per-call timeout 0.38s" in log
    if case == "never answers":  # retried promptly inside the headroom, each attempt's timeout growing
        assert "(attempt 3, " in log and "per-call timeout 0.75s" in log
    if case == "every call slow":  # after the first slow renewal the next beat starts wide enough: no failure
        assert log.count("heartbeat failed: ") == 1


@pytest.mark.parametrize(
    ("failures", "remaining", "expected"),
    [
        (0, 60.0, 1.875),  # every first attempt: heartbeat/16
        (1, 24.4, 3.75),  # the prompt retry after one slow round trip: room for a 3 s call
        (2, 16.9, 16.9 / 6),  # capped so its three calls end before the local deadline
        (2, 3.0, 1.875),  # never below the first value
        (6, None, 7.5),  # past the deadline: at most heartbeat/4
    ],
)
def test_heartbeat_call_timeout_at_the_defaults(failures: int, remaining: float | None, expected: float) -> None:
    from finance_cli.local_runtime import replication

    cfg = replication.ReplicationConfig(enabled=True, storage_id="1", bucket="b")  # 90 / 30
    assert replication.heartbeat_call_timeout(cfg, failures=failures, remaining=remaining) == pytest.approx(expected)


@pytest.mark.parametrize(("attempt_seconds", "level"), [(0.3, 0), (2.9, 1), (9.0, 2), (60.0, 2)])
def test_a_slow_successful_heartbeat_starts_the_next_one_wide_enough(attempt_seconds: float, level: int) -> None:
    from finance_cli.local_runtime import replication

    cfg = replication.ReplicationConfig(enabled=True, storage_id="1", bucket="b")  # 90 / 30: first timeout 1.875 s
    assert replication.heartbeat_timeout_level(cfg, attempt_seconds) == level  # 9 s = three 3 s calls -> 7.5 s


def test_web_and_gateway_do_not_outlive_a_killed_supervisor(tmp_path: Path) -> None:
    pidfile = tmp_path / "web.pid"
    child = f"import os, time; open({str(pidfile)!r}, 'w').write(str(os.getpid())); time.sleep(60)"
    # A stand-in supervisor process spawns its web child through the real _spawn_child, then is SIGKILLed.
    script = (
        "import os, sys, time\n"
        "from pathlib import Path\n"
        "from finance_cli.local_runtime import supervisor\n"
        f"supervisor._child_command = lambda name, port: ([sys.executable, '-c', {child!r}], Path('.'))\n"
        f"supervisor._spawn_child('web', dict(os.environ), Path({str(tmp_path)!r}), 0)\n"
        "time.sleep(60)\n"
    )
    parent = subprocess.Popen([sys.executable, "-c", script], cwd=str(config_module.PROJECT_ROOT))

    def web_pid() -> int | None:
        text = pidfile.read_text(encoding="utf-8").strip() if pidfile.exists() else ""
        return int(text) if text else None

    def alive(pid: int) -> bool:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        return True

    try:
        _wait_for(lambda: web_pid() is not None, 15, "web child started")
        pid = web_pid()
        assert alive(pid)
        parent.send_signal(signal.SIGKILL)
        parent.wait(timeout=5)
        _wait_for(lambda: not alive(pid), 8, "web child gone after its supervisor was killed")
        assert "parent_guard: parent" in (tmp_path / "web.log").read_text(encoding="utf-8")
    finally:
        parent.kill()
        parent.wait()
        pid = web_pid()
        if pid and alive(pid):
            os.kill(pid, signal.SIGKILL)


# ---------------------------------------------------------------------------
# Start while the replica is unreachable; restore into an empty data dir; Litestream gone before the replica expiry
# ---------------------------------------------------------------------------


def test_start_while_the_replica_is_unreachable_serves_reads_then_claims_when_it_answers(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals, capsys: pytest.CaptureFixture[str]
) -> None:
    from finance_cli import durability

    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=4, beat=1)
    rig.store.down = True  # no network at boot
    observed: dict = {}

    def script(rig: _LeaseRig) -> None:
        _wait_for(lambda: rig.state().get("status") == "degraded", 10, "degraded start")
        observed["state"] = rig.state()
        observed["events"] = list(rig.events)
        observed["locked"] = durability.local_writes_locked(local_env.db_path)
        refusal = durability.writer_refusal(local_env.db_path)
        observed["refusal"] = (refusal.code, refusal.message)
        observed["status"] = rig.status_lines()
        observed["writer_during"] = rig.writer()
        rig.store.down = False
        _wait_for(lambda: rig.state().get("status") == "healthy", 20, "claimed and healthy")
        observed["writer_after"] = rig.writer()
        observed["locked_after"] = durability.local_writes_locked(local_env.db_path)

    assert rig.run(script) == 0

    state = observed["state"]
    assert state["degraded_reason"].startswith("the replica could not be reached at start")
    assert "becomes the writer once the replica answers" in state["degraded_reason"]
    assert observed["events"] == ["spawn:gateway", "spawn:web"]  # serving, no Litestream without the lease
    assert observed["locked"] is True
    assert observed["refusal"][0] == "replica_unreachable"
    assert "cannot reach the replica, so it does not hold the writer lease" in observed["refusal"][1]
    assert observed["status"][0] == "status: degraded"
    assert observed["writer_during"] is None  # nothing claimed (or written) before the replica answered
    after = observed["writer_after"]
    assert after["holder_id"].startswith("local:") and not after.get("released_at")
    assert observed["locked_after"] is False
    # The claim ran with web and gateway stopped, restored the newer replica first, then served as the writer.
    out = capsys.readouterr().out
    assert "replica answers: claiming the writer lease" in out and "restored_revision=1" in out
    assert rig.events.count("spawn:web") == 2 and rig.events.count("spawn:litestream") == 1
    assert rig.events.index("terminate:web") < rig.events.index("spawn:litestream")


def test_start_into_an_empty_data_dir_restores_the_replica(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=4, beat=1)
    local_env.db_path.unlink()  # a new machine: replication enabled, nothing on disk yet
    preflight = lr_env.run_preflight(local_env.state)
    assert (preflight.tenant_id, preflight.txn_active) == ("1", 0)  # the tenant `replication enable` recorded

    def script(rig: _LeaseRig) -> None:
        _wait_for(lambda: rig.state().get("status") == "healthy", 10, "restored and healthy")

    assert rig.run(script) == 0
    assert _rows(local_env.db_path) == ["inactive", "t0", "t1"]  # the replica's ledger


def test_start_into_an_empty_data_dir_with_the_replica_unreachable_is_refused(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=4, beat=1)
    local_env.db_path.unlink()
    rig.store.down = True
    assert cli.main(["supervise"]) == 0
    payload = json.loads((local_env.state / "last-error.json").read_text(encoding="utf-8"))
    assert payload["code"] == "replica_unreachable"  # nothing on disk to serve until a restore
    assert rig.events == []


def test_litestream_is_gone_before_the_replica_lease_expires_even_when_it_ignores_sigterm(tmp_path: Path) -> None:
    from datetime import timezone as tz

    pidfile = tmp_path / "litestream.pid"
    # Stand-in for Litestream retrying its shutdown sync against an unreachable replica: it ignores SIGTERM.
    child = f"import os, signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); open({str(pidfile)!r}, 'w').write(str(os.getpid())); time.sleep(60)"
    proc = subprocess.Popen(
        [sys.executable, "-m", "finance_cli.local_runtime.parent_guard", "--parent-pid", str(os.getpid()), "--",
         sys.executable, "-c", child],
        cwd=str(config_module.PROJECT_ROOT),
    )
    _wait_for(lambda: pidfile.exists() and pidfile.read_text().strip(), 10, "child started")
    child_pid = int(pidfile.read_text())
    deadline = datetime.now(tz.utc) + timedelta(seconds=2.5)
    supervisor._stop_before(proc, deadline)
    assert datetime.now(tz.utc) < deadline
    with pytest.raises(ProcessLookupError):
        os.kill(child_pid, 0)


class _ClockedProc(_FakeProc):
    """``_FakeProc`` that records when it was first told to stop."""

    def __init__(self, name: str, events: list[str], stops: list[datetime]) -> None:
        super().__init__(name, events)
        self.stops = stops

    def terminate(self) -> None:
        if self.returncode is None:
            self.stops.append(datetime.now().astimezone())
        super().terminate()


_HOLDER_SCRIPT = """
import sys, time
from pathlib import Path

db_path, kind, ready, go = Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3]), Path(sys.argv[4])
if kind == "botstore_process":  # the web child's chat store
    from finance_cli.telegram_bot.store import BotStore

    store = BotStore(db_path)
    store.startup()
    conn = store._conn
    conn.execute(
        "CREATE TABLE IF NOT EXISTS bot_chat_messages (id INTEGER PRIMARY KEY, role TEXT, content TEXT, "
        "request_id TEXT, bot_session_id TEXT, display_json TEXT)"
    )
else:  # a CLI command or the MCP server
    from finance_cli import db

    conn = db.connect(db_path)
conn.execute("BEGIN IMMEDIATE")
conn.execute("INSERT INTO transactions (id, is_active) VALUES ('a-dirty', 1)")
ready.write_text("ready")
while not go.exists():
    time.sleep(0.02)
if kind == "botstore_process":
    store.save_user_message("a turn", "r1")  # its `with conn:` commits the open transaction too
    print(f"refused: {store.write_refusal.code}" if store.write_refusal is not None else "committed", flush=True)
else:
    try:
        conn.commit()
    except Exception as exc:
        print(f"refused: {exc}", flush=True)
    else:
        print("committed", flush=True)
"""


def _hold_dirty_transaction(kind: str, db_path: Path, tmp_path: Path):
    """Open writer A's transaction (BEGIN IMMEDIATE + INSERT 'a-dirty', uncommitted); returns ``commit()`` -> outcome."""
    if kind in {"db_connect", "raw_sqlite3"}:
        conn = db.connect(db_path) if kind == "db_connect" else sqlite3.connect(db_path, timeout=0.2)
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("INSERT INTO transactions (id, is_active) VALUES ('a-dirty', 1)")

        def commit() -> str:
            try:
                conn.commit()
                return "committed"
            except sqlite3.OperationalError as exc:
                return f"refused: {exc}"
            finally:
                conn.close()

        return commit
    ready, go = tmp_path / f"{kind}.ready", tmp_path / f"{kind}.go"
    proc = subprocess.Popen(
        [sys.executable, "-c", _HOLDER_SCRIPT, str(db_path), kind, str(ready), str(go)],
        cwd=str(config_module.PROJECT_ROOT),
        env={**os.environ, "FINANCE_CLI_DISABLE_DOTENV": "1"},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    _wait_for(lambda: ready.exists() or proc.poll() is not None, 30, f"{kind} holding its transaction")
    assert ready.exists(), proc.communicate()[1]

    def commit() -> str:
        go.write_text("go")
        out, err = proc.communicate(timeout=60)
        return out.strip().splitlines()[-1] if out.strip() else f"crashed: {err[-2000:]}"

    return commit


@pytest.mark.parametrize("outage", ["failing", "stalled"])
@pytest.mark.parametrize("holder", ["db_connect", "cli_process", "botstore_process", "raw_sqlite3"])
def test_a_transaction_held_through_the_replica_lease_expiry_cannot_commit_after_another_writer_claims(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals, outage: str, holder: str
) -> None:
    """Writer A holds a dirty transaction through the replica-side expiry, writer B claims, then A commits.

    ``stalled``: every replica call hangs from before the local deadline (the heartbeat thread is stuck in one), so the
    deadline has to be enforced without it.
    """
    from finance_cli import durability

    ds = _desk_sync()
    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=8, beat=2)  # local deadline 3 s before the replica's expiry
    observed: dict = {}

    def script(rig: _LeaseRig) -> None:
        _wait_for(lambda: rig.state().get("status") == "healthy", 10, "healthy")
        time.sleep(2.5)  # past a renewal
        commit = _hold_dirty_transaction(holder, local_env.db_path, tmp_path)
        try:
            if outage == "failing":
                rig.store.down = True
            else:
                rig.store.flowing.clear()
            _wait_for(lambda: rig.state().get("status") == "degraded", 12, "degraded at the local deadline")
            observed["degraded_at"] = datetime.now().astimezone()
            observed["reason"] = rig.state()["degraded_reason"]
            observed["refusal"] = durability.writer_refusal(local_env.db_path).code
            expiry = datetime.fromisoformat(rig.writer()["lease_expires_at"])
            observed["expiry"] = expiry
            _wait_for(lambda: datetime.now().astimezone() > expiry + timedelta(seconds=0.1), 10, "replica expiry")
            observed["litestream_stops"] = list(rig.litestream_stops)
            ds.claim_writer(replica_store=rig.inner, storage_id="1", kind="hosted", holder_id="hosted:B")
            observed["outcome"] = commit()
        finally:
            rig.store.flowing.set()
            if "outcome" not in observed:
                commit()  # a failed wait above must not leave the holder process behind

    rig.run(script)

    assert observed["degraded_at"] < observed["expiry"]
    # A hanging replica records no failure; it is still the outage, said as such.
    assert observed["refusal"] == "replica_unreachable"
    assert observed["reason"].startswith("writer lease expired: the replica could not be reached to renew it (")
    assert "(None)" not in observed["reason"]
    if outage == "stalled":
        assert "the replica has not answered the heartbeat in time" in observed["reason"]
    if holder == "botstore_process":
        assert observed["outcome"] == "refused: replica_unreachable"
    assert observed["litestream_stops"] and observed["litestream_stops"][0] < observed["expiry"]
    if holder == "raw_sqlite3":
        # A raw sqlite3 handle (not db.connect) commits whenever it chooses; SQLite lets no other process veto it.
        # Litestream was gone before the expiry, so it never reaches the replica B now writes; B claimed, so this
        # machine stops, and its next claim restores B's replica if B published (archiving the workspace).
        assert observed["outcome"] == "committed"
        assert "a-dirty" in _rows(local_env.db_path)
    else:
        assert observed["outcome"].startswith("refused"), observed["outcome"]
        assert "a-dirty" not in _rows(local_env.db_path)
    manifest, _etag = ds.read_replica_manifest(rig.inner, "1")
    restored = tmp_path / "replica-view"
    restored.mkdir()
    ds.restore_from_replica(user_dir=restored, storage_id="1", generation=manifest["generation"], replica_store=rig.inner)
    assert "a-dirty" not in _rows(restored / "finance.db")


_ENDINGS = (
    "sql_commit",  # BEGIN IMMEDIATE ... execute("COMMIT")
    "sql_end",  # ... execute("END")
    "savepoint_release",  # outermost SAVEPOINT ... RELEASE (ledger_guard, ingest, plaid/schwab syncs)
    "nested_savepoints",  # SAVEPOINT outer, SAVEPOINT inner, RELEASE inner (before), RELEASE outer (after)
    "cursor_executemany_release",  # conn.cursor(): SAVEPOINT, executemany INSERT, RELEASE SAVEPOINT
    "cursor_commit",  # conn.cursor(): BEGIN, INSERT, COMMIT
    "isolation_level_none",  # setting isolation_level = None commits an open transaction (CPython 3.11)
    "autocommit_insert",  # isolation_level None: a single INSERT is its own commit
    "autocommit_ddl",  # legacy mode: DDL outside a transaction is its own commit
)


def _hold_then_end(style: str, db_path: Path):
    """Writer A on a ``db.connect`` connection opened before the deadline; returns ``finish()`` -> (outcome, usable)."""
    conn = db.connect(db_path, busy_timeout=500)
    row = "INSERT INTO transactions (id, is_active) VALUES (?, 1)"
    cur = conn.cursor()
    if style in {"sql_commit", "sql_end", "isolation_level_none"}:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(row, ("a-dirty",))
    elif style == "savepoint_release":
        conn.execute("SAVEPOINT a_sp")
        conn.execute(row, ("a-dirty",))
    elif style == "nested_savepoints":
        conn.execute("SAVEPOINT outer_sp")
        conn.execute(row, ("a-dirty",))
        conn.execute("SAVEPOINT inner_sp")
        conn.execute(row, ("a-dirty-2",))
        conn.execute("RELEASE inner_sp")
    elif style == "cursor_executemany_release":
        cur.execute("SAVEPOINT a_sp")
        cur.executemany(row, [("a-dirty",), ("a-dirty-2",)])
    elif style == "cursor_commit":
        cur.execute("BEGIN")
        cur.execute(row, ("a-dirty",))
    elif style == "autocommit_insert":
        conn.isolation_level = None

    def finish() -> tuple[str, bool]:
        try:
            if style == "sql_commit":
                conn.execute("COMMIT")
            elif style == "sql_end":
                conn.execute("END")
            elif style == "savepoint_release":
                conn.execute("RELEASE a_sp")
            elif style == "nested_savepoints":
                conn.execute("RELEASE outer_sp")
            elif style == "cursor_executemany_release":
                cur.execute("RELEASE SAVEPOINT a_sp")
            elif style == "cursor_commit":
                cur.execute("COMMIT")
            elif style == "isolation_level_none":
                conn.isolation_level = None
            elif style == "autocommit_insert":
                conn.execute(row, ("a-dirty",))
            elif style == "autocommit_ddl":
                conn.execute("CREATE TABLE a_dirty_tbl (id TEXT)")
            outcome = "committed"
        except sqlite3.Error as exc:
            outcome = f"refused: {exc}"
        try:  # a refused ending leaves the connection rolled back and usable for reads
            usable = not conn.in_transaction and conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0] > 0
        except sqlite3.Error:
            usable = False
        conn.close()
        return outcome, usable

    return finish


def _late_writes(db_path: Path) -> list[str]:
    conn = sqlite3.connect(db_path)
    try:
        rows = [r[0] for r in conn.execute("SELECT id FROM transactions WHERE id LIKE 'a-dirty%'")]
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE name = 'a_dirty_tbl'")]
        return sorted(rows + tables)
    finally:
        conn.close()


def _run_through_expiry_then_b_claims(rig: _LeaseRig, start_holder, observed: dict) -> None:
    """Healthy, hold, replica outage, wait past the replica-side expiry, writer B claims, then ``finish()``."""
    ds = _desk_sync()
    _wait_for(lambda: rig.state().get("status") == "healthy", 10, "healthy")
    time.sleep(2.5)  # past a renewal
    finish = start_holder()
    try:
        rig.store.down = True
        _wait_for(lambda: rig.state().get("status") == "degraded", 12, "degraded at the local deadline")
        expiry = datetime.fromisoformat(rig.writer()["lease_expires_at"])
        _wait_for(lambda: datetime.now().astimezone() > expiry + timedelta(seconds=0.1), 10, "replica expiry")
        ds.claim_writer(replica_store=rig.inner, storage_id="1", kind="hosted", holder_id="hosted:B")
        observed["outcome"] = finish()
    finally:
        if "outcome" not in observed:
            observed["outcome"] = finish()


@pytest.mark.parametrize("style", _ENDINGS)
def test_no_way_of_ending_a_transaction_commits_after_the_replica_lease_expiry(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals, style: str
) -> None:
    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=8, beat=2)
    observed: dict = {}
    rig.run(lambda rig: _run_through_expiry_then_b_claims(rig, lambda: _hold_then_end(style, local_env.db_path), observed))

    outcome, usable = observed["outcome"]
    assert outcome.startswith("refused"), outcome
    assert "readonly database" in outcome
    assert usable
    assert _late_writes(local_env.db_path) == []


@pytest.mark.parametrize("writer", ["ledger_guard_commit_plan", "ingest_csv_commit"])
def test_real_write_paths_held_across_the_replica_lease_expiry_do_not_commit(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals, writer: str
) -> None:
    """The product's largest writers, paused just before they end their transaction until after writer B claimed:
    ``ledger_guard.commit_plan`` (outermost SAVEPOINT ... RELEASE) and ``ingest csv --commit`` (500 rows)."""
    import threading
    from types import SimpleNamespace

    from finance_cli import ledger_guard
    from finance_cli.commands import ingest as ingest_cmd

    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=8, beat=2, full_schema=True)
    paused, go = threading.Event(), threading.Event()
    result: dict = {}

    def start_holder():
        conn = db.connect(local_env.db_path, check_same_thread=False)  # opened now, before the deadline; used by the worker
        if writer == "ledger_guard_commit_plan":
            real_insert_batch = ledger_guard._insert_batch

            def held_insert_batch(*args, **kwargs):
                paused.set()
                go.wait(60)
                return real_insert_batch(*args, **kwargs)

            monkeypatch.setattr(ledger_guard, "_insert_batch", held_insert_batch)
            monkeypatch.setattr(ledger_guard, "resolve_backup", lambda _conn, _minutes=0: str(tmp_path / "no-backup"))
            plan = ledger_guard.LedgerPlan(
                op="test.held", selector={}, reason="held across the deadline",
                rows=[ledger_guard.LedgerRowChange("settings", "a-dirty", None, {"key": "a-dirty", "value": "v"})],
            )
            work = lambda: ledger_guard.commit_plan(conn, plan)  # noqa: E731
        else:
            csv_path = tmp_path / "apple.csv"
            lines = ["Transaction Date,Clearing Date,Description,Merchant,Category,Type,Amount (USD),Purchased By"]
            lines += [f"02/{1 + i % 27:02d}/2026,02/{1 + i % 27:02d}/2026,SHOP {i},SHOP {i},Shopping,Purchase,{1 + i}.25,A" for i in range(500)]
            csv_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            real_commit = type(conn).commit

            def held_commit():
                paused.set()
                go.wait(60)
                return real_commit(conn)

            conn.commit = held_commit
            args = SimpleNamespace(file=str(csv_path), institution="apple_card", commit=True)
            work = lambda: ingest_cmd.handle_ingest_csv(args, conn)  # noqa: E731

        def run() -> None:
            try:
                work()
                result["outcome"] = "committed"
            except sqlite3.Error as exc:
                result["outcome"] = f"refused: {exc}"
            except Exception as exc:  # surfaced below instead of a silent dead thread
                result["outcome"] = f"error: {type(exc).__name__}: {exc}"
            finally:
                conn.close()

        thread = threading.Thread(target=run)
        thread.start()
        _wait_for(lambda: paused.is_set() or not thread.is_alive(), 30, f"{writer} paused before ending its transaction")
        assert paused.is_set(), result

        def finish():
            go.set()
            thread.join(60)
            return result.get("outcome")

        return finish

    observed: dict = {}
    rig.run(lambda rig: _run_through_expiry_then_b_claims(rig, start_holder, observed))

    assert observed["outcome"] and observed["outcome"].startswith("refused"), observed["outcome"]
    check = sqlite3.connect(local_env.db_path)
    try:
        settings = check.execute("SELECT COUNT(*) FROM settings WHERE key = 'a-dirty'").fetchone()[0]
        shops = check.execute("SELECT COUNT(*) FROM transactions WHERE description LIKE 'SHOP %'").fetchone()[0]
    finally:
        check.close()
    assert (settings, shops) == (0, 0)


def _archived_rows(data_dir: Path, label: str) -> list[str]:
    rows: list[str] = []
    for archived in sorted((data_dir / "archive").glob(f"{label}-*/finance.db")):
        rows += _rows(archived)
    return rows


def _commit_in_lease(db_path: Path, row_id: str) -> None:
    conn = db.connect(db_path)
    try:
        conn.execute("INSERT INTO transactions (id, is_active) VALUES (?, 1)", (row_id,))
        conn.commit()
    finally:
        conn.close()


def _raw_late_commit(rig: _LeaseRig, db_path: Path, *, claim_as_b: bool) -> dict:
    """With the replica unreachable, a commit under the lease ('in-lease', not yet replicated); then a raw sqlite3
    handle holds a write through the replica-side expiry and commits after it (the SQLite-level residual);
    optionally writer B claims first and publishes nothing."""
    ds = _desk_sync()
    observed: dict = {}
    _wait_for(lambda: rig.state().get("status") == "healthy", 10, "healthy")
    time.sleep(2.5)
    rig.store.down = True
    _commit_in_lease(db_path, "in-lease")
    raw = sqlite3.connect(db_path, timeout=0.2)
    raw.execute("BEGIN IMMEDIATE")
    raw.execute("INSERT INTO transactions (id, is_active) VALUES ('raw-late', 1)")
    _wait_for(lambda: rig.state().get("status") == "degraded", 12, "degraded at the local deadline")
    expiry = datetime.fromisoformat(rig.writer()["lease_expires_at"])
    _wait_for(lambda: datetime.now().astimezone() > expiry + timedelta(seconds=0.1), 10, "replica expiry")
    if claim_as_b:
        observed["b"] = ds.claim_writer(replica_store=rig.inner, storage_id="1", kind="hosted", holder_id="hosted:B")
    raw.commit()
    raw.close()
    observed["committed_locally"] = "raw-late" in _rows(db_path)
    rig.store.down = False
    return observed


def _replica_rows(ds, rig: _LeaseRig, tmp_path: Path) -> list[str]:
    manifest, _etag = ds.read_replica_manifest(rig.inner, "1")
    view = tmp_path / "replica-view"
    view.mkdir()
    ds.restore_from_replica(user_dir=view, storage_id="1", generation=manifest["generation"], replica_store=rig.inner)
    return _rows(view / "finance.db")


def test_commits_made_before_the_deadline_during_an_outage_are_published_after_renewal_and_nothing_is_archived(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    ds = _desk_sync()
    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=8, beat=2)
    observed: dict = {}

    def script(rig: _LeaseRig) -> None:
        _wait_for(lambda: rig.state().get("status") == "healthy", 10, "healthy")
        observed["before"] = (rig.writer()["holder_id"], rig.writer()["generation"])
        observed["archives_at_start"] = _archives(local_env.data_dir)  # the rig's first claim restores its seed
        rig.store.down = True
        _commit_in_lease(local_env.db_path, "in-lease")  # under the lease, not replicated: the replica is down
        _wait_for(lambda: rig.state().get("status") == "degraded", 12, "degraded at the local deadline")
        rig.store.down = False
        _wait_for(lambda: rig.state().get("status") == "healthy", 30, "healthy after the renewal")
        observed["after"] = (rig.writer()["holder_id"], rig.writer()["generation"])
        observed["rows_after"] = _rows(local_env.db_path)

    rig.run(script)

    assert observed["after"] == observed["before"]  # renewed: same holder, same generation, no reclaim
    assert "in-lease" in observed["rows_after"]
    assert _archives(local_env.data_dir) == observed["archives_at_start"]
    assert "in-lease" in _replica_rows(ds, rig, tmp_path)


@pytest.mark.parametrize(
    "case",
    [
        "executemany over a stalling generator (autocommit)",
        "INSERT ... SELECT through a blocking function (autocommit)",
        "executemany over a stalling generator (savepoint, RELEASE)",
        "INSERT ... SELECT through a blocking function (savepoint, RELEASE)",
    ],
)
def test_a_write_running_through_the_replica_lease_expiry_does_not_commit(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals, case: str
) -> None:
    """Admitted under the lease, still running (a generator stalls after its first item; a SQL function blocks on an
    event per row) until after the replica-side expiry and writer B's claim, then let finish."""
    import threading

    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=8, beat=2)
    released, running = threading.Event(), threading.Event()
    result: dict = {}

    def start_holder():
        conn = db.connect(local_env.db_path, check_same_thread=False)
        savepoint = "savepoint" in case
        if not savepoint:
            conn.isolation_level = None  # every statement (every executemany item) is its own commit

        def held_value(value: str) -> str:
            running.set()
            released.wait(60)
            return value

        def stalling_items():
            yield ("a-dirty-0",)
            running.set()
            released.wait(60)
            for index in range(1, 50):
                yield (f"a-dirty-{index}",)

        conn.create_function("held_value", 1, held_value)

        def run() -> None:
            try:
                if savepoint:
                    conn.execute("SAVEPOINT s")
                if "executemany" in case:
                    conn.executemany("INSERT INTO transactions (id, is_active) VALUES (?, 1)", stalling_items())
                else:
                    conn.execute(
                        "INSERT INTO transactions (id, is_active) SELECT held_value('a-dirty-' || id), 1 "
                        "FROM transactions WHERE id = 't0'"
                    )
                if savepoint:
                    conn.execute("RELEASE s")
                result["outcome"] = "committed"
            except sqlite3.Error as exc:
                result["outcome"] = f"refused: {exc}"
            finally:
                conn.close()

        thread = threading.Thread(target=run)
        thread.start()
        _wait_for(running.is_set, 10, "the write running")

        def finish():
            released.set()
            thread.join(60)
            return result.get("outcome")

        return finish

    observed: dict = {}
    rig.run(lambda rig: _run_through_expiry_then_b_claims(rig, start_holder, observed))

    assert observed["outcome"] and observed["outcome"].startswith("refused"), observed["outcome"]
    assert "readonly database" in observed["outcome"]
    assert [row for row in _late_writes(local_env.db_path) if row != "a-dirty-0"] == []


def _archives(data_dir: Path) -> list[str]:
    return sorted(path.name for path in (data_dir / "archive").glob("*"))


def test_a_raw_commit_after_the_expiry_that_nobody_claimed_through_is_kept_and_published_after_the_renewal(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    """The renewal proves nobody claimed: this machine was the only writer through the gap, so a commit made then by a
    handle outside db.connect() is published like any other; nothing is archived."""
    ds = _desk_sync()
    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=8, beat=2)
    observed: dict = {}

    def script(rig: _LeaseRig) -> None:
        _wait_for(lambda: rig.state().get("status") == "healthy", 10, "healthy")
        observed["archives_at_start"] = _archives(local_env.data_dir)
        observed.update(_raw_late_commit(rig, local_env.db_path, claim_as_b=False))
        _wait_for(lambda: rig.state().get("status") == "healthy", 30, "healthy after the renewal")
        observed["writer_after"] = (rig.writer()["holder_id"], rig.writer()["generation"])
        observed["rows_after"] = _rows(local_env.db_path)
        observed["wrote"] = _a_write_succeeds_when_healthy(rig, local_env.db_path, "after-renewal")

    rig.run(script)

    assert observed["committed_locally"] is True
    assert {"raw-late", "in-lease"} <= set(observed["rows_after"])
    assert observed["writer_after"][0].startswith("local:")  # renewed, not re-claimed by anyone
    assert observed["wrote"] is True
    assert _archives(local_env.data_dir) == observed["archives_at_start"]
    assert {"raw-late", "in-lease", "after-renewal"} <= set(_replica_rows(ds, rig, tmp_path))


def test_a_raw_commit_after_the_expiry_is_kept_when_the_writer_that_claimed_meanwhile_published_nothing(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    """Writer B claimed during the gap (this machine's heartbeat then stops it) and handed back without publishing: the
    replica is not newer than this machine, so the next claim keeps the local ledger and publishes it."""
    ds = _desk_sync()
    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=8, beat=2)
    observed: dict = {}

    def script(rig: _LeaseRig) -> None:
        _wait_for(lambda: rig.state().get("status") == "healthy", 10, "healthy")
        observed["archives_at_start"] = _archives(local_env.data_dir)
        observed.update(_raw_late_commit(rig, local_env.db_path, claim_as_b=True))
        _wait_for(lambda: rig.state().get("status") == "stopped", 30, "the hard stop")

    rig.run(script)
    assert observed["committed_locally"] is True
    assert json.loads((local_env.state / "last-error.json").read_text())["code"] == "lease_lost"

    b = observed["b"]
    ds.release_writer(replica_store=rig.inner, storage_id="1", holder_id="hosted:B", generation=int(b["generation"]))
    rig.events.clear()
    rig.run(lambda rig: _wait_for(lambda: rig.state().get("status") == "healthy", 15, "healthy after the claim"))

    assert {"raw-late", "in-lease"} <= set(_rows(local_env.db_path))
    assert _archives(local_env.data_dir) == observed["archives_at_start"]
    assert rig.state().get("workspace_archive") is None
    assert {"raw-late", "in-lease"} <= set(_replica_rows(ds, rig, tmp_path))


# ---- Failures inside the supervisor's threads are recorded states, never a dead thread ----


def _a_write_succeeds_when_healthy(rig: _LeaseRig, db_path: Path, row_id: str) -> bool:
    """The invariant: whenever status says healthy and the lease is held, a write through db.connect() succeeds
    within its busy timeout. False when the state does not claim that (nothing to check)."""
    from finance_cli import durability

    if rig.state().get("status") != "healthy" or durability.local_writes_locked(db_path):
        return False
    conn = db.connect(db_path)
    try:
        conn.execute("INSERT INTO transactions (id, is_active) VALUES (?, 1)", (row_id,))
        conn.commit()
    finally:
        conn.close()
    return True


def _fail_while(monkeypatch: pytest.MonkeyPatch, owner, name: str, flag: dict, exc_factory) -> None:
    real = getattr(owner, name)

    def failing(*args, **kwargs):
        if flag.get("on"):
            raise exc_factory()
        return real(*args, **kwargs)

    monkeypatch.setattr(owner, name, failing)


def test_a_failing_tier1_sync_is_shown_in_status_and_clears_by_itself(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    from finance_cli.local_runtime import replication

    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=8, beat=2)
    flag = {"on": False}
    _fail_while(monkeypatch, replication.ReplicationSession, "tier1_tick", flag, lambda: RuntimeError("sidecar boom"))
    observed: dict = {}

    def script(rig: _LeaseRig) -> None:
        _wait_for(lambda: rig.state().get("status") == "healthy", 10, "healthy")
        flag["on"] = True
        _wait_for(lambda: "tier-1 sidecar sync" in (rig.state().get("degraded_reason") or ""), 10, "the fault")
        observed["during"] = rig.state()["degraded_reason"]
        flag["on"] = False
        _wait_for(lambda: rig.state().get("status") == "healthy", 10, "healthy again")
        observed["wrote"] = _a_write_succeeds_when_healthy(rig, local_env.db_path, "after-tier1")

    rig.run(script)

    assert "RuntimeError: sidecar boom" in observed["during"]
    assert observed["wrote"] is True


class _ThreadStub:
    """Session stand-in for one supervisor thread at a time; ``boom`` names the call that raises once.

    ``changed`` is notified on every call, so the test waits on what the thread did, not on a clock."""

    def __init__(self, boom: str, changed: threading.Condition) -> None:
        self.boom = boom
        self.changed = changed
        self.calls: dict[str, int] = {}
        self.state_dir = None
        self.replica_lease_expires_at = None

    def _call(self, name: str):
        with self.changed:
            self.calls[name] = self.calls.get(name, 0) + 1
            first = self.calls[name] == 1
            self.changed.notify_all()
        if name == self.boom and first:
            raise RuntimeError(f"{name} exploded")

    def lease_live(self) -> bool:
        self._call("lease_live")
        return True

    def heartbeat_call_timeout(self, level: int) -> float:
        self._call("heartbeat_call_timeout")
        return 0.1

    def heartbeat_timeout_level(self, took: float) -> int:
        return 0

    def maybe_refresh_credentials(self, call_timeout=None) -> bool:
        return False

    def heartbeat(self, call_timeout=None):
        self._call("heartbeat")
        return None

    def tier1_tick(self):
        self._call("tier1_tick")


class _RecordingFaults(supervisor._Faults):
    """``_Faults`` that keeps every record and clear in order and notifies ``changed`` on each. A fault the next
    clean iteration clears lasts one tick; polling ``reasons()`` can miss it, the history cannot."""

    def __init__(self, changed: threading.Condition) -> None:
        super().__init__()
        self.changed = changed
        self.history: list[tuple[str, str, str]] = []

    def record(self, where: str, failure: BaseException | str) -> None:
        super().record(where, failure)
        text = failure if isinstance(failure, str) else f"{type(failure).__name__}: {failure}"
        with self.changed:
            self.history.append(("record", where, text))
            self.changed.notify_all()

    def clear(self, where: str) -> None:
        super().clear(where)
        with self.changed:
            self.history.append(("clear", where, ""))
            self.changed.notify_all()


@pytest.mark.parametrize(
    ("thread", "boom"),
    [("heartbeat", "heartbeat_call_timeout"), ("tier-1 sidecar sync", "tier1_tick"), ("lease guard", "lease_live")],
)
def test_an_exception_inside_a_supervisor_thread_is_recorded_and_the_thread_keeps_running(
    tmp_path: Path, thread: str, boom: str
) -> None:
    changed = threading.Condition()
    session = _ThreadStub(boom, changed)
    faults = _RecordingFaults(changed)
    cfg = SimpleNamespace(heartbeat_seconds=0.2, tier1_interval_seconds=0.05)
    if thread == "lease guard":
        runner = supervisor._LeaseGuard(session, {}, threading.Lock(), faults)
        threads = [runner._thread]
    else:
        runner = supervisor._ReplicationWorker(session, cfg, faults)
        threads = list(runner._threads)

    def until(predicate, what: str) -> None:
        # Woken by each call and each fault change; the bound only stops a hung thread from hanging the run.
        with changed:
            assert changed.wait_for(predicate, timeout=120), f"{thread}: never {what}"

    def recorded_then_cleared() -> bool:
        events = [(kind, text) for kind, where, text in faults.history if where == thread]
        first = next((index for index, (kind, _) in enumerate(events) if kind == "record"), None)
        return first is not None and ("clear", "") in events[first + 1 :]

    runner.start()
    try:
        until(lambda: any(kind == "record" and where == thread for kind, where, _ in faults.history), "recorded the fault")
        assert [text for kind, where, text in faults.history if kind == "record"] == [f"RuntimeError: {boom} exploded"]
        until(lambda: session.calls.get(boom, 0) >= 3, "kept iterating")
        assert all(t.is_alive() for t in threads)
        until(recorded_then_cleared, "cleared the fault after a clean iteration")
        assert faults.reasons() == []
    finally:
        runner.stop()


# ---- Sleep / suspension across the replica-side expiry: the guard driven tick by tick on a test wall clock ----


class _WallClock:
    """The wall clock the guard reads (``supervisor.datetime.now``); time.monotonic is not involved."""

    def __init__(self) -> None:
        from datetime import timezone

        self.now = datetime.now(timezone.utc).replace(microsecond=0)

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


class _SleepSession:
    """The lease as the supervisor's session holds it, on the test clock (lease 20 s, heartbeat 8 s: the local
    deadline is 6 s before the replica's expiry). ``renew`` is a heartbeat that reached the replica."""

    HEADROOM = 6.0

    def __init__(self, clock: _WallClock) -> None:
        self.clock = clock
        self.replica_lease_expires_at = None
        self.lease_expires_at = None

    def renew(self, ttl: float = 20.0) -> None:
        self.replica_lease_expires_at = self.clock.now + timedelta(seconds=ttl)
        self.lease_expires_at = self.replica_lease_expires_at - timedelta(seconds=self.HEADROOM)

    def lease_live(self) -> bool:
        return self.lease_expires_at is not None and self.clock.now < self.lease_expires_at


def _litestream_stopped(children: dict, events: list[str]) -> bool:
    _wait_for(lambda: "terminate:litestream" in events, 2, "Litestream stopped")
    return supervisor.LITESTREAM_CHILD not in children


@pytest.mark.parametrize("first_after_wake", ["guard ticks first", "heartbeat renews first"])
def test_litestream_does_not_run_from_the_deadline_until_a_renewal_after_a_suspension(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, first_after_wake: str
) -> None:
    """The supervisor suspended (a sleeping laptop, SIGSTOP) through both deadlines. Guard first: it stops Litestream
    before any renewal. Heartbeat first: the renewal proved nobody claimed, so Litestream may publish; before it, while
    this process was not running at all, Litestream's own switch had the deadline as passed (parent_guard)."""
    import threading

    from finance_cli.local_runtime import parent_guard

    clock = _WallClock()

    class _TestDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock.now if tz is not None else clock.now.replace(tzinfo=None)

    monkeypatch.setattr(supervisor, "datetime", _TestDatetime)
    monkeypatch.setattr(supervisor.time, "monotonic", lambda: 1000.0)  # a suspension does not advance it
    session = _SleepSession(clock)
    session.renew()
    events: list[str] = []
    children = {supervisor.LITESTREAM_CHILD: _FakeProc("litestream", events)}
    guard = supervisor._LeaseGuard(session, children, threading.Lock())
    lease_file = tmp_path / "replication.json"
    stop_after = session.HEADROOM - 1.0  # ReplicationSession.litestream_command at these settings
    lease_file.write_text(json.dumps({"lease_expires_at": session.lease_expires_at.isoformat()}))
    for _ in range(5):  # running, lease live
        guard._tick()
        clock.advance(0.1)
    assert children and events == []

    clock.advance(3600)  # suspended through the local deadline and the replica-side expiry
    assert parent_guard.lease_deadline_passed(lease_file, stop_after, clock.now)  # the switch's first poll kills it
    if first_after_wake == "guard ticks first":
        guard._tick()
        assert _litestream_stopped(children, events)
        session.renew()
        guard._tick()
        assert guard.litestream_allowed()  # the main loop may start a new one now
    else:
        session.renew()
        guard._tick()
        assert children and events == []  # renewed: nobody claimed, publishing is safe
    guard.stop()


def test_a_commit_before_a_sleep_during_which_another_writer_published_is_archived_and_the_replica_restored(
    local_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_signals
) -> None:
    ds = _desk_sync()
    rig = _LeaseRig(local_env, tmp_path, monkeypatch, ttl=8, beat=2)
    observed: dict = {}

    def script(rig: _LeaseRig) -> None:
        _wait_for(lambda: rig.state().get("status") == "healthy", 10, "healthy")
        rig.store.down = True  # asleep: no renewal reaches the replica from here on
        _commit_in_lease(local_env.db_path, "in-lease-before-sleep")  # under the lease, never replicated
        expiry = datetime.fromisoformat(rig.writer()["lease_expires_at"])
        _wait_for(lambda: datetime.now().astimezone() > expiry + timedelta(seconds=0.2), 15, "replica expiry")
        # Writer B claims the lapsed lease, publishes a newer revision and hands back.
        b = ds.claim_writer(replica_store=rig.inner, storage_id="1", kind="hosted", holder_id="hosted:B")
        manifest, _etag = ds.read_replica_manifest(rig.inner, "1")
        b_dir = tmp_path / "writer-b"
        b_dir.mkdir()
        ds.restore_from_replica(user_dir=b_dir, storage_id="1", generation=manifest["generation"], replica_store=rig.inner)
        conn = sqlite3.connect(b_dir / "finance.db")
        conn.execute("INSERT INTO transactions (id, is_active) VALUES ('b-row', 1)")
        conn.commit()
        conn.close()
        published = ds.flush_verify_restore(
            user_dir=b_dir, storage_id="1", generation=int(b["generation"]), replica_store=rig.inner, snapshot=True
        )
        assert published["durable"] is True, published
        ds.release_writer(replica_store=rig.inner, storage_id="1", holder_id="hosted:B", generation=int(b["generation"]))
        rig.store.down = False  # awake: the heartbeat finds the lease taken
        _wait_for(lambda: rig.state().get("status") == "stopped", 30, "the hard stop")

    rig.run(script)
    observed["stopped"] = json.loads((local_env.state / "last-error.json").read_text())["code"]

    rig.events.clear()

    def restart(rig: _LeaseRig) -> None:
        _wait_for(lambda: rig.state().get("status") == "healthy", 30, "healthy after the claim")
        observed["archive"] = rig.state().get("workspace_archive")
        observed["wrote"] = _a_write_succeeds_when_healthy(rig, local_env.db_path, "after-restart")

    rig.run(restart)

    assert observed["stopped"] == "lease_lost"
    rows = _rows(local_env.db_path)
    assert "b-row" in rows and "in-lease-before-sleep" not in rows
    assert "in-lease-before-sleep" in _archived_rows(local_env.data_dir, "pre-restore")
    assert observed["archive"]["tables"] == {"transactions": 1}
    assert observed["wrote"] is True
