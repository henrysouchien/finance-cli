from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from finance_cli.gateway import server as gateway_server
from finance_cli.gateway.config import GatewaySettings


class _FakeMcpClientManager:
    def __init__(self, **kwargs) -> None:
        self.kwargs = kwargs

    async def startup(self) -> None:
        pass

    async def shutdown(self) -> None:
        pass

    def get_tool_definitions(self) -> list[dict]:
        return []


def _settings(tmp_path: Path, **overrides) -> GatewaySettings:
    template_rules = tmp_path / "rules-template.yaml"
    template_rules.write_text("keyword_rules: []\n", encoding="utf-8")
    kwargs = dict(
        ANTHROPIC_AUTH_TOKEN="sk-ant-oat-shared-token",
        GATEWAY_USER_KEYS=json.dumps(
            [{"key": "gateway-key", "channel": "web", "user_id": 1, "email": "u@example.test", "role": "owner"}]
        ),
        FINANCE_GATEWAY_JWT_SECRET="jwt-secret-for-tests-at-least-32-bytes",
        FINANCE_GATEWAY_DATA_ROOT=tmp_path / "ledger",
        FINANCE_GATEWAY_RULES_TEMPLATE=template_rules,
        FINANCE_GATEWAY_CODE_EXECUTION=False,
        DATABASE_URL="",
    )
    kwargs.update(overrides)
    return GatewaySettings(**kwargs)


@pytest.fixture(autouse=True)
def _isolate_env(monkeypatch: pytest.MonkeyPatch) -> None:
    # setenv-then-delenv so monkeypatch restores "absent" even when create_app mutates os.environ.
    for name in ("FINANCE_GATEWAY_STATE_ROOT", "USER_DATA_DIR", "GATEWAY_APPROVAL_DB_PATH"):
        monkeypatch.setenv(name, "unset")
        monkeypatch.delenv(name)


def test_default_state_root_is_data_root_parent_gateway_state(tmp_path: Path) -> None:
    data_root = tmp_path / "users"
    assert gateway_server._gateway_state_root(data_root) == tmp_path.resolve() / ".gateway_state"
    assert gateway_server._gateway_state_root(data_root, None) == tmp_path.resolve() / ".gateway_state"
    assert gateway_server._gateway_state_root(data_root, "") == tmp_path.resolve() / ".gateway_state"


def test_explicit_state_root_wins(tmp_path: Path) -> None:
    state = tmp_path / "ledger" / "gateway"
    assert gateway_server._gateway_state_root(tmp_path / "ledger", state) == state.resolve()


def test_settings_state_root_unset_blank_and_set(tmp_path: Path) -> None:
    assert _settings(tmp_path).state_root is None
    assert _settings(tmp_path, FINANCE_GATEWAY_STATE_ROOT="  ").state_root is None
    assert _settings(tmp_path, FINANCE_GATEWAY_STATE_ROOT=tmp_path / "s").state_root == str(tmp_path / "s")


def test_effective_pool_environ_honours_state_root_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ledger = tmp_path / "ledger"
    state = ledger / "gateway"
    monkeypatch.setenv("FINANCE_GATEWAY_DATA_ROOT", str(ledger))
    monkeypatch.setenv("FINANCE_GATEWAY_STATE_ROOT", str(state))

    env = gateway_server._effective_pool_environ(data_root=_settings(tmp_path).data_root)

    assert Path(env["USER_DATA_DIR"]) == state.resolve()
    assert not (tmp_path / ".gateway_state").exists()


def test_effective_pool_environ_default_without_state_root(tmp_path: Path) -> None:
    env = gateway_server._effective_pool_environ(data_root=tmp_path / "users")

    assert Path(env["USER_DATA_DIR"]) == tmp_path.resolve() / ".gateway_state"


def test_create_app_roots_state_at_configured_state_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gateway_server, "McpClientManager", _FakeMcpClientManager)
    ledger = tmp_path / "ledger"
    state = ledger / "gateway"

    gateway_server.create_app(_settings(tmp_path, FINANCE_GATEWAY_STATE_ROOT=str(state)))

    assert Path(os.environ["USER_DATA_DIR"]) == state.resolve()
    assert Path(os.environ["GATEWAY_APPROVAL_DB_PATH"]) == state.resolve() / "gateway" / "approvals.sqlite3"
    assert (state / "gateway").is_dir()
    assert not (tmp_path / ".gateway_state").exists()


def test_create_app_default_state_root_unchanged(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gateway_server, "McpClientManager", _FakeMcpClientManager)

    gateway_server.create_app(_settings(tmp_path))

    expected = tmp_path.resolve() / ".gateway_state"
    assert Path(os.environ["USER_DATA_DIR"]) == expected
    assert Path(os.environ["GATEWAY_APPROVAL_DB_PATH"]) == expected / "gateway" / "approvals.sqlite3"
