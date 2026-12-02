from __future__ import annotations

import asyncio
import json
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any

import pytest

from agent_gateway import (
    CredentialsTimeoutError,
    MissingUserIdError,
    NoCredentialError,
    ResolverResult,
)

from finance_cli.crypto import encrypt_api_key
from finance_cli.gateway.server import _make_credentials_resolver
from finance_cli.gateway.user_keys import load_gateway_user_key_set


@pytest.fixture(autouse=True)
def _isolate_anthropic_pool_store(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("USER_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("ANTHROPIC_AUTH_STORE_PATH", raising=False)

class FakeCursor:
    def __init__(self, row):
        self._row = row
        self.executed: list[tuple[str, tuple[object, ...]]] = []

    def execute(self, query: str, params: tuple[object, ...]) -> None:
        self.executed.append((query, params))

    def fetchone(self):
        return self._row


class FakeConnection:
    def __init__(self, row) -> None:
        self.row = row
        self.cursor_factory = None
        self.cursor_obj = FakeCursor(row)
        self.committed = False

    def cursor(self, *, cursor_factory=None):
        self.cursor_factory = cursor_factory
        return self.cursor_obj

    def commit(self) -> None:
        self.committed = True


def _make_get_session(row):
    connection = FakeConnection(row)

    @contextmanager
    def _get_session():
        yield connection

    return _get_session, connection


def _init_request(user_id: object = "123", context: dict[str, Any] | None = None) -> SimpleNamespace:
    return SimpleNamespace(user_id=user_id, context={} if context is None else context)


def _make_resolver(
    row,
    monkeypatch: pytest.MonkeyPatch,
    *,
    user_key: str | None = None,
    fallback_auth_token: str = "sk-ant-oat01-fallback",
    key_set=None,
    resolver_timeout_seconds: float = 5.0,
):
    get_session, connection = _make_get_session(row)
    lookup_calls: list[tuple[str, str, str | None]] = []

    def fake_get_user_api_key(
        user_id: str,
        provider: str,
        *,
        secret_ref: str | None = None,
    ) -> str | None:
        lookup_calls.append((user_id, provider, secret_ref))
        return user_key

    def unexpected_migration(*args, **kwargs) -> str:
        raise AssertionError("vault migration should not run in this test")

    monkeypatch.setattr("finance_cli.secrets_store.get_user_api_key", fake_get_user_api_key)
    monkeypatch.setattr("finance_cli.secrets_store.migrate_provider_ref_to_vault", unexpected_migration)
    resolver = _make_credentials_resolver(
        get_session_fn=get_session,
        session_secret="session-secret",
        fallback_auth_token=fallback_auth_token,
        model="claude-sonnet-4-6",
        max_tokens=16000,
        thinking=True,
        key_set=key_set,
        resolver_timeout_seconds=resolver_timeout_seconds,
    )
    return resolver, connection, lookup_calls


def _resolve(resolver, *, user_id: object = "123", context: dict[str, Any] | None = None) -> ResolverResult:
    return asyncio.run(resolver("gateway-api-key", _init_request(user_id, context)))


def _assert_result_identity(
    result: ResolverResult,
    *,
    user_id: str = "123",
    channel: str = "web",
    risk_user_id: int = 123,
) -> None:
    assert isinstance(result, ResolverResult)
    assert result.user_id == user_id
    assert result.channel == channel
    assert result.risk_user_id == risk_user_id
    assert result.role == "owner"
    assert result.user_email is None


def test_credentials_resolver_returns_byok_api_key_auth_config(monkeypatch: pytest.MonkeyPatch) -> None:
    row = {
        "anthropic_api_key_secret_ref": "vault://users/123/anthropic/api_key",
        "anthropic_api_key_enc": None,
    }
    resolver, connection, lookup_calls = _make_resolver(
        row,
        monkeypatch,
        user_key="sk-ant-api03-user-key",
    )

    result = _resolve(resolver, context={"channel": "cli"})

    _assert_result_identity(result, channel="cli")
    auth_config = result.auth_config.to_dict()
    assert auth_config["billing_mode"] == "byok"
    assert auth_config["auth_mode"] == "api"
    assert auth_config["api_key"] == "sk-ant-api03-user-key"
    assert "auth_token" not in auth_config
    assert lookup_calls == [("123", "anthropic", "vault://users/123/anthropic/api_key")]
    query, params = connection.cursor_obj.executed[0]
    assert "SELECT anthropic_api_key_secret_ref, anthropic_api_key_enc" in query
    assert params == ("123",)
    assert connection.cursor_factory is not None


def test_credentials_resolver_uses_auth_token_for_oauth_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = {
        "anthropic_api_key_secret_ref": "vault://users/123/anthropic/api_key",
        "anthropic_api_key_enc": None,
    }
    resolver, _connection, _lookup_calls = _make_resolver(
        row,
        monkeypatch,
        user_key="sk-ant-oat01-user-token",
    )

    result = _resolve(resolver, context={"channel": "telegram"})

    _assert_result_identity(result, channel="telegram")
    auth_config = result.auth_config.to_dict()
    assert auth_config["billing_mode"] == "byok"
    assert auth_config["auth_mode"] == "oauth"
    assert auth_config["auth_token"] == "sk-ant-oat01-user-token"
    assert "api_key" not in auth_config


def test_credentials_resolver_raises_on_decrypt_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    row = {"anthropic_api_key_secret_ref": None, "anthropic_api_key_enc": "not-a-valid-ciphertext"}
    resolver, _connection, _lookup_calls = _make_resolver(row, monkeypatch)

    with pytest.raises(NoCredentialError, match="could not be decrypted"):
        _resolve(resolver)


def test_credentials_resolver_falls_back_to_metered_token(monkeypatch: pytest.MonkeyPatch) -> None:
    row = {"anthropic_api_key_secret_ref": None, "anthropic_api_key_enc": None}
    resolver, _connection, _lookup_calls = _make_resolver(row, monkeypatch)

    result = _resolve(resolver)

    _assert_result_identity(result)
    auth_config = result.auth_config.to_dict()
    assert auth_config["billing_mode"] == "metered"
    assert auth_config["auth_mode"] == "oauth"
    assert auth_config["auth_token"] == "sk-ant-oat01-fallback"


def test_credentials_resolver_raises_when_no_credentials_exist(monkeypatch: pytest.MonkeyPatch) -> None:
    row = {"anthropic_api_key_secret_ref": None, "anthropic_api_key_enc": None}
    resolver, _connection, _lookup_calls = _make_resolver(
        row,
        monkeypatch,
        fallback_auth_token="",
    )

    with pytest.raises(NoCredentialError, match="No credential available for user 123"):
        _resolve(resolver)


def test_credentials_resolver_user_not_found_falls_back_to_metered(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver, _connection, _lookup_calls = _make_resolver(None, monkeypatch)

    result = _resolve(resolver, user_id="999")

    _assert_result_identity(result, user_id="999", risk_user_id=999)
    auth_config = result.auth_config.to_dict()
    assert auth_config["billing_mode"] == "metered"
    assert auth_config["auth_mode"] == "oauth"
    assert auth_config["auth_token"] == "sk-ant-oat01-fallback"


@pytest.mark.parametrize("user_id", [None, "", "  "])
def test_credentials_resolver_raises_when_user_id_missing(
    monkeypatch: pytest.MonkeyPatch,
    user_id: object,
) -> None:
    resolver, connection, _lookup_calls = _make_resolver(None, monkeypatch)

    with pytest.raises(MissingUserIdError, match="user_id is required"):
        _resolve(resolver, user_id=user_id)

    assert connection.cursor_obj.executed == []


def test_credentials_resolver_raises_when_user_id_non_numeric(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver, connection, _lookup_calls = _make_resolver(None, monkeypatch)

    with pytest.raises(MissingUserIdError, match="positive integer"):
        _resolve(resolver, user_id="abc")

    assert connection.cursor_obj.executed == []


@pytest.mark.parametrize("user_id", ["0", "-1"])
def test_credentials_resolver_raises_when_user_id_non_positive(
    monkeypatch: pytest.MonkeyPatch,
    user_id: str,
) -> None:
    resolver, connection, _lookup_calls = _make_resolver(None, monkeypatch)

    with pytest.raises(MissingUserIdError, match="must be positive"):
        _resolve(resolver, user_id=user_id)

    assert connection.cursor_obj.executed == []


def test_credentials_resolver_raises_when_channel_invalid(monkeypatch: pytest.MonkeyPatch) -> None:
    resolver, connection, _lookup_calls = _make_resolver(None, monkeypatch)

    with pytest.raises(MissingUserIdError, match="channel must be one of"):
        _resolve(resolver, context={"channel": "excel"})

    assert connection.cursor_obj.executed == []


def test_credentials_resolver_defaults_channel_to_web_when_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver, _connection, _lookup_calls = _make_resolver(None, monkeypatch)

    result = _resolve(resolver)

    _assert_result_identity(result, channel="web")


@pytest.mark.parametrize("channel", ["cli", "telegram"])
def test_credentials_resolver_uses_claimed_cli_and_telegram_channels(
    monkeypatch: pytest.MonkeyPatch,
    channel: str,
) -> None:
    encrypted_key = encrypt_api_key("sk-ant-api03-user-key", "session-secret")
    row = {"anthropic_api_key_secret_ref": None, "anthropic_api_key_enc": encrypted_key}
    resolver, _connection, _lookup_calls = _make_resolver(row, monkeypatch)

    result = _resolve(resolver, context={"channel": channel})

    _assert_result_identity(result, channel=channel)


def test_credentials_resolver_env_only_api_key_does_not_resolve(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-api03-ambient-env-key")
    row = {"anthropic_api_key_secret_ref": None, "anthropic_api_key_enc": None}
    resolver, _connection, _lookup_calls = _make_resolver(
        row,
        monkeypatch,
        fallback_auth_token="",
    )

    with pytest.raises(NoCredentialError, match="enroll"):
        _resolve(resolver)


def test_credentials_resolver_sets_credential_principal_and_rotates_within_user_pool_only(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from agent_gateway.auth import ProviderCredentialFailure
    from hank_model_transport.providers import AnthropicProvider
    from hank_model_transport.providers.anthropic_oauth import ANTHROPIC_DEPLOYMENT_API_KEY_FIELD
    from finance_cli.gateway.server import enroll_user_anthropic_credential

    monkeypatch.setenv("USER_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("ANTHROPIC_AUTH_TOKEN", "sk-ant-oat01-ambient-owner-env-token")
    row = {
        "anthropic_api_key_secret_ref": "vault://users/123/anthropic/api_key",
        "anthropic_api_key_enc": None,
    }
    resolver, _connection, _lookup_calls = _make_resolver(
        row,
        monkeypatch,
        user_key="sk-ant-api03-user-byok-key",
        fallback_auth_token="sk-ant-oat01-enrolled-fallback-token",
    )

    byok_result = _resolve(resolver, context={"channel": "web"})
    assert byok_result.credential_principal == "user"
    assert byok_result.allow_service_for_interactive is False
    byok_cfg = byok_result.auth_config.to_dict()
    assert byok_cfg["auth_mode"] == "api"
    # User API keys enroll only in Risk; the BYOK key rides the turn as request
    # material with no local pool generation.
    assert "credential_source" not in byok_cfg
    assert byok_cfg["api_key"] == "sk-ant-api03-user-byok-key"
    assert ANTHROPIC_DEPLOYMENT_API_KEY_FIELD not in byok_cfg

    # P1-1: With only one BYOK key enrolled for user 123, 429/401/billing failures
    # MUST NOT rotate onto the deployment owner's fallback or ambient env token.
    for failure_kind, status_code in (("rate_limit", 429), ("auth", 401), ("billing", 400)):
        rotated_single = AnthropicProvider().next_credential(
            byok_cfg,
            ProviderCredentialFailure(
                provider="anthropic",
                kind=failure_kind,
                status_code=status_code,
            ),
        )
        assert rotated_single is None

    # Also verify with an sk-ant-api owner fallback key.
    resolver_api_owner, _, _ = _make_resolver(
        row,
        monkeypatch,
        user_key="sk-ant-api03-user-byok-key",
        fallback_auth_token="sk-ant-api03-owner-deployment-key",
    )
    byok_api_owner_cfg = _resolve(resolver_api_owner, context={"channel": "web"}).auth_config.to_dict()
    assert ANTHROPIC_DEPLOYMENT_API_KEY_FIELD not in byok_api_owner_cfg
    assert (
        AnthropicProvider().next_credential(
            byok_api_owner_cfg,
            ProviderCredentialFailure(provider="anthropic", kind="rate_limit", status_code=429),
        )
        is None
    )

    # When user 123 explicitly enrolls a second credential in user 123's own pool,
    # rotation selects user 123's second seat and never the owner token.
    enroll_user_anthropic_credential("123", "sk-ant-oat01-user-123-second-seat")
    rotated = AnthropicProvider().next_credential(
        byok_cfg,
        ProviderCredentialFailure(provider="anthropic", kind="rate_limit", status_code=429),
    )
    assert rotated is not None
    assert rotated["auth_mode"] == "oauth"
    assert rotated["auth_token"] == "sk-ant-oat01-user-123-second-seat"

    metered_row = {"anthropic_api_key_secret_ref": None, "anthropic_api_key_enc": None}
    metered_resolver, _, _ = _make_resolver(
        metered_row,
        monkeypatch,
        fallback_auth_token="sk-ant-oat01-enrolled-fallback-token",
    )
    metered_result = _resolve(metered_resolver)
    assert metered_result.credential_principal == "service"
    assert metered_result.allow_service_for_interactive is True
    assert metered_result.auth_config.to_dict()["operator_seats_admitted"] is True


def test_deleted_byok_key_is_purged_from_pool_and_disk_and_never_used_on_metered_turn(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from agent_gateway.auth import ProviderCredentialFailure
    from hank_model_transport.providers import AnthropicProvider
    from finance_cli.gateway.server import remove_user_anthropic_credentials

    monkeypatch.setenv("USER_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("ANTHROPIC_AUTH_TOKEN", raising=False)
    byok_row = {
        "anthropic_api_key_secret_ref": "vault://users/123/anthropic/api_key",
        "anthropic_api_key_enc": None,
    }
    byok_resolver, _, _ = _make_resolver(
        byok_row,
        monkeypatch,
        user_key="sk-ant-oat01-user-123-deleted-token",
        fallback_auth_token="sk-ant-oat01-owner-metered-token",
    )
    _resolve(byok_resolver, context={"channel": "web"})
    user_pool_file = tmp_path / "users" / "123" / "anthropic" / "oauth.json"
    assert user_pool_file.exists()

    # Deleting the key removes the on-disk oauth.json file.
    assert remove_user_anthropic_credentials("123") is True
    assert not user_pool_file.exists()

    # Even if an oauth.json file were left behind before a metered init,
    # resolving a metered turn purges the user pool file and never rotates onto it.
    _resolve(byok_resolver, context={"channel": "web"})
    assert user_pool_file.exists()

    metered_row = {"anthropic_api_key_secret_ref": None, "anthropic_api_key_enc": None}
    metered_resolver, _, _ = _make_resolver(
        metered_row,
        monkeypatch,
        fallback_auth_token="sk-ant-oat01-owner-metered-token",
    )
    metered_result = _resolve(metered_resolver, context={"channel": "web"})
    assert not user_pool_file.exists()
    metered_cfg = metered_result.auth_config.to_dict()
    rotated = AnthropicProvider().next_credential(
        metered_cfg,
        ProviderCredentialFailure(provider="anthropic", kind="rate_limit", status_code=429),
    )
    assert rotated is None


def test_operator_oauth_fallback_is_refused_to_a_non_owner(monkeypatch: pytest.MonkeyPatch) -> None:
    from hank_model_transport.providers import AnthropicProvider

    key_set = load_gateway_user_key_set(
        '[{"key": "owner-key", "channel": "web", "user_id": 1, "role": "owner", "email": "owner@example.test"},'
        ' {"key": "invite-key", "channel": "web", "user_id": 2, "role": "invite", "email": "invite@example.test"}]'
    )
    row = {"anthropic_api_key_secret_ref": None, "anthropic_api_key_enc": None}
    resolver, _, _ = _make_resolver(row, monkeypatch, key_set=key_set)

    owner = asyncio.run(resolver("owner-key", _init_request("1")))
    assert owner.auth_config.to_dict()["operator_seats_admitted"] is True
    client = AnthropicProvider().create_client(owner.auth_config.to_dict())
    try:
        assert client.auth_token == "sk-ant-oat01-fallback"
    finally:
        asyncio.run(client.close())
    with pytest.raises(NoCredentialError, match="Hosted AI isn't enabled on this server yet"):
        asyncio.run(resolver("invite-key", _init_request("2")))


def test_operator_api_key_fallback_serves_a_non_owner(monkeypatch: pytest.MonkeyPatch) -> None:
    key_set = load_gateway_user_key_set(
        '[{"key": "invite-key", "channel": "web", "user_id": 2, "role": "invite", "email": "invite@example.test"}]'
    )
    row = {"anthropic_api_key_secret_ref": None, "anthropic_api_key_enc": None}
    resolver, _, _ = _make_resolver(
        row,
        monkeypatch,
        key_set=key_set,
        fallback_auth_token="sk-ant-api03-operator",
    )

    result = asyncio.run(resolver("invite-key", _init_request("2")))
    cfg = result.auth_config.to_dict()
    assert cfg["operator_seats_admitted"] is False
    assert cfg["api_key"] == "sk-ant-api03-operator"
    from hank_model_transport.providers import AnthropicProvider

    client = AnthropicProvider().create_client(cfg)
    assert client.api_key == "sk-ant-api03-operator"
    assert not client.auth_token


def test_slow_credential_lookup_surfaces_as_credentials_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    import time

    row = {"anthropic_api_key_secret_ref": "vault://users/123/anthropic/api_key", "anthropic_api_key_enc": None}
    resolver, connection, _ = _make_resolver(
        row, monkeypatch, user_key="sk-ant-oat01-user", resolver_timeout_seconds=0.05
    )
    # A database that answers slower than the bound.
    connection.cursor_obj.execute = lambda query, params: time.sleep(0.5)

    with pytest.raises(CredentialsTimeoutError, match="timed out after 0.1s"):
        _resolve(resolver, context={"channel": "web"})


def test_byok_api_key_retires_api_keys_an_older_gateway_left_in_the_user_store(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from hank_model_transport.providers import anthropic_oauth

    user_store = tmp_path / "users" / "123" / "anthropic" / "oauth.json"
    # The record shape 0.29 wrote when it enrolled a user's API key locally;
    # 0.32 refuses that enrollment, so the fixture writes it with the store's own helpers.
    with anthropic_oauth._store_lock(user_store):
        store = anthropic_oauth._load_store_unlocked(user_store)
        anthropic_oauth._register_static_unlocked(
            store,
            "sk-ant-api03-replaced-key",
            credential_kind="api_key",
            source="request:anthropic:api_key:legacy",
            workspace_id=None,
        )
        anthropic_oauth._write_store_unlocked(user_store, store)

    def _user_store_api_keys() -> list[str]:
        sources = anthropic_oauth.resolve_anthropic_credentials(
            {
                anthropic_oauth.ANTHROPIC_USER_SCOPE_FIELD: "123",
                "auth_store_path": str(user_store),
                anthropic_oauth.ANTHROPIC_OPERATOR_SEATS_ADMITTED_FIELD: False,
            },
            environ={"USER_DATA_DIR": str(tmp_path)},
            call_class="agent",
        )
        return [
            credential.token
            for credential in sources.credentials
            if credential.store_path == user_store
            and credential.record is not None
            and credential.record.credential_kind == "api_key"
        ]

    assert _user_store_api_keys() == ["sk-ant-api03-replaced-key"]
    row = {"anthropic_api_key_secret_ref": "vault://users/123/anthropic/api_key", "anthropic_api_key_enc": None}
    resolver, _, _ = _make_resolver(row, monkeypatch, user_key="sk-ant-api03-current-key")

    result = _resolve(resolver, context={"channel": "web"})

    assert result.auth_config.to_dict()["api_key"] == "sk-ant-api03-current-key"
    assert _user_store_api_keys() == []


@pytest.fixture()
def _operator_env_tokens(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANTHROPIC_AUTH_TOKEN", "sk-ant-oat01-operator-env")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "sk-ant-oat01-operator-env")


@pytest.mark.usefixtures("_operator_env_tokens")
def test_byok_store_work_keeps_operator_env_tokens_out_of_the_user_store(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = {"anthropic_api_key_secret_ref": "vault://users/123/anthropic/api_key", "anthropic_api_key_enc": None}
    for user_key in ("sk-ant-api03-current-key", "sk-ant-oat01-user-seat"):
        resolver, _, _ = _make_resolver(row, monkeypatch, user_key=user_key)
        _resolve(resolver, context={"channel": "web"})

    user_store = tmp_path / "users" / "123" / "anthropic" / "oauth.json"
    assert user_store.exists()
    assert "sk-ant-oat01-operator-env" not in user_store.read_text(encoding="utf-8")


@pytest.mark.parametrize("user_key,entitlement", [
    ("sk-ant-api03-SENTINEL-byok", "commercial_byok"),
    ("sk-ant-oat01-SENTINEL-byok", "consumer_subscription"),
])
def test_byok_client_keeps_the_operator_seat_out_of_the_private_store(tmp_path, monkeypatch, user_key, entitlement):
    from hank_model_transport.providers import AnthropicProvider
    from hank_model_transport.providers.anthropic_oauth import enroll_anthropic_setup_token
    from finance_cli.gateway import server

    tokens = [f"sk-ant-oat01-SENTINEL-operator-{n}" for n in range(4)]
    monkeypatch.setenv("ANTHROPIC_AUTH_TOKEN", tokens[0])
    monkeypatch.setenv("ANTHROPIC_AUTH_TOKENS", json.dumps(tokens[1:3]))
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", tokens[3])
    roster = load_gateway_user_key_set(
        '[{"key":"invite","channel":"cli","role":"invite","user_id":123,"email":"invite@example.test"}]'
    )
    user_store = tmp_path / "users" / "123" / "anthropic" / "oauth.json"
    enroll_anthropic_setup_token("sk-ant-oat01-SENTINEL-private-sibling", store_path=user_store)
    row = {"anthropic_api_key_secret_ref": "vault://users/123/anthropic/api_key"}
    resolver, _, _ = _make_resolver(row, monkeypatch, user_key=user_key, key_set=roster)
    result = asyncio.run(resolver("invite", _init_request()))
    assert result.auth_config.entitlement_kind == entitlement
    cfg = result.auth_config.to_dict()
    provider = AnthropicProvider()
    model = "claude-sonnet-4-6"
    registry, policy = server._build_gateway_model_authority(
        SimpleNamespace(model=model, allowed_models=[], thinking=False)
    )
    # A delegated run binds the session material again for the child's model.
    child = server._resolve_capability_execution_for_turn(
        registry=registry, selection_policy=policy, provider=provider, model_id=model,
        default_model=model, thinking=False, session_auth=cfg, fallback_auth={},
        user_id="123", channel="cli",
    )
    for auth in (cfg, dict(child.auth_config)):
        client = provider.create_client(auth)
        try:
            assert (client.auth_token or client.api_key) == user_key
        finally:
            asyncio.run(client.close())
    contents = user_store.read_text()
    assert "sk-ant-oat01-SENTINEL-private-sibling" in contents
    assert all(token not in contents for token in tokens)
    assert "auth_store_path" not in cfg
    if cfg["auth_mode"] == "oauth":
        assert user_key in contents


def test_an_unreadable_user_store_does_not_block_chat(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    user_store = tmp_path / "users" / "123" / "anthropic" / "oauth.json"
    user_store.parent.mkdir(parents=True)
    user_store.write_text("{not json", encoding="utf-8")
    row = {"anthropic_api_key_secret_ref": "vault://users/123/anthropic/api_key", "anthropic_api_key_enc": None}

    for user_key in ("sk-ant-api03-current-key", "sk-ant-oat01-user-seat"):
        resolver, _, _ = _make_resolver(row, monkeypatch, user_key=user_key)
        caplog.clear()
        with caplog.at_level("WARNING", logger="finance_cli.gateway.server"):
            result = _resolve(resolver, context={"channel": "web"})
        cfg = result.auth_config.to_dict()
        assert cfg["billing_mode"] == "byok"
        assert user_key in (cfg.get("api_key"), cfg.get("auth_token"))
        assert [r.message for r in caplog.records].count("user_anthropic_store_unavailable | user_id=123") == 1


def _resolver_with_secret_store(
    row,
    monkeypatch: pytest.MonkeyPatch,
    *,
    get_user_api_key,
    migrate=None,
    retire=None,
):
    get_session, connection = _make_get_session(row)
    monkeypatch.setattr("finance_cli.secrets_store.get_user_api_key", get_user_api_key)
    if migrate is not None:
        monkeypatch.setattr("finance_cli.secrets_store.migrate_provider_ref_to_vault", migrate)
    if retire is not None:
        monkeypatch.setattr("finance_cli.secrets_store.retire_legacy_provider_ref", retire)
    resolver = _make_credentials_resolver(
        get_session_fn=get_session,
        session_secret="session-secret",
        fallback_auth_token="sk-ant-oat01-fallback",
        model="claude-sonnet-4-6",
        max_tokens=16000,
        thinking=True,
        resolver_timeout_seconds=5.0,
    )
    return resolver, connection


def test_a_saved_key_whose_secret_is_missing_is_a_credentials_error_not_the_operator_seat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from finance_cli.exceptions import ProviderSecretNotFoundError

    def vault_missing(*args, **kwargs):
        raise ProviderSecretNotFoundError("Provider secret not found")

    for stored_ref, lookup in (
        # Legacy Secrets Manager ref whose secret was deleted: the lookup reads None.
        ("finance-cli/users/123/anthropic-api-key", lambda *args, **kwargs: None),
        ("vault://123/anthropic/api_key", vault_missing),
    ):
        row = {"anthropic_api_key_secret_ref": stored_ref, "anthropic_api_key_enc": None}
        resolver, _ = _resolver_with_secret_store(row, monkeypatch, get_user_api_key=lookup)
        with pytest.raises(NoCredentialError, match="is unavailable; save it again"):
            _resolve(resolver, context={"channel": "web"})


def test_legacy_key_migration_persists_the_vault_ref_before_retiring_the_old_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    legacy_ref = "finance-cli/users/123/anthropic-api-key"
    row = {"anthropic_api_key_secret_ref": legacy_ref, "anthropic_api_key_enc": None}
    events: list[str] = []

    def migrate(*args, **kwargs) -> str:
        events.append("vault_write")
        return "vault://123/anthropic/api_key"

    holder: dict[str, Any] = {}

    def retire(ref: str) -> None:
        assert holder["connection"].committed, "the vault ref must be committed first"
        events.append(f"retire:{ref}")

    resolver, connection = _resolver_with_secret_store(
        row,
        monkeypatch,
        get_user_api_key=lambda *args, **kwargs: "sk-ant-api03-legacy-user-key",
        migrate=migrate,
        retire=retire,
    )
    holder["connection"] = connection

    result = _resolve(resolver, context={"channel": "web"})

    assert result.auth_config.to_dict()["api_key"] == "sk-ant-api03-legacy-user-key"
    assert events == ["vault_write", f"retire:{legacy_ref}"]
    update_sql, update_params = connection.cursor_obj.executed[-1]
    assert "UPDATE users" in update_sql
    assert update_params == ("vault://123/anthropic/api_key", "123", legacy_ref)

    # A ref update that fails (e.g. the statement timeout) leaves the legacy secret.
    retired: list[str] = []
    failing_resolver, failing_connection = _resolver_with_secret_store(
        row,
        monkeypatch,
        get_user_api_key=lambda *args, **kwargs: "sk-ant-api03-legacy-user-key",
        migrate=lambda *args, **kwargs: "vault://123/anthropic/api_key",
        retire=retired.append,
    )
    original_execute = failing_connection.cursor_obj.execute

    def execute(query: str, params) -> None:
        if "UPDATE users" in query:
            raise RuntimeError("canceling statement due to statement timeout")
        original_execute(query, params)

    failing_connection.cursor_obj.execute = execute
    with pytest.raises(RuntimeError, match="statement timeout"):
        _resolve(failing_resolver, context={"channel": "web"})
    assert retired == []
