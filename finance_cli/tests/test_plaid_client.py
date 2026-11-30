from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

import finance_cli.cost_tracking as cost_tracking
from finance_cli.db import connect, initialize_database
import finance_cli.error_capture as error_capture
import finance_cli.plaid_client as plaid_client
from finance_cli.plaid_client import PlaidConfigStatus, refresh_balances, revoke_item_access
from finance_cli.user_rules import load_rules





def _seed_plaid_item(conn, *, plaid_item_id: str) -> None:
    conn.execute(
        """
        INSERT INTO plaid_items (
            id,
            plaid_item_id,
            institution_name,
            access_token_ref,
            status,
            consented_products
        ) VALUES (?, ?, 'Test Bank', 'secret/token', 'active', '["transactions"]')
        """,
        (f"row-{plaid_item_id}", plaid_item_id),
    )
    conn.commit()


def _set_last_balance_refresh_at(conn, plaid_item_id: str, modifier: str) -> None:
    conn.execute(
        f"""
        UPDATE plaid_items
           SET last_balance_refresh_at = datetime('now', '{modifier}')
         WHERE plaid_item_id = ?
        """,
        (plaid_item_id,),
    )
    conn.commit()


def _mock_plaid_ready(monkeypatch) -> None:
    monkeypatch.setattr(
        plaid_client,
        "config_status",
        lambda: PlaidConfigStatus(configured=True, has_sdk=True, missing_env=[], env="sandbox"),
    )


def _mock_access_token(monkeypatch) -> None:
    monkeypatch.setattr(plaid_client, "_get_access_token_for_item", lambda item, region_name=None, **kwargs: "access-token")





def test_coerce_db_path_from_arg_passthrough_for_path(tmp_path: Path) -> None:
    db_path = str(tmp_path / "finance.db")

    result = cost_tracking.resolve_cost_db_path(db_path)

    assert result == db_path
    assert plaid_client.resolve_plaid_cost_db_path(db_path) == db_path
    assert not hasattr(plaid_client, "_coerce_db_path_from_arg")


def test_coerce_db_path_from_arg_handles_sqlite_connection(tmp_path: Path) -> None:
    db_file = tmp_path / "finance.db"
    conn = sqlite3.connect(str(db_file))
    try:
        result = cost_tracking.resolve_cost_db_path(conn)

        assert Path(str(result)).resolve() == db_file.resolve()
        assert Path(str(plaid_client.resolve_plaid_cost_db_path(conn))).resolve() == db_file.resolve()
        assert not hasattr(plaid_client, "_coerce_db_path_from_arg")
    finally:
        conn.close()





def test_revoke_item_access_returns_true_on_success(monkeypatch) -> None:
    revoked: list[str] = []
    monkeypatch.setattr("finance_cli.plaid_client._remove_remote_item", lambda access_token: revoked.append(access_token))

    assert revoke_item_access("access-token") is True
    assert revoked == ["access-token"]


def test_revoke_item_access_returns_false_on_failure(monkeypatch) -> None:
    def _raise(access_token: str) -> None:
        raise RuntimeError(f"boom:{access_token}")

    monkeypatch.setattr("finance_cli.plaid_client._remove_remote_item", _raise)

    assert revoke_item_access("access-token") is False


def test_refresh_balances_passes_webhook_source_to_check_cost_limit(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    observed: dict[str, object] = {}

    def _check_cost_limit(db_path_arg, provider, projected_cost_usd6=0, source="api"):
        observed["db_path"] = db_path_arg
        observed["provider"] = provider
        observed["projected_cost_usd6"] = projected_cost_usd6
        observed["source"] = source
        return True, None

    class _Resp:
        def to_dict(self):
            return {"accounts": []}

    class _Client:
        def accounts_balance_get(self, request):
            return _Resp()

    _mock_plaid_ready(monkeypatch)
    _mock_access_token(monkeypatch)
    monkeypatch.setattr(cost_tracking, "check_cost_limit", _check_cost_limit)
    monkeypatch.setattr(plaid_client, "_create_plaid_api_client", lambda: _Client())

    with connect(db_path) as conn:
        _seed_plaid_item(conn, plaid_item_id="item-webhook")
        result = refresh_balances(conn, item_id="item-webhook", source="webhook")

    assert result["items_refreshed"] == 1
    assert observed == {
        "db_path": db_path.resolve(),
        "provider": "plaid",
        "projected_cost_usd6": 100_000,
        "source": "webhook",
    }








def test_refresh_balances_guardrail_failure_fails_open(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    captured_errors: list[tuple[str, dict[str, object]]] = []
    client_calls = {"count": 0}

    def _raise_guardrail(*_args, **_kwargs):
        raise RuntimeError("guardrail down")

    class _Resp:
        def to_dict(self):
            return {"accounts": []}

    class _Client:
        def accounts_balance_get(self, request):
            client_calls["count"] += 1
            return _Resp()

    _mock_plaid_ready(monkeypatch)
    _mock_access_token(monkeypatch)
    monkeypatch.setattr(cost_tracking, "check_cost_limit", _raise_guardrail)
    monkeypatch.setattr(
        error_capture,
        "capture_error",
        lambda exc, **kwargs: captured_errors.append((str(exc), kwargs)),
    )
    monkeypatch.setattr(plaid_client, "_create_plaid_api_client", lambda: _Client())

    with connect(db_path) as conn:
        _seed_plaid_item(conn, plaid_item_id="item-guardrail")
        result = refresh_balances(conn, item_id="item-guardrail", source="webhook")

    assert result["items_refreshed"] == 1
    assert client_calls["count"] == 1
    assert captured_errors == [
        (
            "guardrail down",
            {
                "source": "webhook",
                "endpoint": "plaid.balance_refresh",
                "db_path": db_path.resolve(),
            },
        )
    ]


def test_refresh_balances_cooldown_skips_preflight_and_ledger_row(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    guardrail_calls: list[str] = []
    client_calls = {"count": 0}

    def _check_cost_limit(*_args, **_kwargs):
        guardrail_calls.append("called")
        return True, None

    class _Client:
        def accounts_balance_get(self, request):
            client_calls["count"] += 1
            raise AssertionError("accounts_balance_get should not be called during cooldown skip")

    _mock_plaid_ready(monkeypatch)
    _mock_access_token(monkeypatch)
    monkeypatch.setattr(cost_tracking, "check_cost_limit", _check_cost_limit)
    monkeypatch.setattr(plaid_client, "_create_plaid_api_client", lambda: _Client())

    with connect(db_path) as conn:
        _seed_plaid_item(conn, plaid_item_id="item-cooldown")
        _set_last_balance_refresh_at(conn, "item-cooldown", "-60 seconds")
        result = refresh_balances(conn, item_id="item-cooldown")

    with connect(db_path) as conn:
        row = conn.execute("SELECT COUNT(*) AS count FROM cost_ledger").fetchone()

    assert result["items_skipped"] == 1
    assert guardrail_calls == []
    assert client_calls["count"] == 0
    assert row["count"] == 0


def _mock_hosted_link_client(monkeypatch, *, item_id="item-link-days"):
    requests = []

    class _Client:
        def link_token_create(self, request):
            requests.append(request.to_dict())
            return {
                "link_token": "link-token-days",
                "hosted_link_url": "https://plaid.test/link",
                "expiration": "2030-01-01T00:00:00Z",
            }

        def item_public_token_exchange(self, request):
            return {"access_token": "access-token-days", "item_id": item_id}

        def item_get(self, request):
            return {
                "item": {
                    "item_id": item_id,
                    "institution_id": "ins-days",
                    "billed_products": ["transactions"],
                }
            }

        def institutions_get_by_id(self, request):
            return {"institution": {"name": "Link Days Bank"}}

    monkeypatch.setattr(plaid_client, "_create_plaid_api_client", lambda: _Client())
    monkeypatch.setattr(plaid_client, "_record_plaid_api_call", lambda *args, **kwargs: None)
    monkeypatch.setattr(plaid_client, "wait_for_public_token", lambda *args, **kwargs: "public-token-days")
    monkeypatch.setattr(plaid_client, "store_plaid_token", lambda **kwargs: "secret/link-days")
    _mock_access_token(monkeypatch)
    return requests


@pytest.mark.parametrize(
    ("explicit_days", "setting_days", "yaml_days", "expected"),
    [
        (None, None, None, 730),
        (120, None, None, 120),
        (None, "365", None, 365),
        (45, "365", None, 45),
        (0, None, None, 1),
        (-10, None, None, 1),
        (900, None, None, 730),
        (None, "0", None, 1),
        (None, "999", None, 730),
        (None, None, 180, 180),
        (None, "365", 180, 365),
        (45, None, 180, 45),
        (45, "365", 180, 45),
        (None, None, 0, 1),
        (None, None, -10, 1),
        (None, None, 900, 730),
    ],
)
def test_create_hosted_link_session_transaction_days_payload(
    tmp_path: Path, monkeypatch, explicit_days, setting_days, yaml_days, expected
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    requests = _mock_hosted_link_client(monkeypatch)
    rules_path = tmp_path / "rules.yaml"
    rules_path.write_text(
        "{}\n" if yaml_days is None else f"plaid:\n  link_days_requested: {yaml_days}\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(plaid_client, "load_rules", lambda: load_rules(rules_path))

    with connect(db_path) as conn:
        if setting_days is not None:
            conn.execute(
                "INSERT INTO settings (key, value) VALUES ('plaid.link_days_requested', ?)",
                (setting_days,),
            )
            conn.commit()
        session = plaid_client.create_hosted_link_session(
            conn, user_id="user-days", days_requested=explicit_days
        )

    assert plaid_client.DEFAULT_LINK_DAYS_REQUESTED == 730
    assert requests[0]["transactions"] == {"days_requested": expected}
    assert "access_token" not in requests[0]
    assert "update" not in requests[0]
    assert session["link_days_requested"] == expected


def test_create_hosted_link_session_update_omits_transaction_days(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    requests = _mock_hosted_link_client(monkeypatch)

    with connect(db_path) as conn:
        _seed_plaid_item(conn, plaid_item_id="item-link-days")
        conn.execute(
            "INSERT INTO settings (key, value) VALUES ('plaid.link_days_requested', '365')"
        )
        conn.commit()
        session = plaid_client.create_hosted_link_session(
            conn,
            user_id="user-days",
            update_item_id="item-link-days",
            requested_products=["investments"],
            days_requested=90,
        )

    assert requests[0]["access_token"] == "access-token"
    assert requests[0]["update"] == {"account_selection_enabled": True}
    assert requests[0]["additional_consented_products"] == ["investments"]
    assert "transactions" not in requests[0]
    assert session["link_days_requested"] is None


def test_non_transaction_link_omits_days_and_stores_unknown(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    requests = _mock_hosted_link_client(monkeypatch)
    # The current resolver always adds transactions; keep the payload gate
    # independent of that policy if a product-only flow is introduced.
    monkeypatch.setattr(plaid_client, "resolve_requested_products", lambda **kwargs: ["investments"])

    with connect(db_path) as conn:
        session = plaid_client.create_hosted_link_session(
            conn, user_id="user-days", requested_products=["investments"], days_requested=100
        )
        result = plaid_client.complete_link_session(
            conn, user_id="user-days", link_token=session["link_token"]
        )
        row = conn.execute(
            "SELECT link_days_requested FROM plaid_items WHERE plaid_item_id = 'item-link-days'"
        ).fetchone()

    assert requests[0]["products"] == ["investments"]
    assert "transactions" not in requests[0]
    assert session["link_days_requested"] is None
    assert row["link_days_requested"] is None
    assert result["link_days_requested"] is None


@pytest.mark.parametrize(
    ("explicit_days", "setting_days", "expected"),
    [(None, None, 730), (60, None, 60), (None, "365", 365), (900, None, 730)],
)
def test_complete_link_session_preserves_actual_creation_days(
    tmp_path: Path, monkeypatch, explicit_days, setting_days, expected
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    _mock_hosted_link_client(monkeypatch)

    with connect(db_path) as conn:
        if setting_days is not None:
            conn.execute(
                "INSERT INTO settings (key, value) VALUES ('plaid.link_days_requested', ?)",
                (setting_days,),
            )
            conn.commit()
        session = plaid_client.create_hosted_link_session(
            conn, user_id="user-days", days_requested=explicit_days
        )

    # Completion can arrive in another process, after the user's setting changes.
    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO settings (key, value) VALUES ('plaid.link_days_requested', '7')
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """
        )
        conn.commit()
        result = plaid_client.complete_link_session(
            conn, user_id="user-days", link_token=session["link_token"]
        )
        row = conn.execute(
            "SELECT link_days_requested FROM plaid_items WHERE plaid_item_id = 'item-link-days'"
        ).fetchone()
        metadata = conn.execute(
            "SELECT key FROM settings WHERE key LIKE 'plaid.link_session.%'"
        ).fetchall()

    assert row["link_days_requested"] == expected
    assert result["link_days_requested"] == expected
    assert metadata == []


@pytest.mark.parametrize("original_days", [None, 180])
def test_complete_link_session_update_preserves_original_days(
    tmp_path: Path, monkeypatch, original_days
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    _mock_hosted_link_client(monkeypatch)

    with connect(db_path) as conn:
        _seed_plaid_item(conn, plaid_item_id="item-link-days")
        conn.execute(
            "UPDATE plaid_items SET link_days_requested = ? WHERE plaid_item_id = 'item-link-days'",
            (original_days,),
        )
        conn.commit()
        session = plaid_client.create_hosted_link_session(
            conn, user_id="user-days", update_item_id="item-link-days", days_requested=730
        )
        result = plaid_client.complete_link_session(
            conn, user_id="user-days", link_token=session["link_token"]
        )
        row = conn.execute(
            "SELECT link_days_requested FROM plaid_items WHERE plaid_item_id = 'item-link-days'"
        ).fetchone()

    assert row["link_days_requested"] == original_days
    assert result["link_days_requested"] == original_days


def test_complete_untracked_link_session_keeps_requested_days_unknown(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    _mock_hosted_link_client(monkeypatch)

    with connect(db_path) as conn:
        result = plaid_client.complete_link_session(
            conn, user_id="user-days", link_token="untracked-link-token"
        )
        row = conn.execute(
            "SELECT link_days_requested FROM plaid_items WHERE plaid_item_id = 'item-link-days'"
        ).fetchone()

    assert row["link_days_requested"] is None
    assert result["link_days_requested"] is None


def test_failed_completion_retains_creation_metadata(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    _mock_hosted_link_client(monkeypatch)

    def _fail_store(**kwargs):
        raise RuntimeError("secret store unavailable")

    with connect(db_path) as conn:
        session = plaid_client.create_hosted_link_session(
            conn, user_id="user-days", days_requested=120
        )
        monkeypatch.setattr(plaid_client, "store_plaid_token", _fail_store)
        with pytest.raises(RuntimeError, match="secret store unavailable"):
            plaid_client.complete_link_session(
                conn, user_id="user-days", link_token=session["link_token"]
            )
        metadata = conn.execute(
            "SELECT value FROM settings WHERE key LIKE 'plaid.link_session.%'"
        ).fetchall()

    assert len(metadata) == 1
    assert '"link_days_requested": 120' in metadata[0]["value"]


def test_new_link_days_survive_superseded_disconnected_item_cleanup(
    tmp_path: Path, monkeypatch
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    _mock_hosted_link_client(monkeypatch)
    deleted_secrets = []
    monkeypatch.setattr(
        plaid_client, "delete_secret",
        lambda name, region_name=None: deleted_secrets.append(name),
    )

    with connect(db_path) as conn:
        _seed_plaid_item(conn, plaid_item_id="old-link-days")
        conn.execute(
            """
            UPDATE plaid_items
               SET institution_name = 'Link Days Bank', institution_id = 'ins-days',
                   status = 'disconnected', link_days_requested = 90
             WHERE plaid_item_id = 'old-link-days'
            """
        )
        conn.execute(
            """
            INSERT INTO accounts (
                id, plaid_item_id, institution_name, account_type, is_active
            ) VALUES ('old-account', 'old-link-days', 'Link Days Bank', 'checking', 0)
            """
        )
        conn.commit()
        session = plaid_client.create_hosted_link_session(conn, user_id="user-days")
        result = plaid_client.complete_link_session(
            conn, user_id="user-days", link_token=session["link_token"]
        )
        old_item = conn.execute(
            "SELECT 1 FROM plaid_items WHERE plaid_item_id = 'old-link-days'"
        ).fetchone()
        old_account = conn.execute(
            "SELECT plaid_item_id, is_active FROM accounts WHERE id = 'old-account'"
        ).fetchone()
        new_item = conn.execute(
            "SELECT link_days_requested FROM plaid_items WHERE plaid_item_id = 'item-link-days'"
        ).fetchone()

    assert old_item is None
    assert old_account["plaid_item_id"] is None
    assert old_account["is_active"] == 0
    assert new_item["link_days_requested"] == 730
    assert result["link_days_requested"] == 730
    assert deleted_secrets == ["secret/token"]


def _install_fake_plaid_sdk(monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    import sys
    import types

    captured: dict[str, object] = {}

    class _Environment:
        Production = "https://production.plaid.example"
        Sandbox = "https://sandbox.plaid.example"

    class _Configuration:
        def __init__(self, **kwargs) -> None:
            captured["configuration_kwargs"] = kwargs
            self.host = kwargs["host"]

    class _ApiClient:
        def __init__(self, configuration) -> None:
            captured["api_client_configuration"] = configuration
            self.configuration = configuration

    class _PlaidApi:
        def __init__(self, api_client) -> None:
            captured["plaid_api_client"] = api_client
            self.api_client = api_client

    plaid_module = types.ModuleType("plaid")
    plaid_module.ApiClient = _ApiClient
    plaid_module.Configuration = _Configuration
    plaid_module.Environment = _Environment
    plaid_api_package = types.ModuleType("plaid.api")
    plaid_api_module = types.ModuleType("plaid.api.plaid_api")
    plaid_api_module.PlaidApi = _PlaidApi
    plaid_api_package.plaid_api = plaid_api_module
    plaid_module.api = plaid_api_package

    monkeypatch.setitem(sys.modules, "plaid", plaid_module)
    monkeypatch.setitem(sys.modules, "plaid.api", plaid_api_package)
    monkeypatch.setitem(sys.modules, "plaid.api.plaid_api", plaid_api_module)
    monkeypatch.setattr(plaid_client, "_has_plaid_sdk", lambda: True)
    monkeypatch.setenv("PLAID_CLIENT_ID", "client-id-test")
    monkeypatch.setenv("PLAID_SECRET", "secret-test")
    return captured


def test_create_plaid_api_client_base_url_overrides_production_env(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _install_fake_plaid_sdk(monkeypatch)
    monkeypatch.setenv("PLAID_ENV", "production")
    monkeypatch.setenv("PLAID_BASE_URL", "http://127.0.0.1:9999/plaid")

    client = plaid_client._create_plaid_api_client()

    kwargs = captured["configuration_kwargs"]
    assert kwargs["host"] == "http://127.0.0.1:9999/plaid"
    assert kwargs["host"] != "https://production.plaid.example"
    assert kwargs["api_key"] == {"clientId": "client-id-test", "secret": "secret-test"}
    assert client.api_client.configuration.host == "http://127.0.0.1:9999/plaid"
    assert captured["api_client_configuration"].host == "http://127.0.0.1:9999/plaid"


def test_create_plaid_api_client_base_url_overrides_unsupported_env(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _install_fake_plaid_sdk(monkeypatch)
    monkeypatch.setenv("PLAID_ENV", "not-a-real-env")
    monkeypatch.setenv("PLAID_BASE_URL", "http://127.0.0.1:9999/plaid")

    plaid_client._create_plaid_api_client()

    assert captured["configuration_kwargs"]["host"] == "http://127.0.0.1:9999/plaid"


@pytest.mark.parametrize("base_url", [None, ""])
def test_create_plaid_api_client_uses_environment_host_without_base_url(
    monkeypatch: pytest.MonkeyPatch,
    base_url: str | None,
) -> None:
    captured = _install_fake_plaid_sdk(monkeypatch)
    monkeypatch.setenv("PLAID_ENV", "sandbox")
    if base_url is None:
        monkeypatch.delenv("PLAID_BASE_URL", raising=False)
    else:
        monkeypatch.setenv("PLAID_BASE_URL", base_url)

    plaid_client._create_plaid_api_client()

    assert captured["configuration_kwargs"]["host"] == "https://sandbox.plaid.example"


def test_create_plaid_api_client_unsupported_env_without_base_url_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_fake_plaid_sdk(monkeypatch)
    monkeypatch.setenv("PLAID_ENV", "not-a-real-env")
    monkeypatch.delenv("PLAID_BASE_URL", raising=False)

    with pytest.raises(plaid_client.PlaidUnavailableError, match="Unsupported PLAID_ENV"):
        plaid_client._create_plaid_api_client()


def test_create_plaid_api_client_requires_sdk_even_with_base_url(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _install_fake_plaid_sdk(monkeypatch)
    monkeypatch.setattr(plaid_client, "_has_plaid_sdk", lambda: False)
    monkeypatch.setenv("PLAID_ENV", "production")
    monkeypatch.setenv("PLAID_BASE_URL", "http://127.0.0.1:9999/plaid")

    with pytest.raises(plaid_client.PlaidUnavailableError, match="plaid-python not installed"):
        plaid_client._create_plaid_api_client()
    assert "configuration_kwargs" not in captured


def test_create_plaid_api_client_requires_env_even_with_base_url(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _install_fake_plaid_sdk(monkeypatch)
    monkeypatch.setenv("PLAID_ENV", "production")
    monkeypatch.setenv("PLAID_BASE_URL", "http://127.0.0.1:9999/plaid")
    monkeypatch.delenv("PLAID_SECRET", raising=False)

    with pytest.raises(plaid_client.PlaidUnavailableError, match="Missing env: PLAID_SECRET"):
        plaid_client._create_plaid_api_client()
    assert "configuration_kwargs" not in captured
