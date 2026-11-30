"""Stripe client in a hosted private runtime: the env key is an egress handle, the API base is the egress relay."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
import stripe

from finance_cli import crypto_envelope, stripe_client
from finance_cli.db import connect, initialize_database

_HANDLE = "cashnerd-egress-stripe-abc123"
_USER_ID = "user-1"
_VAULT_REF = crypto_envelope.format_vault_ref(_USER_ID, "stripe", "secret_key")

_BODIES = {
    "/v1/balance": {
        "object": "balance",
        "livemode": False,
        "available": [{"amount": 500, "currency": "usd"}],
        "pending": [{"amount": 120, "currency": "usd"}],
    },
    "/v1/account": {"id": "acct_egress", "object": "account", "business_profile": {"name": "Egress Co"}},
}


@pytest.fixture
def egress_edge():
    """Loopback stand-in for the edge relay; records every request the Stripe SDK makes."""
    seen: list[dict[str, str]] = []

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 - http.server API
            path = self.path.split("?", 1)[0]
            seen.append({"path": path, "authorization": self.headers.get("Authorization", "")})
            payload = json.dumps(
                _BODIES.get(path.removeprefix("/egress/stripe"), {"object": "list", "data": [], "has_more": False})
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/egress/stripe", seen
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture
def hosted_runtime(monkeypatch, egress_edge):
    base, seen = egress_edge
    monkeypatch.delenv("FINANCE_CLI_PROVIDERS_ENABLED", raising=False)
    monkeypatch.delenv("STRIPE_API_KEY", raising=False)
    monkeypatch.setenv("STRIPE_SECRET_KEY", _HANDLE)
    monkeypatch.setenv("STRIPE_API_BASE", base)
    # Module-level SDK config is process-global; restore it after the test.
    monkeypatch.setattr(stripe, "api_key", None)
    monkeypatch.setattr(stripe, "api_base", stripe.DEFAULT_API_BASE)

    def _providers_enc_is_server_only(*args, **kwargs):
        raise AssertionError("providers.enc was read inside the hosted runtime")

    monkeypatch.setattr(crypto_envelope, "get_provider_secret", _providers_enc_is_server_only)
    monkeypatch.setattr(crypto_envelope, "set_provider_secret", _providers_enc_is_server_only)
    return seen


def _seed_connection(conn, api_key_ref: str = _VAULT_REF) -> None:
    conn.execute(
        """
        INSERT INTO stripe_connections (id, account_id, account_name, api_key_ref, status)
        VALUES ('default', 'acct_egress', 'Egress Co', ?, 'active')
        """,
        (api_key_ref,),
    )
    conn.commit()


def test_balance_status_sends_handle_to_egress_base_without_reading_providers_enc(
    tmp_path: Path, hosted_runtime
) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        _seed_connection(conn)
        assert stripe_client.config_status(conn, user_id=_USER_ID).configured is True
        result = stripe_client.balance_status(conn, user_id=_USER_ID)

    assert result == {"available_cents": 500, "pending_cents": 120}
    assert hosted_runtime == [
        {"path": "/egress/stripe/v1/balance", "authorization": f"Bearer {_HANDLE}"},
    ]


def test_read_client_probes_use_handle_and_egress_base(tmp_path: Path, hosted_runtime) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        _seed_connection(conn)
        stripe_client.key_read_status(conn, user_id=_USER_ID)

    assert hosted_runtime, "key_read_status made no Stripe request"
    assert {call["authorization"] for call in hosted_runtime} == {f"Bearer {_HANDLE}"}
    assert all(call["path"].startswith("/egress/stripe/v1/") for call in hosted_runtime)


def test_link_connection_records_the_user_vault_ref_not_the_handle(tmp_path: Path, hosted_runtime) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)

    with connect(db_path) as conn:
        result = stripe_client.link_connection(conn, user_id=_USER_ID)
        stored = conn.execute("SELECT api_key_ref FROM stripe_connections").fetchone()

    assert result["stripe_account_id"] == "acct_egress"
    assert result["api_key_ref"] == _VAULT_REF
    assert stored["api_key_ref"] == _VAULT_REF
    assert hosted_runtime == [
        {"path": "/egress/stripe/v1/account", "authorization": f"Bearer {_HANDLE}"},
    ]
