from __future__ import annotations

import json
from argparse import Namespace
from pathlib import Path

import pytest

from finance_cli import ai_client, db as db_module
from finance_cli.ai_client import send_request
from finance_cli.ai_model_catalog import catalog_suggestion_for_error, resolve_model_entry
from finance_cli.commands.ingest import handle_ingest_models_add
from finance_cli.cost_tracking import inspect_model_pricing
from finance_cli.db import connect, initialize_database


class _FakeResponse:
    def __init__(self, body: dict[str, object]) -> None:
        self._body = json.dumps(body).encode("utf-8")

    def read(self) -> bytes:
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        return False


def test_longest_prefix_wins() -> None:
    cases = [
        ("openai", "gpt-6.1-sol", "gpt-6.1-sol"),
        ("openai", "gpt-6.1-sol-2026-01", "gpt-6.1-sol"),
        ("openai", "gpt-6-luna", "gpt-6-luna"),
        ("openai", "gpt-6-luna-2026-01", "gpt-6-luna"),
        ("openai", "gpt-6-preview", "gpt-6"),
        ("openai", "gpt-4.1-mini", "gpt-4.1-mini"),
        ("openai", "gpt-4o-mini", "gpt-4o-mini"),
        ("claude", "claude-sonnet-4-5-20250929", "claude-sonnet-4-5"),
        ("claude", "claude-sonnet-4-6", "claude-sonnet-4-6"),
        ("claude", "claude-sonnet-4-20250514", "claude-sonnet-4"),
    ]
    for provider, model, expected_prefix in cases:
        entry = resolve_model_entry(provider, model, overlay_models=[])
        assert entry.matched_prefix == expected_prefix, (provider, model)
    # Transport inherited/resolved from the winning entries.
    sol = resolve_model_entry("openai", "gpt-6.1-sol", overlay_models=[])
    assert sol.omit_params == ("temperature",)
    assert sol.max_tokens_param == "max_completion_tokens"
    generic = resolve_model_entry("openai", "gpt-6-preview", overlay_models=[])
    assert generic.omit_params == ("temperature",)
    assert generic.max_tokens_param == "max_completion_tokens"
    assert generic.unpriced is True


def test_settings_overlay_precedence(tmp_path: Path) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    overlay = [
        {
            "provider": "openai",
            "prefix": "gpt-4o-mini",
            "tier": "flagship",
            "pricing": {"in": 999, "out": 888, "cache_w": 0, "cache_r": 0},
            "pricing_source": "https://example.com/pricing",
            "verified_on": "2026-10-20",
        },
        {
            "provider": "openai",
            "prefix": "gpt-7",
            "omit": ["temperature"],
            "max_tokens_param": "max_completion_tokens",
        },
    ]
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO settings (key, value) VALUES (?, ?)",
            ("ai_parser.models", json.dumps(overlay)),
        )
        conn.commit()
        entry = resolve_model_entry("openai", "gpt-4o-mini", conn=conn)
        assert entry.source == "settings_overlay"
        assert entry.matched_prefix == "gpt-4o-mini"
        assert entry.tier == "flagship"
        assert entry.pricing == {"in": 999, "out": 888, "cache_w": 0, "cache_r": 0}
        assert entry.pricing_verified is True
        new_entry = resolve_model_entry("openai", "gpt-7-preview", conn=conn)
        assert new_entry.source == "settings_overlay"
        assert new_entry.matched_prefix == "gpt-7"
        assert new_entry.omit_params == ("temperature",)
        assert new_entry.max_tokens_param == "max_completion_tokens"
    # Direct overlay_models argument also wins over packaged defaults.
    direct = resolve_model_entry("openai", "gpt-4o-mini", overlay_models=overlay)
    assert direct.source == "settings_overlay"
    assert direct.pricing is not None and direct.pricing["in"] == 999
    # Same-prefix partial overlays merge on top of the packaged entry.
    claude_partial = resolve_model_entry(
        "claude",
        "claude-haiku-5-5",
        overlay_models=[
            {"provider": "claude", "prefix": "claude-haiku-5-5", "max_tokens_param": "max_tokens"}
        ],
    )
    assert claude_partial.source == "settings_overlay"
    assert claude_partial.omit_params == ("temperature",)
    assert claude_partial.omit == ("temperature",)
    assert claude_partial.pricing == {"in": 100000, "out": 500000, "cache_w": 125000, "cache_r": 10000}
    assert claude_partial.pricing_verified is True
    mini_partial = resolve_model_entry(
        "openai",
        "gpt-4o-mini",
        overlay_models=[
            {"provider": "openai", "prefix": "gpt-4o-mini", "max_tokens_param": "max_completion_tokens"}
        ],
    )
    assert mini_partial.max_tokens_param == "max_completion_tokens"
    assert mini_partial.pricing == {"in": 150000, "out": 600000, "cache_w": 0, "cache_r": 0}
    assert mini_partial.pricing_verified is True
    unsourced = resolve_model_entry(
        "openai",
        "gpt-4o-mini",
        overlay_models=[
            {
                "provider": "openai",
                "prefix": "gpt-4o-mini",
                "pricing": {"in": 111, "out": 222, "cache_w": 0, "cache_r": 0},
            }
        ],
    )
    assert unsourced.pricing == {"in": 111, "out": 222, "cache_w": 0, "cache_r": 0}
    assert unsourced.pricing_source is None
    assert unsourced.verified_on is None
    assert unsourced.pricing_verified is False


def test_catalog_suggestion_only_on_unsupported_parameter() -> None:
    suggestion = catalog_suggestion_for_error(
        "claude",
        "claude-haiku-5-5",
        "Unsupported parameter: 'temperature' is not supported with this model",
    )
    assert suggestion is not None
    assert "--omit temperature" in suggestion
    assert "--commit" not in suggestion
    assert catalog_suggestion_for_error("openai", "gpt-4o-mini", "max_tokens is too large: 50000") is None
    assert catalog_suggestion_for_error("claude", "claude-haiku-5-5", "max_tokens: 100000 > 64000") is None


def test_payload_matches_legacy_golden(monkeypatch) -> None:
    captured: dict[str, object] = {}
    calls: list[dict[str, object]] = []

    def _fake_urlopen(req, timeout: int):
        headers = {k.lower(): v for k, v in req.header_items()}
        payload = json.loads(req.data.decode("utf-8"))
        call = {
            "url": req.full_url,
            "headers": headers,
            "payload": payload,
            "raw": req.data.decode("utf-8"),
        }
        calls.append(call)
        captured.update(call)
        if "anthropic" in req.full_url:
            return _FakeResponse(
                {"content": [{"text": "hello"}], "usage": {"input_tokens": 9, "output_tokens": 4}}
            )
        return _FakeResponse(
            {
                "choices": [{"message": {"content": "ok"}}],
                "usage": {"prompt_tokens": 12, "completion_tokens": 3},
            }
        )

    monkeypatch.setattr("finance_cli.ai_client.urllib.request.urlopen", _fake_urlopen)
    monkeypatch.delenv("ANTHROPIC_WORKSPACE_ID", raising=False)

    openai_messages = [
        {"role": "system", "content": "sys"},
        {"role": "user", "content": "user"},
    ]
    claude_messages = [{"role": "user", "content": "user"}]

    def _check(expected_url: str, expected_payload: dict, expected_headers: dict) -> None:
        assert captured["url"] == expected_url
        assert captured["payload"] == expected_payload
        # Byte-for-byte: re-serialised payload matches the wire bytes.
        assert captured["raw"] == json.dumps(expected_payload)
        for key, value in expected_headers.items():
            assert captured["headers"][key] == value  # type: ignore[index]

    calls.clear()
    send_request("openai", system_prompt="sys", user_prompt="user", model="gpt-4o-mini", max_tokens=1024, api_key="key")
    _check(
        "https://api.openai.com/v1/chat/completions",
        {"model": "gpt-4o-mini", "temperature": 0, "messages": openai_messages, "max_tokens": 1024},
        {"authorization": "Bearer key", "content-type": "application/json"},
    )

    for model in ("gpt-6.1-sol", "gpt-6-luna"):
        send_request("openai", system_prompt="sys", user_prompt="user", model=model, max_tokens=4096, api_key="key")
        _check(
            "https://api.openai.com/v1/chat/completions",
            {"model": model, "messages": openai_messages, "max_completion_tokens": 4096},
            {"authorization": "Bearer key"},
        )
        assert "temperature" not in captured["payload"]  # type: ignore[operator]

    send_request(
        "claude", system_prompt="sys", user_prompt="user",
        model="claude-sonnet-4-5-20250929", max_tokens=2048, api_key="key",
    )
    _check(
        "https://api.anthropic.com/v1/messages",
        {"model": "claude-sonnet-4-5-20250929", "temperature": 0, "system": "sys", "messages": claude_messages, "max_tokens": 2048},
        {"x-api-key": "key", "anthropic-version": "2023-06-01", "content-type": "application/json"},
    )
    assert "anthropic-workspace-id" not in captured["headers"]  # type: ignore[operator]

    for model in ("claude-opus-5-5", "claude-sonnet-5-5", "claude-haiku-5-5"):
        send_request("claude", system_prompt="sys", user_prompt="user", model=model, max_tokens=2048, api_key="key")
        _check(
            "https://api.anthropic.com/v1/messages",
            {"model": model, "system": "sys", "messages": claude_messages, "max_tokens": 2048},
            {"x-api-key": "key", "anthropic-version": "2023-06-01"},
        )
        assert "temperature" not in captured["payload"]  # type: ignore[operator]

    # Workspace header present only when the env var is set; max_tokens optional.
    monkeypatch.setenv("ANTHROPIC_WORKSPACE_ID", "ws_123")
    send_request("claude", system_prompt="sys", user_prompt="user", model="claude-haiku-5-5", max_tokens=2048, api_key="key")
    assert captured["headers"]["anthropic-workspace-id"] == "ws_123"  # type: ignore[index]

    monkeypatch.delenv("ANTHROPIC_WORKSPACE_ID", raising=False)
    send_request("claude", system_prompt="sys", user_prompt="user", model="claude-haiku-5-5", api_key="key")
    assert "anthropic-workspace-id" not in captured["headers"]  # type: ignore[operator]
    assert "max_tokens" not in captured["payload"]  # type: ignore[operator]
    assert captured["payload"] == {"model": "claude-haiku-5-5", "system": "sys", "messages": claude_messages}

    source = Path(ai_client.__file__).read_text(encoding="utf-8")
    assert 'startswith("gpt-6")' not in source
    assert "startswith('gpt-6')" not in source


def test_unpriced_flag() -> None:
    for provider, model in (("openai", "gpt-99-unknown"), ("claude", "claude-unknown")):
        entry = resolve_model_entry(provider, model, overlay_models=[])
        assert entry.unpriced is True
        assert entry.pricing_verified is False
        info = inspect_model_pricing(provider, model)
        # inspect may consult a local DB overlay; core flags for unknown stay.
        assert info["unpriced"] is True
        assert info["pricing_verified"] is False

    for provider, model in (
        ("openai", "gpt-6.1-sol"),
        ("claude", "claude-opus-5-5"),
        ("claude", "claude-sonnet-5-5"),
    ):
        entry = resolve_model_entry(provider, model, overlay_models=[])
        assert entry.unpriced is False
        assert entry.pricing_verified is False

    for provider, model in (
        ("openai", "gpt-6-luna"),
        ("claude", "claude-haiku-5-5"),
        ("claude", "claude-haiku-4-5"),
    ):
        entry = resolve_model_entry(provider, model, overlay_models=[])
        assert entry.unpriced is False
        assert entry.pricing_verified is True


def test_models_add_preview_then_commit(tmp_path, monkeypatch, capsys) -> None:
    db_path = tmp_path / "finance.db"
    initialize_database(db_path)
    fake_backup = tmp_path / "backup.db"
    fake_backup.write_bytes(b"backup")
    monkeypatch.setattr(
        db_module, "backup_database", lambda *, conn=None, db_path=None, destination=None: fake_backup
    )

    args = Namespace(
        provider="openai",
        prefix="gpt-7",
        omit=["temperature"],
        max_tokens_param="max_completion_tokens",
        tier=None,
        input_usd6=None,
        output_usd6=None,
        cache_write_usd6=None,
        cache_read_usd6=None,
        pricing_source=None,
        verified_on=None,
        reason=None,
        expect_plan=None,
        commit=False,
    )
    with connect(db_path) as conn:
        preview = handle_ingest_models_add(args, conn)
        print(json.dumps(preview["data"]))
        assert preview["data"]["dry_run"] is True
        plan_hash = preview["data"]["plan_hash"]
        next_cmd = preview["data"]["next"]
        assert "--omit temperature" in next_cmd
        assert "--max-tokens-param max_completion_tokens" in next_cmd
        assert f"--expect-plan {plan_hash}" in next_cmd
        assert conn.execute("SELECT COUNT(*) AS c FROM settings WHERE key = 'ai_parser.models'").fetchone()["c"] == 0
        assert conn.execute("SELECT COUNT(*) AS c FROM ledger_batches").fetchone()["c"] == 0

        args.commit = True
        with pytest.raises(ValueError, match="reason"):
            handle_ingest_models_add(args, conn)
        assert conn.execute("SELECT COUNT(*) AS c FROM settings WHERE key = 'ai_parser.models'").fetchone()["c"] == 0
        assert conn.execute("SELECT COUNT(*) AS c FROM ledger_batches").fetchone()["c"] == 0

        args.reason = "add gpt-7 transport rule"
        args.expect_plan = plan_hash
        committed = handle_ingest_models_add(args, conn)
        print(json.dumps(committed["data"]))
        assert committed["data"]["dry_run"] is False
        row = conn.execute("SELECT value FROM settings WHERE key = 'ai_parser.models'").fetchone()
        assert row is not None
        stored = json.loads(row["value"])
        assert any(e.get("prefix") == "gpt-7" for e in stored)
        assert conn.execute("SELECT COUNT(*) AS c FROM ledger_batches").fetchone()["c"] == 1
        resolved = resolve_model_entry("openai", "gpt-7-preview", conn=conn)
        assert resolved.matched_prefix == "gpt-7"
        assert resolved.omit_params == ("temperature",)
        assert resolved.max_tokens_param == "max_completion_tokens"
    out = capsys.readouterr().out
    assert "dry_run" in out


def test_catalog_suggestion_returns_none_for_non_catalog_unknown_param() -> None:
    from finance_cli.ai_model_catalog import catalog_suggestion_for_error
    assert catalog_suggestion_for_error("openai", "gpt-7", "Unknown parameter: 'top_p'") is None
    assert catalog_suggestion_for_error("openai", "gpt-7", "max_tokens is too large: 50000") is None
    assert catalog_suggestion_for_error("claude", "claude-haiku-5-5", "max_tokens: 100000 > 64000") is None
    sug = catalog_suggestion_for_error(
        "openai",
        "gpt-7",
        "Unsupported parameter: 'temperature' is not supported with this model",
    )
    assert sug is not None
    assert "--omit temperature" in sug


@pytest.mark.parametrize(
    "error_body",
    [
        "Unknown parameter: 'top_p'",
        "Unrecognized request argument: `top_p`",
        "Unsupported parameter: top_p",
        "'top_p' is not supported for this model",
        '{"error": {"code": "unsupported_parameter", "param": "top_p"}}',
        '{"type": "extra_forbidden", "param": "top_p"}',
        "extra_forbidden: custom_max_tokens",
    ],
)
def test_catalog_ignores_non_catalog_parameters_in_all_error_formats(error_body: str) -> None:
    from finance_cli.ai_model_catalog import unsupported_parameter_for_error

    assert unsupported_parameter_for_error(error_body) is None
    assert catalog_suggestion_for_error("openai", "gpt-7", error_body) is None


@pytest.mark.parametrize("param", ["temperature", "max_tokens", "max_completion_tokens"])
@pytest.mark.parametrize(
    "error_template",
    [
        "Unknown parameter: '{param}'",
        "'{param}' is not supported for this model",
        '{{"error": {{"code": "unsupported_parameter", "param": "{param}"}}}}',
    ],
)
def test_catalog_recognizes_only_supported_transport_parameters(
    param: str, error_template: str,
) -> None:
    from finance_cli.ai_model_catalog import unsupported_parameter_for_error

    assert unsupported_parameter_for_error(error_template.format(param=param)) == param
