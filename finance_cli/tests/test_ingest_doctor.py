from __future__ import annotations

from dataclasses import replace
import io
import socket
import urllib.error

import pytest

from finance_cli import ai_client
from finance_cli.commands import ingest
from finance_cli.db import connect, initialize_database
from finance_cli.user_rules import UserRules


@pytest.mark.parametrize(
    "provider,status,body,code,suggestion",
    [
        ("openai", 429, '{"error":{"code":"insufficient_quota"}}', "insufficient_quota", None),
        ("claude", 400, "Your credit balance is too low", "insufficient_quota", None),
        ("openai", 401, "Unauthorized", "invalid_key", None),
        ("claude", 400, "Workspace-scoped key requires anthropic-workspace-id header", "workspace_header_required", None),
        ("openai", 404, '{"error":{"code":"model_not_found"}}', "model_not_found", None),
        ("openai", 400, '{"error":{"code":"unsupported_parameter","param":"temperature"}}', "unsupported_parameter(temperature)", "--omit temperature"),
        ("openai", 400, "Unsupported parameter: 'max_tokens'", "unsupported_parameter(max_tokens)", "--max-tokens-param max_completion_tokens"),
        ("claude", 400, "Unsupported parameter: 'top_k'", "http_error", None),
        ("openai", 429, "Rate limit reached", "rate_limited", None),
        ("openai", 400, "temperature must be between 0 and 2", "http_error", None),
        ("openai", 503, "Service unavailable", "http_error", None),
    ],
)
def test_error_classification_table(monkeypatch, provider, status, body, code, suggestion) -> None:
    def fail(request, timeout):
        raise urllib.error.HTTPError(
            request.full_url, status, "Provider failure", None, io.BytesIO(body.encode()),
        )

    monkeypatch.setattr(ai_client.urllib.request, "urlopen", fail)
    with pytest.raises(ai_client.AIProviderError) as caught:
        ai_client._send_json_request(
            "https://example.invalid/api", payload={}, headers={}, timeout=1,
            provider_label=provider, provider=provider, model="test-model",
        )
    error = caught.value
    assert isinstance(error, RuntimeError)
    assert error.status == status
    assert error.code == code
    assert error.provider == provider
    assert error.model == "test-model"
    assert body in error.message
    assert error.next_step
    if suggestion:
        assert suggestion in error.catalog_suggestion
        assert "--commit" not in error.catalog_suggestion
        assert error.catalog_suggestion in str(error)
    else:
        assert error.catalog_suggestion is None


def test_error_classification_reads_catalog(monkeypatch) -> None:
    monkeypatch.setattr(ai_client, "get_error_signatures", lambda: [
        {"provider": "openai", "status": 402, "body_contains": "credits depleted", "code": "insufficient_quota"},
    ])
    assert ai_client._provider_error_code(402, "CREDITS DEPLETED", "openai") == "insufficient_quota"
    assert ai_client._provider_error_code(402, "CREDITS DEPLETED", "claude") == "http_error"


def _rules(provider="openai", *, allowed=("claude", "openai")) -> UserRules:
    parser = {"provider": provider, "profile": "transcription", "provider_order": ["claude", "openai"]}
    if provider != "auto":
        parser["model"] = "gpt-6-luna" if provider == "openai" else "claude-haiku-5-5"
    return UserRules(
        keyword_rules=[], split_rules=[], category_overrides=[], category_aliases={},
        income_sources={}, ai_categorizer={}, ai_parser=parser,
        egress={"allowed_providers": list(allowed)},
    )


@pytest.fixture
def doctor_conn(tmp_path, monkeypatch):
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_WORKSPACE_ID", raising=False)
    initialize_database(db_path)
    monkeypatch.setattr(ingest, "_doctor_module_available", lambda *args: True)
    with connect(db_path) as conn:
        yield conn


def test_configured_provider_checked(doctor_conn, monkeypatch) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    result = ingest.run_ingest_doctor(doctor_conn, rules=_rules(), no_probe=True)
    assert result["ready"] is False
    assert result["provider"] == "openai"
    assert result["config_source"] == "rules"
    selected = next(row for row in result["backends"] if row.get("provider") == "openai")
    assert next(row for row in selected["checks"] if row["id"] == "api_key")["status"] == "FAIL"
    assert "test-anthropic-key" not in str(result)


def test_no_probe_offline(doctor_conn, monkeypatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-openai-key")
    calls = []

    def forbidden(*args, **kwargs):
        calls.append("network")
        raise AssertionError("offline preflight must not use the network")

    monkeypatch.setattr(socket, "socket", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    monkeypatch.setattr(ai_client, "send_request", forbidden)
    before = doctor_conn.execute("SELECT COUNT(*) FROM cost_ledger").fetchone()[0]
    result = ingest.run_ingest_doctor(doctor_conn, rules=_rules(), no_probe=True)
    assert calls == []
    assert result["ready"] is True
    assert {tool["id"] for tool in result["pdf_tools"]} == {"pdfplumber", "pypdf"}
    assert "test-openai-key" not in str(result)
    assert doctor_conn.execute("SELECT COUNT(*) FROM cost_ledger").fetchone()[0] == before


def test_auto_respects_allowed_providers(doctor_conn, monkeypatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-openai-key")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    result = ingest.run_ingest_doctor(
        doctor_conn, rules=_rules("auto", allowed=("openai",)), no_probe=True,
    )
    assert result["ready"] is True
    assert result["provider"] == "openai"
    assert result["recommended"]["provider"] == "openai"


def test_recommends_first_healthy_small_tier_backend(doctor_conn, monkeypatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-openai-key")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    calls = []

    def probe(provider, **kwargs):
        calls.append((provider, kwargs))
        return "OK", {"input_tokens": 1, "output_tokens": 1}

    monkeypatch.setattr(ai_client, "send_request", probe)
    rules = _rules()
    rules.ai_parser["model"] = "gpt-4.1"
    result = ingest.run_ingest_doctor(doctor_conn, rules=rules)
    first = result["backends"][0]
    assert first["healthy"] is True
    assert first["tier"] == "standard"
    assert result["recommended"]["provider"] == "claude"
    assert result["recommended"]["model"] == "claude-haiku-5-5"
    assert [(provider, kwargs["model"]) for provider, kwargs in calls] == [("openai", "gpt-4.1")]
    assert all(kwargs["max_tokens"] == 8 for _, kwargs in calls)
    rows = doctor_conn.execute(
        "SELECT output_tokens FROM cost_ledger WHERE operation = 'ingest_doctor'",
    ).fetchall()
    assert rows
    assert all(0 <= row["output_tokens"] <= 8 for row in rows)


def test_standard_anthropic_key_does_not_imply_workspace_header(doctor_conn, monkeypatch) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-api03-test-key")
    result = ingest.run_ingest_doctor(
        doctor_conn, rules=_rules("claude"), no_probe=True,
    )
    backend = next(row for row in result["backends"] if row.get("provider") == "claude")
    workspace = next(row for row in backend["checks"] if row["id"] == "workspace_header")
    assert workspace["status"] != "FAIL"
    assert result["ready"] is True


def test_probe_error_recommends_healthy_alternate(doctor_conn, monkeypatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-openai-key")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")

    def probe(provider, **kwargs):
        if provider == "openai":
            raise ai_client.AIProviderError(
                429, "insufficient_quota", "Credits exhausted",
                provider=provider, model=kwargs["model"],
            )
        return "OK", {"input_tokens": 1, "output_tokens": 1}

    monkeypatch.setattr(ai_client, "send_request", probe)
    result = ingest.run_ingest_doctor(doctor_conn, rules=_rules())
    assert result["ready"] is False
    assert result["recommended"]["provider"] == "claude"
    backend = next(row for row in result["backends"] if row.get("provider") == "openai")
    diagnostic = next(row for row in backend["checks"] if row["id"] == "probe")
    assert diagnostic["code"] == "insufficient_quota"
    assert diagnostic["next_step"]


def test_live_workspace_header_failure_has_remediation(doctor_conn, monkeypatch) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-api03-example")

    def probe(provider, **kwargs):
        raise ai_client.AIProviderError(
            400, "workspace_header_required", "Missing anthropic-workspace-id",
            provider=provider, model=kwargs["model"],
        )

    monkeypatch.setattr(ai_client, "send_request", probe)
    result = ingest.run_ingest_doctor(doctor_conn, rules=_rules("claude"))
    assert result["ready"] is False
    backend = next(row for row in result["backends"] if row.get("provider") == "claude")
    diagnostic = next(row for row in backend["checks"] if row["id"] == "probe")
    assert diagnostic["status"] == "FAIL"
    assert diagnostic["code"] == "workspace_header_required"
    assert "ANTHROPIC_WORKSPACE_ID" in diagnostic["next_step"]
    assert doctor_conn.execute("SELECT COUNT(*) FROM cost_ledger").fetchone()[0] == 0


def test_redacted_egress_blocks_probe(doctor_conn, monkeypatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-openai-key")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    calls = []

    def forbidden(*args, **kwargs):
        calls.append("probe")
        raise AssertionError("redacted egress must not send a provider probe")

    monkeypatch.setattr(ai_client, "send_request", forbidden)
    result = ingest.run_ingest_doctor(
        doctor_conn, rules=_rules(), ai_egress_mode="redacted",
    )
    assert calls == []
    assert result["ready"] is False
    assert result["recommended"] is None
    assert result["ai_egress_mode"] == "redacted"
    for backend in result["backends"]:
        check = next(row for row in backend["checks"] if row["id"] == "ai_egress_mode")
        assert check["status"] == "FAIL"
        assert "full" in check["next_step"]
    assert doctor_conn.execute("SELECT COUNT(*) FROM cost_ledger").fetchone()[0] == 0


@pytest.mark.parametrize("no_probe", [False, True])
@pytest.mark.parametrize(
    "parser,allowed,check_id,message",
    [
        ({"provider": "auto"}, [], "egress_provider", "No AI provider allowed"),
        ({"provider": "auto"}, ["anthropic"], "egress_provider", "No AI provider allowed"),
        ({"model": "unknown-model"}, ["openai"], "ai_config", "AI provider is required"),
        ({"provider": "openai", "max_tokens": -1}, ["openai"], "ai_config", "max_tokens"),
        (
            {"provider": "openai", "confidence_warn": 0.2, "confidence_block": 0.9},
            ["openai"], "ai_config", "confidence thresholds",
        ),
    ],
)
def test_invalid_runtime_config_returns_diagnostic(
    doctor_conn, monkeypatch, parser, allowed, check_id, message, no_probe,
) -> None:
    rules = replace(_rules(allowed=allowed), ai_parser=parser)

    def forbidden(*args, **kwargs):
        raise AssertionError("invalid configuration must not probe")

    monkeypatch.setattr(ai_client, "send_request", forbidden)
    result = ingest.run_ingest_doctor(doctor_conn, rules=rules, no_probe=no_probe)
    assert result["ready"] is False
    assert result["recommended"] is None
    diagnostic = next(row for row in result["backends"][0]["checks"] if row["id"] == check_id)
    assert diagnostic["status"] == "FAIL"
    assert message in diagnostic["detail"]
    assert "rules.yaml" in diagnostic["next_step"]
    assert {row["id"] for row in result["pdf_tools"]} == {"pdfplumber", "pypdf"}
    assert doctor_conn.execute("SELECT COUNT(*) FROM cost_ledger").fetchone()[0] == 0


@pytest.mark.parametrize(
    "config,message",
    [
        ("ai_parser: invalid\n", "ai_parser must be a mapping"),
        ("egress: invalid\n", "egress must be a mapping"),
    ],
)
def test_invalid_rules_schema_returns_diagnostic(doctor_conn, tmp_path, config, message) -> None:
    rules_path = tmp_path / "invalid-rules.yaml"
    rules_path.write_text(config, encoding="utf-8")
    result = ingest.run_ingest_doctor(doctor_conn, rules_path=rules_path, no_probe=True)
    assert result["ready"] is False
    diagnostic = next(row for row in result["backends"][0]["checks"] if row["id"] == "ai_config")
    assert diagnostic["status"] == "FAIL"
    assert message in diagnostic["detail"]


def test_live_probe_only_checks_selected_provider_model(doctor_conn, monkeypatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-openai-key")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    calls = []

    def probe(provider, **kwargs):
        calls.append((provider, kwargs["model"]))
        return "OK", {"input_tokens": 1, "output_tokens": 1}

    monkeypatch.setattr(ai_client, "send_request", probe)
    result = ingest.run_ingest_doctor(
        doctor_conn, provider="openai", model="gpt-4.1-mini", rules=_rules("claude"),
    )
    assert result["ready"] is True
    assert calls == [("openai", "gpt-4.1-mini")]
    for backend in result["backends"]:
        if backend["backend"] == "ai" and backend["model"] != "gpt-4.1-mini":
            diagnostic = next(row for row in backend["checks"] if row["id"] == "probe")
            assert diagnostic["status"] == "SKIP"
            assert "selected" in diagnostic["why"]
    assert doctor_conn.execute(
        "SELECT COUNT(*) FROM cost_ledger WHERE operation = 'ingest_doctor'",
    ).fetchone()[0] == 1
