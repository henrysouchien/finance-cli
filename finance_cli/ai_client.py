"""Shared HTTP client helpers for platform AI providers."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from typing import Any

from .ai_model_catalog import (
    build_provider_request,
    catalog_suggestion_for_error,
    get_error_signatures,
    unsupported_parameter_for_error,
)

DEFAULT_MODELS = {
    "openai": "gpt-6-luna",
    "claude": "claude-haiku-5-5",
}
API_KEY_ENV_VARS = {
    "openai": "OPENAI_API_KEY",
    "claude": "ANTHROPIC_API_KEY",
}


class AIProviderError(RuntimeError):
    """Provider failure with stable diagnostics for ingest and existing handlers."""

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        *,
        provider: str = "",
        model: str = "",
        catalog_suggestion: str | None = None,
    ) -> None:
        self.status = status
        self.code = code
        self.message = message
        self.provider = provider
        self.model = model
        self.catalog_suggestion = catalog_suggestion
        if code.startswith("unsupported_parameter"):
            self.next_step = catalog_suggestion or "Check the model's supported request parameters."
        else:
            self.next_step = {
                "insufficient_quota": f"Add provider billing credits, or run: finance_cli ingest doctor --provider {'openai' if provider == 'claude' else 'claude'}",
                "invalid_key": f"Check {API_KEY_ENV_VARS.get(provider, 'the provider API key')} and rerun finance_cli ingest doctor.",
                "workspace_header_required": "Set ANTHROPIC_WORKSPACE_ID for this workspace-scoped key and rerun finance_cli ingest doctor.",
                "model_not_found": "Choose an available model with finance_cli ingest models list, then rerun finance_cli ingest doctor.",
                "rate_limited": "Wait for the provider rate limit to reset before retrying.",
            }.get(code, "Review the provider error and rerun finance_cli ingest doctor.")
        detail = f"{message} catalog_suggestion: {catalog_suggestion}" if catalog_suggestion else message
        super().__init__(detail)


def _provider_error_code(status: int, body: str, provider: str) -> str:
    """Use catalog signatures first, with status/body fallbacks for common APIs."""
    text = body.lower()
    param = unsupported_parameter_for_error(body)
    for signature in get_error_signatures():
        if signature.get("provider") not in (None, "", provider):
            continue
        if signature.get("status") not in (None, status):
            continue
        contains = signature.get("body_contains")
        if not contains or str(contains).lower() not in text:
            continue
        code = str(signature.get("code") or "http_error")
        if code == "unsupported_parameter":
            if param:
                return f"unsupported_parameter({param})"
            continue
        return code
    if any(marker in text for marker in (
        "insufficient_quota", "exceeded your current quota", "credit balance",
        "insufficient credits", "billing_hard_limit", "quota exceeded",
    )):
        return "insufficient_quota"
    if status == 401 or any(marker in text for marker in (
        "invalid_api_key", "invalid api key", "incorrect api key", "authentication_error",
    )):
        return "invalid_key"
    if status == 400 and "workspace" in text and any(
        marker in text for marker in ("header", "required", "missing", "scoped")
    ):
        return "workspace_header_required"
    if "model_not_found" in text or (status == 404 and "model" in text):
        return "model_not_found"
    if status == 400 and param:
        return f"unsupported_parameter({param})"
    if status == 429:
        return "rate_limited"
    return "http_error"


def default_model(provider: str) -> str:
    provider_name = str(provider or "").strip().lower()
    model = DEFAULT_MODELS.get(provider_name)
    if model:
        return model
    raise ValueError(f"Unsupported AI provider '{provider}'")


def resolve_api_key(provider: str, *, api_key: str | None = None) -> str:
    provider_name = str(provider or "").strip().lower()
    env_var = API_KEY_ENV_VARS.get(provider_name)
    if not env_var:
        raise ValueError(f"Unsupported AI provider '{provider}'")

    explicit_key = str(api_key or "").strip()
    if explicit_key:
        return explicit_key

    env_key = str(os.getenv(env_var) or "").strip()
    if env_key:
        return env_key

    raise ValueError(f"{env_var} is not set")


def _to_usage_int(value: Any) -> int:
    try:
        return max(int(value or 0), 0)
    except (TypeError, ValueError):
        return 0


def _parse_openai_response(body: dict[str, Any]) -> tuple[str, dict[str, int]]:
    choices = body.get("choices") or []
    if not choices:
        raise RuntimeError("OpenAI API returned no choices")

    usage = body.get("usage")
    usage_map = usage if isinstance(usage, dict) else {}
    message = choices[0].get("message") or {}
    content = message.get("content")
    if isinstance(content, str):
        return content, {
            "input_tokens": _to_usage_int(usage_map.get("prompt_tokens")),
            "output_tokens": _to_usage_int(usage_map.get("completion_tokens")),
        }
    if isinstance(content, list):
        parts = [str(item.get("text", "")) for item in content if isinstance(item, dict)]
        return "".join(parts), {
            "input_tokens": _to_usage_int(usage_map.get("prompt_tokens")),
            "output_tokens": _to_usage_int(usage_map.get("completion_tokens")),
        }
    raise RuntimeError("OpenAI API returned unexpected content format")


def _parse_claude_response(body: dict[str, Any]) -> tuple[str, dict[str, int]]:
    content = body.get("content") or []
    usage = body.get("usage")
    usage_map = usage if isinstance(usage, dict) else {}
    if isinstance(content, list):
        parts = [str(item.get("text", "")) for item in content if isinstance(item, dict)]
        if parts:
            return "".join(parts), {
                "input_tokens": _to_usage_int(usage_map.get("input_tokens")),
                "output_tokens": _to_usage_int(usage_map.get("output_tokens")),
            }
    raise RuntimeError("Anthropic API returned unexpected content format")


def _send_json_request(
    url: str,
    *,
    payload: dict[str, Any],
    headers: dict[str, str],
    timeout: int,
    provider_label: str,
    provider: str = "",
    model: str = "",
) -> dict[str, Any]:
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
        headers=headers,
    )

    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="ignore")
        message = f"{provider_label} API error: {detail or exc.reason}"
        status = int(exc.code)
        code = _provider_error_code(status, detail or str(exc.reason), provider)
        suggestion = None
        if code.startswith("unsupported_parameter") and provider and model:
            suggestion = catalog_suggestion_for_error(provider, model, detail)
        raise AIProviderError(
            status,
            code,
            message,
            provider=provider,
            model=model,
            catalog_suggestion=suggestion,
        ) from exc

    if not isinstance(body, dict):
        raise RuntimeError(f"{provider_label} API returned unexpected response format")
    return body


def send_request(
    provider: str,
    *,
    system_prompt: str,
    user_prompt: str,
    model: str,
    max_tokens: int | None = None,
    temperature: int | float = 0,
    timeout: int = 120,
    api_key: str | None = None,
) -> tuple[str, dict[str, int]]:
    provider_name = str(provider or "").strip().lower()
    endpoint, payload, headers, provider_label = build_provider_request(
        provider_name,
        system_prompt=system_prompt,
        user_prompt=user_prompt,
        model=model,
        max_tokens=max_tokens,
        temperature=temperature,
        api_key=api_key,
    )
    body = _send_json_request(
        endpoint,
        payload=payload,
        headers=headers,
        timeout=timeout,
        provider_label=provider_label,
        provider=provider_name,
        model=model,
    )
    if provider_name == "openai":
        return _parse_openai_response(body)
    if provider_name == "claude":
        return _parse_claude_response(body)
    raise ValueError(f"Unsupported AI provider '{provider}'")


__all__ = [
    "AIProviderError",
    "API_KEY_ENV_VARS",
    "DEFAULT_MODELS",
    "default_model",
    "resolve_api_key",
    "send_request",
]
