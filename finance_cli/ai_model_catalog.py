"""Model catalog as data: packaged defaults plus DB ``settings`` overlay.

Single source for AI payload rules and pricing. Packaged YAML lives at
``finance_cli/data/ai_model_catalog.yaml``; per-user additions live in the
DB-resident ``settings`` key ``ai_parser.models`` and are written through
:func:`add_model_overlay` (ledger-guarded).
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Mapping, Sequence

import yaml

from .config import get_db_path

SETTINGS_KEY_AI_MODELS = "ai_parser.models"

_CATALOG_PATH = Path(__file__).resolve().parent / "data" / "ai_model_catalog.yaml"
_PRICING_KEYS = ("in", "out", "cache_w", "cache_r")


@dataclass(frozen=True)
class ModelCatalogEntry:
    provider: str
    model: str
    matched_prefix: str | None
    source: Literal["packaged", "settings_overlay", "unmatched"]
    omit_params: tuple[str, ...]
    max_tokens_param: str
    pricing: dict[str, int] | None
    pricing_source: str | None
    verified_on: str | None
    pricing_verified: bool
    unpriced: bool
    tier: str | None
    profiles: tuple[str, ...]

    @property
    def omit(self) -> tuple[str, ...]:
        return self.omit_params

    @property
    def prefix(self) -> str | None:
        return self.matched_prefix

    def to_dict(self) -> dict[str, Any]:
        return {
            "provider": self.provider,
            "model": self.model,
            "matched_prefix": self.matched_prefix,
            "prefix": self.matched_prefix,
            "source": self.source,
            "omit": list(self.omit_params),
            "omit_params": list(self.omit_params),
            "max_tokens_param": self.max_tokens_param,
            "pricing": dict(self.pricing) if self.pricing is not None else None,
            "pricing_source": self.pricing_source,
            "verified_on": self.verified_on,
            "pricing_verified": self.pricing_verified,
            "unpriced": self.unpriced,
            "tier": self.tier,
            "profiles": list(self.profiles),
        }


_PACKAGED_CATALOG_CACHE: dict[str, Any] | None = None


def load_packaged_catalog() -> dict[str, Any]:
    global _PACKAGED_CATALOG_CACHE
    if _PACKAGED_CATALOG_CACHE is None:
        parsed = yaml.safe_load(_CATALOG_PATH.read_text(encoding="utf-8")) or {}
        if not isinstance(parsed, dict):
            raise ValueError("ai_model_catalog.yaml root must be a mapping")
        _PACKAGED_CATALOG_CACHE = parsed
    return _PACKAGED_CATALOG_CACHE


def get_provider_config(provider: str) -> dict[str, Any] | None:
    providers = load_packaged_catalog().get("providers") or {}
    cfg = providers.get(str(provider or "").strip().lower())
    return dict(cfg) if isinstance(cfg, dict) else None


def get_catalog_defaults() -> dict[str, Any]:
    defaults = load_packaged_catalog().get("defaults") or {}
    return dict(defaults) if isinstance(defaults, dict) else {}


_VALID_CATALOG_PROVIDERS = frozenset({"claude", "openai"})


def _catalog_default_entries(profile: str) -> list[tuple[str, str]]:
    raw = get_catalog_defaults().get(profile) or []
    entries: list[tuple[str, str]] = []
    if isinstance(raw, Mapping):
        # Tolerate mapping form {provider: model}.
        raw = [{"provider": k, "model": v} for k, v in raw.items()]
    if not isinstance(raw, (list, tuple)):
        return entries
    for item in raw:
        if not isinstance(item, Mapping):
            continue
        prov = str(item.get("provider") or "").strip().lower()
        model = str(item.get("model") or "").strip()
        if prov and model:
            entries.append((prov, model))
    return entries


def resolve_transcription_default(
    provider: str | None = None,
    *,
    profile: str = "transcription",
    allowed_providers: Sequence[str] | None = None,
    provider_order: Sequence[str] | None = None,
) -> tuple[str, str]:
    """Return ``(provider, model)`` for the catalog default of ``profile``.

    With ``provider`` given, returns that provider's catalog default model.
    Without it, returns the first entry (ordered by ``provider_order`` when
    supplied, else catalog order) inside ``allowed_providers`` when supplied.
    """
    entries = _catalog_default_entries(str(profile or "transcription"))
    if provider_order:
        order = [str(p or "").strip().lower() for p in provider_order]
        entries = sorted(
            entries,
            key=lambda e: order.index(e[0]) if e[0] in order else len(order),
        )
    if allowed_providers is not None:
        allowed = {str(p or "").strip().lower() for p in allowed_providers}
        entries = [e for e in entries if e[0] in allowed and e[0] in _VALID_CATALOG_PROVIDERS]
    else:
        entries = [e for e in entries if e[0] in _VALID_CATALOG_PROVIDERS]
    if provider is not None and str(provider).strip() != "":
        wanted = str(provider).strip().lower()
        for prov, model in entries:
            if prov == wanted:
                return prov, model
        if allowed_providers is not None and wanted not in {
            str(p or "").strip().lower() for p in allowed_providers
        }:
            raise ValueError("No AI provider allowed by egress.allowed_providers")
        raise ValueError(f"Unsupported AI provider '{provider}'")
    if not entries:
        if allowed_providers is not None:
            raise ValueError("No AI provider allowed by egress.allowed_providers")
        raise ValueError(f"No catalog default for profile '{profile}'")
    return entries[0]


def get_error_signatures() -> list[dict[str, Any]]:
    sigs = load_packaged_catalog().get("error_signatures") or []
    return [dict(s) for s in sigs if isinstance(s, dict)]


def _packaged_models() -> list[dict[str, Any]]:
    models = load_packaged_catalog().get("models") or []
    return [dict(m) for m in models if isinstance(m, dict)]


def _parse_overlay_value(value: Any) -> list[dict[str, Any]]:
    if value is None:
        return []
    parsed: Any = value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", errors="ignore")
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return []
        try:
            parsed = json.loads(text)
        except (TypeError, ValueError):
            return []
    if isinstance(parsed, Mapping):
        parsed = parsed.get("models") or []
    if not isinstance(parsed, (list, tuple)):
        return []
    return [dict(item) for item in parsed if isinstance(item, Mapping)]


def _overlay_from_conn(conn: Any) -> list[dict[str, Any]]:
    try:
        row = conn.execute(
            "SELECT value FROM settings WHERE key = ?", (SETTINGS_KEY_AI_MODELS,)
        ).fetchone()
    except Exception:
        return []
    if row is None:
        return []
    try:
        value = row["value"]  # type: ignore[index]
    except Exception:
        try:
            value = row[0]  # type: ignore[index]
        except Exception:
            return []
    return _parse_overlay_value(value)


def _load_overlay_models(
    conn: sqlite3.Connection | None = None,
    overlay_models: Sequence[Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    if overlay_models is not None:
        return [dict(item) for item in overlay_models if isinstance(item, Mapping)]
    if conn is not None:
        return _overlay_from_conn(conn)
    # Fall back to a local DB only when one already exists on disk.
    try:
        db_path = Path(get_db_path())
        if not db_path.exists():
            return []
        from . import db as _db

        local_conn = _db.connect(db_path=db_path)
        try:
            return _overlay_from_conn(local_conn)
        finally:
            try:
                local_conn.close()
            except Exception:
                pass
    except Exception:
        return []


def _normalize_pricing(raw: Any) -> dict[str, int] | None:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise ValueError("pricing must be a mapping with in/out/cache_w/cache_r")
    pricing: dict[str, int] = {}
    for key in _PRICING_KEYS:
        alt = {"in": "input", "out": "output"}.get(key)
        value = raw.get(key, raw.get(alt) if alt else None)
        if value is None:
            value = 0
        pricing[key] = int(value)
        if pricing[key] < 0:
            raise ValueError("pricing values must be >= 0")
    return pricing


def resolve_model_entry(
    provider: str,
    model: str | None,
    *,
    conn: sqlite3.Connection | None = None,
    overlay_models: Sequence[Mapping[str, Any]] | None = None,
) -> ModelCatalogEntry:
    provider_name = str(provider or "").strip().lower()
    model_name = str(model or "").strip()
    model_lower = model_name.lower()
    provider_cfg = get_provider_config(provider_name) or {}
    default_max_tokens_param = str(provider_cfg.get("max_tokens_param") or "max_tokens")

    overlay = _load_overlay_models(conn, overlay_models)
    candidates: list[tuple[dict[str, Any], str]] = []
    for entry in _packaged_models():
        candidates.append((entry, "packaged"))
    for entry in overlay:
        candidates.append((entry, "settings_overlay"))

    matching: list[tuple[dict[str, Any], str]] = []
    for entry, source in candidates:
        if str(entry.get("provider") or "").strip().lower() != provider_name:
            continue
        prefix = str(entry.get("prefix") or "").strip()
        if not prefix or not model_lower.startswith(prefix.lower()):
            continue
        matching.append((entry, source))
    # Apply shortest prefix first; at equal length packaged first, then
    # overlay, so an overlay at a packaged prefix merges field-by-field
    # on top of (rather than replacing) the packaged entry.
    matching.sort(
        key=lambda pair: (
            len(str(pair[0].get("prefix") or "")),
            1 if pair[1] == "settings_overlay" else 0,
        )
    )

    if not matching:
        return ModelCatalogEntry(
            provider=provider_name,
            model=model_name,
            matched_prefix=None,
            source="unmatched",
            omit_params=(),
            max_tokens_param=default_max_tokens_param,
            pricing=None,
            pricing_source=None,
            verified_on=None,
            pricing_verified=False,
            unpriced=True,
            tier=None,
            profiles=(),
        )

    # Merge field-by-field in ascending order: later (longer-prefix, then
    # overlay) entries override fields they explicitly set; fields they
    # omit or set to None are inherited from earlier entries.
    merged: dict[str, Any] = {}
    for entry, _source in matching:
        for field in ("omit", "max_tokens_param", "tier", "profiles"):
            if entry.get(field) is not None:
                merged[field] = entry[field]
        if entry.get("pricing") is not None:
            merged["pricing"] = entry["pricing"]
            if entry.get("pricing_source"):
                merged["pricing_source"] = entry["pricing_source"]
                if "verified_on" in entry:
                    merged["verified_on"] = entry["verified_on"]
            else:
                # An unsourced price must never inherit verification.
                merged["pricing_source"] = None
                merged["verified_on"] = None
        else:
            if entry.get("pricing_source") is not None:
                merged["pricing_source"] = entry["pricing_source"]
            if entry.get("verified_on") is not None:
                merged["verified_on"] = entry["verified_on"]

    omit_raw = merged.get("omit") or []
    if isinstance(omit_raw, str):
        omit_raw = [omit_raw]
    profiles_raw = merged.get("profiles") or []
    if isinstance(profiles_raw, str):
        profiles_raw = [profiles_raw]
    try:
        pricing = _normalize_pricing(merged.get("pricing"))
    except ValueError:
        pricing = None
    pricing_source_raw = merged.get("pricing_source")
    pricing_source = str(pricing_source_raw).strip() if pricing_source_raw else None
    if pricing_source == "":
        pricing_source = None
    verified_raw = merged.get("verified_on")
    verified_on = str(verified_raw) if verified_raw else None
    pricing_verified = bool(pricing is not None and pricing_source and pricing_source.strip())
    longest_entry, longest_source = matching[-1]
    return ModelCatalogEntry(
        provider=provider_name,
        model=model_name,
        matched_prefix=str(longest_entry.get("prefix") or "").strip() or None,
        source=longest_source,  # type: ignore[arg-type]
        omit_params=tuple(str(p) for p in omit_raw),
        max_tokens_param=str(merged.get("max_tokens_param") or default_max_tokens_param),
        pricing=pricing,
        pricing_source=pricing_source,
        verified_on=verified_on,
        pricing_verified=pricing_verified,
        unpriced=pricing is None,
        tier=(str(merged["tier"]) if merged.get("tier") else None),
        profiles=tuple(str(p) for p in profiles_raw),
    )


def list_catalog_models(
    *,
    conn: sqlite3.Connection | None = None,
    overlay_models: Sequence[Mapping[str, Any]] | None = None,
    provider: str | None = None,
) -> list[dict[str, Any]]:
    overlay = _load_overlay_models(conn, overlay_models)
    overlay_keys = {
        (str(e.get("provider") or "").strip().lower(), str(e.get("prefix") or "").strip().lower())
        for e in overlay
        if e.get("prefix")
    }
    keys: list[tuple[str, str]] = []
    for entry in _packaged_models():
        key = (
            str(entry.get("provider") or "").strip().lower(),
            str(entry.get("prefix") or "").strip().lower(),
        )
        if key not in overlay_keys and key not in keys:
            keys.append(key)
    for entry in overlay:
        key = (
            str(entry.get("provider") or "").strip().lower(),
            str(entry.get("prefix") or "").strip().lower(),
        )
        if key[1] and key not in keys:
            keys.append(key)
    out: list[dict[str, Any]] = []
    for prov, prefix in keys:
        if provider and prov != str(provider).strip().lower():
            continue
        resolved = resolve_model_entry(prov, prefix, conn=conn, overlay_models=overlay)
        row = resolved.to_dict()
        row["prefix"] = prefix
        out.append(row)
    return out


def build_provider_request(
    provider: str,
    *,
    system_prompt: str,
    user_prompt: str,
    model: str,
    max_tokens: int | None = None,
    temperature: int | float = 0,
    api_key: str | None = None,
    conn: sqlite3.Connection | None = None,
) -> tuple[str, dict[str, Any], dict[str, str], str]:
    provider_name = str(provider or "").strip().lower()
    provider_cfg = get_provider_config(provider_name)
    if provider_cfg is None:
        raise ValueError(f"Unsupported AI provider '{provider}'")
    entry = resolve_model_entry(provider_name, model, conn=conn)
    endpoint = str(provider_cfg.get("endpoint") or "")
    label = str(provider_cfg.get("label") or provider_name)
    key_env = str(provider_cfg.get("key_env") or "")
    resolved_key = str(api_key or "").strip()
    if not resolved_key and key_env:
        resolved_key = str(os.getenv(key_env) or "").strip()
    if not resolved_key:
        raise ValueError(f"{key_env} is not set" if key_env else f"API key is not set for provider '{provider}'")

    headers: dict[str, str] = {}
    if provider_name == "openai":
        headers["Authorization"] = f"Bearer {resolved_key}"
        headers["Content-Type"] = "application/json"
    elif provider_name == "claude":
        headers["x-api-key"] = resolved_key
        for h_key, h_val in (provider_cfg.get("headers") or {}).items():
            headers[str(h_key)] = str(h_val)
        headers["content-type"] = "application/json"
    else:  # pragma: no cover - catalog only ships openai/claude
        headers["Authorization"] = f"Bearer {resolved_key}"
        headers["Content-Type"] = "application/json"
    for h_key, h_val in (provider_cfg.get("headers") or {}).items():
        if provider_name != "claude":
            headers.setdefault(str(h_key), str(h_val))
    optional = provider_cfg.get("optional_headers_from_env") or {}
    if isinstance(optional, Mapping):
        for header_name, env_var in optional.items():
            env_value = str(os.getenv(str(env_var)) or "").strip()
            if env_value:
                headers[str(header_name)] = env_value

    omit = set(entry.omit_params)
    if provider_name == "claude":
        payload: dict[str, Any] = {
            "model": model,
            "temperature": temperature,
            "system": system_prompt,
            "messages": [{"role": "user", "content": user_prompt}],
        }
    else:
        payload = {
            "model": model,
            "temperature": temperature,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }
    for param in omit:
        payload.pop(param, None)
    if max_tokens is not None:
        payload[entry.max_tokens_param] = max_tokens
    return endpoint, payload, headers, label


def unsupported_parameter_for_error(error_body: str) -> str | None:
    """Extract an explicitly unsupported parameter, never a range/value error."""
    body = str(error_body or "")
    body_lower = body.lower()
    catalog_params = ("temperature", "max_completion_tokens", "max_tokens")
    markers = (
        "unsupported_parameter",
        "unsupported parameter",
        "is not supported with this model",
        "not supported for this model",
        "unknown parameter",
        "unrecognized request argument",
        "extra_forbidden",
    )
    if not any(marker in body_lower for marker in markers):
        return None
    try:
        parsed = json.loads(body)
    except (TypeError, ValueError):
        parsed = None
    if isinstance(parsed, dict):
        error = parsed.get("error", parsed)
        if isinstance(error, dict) and isinstance(error.get("param"), str):
            param = error["param"].strip()
            return param if param in catalog_params else None
    match = re.search(
        r"(?:unsupported[_\s]parameter|unknown parameter|unrecognized request argument)"
        r"\s*[:=]?\s*['\"`]?([a-z_][a-z0-9_]*)",
        body_lower,
    )
    if match:
        return match.group(1) if match.group(1) in catalog_params else None
    match = re.search(r"['\"`]([a-z_][a-z0-9_]*)['\"`]\s*(?:is\s+)?not supported", body_lower)
    if match:
        return match.group(1) if match.group(1) in catalog_params else None
    for param in catalog_params:
        if re.search(rf"\b{param}\b", body_lower):
            return param
    return None


def catalog_suggestion_for_error(provider: str, model: str, error_body: str) -> str | None:
    provider_name = str(provider or "").strip().lower()
    model_name = str(model or "").strip()
    param = unsupported_parameter_for_error(error_body)
    if not param:
        return None
    parts = [
        "finance_cli ingest models add",
        f"--provider {provider_name}",
        f"--prefix {model_name}",
    ]
    if param == "temperature":
        parts.append("--omit temperature")
    elif param in ("max_tokens", "max_completion_tokens"):
        if provider_name != "openai":
            return None
        if param == "max_tokens":
            parts.append("--max-tokens-param max_completion_tokens")
        else:
            parts.append("--max-tokens-param max_tokens")
    else:
        parts.append(f"--omit {param}")
    # Preview only (no --commit): run this first, then follow its `next`.
    parts.append(f'--reason "catalog: {model_name} rejects {param}"')
    return " ".join(parts)


def _validate_model_entry(entry: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(entry, Mapping):
        raise ValueError("model entry must be a mapping")
    provider = str(entry.get("provider") or "").strip().lower()
    if not provider:
        raise ValueError("provider is required")
    if get_provider_config(provider) is None:
        raise ValueError(f"Unsupported AI provider '{provider}'")
    prefix = str(entry.get("prefix") or "").strip()
    if not prefix:
        raise ValueError("prefix is required")
    cleaned: dict[str, Any] = {"provider": provider, "prefix": prefix}
    if "omit" in entry and entry.get("omit") is not None:
        omit_raw = entry.get("omit")
        if isinstance(omit_raw, str):
            omit_raw = [omit_raw]
        omit = [str(p).strip() for p in (omit_raw or []) if str(p).strip()]
        cleaned["omit"] = omit
    if entry.get("max_tokens_param"):
        mtp = str(entry["max_tokens_param"]).strip()
        if mtp not in ("max_tokens", "max_completion_tokens"):
            raise ValueError("max_tokens_param must be 'max_tokens' or 'max_completion_tokens'")
        cleaned["max_tokens_param"] = mtp
    if entry.get("tier"):
        cleaned["tier"] = str(entry["tier"]).strip()
    if "pricing" in entry and entry.get("pricing") is not None:
        cleaned["pricing"] = _normalize_pricing(entry.get("pricing"))
    if "pricing_source" in entry:
        cleaned["pricing_source"] = (
            str(entry["pricing_source"]).strip() if entry.get("pricing_source") else None
        )
    if "verified_on" in entry:
        cleaned["verified_on"] = str(entry["verified_on"]) if entry.get("verified_on") else None
    if entry.get("profiles"):
        prof_raw = entry.get("profiles")
        if isinstance(prof_raw, str):
            prof_raw = [prof_raw]
        cleaned["profiles"] = [str(p).strip() for p in prof_raw if str(p).strip()]
    return cleaned


def add_model_overlay(
    conn: sqlite3.Connection,
    entry: dict[str, Any],
    *,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
    actor: str = "agent",
    surface: str = "cli",
) -> dict[str, Any]:
    from .ledger_guard import LedgerPlan, commit_plan, preview_plan

    cleaned = _validate_model_entry(entry)
    provider = cleaned["provider"]
    prefix = cleaned["prefix"]

    old_value: Any = None
    old_row: dict[str, Any] | None = None
    try:
        row = conn.execute(
            "SELECT value FROM settings WHERE key = ?", (SETTINGS_KEY_AI_MODELS,)
        ).fetchone()
    except Exception:
        row = None
    if row is not None:
        try:
            old_value = row["value"]  # type: ignore[index]
        except Exception:
            old_value = row[0]  # type: ignore[index]
        old_row = {"key": SETTINGS_KEY_AI_MODELS, "value": old_value}

    existing = _parse_overlay_value(old_value)
    updated: list[dict[str, Any]] = []
    replaced = False
    for item in existing:
        if (
            str(item.get("provider") or "").strip().lower() == provider
            and str(item.get("prefix") or "").strip().lower() == prefix.lower()
        ):
            if not replaced:
                updated.append(cleaned)
                replaced = True
            continue
        updated.append(item)
    if not replaced:
        updated.append(cleaned)

    new_value = json.dumps(updated, sort_keys=True)
    new_row = {"key": SETTINGS_KEY_AI_MODELS, "value": new_value}
    plan = LedgerPlan(
        op="ingest.models.add",
        selector={"key": SETTINGS_KEY_AI_MODELS, "provider": provider, "prefix": prefix},
        reason=reason,
        rows=[("settings", SETTINGS_KEY_AI_MODELS, old_row, new_row)],
    )
    next_parts = [
        "finance_cli ingest models add",
        f"--provider {provider}",
        f"--prefix {prefix}",
    ]
    for omit_param in cleaned.get("omit") or []:
        next_parts.append(f"--omit {omit_param}")
    if cleaned.get("max_tokens_param"):
        next_parts.append(f"--max-tokens-param {cleaned['max_tokens_param']}")
    if cleaned.get("tier"):
        next_parts.append(f"--tier {cleaned['tier']}")
    pricing = cleaned.get("pricing")
    if isinstance(pricing, dict):
        next_parts.append(f"--input-usd6 {pricing.get('in', 0)}")
        next_parts.append(f"--output-usd6 {pricing.get('out', 0)}")
        next_parts.append(f"--cache-write-usd6 {pricing.get('cache_w', 0)}")
        next_parts.append(f"--cache-read-usd6 {pricing.get('cache_r', 0)}")
    if cleaned.get("pricing_source"):
        next_parts.append(f"--pricing-source {cleaned['pricing_source']}")
    if cleaned.get("verified_on"):
        next_parts.append(f"--verified-on {cleaned['verified_on']}")
    next_parts.append(f"--expect-plan {plan.hash}")
    next_parts.append("--commit")
    next_parts.append(f'--reason "{reason or "..."}"')
    next_command = " ".join(next_parts)
    if not commit:
        return preview_plan(plan, next_command=next_command, extra={"model_entry": cleaned})
    if not reason or not str(reason).strip():
        raise ValueError("--reason is required for --commit (reason is required for ledger commit)")
    return commit_plan(
        conn,
        plan,
        expect_plan=expect_plan,
        actor=actor,
        surface=surface,
        extra={"model_entry": cleaned},
    )


__all__ = [
    "SETTINGS_KEY_AI_MODELS",
    "ModelCatalogEntry",
    "add_model_overlay",
    "build_provider_request",
    "catalog_suggestion_for_error",
    "get_catalog_defaults",
    "get_error_signatures",
    "get_provider_config",
    "list_catalog_models",
    "load_packaged_catalog",
    "resolve_model_entry",
    "resolve_transcription_default",
    "unsupported_parameter_for_error",
]
