"""Shared institution name canonicalization."""

from __future__ import annotations

import json
import logging
import os
import re
import threading
from dataclasses import dataclass, field
from pathlib import Path

from .user_context import get_user_context

logger = logging.getLogger(__name__)

_TOKEN_RE = re.compile(r"[^a-z0-9 ]")
_WS_RE = re.compile(r"\s+")
_USER_REGISTRY_ENV = "FINANCE_CLI_INSTITUTION_NAMES_PATH"

# Normalized input key -> canonical institution label.
CANONICAL_NAMES: dict[str, str] = {
    # Bank of America
    "bank of america": "Bank of America",
    "bofa": "Bank of America",
    "boa": "Bank of America",
    "bofa checking": "Bank of America",
    "boa checking": "Bank of America",
    "bank of america checking": "Bank of America",
    "bofa credit": "Bank of America",
    "boa credit": "Bank of America",
    "bank of america credit": "Bank of America",
    "bank of america credit card": "Bank of America",
    # American Express
    "amex": "American Express",
    "american express": "American Express",
    "american express company": "American Express",
    # Chase
    "chase": "Chase",
    "chase credit": "Chase",
    "chase credit card": "Chase",
    "chase checking": "Chase",
    "jpmorgan chase": "Chase",
    # Barclays
    "barclays": "Barclays",
    "barclays cards": "Barclays",
    "barclays card": "Barclays",
    "barclays us": "Barclays",
    # Apple Card
    "apple": "Apple Card",
    "apple card": "Apple Card",
    "apple card inc": "Apple Card",
    "apple card goldman sachs bank usa": "Apple Card",
    "goldman sachs": "Apple Card",
    "goldman sachs bank usa": "Apple Card",
    # Citi
    "citi": "Citi",
    "citibank": "Citi",
    # Other
    "bloomingdales": "Bloomingdale's",
    "bloomingdale s": "Bloomingdale's",
    "bloomingdale s citibank n a": "Bloomingdale's",
    "schwab": "Schwab",
    "charles schwab": "Schwab",
    "venmo": "Venmo",
    "venmo personal": "Venmo",
    "paypal": "PayPal",
    "paypal credit syncb": "PayPal",
    "paypal credit": "PayPal",
    "stripe": "Stripe",
    "stripe balance": "Stripe",
    "merrill": "Merrill",
}


@dataclass
class _UserRegistryCache:
    signature: str | None = None
    names: dict[str, str] = field(default_factory=dict)


_USER_REGISTRY_CACHES: dict[Path, _UserRegistryCache] = {}
_USER_REGISTRY_CACHE_LOCK = threading.RLock()


def user_registry_path() -> Path:
    """The ledger's registry of user-added institutions, beside the ledger like its taught CSV formats
    (``importers.normalizers.resolve_user_normalizers_dir``): the active user context's ledger, else the
    CLI's configured database. ``FINANCE_CLI_INSTITUTION_NAMES_PATH`` names one file explicitly."""
    override = os.getenv(_USER_REGISTRY_ENV)
    if override:
        return Path(override).expanduser().resolve()
    user_context = get_user_context()
    if user_context is not None:
        ledger = Path(user_context.db_path)
    else:
        from . import config

        ledger = config.get_db_path()
    return ledger.expanduser().resolve().parent / "institution_names.json"


def normalize_key(value: str) -> str:
    """Normalize institution name to lookup key format."""
    normalized = _TOKEN_RE.sub(" ", str(value or "").strip().lower())
    return _WS_RE.sub(" ", normalized).strip()


def _parse_user_registry(content: str) -> dict[str, str]:
    """Institution names of a registry file's text; ``ValueError`` when the text is not a registry."""
    payload = json.loads(content)
    raw_names = payload.get("canonical_names", {}) if isinstance(payload, dict) else None
    if not isinstance(raw_names, dict):
        raise ValueError("'canonical_names' must be a JSON object")
    names: dict[str, str] = {}
    for raw_key, raw_value in raw_names.items():
        key = normalize_key(str(raw_key))
        value = str(raw_value or "").strip()
        if not key or not value:
            continue
        names[key] = value
    return names


def _load_user_registry(force: bool = False) -> dict[str, str]:
    path = user_registry_path()
    with _USER_REGISTRY_CACHE_LOCK:
        cache = _USER_REGISTRY_CACHES.setdefault(path, _UserRegistryCache())
        try:
            stat = path.stat()
        except FileNotFoundError:
            if force or cache.signature is not None:
                cache.signature = None
                cache.names = {}
            return cache.names

        signature = f"local:{stat.st_mtime_ns}"
        content = path.read_text(encoding="utf-8")

        if not force and cache.signature == signature:
            return cache.names

        cache.signature = signature
        try:
            cache.names = _parse_user_registry(content)
        except ValueError as exc:
            logger.warning(
                "Failed to load user institution registry path=%s error=%s", path, exc
            )
            cache.names = {}
        return cache.names


def _write_user_registry(names: dict[str, str]) -> None:
    path = user_registry_path()
    with _USER_REGISTRY_CACHE_LOCK:
        payload = {"canonical_names": dict(sorted(names.items()))}
        rendered = json.dumps(payload, indent=2, sort_keys=True) + "\n"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(rendered, encoding="utf-8")
        _load_user_registry(force=True)


def user_canonical_names() -> dict[str, str]:
    """Return the user-space canonical registry."""
    return dict(_load_user_registry())


def merge_into_user_registry(source: Path) -> list[str]:
    """Add the names in registry file ``source`` that this ledger's registry lacks; on a conflict this
    ledger's label is kept. Returns the added keys (the file is rewritten only when there are some).
    A ``source`` that is not a registry raises ``ValueError`` and changes nothing."""
    incoming = _parse_user_registry(Path(source).read_text(encoding="utf-8"))
    with _USER_REGISTRY_CACHE_LOCK:
        current = dict(_load_user_registry(force=True))
        added = sorted(key for key in incoming if key not in current)
        if added:
            current.update({key: incoming[key] for key in added})
            _write_user_registry(current)
    return added


def register_user_institution(
    canonical_name: str, aliases: list[str] | None = None, *, commit: bool = True
) -> dict[str, object]:
    """Add an institution and its other spellings to the user-space registry.

    ``new_keys``: the names the registry does not hold yet. ``commit`` False previews: nothing is written, and the
    result says ``saved: false`` and ``would_change`` (``ledger_guard.write_counts``); a commit says ``saved: true``
    and ``changed``. A name the built-in registry holds, or one registered to another institution, is refused.
    """
    from .ledger_guard import write_counts

    canonical_label = str(canonical_name or "").strip()
    if not canonical_label:
        raise ValueError("canonical_name is required")

    requested_keys: list[str] = []
    for raw_name in [canonical_label, *(aliases or [])]:
        key = normalize_key(raw_name)
        if not key:
            continue
        if key in CANONICAL_NAMES:
            raise ValueError(
                f"Institution name '{raw_name}' already exists in the built-in registry"
            )
        requested_keys.append(key)

    if not requested_keys:
        raise ValueError("at least one non-empty institution name is required")

    with _USER_REGISTRY_CACHE_LOCK:
        current = dict(_load_user_registry())
        new_keys: list[str] = []
        for key in requested_keys:
            existing = current.get(key)
            if existing is None:
                current[key] = canonical_label
                new_keys.append(key)
                continue
            if existing != canonical_label:
                raise ValueError(
                    f"Institution name '{key}' is already registered to '{existing}' in the user registry"
                )

        if commit:
            _write_user_registry(current)
    return {
        "canonical_name": canonical_label,
        "registered_keys": sorted(set(requested_keys)),
        "new_keys": sorted(set(new_keys)),
        **write_counts(saved=commit, changed=bool(new_keys)),
        "path": str(user_registry_path()),
    }


def canonicalize(institution_name: str) -> str:
    """Return canonical institution name or the stripped input if unknown."""
    stripped = str(institution_name or "").strip()
    if not stripped:
        return ""
    key = normalize_key(stripped)
    if key in CANONICAL_NAMES:
        return CANONICAL_NAMES[key]
    return _load_user_registry().get(key, stripped)


def is_known(institution_name: str) -> bool:
    """True when institution_name resolves through the built-in or user registry."""
    stripped = str(institution_name or "").strip()
    if not stripped:
        return False
    key = normalize_key(stripped)
    return key in CANONICAL_NAMES or key in _load_user_registry()


def _tokenize(value: str) -> set[str]:
    normalized = normalize_key(value)
    if not normalized:
        return set()
    return {token for token in normalized.split(" ") if token}


def similar_names(name_a: str, name_b: str) -> bool:
    """Textual similarity heuristic for audit reporting."""
    norm_a = normalize_key(name_a)
    norm_b = normalize_key(name_b)
    if not norm_a or not norm_b:
        return False
    if norm_a in norm_b or norm_b in norm_a:
        return True

    tokens_a = _tokenize(norm_a)
    tokens_b = _tokenize(norm_b)
    if not tokens_a or not tokens_b:
        return False
    shared = len(tokens_a & tokens_b)
    smaller = min(len(tokens_a), len(tokens_b))
    return shared * 2 >= smaller
