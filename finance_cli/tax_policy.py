"""Tax-prep policy data: human gates, automation-hostility register, fetch recipes, driver briefs.

Packaged YAML under ``finance_cli/data/tax/`` holds read-only defaults. Per-user changes live in the
DB table ``tax_policy_overrides`` (migration 113) and are written only through the preview-by-default
``tax gates set`` / ``tax hostility set`` mutators, each recorded as a ``ledger_batches`` row. A gate with
``locked: true`` can never have its ``actor``, ``blocks`` or ``locked`` fields overridden, and the
hostility ``policy`` can never weaken ``stop`` / ``stop_and_report`` / the ``never`` floor.
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
import string
from datetime import date
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence
from uuid import uuid4

import yaml

from . import tax_sources
from .config import PACKAGE_TEMPLATE_DIR
from .exceptions import NotFoundError, ValidationError
from .ledger_guard import LedgerPlan, canonical_mutation_envelope, record_batch, resolve_backup
from .tax_constants import ACCESS_MODES

DATA_DIR: Path = PACKAGE_TEMPLATE_DIR / "tax"
HUMAN_GATES_PATH: Path = DATA_DIR / "human_gates.yaml"
HOSTILITY_REGISTER_PATH: Path = DATA_DIR / "hostility_register.yaml"
FETCH_RECIPES_PATH: Path = DATA_DIR / "fetch_recipes.yaml"
DRIVER_BRIEF_TEMPLATE_PATH: Path = DATA_DIR / "driver_brief.md.tmpl"

IPHONE_MIRRORING_DOC = "docs/skills/references/IPHONE_MIRRORING_RECIPE.md"
FETCH_RECIPES_REL_PATH = "finance_cli/data/tax/fetch_recipes.yaml"

# ---------------------------------------------------------------------------
# Enums and field tables
# ---------------------------------------------------------------------------

CANONICAL_GATE_IDS: tuple[str, ...] = (
    "account_login_mfa",
    "identity_block",
    "attestations",
    "ledger_mutation_approval",
    "elections",
    "payment_and_upsells",
    "consent_prior_year_agi_signature",
    "send_click",
    "post_filing_confirmations",
)
GATE_CATEGORIES: tuple[str, ...] = (
    "identity", "credential", "attestation", "election", "payment", "consent", "send", "ledger_mutation", "upsell",
)
GATE_PHASES: tuple[str, ...] = ("preflight", "acquire", "ledger", "rulings", "entry", "review", "send", "closeout")
GATE_ACTORS: tuple[str, ...] = ("human", "human_confirm")
GATE_EVIDENCE: tuple[str, ...] = ("none", "chat_ack", "page_state", "artifact", "plan_hash")
LOCKED_GATE_FIELDS: tuple[str, ...] = ("actor", "blocks", "locked")
GATE_FIELD_TYPES: dict[str, str] = {
    "category": "str",
    "phase": "str",
    "actor": "str",
    "agent_may": "list",
    "agent_must_not": "list",
    "needs_proof": "bool",
    "default": "nullable_str",
    "evidence": "str",
    "blocks": "list",
    "locked": "bool",
}
_GATE_KEYS = frozenset({"id", *GATE_FIELD_TYPES})

SITE_FIELD_TYPES: dict[str, str] = {
    "aliases": "list",
    "mode": "str",
    "techniques": "list",
    "hazards": "list",
    "idle_timeout_min": "nullable_int",
    "policy": "object",
    "verified_on": "nullable_str",
    "evidence": "nullable_str",
}
_SITE_KEYS = frozenset({"site", *SITE_FIELD_TYPES})
_SITE_REQUIRED_KEYS = frozenset({"site", "mode", "techniques", "hazards", "idle_timeout_min", "policy", "verified_on"})
HOSTILITY_POLICY_ATTESTATIONS = "stop"
HOSTILITY_POLICY_INTERSTITIAL = "stop_and_report"
HOSTILITY_NEVER_FLOOR: tuple[str, ...] = ("money_movement", "settings")
DEFAULT_HOSTILITY_MODE = "manual_upload"

RECIPE_KEYS = frozenset(
    {"aliases", "mode", "technique", "fallback_techniques", "deliverables", "login_probe", "steps", "reference_doc", "verified_on"}
)
DELIVERABLE_KINDS: tuple[str, ...] = ("stmt", "activity", "1099", "annual")
_PLACEHOLDER_RE = re.compile(r"\{(institution_slug|last4|year|month)\}")
_ANY_PLACEHOLDER_RE = re.compile(r"\{[^}]+\}")

_SNAKE_RE = re.compile(r"[a-z][a-z0-9_]*")
_ALIAS_RE = re.compile(r"[a-z0-9]+")
_ISO_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")

POLICY_NAMES: tuple[str, ...] = ("human_gates", "hostility_register", "review_checklist")

DRIVER_BRIEF_FIELDS: frozenset[str] = frozenset(
    {
        "institution_label",
        "source_id",
        "tax_year",
        "source_kind",
        "source_role",
        "profile_label",
        "tab_name",
        "login_probe_url",
        "login_probe_selector",
        "never_actions",
        "attestation_policy",
        "interstitial_policy",
        "access_mode",
        "idle_timeout_min",
        "hazards",
        "techniques",
        "fetch_recipe_summary",
        "fetch_recipe_doc",
        "institution_slug",
        "missing_months",
        "books_baseline",
        "job_id_placeholder",
    }
)

# Evidence cells that count as "acquired" for the driver-brief missing-month list.
_ACQUIRED_CELLS = frozenset({"acquired", "reconciled", "attested"})
# Connect-board queue order: api/plaid first, then managed, relay, phone_mirror last resort.
_QUEUE_MODE_RANK: dict[str, int] = {"api": 0, "plaid_statements": 1, "managed": 2, "relay": 3, "phone_mirror": 4}


# ---------------------------------------------------------------------------
# Generic helpers
# ---------------------------------------------------------------------------


def _invalid(code: str, errors: Sequence[str]) -> ValidationError:
    errors = [str(item) for item in errors]
    shown = "; ".join(errors[:8])
    if len(errors) > 8:
        shown += f"; ... {len(errors) - 8} more"
    return ValidationError(shown, error_code=code, context={"errors": errors})


def _clean(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _institution_key(name: Any) -> str:
    return "".join(char for char in str(name or "").casefold() if char.isalnum())


def _table_exists(conn: Any, name: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (name,)).fetchone() is not None


def _read_yaml(path: Path, label: str) -> Any:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValidationError(f"{path} is unreadable: {exc}", error_code=f"{label}_unreadable") from exc
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ValidationError(f"{path} is not valid YAML: {exc}", error_code=f"{label}_invalid_yaml") from exc


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _str_list_errors(value: Any, where: str, *, pattern: re.Pattern[str] | None = None, allow_empty: bool = True) -> list[str]:
    if not isinstance(value, list):
        return [f"{where} must be a list"]
    errors: list[str] = []
    if not value and not allow_empty:
        errors.append(f"{where} must not be empty")
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, str) or not item.strip():
            errors.append(f"{where} entries must be non-empty strings")
            continue
        if pattern is not None and not pattern.fullmatch(item):
            errors.append(f"{where} entry {item!r} must match {pattern.pattern}")
        if item in seen:
            errors.append(f"{where} has duplicate entry {item!r}")
        seen.add(item)
    return errors


def _iso_date_text(value: Any) -> str | None:
    """Return ISO text for a ``date``/string value or ``None`` when it is not a real ISO date."""
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str) and _ISO_DATE_RE.fullmatch(value):
        try:
            date.fromisoformat(value)
        except ValueError:
            return None
        return value
    return None


# ---------------------------------------------------------------------------
# human_gates.yaml
# ---------------------------------------------------------------------------


def _gate_errors(gate: Any, where: str) -> list[str]:
    if not isinstance(gate, Mapping):
        return [f"{where} must be a mapping"]
    errors: list[str] = []
    gate_id = gate.get("id")
    where = f"gate {gate_id!r}" if isinstance(gate_id, str) else where
    if not isinstance(gate_id, str) or not _SNAKE_RE.fullmatch(gate_id):
        errors.append(f"{where}: `id` must be a snake_case string")
    for key in sorted(set(gate) - _GATE_KEYS):
        errors.append(f"{where}: unknown key {key!r}")
    for key in sorted(_GATE_KEYS - set(gate)):
        errors.append(f"{where}: missing key {key!r}")
    for key, allowed in (
        ("category", GATE_CATEGORIES),
        ("phase", GATE_PHASES),
        ("actor", GATE_ACTORS),
        ("evidence", GATE_EVIDENCE),
    ):
        if key in gate and gate[key] not in allowed:
            errors.append(f"{where}: `{key}` must be one of {', '.join(allowed)}; got {gate[key]!r}")
    if "agent_may" in gate:
        errors.extend(_str_list_errors(gate["agent_may"], f"{where}: `agent_may`"))
    if "agent_must_not" in gate:
        errors.extend(_str_list_errors(gate["agent_must_not"], f"{where}: `agent_must_not`"))
    if "blocks" in gate:
        errors.extend(_str_list_errors(gate["blocks"], f"{where}: `blocks`", pattern=_SNAKE_RE, allow_empty=False))
    for key in ("needs_proof", "locked"):
        if key in gate and not isinstance(gate[key], bool):
            errors.append(f"{where}: `{key}` must be a boolean")
    if "default" in gate and gate["default"] is not None and not (
        isinstance(gate["default"], str) and gate["default"].strip()
    ):
        errors.append(f"{where}: `default` must be null or a non-empty string")
    return errors


def validate_human_gates(data: Any) -> None:
    """Validate a parsed ``human_gates.yaml`` mapping; raise ``ValidationError`` listing every problem."""
    if not isinstance(data, Mapping):
        raise _invalid("human_gates_invalid", ["human_gates.yaml must be a mapping with `version` and `gates`"])
    errors: list[str] = []
    for key in sorted(set(data) - {"version", "gates"}):
        errors.append(f"unknown top-level key {key!r}")
    if data.get("version") != 1 or isinstance(data.get("version"), bool):
        errors.append("`version` must be 1")
    gates = data.get("gates")
    if not isinstance(gates, list) or not gates:
        errors.append("`gates` must be a non-empty list of mappings with unique string `id`")
        raise _invalid("human_gates_invalid", errors)
    ids: list[str] = []
    for index, gate in enumerate(gates):
        errors.extend(_gate_errors(gate, f"gates[{index}]"))
        if isinstance(gate, Mapping) and isinstance(gate.get("id"), str):
            ids.append(gate["id"])
    for gate_id in sorted({item for item in ids if ids.count(item) > 1}):
        errors.append(f"duplicate gate id {gate_id!r}")
    for gate_id in CANONICAL_GATE_IDS:
        if gate_id not in ids:
            errors.append(f"canonical gate {gate_id!r} is missing")
    if errors:
        raise _invalid("human_gates_invalid", errors)


def _default_gates() -> list[dict[str, Any]]:
    data = _read_yaml(HUMAN_GATES_PATH, "human_gates")
    validate_human_gates(data)
    return copy.deepcopy(data["gates"])


# ---------------------------------------------------------------------------
# hostility_register.yaml
# ---------------------------------------------------------------------------


def _site_errors(entry: Any, where: str) -> list[str]:
    if not isinstance(entry, Mapping):
        return [f"{where} must be a mapping"]
    errors: list[str] = []
    site = entry.get("site")
    where = f"site {site!r}" if isinstance(site, str) else where
    if not isinstance(site, str) or not _SNAKE_RE.fullmatch(site):
        errors.append(f"{where}: `site` must be a lowercase snake_case slug")
    for key in sorted(set(entry) - _SITE_KEYS):
        errors.append(f"{where}: unknown key {key!r}")
    for key in sorted(_SITE_REQUIRED_KEYS - set(entry)):
        errors.append(f"{where}: missing key {key!r}")
    if "mode" in entry and entry["mode"] not in ACCESS_MODES:
        errors.append(f"{where}: `mode` must be one of {', '.join(ACCESS_MODES)}; got {entry['mode']!r}")
    if "aliases" in entry:
        errors.extend(_str_list_errors(entry["aliases"], f"{where}: `aliases`", pattern=_ALIAS_RE))
    for key in ("techniques", "hazards"):
        if key in entry:
            errors.extend(_str_list_errors(entry[key], f"{where}: `{key}`", pattern=_SNAKE_RE))
    idle = entry.get("idle_timeout_min", None)
    if "idle_timeout_min" in entry and idle is not None and not (_is_int(idle) and idle > 0):
        errors.append(f"{where}: `idle_timeout_min` must be null or a positive integer")
    if "verified_on" in entry and entry["verified_on"] is not None and _iso_date_text(entry["verified_on"]) is None:
        errors.append(f"{where}: `verified_on` must be null or an ISO date (YYYY-MM-DD)")
    if "evidence" in entry and entry["evidence"] is not None and not (
        isinstance(entry["evidence"], str) and entry["evidence"].strip()
    ):
        errors.append(f"{where}: `evidence` must be null or a non-empty string")
    if "policy" in entry:
        errors.extend(_policy_errors(entry["policy"], where))
    return errors


def _policy_errors(policy: Any, where: str) -> list[str]:
    if not isinstance(policy, Mapping):
        return [f"{where}: `policy` must be a mapping"]
    errors: list[str] = []
    for key in sorted(set(policy) - {"attestations", "interstitial", "never"}):
        errors.append(f"{where}: policy has unknown key {key!r}")
    if policy.get("attestations") != HOSTILITY_POLICY_ATTESTATIONS:
        errors.append(f"{where}: policy.attestations must stay {HOSTILITY_POLICY_ATTESTATIONS!r}")
    if policy.get("interstitial") != HOSTILITY_POLICY_INTERSTITIAL:
        errors.append(
            f"{where}: policy.interstitial must stay {HOSTILITY_POLICY_INTERSTITIAL!r} "
            "(drivers never bypass third-party interstitials)"
        )
    never = policy.get("never")
    never_errors = _str_list_errors(never, f"{where}: policy.never", pattern=_SNAKE_RE)
    errors.extend(never_errors)
    if not never_errors:
        for action in HOSTILITY_NEVER_FLOOR:
            if action not in never:
                errors.append(f"{where}: policy.never must keep {action!r}")
    return errors


def _site_entries(data: Any) -> list[Any]:
    if isinstance(data, list):
        return data
    if isinstance(data, Mapping):
        sites = data.get("sites")
        return sites if isinstance(sites, list) else []
    return []


def validate_hostility_register(data: Any) -> None:
    """Validate a parsed ``hostility_register.yaml`` (mapping with ``sites`` or a bare list of sites)."""
    errors: list[str] = []
    if isinstance(data, Mapping):
        for key in sorted(set(data) - {"version", "sites"}):
            errors.append(f"unknown top-level key {key!r}")
        if data.get("version") != 1 or isinstance(data.get("version"), bool):
            errors.append("`version` must be 1")
        entries = data.get("sites")
    else:
        entries = data
    if not isinstance(entries, list) or not entries:
        errors.append("hostility register must contain a non-empty `sites` list")
        raise _invalid("hostility_register_invalid", errors)
    sites: list[str] = []
    alias_owner: dict[str, str] = {}
    for index, entry in enumerate(entries):
        errors.extend(_site_errors(entry, f"sites[{index}]"))
        if not isinstance(entry, Mapping) or not isinstance(entry.get("site"), str):
            continue
        sites.append(entry["site"])
        aliases = entry.get("aliases")
        if isinstance(aliases, list):
            for alias in aliases:
                if isinstance(alias, str):
                    owner = alias_owner.setdefault(alias, entry["site"])
                    if owner != entry["site"]:
                        errors.append(f"alias {alias!r} is used by {owner!r} and {entry['site']!r}")
    for site in sorted({item for item in sites if sites.count(item) > 1}):
        errors.append(f"duplicate site {site!r}")
    if errors:
        raise _invalid("hostility_register_invalid", errors)


def _normalize_site(entry: Mapping[str, Any]) -> dict[str, Any]:
    out = copy.deepcopy(dict(entry))
    if "verified_on" in out and out["verified_on"] is not None:
        out["verified_on"] = _iso_date_text(out["verified_on"])
    out.setdefault("aliases", [])
    return out


def _default_sites() -> list[dict[str, Any]]:
    data = _read_yaml(HOSTILITY_REGISTER_PATH, "hostility_register")
    validate_hostility_register(data)
    return [_normalize_site(entry) for entry in _site_entries(data)]


def _new_site_entry(site: str) -> dict[str, Any]:
    return {
        "site": site,
        "aliases": [],
        "mode": DEFAULT_HOSTILITY_MODE,
        "techniques": [],
        "hazards": [],
        "idle_timeout_min": None,
        "policy": {
            "attestations": HOSTILITY_POLICY_ATTESTATIONS,
            "interstitial": HOSTILITY_POLICY_INTERSTITIAL,
            "never": list(HOSTILITY_NEVER_FLOOR),
        },
        "verified_on": None,
    }


# ---------------------------------------------------------------------------
# fetch_recipes.yaml
# ---------------------------------------------------------------------------


def validate_fetch_recipes(data: Any) -> None:
    """Validate a parsed ``fetch_recipes.yaml``; raise ``ValidationError`` listing every problem."""
    if not isinstance(data, Mapping):
        raise _invalid("fetch_recipes_invalid", ["fetch_recipes.yaml must be a mapping"])
    errors: list[str] = []
    for key in sorted(set(data) - {"schema_version", "techniques", "recipes"}):
        errors.append(f"unknown top-level key {key!r}")
    for key in sorted({"schema_version", "techniques", "recipes"} - set(data)):
        errors.append(f"missing top-level key {key!r}")
    if "schema_version" in data and (data["schema_version"] != 1 or isinstance(data["schema_version"], bool)):
        errors.append("`schema_version` must be 1")
    techniques = data.get("techniques")
    technique_errors = _str_list_errors(techniques, "`techniques`", pattern=_SNAKE_RE, allow_empty=False)
    errors.extend(technique_errors)
    technique_set = set(techniques) if not technique_errors else set()
    recipes = data.get("recipes")
    if not isinstance(recipes, Mapping) or not recipes:
        errors.append("`recipes` must be a non-empty mapping")
        raise _invalid("fetch_recipes_invalid", errors)
    alias_owner: dict[str, str] = {}
    for slug, recipe in recipes.items():
        where = f"recipe {slug!r}"
        if not isinstance(slug, str) or not _SNAKE_RE.fullmatch(slug):
            errors.append(f"{where}: slug must be lowercase snake_case")
        if not isinstance(recipe, Mapping):
            errors.append(f"{where} must be a mapping")
            continue
        for key in sorted(set(recipe) - RECIPE_KEYS):
            errors.append(f"{where}: unknown key {key!r}")
        for key in sorted(RECIPE_KEYS - set(recipe)):
            errors.append(f"{where}: missing key {key!r}")
        errors.extend(_recipe_errors(recipe, where, technique_set))
        aliases = recipe.get("aliases")
        if isinstance(aliases, list):
            for alias in aliases:
                if isinstance(alias, str):
                    owner = alias_owner.setdefault(alias, str(slug))
                    if owner != str(slug):
                        errors.append(f"alias {alias!r} is used by {owner!r} and {slug!r}")
    if errors:
        raise _invalid("fetch_recipes_invalid", errors)


def _recipe_errors(recipe: Mapping[str, Any], where: str, techniques: set[str]) -> list[str]:
    errors: list[str] = []
    if "aliases" in recipe:
        errors.extend(_str_list_errors(recipe["aliases"], f"{where}: `aliases`", pattern=_ALIAS_RE, allow_empty=False))
    mode = recipe.get("mode")
    if "mode" in recipe and mode not in ACCESS_MODES:
        errors.append(f"{where}: `mode` must be one of {', '.join(ACCESS_MODES)}; got {mode!r}")
    technique = recipe.get("technique")
    if "technique" in recipe and technique not in techniques:
        errors.append(f"{where}: `technique` {technique!r} is not in the technique enum")
    if "fallback_techniques" in recipe:
        fallbacks = recipe["fallback_techniques"]
        fallback_errors = _str_list_errors(fallbacks, f"{where}: `fallback_techniques`")
        errors.extend(fallback_errors)
        if not fallback_errors:
            for item in fallbacks:
                if item not in techniques:
                    errors.append(f"{where}: fallback technique {item!r} is not in the technique enum")
            if technique in fallbacks:
                errors.append(f"{where}: `technique` must not repeat in `fallback_techniques`")
    if "deliverables" in recipe:
        errors.extend(_deliverable_errors(recipe["deliverables"], where))
    if "login_probe" in recipe:
        probe = recipe["login_probe"]
        if not isinstance(probe, Mapping) or set(probe) != {"url", "selector"}:
            errors.append(f"{where}: `login_probe` must have exactly `url` and `selector`")
        else:
            if not (isinstance(probe["url"], str) and probe["url"].startswith("https://")):
                errors.append(f"{where}: `login_probe.url` must be an https URL")
            if not (isinstance(probe["selector"], str) and probe["selector"].strip()):
                errors.append(f"{where}: `login_probe.selector` must be a non-empty string")
    steps = recipe.get("steps")
    if "steps" in recipe and not (
        isinstance(steps, list) and steps and all(isinstance(step, str) and step.strip() for step in steps)
    ):
        errors.append(f"{where}: `steps` must be a non-empty list of non-empty strings")
    if "reference_doc" in recipe:
        reference = recipe["reference_doc"]
        if reference is not None and not (isinstance(reference, str) and reference.strip()):
            errors.append(f"{where}: `reference_doc` must be null or a path string")
        elif (mode == "phone_mirror" or technique == "iphone_mirroring_files_icloud") and reference != IPHONE_MIRRORING_DOC:
            errors.append(f"{where}: phone-mirror recipes must set `reference_doc` to {IPHONE_MIRRORING_DOC}")
    if mode == "phone_mirror" and isinstance(steps, list):
        text = " ".join(str(step) for step in steps).lower()
        if "never use airdrop" not in text or "stop and report" not in text:
            errors.append(f"{where}: phone-mirror steps must say 'never use AirDrop' and 'stop and report'")
    if "verified_on" in recipe and not (
        isinstance(recipe["verified_on"], str) and _iso_date_text(recipe["verified_on"]) is not None
    ):
        errors.append(f"{where}: `verified_on` must be an ISO date string (YYYY-MM-DD)")
    return errors


def _deliverable_errors(deliverables: Any, where: str) -> list[str]:
    if not isinstance(deliverables, list) or not deliverables:
        return [f"{where}: `deliverables` must be a non-empty list"]
    errors: list[str] = []
    for index, item in enumerate(deliverables):
        label = f"{where}: deliverables[{index}]"
        if not isinstance(item, Mapping) or set(item) != {"name_pattern", "required", "kind"}:
            errors.append(f"{label} must have exactly `name_pattern`, `required`, `kind`")
            continue
        if not isinstance(item["required"], bool):
            errors.append(f"{label}: `required` must be a boolean")
        kind = item["kind"]
        if kind not in DELIVERABLE_KINDS:
            errors.append(f"{label}: `kind` must be one of {', '.join(DELIVERABLE_KINDS)}; got {kind!r}")
        pattern = item["name_pattern"]
        if not isinstance(pattern, str):
            errors.append(f"{label}: `name_pattern` must be a string")
            continue
        if kind in DELIVERABLE_KINDS and not pattern.startswith("{institution_slug}_{last4}_" + str(kind) + "_{year}"):
            errors.append(f"{label}: `name_pattern` must start with {{institution_slug}}_{{last4}}_{kind}_{{year}}")
        if not re.fullmatch(r"[\w{}]+\.(?:pdf|csv|json)", pattern):
            errors.append(f"{label}: `name_pattern` {pattern!r} is not a plain file name with a pdf/csv/json extension")
        elif re.sub(_PLACEHOLDER_RE, "", pattern) != re.sub(_ANY_PLACEHOLDER_RE, "", pattern):
            errors.append(f"{label}: `name_pattern` uses an unknown placeholder")
    if not any(isinstance(item, Mapping) and item.get("required") is True for item in deliverables):
        errors.append(f"{where}: at least one deliverable must be required")
    return errors


def load_fetch_recipes() -> dict[str, Any]:
    """Return the validated packaged ``fetch_recipes.yaml``."""
    data = _read_yaml(FETCH_RECIPES_PATH, "fetch_recipes")
    validate_fetch_recipes(data)
    return data


def _match_recipe(recipes: Mapping[str, Any], institution_name: Any) -> tuple[str, dict[str, Any]] | None:
    key = _institution_key(institution_name)
    if not key:
        return None
    for slug, recipe in recipes.items():
        if key in recipe["aliases"] or key == _institution_key(slug):
            return str(slug), recipe
    return None


def resolve_fetch_recipe(institution_name: str) -> tuple[str, dict[str, Any]] | None:
    """Resolve ``tax_sources.institution_name`` to ``(slug, recipe)`` via recipe ``aliases``; ``None`` when unknown."""
    return _match_recipe(load_fetch_recipes()["recipes"], institution_name)


# ---------------------------------------------------------------------------
# tax_policy_overrides: read + merge
# ---------------------------------------------------------------------------


def _override_rows(conn: Any, policy: str) -> list[dict[str, Any]]:
    if conn is None or not _table_exists(conn, "tax_policy_overrides"):
        return []
    rows = conn.execute(
        """
        SELECT id, key, field, value_json, reason, actor, created_at
          FROM tax_policy_overrides
         WHERE policy = ?
         ORDER BY created_at ASC, rowid ASC
        """,
        (policy,),
    ).fetchall()
    return [
        {
            "id": row[0],
            "key": row[1],
            "field": row[2],
            "value_json": row[3],
            "reason": row[4],
            "actor": row[5],
            "created_at": row[6],
        }
        for row in rows
    ]


class _PolicySpec:
    """Per-policy merge rules shared by human gates and the hostility register."""

    def __init__(
        self,
        *,
        policy: str,
        fields: Mapping[str, str],
        entry_errors: Callable[[Mapping[str, Any]], list[str]],
        locked_fields: Callable[[Mapping[str, Any] | None, Mapping[str, Any]], tuple[str, ...]],
        new_entry: Callable[[str], dict[str, Any]] | None,
        key_pattern: re.Pattern[str],
    ) -> None:
        self.policy = policy
        self.fields = dict(fields)
        self.entry_errors = entry_errors
        self.locked_fields = locked_fields
        self.new_entry = new_entry
        self.key_pattern = key_pattern


def _gate_locked_fields(base: Mapping[str, Any] | None, effective: Mapping[str, Any]) -> tuple[str, ...]:
    if (base is not None and base.get("locked") is True) or effective.get("locked") is True:
        return LOCKED_GATE_FIELDS
    return ()


_GATES_SPEC = _PolicySpec(
    policy="human_gates",
    fields=GATE_FIELD_TYPES,
    entry_errors=lambda entry: _gate_errors(entry, "gate"),
    locked_fields=_gate_locked_fields,
    new_entry=None,
    key_pattern=_SNAKE_RE,
)
_HOSTILITY_SPEC = _PolicySpec(
    policy="hostility_register",
    fields=SITE_FIELD_TYPES,
    entry_errors=lambda entry: _site_errors(entry, "site"),
    locked_fields=lambda base, effective: (),
    new_entry=_new_site_entry,
    key_pattern=_SNAKE_RE,
)


def _apply_overrides(
    spec: _PolicySpec,
    base_entries: Mapping[str, Mapping[str, Any]],
    rows: Sequence[Mapping[str, Any]],
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Fold override rows (oldest first, last write per field wins) over ``base_entries``.

    Returns ``(entries, applied, rejected)``. A row is rejected, never applied, when it names an unknown
    key or field, carries invalid JSON, touches a locked field of a locked gate, or leaves the entry
    schema-invalid. Rejection keeps a hand-edited DB row from weakening a locked gate.
    """
    entries: dict[str, dict[str, Any]] = {key: copy.deepcopy(dict(entry)) for key, entry in base_entries.items()}
    applied: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    for row in rows:
        key, field = str(row["key"]), str(row["field"])

        def reject(why: str, *, _row=row, _key=key, _field=field) -> None:
            rejected.append({"id": _row["id"], "key": _key, "field": _field, "error": why})

        if field not in spec.fields:
            reject(f"unknown {spec.policy} field {field!r}")
            continue
        try:
            value = json.loads(row["value_json"])
        except (TypeError, ValueError):
            reject("value_json is not valid JSON")
            continue
        entry = entries.get(key)
        if entry is None:
            if spec.new_entry is None or not spec.key_pattern.fullmatch(key):
                reject(f"unknown {spec.policy} key {key!r}")
                continue
            entry = spec.new_entry(key)
        if field in spec.locked_fields(base_entries.get(key), entry):
            reject(f"{field!r} of locked entry {key!r} cannot be overridden")
            continue
        candidate = {**entry, field: value}
        problems = spec.entry_errors(candidate)
        if problems:
            reject("; ".join(problems[:3]))
            continue
        entries[key] = candidate
        applied.append({"id": row["id"], "key": key, "field": field, "value": value})
    return entries, applied, rejected


def _gates_state(conn: Any) -> dict[str, Any]:
    defaults = _default_gates()
    base = {gate["id"]: gate for gate in defaults}
    entries, applied, rejected = _apply_overrides(_GATES_SPEC, base, _override_rows(conn, "human_gates"))
    return {
        "defaults": base,
        "gates": [entries[gate["id"]] for gate in defaults],
        "applied": applied,
        "rejected": rejected,
    }


def _hostility_state(conn: Any) -> dict[str, Any]:
    defaults = _default_sites()
    base = {entry["site"]: entry for entry in defaults}
    entries, applied, rejected = _apply_overrides(_HOSTILITY_SPEC, base, _override_rows(conn, "hostility_register"))
    ordered = [entries[entry["site"]] for entry in defaults]
    ordered.extend(entries[key] for key in sorted(set(entries) - set(base)))
    return {"defaults": base, "sites": ordered, "applied": applied, "rejected": rejected}


def load_human_gates(conn: Any = None) -> dict[str, Any]:
    """Packaged gate defaults merged with DB overrides (locked fields are never overridden)."""
    return {"version": 1, "gates": _gates_state(conn)["gates"]}


def load_hostility_register(conn: Any = None) -> list[dict[str, Any]]:
    """Packaged hostility register merged with DB overrides; sites added by overrides are appended."""
    return _hostility_state(conn)["sites"]


def validate_policy_schemas(conn: Any = None) -> dict[str, Any]:
    """Validate packaged YAML defaults, fetch recipes, and ``tax_policy_overrides`` rows.

    Returns a count summary when everything is valid; otherwise raises ``ValidationError`` with
    ``error_code="policy_schema_invalid"`` listing every problem in ``context["errors"]``.
    """
    errors: list[str] = []
    counts = {"human_gates": 0, "hostility_sites": 0, "fetch_recipes": 0, "overrides": 0, "overrides_rejected": 0}
    for label, path, loader in (
        ("human_gates.yaml", HUMAN_GATES_PATH, lambda: _default_gates()),
        ("hostility_register.yaml", HOSTILITY_REGISTER_PATH, lambda: _default_sites()),
        ("fetch_recipes.yaml", FETCH_RECIPES_PATH, lambda: load_fetch_recipes()),
    ):
        try:
            loaded = loader()
        except ValidationError as exc:
            errors.append(f"{label}: {exc.user_message}")
            continue
        if label == "human_gates.yaml":
            counts["human_gates"] = len(loaded)
        elif label == "hostility_register.yaml":
            counts["hostility_sites"] = len(loaded)
        else:
            counts["fetch_recipes"] = len(loaded["recipes"])
    if conn is not None and _table_exists(conn, "tax_policy_overrides"):
        for policy in ("human_gates", "hostility_register"):
            rows = _override_rows(conn, policy)
            counts["overrides"] += len(rows)
            try:
                state = _gates_state(conn) if policy == "human_gates" else _hostility_state(conn)
            except ValidationError:
                continue  # the YAML error is already reported above
            for item in state["rejected"]:
                counts["overrides_rejected"] += 1
                errors.append(
                    f"tax_policy_overrides {policy} {item['key']}.{item['field']} ({item['id']}): {item['error']}"
                )
        known = tuple(POLICY_NAMES)
        for row in conn.execute("SELECT id, policy FROM tax_policy_overrides").fetchall():
            if row[1] not in known:
                errors.append(f"tax_policy_overrides {row[0]}: unknown policy {row[1]!r}")
    if errors:
        raise _invalid("policy_schema_invalid", errors)
    return {"ok": True, **counts}


# ---------------------------------------------------------------------------
# Preview-by-default override mutators (tax gates set / tax hostility set)
# ---------------------------------------------------------------------------


def _quote_flag(value: Any) -> str:
    text = str(value)
    return text if re.fullmatch(r"[\w./:@%+=,-]+", text) else json.dumps(text)


def _command_text(tokens: Sequence[str], options: Sequence[tuple[str, Any]], *, suffix: Sequence[str] = ()) -> str:
    parts = ["finance_cli", *tokens]
    for flag, value in options:
        if value is not None and value != "":
            parts.extend([flag, _quote_flag(value)])
    parts.extend(suffix)
    return " ".join(parts)


def _coerce_value(field: str, kind: str, raw: Any) -> Any:
    if not isinstance(raw, str):
        return raw
    text = raw.strip()
    try:
        if kind == "bool":
            parsed = json.loads(text.lower())
            if isinstance(parsed, bool):
                return parsed
        elif kind == "list":
            if text.startswith("["):
                return json.loads(text)
            return [part.strip() for part in text.split(",") if part.strip()]
        elif kind == "object":
            return json.loads(text)
        elif kind == "nullable_int":
            return None if text.lower() == "null" else int(text)
        elif kind == "nullable_str":
            if text.lower() == "null":
                return None
            return json.loads(text) if text.startswith('"') else text
        else:  # plain string
            return json.loads(text) if text.startswith('"') else text
    except (ValueError, TypeError):
        pass
    raise ValidationError(
        f"--value {raw!r} is not a valid {kind} for field {field!r}",
        error_code="invalid_policy_value",
        context={"field": field, "expected": kind},
    )


def _json_value(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _override_id(conn: Any, policy: str, key: str, field: str, value_json: str) -> str:
    """Deterministic id so a preview's plan hash equals the commit's plan hash."""
    seq = conn.execute(
        "SELECT COUNT(*) FROM tax_policy_overrides WHERE policy = ? AND key = ? AND field = ?",
        (policy, key, field),
    ).fetchone()[0]
    digest = hashlib.sha256(f"{policy}|{key}|{field}|{int(seq)}|{value_json}".encode("utf-8")).hexdigest()
    return f"tpo_{digest[:20]}"


def _preview_result(op: str, tokens: Sequence[str], data: dict[str, Any], report: str) -> dict[str, Any]:
    return {
        "data": data,
        "summary": {"dry_run": data["dry_run"], "would_change": data["would_change"]},
        "cli_report": report,
    }


def _policy_set(
    args: Any,
    conn: Any,
    *,
    spec: _PolicySpec,
    op: str,
    tokens: Sequence[str],
    key_attr: str,
    key_flag: str,
    key_label: str,
    entries_for: Callable[[Any], dict[str, Any]],
    entry_list_key: str,
) -> dict[str, Any]:
    key = _clean(getattr(args, key_attr, None))
    field = _clean(getattr(args, "field", None))
    raw_value = getattr(args, "value", None)
    commit = bool(getattr(args, "commit", False))
    reason = _clean(getattr(args, "reason", None))
    supplied = [(key_flag, key), ("--field", field), ("--value", raw_value)]
    provided = any(value is not None for _, value in supplied)
    next_command = _command_text(
        tokens, supplied, suffix=("--commit", '--reason "<why>"') if provided else ("--commit",)
    )

    missing = [flag for flag, value in supplied if value is None]
    state: dict[str, Any] | None = None
    entry: dict[str, Any] | None = None
    if key is not None and field is not None:
        # Refuse unknown/locked targets even on an incomplete invocation.
        state = entries_for(conn)
        if field not in spec.fields:
            raise ValidationError(
                f"unknown {spec.policy} field {field!r}; settable fields: {', '.join(sorted(spec.fields))}",
                error_code="unknown_field",
                context={"field": field},
            )
        effective_by_key = {
            (item["id"] if spec.policy == "human_gates" else item["site"]): item for item in state[entry_list_key]
        }
        entry = effective_by_key.get(key)
        if entry is None:
            if spec.new_entry is None:
                raise NotFoundError(
                    f"unknown {key_label} {key!r}; known: {', '.join(sorted(effective_by_key))}",
                    error_code=f"unknown_{key_label}",
                    context={key_label: key},
                )
            if not spec.key_pattern.fullmatch(key):
                raise ValidationError(
                    f"{key_label} {key!r} must be a lowercase snake_case slug", error_code=f"invalid_{key_label}"
                )
            entry = spec.new_entry(key)
        locked = spec.locked_fields(state["defaults"].get(key), entry)
        if field in locked:
            raise ValidationError(
                f"{key_label} {key!r} is locked: {field!r} cannot be overridden",
                error_code="gate_locked",
                next_steps=["finance_cli tax gates show"],
                context={key_label: key, "field": field, "locked_fields": list(locked)},
            )

    if missing:
        if commit:
            raise ValidationError(
                f"{op} requires {', '.join(missing)}",
                error_code="missing_argument",
                next_steps=[f"finance_cli {' '.join(tokens)} --help"],
                context={"missing": missing},
            )
        data = canonical_mutation_envelope(
            dry_run=True,
            would_change=0,
            plan_hash=LedgerPlan(op=op).hash,
            batch_id=None,
            backup_path=None,
            next_command=next_command,
            extra={"op": op, "missing_arguments": missing, "side_effects": []},
        )
        return _preview_result(op, tokens, data, f"{op}: {', '.join(missing)} required; nothing written")

    assert key is not None and field is not None and entry is not None
    value = _coerce_value(field, spec.fields[field], raw_value)
    candidate = {**entry, field: value}
    problems = spec.entry_errors(candidate)
    if problems:
        raise _invalid("invalid_policy_value", problems)

    old_value = entry.get(field)
    value_json = _json_value(value)
    changes = _json_value(old_value) != value_json
    extra = {
        "op": op,
        "policy": spec.policy,
        "key": key,
        "field": field,
        "old": old_value,
        "new": value,
    }
    rows: list[dict[str, Any]] = []
    override_id = None
    if changes:
        override_id = _override_id(conn, spec.policy, key, field, value_json)
        rows.append(
            {
                "table": "tax_policy_overrides",
                "pk": override_id,
                "old": None,
                "new": {"id": override_id, "policy": spec.policy, "key": key, "field": field, "value_json": value_json},
            }
        )
    plan = LedgerPlan(
        op=op, selector={"policy": spec.policy, "key": key, "field": field}, reason=reason, rows=rows
    )

    if not commit:
        data = canonical_mutation_envelope(
            dry_run=True,
            would_change=len(rows),
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=next_command,
            extra={**extra, "side_effects": []},
        )
        verb = "would set" if changes else "already set"
        return _preview_result(op, tokens, data, f"{op}: {verb} {key}.{field} = {value_json}; no changes written")

    if reason is None:
        raise ValidationError(
            "--reason is required with --commit",
            error_code="missing_reason",
            next_steps=[next_command],
        )
    if not rows:
        data = canonical_mutation_envelope(
            dry_run=False,
            would_change=0,
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=f"finance_cli tax {tokens[1]} show",
            extra={**extra, "reason": reason, "side_effects": []},
        )
        return _preview_result(op, tokens, data, f"{op}: {key}.{field} already has that value; nothing written")

    backup_path = resolve_backup(conn)
    applied_rows = [
        {
            "table": "tax_policy_overrides",
            "pk": override_id,
            "old": None,
            "new": {**rows[0]["new"], "reason": reason, "actor": "agent"},
        }
    ]
    try:
        if not conn.in_transaction:
            conn.execute("BEGIN")
        conn.execute(
            """
            INSERT INTO tax_policy_overrides (id, policy, key, field, value_json, reason, actor)
            VALUES (?, ?, ?, ?, ?, ?, 'agent')
            """,
            (override_id, spec.policy, key, field, value_json, reason),
        )
        batch_id = record_batch(conn, plan, applied_rows, backup_path=backup_path)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    data = canonical_mutation_envelope(
        dry_run=False,
        would_change=1,
        plan_hash=plan.hash,
        batch_id=batch_id,
        backup_path=backup_path,
        next_command=f"finance_cli ledger undo {batch_id} --commit",
        extra={**extra, "override_id": override_id, "reason": reason, "side_effects": ["tax_policy_overrides"]},
    )
    return _preview_result(op, tokens, data, f"{op}: committed {key}.{field} = {value_json} (batch {batch_id})")


def _result(data: dict[str, Any], summary: dict[str, Any], report: str) -> dict[str, Any]:
    return {"data": data, "summary": summary, "cli_report": report}


def handle_gates_show(args: Any, conn: Any = None) -> dict[str, Any]:
    """Read-only: effective human gates (defaults + overrides), optionally filtered by ``--phase`` / ``--id``."""
    phase = _clean(getattr(args, "phase", None))
    gate_id = _clean(getattr(args, "gate_id", None))
    if phase is not None and phase not in GATE_PHASES:
        raise ValidationError(
            f"unknown phase {phase!r}; phases: {', '.join(GATE_PHASES)}",
            error_code="invalid_phase",
            context={"phase": phase},
        )
    state = _gates_state(conn)
    gates = state["gates"]
    if gate_id is not None:
        gates = [gate for gate in gates if gate["id"] == gate_id]
        if not gates:
            raise NotFoundError(
                f"unknown gate {gate_id!r}; known: {', '.join(state['defaults'])}",
                error_code="unknown_gate",
                context={"gate_id": gate_id},
            )
    if phase is not None:
        gates = [gate for gate in gates if gate["phase"] == phase]
    data = {
        "phase": phase,
        "gates": gates,
        "count": len(gates),
        "overrides_applied": state["applied"],
        "overrides_rejected": state["rejected"],
    }
    lines = [
        f"{gate['id']}: {gate['category']} / {gate['phase']} / {gate['actor']} blocks {', '.join(gate['blocks'])}"
        f"{' (locked)' if gate['locked'] else ''}"
        for gate in gates
    ]
    report = "\n".join(lines) if lines else "No human gates match."
    return _result(data, {"gates": len(gates), "overrides_applied": len(state["applied"])}, report)


def handle_gates_set(args: Any, conn: Any) -> dict[str, Any]:
    """Preview-by-default gate override; ``--commit --reason`` writes ``tax_policy_overrides`` + ``ledger_batches``."""
    return _policy_set(
        args,
        conn,
        spec=_GATES_SPEC,
        op="tax.gates.set",
        tokens=("tax", "gates", "set"),
        key_attr="gate_id",
        key_flag="--id",
        key_label="gate",
        entries_for=_gates_state,
        entry_list_key="gates",
    )


def _find_site(state: Mapping[str, Any], name: Any) -> dict[str, Any] | None:
    key = _institution_key(name)
    if not key:
        return None
    sites: list[dict[str, Any]] = state["sites"]
    for entry in sites:
        if key == _institution_key(entry["site"]) or key in entry.get("aliases", []):
            return entry
    return None


def handle_hostility_list(args: Any, conn: Any = None) -> dict[str, Any]:
    """Read-only: effective hostility register, optionally filtered by ``--mode``."""
    mode = _clean(getattr(args, "mode", None))
    if mode is not None and mode not in ACCESS_MODES:
        raise ValidationError(
            f"unknown mode {mode!r}; modes: {', '.join(ACCESS_MODES)}",
            error_code="invalid_access_mode",
            context={"mode": mode},
        )
    state = _hostility_state(conn)
    sites = [entry for entry in state["sites"] if mode is None or entry["mode"] == mode]
    data = {
        "mode": mode,
        "sites": sites,
        "count": len(sites),
        "overrides_applied": state["applied"],
        "overrides_rejected": state["rejected"],
    }
    lines = [
        f"{entry['site']}: {entry['mode']} idle_timeout_min={entry['idle_timeout_min']}" for entry in sites
    ]
    return _result(data, {"sites": len(sites), "overrides_applied": len(state["applied"])}, "\n".join(lines) or "No sites.")


def handle_hostility_show(args: Any, conn: Any = None) -> dict[str, Any]:
    """Read-only: one effective hostility entry by site slug, alias, or institution name."""
    site = _clean(getattr(args, "site", None))
    if site is None:
        raise ValidationError("tax hostility show requires --site", error_code="missing_argument")
    state = _hostility_state(conn)
    entry = _find_site(state, site)
    if entry is None:
        raise NotFoundError(
            f"no hostility entry for {site!r}; known: {', '.join(item['site'] for item in state['sites'])}",
            error_code="unknown_site",
            next_steps=["finance_cli tax hostility list"],
            context={"site": site},
        )
    default = state["defaults"].get(entry["site"])
    data = {"site": entry, "default": default, "overridden": default is not None and default != entry}
    report = (
        f"{entry['site']}: mode={entry['mode']} idle_timeout_min={entry['idle_timeout_min']} "
        f"techniques={', '.join(entry['techniques']) or 'none'} hazards={', '.join(entry['hazards']) or 'none'}"
    )
    return _result(data, {"site": entry["site"], "mode": entry["mode"]}, report)


def handle_hostility_set(args: Any, conn: Any) -> dict[str, Any]:
    """Preview-by-default hostility override; ``--commit --reason`` writes ``tax_policy_overrides`` + ``ledger_batches``."""
    return _policy_set(
        args,
        conn,
        spec=_HOSTILITY_SPEC,
        op="tax.hostility.set",
        tokens=("tax", "hostility", "set"),
        key_attr="site",
        key_flag="--site",
        key_label="site",
        entries_for=_hostility_state,
        entry_list_key="sites",
    )


# ---------------------------------------------------------------------------
# Source resolution, driver brief, browser_task payload
# ---------------------------------------------------------------------------


def _source_view(row: Any) -> dict[str, Any]:
    return {
        "id": row["id"],
        "tax_year": row["tax_year"],
        "institution": row["institution_name"],
        "profile_label": row["profile_label"],
        "kind": row["kind"],
        "role": row["role"],
        "status": row["status"],
        "access_mode": row["access_mode"],
    }


def _resolve_site_policy(
    state_sites: Sequence[Mapping[str, Any]],
    recipes: Mapping[str, Any],
    institution_name: Any,
) -> tuple[str | None, dict[str, Any] | None, dict[str, Any] | None]:
    """Return ``(recipe_slug, recipe, register_entry)`` for an institution; any part may be ``None``."""
    matched = _match_recipe(recipes, institution_name)
    slug, recipe = matched if matched else (None, None)
    key = _institution_key(institution_name)
    entry = None
    for candidate in state_sites:
        site = candidate["site"]
        if (slug is not None and site == slug) or (
            slug is None and (key == _institution_key(site) or key in candidate.get("aliases", []))
        ):
            entry = dict(candidate)
            break
    return slug, recipe, entry


def _effective_mode(source: Mapping[str, Any], entry: Mapping[str, Any] | None, recipe: Mapping[str, Any] | None) -> str:
    return (
        _clean(source.get("access_mode"))
        or (entry["mode"] if entry else None)
        or (recipe["mode"] if recipe else None)
        or DEFAULT_HOSTILITY_MODE
    )


def _books_baseline(conn: Any, source_row: Any, year: int) -> dict[str, Any]:
    source_id = str(source_row["id"])
    live = tax_sources._live_evidence(conn, source_id)  # noqa: SLF001 - same package, read-only
    linked = tax_sources._linked_account_ids(conn, source_id)  # noqa: SLF001
    month_cells, form_cells = tax_sources.source_matrix(conn, source_row, year, live_rows=live, linked_accounts=linked)
    ledger_rows = tax_sources._ledger_rows(conn, linked, list(month_cells), year)  # noqa: SLF001
    return {"matrix": month_cells, "ledger_rows": ledger_rows, "expected_forms": form_cells}


def _missing_months(baseline: Mapping[str, Any]) -> list[str]:
    matrix = baseline.get("matrix") or {}
    return sorted(month for month, cell in matrix.items() if str(cell).split(":", 1)[0] not in _ACQUIRED_CELLS)


def _join(values: Any, empty: str) -> str:
    items = [str(item) for item in (values or ())]
    return ", ".join(items) if items else empty


def render_driver_brief(
    *,
    source: Mapping[str, Any],
    hostility: Mapping[str, Any],
    recipe: Mapping[str, Any] | None,
    institution_slug: str,
    baseline: Mapping[str, Any],
    tab: str,
    job_id: str | None = None,
) -> str:
    """Pure, deterministic projection of the driver-brief template (``str.format_map``)."""
    policy = hostility.get("policy") or {}
    probe = (recipe or {}).get("login_probe") or {}
    idle = hostility.get("idle_timeout_min")
    techniques = list(hostility.get("techniques") or ())
    if not techniques and recipe:
        techniques = [recipe["technique"], *recipe.get("fallback_techniques", [])]
    if recipe:
        fallbacks = _join(recipe.get("fallback_techniques"), "none")
        recipe_summary = (
            f"{recipe['technique']}, then {fallbacks} "
            f"(recipe mode `{recipe['mode']}`, verified {recipe.get('verified_on') or 'unknown'})"
        )
    else:
        recipe_summary = "no per-site recipe is recorded; follow the generic download recipe in section 3"
    ledger_rows = baseline.get("ledger_rows") or {}
    books = (
        ", ".join(f"{month}: {ledger_rows[month]} rows" for month in sorted(ledger_rows))
        if ledger_rows
        else "no ledger accounts are linked to this source, so there are no ledger row counts"
    )
    missing = _missing_months(baseline)
    context = {
        "institution_label": str(source.get("institution") or institution_slug),
        "source_id": str(source["id"]),
        "tax_year": str(source["tax_year"]),
        "source_kind": str(source.get("kind") or "unknown"),
        "source_role": str(source.get("role") or "unknown"),
        "profile_label": str(source.get("profile_label") or "default"),
        "tab_name": str(tab).strip(),
        "login_probe_url": str(probe.get("url") or "unknown"),
        "login_probe_selector": str(probe.get("selector") or "unknown"),
        "never_actions": _join(policy.get("never"), "none"),
        "attestation_policy": str(policy.get("attestations") or HOSTILITY_POLICY_ATTESTATIONS),
        "interstitial_policy": str(policy.get("interstitial") or HOSTILITY_POLICY_INTERSTITIAL),
        "access_mode": str(hostility.get("mode") or DEFAULT_HOSTILITY_MODE),
        "idle_timeout_min": "unknown" if idle is None else str(idle),
        "hazards": _join(hostility.get("hazards"), "none recorded"),
        "techniques": _join(techniques, "none recorded"),
        "fetch_recipe_summary": recipe_summary,
        "fetch_recipe_doc": str((recipe or {}).get("reference_doc") or FETCH_RECIPES_REL_PATH),
        "institution_slug": institution_slug,
        "missing_months": ", ".join(missing) if missing else "NONE",
        "books_baseline": books,
        "job_id_placeholder": job_id or "<job_id>",
    }
    template = DRIVER_BRIEF_TEMPLATE_PATH.read_text(encoding="utf-8")
    needed = {name for _, name, _, _ in string.Formatter().parse(template) if name}
    if needed != DRIVER_BRIEF_FIELDS or set(context) != DRIVER_BRIEF_FIELDS:
        raise ValidationError(
            f"driver_brief.md.tmpl placeholders {sorted(needed ^ DRIVER_BRIEF_FIELDS)} do not match DRIVER_BRIEF_FIELDS",
            error_code="driver_brief_template_mismatch",
        )
    return template.format_map(context)


def _load_source(conn: Any, source_id: Any, year: int | None) -> tuple[Any, int]:
    row = tax_sources.get_source(conn, str(source_id))
    tax_year = int(row["tax_year"])
    if year is not None and int(year) != tax_year:
        raise ValidationError(
            f"source {row['id']!r} belongs to tax year {tax_year}, not {int(year)}",
            error_code="source_year_mismatch",
            context={"source_id": row["id"], "tax_year": tax_year, "requested_year": int(year)},
        )
    return row, tax_year


def build_driver_brief(conn: Any, *, source_id: str, tab: str, year: int | None = None) -> dict[str, Any]:
    """Read-only driver brief for one ``tax_sources`` row, from the register, recipes and books baseline."""
    row, tax_year = _load_source(conn, source_id, year)
    tab_name = _clean(tab)
    if tab_name is None:
        raise ValidationError(
            "--tab is required: a driver works in exactly one named browser tab",
            error_code="tab_required",
            next_steps=[f"finance_cli tax driver-brief --source {row['id']} --tab <name>"],
        )
    source = _source_view(row)
    recipes = load_fetch_recipes()["recipes"]
    slug, recipe, entry = _resolve_site_policy(load_hostility_register(conn), recipes, source["institution"])
    mode = _effective_mode(source, entry, recipe)
    hostility = {**(entry or _new_site_entry(slug or (_institution_key(source["institution"]) or "unknown")))}
    hostility["mode"] = mode
    baseline = _books_baseline(conn, row, tax_year)
    institution_slug = slug or (entry["site"] if entry else None) or _institution_key(source["institution"]) or "institution"
    brief = render_driver_brief(
        source=source,
        hostility=hostility,
        recipe=recipe,
        institution_slug=institution_slug,
        baseline=baseline,
        tab=tab_name,
    )
    return {
        "brief": brief,
        "source_id": source["id"],
        "tab": tab_name,
        "tax_year": tax_year,
        "institution": source["institution"],
        "institution_slug": institution_slug,
        "access_mode": mode,
        "missing_months": _missing_months(baseline),
    }


_GENERIC_DELIVERABLES: tuple[dict[str, Any], ...] = (
    {"name_pattern": "{institution_slug}_{last4}_stmt_{year}_{month}.pdf", "required": True, "kind": "stmt"},
    {"name_pattern": "{institution_slug}_{last4}_activity_{year}.csv", "required": False, "kind": "activity"},
    {"name_pattern": "{institution_slug}_{last4}_1099_{year}.pdf", "required": False, "kind": "1099"},
)
_STOP_IF: tuple[str, ...] = ("not_logged_in", "mfa", "attestation", "interstitial", "identity_check", "captcha")


def build_browser_task_payload(conn: Any, *, source_id: str, year: int | None = None) -> dict[str, Any]:
    """Deterministic ``browser_task.v1`` payload for one ``tax_sources`` row (no secrets, no timestamps)."""
    row, tax_year = _load_source(conn, source_id, year)
    source = _source_view(row)
    recipes = load_fetch_recipes()["recipes"]
    slug, recipe, entry = _resolve_site_policy(load_hostility_register(conn), recipes, source["institution"])
    mode = _effective_mode(source, entry, recipe)
    policy = (entry or _new_site_entry("unknown"))["policy"]
    deliverables = [dict(item) for item in (recipe["deliverables"] if recipe else _GENERIC_DELIVERABLES)]
    probe = dict(recipe["login_probe"]) if recipe else {"url": None, "selector": None}
    hard_rules = [
        "No money movement and no account-settings changes; read and download only"
        f" (never on this site: {_join(policy['never'], 'none')}).",
        "Stop at auth: on a login form, MFA prompt, lock or session-expired screen, or a failed login probe, "
        "stop and report auth_blocked; never retry the login.",
        "No credentials: never type, request, read, store, echo, or log a username, passphrase, one-time code, "
        "security answer, or token.",
        "No attestations: never tick, sign, or answer an attestation, income-certification, or consent control "
        "for the human.",
        f"Interstitials: policy {policy['interstitial']}; never bypass an income prompt, identity check, or "
        "step-up screen with a direct URL or a script.",
        "Timebox: two failed attempts per deliverable, then report auth_blocked or partial.",
        "Verify every file before counting it: magic bytes and size; download waits use a timeout of at most 25000 ms.",
    ]
    return {
        "schema": "browser_task.v1",
        "institution_id": source["id"],
        "institution": source["institution"],
        "institution_slug": slug or (entry["site"] if entry else None) or _institution_key(source["institution"]),
        "profile_label": source["profile_label"],
        "tax_year": tax_year,
        "browser_mode": mode,
        "idle_timeout_min": entry["idle_timeout_min"] if entry else None,
        "technique": recipe["technique"] if recipe else None,
        "fallback_techniques": list(recipe["fallback_techniques"]) if recipe else [],
        "steps": list(recipe["steps"]) if recipe else [],
        "reference_doc": recipe["reference_doc"] if recipe else None,
        "recipe_verified_on": recipe["verified_on"] if recipe else None,
        "deliverables": deliverables,
        "login_probe": probe,
        "hard_rules": hard_rules,
        "stop_if": list(_STOP_IF),
    }


# ---------------------------------------------------------------------------
# tax connect board
# ---------------------------------------------------------------------------


def _latest_login_states(conn: Any, year: int) -> dict[str, str]:
    if not _table_exists(conn, "tax_gate_events"):
        return {}
    rows = conn.execute(
        """
        SELECT reason
          FROM tax_gate_events
         WHERE year = ? AND event = 'login_state'
         ORDER BY at_utc ASC, rowid ASC
        """,
        (year,),
    ).fetchall()
    latest: dict[str, str] = {}
    for row in rows:
        try:
            payload = json.loads(row[0] or "")
        except (TypeError, ValueError):
            continue
        if isinstance(payload, Mapping) and payload.get("source_id") and payload.get("state"):
            latest[str(payload["source_id"])] = str(payload["state"])
    return latest


def _journal_jobs(data_dir: Path | None, registry: Any) -> dict[str, dict[str, Any]]:
    """Read-only raw job rows (including ``payload``) from a registry or the TaskRegistry journal file."""
    from .commands import agent_cmd

    if registry is not None:
        jobs: dict[str, dict[str, Any]] = {}
        for task_id, entry in registry._tasks.items():  # noqa: SLF001 - same projection ``agent job`` uses
            projected = agent_cmd._project_task_entry(entry)  # noqa: SLF001
            jobs[str(task_id)] = {**projected, "payload": (entry.metadata or {}).get("payload")}
        return jobs
    path = agent_cmd.journal_path_for(data_dir)
    if not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    jobs_raw = raw.get("jobs") if isinstance(raw, Mapping) else None
    if not isinstance(jobs_raw, Mapping):
        return {}
    return {str(job_id): dict(job) for job_id, job in jobs_raw.items() if isinstance(job, Mapping)}


def _awaiting_human_jobs(jobs: Mapping[str, Mapping[str, Any]], year: int) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for job_id in sorted(jobs):
        job = jobs[job_id]
        gates = list(job.get("open_human_gates") or ())
        if str(job.get("state")) not in {"parked", "awaiting_approval"} or not gates:
            continue
        payload = job.get("payload") if isinstance(job.get("payload"), Mapping) else {}
        payload_year = payload.get("tax_year")
        if payload_year is not None and payload_year != year:
            continue
        out.append(
            {
                "job_id": job_id,
                "task_type": job.get("task_type"),
                "state": job.get("state"),
                "institution_id": payload.get("institution_id"),
                "tax_year": payload_year,
                "open_human_gates": gates,
            }
        )
    return out


def build_connect_board(
    conn: Any,
    *,
    year: int | None = None,
    data_dir: Path | None = None,
    registry: Any = None,
) -> dict[str, Any]:
    """Read-only pre-flight board: sources ordered by access mode, login state, and awaiting-human jobs."""
    from .advisory.tax_tables import default_prep_year

    tax_year = int(default_prep_year() if year is None else year)
    recipes = load_fetch_recipes()["recipes"]
    sites = load_hostility_register(conn)
    login_states = _latest_login_states(conn, tax_year)
    awaiting = _awaiting_human_jobs(_journal_jobs(data_dir, registry), tax_year)
    awaiting_sources = {str(job["institution_id"]) for job in awaiting if job["institution_id"]}

    rows: list[dict[str, Any]] = []
    for row in conn.execute(
        "SELECT * FROM tax_sources WHERE tax_year = ? AND status = 'active' ORDER BY institution_name, profile_label, id",
        (tax_year,),
    ).fetchall():
        source = _source_view(row)
        slug, recipe, entry = _resolve_site_policy(sites, recipes, source["institution"])
        probe = recipe["login_probe"] if recipe else {}
        rows.append(
            {
                "source_id": source["id"],
                "institution": source["institution"],
                "profile_label": source["profile_label"],
                "kind": source["kind"],
                "browser_mode": _effective_mode(source, entry, recipe),
                "idle_timeout_min": entry["idle_timeout_min"] if entry else None,
                "login_probe": {"url": probe.get("url"), "selector": probe.get("selector")},
                "login_state": login_states.get(source["id"], "unknown"),
                "awaiting_login": source["id"] in awaiting_sources,
                "recipe": slug,
                "hostility_site": entry["site"] if entry else None,
            }
        )

    def sort_key(item: Mapping[str, Any]) -> tuple[Any, ...]:
        return (
            _QUEUE_MODE_RANK.get(item["browser_mode"], len(_QUEUE_MODE_RANK)),
            str(item["institution"]).casefold(),
            str(item["profile_label"] or ""),
            item["source_id"],
        )

    queue = sorted((item for item in rows if item["browser_mode"] in _QUEUE_MODE_RANK), key=sort_key)
    manual = sorted((item for item in rows if item["browser_mode"] not in _QUEUE_MODE_RANK), key=sort_key)
    return {
        "year": tax_year,
        "queue": queue,
        "manual_upload": manual,
        "awaiting_human_jobs": awaiting,
        "pending_login_batch": bool(awaiting),
    }


def new_job_id() -> str:
    """Fresh ``browser_task`` job id (random; the journal merges by id)."""
    return f"browser_task_{uuid4().hex[:12]}"
