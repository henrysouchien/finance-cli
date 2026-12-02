"""Guided setup and onboarding commands."""

from __future__ import annotations

import inspect
import configparser
import importlib.util
import os
import re
import shutil
import subprocess
import webbrowser
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
import yaml

from ..advisory.tax_tables import default_year
from ..category_seed import seed_standard_ledger
from ..config import PACKAGE_TEMPLATE_DIR, DEFAULT_ENV_PATH, PROJECT_ROOT, get_db_path
from ..db import _connected_main_db_path, resolve_target
from ..ledger_guard import write_counts
from ..user_rules import CANONICAL_CATEGORIES, resolve_rules_path
from . import db_cmd, plaid_cmd
from .tax_cmd import verify_tax_year

_ENV_DISABLE_VALUES = {"1", "true", "yes"}

_ENV_TEMPLATE = """# finance_cli environment configuration
# Fill in your values below.

# --- Plaid (required for bank sync) ---
PLAID_CLIENT_ID=
PLAID_SECRET=
PLAID_ENV=sandbox
# After Plaid hosted link completes, user is redirected here.
PLAID_COMPLETION_REDIRECT_URI=https://cashnerd.ai/plaid/complete

# --- AWS (for Plaid token storage) ---
# boto3 credential chain is used (env vars, profile, or IAM role).
# Set region; access keys only needed if not using profile/role.
# AWS_ACCESS_KEY_ID=
# AWS_SECRET_ACCESS_KEY=
AWS_DEFAULT_REGION=us-east-1

# --- AI categorization (optional) ---
# OPENAI_API_KEY=
# ANTHROPIC_API_KEY=

# --- Optional integrations ---
# BSC_API_KEY=
# AZURE_DI_ENDPOINT=
# AZURE_DI_KEY=
# SCHWAB_APP_KEY=
# SCHWAB_APP_SECRET=
"""


def _plaid_client_attr(name: str):
    from .. import plaid_client

    return getattr(plaid_client, name)


def _plaid_unavailable_error() -> type[Exception]:
    return _plaid_client_attr("PlaidUnavailableError")


def complete_link_session(*args, **kwargs):
    return _plaid_client_attr("complete_link_session")(*args, **kwargs)


def config_status(*args, **kwargs):
    return _plaid_client_attr("config_status")(*args, **kwargs)


def create_hosted_link_session(*args, **kwargs):
    return _plaid_client_attr("create_hosted_link_session")(*args, **kwargs)


def refresh_balances(*args, **kwargs):
    return _plaid_client_attr("refresh_balances")(*args, **kwargs)


def run_sync(*args, **kwargs):
    return _plaid_client_attr("run_sync")(*args, **kwargs)


def sanitize_client_user_id(*args, **kwargs):
    return _plaid_client_attr("sanitize_client_user_id")(*args, **kwargs)


def _sanitize_plaid_status_for_setup(plaid_status: dict[str, Any]) -> dict[str, Any]:
    sanitized = dict(plaid_status)
    items = plaid_status.get("items") or []
    sanitized_items: list[Any] = []
    for item in items:
        if isinstance(item, dict):
            sanitized_items.append(
                {
                    key: value
                    for key, value in item.items()
                    if key not in {"access_token_ref", "sync_cursor"}
                }
            )
        else:
            sanitized_items.append(item)
    sanitized["items"] = sanitized_items
    sanitized["token_missing_count"] = int(
        plaid_status.get("token_missing_count")
        or sum(1 for item in sanitized_items if isinstance(item, dict) and bool(item.get("token_missing")))
    )
    return sanitized


def _plaid_token_missing_next_step(plaid_status: dict[str, Any]) -> str | None:
    token_missing_count = int(plaid_status.get("token_missing_count") or 0)
    if token_missing_count <= 0:
        return None

    missing_items = [
        item
        for item in plaid_status.get("items") or []
        if isinstance(item, dict) and bool(item.get("token_missing"))
    ]
    if len(missing_items) == 1:
        plaid_item_id = str(missing_items[0].get("plaid_item_id") or "").strip()
        if plaid_item_id:
            return (
                "One Plaid item is active but missing its token reference; "
                f"run `finance_cli plaid unlink --item {plaid_item_id}` and reconnect."
            )
    return (
        f"{token_missing_count} Plaid items are active but missing token references; "
        "remove the stale local items and reconnect."
    )


def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser(
        "setup",
        parents=[format_parent],
        help="Establish and verify your financial foundation",
    )
    setup_sub = parser.add_subparsers(dest="setup_command", required=True)

    p_check = setup_sub.add_parser("check", parents=[format_parent], help="Verify financial foundation readiness")
    p_check.add_argument(
        "--profile",
        choices=["tax"],
        default=None,
        help="Run profile-specific preflight checks (e.g. tax)",
    )
    p_check.add_argument("--year", type=int, default=None, help="Tax year for profile checks")
    p_check.add_argument(
        "--probe",
        action="store_true",
        default=False,
        help="Run live network/CLI probes where supported",
    )
    p_check.add_argument(
        "--probe-stripe-live",
        action="store_true",
        default=False,
        help="Explicitly run `stripe balance retrieve --live` (triggers OS keychain / live-mode API read)",
    )
    p_check.set_defaults(func=handle_check, command_name="setup.check")

    p_init = setup_sub.add_parser(
        "init",
        parents=[format_parent],
        help="Establish financial foundation: categories and config",
    )
    p_init.add_argument("--dry-run", action="store_true")
    p_init.set_defaults(func=handle_init, command_name="setup.init")

    p_connect = setup_sub.add_parser(
        "connect",
        parents=[format_parent],
        help="Connect a bank to start building financial history",
    )
    p_connect.add_argument("--user-id", default="default")
    p_connect.add_argument("--include-liabilities", action="store_true")
    p_connect.add_argument("--timeout", type=int, default=300)
    p_connect.add_argument("--skip-sync", action="store_true")
    p_connect.add_argument("--open-browser", action="store_true")
    p_connect.set_defaults(func=handle_connect, command_name="setup.connect")

    p_status = setup_sub.add_parser("status", parents=[format_parent], help="Show financial foundation health dashboard")
    p_status.set_defaults(func=handle_status, command_name="setup.status")


def _resolve_env_path() -> Path:
    env_override = os.getenv("FINANCE_CLI_ENV_FILE")
    env_path = Path(env_override).expanduser() if env_override else DEFAULT_ENV_PATH
    return env_path.resolve()


def _build_check(
    check_id: str,
    label: str,
    status: str,
    detail: str,
    next_step: str | None = None,
    *,
    scope: str | None = None,
    **extra: Any,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "id": check_id,
        "label": label,
        "status": status,
        "detail": detail,
    }
    if next_step:
        payload["next_step"] = next_step
    if scope is not None:
        payload["scope"] = scope
    payload.update(extra)
    return payload


def _aws_profile_region() -> str:
    """Region of the active AWS profile, read from the shared config file as botocore resolves it."""
    config_path = Path(os.getenv("AWS_CONFIG_FILE") or "~/.aws/config").expanduser()
    profile = str(os.getenv("AWS_PROFILE") or os.getenv("AWS_DEFAULT_PROFILE") or "default").strip()
    parser = configparser.RawConfigParser()
    parser.read(config_path, encoding="utf-8")
    section = "default" if profile == "default" else f"profile {profile}"
    return str(parser.get(section, "region", fallback="") or "").strip()


def _aws_readiness() -> dict[str, Any]:
    # Presence only: importing boto3 pulls in urllib3, which opens a socket at import time.
    if importlib.util.find_spec("boto3") is None:
        return {
            "ok": False,
            "has_boto3": False,
            "region": None,
            "region_source": None,
            "error": "boto3 not installed",
        }

    env_default = str(os.getenv("AWS_DEFAULT_REGION") or "").strip()
    if env_default:
        return {
            "ok": True,
            "has_boto3": True,
            "region": env_default,
            "region_source": "AWS_DEFAULT_REGION",
            "error": None,
        }

    env_region = str(os.getenv("AWS_REGION") or "").strip()
    if env_region:
        return {
            "ok": True,
            "has_boto3": True,
            "region": env_region,
            "region_source": "AWS_REGION",
            "error": None,
        }

    try:
        region_from_profile = _aws_profile_region()
    except (OSError, configparser.Error) as exc:
        return {
            "ok": False,
            "has_boto3": True,
            "region": None,
            "region_source": None,
            "error": f"Unable to resolve AWS profile region: {exc}",
        }

    if region_from_profile:
        return {
            "ok": True,
            "has_boto3": True,
            "region": region_from_profile,
            "region_source": "aws_profile",
            "error": None,
        }

    return {
        "ok": False,
        "has_boto3": True,
        "region": None,
        "region_source": None,
        "error": "AWS region missing (set AWS_DEFAULT_REGION/AWS_REGION or configure profile region)",
    }


def _category_coverage(conn) -> dict[str, Any]:
    rows = conn.execute("SELECT name FROM categories").fetchall()
    existing = {str(row["name"]).strip().lower() for row in rows if str(row["name"]).strip()}
    expected = sorted(CANONICAL_CATEGORIES)
    missing = [name for name in expected if name.lower() not in existing]
    total_expected = len(CANONICAL_CATEGORIES)
    return {
        "expected_total": total_expected,
        "present_count": total_expected - len(missing),
        "missing_count": len(missing),
        "missing": missing,
    }


# ---------------------------------------------------------------------------
# Tax-profile check-provider registry (`setup check --profile tax`)
#
# Other plans register providers via `register_tax_check_provider` instead of
# editing `_run_env_checks`. Providers are called with keyword arguments
# `conn`, `db_path`, `year`, `probe` and return one check dict or a list of them
# (use `_build_check`); `id`/`label` default to the provider's and `scope` is
# always the provider's declared scope.
# ---------------------------------------------------------------------------

_TAX_CHECK_SCOPES = frozenset({"client", "server"})
_EXTERNAL_SKILLS_YAML_PATH = PACKAGE_TEMPLATE_DIR / "tax" / "external_skills.yaml"
_EXTERNAL_SKILLS_YAML_ENV = "FINANCE_CLI_EXTERNAL_SKILLS_YAML"
_HUMAN_GATES_YAML_PATH = PACKAGE_TEMPLATE_DIR / "tax" / "human_gates.yaml"
_BACKUP_FRESH_HOURS = 24
_STRIPE_PROBE_TIMEOUT_SECONDS = 10
_AI_KEY_NAMES = ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")
_BROWSER_MODE_PROBE = {
    "how": "browser.targets({app:{relay:true}})",
    "record_command": "finance_cli tax gate-event record --type browser_mode --commit --reason ...",
}


@dataclass(frozen=True)
class TaxCheckProvider:
    check_id: str
    label: str
    scope: str
    fn: Callable[..., dict[str, Any] | list[dict[str, Any]]]
    order: int = 100


_TAX_CHECK_PROVIDERS: dict[str, TaxCheckProvider] = {}


def register_tax_check_provider(
    check_id: str,
    fn: Callable[..., Any],
    *,
    scope: str = "server",
    label: str | None = None,
    order: int = 100,
) -> None:
    """Register (or replace) a `setup check --profile tax` provider."""
    _TAX_CHECK_PROVIDERS[check_id] = TaxCheckProvider(
        check_id=check_id,
        label=label if label is not None else check_id,
        scope=scope,
        fn=fn,
        order=order,
    )


def unregister_tax_check_provider(check_id: str) -> None:
    _TAX_CHECK_PROVIDERS.pop(check_id, None)


def get_tax_check_providers() -> list[TaxCheckProvider]:
    return sorted(_TAX_CHECK_PROVIDERS.values(), key=lambda provider: (provider.order, provider.check_id))


def validate_tax_check_registry() -> None:
    for key, provider in _TAX_CHECK_PROVIDERS.items():
        if not str(provider.check_id or "").strip():
            raise ValueError(f"tax check provider registered as {key!r} has an empty check_id")
        if provider.scope not in _TAX_CHECK_SCOPES:
            raise ValueError(
                f"tax check provider {provider.check_id!r} has invalid scope {provider.scope!r}; "
                "expected 'client' or 'server'"
            )
        if not callable(provider.fn):
            raise ValueError(f"tax check provider {provider.check_id!r} has a non-callable fn")


def _table_exists(conn, name: str) -> bool:
    row = conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (name,)).fetchone()
    return row is not None


def _dotenv_has_key(env_path: Path, key: str) -> bool:
    if not env_path.is_file():
        return False
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        name, sep, value = line.partition("=")
        if sep and name.strip() == key and value.strip().strip("'\""):
            return True
    return False


def _parse_iso_utc(raw: Any) -> datetime | None:
    text = str(raw or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)


def _version_tuple(raw: Any) -> tuple[int, ...] | None:
    parts = re.findall(r"\d+", str(raw or ""))
    return tuple(int(part) for part in parts) if parts else None


def _skill_frontmatter(path: Path) -> dict[str, Any]:
    text = path.read_text(encoding="utf-8")
    if not text.startswith("---"):
        return {}
    sections = text.split("---", 2)
    if len(sections) < 3:
        return {}
    loaded = yaml.safe_load(sections[1])
    return loaded if isinstance(loaded, dict) else {}


def _skill_probe_candidates(raw_path: str) -> list[Path]:
    if raw_path == "~" or raw_path.startswith("~/"):
        return [Path.home() / raw_path[2:]]
    path = Path(raw_path)
    if path.is_absolute():
        return [path]
    candidates = [PROJECT_ROOT / path]
    cwd_candidate = Path.cwd() / path
    if cwd_candidate not in candidates:
        candidates.append(cwd_candidate)
    return candidates


def _probe_external_skill(skill: dict[str, Any]) -> dict[str, Any]:
    """Probe one skill on disk; return {installed, version, path, problem}."""
    skill_name = str(skill.get("name") or skill.get("id") or "").strip()
    min_version = str(skill.get("min_version") or "").strip()
    for raw_path in skill.get("probe_paths") or []:
        for candidate in _skill_probe_candidates(str(raw_path)):
            if not candidate.is_file():
                continue
            frontmatter = _skill_frontmatter(candidate)
            explicit_version = frontmatter.get("version")
            if explicit_version is None or str(explicit_version).strip() == "":
                return {"installed": True, "version": "installed", "path": str(candidate), "problem": None}
            version = str(explicit_version).strip()
            if min_version:
                have, need = _version_tuple(version), _version_tuple(min_version)
                if have is None or need is None:
                    problem = f"{skill_name} version {version!r} is not comparable to min_version {min_version}"
                    return {"installed": True, "version": version, "path": str(candidate), "problem": problem}
                if have < need:
                    problem = f"{skill_name} version {version} at {candidate} is older than min_version {min_version}"
                    return {"installed": True, "version": version, "path": str(candidate), "problem": problem}
            return {"installed": True, "version": version, "path": str(candidate), "problem": None}
    return {"installed": False, "version": None, "path": None, "problem": f"{skill_name} not found on disk"}


def _check_ledger_target_tax(*, conn, db_path, year, probe) -> dict[str, Any]:
    target = resolve_target(conn, db_path=db_path, year=year)
    status, next_step = "OK", None
    summary = (
        f"DB {target['db_path']} ({target['storage_mode']}): txn_total={target['txn_total']}, "
        f"txn_year={target['txn_year']}, accounts={target['accounts']}, env_source={target['env_source']}"
    )
    if target.get("wrong_db_trap"):
        status = "FAIL"
        next_step = f"export FINANCE_CLI_DATA_DIR={target['candidate_data_dir']}"
        summary = (
            f"Default database at {target['db_path']} ({target['storage_mode']}) has "
            f"{'txn_year=0 for ' + str(year) if year is not None else 'txn_total=0'} "
            f"(env_source={target['env_source']}) while candidate data dir {target['candidate_data_dir']} is populated"
        )
    elif year is not None and int(target.get("txn_year") or 0) == 0:
        status = "WARN"
        next_step = f"Import {year} statements or set FINANCE_CLI_DATA_DIR to the data directory holding the {year} ledger."
        summary = f"No {year} transactions in this ledger. {summary}"
    check = _build_check("ledger_target", "Ledger Target", status, summary, next_step)
    for field in ("db_path", "storage_mode", "txn_total", "txn_year", "accounts", "source_mix", "env_source", "candidate_data_dir"):
        check[field] = target.get(field)
    return check


def _check_backup_fresh(*, conn, db_path, year, probe) -> dict[str, Any]:
    cutoff = datetime.now(timezone.utc) - timedelta(hours=_BACKUP_FRESH_HOURS)
    newest: datetime | None = None
    if _table_exists(conn, "backup_log"):
        try:
            rows = conn.execute(
                """
                SELECT COALESCE(NULLIF(trim(signature_verified_at), ''), created_at) AS verified_at
                  FROM backup_log
                 WHERE (status = 'verified' OR (signature_verified_at IS NOT NULL AND trim(signature_verified_at) != ''))
                   AND backup_type IN ('local', 'offhost')
                """
            ).fetchall()
        except Exception:
            rows = conn.execute(
                """
                SELECT created_at AS verified_at
                  FROM backup_log
                 WHERE status = 'verified'
                   AND backup_type IN ('local', 'offhost')
                """
            ).fetchall()
        for row in rows:
            created = _parse_iso_utc(row["verified_at"])
            if created is not None and (newest is None or created > newest):
                newest = created
    if newest is not None and newest >= cutoff:
        return _build_check(
            "backup_fresh",
            "Backup Fresh",
            "OK",
            f"Newest verified backup at {newest.isoformat()} (within {_BACKUP_FRESH_HOURS} h)",
        )
    detail = (
        f"No verified backup within {_BACKUP_FRESH_HOURS} h"
        + (f" (newest verified {newest.isoformat()})" if newest is not None else "")
    )
    return _build_check(
        "backup_fresh",
        "Backup Fresh",
        "WARN",
        detail,
        "finance_cli db backup && finance_cli db verify-backup <bundle>",
    )


def _check_provider_credits(*, conn, db_path, year, probe, rules_path: Path | None = None) -> dict[str, Any]:
    env_path = _resolve_env_path()
    dotenv_disabled = str(os.getenv("FINANCE_CLI_DISABLE_DOTENV") or "").strip().lower() in _ENV_DISABLE_VALUES
    present = {
        key: bool(str(os.getenv(key) or "").strip()) or (not dotenv_disabled and _dotenv_has_key(env_path, key))
        for key in _AI_KEY_NAMES
    }
    summary = " ".join(f"{key}={value}" for key, value in present.items())
    if probe and any(present.values()):
        from .. import ai_client

        provider_map = [("claude", "ANTHROPIC_API_KEY"), ("openai", "OPENAI_API_KEY")]
        ok_providers: list[str] = []
        probe_errors: list[str] = []
        for provider_name, env_key in provider_map:
            if not present.get(env_key):
                continue
            try:
                ai_client.send_request(
                    provider_name,
                    system_prompt="Reply OK.",
                    user_prompt="OK",
                    model=ai_client.default_model(provider_name),
                    max_tokens=5,
                    timeout=10,
                )
                ok_providers.append(provider_name)
            except Exception as exc:
                probe_errors.append(f"{provider_name}: {exc}")
        if ok_providers:
            return _build_check(
                "provider_credits",
                "Provider Credits",
                "OK",
                f"Live provider probe OK ({', '.join(ok_providers)}; {summary})",
            )
        return _build_check(
            "provider_credits",
            "Provider Credits",
            "FAIL",
            f"No usable extraction backend ({'; '.join(probe_errors) or summary})",
            "Verify ANTHROPIC_API_KEY or OPENAI_API_KEY credentials and credit balance",
        )
    if any(present.values()):
        return _build_check(
            "provider_credits",
            "Provider Credits",
            "OK",
            f"{summary} (key presence only; no live credit probe)",
        )
    others = _non_ai_statement_backends(conn, rules_path)
    if others:
        return _build_check(
            "provider_credits",
            "Provider Credits",
            "OK",
            f"Statement extraction ready with {', '.join(others)}; AI keys not needed ({summary})",
        )
    return _build_check(
        "provider_credits",
        "Provider Credits",
        "FAIL" if probe else "WARN",
        f"No usable extraction backend: {summary}",
        "Set BSC_API_KEY (bank statement converter), or ANTHROPIC_API_KEY or OPENAI_API_KEY, in .env",
    )


_URL_STRIP_RE = re.compile(r"https?://\S+")


_STRIPE_CONFIG_KEY_MARKERS = ("live_mode_api_key", "test_mode_api_key", "device_name", "[default]")
_STRIPE_LOGIN_NEXT_STEP = "Run `stripe login` to pair the Stripe CLI (90-day key expiry)"


def _stripe_config_reference_present() -> bool:
    """True when a Stripe key/profile reference exists; never reads secret values or the keychain."""
    if str(os.getenv("STRIPE_API_KEY") or "").strip():
        return True
    config_paths: list[Path] = []
    xdg = str(os.getenv("XDG_CONFIG_HOME") or "").strip()
    if xdg:
        config_paths.append(Path(xdg).expanduser() / "stripe" / "config.toml")
    config_paths.append(Path.home() / ".config" / "stripe" / "config.toml")
    for config_path in config_paths:
        try:
            text = config_path.read_text(encoding="utf-8")
        except OSError:
            continue
        if any(marker in text for marker in _STRIPE_CONFIG_KEY_MARKERS):
            return True
    return False


def _stripe_live_probe(binary: str) -> dict[str, Any]:
    """Explicit opt-in path: the only place `stripe` is executed."""
    try:
        completed = subprocess.run(
            [binary, "--version"],
            capture_output=True,
            text=True,
            timeout=_STRIPE_PROBE_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return _build_check(
            "stripe_cli",
            "Stripe CLI",
            "WARN",
            f"`stripe --version` failed: {exc}",
            "Install Stripe CLI (stripe) and run stripe login",
            live_probe_executed=True,
        )
    version_line = (completed.stdout or completed.stderr or "").strip().splitlines()
    if completed.returncode != 0:
        return _build_check(
            "stripe_cli",
            "Stripe CLI",
            "WARN",
            f"`stripe --version` exited {completed.returncode}",
            "Install Stripe CLI (stripe) and run stripe login",
            live_probe_executed=True,
        )
    version_str = version_line[0] if version_line else "version unknown"
    try:
        live_completed = subprocess.run(
            [binary, "balance", "retrieve", "--live"],
            capture_output=True,
            text=True,
            timeout=_STRIPE_PROBE_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        sanitized = _URL_STRIP_RE.sub("[redacted-url]", str(exc)).strip()
        return _build_check(
            "stripe_cli",
            "Stripe CLI",
            "FAIL",
            f"Stripe live probe failed ({version_str}): {sanitized}",
            _STRIPE_LOGIN_NEXT_STEP,
            live_probe_executed=True,
        )
    if live_completed.returncode != 0:
        raw_err = (live_completed.stderr or live_completed.stdout or f"exit {live_completed.returncode}").strip()
        err_lines = [
            line.strip()
            for line in raw_err.splitlines()
            if line.strip() and not line.strip().startswith("<claude-code-hint")
        ]
        first_err = err_lines[0] if err_lines else f"exit {live_completed.returncode}"
        sanitized = _URL_STRIP_RE.sub("[redacted-url]", first_err).strip()
        return _build_check(
            "stripe_cli",
            "Stripe CLI",
            "FAIL",
            f"Stripe CLI live read failed or login expired ({version_str}): {sanitized}",
            _STRIPE_LOGIN_NEXT_STEP,
            live_probe_executed=True,
        )
    return _build_check(
        "stripe_cli",
        "Stripe CLI",
        "OK",
        f"stripe binary at {binary}: {version_str} (live read OK)",
        live_probe_executed=True,
    )


def _check_stripe_cli(*, conn, db_path, year, probe, probe_stripe_live=False) -> dict[str, Any]:
    binary = shutil.which("stripe")
    if binary is None or (os.path.exists(binary) and not os.access(binary, os.X_OK)):
        return _build_check(
            "stripe_cli",
            "Stripe CLI",
            "WARN",
            "stripe binary not found on PATH",
            "Install Stripe CLI (stripe) and run stripe login",
            live_probe_executed=False,
        )
    if probe_stripe_live:
        return _stripe_live_probe(binary)
    if not probe:
        return _build_check("stripe_cli", "Stripe CLI", "OK", f"stripe binary at {binary}", live_probe_executed=False)
    if not _stripe_config_reference_present():
        return _build_check(
            "stripe_cli",
            "Stripe CLI",
            "FAIL",
            f"stripe binary at {binary}; no Stripe key/profile reference found (live read skipped)",
            "Run `stripe login` to pair the Stripe CLI",
            live_probe_executed=False,
        )
    return _build_check(
        "stripe_cli",
        "Stripe CLI",
        "OK",
        f"stripe binary at {binary}; config reference present "
        "(live read skipped; pass --probe-stripe-live to run `stripe balance retrieve --live`)",
        live_probe_executed=False,
    )


def _check_plaid_health(*, conn, db_path, year, probe) -> dict[str, Any]:
    if not _table_exists(conn, "plaid_items"):
        return _build_check("plaid_health", "Plaid Health", "OK", "No Plaid items table; nothing to check")
    try:
        plaid_data = plaid_cmd.handle_status(SimpleNamespace(), conn).get("data", {})
        items = list(plaid_data.get("items") or [])
    except Exception:
        items = [
            dict(row)
            for row in conn.execute("SELECT * FROM plaid_items").fetchall()
        ]
    attention = [
        item
        for item in items
        if str(item.get("status") or "").lower() == "error"
        or str(item.get("error_code") or "") == "ITEM_LOGIN_REQUIRED"
        or bool(item.get("needs_reauth"))
    ]
    if attention:
        return _build_check(
            "plaid_health",
            "Plaid Health",
            "WARN",
            f"{len(attention)} Plaid item(s) need attention (status=error, ITEM_LOGIN_REQUIRED, or needs_reauth)",
            "finance_cli plaid status",
        )
    return _build_check("plaid_health", "Plaid Health", "OK", "No Plaid items in error or login-required state")


def _check_external_skills(*, conn, db_path, year, probe) -> dict[str, Any]:
    yaml_override = str(os.getenv(_EXTERNAL_SKILLS_YAML_ENV) or "").strip()
    yaml_path = Path(yaml_override).expanduser() if yaml_override else _EXTERNAL_SKILLS_YAML_PATH
    if not yaml_path.is_file():
        return _build_check(
            "external_skills",
            "External Skills",
            "FAIL",
            f"external skills registry not found at {yaml_path}",
            "Reinstall finance_cli so finance_cli/data/tax/external_skills.yaml is present.",
        )
    loaded = yaml.safe_load(yaml_path.read_text(encoding="utf-8")) or {}
    skills = loaded.get("skills") if isinstance(loaded, dict) else None
    if not isinstance(skills, list):
        return _build_check(
            "external_skills",
            "External Skills",
            "FAIL",
            f"{yaml_path} must be a mapping with a `skills` list",
        )
    results: list[dict[str, Any]] = []
    fail_steps: list[str] = []
    warn_steps: list[str] = []
    problems: list[str] = []
    for skill in skills:
        probed = _probe_external_skill(skill)
        results.append(
            {
                "id": skill.get("id"),
                "installed": probed["installed"],
                "version": probed["version"],
                "path": probed["path"],
                "required": bool(skill.get("required")),
                "login_prerequisite": skill.get("login_prerequisite"),
            }
        )
        if probed["problem"] is None:
            continue
        problems.append(probed["problem"])
        install_cmd = str(skill.get("install_cmd") or "").strip()
        login = str(skill.get("login_prerequisite") or "").strip()
        step = f"{login} && {install_cmd}" if login and install_cmd else install_cmd
        (fail_steps if skill.get("required") else warn_steps).append(step)
    if fail_steps:
        status, steps = "FAIL", fail_steps
    elif warn_steps:
        status, steps = "WARN", warn_steps
    else:
        installed = ", ".join(f"{item['id']}@{item['version']}" for item in results) or "none configured"
        return _build_check("external_skills", "External Skills", "OK", f"Skills present on disk: {installed}", skills=results)
    next_step = next((step for step in steps if step), None)
    return _build_check(
        "external_skills",
        "External Skills",
        status,
        "; ".join(problems),
        next_step,
        skills=results,
    )


def _check_browser_mode(*, conn, db_path, year, probe) -> dict[str, Any]:
    return _build_check(
        "browser_mode",
        "Browser Mode",
        "OK",
        "Agent-run probe: call browser.targets({app:{relay:true}}) and record the result",
        kind="agent_probe",
        agent_probe=dict(_BROWSER_MODE_PROBE),
    )


def _check_seed_data(*, conn, db_path, year, probe) -> dict[str, Any]:
    """Report possible placeholders without marking or removing any rows."""
    report = db_cmd.scan_seed_data(conn, year=year)
    report = {**report, "contractors": [row for row in report["contractors"] if row["is_active"] == 1]}
    marked = report["already_marked"]
    needs_review = bool(report["contractors"] or report["mileage_log"] or any(marked.values()))
    detail = (
        f"Unmarked placeholder contractors={len(report['contractors'])}, "
        f"trips={len(report['mileage_log'])}; "
        f"manual unbatched transactions={len(report['manual_unbatched_transactions'])} (report-only); "
        f"already marked seed/demo contractors={marked['contractors']}, "
        f"trips={marked['mileage_log']}"
    )
    return _build_check(
        "seed_data",
        "Seed Data",
        "WARN" if needs_review else "OK",
        detail,
        "finance_cli db seed scan" if needs_review else None,
        **report,
    )


def _check_ledger_health(*, conn, db_path, year, probe, rules_path: Path | None = None) -> dict[str, Any]:
    from .ledger_cmd import compute_ledger_health

    report = compute_ledger_health(conn, year if year is not None else default_year(), rules_path=rules_path)
    return _build_check(
        "ledger_health", "Ledger Health", "OK" if report["ok"] else "FAIL",
        f"{len(report['blockers'])} books-clean blocker(s) for {report['year']}",
        f"finance_cli ledger health --year {report['year']}" if not report["ok"] else None,
        **report,
    )


def _check_tax_state(*, conn, db_path, year, probe) -> dict[str, Any]:
    next_step = f"finance_cli tax intake next --year {year or 2025}"
    profile_rows = 0
    if _table_exists(conn, "tax_profile"):
        if year is None:
            profile_rows = int(conn.execute("SELECT COUNT(*) AS n FROM tax_profile").fetchone()["n"] or 0)
        else:
            profile_rows = int(
                conn.execute("SELECT COUNT(*) AS n FROM tax_profile WHERE tax_year = ?", (year,)).fetchone()["n"] or 0
            )
    source_rows = (
        int(conn.execute("SELECT COUNT(*) AS n FROM tax_sources").fetchone()["n"] or 0)
        if _table_exists(conn, "tax_sources")
        else 0
    )
    counts = {"tax_profile_rows": profile_rows, "tax_sources_rows": source_rows}
    if profile_rows == 0:
        return _build_check(
            "tax_state",
            "Tax State",
            "WARN",
            f"No tax_profile facts for {year if year is not None else 'any year'} (tax_sources rows={source_rows})",
            next_step,
            **counts,
        )
    return _build_check(
        "tax_state",
        "Tax State",
        "OK",
        f"tax_profile facts={profile_rows}, tax_sources rows={source_rows}",
        **counts,
    )


def _check_human_gates_valid(*, conn, db_path, year, probe) -> dict[str, Any]:
    from .. import tax_policy
    from ..exceptions import ValidationError

    try:
        report = tax_policy.validate_policy_schemas(conn)
    except ValidationError as exc:
        errors = exc.context.get("errors") or [exc.user_message]
        shown = "; ".join(str(item) for item in errors[:3])
        more = f" (+{len(errors) - 3} more)" if len(errors) > 3 else ""
        return _build_check(
            "human_gates_valid",
            "Human Gates",
            "FAIL",
            f"policy schema error: {shown}{more}",
            "Fix finance_cli/data/tax/human_gates.yaml or hostility_register.yaml, or inspect overrides with "
            "`finance_cli tax gates show` and `finance_cli tax hostility list`",
            errors=[str(item) for item in errors],
        )
    return _build_check(
        "human_gates_valid",
        "Human Gates",
        "OK",
        f"{report['human_gates']} human gates, {report['hostility_sites']} hostility sites, "
        f"{report['fetch_recipes']} fetch recipes valid; {report['overrides']} policy overrides",
    )


def _check_tax_tables(*, conn, db_path, year, probe) -> dict[str, Any]:
    current_year = default_year()
    years = sorted({current_year - 1, current_year} | ({int(year)} if year is not None else set()))
    reports = {candidate: verify_tax_year(candidate) for candidate in years}
    failing = [candidate for candidate in years if not reports[candidate]["ok"]]
    if year is not None and int(year) in failing:
        failing.remove(int(year))
        failing.insert(0, int(year))
    parts: list[str] = []
    for candidate in years:
        report = reports[candidate]
        if report["ok"]:
            parts.append(f"TY{candidate} verified (ratio={report['verified_ratio']})")
        else:
            kinds = sorted({str(issue["kind"]) for issue in report["issues"]})
            parts.append(
                f"TY{candidate} has {len(report['issues'])} issue(s) ({', '.join(kinds)}; "
                f"ratio={report['verified_ratio']})"
            )
    tax_years = [
        {
            "year": candidate,
            "ok": reports[candidate]["ok"],
            "verified_ratio": reports[candidate]["verified_ratio"],
            "issue_count": len(reports[candidate]["issues"]),
        }
        for candidate in years
    ]
    if failing:
        return _build_check(
            "tax_tables",
            "Tax tables",
            "WARN",
            "; ".join(parts),
            f"finance_cli tax tables verify --year {failing[0]}",
            tax_years=tax_years,
        )
    return _build_check("tax_tables", "Tax tables", "OK", "; ".join(parts), tax_years=tax_years)


def _check_ai_keys(*, conn, db_path=None, year=None, probe=False, rules_path=None) -> list[dict[str, Any]]:
    """Share ingest's offline preflight, including effective provider and PDF tools."""
    from .ingest import run_ingest_doctor

    try:
        report = run_ingest_doctor(conn, no_probe=True, rules_path=rules_path)
    except ValueError as exc:
        return [_build_check(
            "ai_keys", "AI Keys", "FAIL", f"Invalid AI configuration: {exc}",
            "Review ai_parser and egress.allowed_providers in rules.yaml; AI is optional for CSV imports.",
        )]
    provider = report.get("provider")
    model = report.get("model")
    selected = next(
        (
            backend for backend in report.get("backends", [])
            if backend.get("backend") == "ai"
            and backend.get("provider") == provider
            and backend.get("model") == model
        ),
        {},
    )
    failures = [check for check in selected.get("checks", []) if check.get("status") == "FAIL"]
    next_steps = list(dict.fromkeys(
        str(check["next_step"]) for check in failures if check.get("next_step")
    ))
    detail = f"provider={provider or 'auto'} model={model or 'unresolved'} config_source={report.get('config_source')}"
    if failures:
        detail += "; " + "; ".join(
            str(check.get("detail") or check.get("message") or check.get("id"))
            for check in failures
        )
    checks = [
        _build_check(
            "ai_keys",
            "AI Keys",
            "OK" if report.get("ready") else "FAIL",
            detail,
            "; ".join(next_steps) or (None if report.get("ready") else "Run finance_cli ingest doctor --no-probe."),
            provider=provider,
            model=model,
            config_source=report.get("config_source"),
            backend_checks=selected.get("checks", []),
        )
    ]
    for tool in report.get("pdf_tools", []):
        checks.append(_build_check(
            str(tool["id"]),
            str(tool["id"]),
            str(tool["status"]),
            str(tool.get("detail") or tool.get("message") or tool["id"]),
            tool.get("next_step"),
        ))
    return checks


def _non_ai_statement_backends(conn, rules_path: Path | None) -> list[str]:
    """Statement extractors other than AI whose offline checks pass, as `ingest doctor` (their owner) reports them."""
    from .ingest import run_ingest_doctor

    try:
        report = run_ingest_doctor(conn, no_probe=True, rules_path=rules_path)
    except ValueError:
        return []
    return [backend["backend"] for backend in report["backends"] if backend["backend"] != "ai" and backend.get("healthy")]


def _check_ai_keys_tax(*, conn, db_path=None, year=None, probe=False, rules_path=None) -> list[dict[str, Any]]:
    """Tax prep needs AI keys only when no other statement extractor is ready."""
    checks = _check_ai_keys(conn=conn, rules_path=rules_path)
    others = _non_ai_statement_backends(conn, rules_path) if checks[0]["status"] == "FAIL" else []
    if others:
        ai = checks[0]
        checks[0] = _build_check(
            "ai_keys", "AI Keys", "WARN",
            f"Not needed: statements extract with {', '.join(others)}; AI keys only add AI extraction and "
            f"categorization ({ai['detail']})",
            provider=ai.get("provider"), model=ai.get("model"), config_source=ai.get("config_source"),
        )
    return checks


def _has_plaid_items(conn) -> bool:
    return bool(conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'plaid_items'"
    ).fetchone()) and conn.execute("SELECT 1 FROM plaid_items LIMIT 1").fetchone() is not None


register_tax_check_provider("ledger_target", _check_ledger_target_tax, scope="server", label="Ledger Target", order=10)
register_tax_check_provider("tax_tables", _check_tax_tables, scope="server", label="Tax tables", order=15)
register_tax_check_provider("backup_fresh", _check_backup_fresh, scope="server", label="Backup Fresh", order=20)
register_tax_check_provider("seed_data", _check_seed_data, scope="server", label="Seed Data", order=25)
register_tax_check_provider("ledger_health", _check_ledger_health, scope="server", label="Ledger Health", order=26)
register_tax_check_provider("ai_keys", _check_ai_keys_tax, scope="server", label="AI Keys", order=29)
register_tax_check_provider("provider_credits", _check_provider_credits, scope="server", label="Provider Credits", order=30)
register_tax_check_provider("stripe_cli", _check_stripe_cli, scope="client", label="Stripe CLI", order=40)
register_tax_check_provider("plaid_health", _check_plaid_health, scope="server", label="Plaid Health", order=50)
register_tax_check_provider("external_skills", _check_external_skills, scope="client", label="External Skills", order=60)
register_tax_check_provider("browser_mode", _check_browser_mode, scope="client", label="Browser Mode", order=70)
register_tax_check_provider("tax_state", _check_tax_state, scope="server", label="Tax State", order=80)
register_tax_check_provider("human_gates_valid", _check_human_gates_valid, scope="server", label="Human Gates", order=90)
validate_tax_check_registry()


def _provider_kwargs(
    fn: Callable[..., Any], *, probe_stripe_live: bool, rules_path: Path | None = None,
) -> dict[str, Any]:
    """Forward optional inputs only to providers declaring them (or **kwargs)."""
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return {}
    accepts_kwargs = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())
    optional = {"probe_stripe_live": probe_stripe_live, "rules_path": rules_path}
    return {key: value for key, value in optional.items() if key in params or accepts_kwargs}


def _run_tax_check_providers(
    conn,
    db_path: Path,
    year: int | None,
    probe: bool,
    probe_stripe_live: bool = False,
    rules_path: Path | None = None,
) -> list[dict[str, Any]]:
    validate_tax_check_registry()
    results: list[dict[str, Any]] = []
    for provider in get_tax_check_providers():
        try:
            raw = provider.fn(
                conn=conn,
                db_path=db_path,
                year=year,
                probe=probe,
                **_provider_kwargs(provider.fn, probe_stripe_live=probe_stripe_live, rules_path=rules_path),
            )
            rows = [raw] if isinstance(raw, dict) else list(raw)
        except Exception as exc:
            rows = [
                _build_check(
                    provider.check_id,
                    provider.label,
                    "FAIL",
                    f"{provider.check_id} provider raised {type(exc).__name__}: {exc}",
                )
            ]
        for row in rows:
            check = dict(row)
            check.setdefault("id", provider.check_id)
            check.setdefault("label", provider.label)
            check["scope"] = provider.scope
            results.append(check)
    return results


def _run_env_checks(
    conn,
    db_path: Path | None = None,
    rules_path: Path | None = None,
    *,
    profile: str | None = None,
    year: int | None = None,
    probe: bool = False,
    probe_stripe_live: bool = False,
) -> dict[str, Any]:
    if profile not in (None, "tax"):
        raise ValueError(f"unsupported setup check profile: {profile!r}")
    validate_tax_check_registry()
    checks: list[dict[str, Any]] = []
    db_path = (db_path or _connected_main_db_path(conn) or get_db_path()).expanduser().resolve()
    try:
        conn.execute("SELECT 1").fetchone()
        checks.append(
            _build_check(
                "database",
                "Database",
                "OK",
                f"Database accessible at {db_path}",
            )
        )
    except Exception as exc:
        checks.append(
            _build_check(
                "database",
                "Database",
                "FAIL",
                f"Database not accessible at {db_path}: {exc}",
                "Set FINANCE_CLI_DB to a writable location and rerun setup check.",
            )
        )
    try:
        target = resolve_target(conn, db_path=db_path, year=year if profile == "tax" else None)
    except Exception as exc:
        target = {
            "db_path": str(db_path),
            "storage_mode": "local",
            "txn_total": 0,
            "txn_year": 0,
            "accounts": 0,
            "source_mix": {},
            "env_source": "platform_default",
            "candidate_data_dir": None,
            "wrong_db_trap": False,
            "next_step": None,
        }
        checks.append(
            _build_check(
                "ledger_target",
                "Ledger Target",
                "FAIL",
                f"Could not resolve DB target at {db_path}: {exc}",
                "Set FINANCE_CLI_DATA_DIR to the populated data directory and rerun setup check.",
            )
        )
    else:
        if target.get("wrong_db_trap"):
            ledger_check = _build_check(
                "ledger_target",
                "Ledger Target",
                "FAIL",
                f"Default database at {target['db_path']} ({target['storage_mode']}) has txn_total=0 (env_source={target['env_source']}) while candidate data dir {target['candidate_data_dir']} is populated",
                f"export FINANCE_CLI_DATA_DIR={target['candidate_data_dir']}",
            )
        else:
            ledger_check = _build_check(
                "ledger_target",
                "Ledger Target",
                "OK",
                f"DB {target['db_path']} ({target['storage_mode']}): txn_total={target['txn_total']}, accounts={target['accounts']}, env_source={target['env_source']}",
            )
        for _field in ("db_path", "storage_mode", "txn_total", "txn_year", "accounts", "source_mix", "env_source", "candidate_data_dir"):
            ledger_check[_field] = target.get(_field)
        checks.append(ledger_check)

    env_path = _resolve_env_path()
    dotenv_disabled = str(os.getenv("FINANCE_CLI_DISABLE_DOTENV") or "").strip().lower() in _ENV_DISABLE_VALUES
    if env_path.exists() and env_path.is_file():
        if dotenv_disabled:
            checks.append(
                _build_check(
                    "dotenv",
                    ".env",
                    "WARN",
                    f".env found at {env_path}, but loading is disabled by FINANCE_CLI_DISABLE_DOTENV",
                    "Unset FINANCE_CLI_DISABLE_DOTENV to load credentials from .env automatically.",
                )
            )
        else:
            checks.append(
                _build_check(
                    "dotenv",
                    ".env",
                    "OK",
                    f".env loaded from {env_path}",
                )
            )
    else:
        checks.append(
            _build_check(
                "dotenv",
                ".env",
                "FAIL",
                f".env file not found at {env_path}",
                "Run `finance_cli setup init` to create an .env template, then fill in credentials.",
            )
        )

    plaid = config_status()
    if plaid.configured and plaid.has_sdk:
        checks.append(
            _build_check(
                "plaid",
                "Plaid",
                "OK",
                f"Configured for env={plaid.env or 'unset'} with plaid-python installed",
            )
        )
    else:
        missing_parts: list[str] = []
        if not plaid.has_sdk:
            missing_parts.append("plaid-python missing")
        if plaid.missing_env:
            missing_parts.append("missing " + ", ".join(plaid.missing_env))
        if profile == "tax" and not _has_plaid_items(conn):
            # Tax prep needs Plaid only to sync accounts already linked; statements cover an unlinked year.
            checks.append(
                _build_check(
                    "plaid",
                    "Plaid",
                    "WARN",
                    "Not needed: no Plaid-linked accounts; tax prep imports statements (`ingest statement`) "
                    f"({'; '.join(missing_parts) or 'Plaid not configured'})",
                )
            )
        else:
            checks.append(
                _build_check(
                    "plaid",
                    "Plaid",
                    "FAIL",
                    "; ".join(missing_parts) or "Plaid not configured",
                    "Install plaid-python and set PLAID_CLIENT_ID, PLAID_SECRET, PLAID_ENV.",
                )
            )

    aws = _aws_readiness()
    if aws["ok"]:
        checks.append(
            _build_check(
                "aws",
                "AWS",
                "OK",
                f"boto3 available, region={aws['region']} ({aws['region_source']})",
            )
        )
    else:
        checks.append(
            _build_check(
                "aws",
                "AWS",
                "WARN",
                str(aws["error"] or "AWS not ready"),
                "Set AWS_DEFAULT_REGION or configure your ~/.aws/config profile before `setup connect`.",
            )
        )

    if profile != "tax":
        checks.extend(_check_ai_keys(conn=conn, rules_path=rules_path))

    coverage = _category_coverage(conn)
    if coverage["missing_count"] == 0:
        checks.append(
            _build_check(
                "categories",
                "Categories",
                "OK",
                f"Canonical categories present: {coverage['present_count']}/{coverage['expected_total']}",
            )
        )
    else:
        checks.append(
            _build_check(
                "categories",
                "Categories",
                "FAIL",
                f"Canonical categories present: {coverage['present_count']}/{coverage['expected_total']}",
                "Run `finance_cli setup init` to seed canonical categories.",
            )
        )

    resolved_rules_path = resolve_rules_path(rules_path)
    if resolved_rules_path.exists():
        checks.append(
            _build_check(
                "rules",
                "Rules File",
                "OK",
                f"rules.yaml found at {resolved_rules_path}",
            )
        )
    else:
        checks.append(
            _build_check(
                "rules",
                "Rules File",
                "FAIL",
                f"rules.yaml missing at {resolved_rules_path}",
                "Run `finance_cli setup init` to bootstrap rules.yaml.",
            )
        )

    if profile is None:
        checks.append(_check_seed_data(conn=conn, db_path=db_path, year=None, probe=bool(probe)))

    agent_probes: list[dict[str, Any]] = []
    if profile == "tax":
        for provider_check in _run_tax_check_providers(
            conn, db_path, year, bool(probe), bool(probe_stripe_live), rules_path=rules_path,
        ):
            existing_index = next(
                (index for index, check in enumerate(checks) if check["id"] == provider_check["id"]),
                None,
            )
            if existing_index is None:
                checks.append(provider_check)
            else:
                checks[existing_index] = provider_check
            if isinstance(provider_check.get("agent_probe"), dict):
                agent_probes.append(
                    {
                        "id": provider_check["id"],
                        "scope": provider_check["scope"],
                        **provider_check["agent_probe"],
                    }
                )

    counts = {
        "ok": sum(1 for check in checks if check["status"] == "OK"),
        "warn": sum(1 for check in checks if check["status"] == "WARN"),
        "fail": sum(1 for check in checks if check["status"] == "FAIL"),
    }
    next_steps: list[str] = []
    for check in checks:
        next_step = str(check.get("next_step") or "").strip()
        if next_step and next_step not in next_steps:
            next_steps.append(next_step)

    result = {
        "ready": counts["fail"] == 0,
        "checks": checks,
        "counts": counts,
        "next_steps": next_steps,
    }
    if profile == "tax":
        result["profile"] = "tax"
        result["year"] = year
        result["probe"] = bool(probe)
        result["probe_stripe_live"] = bool(probe_stripe_live)
        result["agent_probes"] = agent_probes
    return result


def _format_checks_cli(payload: dict[str, Any]) -> str:
    lines = [f"[{check['status']}] {check['label']}: {check['detail']}" for check in payload["checks"]]
    lines.append(
        f"Summary: ok={payload['counts']['ok']} warn={payload['counts']['warn']} fail={payload['counts']['fail']}"
    )
    if payload["next_steps"]:
        lines.append("Next steps:")
        lines.extend(f"- {step}" for step in payload["next_steps"])
    return "\n".join(lines)


def handle_check(
    args,
    conn,
    db_path: Path | None = None,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    payload = _run_env_checks(
        conn,
        db_path=db_path,
        rules_path=rules_path,
        profile=getattr(args, "profile", None),
        year=getattr(args, "year", None),
        probe=bool(getattr(args, "probe", False)),
        probe_stripe_live=bool(getattr(args, "probe_stripe_live", False)),
    )
    return {
        # Any FAIL makes the check exit nonzero; the report is printed in full either way.
        "status": "not_ready" if payload["counts"]["fail"] else "success",
        "data": payload,
        "summary": {
            "ready": payload["ready"],
            "fail_count": payload["counts"]["fail"],
            "warn_count": payload["counts"]["warn"],
        },
        "cli_report": _format_checks_cli(payload),
    }


def _ensure_env_template(*, dry_run: bool) -> dict[str, Any]:
    env_path = _resolve_env_path()
    exists = env_path.exists()

    if exists:
        return {
            "path": str(env_path),
            "created": False,
            "would_create": False,
            "dry_run": dry_run,
        }

    if dry_run:
        return {
            "path": str(env_path),
            "created": False,
            "would_create": True,
            "dry_run": True,
        }

    env_path.parent.mkdir(parents=True, exist_ok=True)
    env_path.write_text(_ENV_TEMPLATE.strip() + "\n", encoding="utf-8")
    return {
        "path": str(env_path),
        "created": True,
        "would_create": False,
        "dry_run": False,
    }


def _bootstrap_rules_file(*, dry_run: bool) -> dict[str, Any]:
    target = resolve_rules_path()
    if target.exists():
        return {
            "path": str(target),
            "created": False,
            "source_path": None,
            "would_create": False,
            "dry_run": dry_run,
        }

    source = PACKAGE_TEMPLATE_DIR / "rules_template.yaml"
    if not source.exists():
        raise ValueError(f"Packaged rules template missing at {source}")

    if dry_run:
        return {
            "path": str(target),
            "created": False,
            "source_path": str(source),
            "would_create": True,
            "dry_run": True,
        }

    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)
    return {
        "path": str(target),
        "created": True,
        "source_path": str(source),
        "would_create": False,
        "dry_run": False,
    }


def handle_init(args, conn) -> dict[str, Any]:
    gateway = getattr(args, "gateway", False)

    if gateway:
        env_template = {
            "path": None,
            "created": False,
            "would_create": False,
            "dry_run": bool(args.dry_run),
            "skipped": True,
        }
    else:
        env_template = _ensure_env_template(dry_run=bool(args.dry_run))

    seeded = seed_standard_ledger(conn, dry_run=bool(args.dry_run))
    categories, schedule_c_map = seeded["categories"], seeded["schedule_c_map"]

    if gateway:
        rules_file = {
            "path": None,
            "created": False,
            "source_path": None,
            "would_create": False,
            "dry_run": bool(args.dry_run),
            "skipped": True,
        }
    else:
        rules_file = _bootstrap_rules_file(dry_run=bool(args.dry_run))

    cli_lines = [f"setup init ({'dry-run' if args.dry_run else 'apply'})"]
    if args.dry_run:
        cli_lines.append(
            f"categories: would_create={categories['would_create']} would_update={categories['would_update']}"
        )
    else:
        cli_lines.append(f"categories: created={categories['created']} updated={categories['updated']}")
    cli_lines.append(
        "schedule C lines: "
        + ", ".join(f"TY{year} {'would_add' if args.dry_run else 'added'}={count}" for year, count in schedule_c_map.items())
    )

    if gateway:
        cli_lines.append(".env template: skipped (server-managed)")
        cli_lines.append("rules.yaml: skipped (provisioned)")
    else:
        cli_lines.append(
            f".env template: {'created' if env_template['created'] else 'unchanged'} ({env_template['path']})"
        )
        if rules_file["created"]:
            cli_lines.append(f"rules.yaml: created ({rules_file['path']})")
        elif rules_file["would_create"]:
            cli_lines.append(f"rules.yaml: would_create ({rules_file['path']})")
        else:
            cli_lines.append(f"rules.yaml: unchanged ({rules_file['path']})")

    return {
        "data": {
            "dry_run": bool(args.dry_run),
            "env_template": env_template,
            "categories": categories,
            "schedule_c_map": {str(year): count for year, count in schedule_c_map.items()},
            "rules_file": rules_file,
            "expected_categories": len(CANONICAL_CATEGORIES),
        },
        "summary": {
            "dry_run": bool(args.dry_run),
            **write_counts(
                saved=not args.dry_run,
                categories_created=categories["would_create" if args.dry_run else "created"],
                categories_updated=categories["would_update" if args.dry_run else "updated"],
            ),
        },
        "cli_report": "\n".join(cli_lines),
    }


def _connect_preflight() -> tuple[Any, dict[str, Any]]:
    plaid = config_status()
    aws = _aws_readiness()
    return plaid, aws


def _connect_preflight_error(plaid: Any, aws: dict[str, Any]) -> str | None:
    errors: list[str] = []
    if not plaid.has_sdk:
        errors.append("Plaid SDK missing: install plaid-python")
    if plaid.missing_env:
        errors.append("Plaid env missing: " + ", ".join(plaid.missing_env))
    if not aws["ok"]:
        errors.append(str(aws.get("error") or "AWS not configured"))
    if not errors:
        return None
    return "; ".join(errors)


def handle_connect(args, conn) -> dict[str, Any]:
    plaid, aws = _connect_preflight()
    preflight_error = _connect_preflight_error(plaid, aws)
    if preflight_error:
        raise ValueError(f"setup connect preflight failed: {preflight_error}")

    client_user_id = sanitize_client_user_id(str(args.user_id or "default"))
    try:
        session = create_hosted_link_session(
            conn,
            user_id=client_user_id,
            include_balance=True,
            include_liabilities=bool(args.include_liabilities),
        )
    except _plaid_unavailable_error() as exc:
        raise ValueError(str(exc)) from exc

    hosted_link_url = str(session.get("hosted_link_url") or "").strip()
    if args.open_browser and hosted_link_url:
        webbrowser.open(hosted_link_url)

    try:
        linked_item = complete_link_session(
            conn,
            user_id=client_user_id,
            link_token=str(session["link_token"]),
            timeout_seconds=int(args.timeout),
            requested_products=session.get("requested_products"),
        )
    except Exception as exc:
        # Return partial result with session URL so agent/user can retry
        return {
            "data": {
                "session": session,
                "hosted_link_url": hosted_link_url,
                "error": str(exc),
            },
            "summary": {"linked": False, "error": str(exc)},
            "cli_report": f"Link session created but not completed: {exc}\nURL: {hosted_link_url}",
        }

    linked_item_id = str(linked_item.get("plaid_item_id") or "").strip()
    if not linked_item_id:
        raise ValueError("Link completed but no plaid_item_id returned")

    sync_result: dict[str, Any] | None = None
    balance_result: dict[str, Any] | None = None
    partial_errors: list[str] = []

    if not args.skip_sync:
        try:
            sync_result = run_sync(conn, item_id=linked_item_id)
        except Exception as exc:  # pragma: no cover - exercised in tests with monkeypatch
            partial_errors.append(f"sync failed: {exc}")
        try:
            balance_result = refresh_balances(conn, item_id=linked_item_id)
        except Exception as exc:  # pragma: no cover - exercised in tests with monkeypatch
            partial_errors.append(f"balance refresh failed: {exc}")

    partial_success = len(partial_errors) > 0
    institution = str(linked_item.get("institution_name") or "Unknown Institution")
    if partial_success:
        cli_report = f"Linked {institution} ({linked_item_id}) with partial success"
    elif args.skip_sync:
        cli_report = f"Linked {institution} ({linked_item_id}); post-link sync skipped"
    else:
        added = int((sync_result or {}).get("added", 0))
        accounts_updated = int((balance_result or {}).get("accounts_updated", 0))
        cli_report = (
            f"Linked {institution} ({linked_item_id}); transactions_added={added} accounts_updated={accounts_updated}"
        )

    return {
        "data": {
            "preflight": {
                "plaid": {
                    "configured": plaid.configured,
                    "has_sdk": plaid.has_sdk,
                    "missing_env": plaid.missing_env,
                    "env": plaid.env,
                },
                "aws": aws,
            },
            "session": session,
            "linked_item": linked_item,
            "post_link": {
                "skipped": bool(args.skip_sync),
                "sync": sync_result,
                "balance_refresh": balance_result,
            },
            "partial_success": partial_success,
            "partial_errors": partial_errors,
        },
        "summary": {
            "linked": True,
            "partial_success": partial_success,
            "post_link_skipped": bool(args.skip_sync),
        },
        "cli_report": cli_report,
    }


def handle_status(
    args,
    conn,
    db_path: Path | None = None,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    env = _run_env_checks(conn, db_path=db_path, rules_path=rules_path)
    db_status = db_cmd.handle_status(args, conn).get("data", {})
    plaid_status = _sanitize_plaid_status_for_setup(
        plaid_cmd.handle_status(args, conn).get("data", {})
    )
    coverage = _category_coverage(conn)

    resolved_rules_path = resolve_rules_path(rules_path)
    rules_exists = resolved_rules_path.exists()

    vendor_memory_row = conn.execute(
        "SELECT COUNT(*) AS enabled_count FROM vendor_memory WHERE is_enabled = 1"
    ).fetchone()
    vendor_memory_enabled = int(vendor_memory_row["enabled_count"] or 0)

    next_steps = list(env["next_steps"])
    if int(plaid_status.get("active_count") or 0) == 0:
        suggestion = "Run `finance_cli setup connect --open-browser` to link your first institution."
        if suggestion not in next_steps:
            next_steps.append(suggestion)
    token_missing_suggestion = _plaid_token_missing_next_step(plaid_status)
    if token_missing_suggestion and token_missing_suggestion not in next_steps:
        next_steps.append(token_missing_suggestion)
    if int(db_status.get("transaction_counts", {}).get("active") or 0) == 0:
        suggestion = "No active transactions yet; run `setup connect` or import statements."
        if suggestion not in next_steps:
            next_steps.append(suggestion)
    if coverage["missing_count"] > 0:
        suggestion = "Canonical categories incomplete; run `finance_cli setup init`."
        if suggestion not in next_steps:
            next_steps.append(suggestion)
    if not rules_exists:
        suggestion = "rules.yaml missing; run `finance_cli setup init`."
        if suggestion not in next_steps:
            next_steps.append(suggestion)

    data = {
        "ready": env["ready"],
        "env": env,
        "db": db_status,
        "plaid": plaid_status,
        "categories": coverage,
        "vendor_memory": {"enabled_count": vendor_memory_enabled},
        "rules": {"path": str(resolved_rules_path), "exists": rules_exists},
        "next_steps": next_steps,
    }

    active_txns = int(db_status.get("transaction_counts", {}).get("active") or 0)
    plaid_items = plaid_status.get("items") or []
    plaid_total = len(plaid_items)
    plaid_active = int(plaid_status.get("active_count") or 0)
    plaid_token_missing = int(plaid_status.get("token_missing_count") or 0)
    env_total = env["counts"]["ok"] + env["counts"]["warn"] + env["counts"]["fail"]

    ready_label = "Ready" if env["ready"] else "Not Ready"
    plaid_line = f"  Plaid Items:   {plaid_total} total, {plaid_active} active"
    if plaid_token_missing:
        plaid_line += f", {plaid_token_missing} token missing"
    cli_lines = [
        f"System Status: {ready_label}",
        "",
        f"  Environment:   {env['counts']['ok']}/{env_total} checks passed",
        f"  Transactions:  {active_txns:,} active",
        plaid_line,
        f"  Categories:    {coverage['present_count']}/{coverage['expected_total']} canonical",
        f"  Vendor Memory: {vendor_memory_enabled:,} enabled rules",
        f"  Rules File:    {'rules.yaml found' if rules_exists else 'rules.yaml missing'}",
    ]
    if next_steps:
        cli_lines.append("")
        cli_lines.append("Next Steps:")
        cli_lines.extend(f"  - {step}" for step in next_steps)
    else:
        cli_lines.append("")
        cli_lines.append("Next Steps:")
        cli_lines.append("  (none — all systems operational)")

    return {
        "data": data,
        "summary": {
            "ready": env["ready"],
            "warn_count": env["counts"]["warn"],
            "fail_count": env["counts"]["fail"],
            "plaid_token_missing_count": plaid_token_missing,
        },
        "cli_report": "\n".join(cli_lines),
    }
