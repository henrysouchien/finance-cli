"""State dir, config/secrets, preflight refusals, child env, and OMP MCP wiring for the local program."""

from __future__ import annotations

import hashlib
import json
import os
import secrets as _secrets
import sys
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from finance_cli import config as config_module
from finance_cli import db
from finance_cli.config import PROJECT_ROOT

DEFAULT_WEB_PORT = 18001
DEFAULT_GATEWAY_PORT = 18002
DEFAULT_BACKUP_AT = "03:30"
LAUNCHD_LABEL = "com.cashnerd.local-runtime"
OMP_MCP_SERVER_NAME = "cashnerd-local"
OMP_MCP_SCHEMA_URL = (
    "https://raw.githubusercontent.com/can1357/oh-my-pi/main/packages/coding-agent/src/config/mcp-schema.json"
)

PROVIDER_KEY_ALLOWLIST: tuple[str, ...] = (
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_MODE",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_BASE_URL",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "BSC_API_KEY",
    "AZURE_DI_ENDPOINT",
    "AZURE_DI_KEY",
    "AZURE_DI_API_KEY",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "PLAID_CLIENT_ID",
    "PLAID_SECRET",
    "PLAID_ENV",
    "SCHWAB_APP_KEY",
    "SCHWAB_APP_SECRET",
    "SCHWAB_CALLBACK_URL",
    "SCHWAB_TOKEN_PATH",
    "STRIPE_API_KEY",
    "FINANCE_CLI_REQUIRE_DB_ENCRYPTION",
    "FINANCE_CLI_ENVELOPE_BACKEND",
)

_BASE_ENV_KEYS: tuple[str, ...] = (
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "TMPDIR",
    "LANG",
    "LC_ALL",
    "SSL_CERT_FILE",
    "REQUESTS_CA_BUNDLE",
    "VIRTUAL_ENV",
)
_BASE_ENV_PREFIXES: tuple[str, ...] = ("CASHNERD_LOCAL_", "CASHNERD_OMP_", "CASHNERD_LAUNCHD_")

_SECRET_KEYS: tuple[str, ...] = (
    "session_secret",
    "gateway_jwt_secret",
    "gateway_web_key",
    "gateway_cli_key",
    "gateway_audit_hmac_secret",
)
_LOCAL_EMAIL = "local@cashnerd.local"


class PreflightError(RuntimeError):
    """Configuration refusal raised before any DB touch or port bind."""

    def __init__(
        self,
        message: str,
        *,
        code: str,
        env_file: str | None = None,
        data_dir: str | None = None,
        missing_keys: list[str] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.env_file = env_file
        self.data_dir = data_dir
        self.missing_keys = list(missing_keys or [])


@dataclass
class PreflightResult:
    env_file: Path
    env_values: dict[str, str] = field(repr=False)
    data_dir: Path
    db_path: Path
    env_source: str
    tenant_id: str
    applied_schema: int
    txn_active: int
    target: dict[str, Any]
    header: str
    has_pending_migrations: bool = False


# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------


def _default_state_dir() -> Path:
    return (Path.home() / ".cashnerd" / "local").expanduser().resolve()


def _state_dir_path() -> Path:
    """Where this program's state lives; the one read of ``CASHNERD_LOCAL_STATE_DIR`` here. Creates nothing."""
    override = os.getenv("CASHNERD_LOCAL_STATE_DIR")
    return Path(override).expanduser().resolve() if override else _default_state_dir()


def get_state_dir() -> Path:
    state_dir = _state_dir_path()
    state_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(state_dir, 0o700)
    return state_dir


BACKUP_KEY_FILE_NAME = "backup-secrets.json"


def backup_key_file(state_dir: Path) -> Path:
    """The program's backup key file: every bundle key and the signing keys, 0600 in the 0700 state dir. Backup keys
    only: every other secret the program reads stays in the process's ordinary store."""
    return state_dir / BACKUP_KEY_FILE_NAME


def serving_program_state_dir(data_dir: Path) -> Path | None:
    """The state dir of the local program that serves the ledger directory ``data_dir``, else None.

    The one answer to "does the local program serve this ledger", replicating or not. The program at this state dir
    records the directory it serves (``data_dir`` in ``config.json``) at every writable start, before its first backup
    (``supervisor._pin_local_env``), and when replication is enabled (``replication.enable``). Its consumers: the
    backup key store (``program_key_file_for``); the direct CLI, which never proxies a served ledger's commands to the
    hosted server nor pulls a hosted snapshot over it (``sync.cli_proxy._using_local_sync_db``); the hosted-sync MCP,
    which refuses it (``mcp_local.configure_local_mcp``); and a restore over it, which runs in the stopped program's
    place (``durability.stand_in_for_stopped_program``). A ledger with both this record and a hosted-synced install's
    state is the program's. Reads one file and creates nothing: off the local program (the hosted web host, a private
    runtime, a hosted-synced install) there is no record.
    """
    state_dir = _state_dir_path()
    recorded = str((read_json(state_dir / "config.json") or {}).get("data_dir") or "").strip()
    if not recorded or Path(recorded).expanduser().resolve() != Path(data_dir).expanduser().resolve():
        return None
    return state_dir


def program_key_file_for(data_dir: Path) -> Path | None:
    """The local program's backup key file when that program serves ``data_dir`` (``serving_program_state_dir``),
    else None.

    Its supervisor, web, gateway and stdio MCP and a shell CLI pointed at the same ledger keep their backup keys in one
    file (``backup_crypto._key_store``). Revert the program's backup keys to the ordinary store: return None.
    """
    state_dir = serving_program_state_dir(data_dir)
    return None if state_dir is None else backup_key_file(state_dir)


def get_omp_mcp_config_path() -> Path:
    return Path(
        os.getenv("CASHNERD_OMP_MCP_CONFIG") or (Path.home() / ".omp" / "agent" / "mcp.json")
    ).expanduser().resolve()


def launchd_label() -> str:
    """LaunchAgent label for this state dir.

    The fixed ``LAUNCHD_LABEL`` for the default state dir; any other ``CASHNERD_LOCAL_STATE_DIR`` gets its own label
    (suffixed with a digest of the resolved path), so an alternate state dir never loads, reports or boots out the
    operator's agent.
    """
    resolved = _state_dir_path()
    if resolved == _default_state_dir():
        return LAUNCHD_LABEL
    return f"{LAUNCHD_LABEL}.{hashlib.sha256(str(resolved).encode('utf-8')).hexdigest()[:12]}"


def get_launchd_plist_path() -> Path:
    return Path(
        os.getenv("CASHNERD_LAUNCHD_PLIST_PATH")
        or (Path.home() / "Library" / "LaunchAgents" / f"{launchd_label()}.plist")
    ).expanduser().resolve()


# ---------------------------------------------------------------------------
# JSON helpers
# ---------------------------------------------------------------------------


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def atomic_write_json(path: Path, data: Any, *, mode: int | None = None, sort_keys: bool = True) -> None:
    """Write JSON via temp file + rename; optionally force file mode before the rename. A missing directory is
    created 0700, as every directory the program creates (the state dir holds the key files)."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(data, handle, indent=2, sort_keys=sort_keys)
            handle.write("\n")
        if mode is not None:
            os.chmod(tmp_name, mode)
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def read_json(path: Path) -> dict[str, Any] | None:
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return loaded if isinstance(loaded, dict) else None


# ---------------------------------------------------------------------------
# Config & secrets
# ---------------------------------------------------------------------------


def load_or_init_config(
    state_dir: Path | None = None,
    *,
    data_dir: Path | None = None,
    env_file: Path | None = None,
) -> dict[str, Any]:
    state_dir = state_dir or get_state_dir()
    path = state_dir / "config.json"
    existing = read_json(path)
    config: dict[str, Any] = {
        "web_port": DEFAULT_WEB_PORT,
        "gateway_port": DEFAULT_GATEWAY_PORT,
        "backup_at": DEFAULT_BACKUP_AT,
        "data_dir": None,
        "env_file": None,
    }
    if existing:
        config.update(existing)
    if data_dir is not None:
        config["data_dir"] = str(data_dir)
    if env_file is not None:
        config["env_file"] = str(env_file)
    if existing != config:
        atomic_write_json(path, config)
    return config


def replication_enabled(state_dir: Path | None = None) -> bool:
    """True when ``config.json`` carries ``replication.enabled: true``; never imports the replication module."""
    state_dir = state_dir or get_state_dir()
    section = (read_json(state_dir / "config.json") or {}).get("replication")
    return isinstance(section, dict) and section.get("enabled") is True


def read_secrets(state_dir: Path | None = None) -> dict[str, Any] | None:
    state_dir = state_dir or get_state_dir()
    return read_json(state_dir / "secrets.json")


def _user_keys_json(secrets_data: dict[str, Any], tenant_id: str) -> str:
    return json.dumps(
        [
            {
                "key": secrets_data["gateway_web_key"],
                "channel": "web",
                "user_id": tenant_id,
                "email": _LOCAL_EMAIL,
                "role": "owner",
            },
            {
                "key": secrets_data["gateway_cli_key"],
                "channel": "cli",
                "user_id": tenant_id,
                "email": _LOCAL_EMAIL,
                "role": "owner",
            },
        ]
    )


def load_or_mint_secrets(tenant_id: str, state_dir: Path | None = None) -> dict[str, Any]:
    """Load ``secrets.json`` (mode 0600), minting missing secrets and binding gateway keys to ``tenant_id``."""
    state_dir = state_dir or get_state_dir()
    path = state_dir / "secrets.json"
    tenant = str(tenant_id)
    existing = read_json(path) or {}
    data: dict[str, Any] = dict(existing)
    # Retired: the program logs in with single-use codes (`login_codes`), so a stored login token
    # would only be a credential left lying around.
    data.pop("web_auth_token", None)
    for key in _SECRET_KEYS:
        value = data.get(key)
        if not isinstance(value, str) or not value.strip():
            data[key] = _secrets.token_hex(32)
    data["tenant_id"] = tenant
    data["gateway_user_keys_json"] = _user_keys_json(data, tenant)
    if data != existing:
        atomic_write_json(path, data, mode=0o600)
    os.chmod(path, 0o600)
    return data


# ---------------------------------------------------------------------------
# last-error.json
# ---------------------------------------------------------------------------


def write_last_error(exc: Exception, state_dir: Path | None = None, **extra: Any) -> Path:
    state_dir = state_dir or get_state_dir()
    path = state_dir / "last-error.json"
    payload: dict[str, Any] = {
        "timestamp": _utc_now_iso(),
        "code": getattr(exc, "code", "error"),
        "error": str(exc),
        "env_file": getattr(exc, "env_file", None),
        "data_dir": getattr(exc, "data_dir", None),
        "missing_keys": list(getattr(exc, "missing_keys", []) or []),
    }
    payload.update(extra)
    atomic_write_json(path, payload)
    return path


def clear_last_error(state_dir: Path | None = None) -> None:
    state_dir = state_dir or get_state_dir()
    try:
        (state_dir / "last-error.json").unlink()
    except FileNotFoundError:
        pass


# ---------------------------------------------------------------------------
# Preflight
# ---------------------------------------------------------------------------


def format_x1_header(target: dict[str, Any], tenant_id: str) -> str:
    return (
        f"DB target: path={target.get('db_path')} mode={target.get('storage_mode')} "
        f"txn_total={target.get('txn_total')} env_source={target.get('env_source')} tenant={tenant_id}"
    )


def _parse_env_file(env_file: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    try:
        text = env_file.read_text(encoding="utf-8")
    except OSError:
        return values
    for line in text.splitlines():
        parsed = config_module._parse_env_line(line)
        if parsed is not None:
            values[parsed[0]] = parsed[1]
    return values


def _resolve_env_file(state_dir: Path) -> Path:
    default_env = Path(config_module.DEFAULT_ENV_PATH).expanduser().resolve()
    explicit = os.environ.get("FINANCE_CLI_ENV_FILE")
    configured = str(load_or_init_config(state_dir).get("env_file") or "").strip()
    if explicit:
        explicit_path = Path(explicit).expanduser().resolve()
        if explicit_path != default_env or not configured:
            return explicit_path
    if configured:
        return Path(configured).expanduser().resolve()
    return default_env


def _resolve_data_location(env_values: dict[str, str], env_file: Path) -> tuple[Path, Path, str]:
    env_db = os.environ.get("FINANCE_CLI_DB")
    env_dir = os.environ.get("FINANCE_CLI_DATA_DIR")
    if env_db:
        db_path = Path(env_db).expanduser().resolve()
        return db_path.parent, db_path, "env:FINANCE_CLI_DB"
    if env_dir:
        data_dir = Path(env_dir).expanduser().resolve()
        return data_dir, data_dir / "finance.db", "env:FINANCE_CLI_DATA_DIR"
    if env_values.get("FINANCE_CLI_DB"):
        db_path = Path(env_values["FINANCE_CLI_DB"]).expanduser().resolve()
        return db_path.parent, db_path, f"dotenv:{env_file}"
    if env_values.get("FINANCE_CLI_DATA_DIR"):
        data_dir = Path(env_values["FINANCE_CLI_DATA_DIR"]).expanduser().resolve()
        return data_dir, data_dir / "finance.db", f"dotenv:{env_file}"
    data_dir = config_module._platform_data_dir().expanduser().resolve()
    return data_dir, data_dir / "finance.db", "platform_default"


def _expected_migration_versions() -> set[int]:
    migrations_dir = PROJECT_ROOT / "finance_cli" / "migrations"
    return {
        int(m.group("version"))
        for p in migrations_dir.glob("*.sql")
        if (m := db.MIGRATION_RE.match(p.name))
    }


def resolve_target_for(db_path: Path, env_source: str) -> dict[str, Any]:
    """X1 ``resolve_target`` with the launcher's env_source pinned, restoring prior CLI context."""
    prev_active = getattr(db, "_CLI_ENTRYPOINT_ACTIVE", False)
    prev_source = getattr(db, "_CLI_ENV_SOURCE", None)
    db.set_cli_context(True, env_source)
    try:
        return db.resolve_target(db_path=db_path)
    finally:
        db.set_cli_context(prev_active, prev_source)
        if prev_active and prev_source is None:
            db._CLI_ENV_SOURCE = None


def validate_config(
    config: dict[str, Any],
    *,
    state_dir: Path,
    data_dir: Path | None = None,
    env_file: Path | None = None,
) -> tuple[int, int, str]:
    """Validate ``web_port``/``gateway_port``/``backup_at``; raise ``PreflightError(invalid_config)`` on bad values."""
    config_path = state_dir / "config.json"

    def _invalid(detail: str) -> PreflightError:
        return PreflightError(
            f"Invalid config in {config_path}: {detail}",
            code="invalid_config",
            data_dir=str(data_dir) if data_dir else None,
            env_file=str(env_file) if env_file else None,
        )

    ports: dict[str, int] = {}
    for key, default in (("web_port", DEFAULT_WEB_PORT), ("gateway_port", DEFAULT_GATEWAY_PORT)):
        raw = config.get(key, default)
        if isinstance(raw, bool):
            raise _invalid(f"{key} must be an integer in 1..65535, got {raw!r}")
        try:
            port = int(raw)
        except (TypeError, ValueError):
            raise _invalid(f"{key} must be an integer in 1..65535, got {raw!r}") from None
        if not 1 <= port <= 65535:
            raise _invalid(f"{key} must be in 1..65535, got {port}")
        ports[key] = port
    if ports["web_port"] == ports["gateway_port"]:
        raise _invalid(f"web_port and gateway_port must differ (both {ports['web_port']})")

    backup_at = config.get("backup_at", DEFAULT_BACKUP_AT)
    if not isinstance(backup_at, str):
        raise _invalid(f"backup_at must be an HH:MM string, got {backup_at!r}")
    parts = backup_at.strip().split(":")
    if (
        len(parts) != 2
        or not all(part.isascii() and part.isdigit() for part in parts)
        or not 0 <= int(parts[0]) <= 23
        or not 0 <= int(parts[1]) <= 59
    ):
        raise _invalid(f"backup_at must be HH:MM (00:00-23:59), got {backup_at!r}")

    if "replication" in config:
        from finance_cli.local_runtime import replication

        problems = replication.validate_replication_section(config["replication"])
        if problems:
            raise _invalid(f"replication: {'; '.join(problems)}")
    return ports["web_port"], ports["gateway_port"], backup_at.strip()


def _check_config_file(state_dir: Path) -> dict[str, Any]:
    config_path = state_dir / "config.json"
    if not config_path.exists():
        return {}
    try:
        loaded = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        loaded = None
    if not isinstance(loaded, dict):
        raise PreflightError(f"Malformed JSON in {config_path}", code="invalid_config")
    return loaded


def run_preflight(state_dir: Path | None = None, *, restore_storage_id: str | None = None) -> PreflightResult:
    state_dir = state_dir or get_state_dir()
    config = _check_config_file(state_dir)
    env_file = _resolve_env_file(state_dir)
    env_values = _parse_env_file(env_file)
    data_dir, db_path, env_source = _resolve_data_location(env_values, env_file)
    data_dir_str = str(data_dir)
    env_file_str = str(env_file)
    validate_config(config, state_dir=state_dir, data_dir=data_dir, env_file=env_file)

    # (a) isolated harness root
    for candidate in (data_dir, *data_dir.parents):
        if (candidate / "records-root.json").exists():
            raise PreflightError(
                f"Refusing to start local program against isolated harness root containing records-root.json: {data_dir}",
                code="isolated_records_root",
                data_dir=data_dir_str,
                env_file=env_file_str,
            )

    # (b) isolated evidence root
    evidence_root = (Path.home() / ".local" / "state" / "cashnerd" / "evidence").expanduser().resolve()
    if data_dir == evidence_root or evidence_root in data_dir.parents:
        raise PreflightError(
            f"Refusing to start local program under isolated evidence root ~/.local/state/cashnerd/evidence/: {data_dir}",
            code="isolated_evidence_root",
            data_dir=data_dir_str,
            env_file=env_file_str,
        )

    # (c) platform default
    platform_root = config_module._platform_data_dir().expanduser().resolve()
    if data_dir == platform_root:
        raise PreflightError(
            f"Refusing to start local program against platform-default directory {platform_root}; "
            f"set FINANCE_CLI_DATA_DIR to your ledger directory (e.g. ~/.cashnerd/data) in {env_file}",
            code="platform_default_root",
            data_dir=data_dir_str,
            env_file=env_file_str,
        )

    # (d) provider key
    env_values = dict(env_values)
    if "FINANCE_CLI_ENV_FILE" in os.environ or env_file.exists():
        token = env_values.get("ANTHROPIC_AUTH_TOKEN", "").strip()
    else:
        token = (os.environ.get("ANTHROPIC_AUTH_TOKEN") or "").strip()
        if token:
            env_values["ANTHROPIC_AUTH_TOKEN"] = token
    if not token:
        raise PreflightError(
            f"Missing required key ANTHROPIC_AUTH_TOKEN in {env_file}; "
            f"edit {env_file} to set ANTHROPIC_AUTH_TOKEN before starting.",
            code="missing_key",
            missing_keys=["ANTHROPIC_AUTH_TOKEN"],
            data_dir=data_dir_str,
            env_file=env_file_str,
        )

    # (e) existing ledger + tenant marker. With replication on, a missing ledger is the restore-on-start case when the
    # tenant is known (config `storage_id`, else the one `replication enable` recorded in replication.json): the
    # supervisor claims the writer lease and restores the replica before anything opens it. `restore_storage_id` is
    # the tenant `replication enable --storage-id` is about to record, on a new machine that has no ledger yet.
    replication_section = config.get("replication")
    restore_tenant = str(restore_storage_id or "").strip()
    if isinstance(replication_section, dict) and replication_section.get("enabled") is True:
        recorded = read_json(state_dir / "replication.json") or {}
        restore_tenant = str(replication_section.get("storage_id") or recorded.get("storage_id") or "").strip()
    if not db_path.is_file() or db_path.stat().st_size == 0:
        if restore_tenant:
            target = resolve_target_for(db_path, env_source)
            return PreflightResult(
                env_file=env_file,
                env_values=env_values,
                data_dir=data_dir,
                db_path=db_path,
                env_source=env_source,
                tenant_id=restore_tenant,
                applied_schema=0,
                has_pending_migrations=False,
                txn_active=0,
                target=target,
                header=format_x1_header(target, restore_tenant),
            )
        raise PreflightError(
            f"Refusing to start: ledger not found or empty at {db_path} "
            "(local program never provisions an empty ledger; with replication enabled, set replication.storage_id "
            "to restore it from the replica)",
            code="missing_ledger",
            data_dir=data_dir_str,
            env_file=env_file_str,
        )
    try:
        facts = db.probe_ledger(db_path)
    except Exception as exc:
        raise PreflightError(
            f"Refusing to start: cannot read ledger at {db_path}: {type(exc).__name__}",
            code="ledger_unreadable",
            data_dir=data_dir_str,
            env_file=env_file_str,
        ) from exc
    tenant_id = (facts.tenant_id or "").strip() or None
    applied_schema = max(facts.schema_versions, default=0)
    txn_active = facts.txn_active
    has_pending_migrations = applied_schema < db.SCHEMA_VERSION or bool(_expected_migration_versions() - facts.schema_versions)
    if not tenant_id:
        raise PreflightError(
            f"Refusing to start: tenant_marker.user_id missing in {db_path}",
            code="missing_tenant_marker",
            data_dir=data_dir_str,
            env_file=env_file_str,
        )

    target = resolve_target_for(db_path, env_source)
    return PreflightResult(
        env_file=env_file,
        env_values=env_values,
        data_dir=data_dir,
        db_path=db_path,
        env_source=env_source,
        tenant_id=tenant_id,
        applied_schema=applied_schema,
        has_pending_migrations=has_pending_migrations,
        txn_active=txn_active,
        target=target,
        header=format_x1_header(target, tenant_id),
    )


# ---------------------------------------------------------------------------
# Child env
# ---------------------------------------------------------------------------


def build_child_env(
    preflight: PreflightResult,
    secrets: dict[str, Any],
    *,
    web_port: int,
    gateway_port: int,
    offline_readonly: bool = False,
) -> dict[str, str]:
    env: dict[str, str] = {}
    for key, value in os.environ.items():
        if key in _BASE_ENV_KEYS or key.startswith(_BASE_ENV_PREFIXES):
            env[key] = value
    for key in PROVIDER_KEY_ALLOWLIST:
        if key in preflight.env_values:
            env[key] = preflight.env_values[key]

    tenant = str(preflight.tenant_id)
    origins = f"http://127.0.0.1:{web_port},http://localhost:{web_port}"
    env.update(
        {
            "CASHNERD_LOCAL_MODE": "1",
            "CASHNERD_LOCAL_USER_ID": tenant,
            "FINANCE_CLI_DATA_DIR": str(preflight.data_dir),
            "FINANCE_CLI_DB": str(preflight.db_path),
            "FINANCE_CLI_USER_ID": tenant,
            "FINANCE_CLI_ENV_FILE": str(preflight.env_file),
            "FINANCE_WEB_DATA_ROOT": str(preflight.data_dir),
            "FINANCE_GATEWAY_DATA_ROOT": str(preflight.data_dir),
            "FINANCE_GATEWAY_HOST": "127.0.0.1",
            "FINANCE_GATEWAY_PORT": str(gateway_port),
            "FINANCE_GATEWAY_JWT_SECRET": str(secrets["gateway_jwt_secret"]),
            "GATEWAY_AUDIT_HMAC_SECRET": str(secrets["gateway_audit_hmac_secret"]),
            "FINANCE_GATEWAY_CORS_ORIGINS": origins,
            "FINANCE_GATEWAY_MCP_CONFIG": "",
            "GATEWAY_URL": f"http://127.0.0.1:{gateway_port}",
            "GATEWAY_USER_KEYS": str(secrets["gateway_user_keys_json"]),
            "GATEWAY_API_KEY": "",
            "FINANCE_GATEWAY_API_KEY": "",
            "DATABASE_URL": "",
            "GOOGLE_CLIENT_ID": "",
            "SESSION_SECRET": str(secrets["session_secret"]),
            "HOST": "127.0.0.1",
            "PORT": str(web_port),
            "APP_ENV": "development",
            "FRONTEND_ORIGIN": f"http://127.0.0.1:{web_port}",
            "CORS_ORIGINS": origins,
            "AUTO_RUN_MIGRATIONS": "false",
            "PYTHONPATH": f"{PROJECT_ROOT}:{PROJECT_ROOT / 'finance-web'}",
        }
    )
    if offline_readonly:
        env["CASHNERD_LOCAL_READONLY"] = "1"
    return env


# ---------------------------------------------------------------------------
# OMP MCP stanza
# ---------------------------------------------------------------------------


def _load_mcp_config(mcp_path: Path) -> dict[str, Any]:
    if not mcp_path.exists():
        return {"$schema": OMP_MCP_SCHEMA_URL, "mcpServers": {}}
    try:
        loaded = json.loads(mcp_path.read_text(encoding="utf-8"))
    except ValueError as exc:
        raise RuntimeError(f"Refusing to overwrite unparseable OMP MCP config {mcp_path}: {exc}") from exc
    if not isinstance(loaded, dict):
        raise RuntimeError(f"Refusing to overwrite OMP MCP config {mcp_path}: top level is not an object")
    return loaded


def write_omp_mcp_stanza(preflight: PreflightResult, mcp_path: Path | None = None) -> Path:
    mcp_path = mcp_path or get_omp_mcp_config_path()
    data = _load_mcp_config(mcp_path)
    servers = data.get("mcpServers")
    if not isinstance(servers, dict):
        servers = {}
        data["mcpServers"] = servers
    tenant = str(preflight.tenant_id)
    servers[OMP_MCP_SERVER_NAME] = {
        "type": "stdio",
        "command": sys.executable,
        "args": ["-m", "finance_cli.mcp_server"],
        "cwd": str(PROJECT_ROOT),
        "env": {
            "FINANCE_CLI_DATA_DIR": str(preflight.data_dir),
            "FINANCE_CLI_DB": str(preflight.db_path),
            "FINANCE_CLI_ENV_FILE": str(preflight.env_file),
            "FINANCE_CLI_USER_ID": tenant,
            "CASHNERD_LOCAL_MODE": "1",
            "CASHNERD_LOCAL_USER_ID": tenant,
            "DB_POOL_MIN": "0",
            "DB_POOL_MAX": "1",
            # Blank values stop load_dotenv() in finance_cli.mcp_server from pulling the
            # dev Postgres DATABASE_URL out of the repo .env.
            "DATABASE_URL": "",
        },
    }
    # A non-default state dir carries into the stdio server so its commit barrier finds
    # this program's replication config; the default install's stanza is unchanged.
    if os.environ.get("CASHNERD_LOCAL_STATE_DIR"):
        servers[OMP_MCP_SERVER_NAME]["env"]["CASHNERD_LOCAL_STATE_DIR"] = str(get_state_dir())
    atomic_write_json(mcp_path, data, sort_keys=False)
    return mcp_path


def remove_omp_mcp_stanza(mcp_path: Path | None = None) -> bool:
    mcp_path = mcp_path or get_omp_mcp_config_path()
    if not mcp_path.exists():
        return False
    data = _load_mcp_config(mcp_path)
    servers = data.get("mcpServers")
    if not isinstance(servers, dict) or OMP_MCP_SERVER_NAME not in servers:
        return False
    del servers[OMP_MCP_SERVER_NAME]
    atomic_write_json(mcp_path, data, sort_keys=False)
    return True
