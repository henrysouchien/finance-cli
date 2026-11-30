"""Local program as one placement of the one ledger: replica config/state, writer lease, restore-on-start, compare/adopt.

The Tier-1/Tier-2 engine and the writer-lease primitives live in ``infra/user_runtime/cashnerd_desk_sync.py``
(imported lazily as ``ds`` so the disabled path never pays for boto3). Nothing here runs unless
``config.json["replication"]["enabled"]`` is true.
"""

from __future__ import annotations

import collections
import contextlib
import dataclasses
import fcntl
import hashlib
import json
import os
import re
import socket
import shutil
import sqlite3
import sys
import tempfile
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

from finance_cli.config import PROJECT_ROOT
from finance_cli.db import private_dir, private_ledger_file
from finance_cli.local_runtime import instance_lock
from finance_cli.replay_markers import SUPERSEDED_FIELDS, active_successors, overlap_pending_keys, strip_overlap_pending, txn_key

REPLICATION_STATE_FILE = "replication.json"
REPLICATION_LOCK_FILE = "replication.lock"
LOCAL_HOLDER_KIND = "local"

# Mirror of ``ds.DEFAULT_AWS_REGION`` so config loading never imports boto3; a test pins it to the ds value.
# The S3 bucket and role ARN are deployment facts: they come only from ``config.json["replication"]``.
DEFAULT_REGION = "us-east-2"

_STORAGE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")  # same rule as ds._validate_storage_id
_SECTION_KEYS = frozenset(
    {
        "enabled",
        "storage_id",
        "bucket",
        "local_replica_dir",
        "region",
        "role_arn",
        "aws_profile",
        "lease_ttl_seconds",
        "heartbeat_seconds",
        "tier1_interval_seconds",
        "litestream_bin",
    }
)
_STR_KEYS = ("storage_id", "bucket", "local_replica_dir", "region", "role_arn", "aws_profile", "litestream_bin")
_INT_KEYS = ("lease_ttl_seconds", "heartbeat_seconds", "tier1_interval_seconds")


def _ds():
    root = str(PROJECT_ROOT)
    if root not in sys.path:
        sys.path.insert(0, root)
    from infra.user_runtime import cashnerd_desk_sync as ds

    return ds


def _env():
    from finance_cli.local_runtime import env

    return env


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat()


def _parse_ts(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _write_private_text(path: Path, text: str) -> None:
    """Atomic 0600 text write (temp file + rename)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.chmod(tmp_name, 0o600)
        os.replace(tmp_name, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ReplicationConfig:
    enabled: bool = False
    storage_id: str | None = None
    bucket: str | None = None
    local_replica_dir: str | None = None
    region: str = DEFAULT_REGION
    role_arn: str | None = None
    aws_profile: str | None = None
    lease_ttl_seconds: int = 90
    heartbeat_seconds: int = 30
    tier1_interval_seconds: int = 5
    litestream_bin: str = "litestream"


def validate_replication_section(section: Any) -> list[str]:
    """Return human-readable errors for a ``config.json["replication"]`` value (absent/None is valid)."""
    if section is None:
        return []
    if not isinstance(section, dict):
        return [f"replication must be an object, got {type(section).__name__}"]
    errors: list[str] = []
    for key in sorted(set(section) - _SECTION_KEYS):
        errors.append(f"replication.{key} is not a known key")
    enabled = section.get("enabled", False)
    if not isinstance(enabled, bool):
        errors.append(f"replication.enabled must be a boolean, got {enabled!r}")
    for key in _STR_KEYS:
        value = section.get(key)
        if value is not None and (not isinstance(value, str) or not value.strip()):
            errors.append(f"replication.{key} must be a non-empty string, got {value!r}")
    storage_id = section.get("storage_id")
    if isinstance(storage_id, str) and storage_id.strip() and not _STORAGE_ID_RE.fullmatch(storage_id):
        errors.append(f"replication.storage_id must match [A-Za-z0-9_-]{{1,128}}, got {storage_id!r}")
    if section.get("bucket") is not None and section.get("local_replica_dir") is not None:
        errors.append("replication.bucket and replication.local_replica_dir are mutually exclusive")
    if enabled is True and section.get("local_replica_dir") is None:
        for key, flag in (("bucket", "--bucket BUCKET"), ("role_arn", "--role-arn ARN")):
            if section.get(key) is None:
                errors.append(
                    f"replication.{key} is not set; S3 replication needs it: add it to the replication section"
                    f" of config.json (a first `cashnerd replication enable {flag}` writes it),"
                    " or set replication.local_replica_dir"
                )
    for key in _INT_KEYS:
        if key in section:
            value = section[key]
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                errors.append(f"replication.{key} must be a positive integer, got {value!r}")
    ttl, beat = section.get("lease_ttl_seconds", 90), section.get("heartbeat_seconds", 30)
    if (
        all(isinstance(v, int) and not isinstance(v, bool) for v in (ttl, beat))
        and beat >= ttl
    ):
        errors.append("replication.heartbeat_seconds must be smaller than replication.lease_ttl_seconds")
    return errors


def load_config(state_dir: Path | None = None) -> ReplicationConfig:
    """Read ``<state_dir>/config.json``; never writes. Absent section == disabled; an invalid section raises ``ValueError``."""
    env = _env()
    state_dir = state_dir or env.get_state_dir()
    config = env.read_json(state_dir / "config.json") or {}
    section = config.get("replication")
    if section is None:
        return ReplicationConfig()
    errors = validate_replication_section(section)
    if errors:
        raise ValueError(f"invalid replication config in {state_dir / 'config.json'}: " + "; ".join(errors))
    return ReplicationConfig(
        enabled=bool(section.get("enabled", False)),
        storage_id=section.get("storage_id"),
        bucket=section.get("bucket"),
        local_replica_dir=section.get("local_replica_dir"),
        region=section.get("region") or DEFAULT_REGION,
        role_arn=section.get("role_arn"),
        aws_profile=section.get("aws_profile"),
        lease_ttl_seconds=int(section.get("lease_ttl_seconds", 90)),
        heartbeat_seconds=int(section.get("heartbeat_seconds", 30)),
        tier1_interval_seconds=int(section.get("tier1_interval_seconds", 5)),
        litestream_bin=section.get("litestream_bin") or "litestream",
    )


def effective_storage_id(cfg: ReplicationConfig, tenant_id: str) -> str:
    sid = cfg.storage_id or tenant_id
    if not isinstance(sid, str) or not _STORAGE_ID_RE.fullmatch(sid):
        raise ValueError(f"invalid storage_id: {sid!r}")
    return sid


def _ledger_tenant(data_dir: Path) -> str | None:
    """Tenant id stamped in ``<data_dir>/finance.db`` (read-only), or None when unavailable."""
    db_path = Path(data_dir) / "finance.db"
    if not db_path.is_file():
        return None
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            row = conn.execute("SELECT user_id FROM tenant_marker WHERE singleton = 1").fetchone()
        finally:
            conn.close()
    except sqlite3.Error:
        return None
    return str(row[0]) if row else None


def enable(
    state_dir: Path | None,
    *,
    data_dir: Path,
    storage_id: str | None = None,
    bucket: str | None = None,
    local_replica_dir: str | None = None,
    aws_profile: str | None = None,
    role_arn: str | None = None,
) -> ReplicationConfig:
    """Write ``config.json["replication"]`` with ``enabled: true`` and, when absent, an initial ``replication.json``.

    The initial state (generation 0, no holder) scopes the durability barrier to ``data_dir`` immediately, so a
    write between ``enable`` and the first ``start`` already opens read-only (``durability.local_writes_locked``);
    ``config.json`` records ``data_dir`` as the ledger the program serves (``env.serving_program_state_dir``).
    """
    env = _env()
    state_dir = state_dir or env.get_state_dir()
    if bucket is not None and local_replica_dir is not None:
        raise ValueError("bucket and local_replica_dir are mutually exclusive")
    config = env.load_or_init_config(state_dir, data_dir=Path(data_dir).resolve())
    section = dict(config.get("replication") or {})
    section["enabled"] = True
    if storage_id is not None:
        section["storage_id"] = storage_id
    if aws_profile is not None:
        section["aws_profile"] = aws_profile
    if role_arn is not None:
        section["role_arn"] = role_arn
    if bucket is not None:
        section["bucket"] = bucket
        section.pop("local_replica_dir", None)
    if local_replica_dir is not None:
        section["local_replica_dir"] = str(local_replica_dir)
        section.pop("bucket", None)
    errors = validate_replication_section(section)
    if errors:
        raise ValueError(f"invalid replication config in {state_dir / 'config.json'}: " + "; ".join(errors))
    sid = section.get("storage_id") or _ledger_tenant(data_dir)
    if not sid:
        raise ValueError(f"cannot determine storage_id: none configured and no tenant_marker in {Path(data_dir) / 'finance.db'}")
    sid = effective_storage_id(ReplicationConfig(storage_id=sid), sid)
    config["replication"] = section
    env.atomic_write_json(state_dir / "config.json", config)
    cfg = load_config(state_dir)
    if load_state(state_dir) is None:
        store_id = (
            f"local:{Path(cfg.local_replica_dir).expanduser().resolve()}"
            if cfg.local_replica_dir
            else f"s3:{cfg.bucket}"
        )
        save_state(
            ReplicationState(storage_id=sid, store_id=store_id, data_dir=str(Path(data_dir).resolve())), state_dir
        )
    return cfg


def disable(state_dir: Path | None) -> ReplicationConfig:
    """Set ``replication.enabled = false`` (leaves the rest of the section; no-op when the section is absent)."""
    env = _env()
    state_dir = state_dir or env.get_state_dir()
    config = env.load_or_init_config(state_dir)
    section = config.get("replication")
    if isinstance(section, dict) and section.get("enabled") is not False:
        config["replication"] = {**section, "enabled": False}
        env.atomic_write_json(state_dir / "config.json", config)
    return load_config(state_dir)


# ---------------------------------------------------------------------------
# State file
# ---------------------------------------------------------------------------


@dataclass
class ReplicationState:
    storage_id: str
    store_id: str
    holder_id: str | None = None
    supervisor_pid: int | None = None
    generation: int = 0
    heartbeat_at: str | None = None
    lease_expires_at: str | None = None
    last_synced_revision: int = 0
    last_synced_at: str | None = None
    credentials: dict | None = None
    last_refusal: dict | None = None
    data_dir: str | None = None
    machine_id: str | None = None


def load_state(state_dir: Path | None = None) -> ReplicationState | None:
    env = _env()
    state_dir = state_dir or env.get_state_dir()
    raw = env.read_json(state_dir / REPLICATION_STATE_FILE)
    if not raw or not raw.get("storage_id") or not raw.get("store_id"):
        return None
    names = {f.name for f in dataclasses.fields(ReplicationState)}
    return ReplicationState(**{k: v for k, v in raw.items() if k in names})


def save_state(state: ReplicationState, state_dir: Path | None = None) -> Path:
    env = _env()
    state_dir = state_dir or env.get_state_dir()
    path = state_dir / REPLICATION_STATE_FILE
    payload = dataclasses.asdict(state)
    if not payload.get("machine_id"):
        # A rewrite of the state must never drop this machine's persisted identity.
        existing = env.read_json(path)
        payload["machine_id"] = existing.get("machine_id") if existing else None
    env.atomic_write_json(path, payload, mode=0o600)
    return path


def machine_id(state_dir: Path | None = None) -> str:
    """Persisted random id of THIS machine (``replication.json["machine_id"]``), created on first use.

    Hostnames collide across Macs (router-assigned names); the id is what tells a holder of this machine from a
    live writer elsewhere.
    """
    env = _env()
    state_dir = state_dir or env.get_state_dir()
    path = state_dir / REPLICATION_STATE_FILE
    raw = env.read_json(path) or {}
    existing = raw.get("machine_id")
    if isinstance(existing, str) and existing:
        return existing
    # A dedicated lock (not ``replication_lock``: callers may already hold it) keeps two first-use racers on one id.
    state_dir.mkdir(parents=True, exist_ok=True)
    with open(state_dir / "machine_id.lock", "a+") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            raw = env.read_json(path) or {}
            existing = raw.get("machine_id")
            if isinstance(existing, str) and existing:
                return existing
            raw["machine_id"] = uuid.uuid4().hex
            env.atomic_write_json(path, raw, mode=0o600)
            return raw["machine_id"]
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def _supervisor_running(state_dir: Path, pid: Any) -> bool:
    """True when ``pid`` is this state dir's running supervisor (``instance_lock``): a recorded pid that is alive but
    does not hold the lock is another process that reused the number."""
    return isinstance(pid, int) and not isinstance(pid, bool) and pid == instance_lock.supervisor_pid(state_dir)


def lease_held_locally(state: ReplicationState | None, state_dir: Path, *, now: datetime | None = None) -> bool:
    """True when the recorded supervisor is the one running for ``state_dir`` and its lease has not expired."""
    if state is None or not state.holder_id:
        return False
    expires = _parse_ts(state.lease_expires_at)
    if expires is None or expires <= (now or _utc_now()):
        return False
    return _supervisor_running(state_dir, state.supervisor_pid)


def lease_outage(state: ReplicationState | None, state_dir: Path, *, now: datetime | None = None) -> str | None:
    """Why writes are paused while this machine's supervisor runs without a live lease because the replica is unreachable.

    The recorded supervisor is the one running for ``state_dir`` and its lease is not live: either it still names its
    lease (it lapsed: no heartbeat came back in time, failed or still hanging) or ``last_refusal`` is
    ``replica_unreachable`` (a start could not claim: ``ReplicationSession.record_waiting``). The supervisor keeps
    serving reads and becomes the writer again by itself once the replica answers. Returns the recorded failure, or that
    no heartbeat has come back when none failed yet; None in every other state (a lost lease drops ``holder_id`` and
    ``supervisor_pid``).
    """
    if (
        state is None
        or not _supervisor_running(state_dir, state.supervisor_pid)
        or lease_held_locally(state, state_dir, now=now)
    ):
        return None
    refusal = state.last_refusal if isinstance(state.last_refusal, dict) else {}
    if refusal.get("code") == "replica_unreachable":
        return str(refusal.get("message") or "the replica could not be reached")
    if state.holder_id:
        return "the replica has not answered the heartbeat in time"
    return None


def writer_is_live(writer: dict | None, *, now: datetime | None = None) -> bool:
    """True iff ``writer`` is a dict without ``released_at`` whose ``lease_expires_at`` is in the future. Sole owner of lease-liveness parsing."""
    if not isinstance(writer, dict) or writer.get("released_at"):
        return False
    expires = _parse_ts(writer.get("lease_expires_at"))
    return expires is not None and expires > (now or _utc_now())


@contextlib.contextmanager
def replication_lock(state_dir: Path) -> Iterator[None]:
    """Blocking exclusive ``flock`` serialising every flush/sync/restore on this machine."""
    state_dir.mkdir(parents=True, exist_ok=True)
    with open(state_dir / REPLICATION_LOCK_FILE, "a+") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


# ---------------------------------------------------------------------------
# Store / credentials
# ---------------------------------------------------------------------------


class ReplicationRefusal(RuntimeError):
    """Named refusal; ``code`` is always a member of ``CODES``."""

    CODES = frozenset(
        {
            "replication_disabled",
            "replica_unreachable",
            "no_replica",
            "replica_tenant_mismatch",
            "replica_older",
            "replica_schema_newer",
            "live_elsewhere",
            "generation_fenced",
            "lease_lost",
            "prefix_not_empty",
            "supervisor_running",
            "litestream_unavailable",
            "offline_readonly",
        }
    )

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def build_replica_store(cfg: ReplicationConfig, *, credentials: dict | None = None):
    ds = _ds()
    if cfg.local_replica_dir:
        return ds.LocalReplicaStore(Path(cfg.local_replica_dir).expanduser())
    return ds.S3ReplicaStore(cfg.bucket, credentials=credentials, region_name=cfg.region)


def mint_credentials(cfg: ReplicationConfig, storage_id: str, *, call_timeout: float | None = None) -> dict:
    """STS session narrowed to ``users/<storage_id>/*``, minted from the operator's AWS profile.

    ``call_timeout`` (the heartbeat path's refresh): one attempt with that connect and read timeout instead of the
    client defaults (60 s each, retried).
    """
    import boto3

    ds = _ds()
    client_kwargs: dict[str, Any] = {"region_name": cfg.region}
    if call_timeout is not None:
        client_kwargs["config"] = _single_attempt_config(call_timeout)
    sts = boto3.Session(profile_name=cfg.aws_profile).client("sts", **client_kwargs)
    minted = ds.mint_desk_session_credentials(
        storage_id,
        cfg.role_arn,
        cfg.bucket,
        sts_client=sts,
        region_name=cfg.region,
    )
    return {key: minted[key] for key in ("access_key_id", "secret_access_key", "session_token", "expiration")}


# A heartbeat makes at most this many replica calls: an STS refresh when the credentials are due, then two attempts of
# read manifest + read writer.json + conditional put (``heartbeat_writer``; the second only after a 412 conflict).
_HEARTBEAT_MAX_CALLS = 7
_HEARTBEAT_PASS_CALLS = 3  # one heartbeat_writer pass: read manifest, read writer.json, conditional put


def heartbeat_call_timeout(
    cfg: ReplicationConfig, *, failures: int = 0, remaining: float | None = None, refresh_due: bool = False
) -> float:
    """Connect and read timeout (each) of every call of one heartbeat attempt; each call is one attempt, no retries.

    A first attempt uses ``heartbeat_seconds / 16``: a whole heartbeat then ends within
    ``_HEARTBEAT_MAX_CALLS * 2 * timeout`` = 7/8 of ``heartbeat_seconds`` (26.25 s at 30 s, 7 s at 8 s). After
    ``failures`` consecutive failed attempts it doubles per failure, up to ``heartbeat_seconds / 4``, so a slow but
    working network (a TLS handshake over a poor connection) still renews; while ``remaining`` seconds are left before
    the local write deadline it is also capped at ``remaining / (2 * calls)`` (3 calls, 4 with an STS refresh due), so
    that attempt's calls end before the deadline. Never below the first value: an attempt started within
    ``2 * calls * heartbeat_seconds / 16`` of the deadline may end after it, which only delays the unfence. DNS
    resolution is not covered by either timeout."""
    first = float(cfg.heartbeat_seconds) / (_HEARTBEAT_MAX_CALLS + 1) / 2
    grown = min(first * 2 ** max(failures, 0), float(cfg.heartbeat_seconds) / 4)
    if remaining is not None:
        grown = min(grown, remaining / (2 * (_HEARTBEAT_PASS_CALLS + (1 if refresh_due else 0))))
    return max(first, grown)


def heartbeat_timeout_level(cfg: ReplicationConfig, attempt_seconds: float) -> int:
    """The ``failures`` level a heartbeat attempt that took ``attempt_seconds`` should start the next one at: the
    fewest doublings of the first per-call timeout that cover twice that attempt's average call. 0 on a fast network;
    on one whose calls take 3 s at the defaults, 2 (7.5 s, still capped by the time left before the deadline), so its
    regular beats succeed at once instead of failing first."""
    first = heartbeat_call_timeout(cfg)
    per_call = attempt_seconds / _HEARTBEAT_PASS_CALLS
    level = 0
    while first * 2**level < 2 * per_call and first * 2**level < float(cfg.heartbeat_seconds) / 4:
        level += 1
    return level


def _single_attempt_config(timeout: float):
    from botocore.config import Config

    return Config(connect_timeout=timeout, read_timeout=timeout, retries={"mode": "standard", "total_max_attempts": 1})


def _lease_store(cfg: ReplicationConfig, store: Any, credentials: dict | None, call_timeout: float) -> Any:
    """The store the heartbeat renews the lease through: ``store``'s bucket on a client whose calls are one attempt
    with ``call_timeout`` (``heartbeat_call_timeout``). A directory replica (no bucket) has no network call to bound and
    is used as is."""
    bucket = getattr(store, "bucket", None)
    if not bucket:
        return store
    import boto3

    kwargs: dict[str, Any] = {}
    if credentials is not None:
        kwargs.update(
            aws_access_key_id=credentials["access_key_id"],
            aws_secret_access_key=credentials["secret_access_key"],
            aws_session_token=credentials["session_token"],
        )
    client = boto3.client("s3", region_name=cfg.region, config=_single_attempt_config(call_timeout), **kwargs)
    return _ds().S3ReplicaStore(bucket, client=client)


def credentials_expiring(credentials: dict | None, *, within_seconds: int = 600) -> bool:
    if not credentials:
        return False
    expires = _parse_ts(credentials.get("expiration"))
    if expires is None:
        return True
    return expires <= _utc_now() + timedelta(seconds=within_seconds)


def make_holder_id(pid: int | None = None, *, state_dir: Path | None = None) -> str:
    """``local:<hostname>:<machine_id>:<pid>``."""
    return (
        f"{LOCAL_HOLDER_KIND}:{socket.gethostname()}:{machine_id(state_dir)}:"
        f"{pid if pid is not None else os.getpid()}"
    )


def _store_id(store: Any) -> str:
    bucket = getattr(store, "bucket", None)
    if bucket:
        return f"s3:{bucket}"
    return f"local:{getattr(store, 'replica_root', '')}"


def _open_store(cfg: ReplicationConfig, storage_id: str) -> tuple[Any, dict | None]:
    """Store plus freshly minted credentials (S3 mode only)."""
    if cfg.local_replica_dir:
        return build_replica_store(cfg), None
    credentials = mint_credentials(cfg, storage_id)
    return build_replica_store(cfg, credentials=credentials), credentials


def sidecar_fingerprint(data_dir: Path) -> tuple:
    entries: list[tuple[str, int, int]] = []
    for rel, path in sorted(_ds()._collect_user_workspace_files(data_dir).items()):
        if rel == "finance.db":
            continue
        try:
            st = path.stat()
        except FileNotFoundError:
            continue
        entries.append((rel, st.st_mtime_ns, st.st_size))
    return tuple(entries)


def _merge_state_unlocked(
    state_dir: Path, base: ReplicationState, **fields: Any
) -> ReplicationState:
    """Reload the on-disk state (another process may have flushed), apply ``fields``, never lower the synced revision."""
    current = load_state(state_dir)
    if current is None or current.storage_id != base.storage_id:
        current = dataclasses.replace(base)
    revision = fields.pop("last_synced_revision", None)
    for key, value in fields.items():
        setattr(current, key, value)
    if revision is not None:
        current.last_synced_revision = max(int(current.last_synced_revision), int(revision))
    save_state(current, state_dir)
    return current


def effective_last_synced_revision(state: ReplicationState | None, data_dir: Path, storage_id: str, store_id: str) -> int:
    """Highest revision this machine knows it published: ``replication.json`` or the Tier-2 cache ``.desk_sync_state.json``.

    A flush that published revision R+1 but died before ``replication.json`` was written leaves the cache ahead; the
    cache only counts when its ``storage_id``/``store_id`` match.
    """
    recorded = int(state.last_synced_revision) if state is not None else 0
    cached = 0
    try:
        raw = json.loads((Path(data_dir) / ".desk_sync_state.json").read_text(encoding="utf-8"))
        if isinstance(raw, dict) and raw.get("storage_id") == storage_id and raw.get("store_id") == store_id:
            cached = int(raw.get("revision") or 0)
    except (OSError, ValueError, TypeError):
        pass
    return max(recorded, cached)


def _dead_local_holder(holder_id: Any, *, own_holder_id: str | None = None, state_dir: Path | None = None) -> bool:
    """True for a ``local:<this hostname>:<this machine_id>:<pid>`` holder (not ``own_holder_id``) that is not this
    state dir's running supervisor (``instance_lock``): a pid that is alive without the lock is another process that
    reused the number, and its lease is as orphaned as one whose pid is gone.

    A holder with another machine_id (or the pre-machine_id ``local:<host>:<pid>`` format) is foreign even when its pid
    is dead on this host: the pid says nothing about a process on another Mac.
    """
    if not isinstance(holder_id, str) or holder_id == own_holder_id:
        return False
    kind, sep, rest = holder_id.partition(":")
    if not sep or kind != LOCAL_HOLDER_KIND:
        return False
    parts = rest.rsplit(":", 2)
    if len(parts) != 3:
        return False
    host, holder_machine, pid_text = parts
    if host != socket.gethostname() or holder_machine != machine_id(state_dir):
        return False
    try:
        pid = int(pid_text)
    except ValueError:
        return False
    return not _supervisor_running(state_dir or _env().get_state_dir(), pid)


def release_dead_local_writer(
    ds: Any, store: Any, sid: str, *, own_holder_id: str | None = None, state_dir: Path | None = None
) -> bool:
    """Release a live ``writer.json`` lease held by a dead supervisor of THIS machine (judged from writer.json itself).

    Returns True when a lease was released. Never raises: a fenced/unreachable release just leaves the lease to expire.
    """
    try:
        writer, _etag = ds.read_writer(store, sid)
    except Exception:
        return False
    if not writer_is_live(writer) or not _dead_local_holder(
        writer.get("holder_id"), own_holder_id=own_holder_id, state_dir=state_dir
    ):
        return False
    try:
        ds.release_writer(
            replica_store=store,
            storage_id=sid,
            holder_id=writer["holder_id"],
            generation=int(writer.get("generation") or 0),
        )
    except Exception:
        return False
    return True


# ---------------------------------------------------------------------------
# Archive
# ---------------------------------------------------------------------------


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


# Not ledger content: Litestream's own bookkeeping tables (it writes them while it replicates) and ANALYZE statistics.
_UNTRACKED_TABLE_PREFIXES = ("_litestream_", "sqlite_stat")


def _ledger_row_digests(db_path: Path) -> dict[str, collections.Counter]:
    """Per content table (name and schema), the multiset of its rows' sha256: one read snapshot of committed rows,
    independent of page layout, WAL state, row order and file metadata."""
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        conn.execute("BEGIN")  # one snapshot across every table
        tables = conn.execute("SELECT name, sql FROM sqlite_master WHERE type = 'table' ORDER BY name").fetchall()
        digests: dict[str, collections.Counter] = {}
        for name, sql in tables:
            if name.startswith(_UNTRACKED_TABLE_PREFIXES) or str(sql or "").upper().startswith("CREATE VIRTUAL TABLE"):
                continue  # a virtual table's rows live in its shadow tables, which are covered
            quoted = name.replace('"', '""')
            digests[f"{name}\n{sql}"] = collections.Counter(
                hashlib.sha256(repr(row).encode()).hexdigest() for row in conn.execute(f'SELECT * FROM "{quoted}"')
            )
        return digests
    finally:
        conn.close()


def _derived_tables(db_path: Path) -> set[str]:
    """Tables whose rows follow other rows: SQLite's own (``sqlite_sequence``) and virtual tables' shadow tables."""
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        tables = conn.execute("SELECT name, sql FROM sqlite_master WHERE type = 'table'").fetchall()
    finally:
        conn.close()
    virtual = [name for name, sql in tables if str(sql or "").upper().startswith("CREATE VIRTUAL TABLE")]
    return {
        name for name, _sql in tables
        if name.startswith("sqlite_") or any(name.startswith(f"{vtab}_") for vtab in virtual)
    }


def ledger_rows_only_in(archive: Path, ledger: Path) -> dict[str, int]:
    """Per table, how many rows ``archive`` has that ``ledger`` does not: what this machine had that the restored
    replica lacks. Derived tables (``_derived_tables``) are left out; their rows follow the ones counted."""
    left, right = _ledger_row_digests(archive), _ledger_row_digests(ledger)
    derived = _derived_tables(archive) | _derived_tables(ledger)
    counts: dict[str, int] = {}
    for key, rows in left.items():
        name = key.split("\n", 1)[0]
        only = sum((rows - right.get(key, collections.Counter())).values())
        if only and name not in derived:
            counts[name] = only
    return counts


def _workspace_archive_record(archive: Path, ledger: Path) -> dict:
    """What ``cashnerd status`` reports after a claim restored a newer replica over commits of this machine that never
    reached it: the archive and the rows it holds that the ledger now lacks (per table)."""
    tables = ledger_rows_only_in(archive / "finance.db", ledger)
    return {"archive": str(archive), "rows_differing": sum(tables.values()), "tables": tables, "at": _iso(_utc_now())}


def workspace_archive_summary(record: dict) -> str:
    """The sentence the supervisor log and ``cashnerd status`` show for a ``_workspace_archive_record``."""
    tables = ", ".join(f"{name}: {count}" for name, count in sorted((record.get("tables") or {}).items()))
    return (
        f"at {record.get('at')}, {record.get('rows_differing')} row(s) ({tables or 'no table rows'}) made on this "
        "machine were not in the replica another writer published meanwhile; the replica was restored, and the "
        f"workspace as it was is in {record.get('archive')}"
    )


def _copy_sqlite(src: Path, dst: Path) -> None:
    """Copy with the sqlite backup API so committed WAL content is included; result is a single rollback-journal file."""
    try:
        source = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
        source.execute("SELECT 1 FROM sqlite_master LIMIT 1")
    except sqlite3.OperationalError:
        source = sqlite3.connect(str(src))
    try:
        target = sqlite3.connect(str(private_ledger_file(dst)))
        try:
            source.backup(target)
            target.execute("PRAGMA journal_mode=DELETE")
            target.commit()
        finally:
            target.close()
    finally:
        source.close()


def archive_workspace(data_dir: Path, *, label: str, now: datetime | None = None) -> Path:
    """Copy the replicated workspace set (``finance.db`` via the sqlite backup API, every other file from ``ds._collect_user_workspace_files``) to ``<data_dir>/archive/<label>-<UTC>/`` with a verified sha256 manifest."""
    stamp = (now or _utc_now()).astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    archive_root = private_dir(data_dir / "archive")
    dest = archive_root / f"{label}-{stamp}"
    suffix = 1
    while dest.exists():
        suffix += 1
        dest = archive_root / f"{label}-{stamp}-{suffix}"
    dest.mkdir(mode=0o700)

    db_src = data_dir / "finance.db"
    if db_src.is_file():
        _copy_sqlite(db_src, dest / "finance.db")
        check = sqlite3.connect(str(dest / "finance.db"))
        try:
            integrity = check.execute("PRAGMA integrity_check").fetchone()
        finally:
            check.close()
        if not integrity or str(integrity[0]).lower() != "ok":
            raise RuntimeError(f"archived finance.db failed integrity_check: {integrity}")
    ds = _ds()
    for rel, src in ds._collect_user_workspace_files(data_dir).items():
        if rel == "finance.db":
            continue
        try:
            raw = ds._read_workspace_file_bytes(src, rel)  # sqlite sidecars go through the backup API
        except FileNotFoundError:
            continue
        target = dest / rel
        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        private_ledger_file(target)  # archived sidecars (gateway state, rules) stay owner-only
        target.write_bytes(raw)

    files = sorted(p for p in dest.rglob("*") if p.is_file())
    lines = [f"{_sha256_file(p)}  {p.relative_to(dest).as_posix()}" for p in files]
    manifest = private_ledger_file(dest / "MANIFEST.sha256")  # archive metadata is private like the copies it lists
    manifest.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")

    for line in manifest.read_text(encoding="utf-8").splitlines():
        digest, rel = line.split("  ", 1)
        if _sha256_file(dest / rel) != digest:
            raise RuntimeError(f"archive verification failed for {rel} in {dest}")
    return dest


# ---------------------------------------------------------------------------
# Session
# ---------------------------------------------------------------------------


def _refusal_from_deskerr(exc: Exception, *, default_code: str, prefix: str) -> ReplicationRefusal:
    text = str(exc)
    if "tenant marker mismatch" in text or "missing tenant_marker" in text:
        return ReplicationRefusal("replica_tenant_mismatch", f"{prefix}: {text}")
    return ReplicationRefusal(default_code, f"{prefix}: {text}")


# Files a previous run leaves in the workspace that must not survive a restore.
_STALE_WORKSPACE_FILES = (
    ".desk_sync_state.json",
    ".desk_sync_pages.bin",
    ".unflushed_revision.json",
)


def _inspect_staged_ledger(db_path: Path) -> tuple[str | None, int]:
    """(tenant_marker.user_id, schema version) of a staged ledger, opened read-only.

    Schema version is ``MAX(schema_version.version)``; ``PRAGMA user_version`` when that table is absent or empty.
    """
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        tenant = None
        if "tenant_marker" in tables:
            row = conn.execute("SELECT user_id FROM tenant_marker WHERE singleton = 1").fetchone()
            tenant = str(row[0]) if row else None
        version = None
        if "schema_version" in tables:
            row = conn.execute("SELECT MAX(version) FROM schema_version").fetchone()
            version = int(row[0]) if row and row[0] is not None else None
        if version is None:
            version = int(conn.execute("PRAGMA user_version").fetchone()[0])
        return tenant, version
    finally:
        conn.close()


def _stage_replica(
    *, ds: Any, store: Any, sid: str, data_dir: Path, generation: int, code_schema_version: int
) -> tuple[Path, int]:
    """Restore the replica into ``<data_dir parent>/.<name>.restore-staging`` and gate it; the workspace is untouched.

    Returns ``(staging_dir, restored_revision)``; the staging dir is removed on every failure path. The caller owns
    removing it after a successful ``_install_staged``.
    """
    staging = data_dir.parent / f".{data_dir.name}.restore-staging"
    shutil.rmtree(staging, ignore_errors=True)
    try:
        try:
            result = ds.restore_from_replica(
                user_dir=staging,
                storage_id=sid,
                generation=generation,
                replica_store=store,
                prior_unflushed_detected=(data_dir / ".unflushed_revision.json").exists(),
            )
        except ds.StaleGenerationFenceError as exc:
            raise ReplicationRefusal("generation_fenced", f"replica fenced while restoring: {exc}") from exc
        except Exception as exc:
            raise _refusal_from_deskerr(
                exc, default_code="replica_unreachable", prefix="restore from replica failed"
            ) from exc
        try:
            tenant, version = _inspect_staged_ledger(staging / "finance.db")
        except sqlite3.Error as exc:
            raise ReplicationRefusal("replica_unreachable", f"restored replica ledger is unreadable: {exc}") from exc
        if tenant != sid:
            raise ReplicationRefusal(
                "replica_tenant_mismatch", f"restored replica ledger belongs to tenant {tenant!r}, expected {sid!r}"
            )
        if version > code_schema_version:
            raise ReplicationRefusal(
                "replica_schema_newer",
                f"replica schema {version} is newer than this code's schema {code_schema_version}",
            )
        return staging, int(result.get("restored_revision") or 0)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise


def _unlink_with_sqlite_siblings(path: Path) -> None:
    path.unlink(missing_ok=True)
    for suffix in _ds()._SQLITE_SIDE_SUFFIXES:
        path.with_name(path.name + suffix).unlink(missing_ok=True)


def _install_staged(staging: Path, data_dir: Path, manifest: dict) -> None:
    """Replace the workspace files with the staged replica (stale sync files and every ``-wal/-shm/-journal`` sibling removed).

    Only local files the replica ``manifest``'s ``files_scope`` covers are removed: an older-scope replica never
    carried the rest and cannot put it back (the owner's ``restore_from_replica`` applies the same rule).
    """
    ds = _ds()
    manifest_scope = ds._manifest_files_scope(manifest)
    data_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    for name in _STALE_WORKSPACE_FILES:
        (data_dir / name).unlink(missing_ok=True)
    for existing in ds._collect_user_workspace_files(data_dir):
        if ds._scope_covers(manifest_scope, existing):
            _unlink_with_sqlite_siblings(data_dir / existing)
    for src in sorted(p for p in staging.rglob("*") if p.is_file()):
        dst = data_dir / src.relative_to(staging)
        dst.parent.mkdir(parents=True, exist_ok=True)
        _unlink_with_sqlite_siblings(dst)
        os.replace(src, dst)


class ReplicationSession:
    """One per supervisor run: owns the store, credentials, generation, and the flush/heartbeat ticks."""

    def __init__(
        self,
        *,
        cfg: ReplicationConfig,
        storage_id: str,
        state_dir: Path,
        data_dir: Path,
        store: Any,
        generation: int,
        holder_id: str,
        credentials: dict | None,
        supervisor_pid: int | None,
        offline_readonly: bool = False,
        lease_expires_at: datetime | None = None,
    ) -> None:
        self.cfg = cfg
        self.storage_id = storage_id
        self.state_dir = state_dir
        self.data_dir = data_dir
        self.store = store
        self.lease_call_timeout = heartbeat_call_timeout(cfg)
        self.lease_store = _lease_store(cfg, store, credentials, self.lease_call_timeout)  # the heartbeat's calls
        self.generation = generation
        self.holder_id = holder_id
        self.credentials = credentials
        self.supervisor_pid = supervisor_pid
        self.offline_readonly = offline_readonly
        self._set_lease(lease_expires_at)
        self.restored_revision: int | None = None  # set by start() when the replica was restored into data_dir
        self.archive_dir: Path | None = None  # pre-restore archive of the prior workspace, when one was written
        # ``_workspace_archive_record`` when this claim restored a newer replica over rows that never reached it
        self.workspace_archive: dict | None = None
        self._file_desk: Any = None

    # -- construction -------------------------------------------------------

    @classmethod
    def start(
        cls,
        *,
        cfg: ReplicationConfig,
        state_dir: Path,
        data_dir: Path,
        tenant_id: str,
        supervisor_pid: int | None,
        offline_readonly: bool = False,
        code_schema_version: int,
        litestream: bool = True,
    ) -> "ReplicationSession":
        """Claim the writer lease for this machine (restoring a newer replica first) and record it.

        ``litestream=False`` claims for a run that starts no Litestream (a restore standing in for the stopped
        program, ``durability.stand_in_for_stopped_program``), so a missing binary does not refuse it."""
        if not cfg.enabled:
            raise ReplicationRefusal("replication_disabled", "replication is not enabled in config.json")
        sid = effective_storage_id(cfg, tenant_id)
        try:
            return cls._start(
                cfg=cfg,
                sid=sid,
                state_dir=state_dir,
                data_dir=data_dir,
                tenant_id=tenant_id,
                supervisor_pid=supervisor_pid,
                offline_readonly=offline_readonly,
                code_schema_version=code_schema_version,
                litestream=litestream,
            )
        except ReplicationRefusal as refusal:
            cls._record_refusal(state_dir, data_dir, cfg, sid, refusal)
            raise

    @staticmethod
    def _record_refusal(
        state_dir: Path, data_dir: Path, cfg: ReplicationConfig, sid: str, refusal: ReplicationRefusal
    ) -> None:
        try:
            state = load_state(state_dir)
            if state is None or state.storage_id != sid:
                store_id = f"local:{Path(cfg.local_replica_dir).expanduser().resolve()}" if cfg.local_replica_dir else f"s3:{cfg.bucket}"
                state = ReplicationState(storage_id=sid, store_id=store_id)
            if state.data_dir is None:
                state.data_dir = str(Path(data_dir).resolve())
            state.last_refusal = {"code": refusal.code, "message": refusal.message, "at": _iso(_utc_now())}
            save_state(state, state_dir)
        except OSError:
            pass

    @classmethod
    def _start(
        cls,
        *,
        cfg: ReplicationConfig,
        sid: str,
        state_dir: Path,
        data_dir: Path,
        tenant_id: str,
        supervisor_pid: int | None,
        offline_readonly: bool,
        code_schema_version: int,
        litestream: bool = True,
    ) -> "ReplicationSession":
        ds = _ds()
        holder_id = make_holder_id(supervisor_pid, state_dir=state_dir)
        if sid != tenant_id:
            raise ReplicationRefusal(
                "replica_tenant_mismatch",
                f"configured storage_id {sid!r} differs from the ledger tenant {tenant_id!r}",
            )

        if offline_readonly:
            # Reads only: never claim the lease, restore, or write the replica.
            try:
                store, credentials = _open_store(cfg, sid)
            except Exception:
                store, credentials = None, None
            prior = load_state(state_dir)
            return cls(
                cfg=cfg,
                storage_id=sid,
                state_dir=state_dir,
                data_dir=data_dir,
                store=store,
                generation=prior.generation if prior else 0,
                holder_id=holder_id,
                credentials=credentials,
                supervisor_pid=supervisor_pid,
                offline_readonly=True,
            )

        if litestream and shutil.which(cfg.litestream_bin) is None:
            # Before the claim: an unavailable litestream must not touch the lease or bump the generation.
            raise ReplicationRefusal(
                "litestream_unavailable", f"litestream binary not found: {cfg.litestream_bin!r}"
            )

        try:
            store, credentials = _open_store(cfg, sid)
        except Exception as exc:
            raise ReplicationRefusal("replica_unreachable", f"replica unreachable: {exc}") from exc

        # Claim the lease FIRST: nothing below (manifest read, staging, gates) may race a hosted writer's publish.
        release_dead_local_writer(ds, store, sid, own_holder_id=holder_id, state_dir=state_dir)
        try:
            claim = ds.claim_writer(
                replica_store=store,
                storage_id=sid,
                kind=LOCAL_HOLDER_KIND,
                holder_id=holder_id,
                ttl_seconds=cfg.lease_ttl_seconds,
            )
        except ds.LiveElsewhereError as exc:
            raise ReplicationRefusal("live_elsewhere", str(exc)) from exc
        except ds.RestoreVerificationError as exc:
            raise ReplicationRefusal("no_replica", f"no replica for tenant {sid}") from exc
        except (ds.StaleGenerationFenceError, ds.ConditionalPublishError) as exc:
            raise ReplicationRefusal("generation_fenced", f"writer claim fenced: {exc}") from exc
        except Exception as exc:
            raise ReplicationRefusal("replica_unreachable", f"writer claim failed: {exc}") from exc
        generation = int(claim["generation"])
        writer = claim.get("writer") or {}

        prior = load_state(state_dir)
        if prior is not None and prior.storage_id != sid:
            prior = None
        staging: Path | None = None
        archive_dir: Path | None = None
        workspace_archive: dict | None = None
        needs_restore = False
        restored_revision = 0
        last_synced = 0
        try:
            try:
                manifest, _etag = ds.read_replica_manifest(store, sid)
            except Exception as exc:
                raise ReplicationRefusal("replica_unreachable", f"replica unreachable: {exc}") from exc
            if manifest is None:
                raise ReplicationRefusal("no_replica", f"no replica for tenant {sid}")
            verification = manifest.get("sqlite_verification") or {}
            marker = verification.get("tenant_marker")
            if str(manifest.get("storage_id") or "") != sid or (marker is not None and str(marker) != sid):
                raise ReplicationRefusal(
                    "replica_tenant_mismatch",
                    f"replica manifest belongs to tenant {manifest.get('storage_id')!r}"
                    f" (marker {marker!r}), expected {sid!r}",
                )

            revision = int(manifest.get("revision") or 0)
            last_synced = effective_last_synced_revision(prior, data_dir, sid, _store_id(store))
            if revision < last_synced:
                raise ReplicationRefusal(
                    "replica_older",
                    f"replica older than this machine: replica revision {revision} < last synced {last_synced}",
                )

            needs_restore = revision > last_synced or not (data_dir / "finance.db").is_file()
            restored_revision = revision
            if needs_restore:
                # Restore into a staging dir and gate on schema/tenant BEFORE touching the workspace.
                staging, restored_revision = _stage_replica(
                    ds=ds,
                    store=store,
                    sid=sid,
                    data_dir=data_dir,
                    generation=int(manifest.get("generation") or generation),
                    code_schema_version=code_schema_version,
                )
                try:
                    if ds._collect_user_workspace_files(data_dir):
                        archive_dir = archive_workspace(data_dir, label="pre-restore")
                    with replication_lock(state_dir):
                        _install_staged(staging, data_dir, manifest)
                    if archive_dir is not None:
                        record = _workspace_archive_record(archive_dir, data_dir / "finance.db")
                        # A newer replica that already holds everything this machine had sets nothing aside.
                        workspace_archive = record if record["rows_differing"] else None
                except Exception as exc:
                    raise ReplicationRefusal(
                        "replica_unreachable", f"installing the restored replica failed: {exc}"
                    ) from exc
        except BaseException:
            # Any refusal after the claim frees the lease without a flush (nothing local was published).
            with contextlib.suppress(Exception):
                ds.release_writer(replica_store=store, storage_id=sid, holder_id=holder_id, generation=generation)
            raise
        finally:
            if staging is not None:
                shutil.rmtree(staging, ignore_errors=True)

        now = _utc_now()
        session = cls(
            cfg=cfg,
            storage_id=sid,
            state_dir=state_dir,
            data_dir=data_dir,
            store=store,
            generation=generation,
            holder_id=holder_id,
            credentials=credentials,
            supervisor_pid=supervisor_pid,
            lease_expires_at=_parse_ts(writer.get("lease_expires_at"))
            or now + timedelta(seconds=cfg.lease_ttl_seconds),
        )
        session.restored_revision = restored_revision if needs_restore else None
        session.archive_dir = archive_dir
        session.workspace_archive = workspace_archive
        base = prior or ReplicationState(storage_id=sid, store_id=_store_id(store))
        base = dataclasses.replace(
            base,
            store_id=_store_id(store),
            data_dir=str(Path(data_dir).resolve()),
            holder_id=holder_id,
            supervisor_pid=supervisor_pid,
            generation=generation,
            heartbeat_at=writer.get("heartbeat_at") or _iso(now),
            lease_expires_at=_iso(session.lease_expires_at),
            last_synced_revision=max(restored_revision, last_synced),
            last_synced_at=_iso(now),
            credentials=credentials,
            last_refusal=None,
        )
        save_state(base, state_dir)
        return session

    # -- state helpers ------------------------------------------------------

    def _base_state(self) -> ReplicationState:
        return ReplicationState(
            storage_id=self.storage_id,
            store_id=_store_id(self.store),
            data_dir=str(Path(self.data_dir).resolve()),
        )

    def _merge(self, *, locked: bool = False, **fields: Any) -> ReplicationState:
        if locked:
            return _merge_state_unlocked(self.state_dir, self._base_state(), **fields)
        with replication_lock(self.state_dir):
            return _merge_state_unlocked(self.state_dir, self._base_state(), **fields)

    def _fenced(self, exc: Exception) -> ReplicationRefusal:
        return ReplicationRefusal("generation_fenced", f"generation {self.generation} fenced by the replica: {exc}")

    # -- supervisor surface ---------------------------------------------------

    def litestream_command(self) -> tuple[list[str], dict[str, str], Path]:
        cfg = self.cfg
        if shutil.which(cfg.litestream_bin) is None:
            raise ReplicationRefusal(
                "litestream_unavailable", f"litestream binary not found: {cfg.litestream_bin!r}"
            )
        text = _ds().render_litestream_config(
            db_path=self.data_dir / "finance.db",
            storage_id=self.storage_id,
            replica_store=self.store,
            region=cfg.region,
        )
        env: dict[str, str] = {}
        if not cfg.local_replica_dir:
            env = {"AWS_REGION": cfg.region, "AWS_DEFAULT_REGION": cfg.region}
            if self.credentials:
                env.update(
                    AWS_ACCESS_KEY_ID=self.credentials["access_key_id"],
                    AWS_SECRET_ACCESS_KEY=self.credentials["secret_access_key"],
                    AWS_SESSION_TOKEN=self.credentials["session_token"],
                )
        yml = self.state_dir / "litestream.yml"
        _write_private_text(yml, text)
        argv = [cfg.litestream_bin, "replicate", "-config", str(yml)]
        # Litestream must never outlive the supervisor that holds the lease, nor publish past the lease: parent_guard
        # kills it on reparenting, and by itself once the recorded local deadline is a second short of the replica-side
        # expiry with no renewal, even when the supervisor is stopped or the machine just woke.
        headroom = (cfg.lease_ttl_seconds - cfg.heartbeat_seconds) / 2
        guarded = [
            sys.executable,
            "-m",
            "finance_cli.local_runtime.parent_guard",
            "--parent-pid",
            str(os.getpid()),
            "--lease-file",
            str(self.state_dir / REPLICATION_STATE_FILE),
            "--stop-after",
            str(max(headroom - 1.0, headroom / 2)),
            "--",
            *argv,
        ]
        return guarded, env, yml

    def _set_lease(self, replica_expires_at: datetime | None) -> None:
        """Record the replica's lease expiry and this machine's own, earlier, write deadline.

        Local writes stop ``(lease_ttl_seconds - heartbeat_seconds) / 2`` before ``writer.json`` expires (30 s at the
        defaults, still after the next scheduled heartbeat): from then every ``db.connect()`` commit is refused, and that
        headroom is the supervisor's budget to stop Litestream before another writer may claim the lease.
        ``lease_expires_at`` (here and in ``replication.json``) is the local deadline.
        """
        self.replica_lease_expires_at = replica_expires_at
        self.lease_expires_at = None if replica_expires_at is None else self._local_deadline(replica_expires_at)

    def _local_deadline(self, replica_expires_at: datetime) -> datetime:
        return replica_expires_at - timedelta(seconds=(self.cfg.lease_ttl_seconds - self.cfg.heartbeat_seconds) / 2)

    def lease_live(self, now: datetime | None = None) -> bool:
        """True until this machine's local write deadline (see ``_set_lease``).

        Same instant as ``lease_held_locally`` on ``replication.json`` (both carry this ``lease_expires_at``), which is
        when ``db.connect()`` starts opening the ledger ``query_only``.
        """
        return self.lease_expires_at is not None and (now or _utc_now()) < self.lease_expires_at

    def record_waiting(self, waiting: bool) -> None:
        """Record (or clear) this supervisor in ``replication.json`` while it serves reads without the lease after a
        start could not reach the replica, so a refused write says so (``lease_outage``)."""
        self._merge(supervisor_pid=self.supervisor_pid if waiting else None)

    def probe_replica(self) -> str | None:
        """None when the replica answers (its manifest can be read), else why not. Reads only; never claims."""
        try:
            store, _credentials = _open_store(self.cfg, self.storage_id)
            _ds().read_replica_manifest(store, self.storage_id)
        except Exception as exc:
            return f"replica unreachable: {exc}"
        return None

    def heartbeat_call_timeout(self, level: int) -> float:
        """Per-call timeout for the next heartbeat attempt at ``level`` (consecutive failures, or what the last success
        needed: ``heartbeat_timeout_level``); capped by the time left before the local deadline while the lease is
        live (``heartbeat_call_timeout``)."""
        remaining = None
        if self.lease_live():
            remaining = (self.lease_expires_at - _utc_now()).total_seconds()
        return heartbeat_call_timeout(
            self.cfg,
            failures=level,
            remaining=remaining,
            refresh_due=not self.cfg.local_replica_dir and credentials_expiring(self.credentials),
        )

    def heartbeat_timeout_level(self, attempt_seconds: float) -> int:
        return heartbeat_timeout_level(self.cfg, attempt_seconds)

    def heartbeat(self, *, call_timeout: float | None = None) -> str | None:
        """Renew the writer lease; returns None when renewed, else why the replica could not be reached.

        ``call_timeout``: each replica call's connect and read timeout for this attempt (one try per call).
        An unreachable replica is not a refusal, even past ``lease_expires_at``: renewal only succeeds while
        ``writer.json`` still names this holder and generation, so a late renewal means nobody claimed or wrote in
        between. Raises ``ReplicationRefusal("lease_lost")`` when the replica says another holder took the lease or
        it was released (fenced).
        """
        if self.offline_readonly:
            return None
        if call_timeout is not None and call_timeout != self.lease_call_timeout:
            self.lease_call_timeout = call_timeout
            self.lease_store = _lease_store(self.cfg, self.store, self.credentials, call_timeout)
        ds = _ds()
        try:
            result = ds.heartbeat_writer(
                replica_store=self.lease_store,
                storage_id=self.storage_id,
                holder_id=self.holder_id,
                generation=self.generation,
                ttl_seconds=self.cfg.lease_ttl_seconds,
            )
        except ds.StaleGenerationFenceError as exc:
            refusal = ReplicationRefusal(
                "lease_lost",
                f"writer lease lost to another writer: {exc}; this machine stopped serving so the ledger has one "
                "writer (run `cashnerd start` once the other writer hands off)",
            )
            self._set_lease(None)
            self._merge(
                holder_id=None,
                supervisor_pid=None,
                heartbeat_at=None,
                lease_expires_at=None,
                last_refusal={"code": refusal.code, "message": refusal.message, "at": _iso(_utc_now())},
            )
            raise refusal from exc
        except ds.ReplicaDocumentError as exc:
            # Empty, truncated, mistyped or missing lease documents say nothing about another writer: ride it out
            # like an unreachable replica (a takeover is only a readable document naming one).
            failure = f"heartbeat failed: the replica returned an unusable lease document, not a takeover: {exc}"
            self._merge(last_refusal={"code": "replica_unreachable", "message": failure, "at": _iso(_utc_now())})
            return failure
        except Exception as exc:
            failure = f"heartbeat failed: {exc}"
            self._merge(last_refusal={"code": "replica_unreachable", "message": failure, "at": _iso(_utc_now())})
            return failure
        writer = result.get("writer", result) if isinstance(result, dict) else {}
        now = _utc_now()
        replica_expires = _parse_ts(writer.get("lease_expires_at")) or now + timedelta(seconds=self.cfg.lease_ttl_seconds)
        # Recorded first: every other process (db.connect's lease gate) reads replication.json, so this supervisor
        # counts the renewal (lease_live) only once that file says so too. A renewal succeeds only while writer.json
        # still names this holder and generation, so nobody claimed since the last one: whatever this machine
        # committed meanwhile, it was the only writer, and Litestream may publish it.
        self._merge(
            heartbeat_at=writer.get("heartbeat_at") or _iso(now),
            lease_expires_at=_iso(self._local_deadline(replica_expires)),
            last_refusal=None,
        )
        self._set_lease(replica_expires)
        return None

    def maybe_refresh_credentials(self, *, call_timeout: float | None = None) -> bool:
        if self.offline_readonly or self.cfg.local_replica_dir or not credentials_expiring(self.credentials):
            return False
        try:
            credentials = mint_credentials(
                self.cfg, self.storage_id, call_timeout=call_timeout or self.lease_call_timeout
            )
        except Exception as exc:
            self._merge(
                last_refusal={
                    "code": "replica_unreachable",
                    "message": f"credential refresh failed: {exc}",
                    "at": _iso(_utc_now()),
                }
            )
            return False
        self.credentials = credentials
        self.store = build_replica_store(self.cfg, credentials=credentials)
        self.lease_store = _lease_store(self.cfg, self.store, credentials, self.lease_call_timeout)
        self._merge(credentials=credentials, last_refusal=None)  # a successful refresh supersedes a prior refresh failure
        return True

    def _desk(self) -> Any:
        """``FileDesk`` over the current store (rebuilt when credential refresh swaps the store)."""
        desk = self._file_desk
        if desk is None or desk.replica_store is not self.store:
            desk = self._file_desk = _ds().FileDesk(self.data_dir, self.storage_id, self.store)
        return desk

    def tier1_tick(self) -> dict | None:
        """Upload changed replicated sidecars to ``current/`` (never finance.db, never a manifest); None when nothing
        changed. A sidecar that could not be read or uploaded raises, naming each one and its error, after the others
        were uploaded: the supervisor shows it in ``status`` and the log until a pass syncs it (it is retried every
        pass, so fixing the cause clears it)."""
        if self.offline_readonly:
            return None
        with replication_lock(self.state_dir):
            result = self._desk().sync()
        if result["errors"]:
            failed = "; ".join(f"{rel} ({error})" for rel, error in sorted(result["errors"].items()))
            raise RuntimeError(f"could not sync {failed}")
        return result if result["uploaded"] else None

    def flush(self) -> dict:
        if self.offline_readonly:
            return {"status": "offline_readonly", "durable": False}
        with replication_lock(self.state_dir):
            return self._flush_locked()

    def _flush_locked(self) -> dict:
        ds = _ds()
        try:
            result = ds.flush_verify_restore(
                user_dir=self.data_dir,
                storage_id=self.storage_id,
                generation=self.generation,
                replica_store=self.store,
            )
        except ds.StaleGenerationFenceError as exc:
            raise self._fenced(exc) from exc
        if result.get("durable"):
            self._merge(
                locked=True,
                last_synced_revision=int(result["revision"]),
                last_synced_at=_iso(_utc_now()),
            )
        return result

    def release(self, *, flush: bool = True) -> dict | None:
        """Drop the writer lease; with ``flush`` (default) a durable final flush comes first and its result is returned.

        One critical section under ``replication_lock``: the local holder record is cleared first, so every
        ``db.connect()`` from here on opens ``query_only`` and no barrier can publish after the final flush;
        then the final flush; then ``release_writer``. Raises ``ReplicationRefusal`` when the final flush is not
        durable (the holder record is restored and the lease stays held). ``flush=False`` frees the lease without
        publishing (callers that already flushed, or that must not publish).
        """
        if self.offline_readonly:
            return None
        ds = _ds()
        result = None
        with replication_lock(self.state_dir):
            held = load_state(self.state_dir)
            self._merge(locked=True, holder_id=None, supervisor_pid=None, heartbeat_at=None, lease_expires_at=None)
            if flush:
                result = self._flush_locked()
                if not result.get("durable"):
                    if held is not None:
                        self._merge(
                            locked=True,
                            holder_id=held.holder_id,
                            supervisor_pid=held.supervisor_pid,
                            heartbeat_at=held.heartbeat_at,
                            lease_expires_at=held.lease_expires_at,
                        )
                    raise ReplicationRefusal(
                        "replica_unreachable",
                        f"final flush not durable ({result.get('reason') or result.get('status')}); writer lease not released",
                    )
            try:
                ds.release_writer(
                    replica_store=self.store,
                    storage_id=self.storage_id,
                    holder_id=self.holder_id,
                    generation=self.generation,
                )
            except ds.StaleGenerationFenceError as exc:
                raise ReplicationRefusal("lease_lost", f"writer lease lost before release: {exc}") from exc
            self._set_lease(None)
        return result


def status_report(*, cfg: ReplicationConfig, state_dir: Path, storage_id: str) -> dict:
    """Session-free replication status from ``replication.json`` plus the replica's writer/manifest (best effort).

    ``owner`` is ``"local"`` (the live lease is this machine's recorded holder), ``"none"`` (no live lease) or
    ``"other:<kind>"``. ``revision``/``generation`` prefer this machine's recorded sync state, else the replica manifest.
    """
    ds = _ds()
    state = load_state(state_dir)
    if state is not None and state.storage_id != storage_id:
        state = None
    store = None
    writer = manifest = None
    try:
        store = build_replica_store(cfg, credentials=state.credentials if state else None)
        writer, _ = ds.read_writer(store, storage_id)
        manifest, _ = ds.read_replica_manifest(store, storage_id)
    except Exception:
        writer = None
    live = writer_is_live(writer)
    if live and state is not None and writer.get("holder_id") == state.holder_id:
        # This machine's lease; after a crash it stays on the replica until it expires or the next start releases it.
        running = _supervisor_running(state_dir, state.supervisor_pid)
        owner = LOCAL_HOLDER_KIND if running else f"{LOCAL_HOLDER_KIND}:not-running"
    elif live:
        owner = f"other:{writer.get('kind') or 'unknown'}"
    else:
        owner = "none"
    synced_at = _parse_ts(state.last_synced_at) if state else None
    # This machine's own figures while it holds the lease; otherwise the replica's when it could be read.
    use_local = state is not None and (owner == LOCAL_HOLDER_KIND or manifest is None)
    return {
        "owner": owner,
        "generation": state.generation if use_local else int((manifest or {}).get("generation") or 0),
        "revision": state.last_synced_revision if use_local else int((manifest or {}).get("revision") or 0),
        "lag_seconds": max(0, int((_utc_now() - synced_at).total_seconds())) if synced_at else None,
        "store": _store_id(store) if store is not None else (state.store_id if state else None),
        "holder_id": writer.get("holder_id") if live else None,
        "lease_expires_at": writer.get("lease_expires_at") if live else None,
    }


# ---------------------------------------------------------------------------
# init --adopt-local / compare / adopt-replica
# ---------------------------------------------------------------------------


def init_adopt_local(*, cfg: ReplicationConfig, state_dir: Path, data_dir: Path, storage_id: str) -> dict:
    """Seed an empty prefix with the local ledger as generation 1.

    Refuses (before any upload) when the ledger's tenant marker is not ``storage_id`` or a supervisor holds ``local.lock``.
    """
    ds = _ds()
    if not (Path(data_dir) / "finance.db").is_file():
        raise FileNotFoundError(f"no local ledger at {Path(data_dir) / 'finance.db'}")
    tenant = _ledger_tenant(data_dir)
    if tenant != storage_id:
        raise ReplicationRefusal(
            "replica_tenant_mismatch",
            f"local ledger belongs to tenant {tenant!r}, expected {storage_id!r}; refusing to seed",
        )
    state_dir.mkdir(parents=True, exist_ok=True)
    with instance_lock.held(state_dir) as acquired:
        if not acquired:
            raise ReplicationRefusal(
                "supervisor_running", "a local supervisor holds local.lock; run `cashnerd stop` first"
            )
        return _seed_replica(ds, cfg, state_dir, data_dir, storage_id)


def _seed_replica(ds: Any, cfg: ReplicationConfig, state_dir: Path, data_dir: Path, storage_id: str) -> dict:
    try:
        store, credentials = _open_store(cfg, storage_id)
        existing = store.list_keys(f"users/{storage_id}/")
    except Exception as exc:
        raise ReplicationRefusal("replica_unreachable", f"replica unreachable: {exc}") from exc
    if existing:
        raise ReplicationRefusal(
            "prefix_not_empty",
            f"replica prefix users/{storage_id}/ already holds {len(existing)} object(s); refusing to seed",
        )
    with replication_lock(state_dir):
        result = ds.flush_verify_restore(
            user_dir=data_dir, storage_id=storage_id, generation=1, replica_store=store, snapshot=True
        )
        if not result.get("durable"):
            raise _refusal_from_deskerr(
                RuntimeError(str(result.get("reason") or result.get("status"))),
                default_code="replica_unreachable",
                prefix="seeding the replica failed",
            )
        now = _iso(_utc_now())
        save_state(
            ReplicationState(
                storage_id=storage_id,
                store_id=_store_id(store),
                data_dir=str(Path(data_dir).resolve()),
                generation=1,
                last_synced_revision=int(result["revision"]),
                last_synced_at=now,
                credentials=credentials,
            ),
            state_dir,
        )
    return {
        "status": "seeded",
        "storage_id": storage_id,
        "generation": 1,
        "revision": int(result["revision"]),
        "store": _store_id(store),
    }


def _qident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _open_ro(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def _tables(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
    return {r[0] for r in rows}


def _columns(conn: sqlite3.Connection, table: str) -> list[str]:
    return [r[1] for r in conn.execute(f"PRAGMA table_info({_qident(table)})")]


def _count(conn: sqlite3.Connection, table: str) -> int:
    return int(conn.execute(f"SELECT COUNT(*) FROM {_qident(table)}").fetchone()[0])


def _set_compare(local: set[str], remote: set[str]) -> dict:
    return {
        "local_only": sorted(local - remote),
        "remote_only": sorted(remote - local),
        "both": len(local & remote),
    }


def _identity_set(conn: sqlite3.Connection, table: str, prefs: tuple[str, ...]) -> set[str]:
    columns = _columns(conn, table)
    column = next((c for c in prefs if c in columns), None)
    if column is None:
        return set()
    rows = conn.execute(f"SELECT {_qident(column)} FROM {_qident(table)} WHERE {_qident(column)} IS NOT NULL")
    return {str(r[0]) for r in rows}


_TXN_COMPARED = ("amount_cents", "date", "description", "category_id")
_TXN_EDIT_FIELDS = ("use_type", "category_id", "category_source", "is_active", "notes", "memo")


def _superseded_pending(
    local: sqlite3.Connection, remote: sqlite3.Connection, lrows: dict[str, dict], rrows: dict[str, dict], edit_cols: list[str]
) -> tuple[dict[str, dict], list[dict]]:
    """Local Plaid pending rows the record ledger proves superseded, keyed by their local key, plus unproven ambiguities.

    Proof: exactly one ACTIVE record row names the local row's ``plaid_txn_id`` (``active_successors``), and the
    record has no active copy of the pending row itself (it is absent, re-keyed in place, or inactive
    ``plaid_removed``). ``raw_plaid_json`` is read for this proof only; it is never a compared field.
    """
    rcols = set(_columns(remote, "transactions"))
    lcols = set(_columns(local, "transactions"))
    if not {"raw_plaid_json", "plaid_txn_id", "is_active"} <= rcols or "plaid_txn_id" not in lcols:
        return {}, []
    fields = [c for c in SUPERSEDED_FIELDS if c in edit_cols]
    successors = active_successors(remote, columns=fields)
    record_reason = {}
    if "inactive_reason" in rcols:
        record_reason = {str(r[0]): r[1] for r in remote.execute("SELECT plaid_txn_id, inactive_reason FROM transactions WHERE plaid_txn_id IS NOT NULL AND is_active = 0")}
    superseded: dict[str, dict] = {}
    ambiguous: list[dict] = []
    for key, lrow in lrows.items():
        pending_id = str(lrow.get("plaid_txn_id") or "")
        found = successors.get(pending_id) if pending_id else None
        if not found:
            continue
        rrow = rrows.get(key)
        if rrow is not None and (int(rrow.get("is_active") or 0) == 1 or record_reason.get(pending_id) != "plaid_removed"):
            continue  # the record still holds the pending row in its own right
        if len(found) > 1:
            ambiguous.append({"pending_key": key, "posted_keys": sorted(s["key"] for s in found), "why": "several active rows name this pending id"})
            continue
        (successor,) = found
        # Only a pending row still live on the local ledger, whose posting the local ledger never saw, carries edits.
        # A pending row the local ledger itself retired has none; a posted row the local ledger also holds carries its
        # own edits through edits_pending, which a stale pending value must never overwrite.
        carries = int(lrow.get("is_active") or 0) == 1 and successor["key"] not in lrows
        superseded[key] = {
            "pending_key": key,
            "posted_key": successor["key"],
            "evidence": {"posted_row_id": successor.get("id"), "raw_plaid_json.pending_transaction_id": pending_id},
            "record_pending_row": "absent" if rrow is None else "plaid_removed",
            "fields": {c: {"local": lrow.get(c), "remote": successor.get(c)} for c in fields if carries and lrow.get(c) != successor.get(c)},
        }
    return superseded, sorted(ambiguous, key=lambda a: a["pending_key"])


def _batch_identity(batch: dict) -> tuple | None:
    file_hash = batch.get("file_hash_sha256")
    if not file_hash:
        return None
    return (file_hash, batch.get("bank_parser"), batch.get("section_key") or "")


def _batch_fallback(batch: dict) -> tuple | None:
    name = batch.get("file_path") or batch.get("original_name") or batch.get("filename")
    if not name:
        return None
    return (batch.get("source_type"), os.path.basename(str(name)), batch.get("created_at"))


def _batches_collide(local_batch: dict, remote_batch: dict) -> bool:
    """Same id but demonstrably a different batch (content hash triple, else file/created fallback differ)."""
    for probe in (_batch_identity, _batch_fallback):
        left, right = probe(local_batch), probe(remote_batch)
        if left is not None and right is not None:
            return left != right
    return False


def _batch_transactions(local: sqlite3.Connection, batch: dict) -> list[dict]:
    """Local rows of a PDF batch: the schema has no txn->batch FK, so use the importer's ``dedupe_key`` namespace."""
    if batch.get("source_type") != "pdf" or not batch.get("file_hash_sha256"):
        return []
    if "dedupe_key" not in _columns(local, "transactions"):
        return []
    from finance_cli.importers.pdf import batch_key_prefix, batch_namespace_where

    where, params = batch_namespace_where(batch_key_prefix(batch.get("bank_parser"), batch["file_hash_sha256"], batch.get("section_key")))
    rows = local.execute(f"SELECT * FROM transactions WHERE {where} ORDER BY dedupe_key", params)
    return [dict(r) for r in rows]


def _local_only_batches(local: sqlite3.Connection, remote: sqlite3.Connection) -> list[dict]:
    local_batches = [dict(r) for r in local.execute("SELECT * FROM import_batches ORDER BY id")]
    remote_batches = [dict(r) for r in remote.execute("SELECT * FROM import_batches ORDER BY id")]
    remote_by_id = {str(b["id"]): b for b in remote_batches}
    remote_identities = {i for i in map(_batch_identity, remote_batches) if i is not None}
    remote_fallbacks = {f for f in map(_batch_fallback, remote_batches) if f is not None}
    out: list[dict] = []
    for batch in local_batches:
        same_id = remote_by_id.get(str(batch["id"]))
        collision = False
        if same_id is not None:
            if not _batches_collide(batch, same_id):
                continue
            collision = True
        else:
            identity, fallback = _batch_identity(batch), _batch_fallback(batch)
            if (identity is not None and identity in remote_identities) or (
                identity is None and fallback is not None and fallback in remote_fallbacks
            ):
                continue
        linked = batch.get("source_type") == "pdf" and bool(batch.get("file_hash_sha256"))
        out.append(
            {
                **batch,
                "id_collision": collision,
                "transactions_linked_by": "dedupe_key_prefix" if linked else "unavailable",
                "transactions": _batch_transactions(local, batch),
            }
        )
    return out


def _compare_connections(local: sqlite3.Connection, remote: sqlite3.Connection) -> dict:
    local_tables, remote_tables = _tables(local), _tables(remote)
    shared = sorted(local_tables & remote_tables)
    report: dict[str, Any] = {
        "tables": {name: {"local": _count(local, name), "remote": _count(remote, name)} for name in shared},
        "schema": {
            "local_only_tables": sorted(local_tables - remote_tables),
            "remote_only_tables": sorted(remote_tables - local_tables),
        },
    }

    if "transactions" in shared:
        lcols, rcols = set(_columns(local, "transactions")), set(_columns(remote, "transactions"))
        shared_cols = lcols & rcols
        compared = [c for c in _TXN_COMPARED if c in shared_cols]
        edit_cols = [c for c in _TXN_EDIT_FIELDS if c in shared_cols]
        select_cols = sorted(
            {"id", *compared, *edit_cols, *(c for c in ("account_id", "dedupe_key", "plaid_txn_id") if c in shared_cols)}
        )
        sql = f"SELECT {', '.join(_qident(c) for c in select_cols)} FROM transactions"
        keycols = set(select_cols)

        def load(conn: sqlite3.Connection) -> dict[str, dict]:
            return {txn_key(row, keycols): {c: row[c] for c in select_cols} for row in conn.execute(sql)}

        lrows, rrows = load(local), load(remote)
        superseded, superseded_ambiguous = _superseded_pending(local, remote, lrows, rrows, edit_cols)
        both_keys = sorted(lrows.keys() & rrows.keys() - superseded.keys())
        local_only = sorted(lrows.keys() - rrows.keys() - superseded.keys())
        remote_only = sorted(rrows.keys() - lrows.keys())
        report["transactions"] = {
            "local_only": local_only,
            "remote_only": remote_only,
            "both": len(both_keys),
            "conflict": [
                {
                    "key": key,
                    "local": {c: lrows[key][c] for c in compared},
                    "remote": {c: rrows[key][c] for c in compared},
                }
                for key in both_keys
                if any(lrows[key][c] != rrows[key][c] for c in compared)
            ],
        }
        if "date" in compared:
            report["max_date"] = {
                side: max((r["date"] for r in rows.values() if r["date"]), default=None)
                for side, rows in (("local", lrows), ("remote", rrows))
            }
        # Rows the replay quarantined on the record ledger: the marker and the inactive state it implies are the
        # unresolved overlap listed below, not an edit.
        marked = {key: keys for key, row in rrows.items() if (keys := overlap_pending_keys(row.get("notes")))}
        edits = []
        for key in both_keys:
            lrow, rrow = lrows[key], rrows[key]
            if key in marked:
                rrow = {**rrow, "notes": strip_overlap_pending(rrow.get("notes")), "is_active": lrow.get("is_active")}
            fields = {
                c: {"local": lrow[c], "remote": rrow[c]}
                for c in edit_cols
                if lrow[c] != rrow[c]
            }
            if fields:
                edits.append({"key": key, "fields": fields})
        report["edits_pending"] = edits
        report["edits_pending_count"] = len(edits)
        overlaps: list[dict] = []
        if {"account_id", "date", "amount_cents"} <= shared_cols:
            remote_by_sig: dict[tuple, list[str]] = {}
            for key in remote_only:
                row = rrows[key]
                remote_by_sig.setdefault((row["account_id"], row["date"], row["amount_cents"]), []).append(key)
            for key in local_only:
                row = lrows[key]
                for remote_key in remote_by_sig.get((row["account_id"], row["date"], row["amount_cents"]), ()):
                    overlaps.append(
                        {
                            "local_key": key,
                            "remote_key": remote_key,
                            "account_id": row["account_id"],
                            "date": row["date"],
                            "amount_cents": row["amount_cents"],
                        }
                    )
        for key, remote_keys in sorted(marked.items()):
            row = rrows[key]
            for remote_key in remote_keys:
                overlaps.append(
                    {
                        "local_key": key,
                        "remote_key": remote_key,
                        "account_id": row.get("account_id"),
                        "date": row.get("date"),
                        "amount_cents": row.get("amount_cents"),
                        "unresolved": "overlap_pending",
                    }
                )
        report["overlap_candidates"] = overlaps
        # Local Plaid pending rows the record ledger proves were posted under a new id (REPLAY-SUPERSEDED-PENDING):
        # out of local_only/edits_pending, listed with the field edits still to carry onto the posted row.
        report["superseded"] = [superseded[k] for k in sorted(superseded)]
        report["superseded_count"] = len(superseded)
        report["superseded_edits_pending"] = sum(1 for e in superseded.values() if e["fields"])
        report["superseded_ambiguous"] = superseded_ambiguous

    if "import_batches" in shared:
        lcols, rcols = _columns(local, "import_batches"), _columns(remote, "import_batches")
        count_col = next((c for c in ("imported_count", "extracted_count") if c in lcols and c in rcols), None)

        def batches(conn: sqlite3.Connection) -> dict[str, int | None]:
            col = f", {_qident(count_col)}" if count_col else ", NULL"
            return {str(r[0]): r[1] for r in conn.execute(f"SELECT id{col} FROM import_batches")}

        lb, rb = batches(local), batches(remote)
        report["import_batches"] = {
            "local_only": sorted(lb.keys() - rb.keys()),
            "remote_only": sorted(rb.keys() - lb.keys()),
            "per_batch": {bid: {"local": lb.get(bid), "remote": rb.get(bid)} for bid in sorted(lb.keys() | rb.keys())},
        }
        report["local_only_batches"] = _local_only_batches(local, remote)

    for table, prefs in (
        ("accounts", ("id",)),
        ("categories", ("name", "id")),
        ("vendor_memory", ("description_pattern", "id")),
    ):
        if table in shared:
            report[table] = _set_compare(_identity_set(local, table, prefs), _identity_set(remote, table, prefs))

    if "_operation_log" in shared:

        def oplog(conn: sqlite3.Connection) -> dict:
            count, head = conn.execute("SELECT COUNT(*), MAX(id) FROM _operation_log").fetchone()
            return {"count": int(count), "head_id": head}

        report["operation_log"] = {"local": oplog(local), "remote": oplog(remote)}
    from finance_cli import db as _db

    # replay-delta refuses a record ledger whose tenant_marker is not the replica ledger's own marker.
    report["replica"] = {"tenant_id": _db.ledger_facts(remote).tenant_id}
    return report


def _compare_store(cfg: ReplicationConfig, storage_id: str, against: str | None) -> Any:
    """Replica store for ``--against``: the configured one, ``s3://<bucket>[/users/<sid>[/]]``, or a replica directory."""
    if against is None:
        return _open_store(cfg, storage_id)[0]
    if against.startswith("s3://"):
        bucket, _, prefix = against[len("s3://") :].strip("/").partition("/")
        prefix = prefix.strip("/")
        if not bucket:
            raise ValueError(f"invalid --against value {against!r}")
        if prefix and prefix != f"users/{storage_id}":
            raise ValueError(
                f"--against {against!r}: prefix {prefix!r} does not name this storage id;"
                f" expected s3://{bucket} or s3://{bucket}/users/{storage_id}/"
            )
        return _open_store(dataclasses.replace(cfg, bucket=bucket, local_replica_dir=None), storage_id)[0]
    return build_replica_store(dataclasses.replace(cfg, bucket=None, local_replica_dir=against))


def compare(
    *,
    cfg: ReplicationConfig,
    state_dir: Path,
    data_dir: Path,
    storage_id: str,
    against: str | None,
    delta_out: Path | None = None,
) -> dict:
    """Read-only diff of the local ledger against a replica restored into a temp dir; publishes nothing.

    The returned dict doubles as a replayable delta (``local_only_batches``, ``edits_pending``,
    ``overlap_candidates``); with ``delta_out`` the same dict is also written there as private JSON.
    """
    ds = _ds()
    local_db = data_dir / "finance.db"
    if not local_db.is_file():
        raise FileNotFoundError(f"no local ledger at {local_db}")
    try:
        store = _compare_store(cfg, storage_id, against)
        manifest, _etag = ds.read_replica_manifest(store, storage_id)
    except ValueError:
        raise
    except Exception as exc:
        raise ReplicationRefusal("replica_unreachable", f"replica unreachable: {exc}") from exc
    if manifest is None:
        raise ReplicationRefusal("no_replica", f"no replica for tenant {storage_id}")
    with tempfile.TemporaryDirectory(prefix="cashnerd-compare-") as scratch:
        remote_dir = Path(scratch) / "remote"
        try:
            ds.restore_from_replica(
                user_dir=remote_dir,
                storage_id=storage_id,
                generation=int(manifest.get("generation") or 0),
                replica_store=store,
            )
        except ds.DeskSyncError as exc:
            raise _refusal_from_deskerr(exc, default_code="replica_unreachable", prefix="restoring the replica failed") from exc
        local_conn = _open_ro(local_db)
        try:
            remote_conn = _open_ro(remote_dir / "finance.db")
            try:
                report = _compare_connections(local_conn, remote_conn)
            finally:
                remote_conn.close()
        finally:
            local_conn.close()
    report["replica"].update(
        storage_id=storage_id,
        store=_store_id(store),
        generation=int(manifest.get("generation") or 0),
        revision=int(manifest.get("revision") or 0),
    )
    if delta_out is not None:
        _write_private_text(Path(delta_out), json.dumps(report, indent=2, sort_keys=True, default=str) + "\n")
    return report


def adopt_replica(
    *,
    cfg: ReplicationConfig,
    state_dir: Path,
    data_dir: Path,
    storage_id: str,
    code_schema_version: int | None = None,
) -> dict:
    """Archive the local workspace (``pre-cutover``) and replace it with the replica; refuses while any writer is live.

    The replica is restored into a staging dir first and gated on its schema (``replica_schema_newer``) and tenant
    before the local workspace is touched. ``code_schema_version`` defaults to ``finance_cli.db.SCHEMA_VERSION``.
    """
    ds = _ds()
    if code_schema_version is None:
        from finance_cli import db as _db

        code_schema_version = _db.SCHEMA_VERSION
    state_dir.mkdir(parents=True, exist_ok=True)
    with instance_lock.held(state_dir) as acquired:
        if not acquired:
            raise ReplicationRefusal(
                "supervisor_running", "a local supervisor holds local.lock; run `cashnerd stop` first"
            )
        try:
            store, credentials = _open_store(cfg, storage_id)
            manifest, _etag = ds.read_replica_manifest(store, storage_id)
        except Exception as exc:
            raise ReplicationRefusal("replica_unreachable", f"replica unreachable: {exc}") from exc
        if manifest is None:
            raise ReplicationRefusal("no_replica", f"no replica for tenant {storage_id}")
        if str(manifest.get("storage_id") or "") != storage_id:
            raise ReplicationRefusal(
                "replica_tenant_mismatch",
                f"replica manifest belongs to tenant {manifest.get('storage_id')!r}, expected {storage_id!r}",
            )
        prior = load_state(state_dir)
        writer, _writer_etag = ds.read_writer(store, storage_id)
        if release_dead_local_writer(ds, store, storage_id, state_dir=state_dir):
            writer = None  # a crashed local supervisor's lease is freed rather than orphaned
        if writer_is_live(writer) and not (prior is not None and writer.get("holder_id") == prior.holder_id):
            remaining = int((_parse_ts(writer.get("lease_expires_at")) - _utc_now()).total_seconds())
            raise ReplicationRefusal(
                "live_elsewhere",
                f"live elsewhere ({writer.get('kind')}, expires in {remaining} s)",
            )
        with replication_lock(state_dir):
            staging, restored = _stage_replica(
                ds=ds,
                store=store,
                sid=storage_id,
                data_dir=data_dir,
                generation=int(manifest.get("generation") or 0),
                code_schema_version=code_schema_version,
            )
            try:
                archive = archive_workspace(data_dir, label="pre-cutover")
                _install_staged(staging, data_dir, manifest)
            finally:
                shutil.rmtree(staging, ignore_errors=True)
            save_state(
                ReplicationState(
                    storage_id=storage_id,
                    store_id=_store_id(store),
                    data_dir=str(Path(data_dir).resolve()),
                    generation=int(manifest.get("generation") or 0),
                    last_synced_revision=restored,
                    last_synced_at=_iso(_utc_now()),
                    credentials=credentials,
                ),
                state_dir,
            )
    return {
        "status": "adopted",
        "storage_id": storage_id,
        "archive": str(archive),
        "restored_revision": restored,
        "generation": int(manifest.get("generation") or 0),
    }
