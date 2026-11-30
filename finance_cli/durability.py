"""Tier-2 commit barrier and writer-lease gate for the local program and hosted runtime.

Two placements, one contract (``PRIVRUNTIME-DURABILITY-BARRIER``):

* ``runtime`` — hosted container (``CASHNERD_RUNTIME_FLUSH_URL`` set): after a commit the
  loopback ``POST /internal/flush`` runs ``flush --verify-restore`` and its JSON is returned.
* ``local`` — the local program with ``config.json["replication"]["enabled"]``: the same
  flush runs in-process under the replication lock, fenced by the state-file generation.
* ``None`` — everything else (default). Every entry point is a no-op and callers add
  nothing to their output.

Writes are fenced twice: ``db.connect()`` opens a replicated ledger ``query_only`` while this
machine does not hold the writer lease (``local_writes_locked``), and from the lease's local
deadline the supervisor holds the ledger's SQLite write lock, so connections opened earlier
cannot commit either (``supervisor._ReplicationWorker``). Callers classify the resulting
readonly or locked error with ``refusal_for_error``.

``replication`` and the desk-sync owner module are imported lazily so installs without
replication never load them.
"""

from __future__ import annotations

import contextlib
import json
import os
import sys
import threading
import urllib.error
import urllib.request
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

RUNTIME_FLUSH_URL_ENV = "CASHNERD_RUNTIME_FLUSH_URL"
LOCAL_READONLY_ENV = "CASHNERD_LOCAL_READONLY"
LOCAL_STATE_DIR_ENV = "CASHNERD_LOCAL_STATE_DIR"
RUNTIME_FLUSH_TIMEOUT_SECONDS = 5

_CONFIG_FILE = "config.json"
_REPLICATION_STATE_FILE = "replication.json"
# (state dir, workspace) -> ((config.json, replication.json) signatures, _local_replication result). The ledger
# connection consults the lease on every statement (``db._lease_checked_connection_class``): a hit costs two stats.
_REPLICATION_CONTEXT: dict[tuple[str, str | None], tuple[tuple, Any]] = {}
_START_HINT = "run `cashnerd start` to take the writer lease, then retry"
_NOT_DURABLE = "computed_but_not_durable"


class WriterLeaseError(RuntimeError):
    """Raised when a committing command would write without holding the writer lease."""

    def __init__(self, code: str, message: str, *, next_steps: list[str] | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.next_steps = next_steps or ["cashnerd start", "cashnerd status"]

    def __str__(self) -> str:
        return f"[{self.code}] {self.message}"


def _state_dir_path(state_dir: Path | str | None) -> Path:
    # Deliberately not ``env.get_state_dir()``: that creates the directory, and the
    # default (replication-off) path must not touch the filesystem.
    if state_dir is not None:
        return Path(state_dir).expanduser()
    return Path(os.getenv(LOCAL_STATE_DIR_ENV) or (Path.home() / ".cashnerd" / "local")).expanduser()


def _file_signature(path: Path) -> tuple | None:
    try:
        status = os.stat(path)
    except OSError:
        return None
    return (status.st_ino, status.st_mtime_ns, status.st_size)


def _local_replication(
    state_dir: Path | str | None, workspace: Path | None = None
) -> tuple[Any, Any, Path, Any] | None:
    """Return ``(replication module, config, state_dir, state)`` when local mode applies.

    Local mode applies when replication is enabled and, if ``workspace`` (a directory
    holding a ``finance.db``) is given, it is the replicated data dir recorded in
    ``replication.json``. No state file, no recorded dir, or another dir means the ledger
    is outside replication: ``None`` (no refusal, no barrier). Reused while ``config.json`` and
    ``replication.json`` are unchanged (same inode, mtime and size; both are replaced atomically).
    """

    resolved = _state_dir_path(state_dir)
    key = (str(resolved), None if workspace is None else str(workspace))
    signature = (_file_signature(resolved / _CONFIG_FILE), _file_signature(resolved / _REPLICATION_STATE_FILE))
    cached = _REPLICATION_CONTEXT.get(key)
    if cached is not None and cached[0] == signature:
        return cached[1]
    result = _read_local_replication(resolved, workspace)
    _REPLICATION_CONTEXT[key] = (signature, result)
    return result


def _read_local_replication(resolved: Path, workspace: Path | None) -> tuple[Any, Any, Path, Any] | None:
    try:
        config_text = (resolved / _CONFIG_FILE).read_text(encoding="utf-8")
    except OSError:
        return None
    # Cheap text gate so a default install (no replication section) never parses JSON or loads
    # the replication module; ``load_config`` below is then the single parse of config.json.
    if '"replication"' not in config_text:
        return None
    from .local_runtime import replication

    try:
        cfg = replication.load_config(resolved)
    except (ValueError, AttributeError):
        return None
    if not cfg.enabled:
        return None
    state = replication.load_state(resolved)
    if workspace is not None:
        recorded = getattr(state, "data_dir", None) if state is not None else None
        if not recorded or Path(recorded).resolve() != Path(workspace).resolve():
            return None
    return replication, cfg, resolved, state


def _desk_sync() -> Any:
    from .config import PROJECT_ROOT

    root = str(PROJECT_ROOT)
    if root not in sys.path:
        sys.path.insert(0, root)
    from infra.user_runtime import cashnerd_desk_sync

    return cashnerd_desk_sync


def barrier_mode(*, state_dir: Path | str | None = None, db_path: Path | str | None = None) -> str | None:
    """``"runtime"``, ``"local"`` or ``None`` (no barrier; default).

    ``db_path`` scopes local mode to the replicated workspace (see ``_local_replication``);
    omitted, only the config's ``enabled`` flag is consulted.
    """

    if str(os.getenv(RUNTIME_FLUSH_URL_ENV) or "").strip():
        return "runtime"
    workspace = Path(db_path).resolve().parent if db_path is not None else None
    if _local_replication(state_dir, workspace) is not None:
        return "local"
    return None


def _parse_utc(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)


def _foreign_writer(replication: Any, cfg: Any, state: Any, state_dir: Path) -> dict[str, Any] | None:
    """The unexpired writer on the replica when it is not this machine's holder, else ``None``.

    Any failure to look (unreachable store, credentials, missing storage id) yields ``None``:
    the caller then reports ``lease_not_held``.
    """

    try:
        ds = _desk_sync()
        storage_id = (state.storage_id if state is not None else None) or cfg.storage_id
        if not storage_id:
            return None
        credentials = state.credentials if state is not None else None
        if cfg.local_replica_dir is None and (credentials is None or replication.credentials_expiring(credentials)):
            credentials = replication.mint_credentials(cfg, storage_id)
        store = replication.build_replica_store(cfg, credentials=credentials)
        writer, _etag = ds.read_writer(store, storage_id)
    except Exception:
        return None
    if not replication.writer_is_live(writer):
        return None
    now = datetime.now(timezone.utc)
    expires = _parse_utc(writer.get("lease_expires_at"))
    if expires is None:
        return None
    own_holder = state.holder_id if state is not None else None
    if own_holder and writer.get("holder_id") == own_holder:
        return None
    return {**writer, "expires_in_seconds": int((expires - now).total_seconds())}


def _offline_readonly() -> bool:
    return os.getenv(LOCAL_READONLY_ENV) == "1"


def local_writes_locked(db_path: Path | str, state_dir: Path | str | None = None) -> bool:
    """True when writes to ``db_path`` are refused: offline read-only start, or replicated ledger without the lease.

    Owned by the ledger connection (``db.connect()``): a locked ledger opens ``query_only``, so reads work and any
    write fails with a readonly error whatever command or tool issues it, and a connection opened while the lease was
    live cannot end a transaction once it is locked (``db._lease_checked_connection_class``).
    Never raises (it runs on every open and statement): an unreadable state is treated as not locked.
    """

    return workspace_writes_locked(Path(db_path).resolve().parent, state_dir)


def workspace_writes_locked(workspace: Path, state_dir: Path | str | None = None) -> bool:
    """``local_writes_locked`` for the ledger in ``workspace`` (an already resolved directory)."""

    if _offline_readonly():
        return True
    if str(os.getenv(RUNTIME_FLUSH_URL_ENV) or "").strip():
        return False
    try:
        ctx = _local_replication(state_dir, workspace)
        if ctx is None:
            return False
        replication, _cfg, resolved, state = ctx
        return not replication.lease_held_locally(state, resolved)
    except Exception:  # noqa: BLE001
        return False


def writer_refusal(db_path: Path | str, state_dir: Path | str | None = None) -> WriterLeaseError:
    """The error for a write refused on a locked ledger.

    ``read_only`` (offline read-only start), ``replica_unreachable`` (the supervisor runs but its lease lapsed while the
    replica was unreachable; read from ``replication.json`` without probing the replica), ``live_elsewhere`` (another
    holder's lease is live on the replica), ``lease_lost`` (the supervisor stopped after another writer took the lease)
    or ``lease_not_held``.
    """

    if _offline_readonly():
        return WriterLeaseError(
            "read_only",
            f"this local program was started offline read-only ({LOCAL_READONLY_ENV}=1); nothing was "
            "changed. Restart with network access and `cashnerd start` to write.",
        )
    ctx = _local_replication(state_dir, Path(db_path).resolve().parent)
    state = ctx[3] if ctx is not None else None
    if ctx is not None and ctx[0].lease_outage(state, ctx[2]) is not None:
        # Shown as is by the web and the CLI: plain words, no failure detail (`cashnerd status` carries that).
        return WriterLeaseError(
            "replica_unreachable",
            "Read-only while the backup connection is down: this machine cannot reach the replica, so it does not "
            "hold the writer lease. Nothing was changed. Reads keep working, and writes resume by themselves once "
            "the replica answers.",
            next_steps=["cashnerd status"],
        )
    foreign = _foreign_writer(ctx[0], ctx[1], ctx[3], ctx[2]) if ctx is not None else None
    if foreign is not None:
        return WriterLeaseError(
            "live_elsewhere",
            (
                f"the ledger is live elsewhere ({foreign.get('kind')} writer "
                f"{foreign.get('holder_id')}, lease expires in {foreign['expires_in_seconds']}s); "
                "this machine will not write. Wait for it to hand off, then " + _START_HINT
            ),
        )
    recorded = getattr(state, "last_refusal", None) if state is not None else None
    if isinstance(recorded, dict) and recorded.get("code") == "lease_lost":
        return WriterLeaseError("lease_lost", f"{recorded.get('message')}; nothing was changed.")
    return WriterLeaseError(
        "lease_not_held",
        "replication is enabled but this machine does not hold the writer lease (no local supervisor "
        "is running with it); nothing was changed. " + _START_HINT,
    )


@contextlib.contextmanager
def stand_in_for_stopped_program(db_path: Path | str, *, replaces_ledger: bool) -> Iterator[None]:
    """Run ``db restore`` (``replaces_ledger``: with ``--yes``) in place of the stopped local program serving the ledger.

    A restore swaps the ledger file. A running program's web, gateway and Litestream keep the old file open, so their
    later writes would land in a file nobody reads and the replica would not follow the swap: a replacement needs the
    program stopped and is refused (``supervisor_running``) while it runs; a preview, which replaces nothing, then runs
    beside it under its lease. While the program is stopped this process takes its place for the run, preview or not
    (both write: the preview stamps the bundle's verification in ``backup_log``): it holds the program's
    ``local.lock`` with its own pid (a ``cashnerd start`` meanwhile finds the program running) and, with replication
    on, claims the writer lease as a start does (restoring a newer replica first; no Litestream), so the ledger opens
    writable here and the CLI's commit barrier publishes the result. On the way out it releases the lease after a
    durable final flush, as ``cashnerd stop`` does, so the next start and every other placement (``adopt-replica``)
    see the restored ledger.

    A ledger the local program does not serve (``env.serving_program_state_dir``: a drill's scratch dir, the hosted
    runtime) gets nothing from this. Refusals (``WriterLeaseError``, before the ledger is touched):
    ``supervisor_running``, and a start's replication refusals (``live_elsewhere``, ``replica_unreachable``, ...).
    """
    from .local_runtime import env, instance_lock

    workspace = Path(db_path).resolve().parent
    state_dir = env.serving_program_state_dir(workspace)
    if state_dir is None:
        yield
        return
    fd = instance_lock.acquire(state_dir, os.getpid())
    if fd is None:
        if not replaces_ledger:
            yield
            return
        raise WriterLeaseError(
            "supervisor_running",
            "the local program (cashnerd) is running on this ledger, and a restore replaces the ledger file under "
            "it; nothing was changed. Run `cashnerd stop`, restore, then `cashnerd start`.",
            next_steps=["cashnerd stop", "cashnerd status"],
        )
    try:
        session = _claim_in_place_of_program(state_dir, workspace)
        stop_renewing = threading.Event()
        renewer = None
        if session is not None:
            renewer = threading.Thread(
                target=_renew_in_place_of_program, args=(session, stop_renewing), name="restore-lease", daemon=True
            )
            renewer.start()
        try:
            yield
        finally:
            if renewer is not None:
                stop_renewing.set()
                renewer.join()
            if session is not None:
                _release_in_place_of_program(session)
    finally:
        instance_lock.release(fd)


def _renew_in_place_of_program(session: Any, stop: threading.Event) -> None:
    """Keep the stand-in's lease for as long as the restore works: the session's own renewal every
    ``heartbeat_seconds``, as the supervisor's heartbeat does. A failed renewal is retried at the next period; once the
    lease is lost or lapses, ``ledger_replacement_refusal`` stops the replacement and every commit is refused."""
    while not stop.wait(session.cfg.heartbeat_seconds):
        try:
            session.heartbeat()
        except Exception:  # noqa: BLE001 - lease_lost: nothing left to renew; the fences refuse from here
            return


def ledger_replacement_refusal(db_path: Path | str) -> WriterLeaseError | None:
    """The refusal for replacing the ledger file at ``db_path`` now, else None.

    The swap (``os.replace``) is a write ``db.connect()`` never sees, so the restore asks right before it: a replicated
    ledger whose writer lease this machine no longer holds (it lapsed or was lost while the restore worked) is not
    replaced, and the operator is told so, rather than a replaced ledger whose publish is refused.
    """
    if not local_writes_locked(db_path):
        return None
    lapsed = writer_refusal(db_path)
    return WriterLeaseError(
        lapsed.code,
        "the ledger was not replaced: this machine lost the writer lease while the restore worked "
        f"({lapsed.code}). Check `cashnerd status` for the replica, then run the restore again.",
        next_steps=["cashnerd status"],
    )


def replaces_ledger(tool_name: str) -> bool:
    """Whether registry tool ``tool_name`` replaces the whole ledger file (``replaces_ledger`` in its registry entry):
    each surface runs such a call inside ``stand_in_for_stopped_program``."""
    meta = _registry_meta(str(tool_name or ""))
    return bool(meta is not None and meta.replaces_ledger)


def _claim_in_place_of_program(state_dir: Path, workspace: Path) -> Any:
    """The writer lease claimed for this process when replication covers ``workspace``, else None."""
    ctx = _local_replication(state_dir, workspace)
    if ctx is None:
        return None
    replication, cfg, resolved, state = ctx
    from .db import SCHEMA_VERSION, probe_ledger

    ledger = workspace / "finance.db"
    tenant = probe_ledger(ledger).tenant_id if ledger.is_file() else (state.storage_id if state else None)
    try:
        return replication.ReplicationSession.start(
            cfg=cfg,
            state_dir=resolved,
            data_dir=workspace,
            tenant_id=str(tenant),
            supervisor_pid=os.getpid(),
            code_schema_version=SCHEMA_VERSION,
            litestream=False,
        )
    except replication.ReplicationRefusal as refusal:
        raise WriterLeaseError(refusal.code, refusal.message, next_steps=["cashnerd status"]) from refusal


def _release_in_place_of_program(session: Any) -> None:
    """Final durable flush, then release. A failure is told, not raised: the ledger already holds the restore and the
    result is printed; the lease then stays recorded for this (exiting) process, which the next start releases."""
    try:
        session.release(flush=True)
    except Exception as exc:  # noqa: BLE001 - reported on stderr after the command's own result
        print(
            f"Writer lease not released after the final flush ({type(exc).__name__}: {exc}). The ledger holds the "
            "restore; the next `cashnerd start` takes the lease back and its next flush (`cashnerd stop` at the "
            "latest) publishes it to the replica.",
            file=sys.stderr,
        )


def _is_readonly_error(error_class: Any, message: Any) -> bool:
    """A write the lease fence stopped: ``readonly database`` (a connection opened ``query_only``) or ``database is
    locked`` (a connection opened earlier, blocked by the supervisor's write lock). Callers count it only on a
    lease-locked ledger."""
    text = str(message).lower()
    return str(error_class) == "OperationalError" and ("readonly database" in text or "database is locked" in text)


def refusal_for_error(
    exc: BaseException, db_path: Path | str, state_dir: Path | str | None = None
) -> WriterLeaseError | None:
    """Classify a failed write: a readonly error on a lease-locked ledger becomes a writer-lease error.

    A ``WriterLeaseError`` already is that classification and is returned unchanged.
    """

    cursor: BaseException | None = exc
    for _ in range(8):
        if cursor is None:
            return None
        if isinstance(cursor, WriterLeaseError):
            return cursor
        if _is_readonly_error(type(cursor).__name__, cursor):
            break
        cursor = cursor.__cause__ or cursor.__context__
    else:
        return None
    if not local_writes_locked(db_path, state_dir):
        return None
    return writer_refusal(db_path, state_dir)


def refusal_for_payload(
    payload: Any, db_path: Path | str, state_dir: Path | str | None = None
) -> WriterLeaseError | None:
    """Like ``refusal_for_error`` for a tool's structured error envelope (``status``/``error_class``/``message``)."""

    if not isinstance(payload, dict) or payload.get("status") != "error":
        return None
    if not _is_readonly_error(payload.get("error_class"), payload.get("message") or payload.get("error")):
        return None
    if not local_writes_locked(db_path, state_dir):
        return None
    return writer_refusal(db_path, state_dir)


def _not_durable(reason: str, **extra: Any) -> dict[str, Any]:
    return {"durable": False, "status": _NOT_DURABLE, "reason": reason, **extra}


def _runtime_barrier() -> dict[str, Any]:
    url = str(os.getenv(RUNTIME_FLUSH_URL_ENV) or "").strip()
    request = urllib.request.Request(
        url,
        data=b"{}",
        method="POST",
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=RUNTIME_FLUSH_TIMEOUT_SECONDS) as response:
            body = response.read()
    except urllib.error.HTTPError as exc:
        try:
            payload = json.loads(exc.read() or b"null")
        except (OSError, ValueError):
            payload = None
        if isinstance(payload, dict) and payload.get("durable") is False:
            payload.setdefault("status", _NOT_DURABLE)
            return payload
        return _not_durable("flush_unreachable", http_status=exc.code)
    except (OSError, urllib.error.URLError, ValueError):
        return _not_durable("flush_unreachable")
    try:
        payload = json.loads(body)
    except ValueError:
        return _not_durable("flush_unreachable", detail="non-json response")
    if not isinstance(payload, dict):
        return _not_durable("flush_unreachable", detail="unexpected response")
    payload["durable"] = payload.get("durable") is True
    if not payload["durable"]:
        payload.setdefault("status", _NOT_DURABLE)
    return payload


def _local_barrier(data_dir: Path, state_dir: Path | str | None) -> dict[str, Any]:
    ctx = _local_replication(state_dir, data_dir)
    if ctx is None:
        return _not_durable("replication_disabled")
    replication, cfg, resolved, state = ctx
    if not replication.lease_held_locally(state, resolved):
        refusal = writer_refusal(data_dir / "finance.db", resolved)
        return _not_durable(refusal.code, message=refusal.message)
    ds = _desk_sync()
    with replication.replication_lock(resolved):
        # Re-read under the lock: another process may have flushed, or the lease lapsed, since the check.
        state = replication.load_state(resolved)
        if not replication.lease_held_locally(state, resolved):
            return _not_durable(
                "lease_not_held",
                message="the writer lease was lost before the flush; nothing was made durable. " + _START_HINT,
            )
        try:
            store = replication.build_replica_store(cfg, credentials=state.credentials)
            result = ds.flush_verify_restore(
                user_dir=Path(data_dir),
                storage_id=state.storage_id,
                generation=state.generation,
                replica_store=store,
            )
        except ds.StaleGenerationFenceError:
            return _not_durable("generation_fenced")
        if not isinstance(result, dict) or result.get("durable") is not True:
            failure = dict(result) if isinstance(result, dict) else {}
            failure["durable"] = False
            failure.setdefault("status", _NOT_DURABLE)
            return failure
        revision = int(result.get("revision") or 0)
        state.last_synced_revision = revision
        state.last_synced_at = datetime.now(timezone.utc).isoformat()
        replication.save_state(state, resolved)
    return {"durable": True, "revision": revision, "generation": int(result.get("generation") or state.generation)}


def commit_barrier(*, data_dir: Path | str, state_dir: Path | str | None = None) -> dict[str, Any] | None:
    """Make a just-committed write durable; ``None`` when no barrier is configured.

    Never raises: an unreachable or failing replica yields ``durable: False`` with
    ``status == "computed_but_not_durable"`` so callers cannot report a silent success.
    """

    workspace = Path(data_dir)
    mode = barrier_mode(state_dir=state_dir, db_path=workspace / "finance.db")
    if mode is None:
        return None
    try:
        if mode == "runtime":
            return _runtime_barrier()
        return _local_barrier(workspace, state_dir)
    except Exception as exc:  # noqa: BLE001 - the barrier must report, never crash the caller
        return _not_durable("flush_failed", error=f"{type(exc).__name__}: {exc}")


def not_durable_note(outcome: dict[str, Any]) -> str:
    """The sentence a person sees when a write committed but the barrier could not confirm the backup copy."""
    if outcome.get("message"):  # a lease refusal already says what happened and what to do
        return f"Saved, but not backed up: {outcome['message']}"
    reason = outcome.get("reason") or outcome.get("error") or outcome.get("status") or _NOT_DURABLE
    return (
        f"Saved. The backup copy had not confirmed it when this finished ({reason}); it is sent with the next sync, "
        "nothing needs to be redone."
    )


def annotate_result(result: Any, outcome: dict[str, Any] | None) -> Any:
    """Fold a barrier ``outcome`` into a handler result dict (``None`` outcome: unchanged); a write that is not
    durable also gets ``not_durable_note`` in ``data.durability.note`` and at the end of its ``cli_report``."""

    if outcome is None or not isinstance(result, dict):
        return result
    data = result.get("data")
    if not isinstance(data, dict):
        data = {}
        result["data"] = data
    summary = result.get("summary")
    if not isinstance(summary, dict):
        summary = {}
        result["summary"] = summary
    durable = outcome.get("durable") is True
    data["durable"] = durable
    if durable:
        summary["durable"] = True
    else:
        note = not_durable_note(outcome)
        data["durability"] = {**outcome, "note": note}
        summary["durability"] = outcome.get("status") or _NOT_DURABLE
        report = result.get("cli_report")
        if report:  # without one the CLI prints the envelope, which carries the note
            result["cli_report"] = f"{report}\n{note}"
    return result


def sidecar_fingerprint(data_dir: Path | str) -> tuple:
    """Fingerprint of the replicated sidecar files (everything but ``finance.db``); owned by replication."""

    from .local_runtime import replication

    return replication.sidecar_fingerprint(Path(data_dir))


def watch_sidecars(data_dir: Path | str, state_dir: Path | str | None = None) -> tuple | None:
    """Sidecar fingerprint taken before a handler runs; ``None`` when no barrier applies (no scan, no cost)."""

    workspace = Path(data_dir)
    if barrier_mode(state_dir=state_dir, db_path=workspace / "finance.db") is None:
        return None
    try:
        return sidecar_fingerprint(workspace)
    except Exception:  # noqa: BLE001 - a missing replication stack must not break the handler
        return None


def sidecars_changed(before: tuple | None, data_dir: Path | str) -> bool:
    """True when the replicated sidecars differ from the ``watch_sidecars`` snapshot ``before``."""

    if before is None:
        return False
    try:
        return sidecar_fingerprint(data_dir) != before
    except Exception:  # noqa: BLE001 - cannot prove nothing changed: let the barrier run
        return True


def _registry_meta(tool_name: str) -> Any:
    from . import tool_registry

    meta = tool_registry.get(tool_name)
    if meta is None:
        import finance_cli.mcp_server  # noqa: F401  (registers the tools)

        meta = tool_registry.get(tool_name)
    return meta


def is_mutating_tool(name: str) -> bool:
    """Whether registry tool ``name`` can write: ``db_write``/``server_proxied`` and not read-only, or approval-gated."""

    meta = _registry_meta(str(name or ""))
    if meta is None:
        return False
    if meta.read_only:
        return False
    return meta.sync_behavior in {"db_write", "server_proxied"} or bool(meta.approval_required)


def tool_call_is_preview(name: str, arguments: Any) -> bool:
    """Whether a call to registry tool ``name`` with ``arguments`` is the tool's non-committing preview."""

    from . import tool_registry

    meta = _registry_meta(str(name or ""))
    if meta is None or meta.preview_arg is None:
        return False
    arg_name, preview_val = meta.preview_arg
    raw = arguments.get(arg_name) if isinstance(arguments, dict) else None
    if raw is None:
        effective = tool_registry.get_preview_arg_default(name, arg_name)
    elif isinstance(raw, str):
        effective = raw.lower() in ("true", "1", "yes")
    else:
        effective = bool(raw)
    return effective is preview_val


def tool_for_command(command_name: str) -> str | None:
    """The registry tool that fronts CLI command ``command_name`` (``cat.normalize`` -> ``cat_normalize``).

    A tool declaring ``cli_command == command_name`` wins; otherwise tries the full dotted path, then
    without its leading group (``txn.transfers.review`` -> ``transfers_review``); ``None`` when no
    registered tool matches.
    """

    from . import tool_registry

    parts = [segment for segment in str(command_name or "").replace("-", "_").split(".") if segment]
    declared = tool_registry.tool_for_cli_command(".".join(parts))
    if declared is None:
        import finance_cli.mcp_server  # noqa: F401  (registers the tools)

        declared = tool_registry.tool_for_cli_command(".".join(parts))
    if declared is not None:
        return declared
    for start in range(min(2, len(parts))):
        candidate = "_".join(parts[start:])
        if candidate and _registry_meta(candidate) is not None:
            return candidate
    return None


def command_is_mutating(command_path: str) -> bool:
    """Registry classification of a CLI command.

    A command with no registry tool is mutating unless ``tool_registry.CLI_READ_ONLY_COMMANDS`` lists it.
    """

    from . import tool_registry

    tool = tool_for_command(command_path)
    if tool is not None:
        return is_mutating_tool(tool)
    return not tool_registry.cli_command_is_read_only(command_path)


__all__ = [
    "WriterLeaseError",
    "annotate_result",
    "barrier_mode",
    "command_is_mutating",
    "commit_barrier",
    "is_mutating_tool",
    "local_writes_locked",
    "refusal_for_error",
    "ledger_replacement_refusal",
    "refusal_for_payload",
    "replaces_ledger",
    "sidecar_fingerprint",
    "sidecars_changed",
    "stand_in_for_stopped_program",
    "tool_call_is_preview",
    "tool_for_command",
    "watch_sidecars",
    "writer_refusal",
]
