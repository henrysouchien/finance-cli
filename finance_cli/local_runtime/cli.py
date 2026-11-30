"""``cashnerd`` command: start|stop|handoff|status|open|logs|mcp|backup-keys|replication|uninstall (plus internal ``supervise``)."""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import re
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from finance_cli.config import PROJECT_ROOT
from finance_cli.local_runtime import env as runtime_env
from finance_cli.local_runtime.env import (
    PreflightError,
    PreflightResult,
    format_x1_header,
    get_launchd_plist_path,
    get_state_dir,
    launchd_label,
    load_or_init_config,
    load_or_mint_secrets,
    read_json,
    remove_omp_mcp_stanza,
    resolve_target_for,
    run_preflight,
    write_last_error,
    write_omp_mcp_stanza,
)
from finance_cli.local_runtime import instance_lock
from finance_cli.local_runtime.launchd import agent_status, bootout_agent, bootstrap_agent, write_plist
from finance_cli.local_runtime.login_codes import mint_login_code
from finance_cli.local_runtime.supervisor import (
    child_listens,
    clear_leftovers,
    ensure_migrated_with_backup,
    gateway_health_url,
    http_ok,
    latest_backup,
    pid_alive,
    read_supervisor_state,
    run_supervisor,
    update_supervisor_state,
    web_health_url,
)

_TOKEN_RE = re.compile(r"(token=)[0-9A-Za-z_\-]{16,}")
_START_HEALTH_TIMEOUT = 60.0
_STOP_TIMEOUT = 10.0
_STOP_TIMEOUT_REPLICATION = 60.0  # the supervisor's final flush + lease release must finish before any SIGKILL
def _replication_refusal_codes() -> frozenset[str]:
    return _replication_module().ReplicationRefusal.CODES


def _err(message: str) -> None:
    print(message, file=sys.stderr)


def _ports(state_dir: Path) -> tuple[int, int]:
    config = load_or_init_config(state_dir)
    return int(config["web_port"]), int(config["gateway_port"])


def _process_command(pid: int) -> str:
    try:
        return subprocess.run(
            ["ps", "-o", "command=", "-p", str(pid)], capture_output=True, text=True, check=False
        ).stdout.strip()
    except OSError:
        return ""


_GUARD_PARENT_RE = re.compile(r"finance_cli\.local_runtime\.parent_guard --parent-pid (\d+)(?:\s|$)")
_CHILD_PIDS = ("web", "gateway", "litestream")


@dataclasses.dataclass(frozen=True)
class _InstanceProcesses:
    supervisor: int | None  # this state dir's running supervisor (the holder of its local.lock)
    children: dict[str, int]  # recorded child pids bound to this program
    unbound: list[str]  # recorded pids that are alive but are not this program's: never signalled


def _instance_processes(state_dir: Path, state: dict[str, Any]) -> _InstanceProcesses:
    """Which of the pids recorded in ``supervisor.json`` are this program's processes now.

    The supervisor is the holder of this state dir's ``local.lock`` (``instance_lock``), never a pid read from a file.
    A child (recorded as its ``parent_guard`` wrapper's pid, which is also the id of the process group the child runs
    in) is this program's when its command names the running supervisor as its parent; with no supervisor running,
    the orphans of the recorded one when that pid is gone. A recorded supervisor pid that is alive without the lock is
    another process, so the record is stale and none of its children is ours either.
    """
    supervisor = instance_lock.supervisor_pid(state_dir)
    parent = supervisor
    if parent is None:
        recorded = state.get("pid")
        parent = int(recorded) if recorded is not None and not pid_alive(recorded) else None
    children: dict[str, int] = {}
    unbound: list[str] = []
    for name in _CHILD_PIDS:
        pid = state.get(f"{name}_pid")
        if pid is None or not pid_alive(pid):
            continue
        guard = _GUARD_PARENT_RE.search(_process_command(int(pid)))
        if parent is not None and guard is not None and int(guard.group(1)) == parent:
            children[name] = int(pid)
        else:
            unbound.append(f"{name} pid {pid}")
    return _InstanceProcesses(supervisor, children, unbound)


def _wait_gone(pids: list[int], timeout: float) -> list[int]:
    deadline = time.monotonic() + timeout
    remaining = [pid for pid in pids if pid_alive(pid)]
    while remaining and time.monotonic() < deadline:
        time.sleep(0.1)
        remaining = [pid for pid in remaining if pid_alive(pid)]
    return remaining


def _signal(pid: int, sig: int) -> None:
    try:
        os.kill(pid, sig)
    except (ProcessLookupError, PermissionError):
        pass


def _signal_group(pid: int, sig: int) -> None:
    """A child's guard ``pid`` and, when it leads its own process group (``supervisor.GuardedChild``), the child in it."""
    try:
        leads = os.getpgid(pid) == pid
    except OSError:
        leads = False
    _signal(-pid if leads else pid, sig)


def stop_supervisor(state_dir: Path, timeout: float = _STOP_TIMEOUT) -> bool:
    """Stop this program's supervisor and its children (``_instance_processes``; never ``pkill -f``), then what an ended
    run left behind with its guard gone (``clear_leftovers``). Returns True if anything was running."""
    state = read_supervisor_state(state_dir)
    found = _instance_processes(state_dir, state)
    if found.unbound:
        _err(
            f"Not signalling {', '.join(found.unbound)} recorded in {state_dir / 'supervisor.json'}: "
            "the number now belongs to another process"
        )
    live_children = list(found.children.values())
    running = found.supervisor is not None or bool(live_children)
    if found.supervisor is not None:
        _signal(found.supervisor, signal.SIGTERM)
        waiting = [found.supervisor, *live_children]
    else:
        for pid in live_children:
            _signal(pid, signal.SIGTERM)
        waiting = list(live_children)
    stragglers = _wait_gone(waiting, timeout) if waiting else []
    for pid in stragglers:
        if pid in live_children:
            _signal(pid, signal.SIGTERM)
    stragglers = _wait_gone(stragglers, 2.0)
    for pid in stragglers:
        if pid in live_children:
            _signal_group(pid, signal.SIGKILL)
        else:
            _signal(pid, signal.SIGKILL)
    _wait_gone(stragglers, 2.0)
    if instance_lock.supervisor_pid(state_dir) is None:
        for line in clear_leftovers(state_dir, state):
            print(line)
            running = True
    if state or running:
        update_supervisor_state(state_dir, status="stopped", web_pid=None, gateway_pid=None, litestream_pid=None)
    return running


def _start_refusal(state_dir: Path, since: str) -> dict[str, Any] | None:
    """``last-error.json`` when the supervisor of this start wrote it (a refusal or a tripped breaker), else None."""
    last_error = read_json(state_dir / "last-error.json") or {}
    return last_error if str(last_error.get("timestamp") or "") >= since else None


def _child_health(run: dict[str, Any], found: _InstanceProcesses) -> dict[str, tuple[bool, str | None]]:
    """Per web and gateway, ``(ok, detail)``: ok only when the supervisor's current child (``found.children``) is what
    listens on the port ``run`` records (``child_listens``) and its health URL answers; ``detail`` names a process
    answering on that port that is not it."""
    health: dict[str, tuple[bool, str | None]] = {}
    for name, url in (("web", web_health_url), ("gateway", gateway_health_url)):
        port = int(run[f"{name}_port"])
        listens, holder = child_listens(found.children.get(name), port)
        if listens:
            health[name] = (http_ok(url(port)), None)
        else:
            health[name] = (False, holder and f"port {port} is answered by {holder}, not this program's {name}")
    return health


def _wait_healthy(timeout: float, proc: subprocess.Popen | None, state_dir: Path, since: str) -> bool:
    """Wait until this program's supervisor serves: it holds its lock, has recorded this run (after its own check that
    nothing else listens on the ports) and its current web and gateway children answer (``_child_health``). False
    early once the supervisor exited or wrote an error for this start (``since``)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        holder = instance_lock.supervisor_pid(state_dir)
        record = read_supervisor_state(state_dir)
        if holder is not None and record.get("pid") == holder:
            if all(ok for ok, _ in _child_health(record, _instance_processes(state_dir, record)).values()):
                return True
        if proc is not None and proc.poll() is not None:
            return False
        if since and _start_refusal(state_dir, since) is not None:
            return False
        time.sleep(0.5)
    return False


def compute_status(
    state: dict[str, Any],
    supervisor_alive: bool,
    web_ok: bool,
    gateway_ok: bool,
    last_error: dict[str, Any] | None = None,
    *,
    writes_paused: str | None = None,
    down_detail: dict[str, str] | None = None,
) -> tuple[str, str | None]:
    """Return ``(status, reason)`` where status is healthy|degraded|stopped; a stop's reason is ``last-error.json``.
    ``writes_paused``: why writes are refused now (the writer lease); never ``healthy`` then, even when
    ``supervisor.json`` could not record it. ``down_detail``: per child that is down, what answers its port instead."""
    if not supervisor_alive:
        if last_error:
            return "stopped", f"{last_error.get('code') or 'error'}: {last_error.get('error')}"
        if state.get("pid") and state.get("status") not in (None, "stopped"):
            # It ended without its own stop (kill -9, OOM, crash): its children went with it (parent_guard).
            return "stopped", (
                f"supervisor not running (last seen pid {state['pid']}, status {state['status']}); "
                "run `cashnerd start`"
            )
        return "stopped", None
    if state.get("status") == "degraded":
        return "degraded", state.get("degraded_reason") or "supervisor reported degraded"
    if writes_paused:
        return "degraded", writes_paused
    if web_ok and gateway_ok:
        return "healthy", None
    detail = down_detail or {}
    down = [
        f"{name} ({detail[name]})" if detail.get(name) else name
        for name, ok in (("web", web_ok), ("gateway", gateway_ok))
        if not ok
    ]
    return "degraded", f"health check failing: {', '.join(down)}"


def _print_last_error(state_dir: Path) -> None:
    last_error = read_json(state_dir / "last-error.json")
    if last_error:
        _err(f"last-error.json: {json.dumps(last_error, sort_keys=True)}")


def _refresh_header(preflight: PreflightResult) -> str:
    target = resolve_target_for(preflight.db_path, preflight.env_source)
    return format_x1_header(target, preflight.tenant_id)


def _print_urls(web_port: int, gateway_port: int) -> None:
    print(f"Web UI: http://127.0.0.1:{web_port}/")
    print(f"Gateway: http://127.0.0.1:{gateway_port}/")


def _replication_module() -> Any:
    from finance_cli.local_runtime import replication

    return replication


def _store_label(cfg: Any) -> str:
    if cfg.local_replica_dir:
        return f"local:{Path(cfg.local_replica_dir).expanduser().resolve()}"
    return f"s3:{cfg.bucket}"


def _replication_status(state_dir: Path, tenant_id: str | None) -> dict[str, Any]:
    """Owner/generation/revision/lag for ``status``; never raises (owner ``unknown`` when the replica cannot be read)."""
    fields: dict[str, Any] = {
        "owner": "unknown",
        "generation": None,
        "revision": None,
        "lag_seconds": None,
        "store": None,
    }
    try:
        replication = _replication_module()
        cfg = replication.load_config(state_dir)
        fields["store"] = _store_label(cfg)
        if tenant_id is not None:
            storage_id = replication.effective_storage_id(cfg, str(tenant_id))
        else:
            state = replication.load_state(state_dir)
            if state is None:
                return fields
            storage_id = state.storage_id
        return replication.status_report(cfg=cfg, state_dir=state_dir, storage_id=storage_id)
    except Exception:
        return fields


def _replication_line(fields: dict[str, Any]) -> str:
    lag = fields.get("lag_seconds")
    return (
        f"replication: owner={fields.get('owner')} gen={fields.get('generation')} "
        f"rev={fields.get('revision')} lag={'n/a' if lag is None else lag}"
    )


def _report_replication_refusal(state_dir: Path) -> bool:
    """Print ``Error (<code>): <msg>`` when ``last-error.json`` holds a replication refusal; True if printed."""
    last_error = read_json(state_dir / "last-error.json") or {}
    code = last_error.get("code")
    if code not in _replication_refusal_codes():
        return False
    _err(f"Error ({code}): {last_error.get('error')}")
    return True


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------


def cmd_start(args: argparse.Namespace) -> int:
    state_dir = get_state_dir()
    try:
        preflight = run_preflight(state_dir)
    except PreflightError as exc:
        write_last_error(exc, state_dir)
        _err(f"Error ({exc.code}): {exc}")
        return 2

    replicating = runtime_env.replication_enabled(state_dir)
    offline_readonly = bool(args.offline_readonly)
    if offline_readonly and (args.install or (get_launchd_plist_path().exists() and not args.foreground)):
        _err(
            "Error (offline_readonly_unsupported): --offline-readonly cannot be combined with --install or an "
            "installed LaunchAgent (it would start writable); use `cashnerd start --foreground --offline-readonly`"
        )
        return 2

    migration_backup: str | None = None
    if not (replicating or offline_readonly):
        # With replication the supervisor restores from the replica first, then migrates; offline-readonly never writes.
        try:
            migration_backup = ensure_migrated_with_backup(preflight, state_dir)
        except Exception as exc:
            write_last_error(exc, state_dir, code="migration_failed", data_dir=str(preflight.data_dir))
            _err(f"Error (migration_failed): {type(exc).__name__}: {exc}")
            return 1
    if migration_backup:
        update_supervisor_state(
            state_dir,
            pre_migration_backup_path=migration_backup,
            last_backup_path=migration_backup,
            last_backup_at=datetime.now(timezone.utc).isoformat(),
        )
    header = _refresh_header(preflight)

    web_port, gateway_port = _ports(state_dir)
    load_or_mint_secrets(preflight.tenant_id, state_dir)

    plist_path: Path | None = None
    spawned: subprocess.Popen | None = None
    since = datetime.now(timezone.utc).isoformat()

    if args.install:
        stop_supervisor(state_dir)
        plist_path = write_plist(state_dir=state_dir, data_dir=preflight.data_dir, env_file=preflight.env_file)
        bootstrap_agent(plist_path)
    elif args.foreground:
        print(header)
        _print_urls(web_port, gateway_port)
        exit_code = run_supervisor(
            state_dir, pre_migration_backup_path=migration_backup, offline_readonly=offline_readonly
        )
        if replicating:
            _report_replication_refusal(state_dir)
        return exit_code
    else:
        running = instance_lock.supervisor_pid(state_dir)
        if running is not None:
            if offline_readonly:
                _err("Error (supervisor_running): a supervisor is already running; run `cashnerd stop` first")
                return 1
            print(f"Supervisor already running (pid={running})")
        elif get_launchd_plist_path().exists():
            # An installed LaunchAgent owns the supervisor; start it there instead of a detached Popen.
            bootstrap_agent(get_launchd_plist_path())
        else:
            command = [sys.executable, "-m", "finance_cli.local_runtime.cli", "supervise"]
            if migration_backup:
                command += ["--pre-migration-backup", migration_backup]
            if offline_readonly:
                command.append("--offline-readonly")
            logs_dir = state_dir / "logs"
            logs_dir.mkdir(parents=True, exist_ok=True)
            with open(logs_dir / "supervisor.log", "ab") as log_handle:
                spawned = subprocess.Popen(
                    command,
                    cwd=str(PROJECT_ROOT),
                    stdin=subprocess.DEVNULL,
                    stdout=log_handle,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )

    if not _wait_healthy(_START_HEALTH_TIMEOUT, spawned, state_dir, since):
        refusal = _start_refusal(state_dir, since)
        if refusal is not None:
            # The supervisor named why it did not start: that is the whole message. A replication refusal is a clean
            # outcome (exit 0, as the runbook states); any other refusal is a failed start (exit 1).
            code = refusal.get("code") or "error"
            _err(f"Error ({code}): {refusal.get('error')}")
            return 0 if code in _replication_refusal_codes() else 1
        _err(
            f"Error: web ({web_health_url(web_port)}) and gateway ({gateway_health_url(gateway_port)}) "
            f"did not become healthy; see `cashnerd logs` and {state_dir / 'last-error.json'}"
        )
        _print_last_error(state_dir)
        return 1

    if replicating:
        try:  # the replica restore may have replaced the ledger since the first preflight
            header = _refresh_header(run_preflight(state_dir))
        except PreflightError:
            pass
    print(header)
    if migration_backup:
        print(f"Pre-migration backup: {migration_backup}")
    else:
        latest = latest_backup(preflight.data_dir)
        suffix = f" (latest backup: {latest})" if latest else ""
        print(f"Pre-migration backup: none this start{suffix}")
    _print_urls(web_port, gateway_port)
    if args.install:
        print(f"LaunchAgent plist: {plist_path}")
    state = read_supervisor_state(state_dir)
    if state.get("status") == "degraded":
        print(f"Running degraded: {state.get('degraded_reason')}")
    return 0


def cmd_stop(args: argparse.Namespace) -> int:
    state_dir = get_state_dir()
    timeout = _STOP_TIMEOUT_REPLICATION if runtime_env.replication_enabled(state_dir) else _STOP_TIMEOUT
    if stop_supervisor(state_dir, timeout):
        print("Stopped local supervisor, web, and gateway.")
    else:
        print("Local supervisor is not running.")
    return 0


def cmd_handoff(args: argparse.Namespace) -> int:
    """Stop the supervisor (final flush + writer-lease release happen in its SIGTERM path) and verify the release."""
    state_dir = get_state_dir()
    if not runtime_env.replication_enabled(state_dir):
        _err("Error (replication_disabled): replication is not enabled; nothing to hand off")
        return 1
    replication = _replication_module()
    was_running = stop_supervisor(state_dir, _STOP_TIMEOUT_REPLICATION)
    state = replication.load_state(state_dir)
    if state is not None and state.holder_id:
        _err(
            f"Error (handoff_incomplete): writer lease {state.holder_id} (generation {state.generation}) is still "
            f"recorded after stop; the final flush/release did not complete (lease expires {state.lease_expires_at})"
        )
        _print_last_error(state_dir)
        return 1
    if was_running:
        print("Handoff complete: final flush done, writer lease released, supervisor stopped.")
    else:
        print("Local supervisor is not running; no writer lease is held.")
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    state_dir = get_state_dir()
    try:
        preflight = run_preflight(state_dir)
    except PreflightError as exc:
        _err(f"Error ({exc.code}): {exc}")
        _print_last_error(state_dir)
        return 1

    state = read_supervisor_state(state_dir)
    found = _instance_processes(state_dir, state)
    supervisor_alive = found.supervisor is not None
    run = state  # what this run of the supervisor recorded about itself
    if supervisor_alive and state.get("pid") != found.supervisor:
        # It holds the lock but has not written supervisor.json yet: what the file says is the previous run's.
        web_port, gateway_port = _ports(state_dir)
        run = {"status": "starting", "pid": found.supervisor, "web_port": web_port, "gateway_port": gateway_port}
    # Only this program's running supervisor names what to probe: the ports its record holds. Without one nothing is
    # probed: config defaults or a stale record may name another program's ports (another HOME or state dir).
    web_url = web_health_url(int(run["web_port"])) if supervisor_alive else None
    gateway_url = gateway_health_url(int(run["gateway_port"])) if supervisor_alive else None
    health = _child_health(run, found) if supervisor_alive else {}
    web_ok, web_detail = health.get("web", (False, None))
    gateway_ok, gateway_detail = health.get("gateway", (False, None))
    # A replicated ledger whose writes the lease refuses (``durability``, from replication.json) is not healthy, even
    # when supervisor.json is stale because its state dir could not be written. Offline read-only refuses by design.
    writes_paused = None
    if runtime_env.replication_enabled(state_dir) and not run.get("offline_readonly"):
        from finance_cli.durability import local_writes_locked, writer_refusal

        if local_writes_locked(preflight.db_path):
            writes_paused = f"writes paused: {writer_refusal(preflight.db_path).message}"
    status, reason = compute_status(
        run, supervisor_alive, web_ok, gateway_ok, read_json(state_dir / "last-error.json"),
        writes_paused=writes_paused,
        down_detail={name: detail for name, detail in (("web", web_detail), ("gateway", gateway_detail)) if detail},
    )
    # The LaunchAgent this instance installed, if any; its label can name another HOME's agent (launchd is per user).
    installed = get_launchd_plist_path().exists()
    agent = agent_status() if installed else {"loaded": False}

    backup_at_val = state.get("last_backup_at")
    backup_path_val = state.get("last_backup_path")
    if backup_at_val and backup_path_val:
        last_backup = f"{backup_at_val} ({backup_path_val})"
    elif backup_at_val or backup_path_val:
        last_backup = str(backup_at_val or backup_path_val)
    else:
        latest = latest_backup(preflight.data_dir)
        if latest:
            mtime_iso = datetime.fromtimestamp(latest.stat().st_mtime, tz=timezone.utc).isoformat()
            last_backup = f"{mtime_iso} ({latest})"
        else:
            last_backup = "none"
    if state.get("last_backup_error"):  # the scheduled backup's thread records its failure; the loop retries it
        last_backup = f"{last_backup}; the last scheduled backup failed: {state['last_backup_error']}"

    payload = {
        "header": preflight.header,
        "status": status,
        "reason": reason,
        "supervisor_pid": found.supervisor,
        "web": {"ok": web_ok, "pid": found.children.get("web"), "url": web_url},
        "gateway": {"ok": gateway_ok, "pid": found.children.get("gateway"), "url": gateway_url},
        "launchd_agent": {"installed": installed, "loaded": bool(agent.get("loaded")), "label": launchd_label()},
        "last_backup": last_backup,
        "txn_active": preflight.txn_active,
    }
    replication_fields: dict[str, Any] | None = None
    if runtime_env.replication_enabled(state_dir):
        replication_fields = _replication_status(state_dir, preflight.tenant_id)
        # The last claim that set rows of this machine aside in an archive (supervisor.json).
        replication_fields["workspace_archive"] = state.get("workspace_archive")
        payload["replication"] = replication_fields
    if args.json:
        print(json.dumps(payload, indent=2, sort_keys=True))
    else:
        print(preflight.header)
        print(f"status: {status}")
        if reason:
            print(f"reason: {reason}")
        print(f"supervisor_pid: {payload['supervisor_pid']}")
        for name, ok, url in (("web", web_ok, web_url), ("gateway", gateway_ok, gateway_url)):
            probe = f"pid={payload[name]['pid']}, url={url}" if url else "not running"
            print(f"{name}: {'ok' if ok else 'down'} ({probe})")
        agent_line = ("loaded" if agent.get("loaded") else "not-loaded") if installed else "not-installed"
        print(f"launchd_agent: {agent_line} ({launchd_label()})")
        print(f"last_backup: {last_backup}")
        print(f"txn_active: {preflight.txn_active}")
        if replication_fields is not None:
            print(_replication_line(replication_fields))
            archived = replication_fields["workspace_archive"]
            if archived:
                print(
                    f"workspace_archive: {_replication_module().workspace_archive_summary(archived)} "
                    "(recovering them: docs/runbooks/LOCAL_PROGRAM.md, 'Workspace archive')"
                )
    return 0 if status == "healthy" else 1


def cmd_open(args: argparse.Namespace) -> int:
    state_dir = get_state_dir()
    config = load_or_init_config(state_dir)
    web_port = int(config["web_port"])
    public_url = f"http://127.0.0.1:{web_port}/"
    # A single-use, short-lived code (`login_codes`): the link is logged by the web and kept in browser
    # history, so it must be worthless once used.
    login_url = f"http://127.0.0.1:{web_port}/api/auth/local-login?code={mint_login_code(state_dir)}"
    if args.no_browser or os.getenv("CASHNERD_NO_BROWSER") == "1":
        print(login_url)  # no browser to hand it to: the printed single-use link is the way in
        return 0
    if sys.platform == "darwin":
        subprocess.run(["open", login_url], check=False)
    else:
        import webbrowser

        webbrowser.open(login_url)
    print(public_url)
    return 0


def cmd_logs(args: argparse.Namespace) -> int:
    logs_dir = get_state_dir() / "logs"
    paths = sorted(logs_dir.glob("*.log")) if logs_dir.is_dir() else []
    if not paths:
        print(f"No logs in {logs_dir}")
        return 0
    lines = max(int(args.lines), 0)
    for path in paths:
        print(f"==> {path} <==")
        text = path.read_text(encoding="utf-8", errors="replace")
        for line in (text.splitlines()[-lines:] if lines else []):
            print(_TOKEN_RE.sub(r"\1***", line))
    return 0


def cmd_uninstall(args: argparse.Namespace) -> int:
    state_dir = get_state_dir()
    stop_supervisor(state_dir)
    plist_path = get_launchd_plist_path()
    bootout_agent(plist_path)
    removed: list[str] = []
    if plist_path.exists():
        plist_path.unlink()
        removed.append(f"LaunchAgent plist: {plist_path}")
    mcp_path = runtime_env.get_omp_mcp_config_path()
    if remove_omp_mcp_stanza(mcp_path):
        removed.append(f"OMP MCP stanza {runtime_env.OMP_MCP_SERVER_NAME}: {mcp_path}")
    if removed:
        print("Removed:")
        for entry in removed:
            print(f"  {entry}")
    else:
        print("Nothing to remove.")
    return 0


def cmd_mcp_install(args: argparse.Namespace) -> int:
    """Register this ledger's stdio MCP server with OMP; explicit opt-in, never done by `start`."""
    try:
        preflight = run_preflight(get_state_dir())
    except PreflightError as exc:
        _err(f"Error ({exc.code}): {exc}")
        return 2
    mcp_path = write_omp_mcp_stanza(preflight)
    print(f"OMP MCP stanza {runtime_env.OMP_MCP_SERVER_NAME}: {mcp_path}")
    print("New OMP sessions load it; running sessions keep their current tool set until restarted.")
    return 0


def cmd_mcp_uninstall(args: argparse.Namespace) -> int:
    mcp_path = runtime_env.get_omp_mcp_config_path()
    if remove_omp_mcp_stanza(mcp_path):
        print(f"Removed OMP MCP stanza {runtime_env.OMP_MCP_SERVER_NAME}: {mcp_path}")
    else:
        print(f"No OMP MCP stanza {runtime_env.OMP_MCP_SERVER_NAME} in {mcp_path}")
    return 0


def cmd_backup_keys_copy_from_aws(args: argparse.Namespace) -> int:
    """Copy the AWS Secrets Manager keys of the bundles in backups/, and their signing key, into the program's key
    file: once, for bundles made before the program kept its keys there. Prints ids only, never key material."""
    from botocore.exceptions import BotoCoreError

    from finance_cli import backup_crypto, secrets_backend

    state_dir = get_state_dir()
    try:
        preflight = run_preflight(state_dir)
    except PreflightError as exc:
        _err(f"Error ({exc.code}): {exc}")
        return 2
    bundles = sorted((preflight.data_dir / "backups").glob("*.bundle"))
    try:
        report = backup_crypto.copy_keys_from_aws(
            bundles,
            runtime_env.backup_key_file(state_dir),
            client=secrets_backend.aws_client(preflight.env_values),
            commit=bool(args.commit),
        )
    except (RuntimeError, BotoCoreError) as exc:
        cause = f" ({type(exc.__cause__).__name__}: {exc.__cause__})" if exc.__cause__ else ""
        _err(f"Error (aws_unreachable): {exc}{cause}; this command needs working AWS credentials once")
        return 1
    if args.json:
        _print_json(report)
        return 0
    saved = bool(report["saved"])
    bundle_count = report["bundle_keys_copied" if saved else "would_copy_bundle_keys"]
    signing_count = report["signing_keys_copied" if saved else "would_copy_signing_keys"]
    print(f"Key file: {report['key_file']}")
    print(f"Bundles in {preflight.data_dir / 'backups'}: {len(bundles)}")
    if saved:
        print(f"Copied {bundle_count} bundle keys and {signing_count} signing keys from AWS Secrets Manager.")
    else:
        print(
            f"Preview: would copy {bundle_count} bundle keys and {signing_count} signing keys from AWS Secrets Manager;"
            " nothing written. Rerun with --commit to copy them."
        )
    for bundle_id in report["bundle_ids"]:
        print(f"  {'copied' if saved else 'would copy'}: bundle {bundle_id}")
    for item in report["signing_keys"]:
        print(f"  signing key of user {item['user_id']}: {item['signing_key']}")
    print(f"Already in the key file: {len(report['bundle_ids_already_present'])} bundle keys")
    for bundle_id in report["bundle_ids_missing_in_aws"]:
        print(f"  not in AWS Secrets Manager either (cannot be verified or restored): bundle {bundle_id}")
    for name in report["skipped_bundles"]:
        print(f"  skipped (no encrypted bundle header): {name}")
    return 0


# ---------------------------------------------------------------------------
# Replication
# ---------------------------------------------------------------------------


def _replication_op(call: str, **extra: Any) -> dict[str, Any] | None:
    """Run ``replication.<call>`` against this ledger; on refusal/failure print the error and return None."""
    state_dir = get_state_dir()
    if not runtime_env.replication_enabled(state_dir):
        _err("Error (replication_disabled): replication is not enabled; run `cashnerd replication enable` first")
        return None
    try:
        preflight = run_preflight(state_dir)
    except PreflightError as exc:
        _err(f"Error ({exc.code}): {exc}")
        return None
    replication = _replication_module()
    cfg = replication.load_config(state_dir)
    try:
        return getattr(replication, call)(
            cfg=cfg,
            state_dir=state_dir,
            data_dir=preflight.data_dir,
            storage_id=replication.effective_storage_id(cfg, str(preflight.tenant_id)),
            **extra,
        )
    except replication.ReplicationRefusal as exc:
        _err(f"Error ({exc.code}): {exc}")
    except Exception as exc:
        _err(f"Error (replication_failed): {type(exc).__name__}: {exc}")
    return None


def _print_json(payload: Any) -> None:
    print(json.dumps(payload, indent=2, sort_keys=True, default=str))


def cmd_replication_enable(args: argparse.Namespace) -> int:
    state_dir = get_state_dir()
    try:
        preflight = run_preflight(state_dir, restore_storage_id=args.storage_id)
    except PreflightError as exc:
        _err(f"Error ({exc.code}): {exc}")
        return 2
    replication = _replication_module()
    local_dir = str(Path(args.local_replica_dir).expanduser().resolve()) if args.local_replica_dir else None
    try:
        cfg = replication.enable(
            state_dir,
            data_dir=preflight.data_dir,
            storage_id=args.storage_id,
            bucket=args.bucket,
            local_replica_dir=local_dir,
            aws_profile=args.aws_profile,
            role_arn=args.role_arn,
        )
    except ValueError as exc:
        _err(f"Error (invalid_replication_config): {exc}")
        return 2
    storage_id = replication.effective_storage_id(cfg, str(preflight.tenant_id))
    print(f"Replication enabled: store={_store_label(cfg)} storage_id={storage_id}")
    return 0


def cmd_replication_disable(args: argparse.Namespace) -> int:
    _replication_module().disable(get_state_dir())
    print("Replication disabled.")
    return 0


def cmd_replication_status(args: argparse.Namespace) -> int:
    state_dir = get_state_dir()
    if not runtime_env.replication_enabled(state_dir):
        if args.json:
            _print_json({"enabled": False})
        else:
            print("replication: disabled")
        return 0
    replication = _replication_module()
    try:
        cfg = replication.load_config(state_dir)
    except ValueError as exc:
        _err(f"Error (invalid_config): {exc}")
        return 2
    state = replication.load_state(state_dir)
    try:
        tenant_id: str | None = str(run_preflight(state_dir).tenant_id)
    except PreflightError:
        tenant_id = None
    fields = _replication_status(state_dir, tenant_id)
    last_refusal = state.last_refusal if state is not None else None
    if args.json:
        _print_json(
            {
                "enabled": True,
                "config": dataclasses.asdict(cfg),
                "replication": fields,
                "last_refusal": last_refusal,
            }
        )
        return 0
    print(_replication_line(fields))
    print(f"store: {fields.get('store')}")
    if last_refusal:
        print(f"last_refusal: ({last_refusal.get('code')}) {last_refusal.get('message')} at {last_refusal.get('at')}")
    return 0


def cmd_replication_init(args: argparse.Namespace) -> int:
    result = _replication_op("init_adopt_local")
    if result is None:
        return 1
    _print_json(result)
    return 0


def _count(value: Any) -> Any:
    return len(value) if isinstance(value, (list, dict, set, tuple)) else value


def _print_compare(result: dict[str, Any]) -> None:
    print("tables:")
    for name, counts in sorted((result.get("tables") or {}).items()):
        print(f"  {name}: local={counts.get('local')} remote={counts.get('remote')}")
    for section in ("transactions", "import_batches", "accounts", "categories", "vendor_memory"):
        data = result.get(section)
        if isinstance(data, dict):
            parts = [f"{key}={_count(data[key])}" for key in ("local_only", "remote_only", "both", "conflict") if key in data]
            print(f"{section}: {' '.join(parts)}")
    op_log = result.get("operation_log")
    if isinstance(op_log, dict):
        for side in ("local", "remote"):
            entry = op_log.get(side) or {}
            print(f"operation_log.{side}: count={entry.get('count')} head_id={entry.get('head_id')}")
    if result.get("max_date") is not None:
        print(f"max_date: {json.dumps(result['max_date'], sort_keys=True, default=str)}")


def cmd_replication_compare(args: argparse.Namespace) -> int:
    against = args.against
    if against and not against.startswith("s3://"):
        against = str(Path(against).expanduser().resolve())
    delta_out = Path(args.delta_out).expanduser().resolve() if args.delta_out else None
    result = _replication_op("compare", against=against, delta_out=delta_out)
    if result is None:
        return 1
    if args.json:
        _print_json(result)
    else:
        _print_compare(result)
    return 0


def cmd_replication_adopt_replica(args: argparse.Namespace) -> int:
    result = _replication_op("adopt_replica")
    if result is None:
        return 1
    _print_json(result)
    return 0


def cmd_supervise(args: argparse.Namespace) -> int:
    return run_supervisor(
        get_state_dir(),
        pre_migration_backup_path=args.pre_migration_backup,
        offline_readonly=args.offline_readonly,
    )


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="cashnerd", description="Local CashNerd program")
    sub = parser.add_subparsers(dest="command", required=True)

    start = sub.add_parser("start", help="Run preflight, migrate (with backup), and start web + gateway")
    start.add_argument("--install", action="store_true", help="Install the LaunchAgent (com.cashnerd.local-runtime)")
    start.add_argument("--foreground", action="store_true", help="Run the supervisor in this process")
    start.add_argument(
        "--offline-readonly",
        action="store_true",
        help="Serve reads without the replica or writer lease; the ledger is opened read-only",
    )
    start.set_defaults(func=cmd_start)

    stop = sub.add_parser("stop", help="Stop supervisor, web, and gateway")
    stop.set_defaults(func=cmd_stop)

    handoff = sub.add_parser("handoff", help="Final flush, release the writer lease, and stop (replication required)")
    handoff.set_defaults(func=cmd_handoff)

    status = sub.add_parser("status", help="Show X1 DB target and runtime health")
    status.add_argument("--json", action="store_true")
    status.set_defaults(func=cmd_status)

    open_cmd = sub.add_parser("open", help="Open the web UI with a one-time login")
    open_cmd.add_argument("--no-browser", action="store_true")
    open_cmd.set_defaults(func=cmd_open)

    logs = sub.add_parser("logs", help="Tail runtime logs")
    logs.add_argument("--lines", type=int, default=50)
    logs.set_defaults(func=cmd_logs)

    uninstall = sub.add_parser("uninstall", help="Stop and remove the LaunchAgent and any OMP MCP stanza")
    uninstall.set_defaults(func=cmd_uninstall)

    mcp = sub.add_parser("mcp", help="Opt-in OMP MCP registration for this ledger")
    mcp_sub = mcp.add_subparsers(dest="mcp_command", required=True)
    mcp_install = mcp_sub.add_parser(
        "install", help="Add the cashnerd-local stdio MCP server to the OMP MCP config (all OMP sessions load it)"
    )
    mcp_install.set_defaults(func=cmd_mcp_install)
    mcp_uninstall = mcp_sub.add_parser("uninstall", help="Remove the cashnerd-local stanza from the OMP MCP config")
    mcp_uninstall.set_defaults(func=cmd_mcp_uninstall)

    backup_keys = sub.add_parser("backup-keys", help="The program's backup key file")
    backup_keys_sub = backup_keys.add_subparsers(dest="backup_keys_command", required=True)
    copy_from_aws = backup_keys_sub.add_parser(
        "copy-from-aws",
        help="Copy the AWS Secrets Manager keys of the bundles in backups/ and the signing key into the key file "
        "(preview unless --commit)",
    )
    copy_from_aws.add_argument("--commit", action="store_true", help="Write the keys (default: list what would be copied)")
    copy_from_aws.add_argument("--json", action="store_true")
    copy_from_aws.set_defaults(func=cmd_backup_keys_copy_from_aws)

    replication = sub.add_parser("replication", help="Ledger replication: enable, status, init, compare, adopt")
    replication_sub = replication.add_subparsers(dest="replication_command", required=True)
    repl_enable = replication_sub.add_parser("enable", help="Enable replication (writes config.json)")
    repl_enable.add_argument("--storage-id", default=None)
    repl_target = repl_enable.add_mutually_exclusive_group()
    repl_target.add_argument("--bucket", default=None)
    repl_target.add_argument("--local-replica-dir", default=None)
    repl_enable.add_argument("--role-arn", default=None, help="IAM role assumed for the S3 replica (required with S3)")
    repl_enable.add_argument("--aws-profile", default=None)
    repl_enable.set_defaults(func=cmd_replication_enable)
    repl_disable = replication_sub.add_parser("disable", help="Disable replication")
    repl_disable.set_defaults(func=cmd_replication_disable)
    repl_status = replication_sub.add_parser("status", help="Show replication owner, generation, revision, lag")
    repl_status.add_argument("--json", action="store_true")
    repl_status.set_defaults(func=cmd_replication_status)
    repl_init = replication_sub.add_parser("init", help="Seed an empty replica prefix from the local ledger")
    repl_init.add_argument("--adopt-local", action="store_true", required=True)
    repl_init.set_defaults(func=cmd_replication_init)
    repl_compare = replication_sub.add_parser("compare", help="Read-only diff of the local ledger against the replica")
    repl_compare.add_argument("--against", default=None, help="Replica directory or s3://BUCKET (default: configured)")
    repl_compare.add_argument("--delta-out", default=None, help="Write the full report (replayable delta) as JSON to this path")
    repl_compare.add_argument("--json", action="store_true")
    repl_compare.set_defaults(func=cmd_replication_compare)
    repl_adopt = replication_sub.add_parser("adopt-replica", help="Archive the local ledger and restore the replica")
    repl_adopt.set_defaults(func=cmd_replication_adopt_replica)

    supervise = sub.add_parser("supervise", help=argparse.SUPPRESS)
    supervise.add_argument("--pre-migration-backup", default=None)
    supervise.add_argument("--offline-readonly", action="store_true")
    supervise.set_defaults(func=cmd_supervise)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
