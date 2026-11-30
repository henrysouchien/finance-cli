"""Supervisor for the local program: web + gateway (+ litestream when replicating) children, health, restart backoff, backups, flock."""

from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
import os
import re
import select
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from finance_cli import backup, db
from finance_cli.config import PROJECT_ROOT
from finance_cli.importers.normalizers import copy_legacy_user_formats
from finance_cli.local_runtime import instance_lock
from finance_cli.local_runtime.env import (
    DEFAULT_BACKUP_AT,
    PreflightError,
    PreflightResult,
    atomic_write_json,
    build_child_env,
    clear_last_error,
    get_state_dir,
    load_or_init_config,
    load_or_mint_secrets,
    read_json,
    replication_enabled,
    run_preflight,
    write_last_error,
)

MAX_CRASHES_IN_WINDOW = 6
CRASH_WINDOW_SECONDS = 600.0
LOG_ROTATE_MAX_BYTES = 5 * 1024 * 1024
BACKUP_RETRY_SECONDS = 300.0
LEASE_RETRY_MAX_SECONDS = 120.0
CHILD_NAMES = ("gateway", "web")
LITESTREAM_CHILD = "litestream"
_LITESTREAM_BASE_ENV = ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR")


_LOG_LOCK = threading.Lock()


def _log(message: str) -> None:
    # One write per line under a lock: ``print`` writes the text and the newline separately, so two threads logging at
    # once could join their lines.
    line = f"{datetime.now(timezone.utc).isoformat()} supervisor: {message}\n"
    with _LOG_LOCK:
        sys.stdout.write(line)
        sys.stdout.flush()


# ---------------------------------------------------------------------------
# Supervisor state file
# ---------------------------------------------------------------------------


def read_supervisor_state(state_dir: Path) -> dict[str, Any]:
    return read_json(state_dir / "supervisor.json") or {}


def write_supervisor_state(state_dir: Path, state: dict[str, Any]) -> None:
    """Write ``supervisor.json``. A failure (an unwritable or full state dir) is logged and the program keeps running
    and enforcing everything; ``status`` shows the last state written until the next write succeeds."""
    try:
        atomic_write_json(state_dir / "supervisor.json", state)
    except OSError as exc:
        _log(f"could not write supervisor.json ({type(exc).__name__}: {exc}); status shows the last state written")


def update_supervisor_state(state_dir: Path, **updates: Any) -> dict[str, Any]:
    state = read_supervisor_state(state_dir)
    state.update(updates)
    write_supervisor_state(state_dir, state)
    return state


def pid_alive(pid: Any) -> bool:
    try:
        pid_int = int(pid)
    except (TypeError, ValueError):
        return False
    if pid_int <= 0:
        return False
    try:
        os.kill(pid_int, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    try:
        stat = subprocess.run(
            ["ps", "-o", "stat=", "-p", str(pid_int)], capture_output=True, text=True, check=False
        ).stdout.strip()
    except OSError:
        return True
    return not stat.startswith("Z")


def http_ok(url: str, timeout: float = 1.0) -> bool:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(url, timeout=timeout) as response:
            return response.status == 200
    except Exception:
        return False


def web_health_url(web_port: int) -> str:
    return f"http://127.0.0.1:{web_port}/api/health"


def gateway_health_url(gateway_port: int) -> str:
    return f"http://127.0.0.1:{gateway_port}/api/health/ready"


def latest_backup(data_dir: Path) -> Path | None:
    bundles = [path for path in (data_dir / "backups").glob("*.bundle") if path.is_file()]
    if not bundles:
        return None
    return max(bundles, key=lambda path: path.stat().st_mtime)


# ---------------------------------------------------------------------------
# Migration + backups
# ---------------------------------------------------------------------------


def _pin_local_env(preflight: PreflightResult, state_dir: Path) -> None:
    os.environ["CASHNERD_LOCAL_MODE"] = "1"
    os.environ["CASHNERD_LOCAL_USER_ID"] = str(preflight.tenant_id)
    os.environ["FINANCE_CLI_DATA_DIR"] = str(preflight.data_dir)
    os.environ["FINANCE_CLI_DB"] = str(preflight.db_path)
    # The local program never uses PG.
    os.environ["DATABASE_URL"] = ""
    # Recorded before any backup: from here every process serving this ledger keeps its bundle keys and the signing
    # key in this state dir's key file (env.program_key_file_for), not in AWS.
    load_or_init_config(state_dir, data_dir=preflight.data_dir)


def _create_verified_backup(preflight: PreflightResult) -> str:
    with db.connect(db_path=preflight.db_path, expected_user_id=str(preflight.tenant_id)) as conn:
        res = backup.create_backup(
            conn,
            destination=None,
            backup_type="local",
            data_dir=preflight.data_dir,
            rules_path=preflight.data_dir / "rules.yaml",
        )
        verified = backup.verify_backup(res.bundle_path, conn=conn)
        if not verified.valid:
            raise RuntimeError(f"Backup verification failed for {res.bundle_path}: {'; '.join(verified.errors)}")
    return str(res.bundle_path)


def ensure_migrated_with_backup(preflight: PreflightResult, state_dir: Path) -> str | None:
    """Apply pending migrations (when any are pending, first take and verify a bundle backup), then copy in,
    once, the formats and institution names this machine taught before they lived beside the ledger.

    Every writable start also narrows ``backups/`` and ``archive/`` to 0700 when an older build left them wider, as
    ``db.connect`` narrows the ledger files: an update with no migration pending writes no backup to narrow them."""
    _pin_local_env(preflight, state_dir)
    for area in ("backups", "archive"):
        if (preflight.data_dir / area).is_dir():
            db.private_dir(preflight.data_dir / area)
    bundle_path: str | None = None
    if preflight.has_pending_migrations or preflight.applied_schema < db.SCHEMA_VERSION:
        bundle_path = _create_verified_backup(preflight)
    db.initialize_database(db_path=preflight.db_path)
    legacy = copy_legacy_user_formats()
    if legacy["status"] == "copied":
        _log(
            f"copied legacy taught formats from {legacy['legacy_home']}: files={legacy['copied']}"
            f" kept_existing={legacy['kept']} institution_keys={legacy['merged_keys']}"
            f" into {legacy['normalizers_dir']} and {legacy['registry_path']}"
        )
    return bundle_path


def run_scheduled_backup(preflight: PreflightResult) -> tuple[str, str]:
    bundle_path = _create_verified_backup(preflight)
    return bundle_path, datetime.now(timezone.utc).isoformat()


def _record_backup_outcome(state: dict[str, Any], job: Future, schedule_key: str | None) -> bool:
    """Fold a finished scheduled-backup job into ``state``; True when it wrote a bundle."""
    try:
        bundle_path, backup_iso = job.result()
    except Exception as exc:
        state["last_backup_error"] = f"{type(exc).__name__}: {exc}"
        _log(f"scheduled backup failed: {type(exc).__name__}: {exc}")
        return False
    state["last_backup_path"] = bundle_path
    state["last_backup_at"] = backup_iso
    state["last_completed_schedule_key"] = schedule_key
    state.pop("last_backup_error", None)
    _log(f"scheduled backup written: {bundle_path}")
    return True


def rotate_log_if_needed(log_path: Path, max_bytes: int = LOG_ROTATE_MAX_BYTES) -> None:
    try:
        if log_path.exists() and log_path.stat().st_size > max_bytes:
            shutil.copyfile(log_path, log_path.with_suffix(".log.1"))
            os.truncate(log_path, 0)
    except OSError as exc:
        _log(f"log rotation failed for {log_path}: {exc}")


# ---------------------------------------------------------------------------
# Restart policy / circuit breaker
# ---------------------------------------------------------------------------


@dataclass
class ChildTracker:
    name: str
    exit_times: list[float] = field(default_factory=list)
    tripped: bool = False

    def record_exit(self, now_monotonic: float) -> tuple[bool, float]:
        """Record a child exit; returns ``(should_restart, backoff_seconds)``."""
        cutoff = now_monotonic - CRASH_WINDOW_SECONDS
        self.exit_times = [stamp for stamp in self.exit_times if stamp >= cutoff]
        self.exit_times.append(now_monotonic)
        if len(self.exit_times) >= MAX_CRASHES_IN_WINDOW:
            self.tripped = True
            return False, 0.0
        return True, min(0.2 * (2 ** (len(self.exit_times) - 1)), 2.0)


def handle_child_exit(state: dict[str, Any], tracker: ChildTracker, now_monotonic: float) -> tuple[bool, float]:
    """Apply the restart policy to ``state``; trips ``degraded`` when the crash window is exceeded."""
    should_restart, backoff = tracker.record_exit(now_monotonic)
    if should_restart:
        if not state.get("degraded_reason"):
            state["status"] = "starting"
    else:
        state["status"] = "degraded"
        state["degraded_reason"] = f"{tracker.name} exited {len(tracker.exit_times)} times in 10 minutes"
    return should_restart, backoff


# ---------------------------------------------------------------------------
# Children
# ---------------------------------------------------------------------------


def _child_command(name: str, web_port: int) -> tuple[list[str], Path]:
    if name == "gateway":
        return [sys.executable, "-m", "finance_cli.gateway"], PROJECT_ROOT
    return (
        [
            sys.executable,
            "-m",
            "uvicorn",
            "server.app:create_app",
            "--factory",
            "--host",
            "127.0.0.1",
            "--port",
            str(web_port),
        ],
        PROJECT_ROOT / "finance-web",
    )


_GROUP_GONE_SECONDS = 5.0


def _await_group_gone(pgid: int) -> None:
    """Wait until process group ``pgid``, just sent SIGKILL, has no members (its port free for a restart); logs when one
    is still there after ``_GROUP_GONE_SECONDS``. Signal 0 only: harmless even if the id were reused meanwhile."""
    deadline = time.monotonic() + _GROUP_GONE_SECONDS
    while time.monotonic() < deadline:
        try:
            os.killpg(pgid, 0)
        except (ProcessLookupError, PermissionError):
            return
        time.sleep(0.02)
    _log(f"process group {pgid} still has members {_GROUP_GONE_SECONDS:.0f} s after SIGKILL")


class GuardedChild(subprocess.Popen):
    """A ``parent_guard`` (``argv``) and the child it runs, in a process group of their own that the guard leads, so the
    group's id is the guard's pid: the child never outlives its guard, and this process can always reach it.

    The guard stops its child on every exit it controls. For the one it cannot (SIGKILL), whatever is left of the group
    is killed as soon as the guard is seen to be gone (``poll``, ``wait``) and before the guard is reaped: until then
    its pid, and so the group id, can name no other process. The guard is seen to be gone, without reaping it, by the
    end of a pipe only it holds open; Popen's own reaping is never used. ``terminate`` asks the guard to stop its
    child; ``kill`` kills the whole group.
    """

    def __init__(self, argv: list[str], **kwargs: Any) -> None:
        read_end, write_end = os.pipe()
        try:
            super().__init__(argv, process_group=0, pass_fds=(write_end,), **kwargs)
        except BaseException:
            os.close(read_end)
            raise
        finally:
            os.close(write_end)
        self._guard_open = read_end
        self._ending = threading.Lock()  # the lease guard's thread and the main loop may both look

    def poll(self) -> int | None:
        """The guard's exit code once it and its group are gone, else None."""
        with self._ending:
            if self.returncode is not None or not select.select([self._guard_open], [], [], 0)[0]:
                return self.returncode
            try:
                os.killpg(self.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):  # macOS: EPERM when only zombies (the guard) are left
                pass
            super().wait()
            os.close(self._guard_open)
            _await_group_gone(self.pid)
            return self.returncode

    def wait(self, timeout: float | None = None) -> int:
        deadline = None if timeout is None else time.monotonic() + timeout
        while self.poll() is None:
            if deadline is not None and time.monotonic() >= deadline:
                raise subprocess.TimeoutExpired(self.args, timeout)
            time.sleep(0.02)
        return self.returncode

    def kill(self) -> None:
        with self._ending:
            if self.returncode is None:  # not reaped: the group id is still the guard's
                try:
                    os.killpg(self.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass


def _spawn_child(name: str, env: dict[str, str], logs_dir: Path, web_port: int) -> subprocess.Popen:
    command, cwd = _child_command(name, web_port)
    # Web and gateway hold ledger connections opened under the lease, and only this process heartbeats it: they must
    # not outlive it (kill -9, OOM). parent_guard stops them once it is gone.
    guarded = [sys.executable, "-m", "finance_cli.local_runtime.parent_guard", "--parent-pid", str(os.getpid()), "--"]
    with open(logs_dir / f"{name}.log", "ab") as log_handle:
        return GuardedChild(
            [*guarded, *command],
            cwd=str(cwd),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log_handle,
            stderr=subprocess.STDOUT,
        )


def _spawn_litestream(session: Any, logs_dir: Path) -> subprocess.Popen:
    """Spawn ``litestream replicate`` from the session's current command (re-rendered config + current credentials;
    ``parent_guard`` first)."""
    argv, extra_env, _config_path = session.litestream_command()
    env = {key: os.environ[key] for key in _LITESTREAM_BASE_ENV if key in os.environ}
    env.update(extra_env)
    with open(logs_dir / f"{LITESTREAM_CHILD}.log", "ab") as log_handle:
        return GuardedChild(
            list(argv),
            cwd=str(session.state_dir),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log_handle,
            stderr=subprocess.STDOUT,
        )


def _terminate_children(children: dict[str, subprocess.Popen], grace: float = 5.0) -> None:
    for proc in children.values():
        if proc.poll() is None:
            try:
                proc.terminate()
            except OSError:
                pass
    deadline = time.monotonic() + grace
    for proc in children.values():
        remaining = max(deadline - time.monotonic(), 0.0)
        try:
            proc.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            try:
                proc.kill()
            except OSError:
                pass
            proc.wait()


_GUARD_KILL_SECONDS = 1.0


def _stop_before(proc: subprocess.Popen, deadline: datetime | None) -> None:
    """Stop a ``parent_guard``-wrapped child so it is gone by ``deadline`` (the replica-side lease expiry).

    Litestream's shutdown sync retries an unreachable replica for as long as it is allowed, so the usual grace is cut
    to the time left before ``deadline``; then a second SIGTERM makes the guard kill it at once.
    """
    remaining = 5.0 if deadline is None else (deadline - datetime.now(timezone.utc)).total_seconds()
    grace = min(5.0, max(0.0, remaining - _GUARD_KILL_SECONDS))
    if proc.poll() is None:
        proc.terminate()
    try:
        proc.wait(timeout=grace)
        return
    except subprocess.TimeoutExpired:
        pass
    try:
        proc.terminate()
        proc.wait(timeout=_GUARD_KILL_SECONDS)
    except (OSError, subprocess.TimeoutExpired):
        proc.kill()
        proc.wait()


def _parse_backup_at(value: Any) -> tuple[int, int]:
    for candidate in (value, DEFAULT_BACKUP_AT):
        try:
            hour_text, minute_text = str(candidate).strip().split(":", 1)
            hour, minute = int(hour_text), int(minute_text)
        except ValueError:
            continue
        if 0 <= hour <= 23 and 0 <= minute <= 59:
            return hour, minute
    raise ValueError(f"invalid default backup time {DEFAULT_BACKUP_AT!r}")


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------


def _last_backup_local_date(last_backup_at: Any) -> Any:
    if not isinstance(last_backup_at, str) or not last_backup_at.strip():
        return None
    try:
        parsed = datetime.fromisoformat(last_backup_at.strip().replace("Z", "+00:00"))
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone()
        return parsed.date()
    except ValueError:
        return None


def should_run_scheduled_backup(
    *,
    now_local: datetime,
    target_local: datetime,
    schedule_key: str,
    last_completed_schedule_key: str | None,
    last_backup_at: str | None,
    supervisor_started_local: datetime,
) -> bool:
    """Run at ``target_local``; also catch up when the supervisor started after it and no backup ran today."""
    if schedule_key == last_completed_schedule_key:
        return False
    if now_local < target_local:
        return False
    if target_local >= supervisor_started_local - timedelta(seconds=90):
        return True
    return _last_backup_local_date(last_backup_at) != now_local.date()


def _refusal_code(exc: BaseException) -> str | None:
    """``ReplicationRefusal.code`` when ``exc`` is one, else None (replication is only imported when in use)."""
    from finance_cli.local_runtime.replication import ReplicationRefusal

    return exc.code if isinstance(exc, ReplicationRefusal) else None


@dataclass
class _Lease:
    """Replication lease held by this supervisor run; released once on stop or on any abnormal exit."""

    session: Any = None
    held: bool = False

    def release(self, *, flush: bool = True) -> Any:
        if self.session is None or not self.held:
            return None
        self.held = False
        return self.session.release(flush=flush)

    def abandon(self) -> None:
        """Drop the lease without flushing (a failed/half-migrated workspace must never reach the replica)."""
        try:
            self.release(flush=False)
        except Exception as exc:
            _log(f"lease release (no flush) failed: {type(exc).__name__}: {exc}")


class _ReplicationWorker:
    """The replica's network calls, each loop on its own thread: credential refresh + writer-lease heartbeat, and the
    tier-1 sidecar sync.

    Neither enforces anything: ``db.connect()`` refuses commits from the local write deadline on the clock, and
    ``_LeaseGuard`` stops Litestream on the clock alone, so a call stalled here (a hung connection, DNS, a client
    timeout) delays a renewal, never the refusal or the Litestream stop.
    The main loop never waits on the replica either; it reads ``loss`` and ``credentials_refreshed``.

    Heartbeat schedule: every ``heartbeat_seconds`` while it succeeds. A failed attempt while the lease is live is
    retried every ``heartbeat_seconds / 8`` until one succeeds or the local deadline passes, each attempt's per-call
    timeout growing with the consecutive failures (``ReplicationSession.heartbeat_call_timeout``), so a transient
    failure or a slow network gets many attempts inside the headroom. Past the local deadline the retry backs off
    (``heartbeat_seconds``, doubling, at most ``LEASE_RETRY_MAX_SECONDS``); a renewal can only succeed while
    ``writer.json`` still names this holder and generation, so a renewal after an outage means nobody claimed or wrote
    meanwhile. Every failed attempt is logged with its duration and per-call timeout. ``loss`` is the refusal once the
    replica reports another holder (the heartbeat thread then ends). Tier-1 runs only while the lease is live.
    """

    def __init__(self, session: Any, cfg: Any, faults: _Faults | None = None) -> None:
        self.session = session
        self.cfg = cfg
        self.faults = faults or _Faults()
        self.loss: BaseException | None = None
        self.last_failure: str | None = None
        self.credentials_refreshed = threading.Event()
        self._stop = threading.Event()
        self._threads = (
            threading.Thread(target=self._heartbeat_loop, name="replication-heartbeat", daemon=True),
            threading.Thread(target=self._tier1_loop, name="replication-tier1", daemon=True),
        )

    def start(self) -> None:
        for thread in self._threads:
            thread.start()

    def stop(self) -> None:
        # Waits out an in-flight heartbeat or sync: the final flush and release must not interleave with it, and they
        # need the same replica anyway.
        self._stop.set()
        for thread in self._threads:
            if thread.is_alive():
                thread.join()

    def _renew(self, call_timeout: float) -> bool:
        """Refresh credentials when due, then heartbeat; False once the lease is lost to another writer."""
        try:
            if self.session.maybe_refresh_credentials(call_timeout=call_timeout):
                self.credentials_refreshed.set()
        except Exception as exc:
            _log(f"credential refresh failed: {type(exc).__name__}: {exc}")
        try:
            failure = self.session.heartbeat(call_timeout=call_timeout)
        except Exception as exc:
            if _refusal_code(exc) is not None:
                self.loss = exc
                return False
            failure = f"heartbeat failed: {type(exc).__name__}: {exc}"
        self.last_failure = failure  # None once a heartbeat succeeds
        return True

    def _heartbeat_loop(self) -> None:
        interval = float(self.cfg.heartbeat_seconds)
        beat = {"backoff": interval, "level": 0, "failures": 0}  # level: ReplicationSession.heartbeat_call_timeout
        delay = interval
        while not self._stop.wait(delay):
            try:
                delay = self._beat(interval, beat)
            except Exception as exc:  # anything but the replica's answer (those are handled in _renew)
                self.faults.record("heartbeat", exc)
                delay = interval / 8
                continue
            if delay is None:
                return  # the lease was lost to another writer: the main loop stops the program
            self.faults.clear("heartbeat")

    def _beat(self, interval: float, beat: dict) -> float | None:
        """One heartbeat attempt; the delay before the next one, or None once the lease is lost."""
        call_timeout = self.session.heartbeat_call_timeout(beat["level"])
        started = time.monotonic()
        if not self._renew(call_timeout):
            return None
        took = time.monotonic() - started
        if self.last_failure is None:
            beat["failures"] = 0
            beat["level"] = self.session.heartbeat_timeout_level(took)  # a slow network starts its next beat wide enough
            beat["backoff"] = interval
            return max(interval - took, 0.0)  # start to start: the renewed lease runs from this attempt's start
        beat["failures"] += 1
        beat["level"] += 1
        live = self.session.lease_live()
        _log(
            f"{self.last_failure} (attempt {beat['failures']}, took {took:.2f}s, per-call timeout {call_timeout:.2f}s; "
            f"{'lease live, retrying promptly' if live else 'past the local deadline'})"
        )
        if live:
            return interval / 8
        delay = beat["backoff"]
        beat["backoff"] = min(beat["backoff"] * 2, LEASE_RETRY_MAX_SECONDS)
        return delay

    def _tier1_loop(self) -> None:
        while True:
            try:
                if self.session.lease_live():  # past the deadline a failure stays shown until a pass syncs it
                    self.session.tier1_tick()
                    self.faults.clear("tier-1 sidecar sync")
            except Exception as exc:
                self.faults.record("tier-1 sidecar sync", exc)
            if self._stop.wait(float(self.cfg.tier1_interval_seconds)):
                return


_GUARD_TICK_SECONDS = 0.1


class _Faults:
    """Failures inside the supervisor's threads, by where they happened. Each thread's loop catches its iteration's
    exception, records it here and keeps going; it clears its entry once an iteration succeeds. The main loop shows
    every entry in ``status`` (``degraded`` with the reasons), so no thread fails silently."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._by_where: dict[str, str] = {}

    @staticmethod
    def _kind(text: str) -> str:
        # The same failure repeating with another temp-file name, pid or count is the same entry (no log or status
        # churn every tick).
        return re.sub(r"[0-9a-f]{8,}|\d+", "#", text)

    def record(self, where: str, failure: BaseException | str) -> None:
        text = failure if isinstance(failure, str) else f"{type(failure).__name__}: {failure}"
        with self._lock:
            previous = self._by_where.get(where)
            changed = previous is None or self._kind(previous) != self._kind(text)
            if changed:
                self._by_where[where] = text
        if changed:
            _log(f"{where}: {text}")

    def clear(self, where: str) -> None:
        with self._lock:
            cleared = self._by_where.pop(where, None) is not None
        if cleared:
            _log(f"{where}: recovered")

    def reasons(self) -> list[str]:
        with self._lock:
            return [f"{where}: {text}" for where, text in sorted(self._by_where.items())]


class _LeaseGuard:
    """Stops Litestream when this machine's local write deadline (``ReplicationSession.lease_live``) passes, on the
    clock alone, on its own thread: no network call runs here, so a stalled replica cannot delay it
    (PRIVRUNTIME-LOCAL-WRITER-LEASE). The deadline is wall clock (``datetime.now``), which keeps counting while the
    machine sleeps or the process is stopped.

    Only Litestream, because the lease exists so that two writers never publish to one replica lineage. A renewal
    succeeds only while ``writer.json`` still names this holder and generation, so nobody claimed meanwhile: whatever
    this machine committed during a lapse, through any connection, was committed by the only writer and is published
    after the renewal. If another writer claimed, the heartbeat stops the program and the next claim restores the newer
    replica and archives this workspace. What must never happen is a publish between the deadline and a successful
    renewal: this guard stops Litestream within the time left before the replica-side expiry (``_stop_before``); the
    main loop starts it again only after a renewal and once the previous one is gone (``litestream_allowed``); and
    ``parent_guard`` kills it by the clock when this process is not running at all. ``db.connect()`` connections refuse
    to commit from the deadline by themselves (``db._lease_checked_connection_class``), so nothing is acknowledged that
    a takeover could discard.

    A failure in a tick is a recorded fault (``faults``, shown by ``status``), never a dead thread.
    """

    def __init__(
        self,
        session: Any,
        children: dict[str, Any],
        children_lock: threading.Lock,
        faults: _Faults | None = None,
    ) -> None:
        self.session = session
        self.faults = faults or _Faults()
        self._children = children
        self._children_lock = children_lock
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="lease-guard", daemon=True)
        self._stopping_litestream: subprocess.Popen | None = None

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        """Stop ticking and wait until a Litestream being stopped is gone."""
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join()
        proc = self._stopping_litestream
        if proc is not None and proc.poll() is None:
            try:
                proc.wait(timeout=5.0 + _GUARD_KILL_SECONDS)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    def litestream_allowed(self) -> bool:
        """The Litestream this guard stopped, if any, is gone."""
        stopping = self._stopping_litestream
        return stopping is None or stopping.poll() is not None

    def _run(self) -> None:
        while not self._stop.wait(_GUARD_TICK_SECONDS):
            try:
                self._tick()
            except Exception as exc:
                self.faults.record("lease guard", exc)

    def _tick(self) -> None:
        if not self.session.lease_live():
            self._stop_litestream()
        self.faults.clear("lease guard")

    def _stop_litestream(self) -> None:
        if not self._children_lock.acquire(blocking=False):
            return  # the main loop is (re)starting it; next tick
        try:
            proc = self._children.pop(LITESTREAM_CHILD, None)
        finally:
            self._children_lock.release()
        if proc is None:
            return
        _log("local write deadline passed without a renewal: stopping litestream before the replica's lease expires")
        self._stopping_litestream = proc  # Litestream may start again only once this process is gone
        threading.Thread(
            target=self._stop_before, args=(proc, self.session.replica_lease_expires_at), name="litestream-stop",
            daemon=True,
        ).start()

    def _stop_before(self, proc: subprocess.Popen, deadline: datetime | None) -> None:
        try:
            _stop_before(proc, deadline)
            self.faults.clear("litestream stop")
        except Exception as exc:
            self.faults.record("litestream stop", exc)


_RECLAIM = "reclaim"  # _run_with_ledger's return when an awaited replica answers: claim (and restore) next
# Start refusals ridden out by serving reads and claiming again (backoff doubling), with their degraded reason.
_RIDDEN_OUT_AT_START = {
    "replica_unreachable": (
        "the replica could not be reached at start ({}); serving reads only, this machine becomes the writer once the "
        "replica answers"
    ),
}


class _ReplicaProbe:
    """While a start serves reads without the lease, checks on its own thread (backoff doubling to
    ``LEASE_RETRY_MAX_SECONDS``) whether the replica answers; reads only, never claims."""

    def __init__(self, session: Any, first_delay: float) -> None:
        self.session = session
        self.delay = max(first_delay, 0.5)
        self.reachable = False
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="replica-probe", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join()

    def _run(self) -> None:
        while not self._stop.wait(self.delay):
            failure = self.session.probe_replica()
            if failure is None:
                self.reachable = True
                return
            _log(f"replica still unreachable: {failure}")
            self.delay = min(self.delay * 2, LEASE_RETRY_MAX_SECONDS)


def port_listeners(port: int) -> list[dict[str, Any]]:
    """The processes listening on TCP ``port`` (``pid``, ``ppid``, ``pgid``, ``command``), per lsof; [] when nothing
    listens or lsof cannot tell."""
    try:
        out = subprocess.run(
            ["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN", "-FpRgc"], capture_output=True, text=True, timeout=5
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return []
    found: list[dict[str, Any]] = []
    for line in out.splitlines():
        tag, value = line[:1], line[1:]
        if tag == "p":
            found.append({"pid": int(value), "ppid": None, "pgid": None, "command": "?"})
        elif found and tag in ("R", "g"):
            found[-1]["ppid" if tag == "R" else "pgid"] = int(value)
        elif found and tag == "c":
            found[-1]["command"] = value
    return found


def _describe(listener: dict[str, Any]) -> str:
    return f"pid {listener['pid']} ({listener['command']})"


def child_listens(guard_pid: int | None, port: int) -> tuple[bool, str | None]:
    """Whether what listens on ``port`` is the child of the ``parent_guard`` ``guard_pid`` (``None``: no current child):
    a child's health is that child answering, never whatever else holds its port (a leftover, another program).
    Returns ``(True, None)``, or ``(False, holder)`` with ``holder`` naming what listens instead (None: nothing)."""
    listeners = port_listeners(port)
    if guard_pid is not None and any(entry["ppid"] == guard_pid for entry in listeners):
        return True, None
    return False, (_describe(listeners[0]) if listeners else None)


def _ports_in_use(config: dict[str, Any], names: tuple[str, ...] = CHILD_NAMES) -> list[str]:
    """``<child> port <n> is in use by …`` for each port of ``names`` something already listens on (bound as uvicorn
    binds)."""
    busy: list[str] = []
    for name in names:
        port = int(config[f"{name}_port"])
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                probe.bind(("127.0.0.1", port))
            except OSError:
                listeners = port_listeners(port)
                busy.append(f"{name} port {port} is in use by {_describe(listeners[0]) if listeners else 'another process'}")
    return busy


def clear_leftovers(state_dir: Path, record: dict[str, Any]) -> list[str]:
    """Kill what an ended run of ``state_dir``'s supervisor (``record``, its ``supervisor.json``) left running with its
    guard already gone; one line per process group killed. Called only while no supervisor of ``state_dir`` runs.

    A leftover is a member of the process group of a guard ``record`` names (of the recorded supervisor, for a child
    started by a build before ``GuardedChild``) whose pid is no longer alive, holding this program's own resource for
    that child: listening on the port ``record`` names for web or gateway, or running Litestream on this state dir's
    ``litestream.yml``. A group id cannot name another group while that group has members; whatever else holds the
    port is another program's and is never signalled.
    """

    def dead(pid: Any) -> bool:
        return isinstance(pid, int) and pid > 0 and not pid_alive(pid)

    supervisor_pid = record.get("pid")
    groups = {
        name: {pid for pid in (record.get(f"{name}_pid"), supervisor_pid) if dead(pid)}
        for name in (*CHILD_NAMES, LITESTREAM_CHILD)
    }
    found: dict[int, list[str]] = {}
    for name in CHILD_NAMES:
        port = record.get(f"{name}_port")
        if groups[name] and port:
            for listener in port_listeners(int(port)):
                if listener["pgid"] in groups[name]:
                    found.setdefault(listener["pgid"], []).append(
                        f"{name} {_describe(listener)} listening on port {port}"
                    )
    if groups[LITESTREAM_CHILD]:
        configs = {str(Path(state_dir) / "litestream.yml"), str(Path(state_dir).resolve() / "litestream.yml")}
        try:
            table = subprocess.run(
                ["ps", "-A", "-o", "pid=,pgid=,command="], capture_output=True, text=True, timeout=5
            ).stdout
        except (OSError, subprocess.SubprocessError):
            table = ""
        for row in table.splitlines():
            pid, pgid, command = (row.split(None, 2) + ["", "", ""])[:3]
            if pgid.isdigit() and int(pgid) in groups[LITESTREAM_CHILD] and any(c in command for c in configs):
                found.setdefault(int(pgid), []).append(f"litestream pid {pid} on {Path(state_dir) / 'litestream.yml'}")
    cleared: list[str] = []
    for pgid, what in found.items():
        try:
            os.killpg(pgid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            continue
        _await_group_gone(pgid)
        cleared.append(f"Stopped {', '.join(what)}, left running by an earlier supervisor run (process group {pgid})")
    return cleared


def run_supervisor(
    state_dir: Path | None = None,
    *,
    pre_migration_backup_path: str | None = None,
    offline_readonly: bool = False,
) -> int:
    """Run web + gateway until SIGTERM/SIGINT. Returns 0 on stop or config refusal (launchd must not respawn)."""
    state_dir = state_dir or get_state_dir()
    logs_dir = state_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)

    lock_fd = instance_lock.acquire(state_dir, os.getpid())
    if lock_fd is None:
        _log("another local supervisor already holds local.lock; exiting")
        return 0
    try:
        return _run_locked(state_dir, logs_dir, pre_migration_backup_path, offline_readonly)
    finally:
        instance_lock.release(lock_fd)


def _run_locked(
    state_dir: Path, logs_dir: Path, pre_migration_backup_path: str | None, offline_readonly: bool = False
) -> int:
    try:
        preflight = run_preflight(state_dir)
    except PreflightError as exc:
        write_last_error(exc, state_dir)
        _log(f"preflight refused ({exc.code}): {exc}")
        return 0
    clear_last_error(state_dir)
    # This process holds the lock, so the run supervisor.json records has ended: what it left on its ports goes first.
    for line in clear_leftovers(state_dir, read_supervisor_state(state_dir)):
        _log(line)
    busy = _ports_in_use(load_or_init_config(state_dir))
    if busy:
        # Before the lease claim: a start that cannot bind must not bump the replica generation.
        exc = RuntimeError(
            f"{'; '.join(busy)}. Stop that process or set web_port/gateway_port in {state_dir / 'config.json'}, "
            "then run `cashnerd start`"
        )
        write_last_error(exc, state_dir, code="port_in_use")
        _log(f"refused (port_in_use): {exc}")
        return 0

    lease = _Lease()
    repl_cfg = None
    if not replication_enabled(state_dir):
        return _run_with_ledger(state_dir, logs_dir, preflight, pre_migration_backup_path, lease, None, offline_readonly)

    from finance_cli.local_runtime import replication

    repl_cfg = replication.load_config(state_dir)
    retry = float(repl_cfg.heartbeat_seconds)
    while True:
        awaiting: str | None = None
        start_args = dict(
            cfg=repl_cfg,
            state_dir=state_dir,
            data_dir=preflight.data_dir,
            tenant_id=str(preflight.tenant_id),
            supervisor_pid=os.getpid(),
            code_schema_version=db.SCHEMA_VERSION,
        )
        try:
            session = replication.ReplicationSession.start(offline_readonly=offline_readonly, **start_args)
        except replication.ReplicationRefusal as exc:
            # An unreachable replica at start is what a running program rides out (no network yet after boot): serve
            # the ledger on disk read-only and keep trying to claim. Every other refusal, and an empty data dir
            # (nothing to serve until a restore), still stops the start.
            if exc.code not in _RIDDEN_OUT_AT_START or offline_readonly or not preflight.db_path.is_file():
                write_last_error(exc, state_dir, code=exc.code)
                _log(f"replication refused ({exc.code}): {exc}")
                return 0
            awaiting = _RIDDEN_OUT_AT_START[exc.code].format(exc.message)
            session = replication.ReplicationSession.start(offline_readonly=True, **start_args)
            session.record_waiting(True)
            _log(f"{awaiting}; claiming the writer lease again")
        else:
            _log(
                f"replication: session storage_id={session.storage_id} generation={session.generation}"
                f" restored_revision={'none' if session.restored_revision is None else session.restored_revision}"
                f" archive={session.archive_dir or 'none'}"
            )
            if session.workspace_archive:
                _log(f"ROWS SET ASIDE: {replication.workspace_archive_summary(session.workspace_archive)}")
        session_readonly = offline_readonly or bool(session.offline_readonly)
        lease = _Lease(session, held=not session_readonly)
        try:
            result = _run_with_ledger(
                state_dir,
                logs_dir,
                preflight,
                pre_migration_backup_path,
                lease,
                repl_cfg,
                session_readonly,
                awaiting_replica=awaiting,
                claim_retry_seconds=retry,
            )
        finally:
            try:
                lease.release()
            except Exception as exc:
                _log(f"lease release on exit failed: {type(exc).__name__}: {exc}")
            if awaiting is not None:
                session.record_waiting(False)
        if result != _RECLAIM:
            return result
        retry = min(retry * 2, LEASE_RETRY_MAX_SECONDS)
        _log("replica answers: claiming the writer lease (restoring first if the replica is newer)")


def _run_with_ledger(
    state_dir: Path,
    logs_dir: Path,
    preflight: PreflightResult,
    pre_migration_backup_path: str | None,
    lease: _Lease,
    repl_cfg: Any,
    offline_readonly: bool,
    *,
    awaiting_replica: str | None = None,
    claim_retry_seconds: float = 0.0,
) -> int | str:
    """Serve until stop. ``awaiting_replica`` (why the start could not claim): serve reads without the lease and
    return ``_RECLAIM`` once the replica answers, so the caller claims (and restores) with web and gateway stopped."""
    session = lease.session
    run_litestream = lease.held  # a live lease means this process is the writer; offline_readonly never replicates

    migration_backup: str | None = None
    if offline_readonly:
        if preflight.has_pending_migrations or preflight.applied_schema < db.SCHEMA_VERSION:
            _log("offline-readonly: skipping migrations (no writer lease); the ledger is opened read-only")
    else:
        if session is not None:
            # The replica restore replaced finance.db; refresh schema/migration facts before migrating.
            try:
                preflight = run_preflight(state_dir)
            except PreflightError as exc:
                lease.abandon()
                write_last_error(exc, state_dir)
                _log(f"preflight refused after replica restore ({exc.code}): {exc}")
                return 0
        pending_migrations = bool(preflight.has_pending_migrations or preflight.applied_schema < db.SCHEMA_VERSION)
        try:
            migration_backup = ensure_migrated_with_backup(preflight, state_dir)
            _log(f"migrate: pending={pending_migrations} backup={migration_backup or 'none'}")
        except Exception as exc:
            lease.abandon()
            write_last_error(exc, state_dir, code="migration_failed", data_dir=str(preflight.data_dir))
            _log(f"migration failed: {type(exc).__name__}: {exc}")
            return 0
        if pending_migrations and lease.held:
            # Put the migrated schema on the replica before serving, so a restore never yields the pre-migration schema.
            try:
                flushed = session.flush()
            except Exception as exc:
                lease.abandon()
                write_last_error(
                    exc, state_dir, code=_refusal_code(exc) or "migration_flush_failed", data_dir=str(preflight.data_dir)
                )
                _log(f"post-migration flush failed: {type(exc).__name__}: {exc}")
                return 0
            _log(f"post-migration flush: {flushed!r}")

    prior = read_supervisor_state(state_dir)
    pre_migration = migration_backup or pre_migration_backup_path or prior.get("pre_migration_backup_path")

    config = load_or_init_config(state_dir)
    web_port = int(config["web_port"])
    gateway_port = int(config["gateway_port"])
    secrets_data = load_or_mint_secrets(preflight.tenant_id, state_dir)
    child_env = build_child_env(
        preflight,
        secrets_data,
        web_port=web_port,
        gateway_port=gateway_port,
        # Awaiting the replica, the children are read-only through the lease fence (db.connect opens query_only
        # without it) and get writable connections after the reclaim restarts them.
        offline_readonly=offline_readonly and awaiting_replica is None,
    )
    if session is not None:
        # Keep approvals.sqlite3 / the TaskRegistry journal inside the replicated `gateway/` sidecar dir.
        child_env["FINANCE_GATEWAY_STATE_ROOT"] = str(preflight.data_dir / "gateway")

    stop = threading.Event()

    def _request_stop(signum: int, _frame: Any) -> None:
        stop.set()

    try:
        signal.signal(signal.SIGTERM, _request_stop)
        signal.signal(signal.SIGINT, _request_stop)
    except ValueError:  # not in the main thread
        pass

    state: dict[str, Any] = {
        "status": "starting",
        "degraded_reason": None,
        "pid": os.getpid(),
        "web_pid": None,
        "gateway_pid": None,
        "web_port": web_port,
        "gateway_port": gateway_port,
        "db_target": preflight.header,
        "tenant_id": str(preflight.tenant_id),
        "last_backup_at": prior.get("last_backup_at"),
        "last_backup_path": prior.get("last_backup_path"),
        "last_completed_schedule_key": prior.get("last_completed_schedule_key"),
        "pre_migration_backup_path": pre_migration,
        "started_at": datetime.now(timezone.utc).isoformat(),
        # The last time a claim set rows of this machine aside in an archive (``cashnerd status``).
        "workspace_archive": getattr(session, "workspace_archive", None) or prior.get("workspace_archive"),
    }
    if run_litestream:
        state[f"{LITESTREAM_CHILD}_pid"] = None
    if awaiting_replica is not None:
        state["status"] = "degraded"
        state["degraded_reason"] = awaiting_replica
    elif offline_readonly:
        state["offline_readonly"] = True
    if migration_backup:
        state["last_backup_path"] = migration_backup
        state["last_backup_at"] = datetime.now(timezone.utc).isoformat()

    def _spawn(name: str) -> subprocess.Popen:
        if name == LITESTREAM_CHILD:
            return _spawn_litestream(session, logs_dir)
        return _spawn_child(name, child_env, logs_dir, web_port)

    def _clear_child_pids() -> None:
        for name in tracked:
            state[f"{name}_pid"] = None

    tracked = (LITESTREAM_CHILD, *CHILD_NAMES) if run_litestream else CHILD_NAMES
    children: dict[str, subprocess.Popen] = {}
    children_lock = threading.Lock()  # the lease guard takes Litestream out of `children` from its own thread
    trackers = {name: ChildTracker(name) for name in tracked}
    faults = _Faults()  # failures inside the replication threads; shown in status until they clear
    worker = _ReplicationWorker(session, repl_cfg, faults) if run_litestream else None
    guard = _LeaseGuard(session, children, children_lock, faults) if run_litestream else None
    probe = _ReplicaProbe(session, claim_retry_seconds) if awaiting_replica is not None else None
    backup_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="backup")

    def _take_children(names: tuple[str, ...] | None = None) -> dict[str, subprocess.Popen]:
        with children_lock:
            return {name: children.pop(name) for name in list(children) if names is None or name in names}

    def _start_litestream() -> bool:
        """Start Litestream while the lease is live, once the guard's stop of the previous one has finished."""
        with children_lock:
            if LITESTREAM_CHILD in children or not session.lease_live() or not guard.litestream_allowed():
                return False
            children[LITESTREAM_CHILD] = _spawn(LITESTREAM_CHILD)
            state[f"{LITESTREAM_CHILD}_pid"] = children[LITESTREAM_CHILD].pid
        _log(f"started litestream pid={state[f'{LITESTREAM_CHILD}_pid']}")
        return True

    try:
        for name in tracked:
            try:
                children[name] = _spawn(name)
            except Exception as exc:
                if name != LITESTREAM_CHILD:
                    raise
                # OSError: exec failed; ReplicationRefusal: the binary vanished between session start and spawn.
                code = "litestream_unavailable" if isinstance(exc, OSError) else _refusal_code(exc)
                if code is None:
                    raise
                lease.abandon()
                write_last_error(exc, state_dir, code=code, data_dir=str(preflight.data_dir))
                _log(f"litestream failed to start ({repl_cfg.litestream_bin}): {type(exc).__name__}: {exc}")
                return 0
            state[f"{name}_pid"] = children[name].pid
        write_supervisor_state(state_dir, state)
        _log(f"started gateway pid={children['gateway'].pid} web pid={children['web'].pid}")
        if run_litestream:
            _log(f"started litestream pid={children[LITESTREAM_CHILD].pid}")

        supervisor_started_local = datetime.now()
        last_completed_schedule_key: str | None = prior.get("last_completed_schedule_key")
        backup_retry_after = 0.0
        backup_job: Future | None = None
        backup_job_key: str | None = None
        next_housekeeping = 0.0
        next_health_probe = 0.0
        outage_reason: str | None = None  # why writes are paused by the writer lease (expired, or renewed and unchecked)
        overlay = {"reason": None, "before": "starting", "before_reason": None}  # the degraded_reason this loop set,
        # and the status and reason under it
        port_waits: dict[str, str] = {}  # web/gateway not restarted while another process holds its port: why

        def _show_degraded(reasons: list[str]) -> None:
            """``degraded`` with ``reasons`` while there are any, else back to the status from before."""
            reason = "; ".join(reasons) or None
            if reason == overlay["reason"]:
                return
            if reason is not None:
                if overlay["reason"] is None:
                    overlay["before"], overlay["before_reason"] = state["status"], state.get("degraded_reason")
                state["status"] = "degraded"
                state["degraded_reason"] = reason
            elif state.get("degraded_reason") == overlay["reason"]:
                state["status"] = overlay["before"]
                state["degraded_reason"] = overlay["before_reason"]
            overlay["reason"] = reason
            write_supervisor_state(state_dir, state)

        def _restart(name: str) -> None:
            """Start web or gateway again, once its port is free. The previous child's whole process group is gone by
            now (``GuardedChild``), so a holder is another process: named in ``status``, never signalled."""
            busy = _ports_in_use(config, (name,))
            if busy:
                if name not in port_waits:
                    _log(f"not restarting {name}: {busy[0]}")
                port_waits[name] = f"{busy[0]}; {name} starts again once it is free"
                children.pop(name, None)
                state[f"{name}_pid"] = None
                return
            port_waits.pop(name, None)
            children[name] = _spawn(name)
            state[f"{name}_pid"] = children[name].pid
            _log(f"started {name} pid={children[name].pid}")

        if guard is not None:
            guard.start()
        if worker is not None:
            worker.start()
        if probe is not None:
            probe.start()

        while True:
            if stop.is_set():
                _log("stop requested; terminating children")
                if worker is not None:
                    worker.stop()
                _terminate_children(_take_children(CHILD_NAMES))
                # Litestream must stop writing before the lease is released: the final flush + release follow it.
                _terminate_children(_take_children((LITESTREAM_CHILD,)))
                if guard is not None:
                    guard.stop()
                backup_pool.shutdown(wait=True)  # a running backup reads the ledger; the final flush follows it
                if backup_job is not None:
                    _record_backup_outcome(state, backup_job, backup_job_key)
                if lease.held:
                    try:
                        flushed = lease.release()
                        _log(f"final flush and lease release: {flushed!r}")
                    except Exception as exc:
                        write_last_error(
                            exc,
                            state_dir,
                            code=_refusal_code(exc) or "release_failed",
                            data_dir=str(preflight.data_dir),
                        )
                        _log(f"final flush/release failed: {type(exc).__name__}: {exc}")
                state["status"] = "stopped"
                _clear_child_pids()
                write_supervisor_state(state_dir, state)
                return 0

            for name in tracked:
                proc = children.get(name)  # litestream is absent while the lease is expired
                tracker = trackers[name]
                if proc is None or tracker.tripped or proc.poll() is None:
                    continue
                _log(f"{name} exited with code {proc.returncode}")
                should_restart, backoff = handle_child_exit(state, tracker, time.monotonic())
                state["last_exit"] = {
                    "child": name,
                    "code": proc.returncode,
                    "at": datetime.now(timezone.utc).isoformat(),
                }
                if should_restart:
                    write_supervisor_state(state_dir, state)
                    if stop.wait(backoff):
                        break
                    if name == LITESTREAM_CHILD:
                        with children_lock:
                            if children.get(name) is proc:
                                del children[name]
                        state[f"{name}_pid"] = None
                        _start_litestream()  # not while the lease is past its local deadline
                    else:
                        _restart(name)
                    write_supervisor_state(state_dir, state)
                else:
                    state[f"{name}_pid"] = None
                    write_supervisor_state(state_dir, state)
                    write_last_error(
                        RuntimeError(state["degraded_reason"]),
                        state_dir,
                        code="child_crash_loop",
                        data_dir=str(preflight.data_dir),
                    )
                    _log(f"circuit breaker tripped: {state['degraded_reason']}")

            if probe is not None and probe.reachable:
                _terminate_children(_take_children())
                state["status"] = "starting"
                state["degraded_reason"] = None
                _clear_child_pids()
                write_supervisor_state(state_dir, state)
                return _RECLAIM

            lease_reasons: list[str] = []
            if worker is not None:
                if worker.loss is not None:
                    exc = worker.loss
                    code = _refusal_code(exc)
                    lease.held = False  # lost: nothing left to release
                    _log(f"writer lease lost ({code}): {exc}; terminating children")
                    _terminate_children(_take_children())
                    state["status"] = "stopped"
                    _clear_child_pids()
                    write_supervisor_state(state_dir, state)
                    write_last_error(exc, state_dir, code=code, data_dir=str(preflight.data_dir))
                    return 0
                # The guard stops Litestream on the clock; this only reports it (and never waits on it).
                lapsed = not session.lease_live()
                if lapsed and outage_reason is None:
                    outage_reason = (
                        "writer lease expired: the replica could not be reached to renew it "
                        f"({worker.last_failure or 'the replica has not answered the heartbeat in time'}); "
                        "serving reads only, writes resume by themselves once the replica answers"
                    )
                    state[f"{LITESTREAM_CHILD}_pid"] = None
                    _log(f"{outage_reason}; litestream stopped by the lease guard, retrying the lease")
                elif not lapsed and outage_reason is not None:
                    outage_reason = None
                    _log("writer lease renewed (no other writer claimed it); writes resume")
                lease_reasons = [reason for reason in (outage_reason, *faults.reasons()) if reason]
                if not lapsed and not trackers[LITESTREAM_CHILD].tripped and _start_litestream():
                    write_supervisor_state(state_dir, state)  # after a renewal, once the old one is gone
                if worker.credentials_refreshed.is_set():
                    worker.credentials_refreshed.clear()
                    stale = {} if trackers[LITESTREAM_CHILD].tripped else _take_children((LITESTREAM_CHILD,))
                    if stale:
                        _log("credentials refreshed; restarting litestream only")
                        _terminate_children(stale)
                        state[f"{LITESTREAM_CHILD}_pid"] = None
                        _start_litestream()
                        write_supervisor_state(state_dir, state)

            for name in list(port_waits):
                _restart(name)
                if name not in port_waits:
                    write_supervisor_state(state_dir, state)
            _show_degraded([*lease_reasons, *port_waits.values()])

            now_mono = time.monotonic()
            if state["status"] == "starting" and now_mono >= next_health_probe:
                next_health_probe = now_mono + 1.0
                # Only the current children answering: a port answered by anything else is not this program serving.
                if (
                    all(name in children and child_listens(children[name].pid, int(config[f"{name}_port"]))[0]
                        for name in CHILD_NAMES)
                    and http_ok(web_health_url(web_port))
                    and http_ok(gateway_health_url(gateway_port))
                ):
                    state["status"] = "healthy"
                    write_supervisor_state(state_dir, state)
                    _log("web and gateway healthy")

            if now_mono >= next_housekeeping:
                next_housekeeping = now_mono + 2.0
                for log_name in (
                    "gateway.log",
                    "web.log",
                    "litestream.log",
                    "supervisor.log",
                    "launchd.out.log",
                    "launchd.err.log",
                ):
                    rotate_log_if_needed(logs_dir / log_name)

                if backup_job is not None and backup_job.done():
                    if _record_backup_outcome(state, backup_job, backup_job_key):
                        last_completed_schedule_key = backup_job_key
                    else:
                        backup_retry_after = now_mono + BACKUP_RETRY_SECONDS
                    write_supervisor_state(state_dir, state)
                    backup_job = None

                backup_at = read_json(state_dir / "config.json") or {}
                hour, minute = _parse_backup_at(backup_at.get("backup_at", DEFAULT_BACKUP_AT))
                now_local = datetime.now()
                target_local = now_local.replace(hour=hour, minute=minute, second=0, microsecond=0)
                schedule_key = f"{now_local.date().isoformat()}@{hour:02d}:{minute:02d}"
                if (
                    backup_job is None
                    and not offline_readonly
                    and now_mono >= backup_retry_after
                    and should_run_scheduled_backup(
                        now_local=now_local,
                        target_local=target_local,
                        schedule_key=schedule_key,
                        last_completed_schedule_key=last_completed_schedule_key,
                        last_backup_at=state.get("last_backup_at"),
                        supervisor_started_local=supervisor_started_local,
                    )
                ):
                    # Off the loop: the backup's export and verify must not delay health probes.
                    backup_job = backup_pool.submit(run_scheduled_backup, preflight)
                    backup_job_key = schedule_key

            stop.wait(0.5)
    finally:
        if worker is not None:
            worker.stop()
        if probe is not None:
            probe.stop()
        if guard is not None:
            guard.stop()
        _terminate_children(_take_children())
        backup_pool.shutdown(wait=True)
