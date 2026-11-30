"""Run a command that must never outlive its parent (nor, with ``--lease-file``, the writer lease).

Usage: ``python -m finance_cli.local_runtime.parent_guard --parent-pid <pid> [--lease-file <replication.json>
--stop-after <seconds>] -- <cmd...>``

The supervisor launches web, gateway and ``litestream replicate`` through this guard. After ``kill -9`` of the
supervisor they would be reparented and keep running past lease expiry (web and gateway with ledger connections opened
under the lease, Litestream writing the replica), so the guard watches ``os.getppid()`` and terminates the child once
the original parent is gone. The guard itself is ended the other way round: the supervisor starts it as the leader of
a process group its child inherits and kills that group once the guard is gone, however it ended
(``supervisor.GuardedChild``).

For Litestream it is also a dead-man's switch: a stopped supervisor (SIGSTOP, a debugger, a stalled thread) is still
its parent, so the guard itself kills the child (SIGKILL: no shutdown sync to the replica) once the wall clock passes
the recorded local write deadline (``lease_expires_at`` in ``replication.json``, renewed by the supervisor's
heartbeat) plus ``--stop-after`` seconds, which the supervisor sets to end before the replica-side expiry. A missing
or unreadable deadline counts as passed. Stdlib only: it must start under a minimal environment.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Sequence

POLL_SECONDS = 0.1
TERM_GRACE_SECONDS = 5.0

_received: list[int] = []


def _on_signal(signum: int, _frame: object) -> None:
    _received.append(signum)


def _exit_code(returncode: int) -> int:
    return 128 - returncode if returncode < 0 else returncode


def lease_deadline_passed(lease_file: Path, stop_after: float, now: datetime | None = None) -> bool:
    """True once the wall clock is past ``lease_expires_at`` in ``lease_file`` plus ``stop_after`` seconds, or when the
    deadline cannot be read."""
    try:
        recorded = json.loads(lease_file.read_text(encoding="utf-8"))
        deadline = datetime.fromisoformat(str(recorded.get("lease_expires_at")))
    except (OSError, ValueError, AttributeError):
        return True
    if deadline.tzinfo is None:
        deadline = deadline.replace(tzinfo=timezone.utc)
    return (now or datetime.now(timezone.utc)) >= deadline + timedelta(seconds=stop_after)


def _stop_child(child: subprocess.Popen, grace: float, sig: int = signal.SIGTERM) -> None:
    """Signal the child, wait up to ``grace``, then kill it; a second stop signal from the parent kills it at once
    (the supervisor sends one when Litestream must be gone before the replica-side lease expires)."""
    if child.poll() is None:
        try:
            child.send_signal(sig)
        except OSError:
            pass
    deadline = time.monotonic() + grace
    while child.poll() is None and time.monotonic() < deadline and len(_received) < 2:
        time.sleep(0.05)
    if child.poll() is None:
        try:
            child.kill()
        except OSError:
            pass
    child.wait()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="parent_guard", description=__doc__.splitlines()[0])
    parser.add_argument("--parent-pid", type=int, required=True)
    parser.add_argument("--lease-file", type=Path, default=None)
    parser.add_argument("--stop-after", type=float, default=0.0)
    parser.add_argument("cmd", nargs=argparse.REMAINDER)
    args = parser.parse_args(list(sys.argv[1:] if argv is None else argv))
    cmd = list(args.cmd)
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
    if not cmd:
        parser.error("missing command after --")

    # Install before spawning so a signal in the spawn window is forwarded rather than orphaning the child.
    previous = {sig: signal.signal(sig, _on_signal) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        try:
            child = subprocess.Popen(cmd)
        except OSError as exc:
            print(f"parent_guard: failed to start {cmd[0]}: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
            return 127

        while True:
            if _received:
                _stop_child(child, TERM_GRACE_SECONDS, _received[0])
                return _exit_code(child.returncode)
            try:
                child.wait(timeout=POLL_SECONDS)
            except subprocess.TimeoutExpired:
                pass
            if child.returncode is not None:
                return _exit_code(child.returncode)
            if os.getppid() != args.parent_pid:
                _stop_child(child, TERM_GRACE_SECONDS)
                print(f"parent_guard: parent {args.parent_pid} gone; terminated {cmd[0]}", file=sys.stderr, flush=True)
                return 0
            if args.lease_file is not None and lease_deadline_passed(args.lease_file, args.stop_after):
                child.kill()
                child.wait()
                print(
                    f"parent_guard: the writer lease recorded in {args.lease_file} lapsed without the supervisor "
                    f"stopping {cmd[0]}; killed it",
                    file=sys.stderr,
                    flush=True,
                )
                return 0
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


if __name__ == "__main__":
    sys.exit(main())
