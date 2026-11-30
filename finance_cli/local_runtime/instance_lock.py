"""``<state_dir>/local.lock``: the one record of which process is a state dir's running supervisor.

The supervisor holds an exclusive ``flock`` on it for its whole life and writes its pid into it once the lock is
taken; the kernel drops the lock when that process dies, however it dies. So the holder named in the file is this
program's supervisor, and a pid recorded anywhere else (``supervisor.json``, ``replication.json``) is it only when it
is that holder: a recorded pid that is alive without the lock is another process that reused the number, possibly
another program's supervisor, and nothing may be signalled or trusted on its account.
"""

from __future__ import annotations

import contextlib
import fcntl
import os
import subprocess
import time
from pathlib import Path
from typing import Iterator

LOCK_FILE = "local.lock"
# ``supervisor_pid`` takes a free lock for an instant to see whether anyone holds it; a taker retries past that.
_ACQUIRE_TRIES = 40
_ACQUIRE_PAUSE_SECONDS = 0.025


def acquire(state_dir: Path, pid: int | None) -> int | None:
    """Take ``local.lock`` and record ``pid`` in it (``None``: a holder that is not a supervisor, recorded as none);
    returns the descriptor to pass to ``release``, or None while another process holds it."""
    fd = os.open(Path(state_dir) / LOCK_FILE, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    for attempt in range(_ACQUIRE_TRIES):
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except BlockingIOError:
            if attempt == _ACQUIRE_TRIES - 1:
                os.close(fd)
                return None
            time.sleep(_ACQUIRE_PAUSE_SECONDS)
    os.ftruncate(fd, 0)
    if pid is not None:
        os.pwrite(fd, f"{pid}\n".encode("ascii"), 0)
    return fd


def release(fd: int) -> None:
    """Clear the recorded holder, then drop the lock."""
    try:
        os.ftruncate(fd, 0)
    finally:
        os.close(fd)


@contextlib.contextmanager
def held(state_dir: Path) -> Iterator[bool]:
    """Hold ``local.lock`` without being a supervisor (an operation that must not run beside one); yields False, holding
    nothing, while a supervisor or another such operation holds it."""
    fd = acquire(state_dir, None)
    try:
        yield fd is not None
    finally:
        if fd is not None:
            release(fd)


def supervisor_pid(state_dir: Path) -> int | None:
    """The pid of the supervisor running for ``state_dir`` (the holder of its ``local.lock``), else None.

    Never leaves the lock held: when it is free the probe takes it for an instant and drops it (``acquire`` retries
    past that). Works from the supervisor itself too: ``flock`` belongs to the open file, so a second open conflicts
    with the supervisor's own.
    """
    path = Path(state_dir) / LOCK_FILE
    try:
        fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
    except FileNotFoundError:
        return None
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            text = os.pread(fd, 32, 0).decode("ascii", "replace").strip()
            return int(text) if text.isdigit() else _unrecorded_holder(path)
        fcntl.flock(fd, fcntl.LOCK_UN)
        return None
    finally:
        os.close(fd)


_UNRECORDED_HOLDERS: dict[Path, int] = {}


def _unrecorded_holder(path: Path) -> int | None:
    """The one other process with ``path`` open, for a lock held with no pid in it.

    A supervisor started before supervisors wrote their pid here holds the lock with the file empty, and the code it
    runs is replaced underneath it (the program runs from the checkout): without this, everything started since would
    see no supervisor, refuse every write and be unable to stop it. Remove once no supervisor older than
    ``acquire`` can be running. Remembered per process while that pid lives: ``lsof`` is too slow for every write's
    lease check.
    """
    known = _UNRECORDED_HOLDERS.get(path)
    if known is not None:
        try:
            os.kill(known, 0)
            return known
        except ProcessLookupError:
            del _UNRECORDED_HOLDERS[path]
        except PermissionError:
            return known
    try:
        out = subprocess.run(["lsof", "-t", "--", str(path)], capture_output=True, text=True, timeout=5).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    others = {int(pid) for pid in out.split() if pid.isdigit()} - {os.getpid()}
    if len(others) != 1:
        return None
    _UNRECORDED_HOLDERS[path] = holder = others.pop()
    return holder
