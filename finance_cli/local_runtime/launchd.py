"""LaunchAgent plist rendering and launchctl wrappers for the local program."""

from __future__ import annotations

import os
import plistlib
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from finance_cli.config import PROJECT_ROOT
from finance_cli.local_runtime.env import get_launchd_plist_path, launchd_label

_DEFAULT_PATH = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"


def render_plist_dict(
    *,
    state_dir: Path,
    data_dir: Path,
    env_file: Path,
    python_executable: str | None = None,
    label: str | None = None,
    throttle_interval: int = 30,
) -> dict[str, Any]:
    """Render the LaunchAgent plist. Contains paths only; secrets live in ``secrets.json``/``.env``."""
    return {
        "Label": label or launchd_label(),
        "ProgramArguments": [
            python_executable or sys.executable,
            "-m",
            "finance_cli.local_runtime.cli",
            "supervise",
        ],
        "WorkingDirectory": str(PROJECT_ROOT),
        "RunAtLoad": True,
        "KeepAlive": {"SuccessfulExit": False},
        "ThrottleInterval": max(int(throttle_interval), 30),
        "EnvironmentVariables": {
            "PATH": os.environ.get("PATH", _DEFAULT_PATH),
            "FINANCE_CLI_DATA_DIR": str(data_dir),
            "FINANCE_CLI_ENV_FILE": str(env_file),
            "CASHNERD_LOCAL_STATE_DIR": str(state_dir),
        },
        "StandardOutPath": str(state_dir / "logs" / "launchd.out.log"),
        "StandardErrorPath": str(state_dir / "logs" / "launchd.err.log"),
    }


def write_plist(
    *,
    state_dir: Path,
    data_dir: Path,
    env_file: Path,
    python_executable: str | None = None,
    label: str | None = None,
    throttle_interval: int = 30,
    plist_path: Path | None = None,
) -> Path:
    plist_path = plist_path or get_launchd_plist_path()
    plist_dict = render_plist_dict(
        state_dir=state_dir,
        data_dir=data_dir,
        env_file=env_file,
        python_executable=python_executable,
        label=label,
        throttle_interval=throttle_interval,
    )
    (state_dir / "logs").mkdir(parents=True, exist_ok=True)
    plist_path.parent.mkdir(parents=True, exist_ok=True)
    plist_path.write_bytes(plistlib.dumps(plist_dict))
    return plist_path


def _launchctl(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["launchctl", *args], capture_output=True, text=True, check=False)


def _domain() -> str:
    return f"gui/{os.getuid()}"


def bootstrap_agent(plist_path: Path, label: str | None = None) -> None:
    """Load the LaunchAgent, replacing any loaded instance.

    ``bootout`` tears the service down asynchronously, so an immediately following
    ``bootstrap`` can transiently fail with ``exit 5: Input/output error`` while launchd
    is still unloading the old job. Retry the bootstrap briefly until the teardown settles.
    """
    _launchctl("bootout", f"{_domain()}/{label or launchd_label()}")  # not-loaded is fine
    result = _launchctl("bootstrap", _domain(), str(plist_path))
    for _ in range(15):
        if result.returncode == 0:
            return
        time.sleep(0.3)
        result = _launchctl("bootstrap", _domain(), str(plist_path))
    detail = (result.stderr or result.stdout or "").strip()
    raise RuntimeError(f"launchctl bootstrap failed (exit {result.returncode}): {detail}")


def bootout_agent(plist_path: Path | None = None, label: str | None = None) -> None:
    result = _launchctl("bootout", f"{_domain()}/{label or launchd_label()}")
    if result.returncode != 0 and plist_path is not None and plist_path.exists():
        _launchctl("bootout", _domain(), str(plist_path))


def agent_status(label: str | None = None) -> dict[str, Any]:
    status: dict[str, Any] = {"loaded": False, "runs": None, "state": None, "last_exit_code": None}
    try:
        result = _launchctl("print", f"{_domain()}/{label or launchd_label()}")
    except OSError:
        return status
    if result.returncode != 0:
        return status
    status["loaded"] = True
    output = result.stdout or ""
    runs = re.search(r"^\s*runs = (\d+)", output, re.MULTILINE)
    state = re.search(r"^\s*state = (.+)$", output, re.MULTILINE)
    last_exit = re.search(r"^\s*last exit code = (.+)$", output, re.MULTILINE)
    if runs:
        status["runs"] = int(runs.group(1))
    if state:
        status["state"] = state.group(1).strip()
    if last_exit:
        status["last_exit_code"] = last_exit.group(1).strip()
    return status
