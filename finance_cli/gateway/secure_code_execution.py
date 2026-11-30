"""Hardened code-execution integration for the finance gateway."""

from __future__ import annotations

import os
from pathlib import Path
import tempfile
import threading
from typing import Any, Callable, Dict

from agent_gateway.code_execution import (
    CodeExecutionBundle,
    CodeExecutionConfig,
    DockerBackend,
    ExecutionBackend,
    ExecutionHandle,
    OnOutputChunk,
    build_code_execution,
    make_code_execute_tool_def,
    strip_code_execute_base64_hook,
)
from agent_gateway.tool_result_spill import SpillBudget, SpillCapabilities, SpillSink

# Per-session cap on total spilled tool-result bytes and per-file cap. Spill
# content is data the model already received a tool result for (and that the
# session event log already records in full); the caps exist to bound host-disk
# use of a runaway session, not to gate sensitivity. Worst-case steady-state
# disk is ~(concurrent sessions x SPILL_SESSION_BUDGET_BYTES) until the
# session-TTL cleanup rmtrees the work dir. Kill-switch:
# AGENT_GATEWAY_SPILL_TRUNCATED_TOOL_RESULTS=0.
SPILL_SESSION_BUDGET_BYTES = 128 * 1024 * 1024
SPILL_MAX_FILE_BYTES = 32 * 1024 * 1024

__all__ = [
    "CodeExecutionBundle",
    "CodeExecutionConfig",
    "DockerBackend",
    "ExecutionBackend",
    "ExecutionHandle",
    "OnOutputChunk",
    "SECURE_DOCKER_HARDENING_FLAGS",
    "SPILL_MAX_FILE_BYTES",
    "SPILL_SESSION_BUDGET_BYTES",
    "SecureDockerBackend",
    "build_code_execution",
    "build_secure_code_execution",
    "build_secure_docker_run_command",
    "build_spill_sink",
    "inject_secure_docker_create_flags",
    "make_code_execute_tool_def",
    "strip_code_execute_base64_hook",
]

SECURE_DOCKER_HARDENING_FLAGS: tuple[str, ...] = (
    "--cap-drop",
    "ALL",
    "--security-opt",
    "no-new-privileges",
    "--read-only",
    "--tmpfs",
    "/tmp:rw,noexec,nosuid,size=64m",
)

def build_spill_sink(
    ensure_work_dir: Any,
    *,
    budget_bytes: int = SPILL_SESSION_BUDGET_BYTES,
    max_file_bytes: int = SPILL_MAX_FILE_BYTES,
) -> SpillSink:
    """Build the tool-result spill sink for a session's code-execution work dir."""
    return SpillSink(
        root_provider=ensure_work_dir,
        capabilities=SpillCapabilities(code_execute=True, spill_read=True),
        budget=SpillBudget(max_bytes=budget_bytes),
        max_file_bytes=max_file_bytes,
    )


def inject_secure_docker_create_flags(args: tuple[str, ...] | list[str]) -> tuple[str, ...]:
    """Ensure `docker create` / `docker run` invocations carry sandbox hardening flags."""
    seq = list(args)
    if not seq or seq[0] not in {"create", "run"}:
        return tuple(seq)
    if "--cap-drop" in seq and "--read-only" in seq:
        return tuple(seq)
    insert_idx = 1
    for idx, token in enumerate(seq):
        if token == "--network" and idx + 1 < len(seq):
            insert_idx = idx + 2
            break
    hardened = seq[:insert_idx] + list(SECURE_DOCKER_HARDENING_FLAGS) + seq[insert_idx:]
    return tuple(hardened)


def build_secure_docker_run_command(
    *,
    image: str,
    work_dir_path: Path,
    script_name: str,
    env_args: list[str],
) -> list[str]:
    """Build the hardened `docker run` command used for code execution."""
    command = [
        "docker",
        "run",
        "-d",
        "--network",
        "none",
        *SECURE_DOCKER_HARDENING_FLAGS,
        "--memory",
        "512m",
        "--cpus",
        "1.0",
        "--pids-limit",
        "128",
        "-v",
        f"{work_dir_path}:/workspace:rw",
        "-w",
        "/workspace",
        "-e",
        "PYTHONUNBUFFERED=1",
        "-e",
        "MPLCONFIGDIR=/workspace/.code_execute_cache/mplconfig",
        "-e",
        "XDG_CACHE_HOME=/workspace/.code_execute_cache/xdg",
    ]
    command.extend(env_args)
    command.extend(
        [
            image,
            "python3",
            "-u",
            f"/workspace/{script_name}",
        ]
    )
    return command


_ORIGINAL_DOCKER_MAKE_RUNNER = DockerBackend._make_runner
_ORIGINAL_DOCKER_EXEC_METHOD = DockerBackend._docker_exec
_DOCKER_MODULE_GLOBALS = _ORIGINAL_DOCKER_EXEC_METHOD.__globals__
_ORIGINAL_MODULE_DOCKER_EXEC = _DOCKER_MODULE_GLOBALS.get("_docker_exec")

if callable(_ORIGINAL_MODULE_DOCKER_EXEC) and not getattr(
    _ORIGINAL_MODULE_DOCKER_EXEC, "_finance_hardened", False
):
    async def _hardened_module_docker_exec(*args: str, check: bool = True) -> tuple[int, str, str]:
        hardened_args = inject_secure_docker_create_flags(args)
        return await _ORIGINAL_MODULE_DOCKER_EXEC(*hardened_args, check=check)

    _hardened_module_docker_exec._finance_hardened = True  # type: ignore[attr-defined]
    _DOCKER_MODULE_GLOBALS["_docker_exec"] = _hardened_module_docker_exec


class SecureDockerBackend(DockerBackend):
    """Docker backend with explicit sandbox hardening flags."""

    def _make_runner(self, work_dir: str) -> Any:
        runner = _ORIGINAL_DOCKER_MAKE_RUNNER(self, work_dir)
        original_launch: Any = getattr(runner, "_launch", None)
        if callable(original_launch) and not getattr(original_launch, "_finance_hardened", False):
            async def _hardened_launch(env: Dict[str, str]):
                current_exec: Any = _DOCKER_MODULE_GLOBALS.get("_docker_exec")
                if callable(current_exec) and not getattr(current_exec, "_finance_hardened", False):
                    async def _wrapped_exec(*args: str, check: bool = True):
                        return await current_exec(*inject_secure_docker_create_flags(args), check=check)
                    _wrapped_exec._finance_hardened = True  # type: ignore[attr-defined]
                    _DOCKER_MODULE_GLOBALS["_docker_exec"] = _wrapped_exec
                return await original_launch(env)
            _hardened_launch._finance_hardened = True  # type: ignore[attr-defined]
            runner._launch = _hardened_launch
        return runner

    async def _docker_exec(self, *args: str, check: bool = True) -> tuple[int, str, str]:
        hardened_args = inject_secure_docker_create_flags(args)
        return await _ORIGINAL_DOCKER_EXEC_METHOD(self, *hardened_args, check=check)


DockerBackend._make_runner = SecureDockerBackend._make_runner  # type: ignore[method-assign]
DockerBackend._docker_exec = SecureDockerBackend._docker_exec  # type: ignore[method-assign]
def _ensure_session_code_execution_attrs(session: Any) -> None:
    if not hasattr(session, "code_execution_work_dir"):
        session.code_execution_work_dir = None
    if not hasattr(session, "code_execution_kernels") or session.code_execution_kernels is None:
        session.code_execution_kernels = {}
    if not hasattr(session, "code_execution_frame_reader"):
        session.code_execution_frame_reader = None
    if not hasattr(session, "user_id"):
        session.user_id = "0"
    if not hasattr(session, "user_email"):
        session.user_email = None
    if not hasattr(session, "risk_user_id"):
        session.risk_user_id = 0
    if not hasattr(session, "session_id"):
        session.session_id = "sess-code-exec"


def build_secure_code_execution(
    session: Any,
    config: CodeExecutionConfig | None = None,
    *,
    job_runner: Callable[[], Any] | None = None,
) -> CodeExecutionBundle:
    """Create code-execution tools for the session's one kernel at `config.placement`."""
    cfg = config or CodeExecutionConfig()
    _ensure_session_code_execution_attrs(session)

    bundle = build_code_execution(
        session,
        config=cfg,
        job_runner=job_runner,
    )

    work_dir_lock = threading.Lock()

    def _ensure_code_execution_work_dir() -> str:
        with work_dir_lock:
            if not session.code_execution_work_dir:
                session.code_execution_work_dir = tempfile.mkdtemp(
                    prefix=cfg.work_dir_prefix,
                    dir=cfg.work_dir_root,
                )
            else:
                os.makedirs(session.code_execution_work_dir, exist_ok=True)
            return session.code_execution_work_dir
    bundle.ensure_work_dir = _ensure_code_execution_work_dir
    original_code_execute = bundle.handlers["code_execute"]

    async def _wrapped_code_execute(tool_input: Dict[str, Any], **kwargs: Any):
        _ensure_code_execution_work_dir()
        return await original_code_execute(tool_input, **kwargs)

    bundle.handlers["code_execute"] = _wrapped_code_execute

    # Only the Docker placement is sandboxed; host-kernel code asks a human.
    sandboxed = cfg.placement == "docker"

    def _needs_approval(
        tool_name: str,
        tool_input: Dict[str, Any] | None = None,
        qualifier: str = "",
    ) -> bool:
        del tool_input, qualifier
        return tool_name == "code_execute" and not sandboxed

    bundle.needs_approval = _needs_approval  # type: ignore[attr-defined]
    return bundle
