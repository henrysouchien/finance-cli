from __future__ import annotations

import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

from agent_gateway.code_execution import CodeExecutionConfig
from agent_gateway.tool_result_compaction import compact_model_tool_result_entry

from finance_cli.gateway import secure_code_execution as secure_code_execution_module
from finance_cli.gateway.secure_code_execution import (
    SPILL_MAX_FILE_BYTES,
    SPILL_SESSION_BUDGET_BYTES,
    SecureDockerBackend,
    build_secure_code_execution,
    build_secure_docker_run_command,
    build_spill_sink,
)

_TEST_LOGGER = logging.getLogger("test_secure_code_execution")


def _make_spill_bundle(tmp_path: Path):
    session = SimpleNamespace(code_execution_work_dir=None, owner_user_id="1")
    bundle = build_secure_code_execution(
        session,
        CodeExecutionConfig(
            placement="docker",
            docker_image="finance-cli-code-exec:test",
            work_dir_root=str(tmp_path),
            work_dir_prefix="cashnerd-code-",
        ),
    )
    return session, bundle


def _oversized_json_content(chars: int) -> str:
    content = json.dumps({"data": "x" * chars})
    assert len(content) > 60_000
    return content


def _compact(entry: dict, sink) -> tuple[dict, dict]:
    return compact_model_tool_result_entry(
        entry,
        tool_name="txn_search",
        spill_sink=sink,
        log_session_id="sess-test",
        logger=_TEST_LOGGER,
    )


def _plain_preview(entry: dict) -> str:
    live, durable = compact_model_tool_result_entry(
        dict(entry),
        tool_name="txn_search",
        spill_sink=None,
        log_session_id="sess-test",
        logger=_TEST_LOGGER,
    )
    assert live is durable
    return live["content"]


def test_secure_docker_run_command_enforces_sandbox_flags(tmp_path: Path) -> None:
    command = build_secure_docker_run_command(
        image="finance-cli-code-exec:test",
        work_dir_path=tmp_path,
        script_name="_code_execute.py",
        env_args=["-e", "PYTHONPATH=/app"],
    )

    assert command[:3] == ["docker", "run", "-d"]
    assert _option_value(command, "--network") == "none"
    assert _option_value(command, "--cap-drop") == "ALL"
    assert _option_value(command, "--security-opt") == "no-new-privileges"
    assert "--read-only" in command
    assert _option_value(command, "--tmpfs") == "/tmp:rw,noexec,nosuid,size=64m"
    assert _option_value(command, "--memory") == "512m"
    assert _option_value(command, "--cpus") == "1.0"
    assert _option_value(command, "--pids-limit") == "128"
    assert _option_value(command, "-v") == f"{tmp_path}:/workspace:rw"
    assert _option_value(command, "-w") == "/workspace"
    assert "--privileged" not in command
    assert "seccomp=unconfined" not in command
    assert command[-4:] == [
        "finance-cli-code-exec:test",
        "python3",
        "-u",
        "/workspace/_code_execute.py",
    ]


def test_build_secure_code_execution_uses_secure_docker_backend(tmp_path: Path) -> None:
    session = SimpleNamespace(code_execution_work_dir=None, owner_user_id="1")
    bundle = build_secure_code_execution(
        session,
        CodeExecutionConfig(
            placement="docker",
            docker_image="finance-cli-code-exec:test",
            work_dir_root=str(tmp_path),
            work_dir_prefix="cashnerd-code-",
        ),
    )

    assert bundle.approval_qualifier("code_execute", {"code": "print(1)"}) == "docker"
    assert bundle.needs_approval("code_execute", {"code": "print(1)"}, "docker") is False
    assert bundle.needs_approval("goal_list", {}, "") is False
    assert [tool["name"] for tool in bundle.tool_definitions] == [
        "code_execute",
    ]
    assert "code_execute_status" not in bundle.handlers
    work_dir = bundle.ensure_work_dir()
    assert Path(work_dir).parent == tmp_path
    assert Path(work_dir).name.startswith("cashnerd-code-")
    assert session.code_execution_work_dir == work_dir
    assert bundle.ensure_work_dir() == work_dir


def test_local_placement_code_execute_asks_for_approval(tmp_path: Path) -> None:
    session = SimpleNamespace(code_execution_work_dir=None, owner_user_id="1")
    bundle = build_secure_code_execution(
        session,
        CodeExecutionConfig(placement="local", work_dir_root=str(tmp_path)),
    )

    assert bundle.approval_qualifier("code_execute", {"code": "print(1)"}) == "kernel"
    assert bundle.needs_approval("code_execute", {"code": "print(1)"}, "kernel") is True
    assert bundle.needs_approval("goal_list", {}, "") is False


def test_code_execution_work_dir_is_singleton_under_concurrent_access(
    tmp_path: Path,
    monkeypatch,
) -> None:
    session = SimpleNamespace(code_execution_work_dir=None, owner_user_id="1")
    bundle = build_secure_code_execution(
        session,
        CodeExecutionConfig(
            placement="docker",
            docker_image="finance-cli-code-exec:test",
            work_dir_root=str(tmp_path),
            work_dir_prefix="cashnerd-code-",
        ),
    )
    original_mkdtemp = secure_code_execution_module.tempfile.mkdtemp
    created: list[str] = []

    def slow_mkdtemp(*, prefix: str | None = None, dir: str | None = None) -> str:
        time.sleep(0.02)
        path = original_mkdtemp(prefix=prefix, dir=dir)
        created.append(path)
        return path

    monkeypatch.setattr(secure_code_execution_module.tempfile, "mkdtemp", slow_mkdtemp)
    # Half the callers allocate through the spill sink (as the runner does),
    # half through the bundle directly (as guarded code_execute does).
    sink = build_spill_sink(bundle.ensure_work_dir)
    allocators = [sink if index % 2 else bundle.ensure_work_dir for index in range(16)]
    with ThreadPoolExecutor(max_workers=16) as pool:
        work_dirs = list(pool.map(lambda allocate: allocate(), allocators))

    assert len(set(work_dirs)) == 1
    assert created == [work_dirs[0]]
    assert session.code_execution_work_dir == work_dirs[0]


def test_secure_backend_keeps_docker_sandbox_classification() -> None:
    backend = SecureDockerBackend(image="finance-cli-code-exec:test")

    assert backend.name == "docker"
    assert backend.sandboxed is True


def test_build_spill_sink_defaults_match_finance_caps(tmp_path: Path) -> None:
    _session, bundle = _make_spill_bundle(tmp_path)
    sink = build_spill_sink(bundle.ensure_work_dir)

    assert sink.root_provider is bundle.ensure_work_dir
    assert sink.capabilities.code_execute is True
    assert sink.budget.max_bytes == SPILL_SESSION_BUDGET_BYTES
    assert sink.max_file_bytes == SPILL_MAX_FILE_BYTES


def test_spill_sink_writes_oversized_tool_result_into_work_dir(tmp_path: Path) -> None:
    session, bundle = _make_spill_bundle(tmp_path)
    sink = build_spill_sink(bundle.ensure_work_dir)
    content = _oversized_json_content(80_000)
    entry = {"type": "tool_result", "tool_use_id": "tu_1", "content": content}

    live, durable = _compact(entry, sink)

    work_dir = Path(session.code_execution_work_dir)
    spill_files = [path for path in work_dir.iterdir() if path.is_file()]
    assert len(spill_files) == 1
    # 0.15.13 re-serializes JSON payloads, so the file is semantically
    # complete rather than byte-identical.
    assert json.loads(spill_files[0].read_text(encoding="utf-8")) == json.loads(content)

    live_payload = json.loads(live["content"])
    assert live_payload["_runner_truncated"] is True
    assert live_payload["spill_ref"].startswith(f"spill:v1:{spill_files[0].name}:")
    assert live_payload["spill_summary"]["member_count"] == 1

    durable_payload = json.loads(durable["content"])
    assert durable_payload["_runner_truncated"] is True
    assert "spill_ref" not in durable_payload
    assert "spill_summary" not in durable_payload


def test_spill_sink_file_cap_falls_back_to_plain_truncation(tmp_path: Path) -> None:
    session, bundle = _make_spill_bundle(tmp_path)
    sink = build_spill_sink(bundle.ensure_work_dir, max_file_bytes=1024)
    content = _oversized_json_content(80_000)
    entry = {"type": "tool_result", "tool_use_id": "tu_1", "content": content}

    live, durable = _compact(entry, sink)

    work_dir = Path(session.code_execution_work_dir)
    assert [path for path in work_dir.iterdir() if path.is_file()] == []
    assert live is durable
    assert live["content"] == _plain_preview(entry)


def test_spill_budget_rehydrates_across_sinks_and_rejects_when_exhausted(
    tmp_path: Path,
) -> None:
    session, bundle = _make_spill_bundle(tmp_path)
    content = _oversized_json_content(80_000)

    first_sink = build_spill_sink(bundle.ensure_work_dir, budget_bytes=100_000)
    first_entry = {"type": "tool_result", "tool_use_id": "tu_1", "content": content}
    first_live, _ = _compact(first_entry, first_sink)
    assert "spill_ref" in json.loads(first_live["content"])

    # A fresh sink (as each request constructs) must rehydrate the budget from
    # the on-disk spill bytes and reject the next oversized result.
    second_sink = build_spill_sink(bundle.ensure_work_dir, budget_bytes=100_000)
    second_entry = {"type": "tool_result", "tool_use_id": "tu_2", "content": content}
    second_live, second_durable = _compact(second_entry, second_sink)

    work_dir = Path(session.code_execution_work_dir)
    spill_files = [path for path in work_dir.iterdir() if path.is_file()]
    assert len(spill_files) == 1
    assert spill_files[0].name.startswith("txn_search_tu_1")
    assert second_live is second_durable
    assert second_live["content"] == _plain_preview(second_entry)


def test_ensure_work_dir_recreates_stale_directory(tmp_path: Path) -> None:
    session, bundle = _make_spill_bundle(tmp_path)
    stale = tmp_path / "cashnerd-code-stale"
    session.code_execution_work_dir = str(stale)
    assert not stale.exists()

    work_dir = bundle.ensure_work_dir()

    assert work_dir == str(stale)
    assert stale.is_dir()


def test_background_code_execute_registers_task_registry_job(tmp_path: Path) -> None:
    import asyncio

    session = SimpleNamespace(code_execution_work_dir=None, owner_user_id="1")
    registered_jobs: list[dict] = []

    class FakeRunner:
        capability_execution = SimpleNamespace(
            bind=SimpleNamespace(to_json=lambda: {"capability_id": "session.driver"})
        )

        async def _register_background_task(
            self,
            *,
            tool_input: dict,
            handler,
            task_type: str,
            task_id_override: str,
            capability_bind_receipt: dict,
            on_complete=None,
        ):
            result, error = await handler(tool_input)
            assert error is None
            record = {
                "task_id": task_id_override,
                "task_type": task_type,
                "status": "running",
                "result": result,
                "capability_bind_receipt": capability_bind_receipt,
                "on_complete": on_complete,
            }
            registered_jobs.append(record)
            return {"status": "running", "task_id": task_id_override}, None

        def _annotate_result(self, result: dict, *, tool_name: str) -> dict:
            return {**result, "_tool_name": tool_name}

        def _compact_model_tool_result_entry(
            self, entry: dict, *, tool_name: str, max_chars: int
        ) -> tuple[dict, dict]:
            del tool_name, max_chars
            return entry, entry

    runner = FakeRunner()
    bundle = build_secure_code_execution(
        session,
        CodeExecutionConfig(
            placement="local",
            work_dir_root=str(tmp_path),
            work_dir_prefix="cashnerd-code-",
        ),
        job_runner=lambda: runner,
    )
    tool_ctx = SimpleNamespace(resolved_qualifier="kernel", tool_call_id="tc_bg_1")
    result, error = asyncio.run(
        bundle.handlers["code_execute"](
            {"code": "print(6 * 7)", "background": True},
            tool_ctx=tool_ctx,
        )
    )
    assert error is None
    assert result is not None
    assert result["status"] == "running"
    assert result["task_id"].startswith("ce_")
    assert result["backend"] == "kernel"
    assert len(registered_jobs) == 1
    assert registered_jobs[0]["task_id"] == result["task_id"]
    assert registered_jobs[0]["task_type"] == "code"
    assert "42" in registered_jobs[0]["result"]["stdout"]


def test_secure_docker_backend_and_bundle_pass_hardening_flags_to_docker_create(
    tmp_path: Path,
    monkeypatch,
) -> None:
    import asyncio
    from finance_cli.gateway.secure_code_execution import DockerBackend, SecureDockerBackend

    captured_commands: list[tuple[str, ...]] = []

    class DummyStream:
        def __init__(self, data: bytes = b"") -> None:
            self._data = data
            self._read = False

        async def read(self, _n: int = -1) -> bytes:
            if self._read:
                return b""
            self._read = True
            return self._data

        def close(self) -> None:
            pass

        async def wait_closed(self) -> None:
            pass

    class DummyProcess:
        def __init__(self, stdout_bytes: bytes = b"container-hardened-123\n") -> None:
            self.stdin = DummyStream()
            self.stdout = DummyStream(stdout_bytes)
            self.stderr = DummyStream(b"")
            self.returncode = 0
            self.pid = 424242

        async def communicate(self) -> tuple[bytes, bytes]:
            return b"container-hardened-123\n", b""

        async def wait(self) -> int:
            return 0

        def kill(self) -> None:
            pass

    async def fake_create_subprocess_exec(*cmd: str, **_kwargs):
        captured_commands.append(tuple(str(part) for part in cmd))
        return DummyProcess()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_create_subprocess_exec)

    # Exercise the real DockerBackend._make_runner -> _launch path used by build_code_execution.
    backend = DockerBackend(image="finance-cli-code-exec:test")
    runner_proc = backend._make_runner(str(tmp_path))
    asyncio.run(runner_proc._launch({"PYTHONUNBUFFERED": "1"}))
    if runner_proc.stderr_task is not None:
        runner_proc.stderr_task.cancel()

    create_cmds = [cmd for cmd in captured_commands if len(cmd) >= 2 and cmd[0] == "docker" and cmd[1] == "create"]
    assert len(create_cmds) == 1
    create_cmd = list(create_cmds[0])
    assert _option_value(create_cmd, "--network") == "none"
    assert _option_value(create_cmd, "--cap-drop") == "ALL"
    assert _option_value(create_cmd, "--security-opt") == "no-new-privileges"
    assert "--read-only" in create_cmd
    assert _option_value(create_cmd, "--tmpfs") == "/tmp:rw,noexec,nosuid,size=64m"

    # Also verify SecureDockerBackend._docker_exec directly.
    captured_commands.clear()
    sec_backend = SecureDockerBackend(image="finance-cli-code-exec:test")
    asyncio.run(sec_backend._docker_exec("create", "--network", "none", "finance-cli-code-exec:test"))
    assert len(captured_commands) == 1
    direct_cmd = list(captured_commands[0])
    assert _option_value(direct_cmd, "--cap-drop") == "ALL"
    assert _option_value(direct_cmd, "--security-opt") == "no-new-privileges"
    assert "--read-only" in direct_cmd
    assert _option_value(direct_cmd, "--tmpfs") == "/tmp:rw,noexec,nosuid,size=64m"

def _option_value(command: list[str], option: str) -> str:
    index = command.index(option)
    return command[index + 1]
