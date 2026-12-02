"""Behavior tests for snapshot-safe imports and the one-shot launch protocol."""
from __future__ import annotations

import json
import os
from pathlib import Path
import select
import signal
import socket
import subprocess
import sys
import sysconfig
import time

import pytest

from infra.user_runtime.warm_start import WarmFailure, spawn_warm


REPO = Path(__file__).resolve().parents[2]
WARM_START = REPO / "infra/user_runtime/warm_start.py"
BOOT = REPO / "infra/user_runtime/user_runtime_boot.py"
PROGRAM = """\
import json
import os
from pathlib import Path
import random
import sys
import import_state

fd = os.environ.get('SECRET_FD') or os.environ.get('CASHNERD_CLAIM_SIGNING_KEY_FD')
if fd is not None:
    with os.fdopen(int(fd), 'rb') as secret_pipe:
        secret = secret_pipe.read().hex()
else:
    secret = None
result = {
    'pid': os.getpid(),
    'argv': sys.argv,
    'cwd': os.getcwd(),
    'path0': sys.path[0],
    'imported': import_state.IMPORTED,
    'new': os.environ.get('LAUNCH_NEW'),
    'dropped': os.environ.get('WARM_ONLY'),
    'secret': secret,
    'stdin': os.read(0, 1).hex(),
    'random': random.getrandbits(128),
}
if len(sys.argv) > 2 and sys.argv[1] == '--output':
    Path(sys.argv[2]).write_text(json.dumps(result))
else:
    print(json.dumps(result), flush=True)
raise SystemExit(int(os.environ.get('PROGRAM_EXIT', '0')))
"""


def _program(tmp_path: Path, imports: str = "IMPORTED = 'cached'\n", *, module: bool = False):
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    cwd = scripts if module else tmp_path / "work"
    cwd.mkdir(exist_ok=True)
    script = scripts / "probe_program.py"
    script.write_text(PROGRAM)
    (scripts / "import_state.py").write_text(imports)
    env = dict(os.environ)
    for key in ("SECRET_FD", "CASHNERD_CLAIM_SIGNING_KEY_FD", "PROGRAM_EXIT", "LAUNCH_NEW"):
        env.pop(key, None)
    env.update(IMPORT_VALUE="before", WARM_ONLY="remove-me", PYTHONDONTWRITEBYTECODE="1")
    target = ["--module", "probe_program"] if module else ["--script", str(script)]
    child = spawn_warm(
        [sys.executable, str(WARM_START), "--cwd", str(cwd), *target, "--preimport", "import_state"],
        cwd=str(cwd), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    return child, script, cwd, env


def _result(child, *, code: int = 0):
    stdout, stderr = child.process.communicate(timeout=15)
    assert child.process.returncode == code, stderr.decode()
    return json.loads(stdout), stderr.decode()


def _launch_fields(logs: str) -> dict[str, str]:
    for line in logs.splitlines():
        fields = dict(part.split("=", 1) for part in line.split() if "=" in part)
        if fields.get("event") == "warm_launch":
            assert fields.get("program")
            return fields
    raise AssertionError(f"missing warm launch event: {logs}")


@pytest.mark.parametrize("module", [False, True], ids=["script", "module"])
def test_warm_launch_applies_environment_argv_cwd_and_secret_pipe(tmp_path: Path, module: bool) -> None:
    child, script, cwd, env = _program(tmp_path, "import os\nIMPORTED = os.environ.get('IMPORT_VALUE')\n", module=module)
    try:
        metadata = child.wait_warm(timeout=10)
        assert isinstance(metadata["warm_ms"], int)
        launch_env = dict(env, LAUNCH_NEW="new-value")
        launch_env.pop("WARM_ONLY")
        args = ["--flag", "a value", "--", "literal"]
        argv = [sys.executable, "-m", "probe_program", *args] if module else [sys.executable, str(script), *args]
        secret = b"claim-key\x00\xff\n"
        child.launch(argv, launch_env, str(cwd), fd_data={"SECRET_FD": secret})
        output, logs = _result(child)
        fields = _launch_fields(logs)
        assert fields["mode"] == "warm"
        assert fields["program"] == ("probe_program" if module else script.name)
        assert output["pid"] == child.process.pid
        assert output["argv"] == [str(script), *args]
        assert output["cwd"] == str(cwd)
        assert output["path0"] == str(script.parent if not module else cwd)
        assert output["imported"] == "before"
        assert output["new"] == "new-value"
        assert output["dropped"] is None
        assert output["secret"] == secret.hex()
        assert output["stdin"] == ""
        with pytest.raises(RuntimeError):
            child.launch(argv, launch_env, str(cwd))
    finally:
        child.abort()


@pytest.mark.parametrize(
    "reader,initial,changed,expected",
    [
        ("os.environ['IMPORT_VALUE']", "before", "after", "after"),
        ("os.environ.get('IMPORT_VALUE')", "before", "after", "after"),
        ("os.getenv('IMPORT_VALUE')", "before", "after", "after"),
        ("'IMPORT_VALUE' in os.environ", "before", None, False),
        ("os.environ.get('IMPORT_VALUE')", None, "", ""),
    ],
    ids=["getitem", "get", "getenv", "contains-removed", "absent-versus-empty"],
)
def test_recorded_environment_difference_execs_same_pid(
    tmp_path: Path, reader: str, initial: str | None, changed: str | None, expected,
) -> None:
    # Set the initial value before spawning, not after the warm import.
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    script = scripts / "probe_program.py"
    script.write_text(PROGRAM)
    (scripts / "import_state.py").write_text(f"import os\nIMPORTED = {reader}\n")
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    if initial is None:
        env.pop("IMPORT_VALUE", None)
    else:
        env["IMPORT_VALUE"] = initial
    child = spawn_warm(
        [sys.executable, str(WARM_START), "--cwd", str(scripts), "--script", str(script), "--preimport", "import_state"],
        cwd=str(scripts), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    try:
        child.wait_warm(timeout=10)
        launch_env = dict(env)
        if changed is None:
            launch_env.pop("IMPORT_VALUE", None)
        else:
            launch_env["IMPORT_VALUE"] = changed
        child.launch([sys.executable, str(script), "new-arg"], launch_env, str(scripts), fd_data={"SECRET_FD": b"cold-secret"})
        output, logs = _result(child)
        assert _launch_fields(logs)["mode"] == "exec"
        assert output["pid"] == child.process.pid
        assert output["imported"] == expected
        assert output["argv"] == [str(script), "new-arg"]
        assert output["secret"] == b"cold-secret".hex()
    finally:
        child.abort()


@pytest.mark.parametrize("reader", ["list(os.environ)", "os.environ.copy()", "os.environ.items()"], ids=["iterate", "copy", "items"])
@pytest.mark.parametrize("changed", [False, True], ids=["matching", "changed"])
def test_general_environment_enumeration_is_wildcard(tmp_path: Path, reader: str, changed: bool) -> None:
    child, script, cwd, env = _program(tmp_path, f"import os\nobserved = {reader}\nIMPORTED = 'copied'\n")
    try:
        child.wait_warm(timeout=10)
        launch_env = dict(env)
        if changed:
            launch_env["UNRELATED_LAUNCH_VALUE"] = "different"
        child.launch([sys.executable, str(script)], launch_env, str(cwd))
        output, logs = _result(child)
        assert _launch_fields(logs)["mode"] == ("exec" if changed else "warm")
        assert output["imported"] == "copied"
    finally:
        child.abort()


@pytest.mark.parametrize("difference", ["cwd", "argv"])
def test_incompatible_target_execs_requested_program(tmp_path: Path, difference: str) -> None:
    child, script, cwd, env = _program(tmp_path)
    try:
        child.wait_warm(timeout=10)
        target = script
        if difference == "argv":
            target = script.with_name("other_program.py")
            target.write_text(PROGRAM.replace("'imported': import_state.IMPORTED", "'imported': 'other-program'"))
        else:
            cwd = tmp_path / "other-cwd"
            cwd.mkdir()
        child.launch([sys.executable, str(target)], env, str(cwd))
        output, logs = _result(child)
        assert _launch_fields(logs)["mode"] == "exec"
        assert output["pid"] == child.process.pid
        assert output["cwd"] == str(cwd)
        assert output["argv"] == [str(target)]
        assert output["imported"] == ("other-program" if difference == "argv" else "cached")
    finally:
        child.abort()


def test_eof_exits_without_running_program(tmp_path: Path) -> None:
    child, _, _, _ = _program(tmp_path)
    try:
        child.wait_warm(timeout=10)
        child.process.stdin.close()
        child.process.stdin = None
        stdout, stderr = child.process.communicate(timeout=10)
        assert child.process.returncode == 0
        assert stdout == b""
        assert b"event=warm_launch" not in stderr
    finally:
        child.abort()


def test_abort_is_idempotent_and_does_not_launch(tmp_path: Path) -> None:
    child, _, _, _ = _program(tmp_path)
    child.wait_warm(timeout=10)
    child.abort()
    child.abort()
    stdout, stderr = child.process.communicate(timeout=10)
    assert child.process.returncode == 0
    assert stdout == b""
    assert b"event=warm_launch" not in stderr


def test_warm_launch_reseeds_snapshot_random_state(tmp_path: Path) -> None:
    values = []
    probes = []
    for index in range(2):
        root = tmp_path / str(index)
        root.mkdir()
        child, script, cwd, env = _program(root, "import random\nrandom.seed(12345)\nIMPORTED = 'seeded'\n")
        try:
            child.wait_warm(timeout=10)
            child.launch([sys.executable, str(script)], env, str(cwd))
            output, logs = _result(child)
            values.append(output["random"])
            fields = dict(part.split("=", 1) for part in logs.split() if "=" in part)
            probes.append(fields["random_probe"])
        finally:
            child.abort()
    assert values[0] != values[1]
    assert probes[0] != probes[1]
    assert all(len(probe) == 8 and int(probe, 16) >= 0 for probe in probes)


def test_program_system_exit_is_preserved(tmp_path: Path) -> None:
    child, script, cwd, env = _program(tmp_path)
    try:
        child.wait_warm(timeout=10)
        child.launch([sys.executable, str(script)], dict(env, PROGRAM_EXIT="7"), str(cwd))
        _, logs = _result(child, code=7)
        assert _launch_fields(logs)["mode"] == "warm"
    finally:
        child.abort()


@pytest.mark.parametrize("failure", ["exit", "timeout"])
def test_readiness_failure_reports_returncode(tmp_path: Path, failure: str) -> None:
    script = tmp_path / "not_ready.py"
    script.write_text("raise SystemExit(9)\n" if failure == "exit" else "import time\ntime.sleep(30)\n")
    child = spawn_warm([sys.executable, str(script)], cwd=str(tmp_path), env=dict(os.environ))
    try:
        with pytest.raises(RuntimeError if failure == "exit" else TimeoutError, match="returncode="):
            child.wait_warm(timeout=2 if failure == "exit" else 0.05)
    finally:
        child.process.terminate()
        child.abort()


def test_preimport_failure_reason_reaches_parent(tmp_path: Path) -> None:
    child = spawn_warm(
        [sys.executable, str(WARM_START), "--cwd", str(tmp_path), "--script", str(tmp_path / "unused.py"),
         "--preimport", "missing_warm_dependency"],
        cwd=str(tmp_path), env=dict(os.environ), stderr=subprocess.DEVNULL,
    )
    try:
        with pytest.raises(RuntimeError, match="ModuleNotFoundError: No module named 'missing_warm_dependency'"):
            child.wait_warm(timeout=10)
        assert child.process.wait(timeout=10) == 1
    finally:
        child.abort()


@pytest.mark.parametrize("mutation,mode,expected", [
    ("unrelated", "warm", "before"),
    ("prefix", "exec", "after"),
    ("case-insensitive-prefix", "exec", "after"),
    ("alias", "exec", "alias-after"),
    ("alias-choice", "exec", "choice-after"),
])
def test_pydantic_settings_copy_tracks_only_its_prefix_and_aliases(
    tmp_path: Path, mutation: str, mode: str, expected: str,
) -> None:
    pytest.importorskip("pydantic_settings")
    imports = """\
from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict
class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix='WARM_TEST_', case_sensitive=False)
    value: str = 'before'
    aliased: str = Field('before', validation_alias='WARM_EXPLICIT_ALIAS')
    choices: str = Field('before', validation_alias=AliasChoices('WARM_CHOICE_A', 'WARM_CHOICE_B'))
IMPORTED = Settings().model_dump()
"""
    child, script, cwd, env = _program(tmp_path, imports)
    try:
        child.wait_warm(timeout=15)
        launch_env = dict(env)
        keys = {
            "unrelated": "WARM_UNRELATED_VALUE",
            "prefix": "WARM_TEST_VALUE",
            "case-insensitive-prefix": "warm_test_value",
            "alias": "WARM_EXPLICIT_ALIAS",
            "alias-choice": "WARM_CHOICE_B",
        }
        launch_env[keys[mutation]] = expected if mutation != "unrelated" else "new"
        child.launch([sys.executable, str(script)], launch_env, str(cwd))
        output, logs = _result(child)
        assert _launch_fields(logs)["mode"] == mode
        field = "aliased" if mutation == "alias" else "choices" if mutation == "alias-choice" else "value"
        assert output["imported"][field] == expected
    finally:
        child.abort()


def test_boot_import_does_not_load_replication_or_aws_sdk() -> None:
    completed = subprocess.run(
        [sys.executable, "-c", "import sys; import infra.user_runtime.user_runtime_boot; "
         "assert 'boto3' not in sys.modules; "
         "assert 'infra.user_runtime.cashnerd_desk_sync' not in sys.modules; "
         "assert 'cashnerd_desk_sync' not in sys.modules"],
        cwd=str(REPO), capture_output=True, text=True, timeout=15,
    )
    assert completed.returncode == 0, completed.stderr


def test_boot_launches_warm_web_with_secret_and_keeps_gateway_cold(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from infra.user_runtime import user_runtime_boot as boot

    child, script, cwd, env = _program(tmp_path)
    web_output = tmp_path / "web.json"
    gateway_output = tmp_path / "gateway.json"
    user_root = tmp_path / "data"
    user_dir = user_root / "users" / "9001"
    user_dir.mkdir(parents=True)
    (user_dir / "finance.db").touch()
    monkeypatch.delenv("USER_DATA_DIR", raising=False)
    bundle = {"storage_id": "9001", "claim_signing": {"key": "claim-key"}}
    monkeypatch.setattr(boot, "verify_credential_bundle_permissions", lambda _: bundle)
    monkeypatch.setattr(boot, "build_boot_env", lambda **_: dict(env))
    monkeypatch.setattr(boot, "_child_commands", lambda *_: [
        ("gateway", [sys.executable, str(script), "--output", str(gateway_output)], cwd),
        ("web", [sys.executable, str(script), "--output", str(web_output)], cwd),
    ])
    real_popen = subprocess.Popen
    cold_children = []

    def record_popen(*args, **kwargs):
        process = real_popen(*args, **kwargs)
        cold_children.append(process)
        return process

    def wait_children(processes):
        # These stand-ins exit immediately; exercise launch routing independently
        # of the production supervisor's first-child-exit termination policy.
        assert set(processes) == {"web", "gateway"}
        return next((code for process in processes.values() if (code := process.wait(timeout=10))), 0)

    monkeypatch.setattr(boot.subprocess, "Popen", record_popen)
    monkeypatch.setattr(boot, "_supervise_children", wait_children)
    try:
        child.wait_warm(timeout=10)
        assert boot.boot_user_runtime(
            bundle_path=tmp_path / "bundle.json", user_data_root=user_root,
            host="127.0.0.1", port=8081, gateway_port=8082, warm_web=child,
        ) == 0
        assert len(cold_children) == 1
        web = json.loads(web_output.read_text())
        gateway = json.loads(gateway_output.read_text())
        assert web["pid"] == child.process.pid
        assert gateway["pid"] == cold_children[0].pid
        assert gateway["pid"] != web["pid"]
        assert web["secret"] == gateway["secret"] == b"claim-key".hex()
        _, logs = child.process.communicate(timeout=10)
        assert _launch_fields(logs.decode())["mode"] == "warm"
    finally:
        child.abort()
        for process in cold_children:
            if process.poll() is None:
                process.kill()
                process.wait()


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _launch_events(stream, programs: set[str], timeout: float) -> dict[str, dict[str, str]]:
    """Fields of the first `event=warm_launch` line for each of `programs`, read from `stream`."""
    deadline = time.monotonic() + timeout
    buffered = b""
    events: dict[str, dict[str, str]] = {}
    while time.monotonic() < deadline:
        readable, _, _ = select.select([stream], [], [], max(0.0, deadline - time.monotonic()))
        if not readable:
            break
        chunk = os.read(stream.fileno(), 65536)
        if not chunk:
            break
        buffered += chunk
        for line in buffered.decode(errors="replace").splitlines():
            fields = dict(part.split("=", 1) for part in line.split() if "=" in part)
            if fields.get("event") == "warm_launch" and fields.get("program") in programs:
                events.setdefault(fields["program"], fields)
        if set(events) == programs:
            return events
    raise AssertionError(f"warm_launch seen for {sorted(events)} of {sorted(programs)}:\n"
                         f"{buffered.decode(errors='replace')[-4000:]}")


def test_boot_warm_entry_launches_web_warm_under_launched_settings(tmp_path: Path) -> None:
    # The warm web child imports server.app under the boot's static settings; the bundle launch then
    # supplies the full user settings. Any import-read key that differs between the two would exec cold.
    user_root = tmp_path / "data"
    user_dir = user_root / "users" / "9001"
    user_dir.mkdir(parents=True)
    (user_dir / "finance.db").touch()
    bundle = tmp_path / "bundle.json"
    bundle.write_text(json.dumps({
        "storage_id": "9001", "claim_signing": {"key": "claim-key"},
        "user": {"key": "test-user-key", "channel": "web", "email": "test@example.invalid", "role": "owner"},
    }))
    bundle.chmod(0o600)
    # Base values the boot overrides for its children: a leak would change what the web import reads.
    env = dict(os.environ, APP_ENV="production", FINANCE_CLI_DISABLE_DOTENV="0")
    ports = ["--host", "127.0.0.1", "--port", str(_free_port()), "--gateway-port", str(_free_port())]
    child = spawn_warm(
        [sys.executable, str(BOOT), "--warm", *ports], cwd=str(REPO), env=env,
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, start_new_session=True,
    )
    try:
        assert isinstance(child.wait_warm(timeout=60)["web"]["warm_ms"], int)
        assert not (user_dir / "gateway").exists()
        child.launch(
            [sys.executable, str(BOOT), "--bundle", str(bundle), *ports, "--user-data-root", str(user_root)],
            env, str(REPO),
        )
        events = _launch_events(child.process.stderr, {"user_runtime_boot.py", "uvicorn"}, 30)
        assert events["user_runtime_boot.py"]["mode"] == "warm", events
        assert events["uvicorn"]["mode"] == "warm", events
    finally:
        # Reap an exited boot first: macOS answers EPERM, not ESRCH, for a group left holding only its zombie leader.
        child.process.poll()
        try:
            os.killpg(child.process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        child.process.wait(timeout=10)
        child.abort()


def test_boot_warm_entry_reports_web_preimport_failure(tmp_path: Path) -> None:
    # The boot pins its web child's PYTHONPATH, so shadow uvicorn through an interpreter whose
    # site path lists the shadow ahead of this environment's packages.
    (tmp_path / "shadow" / "uvicorn").mkdir(parents=True)
    (tmp_path / "shadow" / "uvicorn" / "__init__.py").write_text("raise ImportError('shadowed uvicorn')\n")
    venv = tmp_path / "venv"
    subprocess.run([sys.executable, "-m", "venv", "--without-pip", str(venv)], check=True, timeout=60)
    site_packages = next((venv / "lib").glob("python*/site-packages"))
    (site_packages / "00shadow.pth").write_text(
        f"{tmp_path / 'shadow'}\nimport site; site.addsitedir({sysconfig.get_paths()['purelib']!r})\n"
    )
    child = spawn_warm(
        [str(venv / "bin" / "python"), str(BOOT), "--warm", "--host", "127.0.0.1",
         "--port", str(_free_port()), "--gateway-port", str(_free_port())],
        cwd=str(REPO), env=dict(os.environ), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    try:
        # The web child's own reason crosses the boot's readiness hop unchanged.
        with pytest.raises(WarmFailure) as failure:
            child.wait_warm(timeout=60)
        assert failure.value.reason == "ImportError: shadowed uvicorn"
        assert child.process.wait(timeout=30) == 1
    finally:
        child.abort()


@pytest.mark.parametrize("mode", ["abort", "exec", "warm"])
def test_guard_cleanup_callbacks_and_plain_environment_snapshot(tmp_path: Path, mode: str) -> None:
    entry = tmp_path / "guarded.py"
    marker = tmp_path / "cleanup"
    entry.write_text(
        "import argparse, json, os, sys\n"
        "from pathlib import Path\n"
        f"sys.path.insert(0, {str(REPO)!r})\n"
        "from infra.user_runtime.warm_start import LaunchGuard\n"
        "guard = LaunchGuard([sys.executable, sys.argv[0]], os.getcwd())\n"
        "parser = argparse.ArgumentParser()\n"
        "parser.add_argument('--ready-fd', type=int, required=True)\n"
        "args = parser.parse_args()\n"
        "environment = guard.environment.copy()\n"
        "guard.ready(args.ready_fd, {'warm_ms': 0, 'snapshot_is_dict': type(environment) is dict})\n"
        f"mark = lambda: Path({str(marker)!r}).write_text('cleaned')\n"
        "argv = guard.await_launch(on_abort=mark, on_exec=mark)\n"
        "print(json.dumps({'argv': argv, 'sys_argv': sys.argv, 'pid': os.getpid(), 'started': guard.launch_started}), flush=True)\n"
    )
    env = dict(os.environ)
    child = spawn_warm([sys.executable, str(entry)], cwd=str(tmp_path), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        assert child.wait_warm(timeout=10)["snapshot_is_dict"] is True
        if mode == "abort":
            child.abort()
            stdout, _ = child.process.communicate(timeout=10)
            assert stdout == b""
            assert marker.read_text() == "cleaned"
            assert child.process.returncode == 0
        elif mode == "exec":
            target = tmp_path / "cold.py"
            target.write_text(
                "import json, os\n"
                "from pathlib import Path\n"
                f"print(json.dumps({{'cleaned': Path({str(marker)!r}).is_file(), 'pid': os.getpid()}}))\n"
            )
            child.launch([sys.executable, str(target)], env, str(tmp_path))
            output, logs = _result(child)
            assert output == {"cleaned": True, "pid": child.process.pid}
            assert _launch_fields(logs)["mode"] == "exec"
        else:
            argv = [sys.executable, str(entry), "arbitrary", "--suffix"]
            child.launch(argv, dict(env, UNRELATED_LAUNCH_VALUE="new"), str(tmp_path))
            output, logs = _result(child)
            assert output["argv"] == argv
            assert output["sys_argv"] == argv[1:]
            assert output["pid"] == child.process.pid
            assert output["started"] > 0
            assert not marker.exists()
            assert _launch_fields(logs)["mode"] == "warm"
    finally:
        child.abort()


def test_ready_option_precedes_separator_and_extra_fds_are_inherited(tmp_path: Path) -> None:
    entry = tmp_path / "ready.py"
    entry.write_text(
        "import argparse, json, os\n"
        "parser = argparse.ArgumentParser()\n"
        "parser.add_argument('--ready-fd', type=int, required=True)\n"
        "parser.add_argument('--extra-fd', type=int, required=True)\n"
        "parser.add_argument('remaining', nargs=argparse.REMAINDER)\n"
        "args = parser.parse_args()\n"
        "with os.fdopen(args.ready_fd, 'w') as stream:\n"
        "    stream.write(json.dumps({'remaining': args.remaining, 'extra': os.read(args.extra_fd, 100).decode()}) + '\\n')\n"
        "assert os.read(0, 1) == b''\n"
    )
    read_fd, write_fd = os.pipe()
    try:
        os.write(write_fd, b"passed")
    finally:
        os.close(write_fd)
    try:
        child = spawn_warm(
            [sys.executable, str(entry), "--extra-fd", str(read_fd), "--", "--ready-fd", "forwarded"],
            cwd=str(tmp_path), env=dict(os.environ), extra_pass_fds=(read_fd,),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
    finally:
        os.close(read_fd)
    try:
        metadata = child.wait_warm(timeout=10)
        assert metadata == {"remaining": ["--", "--ready-fd", "forwarded"], "extra": "passed"}
        child.abort()
        _, stderr = child.process.communicate(timeout=10)
        assert child.process.returncode == 0, stderr.decode()
    finally:
        child.abort()


def test_oversized_secret_fails_instead_of_blocking_before_launch(tmp_path: Path) -> None:
    child, script, cwd, env = _program(tmp_path)
    try:
        child.wait_warm(timeout=10)
        child.launch([sys.executable, str(script)], env, str(cwd), fd_data={"SECRET_FD": b"x" * (2 * 1024 * 1024)})
        stdout, _ = child.process.communicate(timeout=10)
        assert child.process.returncode != 0
        assert stdout == b""
    finally:
        child.abort()


@pytest.mark.parametrize("key,mode,expected", [
    ("WARM_CASE_value", "exec", "after"),
    ("warm_case_value", "warm", "before"),
    ("WARM_CASE_UNUSED", "exec", "before"),
])
def test_settings_scope_preserves_case_sensitive_prefix_semantics(
    tmp_path: Path, key: str, mode: str, expected: str,
) -> None:
    pytest.importorskip("pydantic_settings")
    imports = """\
from pydantic_settings import BaseSettings, SettingsConfigDict
class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix='WARM_CASE_', case_sensitive=True)
    value: str = 'before'
IMPORTED = Settings().value
"""
    child, script, cwd, env = _program(tmp_path, imports)
    try:
        child.wait_warm(timeout=15)
        child.launch([sys.executable, str(script)], dict(env, **{key: "after"}), str(cwd))
        output, logs = _result(child)
        assert _launch_fields(logs)["mode"] == mode
        assert output["imported"] == expected
    finally:
        child.abort()
