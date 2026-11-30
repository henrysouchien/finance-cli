from __future__ import annotations

import asyncio
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

from agent_gateway.code_execution import CodeExecutionConfig, cleanup_code_execution

from finance_cli.gateway.code_exec_preamble import ADVISORY_SYSPATH_PROLOGUE, FINANCE_PRELUDE
from finance_cli.gateway.secure_code_execution import build_secure_code_execution
from finance_cli.gateway.socket_bridge import build_client_module_source


def test_code_execution_preamble_prepends_app() -> None:
    assert FINANCE_PRELUDE.startswith(ADVISORY_SYSPATH_PROLOGUE)

    script = (
        "import sys\n"
        "sys.path.insert(0, '/workspace')\n"
        "sys.path.append('/app')\n"
        f"{ADVISORY_SYSPATH_PROLOGUE}"
        "print(sys.path[0])\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr or result.stdout
    assert result.stdout.strip() == "/app"


def test_finance_prelude_binds_finance_client_in_local_kernel_cell(tmp_path: Path) -> None:
    session = SimpleNamespace(code_execution_work_dir=None, owner_user_id="1")
    bundle = build_secure_code_execution(
        session,
        CodeExecutionConfig(
            placement="local",
            preamble_suffix=FINANCE_PRELUDE,
            work_dir_root=str(tmp_path),
        ),
    )
    work_dir = Path(bundle.ensure_work_dir())
    (work_dir / "finance_client.py").write_text(build_client_module_source(), encoding="utf-8")

    async def _run() -> tuple[dict, dict | None]:
        try:
            return await bundle.handlers["code_execute"](
                {"code": "print(type(_finance).__name__, 'npf' in globals())"},
                tool_ctx=SimpleNamespace(
                    resolved_qualifier="kernel",
                    tool_call_id="tc_prelude",
                    emit=lambda _event: None,
                ),
            )
        finally:
            await cleanup_code_execution(session)

    result, error = asyncio.run(_run())

    assert error is None, error
    assert result["stdout"].strip() == "FinanceClient True", result
