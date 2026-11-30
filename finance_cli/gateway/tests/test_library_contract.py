"""Library contract tests for the ``ai-agent-gateway`` 0.32 pin.

These tests pin the ``agent_gateway`` and ``hank_model_transport`` surface that
``finance_cli/gateway/`` uses on ``ai-agent-gateway>=0.32.1,<0.33`` (provider
adapters, credential stores, capability execution and billing types live in
``hank_model_transport`` from gateway 0.31) and forbid private
``code_execution`` submodule imports.

Money is integer cents; AI/LLM costs are USD microdollars (``usd6``) --
neither is exercised here: this module only inspects the installed
libraries' import surface and signatures.
"""

from __future__ import annotations

import importlib
import inspect
from dataclasses import fields, is_dataclass
from typing import Any

# ---------------------------------------------------------------------------
# Every (module, symbol) finance_cli/gateway/ imports from agent_gateway and
# hank_model_transport, with the importing module.
# ---------------------------------------------------------------------------

IMPORTED_SYMBOLS: tuple[tuple[str, str, str], ...] = (
    # server.py -- agent_gateway (top level)
    ("agent_gateway", "AgentRunner", "finance_cli/gateway/server.py"),
    ("agent_gateway", "AuthConfig", "finance_cli/gateway/server.py"),
    ("agent_gateway", "CodeExecutionConfig", "finance_cli/gateway/server.py"),
    ("agent_gateway", "EventLog", "finance_cli/gateway/server.py"),
    ("agent_gateway", "MissingUserIdError", "finance_cli/gateway/server.py"),
    ("agent_gateway", "McpClientManager", "finance_cli/gateway/server.py"),
    ("agent_gateway", "NoCredentialError", "finance_cli/gateway/server.py"),
    ("agent_gateway", "ResolverResult", "finance_cli/gateway/server.py"),
    ("agent_gateway", "cleanup_code_execution", "finance_cli/gateway/server.py"),
    ("agent_gateway", "package_health", "finance_cli/gateway/server.py"),
    ("agent_gateway", "strip_code_execute_base64_hook", "finance_cli/gateway/server.py"),
    # server.py -- agent_gateway submodules
    ("agent_gateway.agent_session_log", "slugify", "finance_cli/gateway/server.py"),
    ("agent_gateway.approval_policy", "RunContext", "finance_cli/gateway/server.py"),
    ("agent_gateway.approval_route", "DurableLocalApprovalRoute", "finance_cli/gateway/server.py"),
    ("agent_gateway.approval_route", "NO_APPROVAL_ROUTE", "finance_cli/gateway/server.py"),
    ("agent_gateway.containment_settings", "ContainmentSettings", "finance_cli/gateway/server.py"),
    ("agent_gateway.registry_scope", "NoRegistryScope", "finance_cli/gateway/server.py"),
    ("agent_gateway.runner", "ToolResultContext", "finance_cli/gateway/server.py"),
    ("agent_gateway.server", "ChatRequest", "finance_cli/gateway/server.py"),
    ("agent_gateway.server", "ChatRuntime", "finance_cli/gateway/server.py"),
    ("agent_gateway.server", "GatewayServerConfig", "finance_cli/gateway/server.py"),
    ("agent_gateway.server", "RequestContext", "finance_cli/gateway/server.py"),
    ("agent_gateway.server", "_make_request_approval", "finance_cli/gateway/server.py"),
    ("agent_gateway.server", "create_gateway_app", "finance_cli/gateway/server.py"),
    ("agent_gateway.session", "AuthManager", "finance_cli/gateway/server.py"),
    ("agent_gateway.session", "GatewaySession", "finance_cli/gateway/server.py"),
    ("agent_gateway.session", "session_owner_user_id", "finance_cli/gateway/server.py"),
    ("agent_gateway.tool_dispatcher", "ToolDispatcher", "finance_cli/gateway/server.py"),
    # server.py -- hank_model_transport
    ("hank_model_transport._provider_utils", "resolve_auth_config", "finance_cli/gateway/server.py"),
    ("hank_model_transport.capability_execution", "BoundCapabilityExecution", "finance_cli/gateway/server.py"),
    ("hank_model_transport.capability_execution", "CapabilityExecutionResolver", "finance_cli/gateway/server.py"),
    ("hank_model_transport.capability_execution", "MaterializedCredential", "finance_cli/gateway/server.py"),
    ("hank_model_transport.multi_user.billing", "SessionUsageSummary", "finance_cli/gateway/server.py"),
    ("hank_model_transport.multi_user.billing", "UsageEvent", "finance_cli/gateway/server.py"),
    ("hank_model_transport.providers.base", "INITIAL_MODEL_REGISTRY", "finance_cli/gateway/server.py"),
    ("hank_model_transport.providers.anthropic", "AnthropicProvider", "finance_cli/gateway/server.py"),
    ("hank_model_transport.providers.anthropic_oauth", "ANTHROPIC_DEPLOYMENT_API_KEY_FIELD", "finance_cli/gateway/server.py"),
    ("hank_model_transport.providers.anthropic_oauth", "ANTHROPIC_USER_SCOPE_FIELD", "finance_cli/gateway/server.py"),
    ("hank_model_transport.providers.anthropic_oauth", "enroll_anthropic_setup_token", "finance_cli/gateway/server.py"),
    ("hank_model_transport.providers.anthropic_oauth", "register_anthropic_static_credential", "finance_cli/gateway/server.py"),
    ("hank_model_transport.providers.anthropic_oauth", "resolve_anthropic_auth_store_path", "finance_cli/gateway/server.py"),
    # secure_code_execution.py -- agent_gateway.code_execution & tool_result_spill
    ("agent_gateway.code_execution", "CodeExecutionBundle", "finance_cli/gateway/secure_code_execution.py"),
    ("agent_gateway.code_execution", "CodeExecutionConfig", "finance_cli/gateway/secure_code_execution.py"),
    ("agent_gateway.code_execution", "DockerBackend", "finance_cli/gateway/secure_code_execution.py"),
    ("agent_gateway.code_execution", "ExecutionBackend", "finance_cli/gateway/secure_code_execution.py"),
    ("agent_gateway.code_execution", "ExecutionHandle", "finance_cli/gateway/secure_code_execution.py"),
    ("agent_gateway.code_execution", "OnOutputChunk", "finance_cli/gateway/secure_code_execution.py"),
    ("agent_gateway.code_execution", "build_code_execution", "finance_cli/gateway/secure_code_execution.py"),
    ("agent_gateway.code_execution", "make_code_execute_tool_def", "finance_cli/gateway/secure_code_execution.py"),
    ("agent_gateway.code_execution", "strip_code_execute_base64_hook", "finance_cli/gateway/secure_code_execution.py"),
    ("agent_gateway.tool_result_spill", "SpillBudget", "finance_cli/gateway/secure_code_execution.py"),
    ("agent_gateway.tool_result_spill", "SpillCapabilities", "finance_cli/gateway/secure_code_execution.py"),
    ("agent_gateway.tool_result_spill", "SpillSink", "finance_cli/gateway/secure_code_execution.py"),
    # socket_bridge.py
    ("agent_gateway", "McpClientManager", "finance_cli/gateway/socket_bridge.py"),
    # interceptors.py
    ("agent_gateway.tool_dispatcher", "InterceptContext", "finance_cli/gateway/interceptors.py"),
    ("agent_gateway.tool_dispatcher", "InterceptDecision", "finance_cli/gateway/interceptors.py"),
    ("agent_gateway.tool_dispatcher", "ToolInterceptor", "finance_cli/gateway/interceptors.py"),
    ("hank_model_transport.capability_execution", "ModelCallOperation", "finance_cli/gateway/interceptors.py"),
    ("hank_model_transport.capability_execution", "lookup_model_call_operation", "finance_cli/gateway/interceptors.py"),
    ("hank_model_transport.capability_execution", "register_model_call_operation", "finance_cli/gateway/interceptors.py"),
)


# ---------------------------------------------------------------------------
# Helpers: collect *all* problems, never raise on the first one.
# ---------------------------------------------------------------------------

def _resolve(module_name: str, symbol: str, missing: list[str]) -> Any | None:
    try:
        module = importlib.import_module(module_name)
    except Exception as exc:  # noqa: BLE001 - collect, don't stop at first failure
        missing.append(f"{module_name}:{symbol} (module import failed: {exc!r})")
        return None
    obj: Any = module
    for part in symbol.split("."):
        try:
            obj = getattr(obj, part)
        except AttributeError:
            missing.append(f"{module_name}:{symbol}")
            return None
        except Exception as exc:  # noqa: BLE001 - lazy __getattr__ import failure
            missing.append(f"{module_name}:{symbol} (attr load failed: {exc!r})")
            return None
    return obj


def _param_names(obj: Any) -> set[str] | None:
    """Parameter/field names of a callable, class, or dataclass."""
    if obj is None:
        return None
    if is_dataclass(obj):
        return {f.name for f in fields(obj)}
    target = obj.__init__ if inspect.isclass(obj) else obj
    try:
        return set(inspect.signature(target).parameters)
    except (TypeError, ValueError):
        return None


def _required_names(obj: Any) -> set[str]:
    """Names that *must* be supplied (no default) to construct/call ``obj``."""
    if obj is None:
        return set()
    if is_dataclass(obj):
        from dataclasses import MISSING

        return {
            f.name
            for f in fields(obj)
            if f.default is MISSING and f.default_factory is MISSING
        }
    target = obj.__init__ if inspect.isclass(obj) else obj
    try:
        params = inspect.signature(target).parameters
    except (TypeError, ValueError):
        return set()
    return {
        name
        for name, p in params.items()
        if name != "self" and p.default is inspect.Parameter.empty
        and p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)
    }


# (label, module, symbol, used params/fields, fail on new required params?)
_SIGNATURE_SPECS: tuple[tuple[str, str, str, tuple[str, ...], bool], ...] = (
    ("AgentRunner.__init__", "agent_gateway", "AgentRunner",
     ("event_log", "dispatcher", "session_id", "capability_execution",
      "mcp_client", "excluded_tools", "get_tool_definitions", "on_tool_result",
      "on_usage", "on_session_summary", "on_tool_timing", "compaction_trigger",
      "compaction_instructions", "user_id", "request_id", "billing_mode",
      "rate_table_version", "channel", "code_execution_spill_dir_provider",
      "agent_session_log", "workspace_dir", "gateway_session", "started_at"), True),
    ("ToolDispatcher.__init__", "agent_gateway.tool_dispatcher", "ToolDispatcher",
     ("mcp_client", "local_tool_handlers", "needs_approval", "request_approval",
      "approval_route", "capability_bind", "event_log", "approval_key_qualifier",
      "interceptors", "session_id", "role", "allowed_mcp_tools_by_server",
      "get_tool_definitions", "run_context"), True),
    ("RunContext", "agent_gateway.approval_policy", "RunContext",
     ("user_id", "request_id", "session_id", "run_id", "channel", "decider_role",
      "registry_scope"), True),
    ("ResolverResult", "agent_gateway", "ResolverResult",
     ("user_id", "channel", "auth_config", "credential_principal",
      "allow_service_for_interactive", "risk_user_id", "role", "user_email",
      "model_entitled_capabilities", "model_entitled_keys"), True),
    ("GatewayServerConfig", "agent_gateway.server", "GatewayServerConfig",
     ("jwt_secret", "session_ttl", "valid_api_keys", "cors_origins",
      "default_provider", "tenant_id", "allow_service_credentials_for_interactive",
      "model_registry", "model_selection_policy", "service_provider_handles",
      "service_auth_config_resolver", "mcp_client", "build_chat_runtime",
      "on_event", "on_session_created", "session_resume_resolver",
      "on_startup", "on_shutdown", "credentials_resolver", "log_name"), True),
    ("ChatRuntime", "agent_gateway.server", "ChatRuntime",
     ("system_prompt", "build_runner", "capability_execution",
      "get_tool_definitions", "build_dispatcher", "excluded_tools",
      "on_usage", "on_tool_result", "on_tool_timing", "post_runner_init",
      "compaction_trigger", "compaction_instructions"), True),
    ("_make_request_approval", "agent_gateway.server", "_make_request_approval",
     ("session", "event_log"), False),
    ("RequestContext.__init__", "agent_gateway.server", "RequestContext",
     ("session", "event_log", "request_approval", "result_queue", "mcp_client"), False),
    ("CodeExecutionConfig", "agent_gateway.code_execution", "CodeExecutionConfig",
     ("placement", "docker_image", "preamble_suffix", "work_dir_root",
      "work_dir_prefix"), False),
    ("CodeExecutionBundle", "agent_gateway.code_execution", "CodeExecutionBundle",
     ("handlers", "tool_definitions", "approval_qualifier",
      "sanitize_hook", "ensure_work_dir"), False),
    ("build_code_execution", "agent_gateway.code_execution", "build_code_execution",
     ("session", "config", "job_runner"), False),
    ("DockerBackend.__init__", "agent_gateway.code_execution", "DockerBackend",
     ("image", "config"), False),
    ("MaterializedCredential", "hank_model_transport.capability_execution", "MaterializedCredential",
     ("handle", "auth_config"), True),
    ("SpillSink.__init__", "agent_gateway.tool_result_spill", "SpillSink",
     ("root_provider", "capabilities", "budget", "max_file_bytes"), False),
    ("SpillBudget", "agent_gateway.tool_result_spill", "SpillBudget",
     ("max_bytes",), False),
    ("SpillCapabilities", "agent_gateway.tool_result_spill", "SpillCapabilities",
     ("code_execute", "spill_read"), False),
    ("McpClientManager.__init__", "agent_gateway", "McpClientManager",
     ("allowed_servers", "config_path", "default_tool_timeout", "timeout_overrides"), False),
    ("AuthConfig.from_dict", "agent_gateway", "AuthConfig.from_dict",
     ("d",), False),
    ("InterceptContext", "agent_gateway.tool_dispatcher", "InterceptContext",
     ("tool_call_id", "tool_name", "tool_input", "session_id"), False),
    ("InterceptDecision", "agent_gateway.tool_dispatcher", "InterceptDecision",
     ("action", "message", "code"), False),
)

# Session attributes finance_cli reads/writes (server.py + secure_code_execution.py).
_SESSION_ATTRIBUTES: tuple[str, ...] = (
    "approval_route",
    "code_execution_work_dir",
    "auth_config",
    "session_id",
    "result_queue",
    "channel",
    "resume_log_path",
    "last_completed_turn",
)


# ---------------------------------------------------------------------------
# Contract tests
# ---------------------------------------------------------------------------

def test_gateway_imported_symbols_exist() -> None:
    """Every symbol finance_cli/gateway imports from the gateway libraries resolves.

    Collects ALL missing modules/symbols so one run reports the complete
    missing-symbol list in a single failure.
    """
    missing: list[str] = []
    seen: set[tuple[str, str]] = set()
    for module_name, symbol, _ in IMPORTED_SYMBOLS:
        if (module_name, symbol) in seen:
            continue
        seen.add((module_name, symbol))
        _resolve(module_name, symbol, missing)
    assert missing == [], (
        "gateway library symbols imported by finance_cli/gateway are missing "
        f"({len(missing)}):\n" + "\n".join(f"  - {item}" for item in missing)
    )


def test_gateway_used_signatures_and_session_attributes() -> None:
    """Call signatures / fields finance_cli passes still exist.

    Collects every missing parameter, every newly-required parameter the
    finance_cli callsites do not supply, and every missing ``GatewaySession``
    attribute, then asserts none are missing.
    """
    problems: list[str] = []
    for label, module_name, symbol, used, fail_on_new_required in _SIGNATURE_SPECS:
        obj = _resolve(module_name, symbol, problems)
        names = _param_names(obj)
        if names is None:
            if obj is not None:
                problems.append(f"{module_name}:{symbol} ({label}: cannot inspect signature)")
            continue
        for param in used:
            if param not in names:
                problems.append(f"{module_name}:{symbol} ({label}: missing param/field '{param}')")
        if fail_on_new_required:
            for name in sorted(_required_names(obj) - set(used)):
                problems.append(
                    f"{module_name}:{symbol} ({label}: new required param/field "
                    f"'{name}' not supplied by finance_cli callsites)"
                )

    # GatewaySession attributes used by finance_cli.
    session_missing: list[str] = []
    session_cls = _resolve("agent_gateway.session", "GatewaySession", session_missing)
    problems.extend(session_missing)
    session_names = _param_names(session_cls)
    if session_names is not None:
        for attr in _SESSION_ATTRIBUTES:
            if attr not in session_names and not hasattr(session_cls, attr):
                problems.append(f"agent_gateway.session:GatewaySession (missing attribute '{attr}')")

    assert problems == [], (
        "gateway library signatures/attributes used by finance_cli/gateway are "
        f"incompatible ({len(problems)}):\n"
        + "\n".join(f"  - {item}" for item in problems)
    )


def test_import_agent_gateway() -> None:
    """agent_gateway 0.32 and its transitive deps (transport, model_authority, hank_contracts) import."""
    import agent_gateway
    import hank_contracts
    import hank_model_transport
    import model_authority

    assert agent_gateway.__version__.startswith("0.32.")
    assert hank_model_transport is not None
    assert hasattr(model_authority, "ProductModelRegistry")
    assert hank_contracts is not None


def test_no_private_agent_gateway_imports_in_gateway_package() -> None:
    """No module under finance_cli/gateway/ imports private code_execution helpers."""
    import ast
    from pathlib import Path

    gateway_dir = Path(__file__).resolve().parents[1]
    forbidden_prefixes = (
        "agent_gateway.code_execution._helpers",
        "agent_gateway.code_execution._backends",
    )
    violations: list[str] = []
    for py_path in sorted(gateway_dir.glob("*.py")):
        tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                if node.module.startswith(forbidden_prefixes):
                    violations.append(f"{py_path.name}:{node.lineno} imports {node.module}")
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name.startswith(forbidden_prefixes):
                        violations.append(f"{py_path.name}:{node.lineno} imports {alias.name}")
    assert violations == [], f"Private agent_gateway imports found: {violations}"


def test_gateway_cold_boot_defers_mcp_server_import_and_uses_inprocess_mcp(
    tmp_path: Any,
    monkeypatch: Any,
) -> None:
    """Gateway cold-boot defers importing finance_cli.mcp_server and in-process calls await slow mutations and record their operation logs."""
    import asyncio
    import json
    import subprocess
    import sys
    import time

    res = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; "
                "import finance_cli.gateway.server as gs; "
                "assert 'finance_cli.mcp_server' not in sys.modules, 'mcp_server imported eagerly'; "
                "assert hasattr(gs, '_LazyInProcessMcpManager'); "
                "print('LAZY_BOOT_OK')"
            ),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "LAZY_BOOT_OK" in res.stdout

    from finance_cli import mcp_server as mcp_srv
    from finance_cli.db import connect
    from finance_cli.gateway import server as gs
    from finance_cli.user_provisioning import provision_user

    monkeypatch.setenv("FINANCE_CLI_REQUIRE_DB_ENCRYPTION", "off")
    data_root = tmp_path / "users"
    template_rules = tmp_path / "rules.yaml"
    template_rules.write_text("keyword_rules: []\n", encoding="utf-8")
    provision_user(
        data_root=data_root,
        user_id="1",
        template_rules_path=template_rules,
    )
    user_dir = data_root / "1"
    db_path = user_dir / "finance.db"
    with connect(db_path=db_path, expected_user_id="1") as conn:
        conn.execute(
            """
            INSERT INTO accounts (id, institution_name, account_name, account_type, balance_current_cents, is_active)
            VALUES ('acct_lazy_1', 'Lazy Bank', 'Lazy Checking', 'checking', 100000, 1)
            """
        )
        conn.commit()

    settings = gs.GatewaySettings.model_validate(
        {
            "ANTHROPIC_AUTH_TOKEN": "sk-ant-api03-test",
            "GATEWAY_USER_KEYS": json.dumps(
                [{"key": "k1", "channel": "cli", "user_id": 1, "email": "u@e.test", "role": "owner"}]
            ),
            "FINANCE_GATEWAY_JWT_SECRET": "s" * 32,
            "FINANCE_GATEWAY_DATA_ROOT": data_root,
            "FINANCE_GATEWAY_RULES_TEMPLATE": template_rules,
        }
    )
    mgr = gs._LazyInProcessMcpManager(settings)
    asyncio.run(mgr.startup())

    events_order: list[str] = []
    orig_changelog_id = mcp_srv._operation_changelog_id

    def _spy_changelog_id() -> int:
        events_order.append("changelog_id")
        return orig_changelog_id()

    monkeypatch.setattr(mcp_srv, "_operation_changelog_id", _spy_changelog_id)

    # Wrap `account_set_type` to simulate a controlled slow mutation and verify
    # `await mgr.call_tool(...)` waits for the mutation + commit before returning:
    orig_account_set_type = mcp_srv.account_set_type
    mutation_finished = False

    def _slow_account_set_type(**kw: Any) -> Any:
        nonlocal mutation_finished
        events_order.append("mutation")
        time.sleep(0.15)
        out = orig_account_set_type(**kw)
        mutation_finished = True
        return out

    monkeypatch.setattr(mcp_srv, "account_set_type", _slow_account_set_type)

    out, err = asyncio.run(
        mgr.call_tool(
            "account_set_type",
            {
                "id": "acct_lazy_1",
                "account_type": "savings",
                "dry_run": False,
                "_user_id": "1",
                "_user_db_path": str(db_path),
                "_user_rules_path": str(user_dir / "rules.yaml"),
                "_user_uploads_dir": str(user_dir / "uploads"),
                "_storage_mode": "local",
                "_request_id": "req_lazy_1",
                "_session_id": "sess_lazy_1",
            },
        )
    )
    assert err is None
    assert mutation_finished is True
    assert "data" in out
    assert events_order[0] == "changelog_id"
    assert events_order[1] == "mutation"

    with connect(db_path=db_path, expected_user_id="1") as conn:
        acct_row = conn.execute(
            "SELECT account_type FROM accounts WHERE id = 'acct_lazy_1'"
        ).fetchone()
        assert acct_row is not None
        assert acct_row["account_type"] == "savings"  # type: ignore[index]
        op_row = conn.execute(
            "SELECT tool_name, status FROM _operation_log WHERE tool_name = 'account_set_type' ORDER BY id DESC LIMIT 1"
        ).fetchone()
        assert op_row is not None
        assert op_row["status"] == "success"  # type: ignore[index]
