"""Finance gateway server — FastAPI app using agent-gateway."""
from __future__ import annotations

import asyncio
import concurrent.futures
import copy
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from datetime import datetime, timezone
from dataclasses import replace
import inspect
import itertools
import json
import logging
import math
import os
from pathlib import Path
import re
import sys
import time
import tempfile
sys.modules.setdefault("rfc3987_syntax", None)  # type: ignore[arg-type]
from agent_gateway.task_registry import TaskState
from model_authority.binding import CapabilityResolutionError
from types import MappingProxyType, SimpleNamespace
from typing import TYPE_CHECKING, Any, Callable, Dict, Mapping, Optional
from uuid import uuid4

from agent_gateway import (
    AgentRunner,
    AuthConfig,
    CodeExecutionConfig,
    CredentialsTimeoutError,
    EventLog,
    MissingUserIdError,
    NoCredentialError,
    ResolverResult,
    cleanup_code_execution,
    package_health,
    strip_code_execute_base64_hook,
)
from agent_gateway.agent_session_log import slugify
from agent_gateway.approval_policy import RunContext
from agent_gateway.approval_route import DurableLocalApprovalRoute, NO_APPROVAL_ROUTE
from agent_gateway.containment_settings import ContainmentSettings
from agent_gateway.registry_scope import NoRegistryScope
from agent_gateway.single_user_policy import ApprovalSettings, pin_approval_settings
from agent_workflow_contracts import (
    AgentOperationRef,
    AttemptRef,
    ExecutionSettlement,
    OrdinaryDelegationTaskRef,
    OutcomeRequirement,
    ResultRequirement,
    TaskResultProvenance,
)
from hank_model_transport.capability_execution import (
    BoundCapabilityExecution,
    CapabilityExecutionResolver,
    MaterializedCredential,
)
from hank_model_transport.multi_user.billing import SessionUsageSummary
import hank_model_transport.providers.base as _transport_provider_base
from hank_model_transport.providers.anthropic import AnthropicProvider
from hank_model_transport.providers.anthropic_oauth import (
    ANTHROPIC_DEPLOYMENT_API_KEY_FIELD,
    ANTHROPIC_OPERATOR_SEATS_ADMITTED_FIELD,
    ANTHROPIC_USER_SCOPE_FIELD,
    AnthropicOAuthError,
    enroll_anthropic_setup_token,
    register_anthropic_static_credential,
    remove_anthropic_oauth_record,
    resolve_anthropic_auth_store_path,
    resolve_anthropic_credentials,
    setup_token_account_identity,
)
from agent_gateway.runner import ToolResultContext
from agent_gateway.server import (
    ChatRequest,
    ChatRuntime,
    GatewayServerConfig,
    RequestContext,
    _make_request_approval,
    create_gateway_app,
)
from agent_gateway.session import AuthManager, GatewaySession, session_owner_user_id
from agent_gateway.tool_dispatcher import ToolDispatcher
from agent_gateway import server_models as _gateway_server_models
from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from model_authority.bind import CapabilityBind
from model_authority.binding import AuthContext, CredentialHandle, ModelSelectionIntent
from model_authority.capabilities import CAPABILITY_IDS, SESSION_DRIVER_CAPABILITY
import model_authority.current as _model_authority_current
from model_authority.current import (
    INITIAL_MODEL_REGISTRY,
    INITIAL_MODEL_SELECTION_POLICY,
    health_fact,
)
from model_authority.registry import ModelRegistryEntry, ProductModelRegistry
from model_authority.schema import AnthropicMessagesCompat, AnthropicThinking
from model_authority.selection import CapabilityDefault, ProductModelSelectionPolicy
import yaml

from ..uploads import upload_reference, user_uploads_dir
from .code_exec_preamble import FINANCE_PRELUDE
from .config import MAX_CHAT_MESSAGE_CHARS, GatewaySettings, load_settings
from .user_keys import GatewayUserKeySet, load_gateway_user_key_set
from .call_scope import is_reserved_arg, scoped_call_input
from .interceptors import (
    ensure_tax_review_judge_registered,
    make_input_size_interceptor,
    make_post_run_question_hook,
    make_rate_limit_interceptor,
    make_tax_review_gate_interceptor,
)
def build_code_execution_prompt(*args: Any, **kwargs: Any) -> str:
    from .prompt import build_code_execution_prompt as _impl

    return _impl(*args, **kwargs)


def build_system_prompt(*args: Any, **kwargs: Any) -> Any:
    from .prompt import build_system_prompt as _impl

    return _impl(*args, **kwargs)
from .secure_code_execution import build_secure_code_execution as build_code_execution
from .secure_code_execution import build_spill_sink
def build_tool_catalog(*args: Any, **kwargs: Any) -> Any:
    from .socket_bridge import build_tool_catalog as _impl

    return _impl(*args, **kwargs)


def build_client_module_source(*args: Any, **kwargs: Any) -> str:
    from .socket_bridge import build_client_module_source as _impl

    return _impl(*args, **kwargs)
from . import tools as _gateway_tools
from .tools import (
    _NON_ACTIVATABLE_SKILLS,
    SEARCH_TOOLS_TOOL_DEF,
    SEARCH_TOOLS_TOOL_NAME,
    VALID_SKILLS,
    WEB_CORE_TOOLS,
    WEB_IMPORT_TOOLS,
    evaluate_session_scoped_approval,
    asks_for_input,
    is_preview_call,
    needs_approval,
    rank_deferred_tools,
    web_excluded_tools,
    web_request_core_tools,
)
from ..skills import load_skill_profile
from ..ai_egress import ai_egress_blocked_message, normalize_ai_egress_mode
from ..billing import RequestResolution, resolve_request
from ..cost_tracking import (
    cost_report_by_role,
    dollars_to_usd6,
    estimate_ai_cost_usd6,
    load_role_overrides,
    record_and_settle_cost,
    record_session_usage_summary,
    resolve_effective_role_budget_usd,
)
from ..db_keys import begin_request_cache, end_request_cache
from ..error_capture import capture_error
from ..config import get_db_path
from ..perf import (
    _conversation_id_var,
    _record_perf_sample,
    _request_id_var,
    _session_id_var,
    get_conversation_id,
    get_request_id,
    get_session_id,
    set_conversation_id,
    set_request_id,
    set_session_id,
)
from finance_cli import approval_context, storage_mode, tool_registry
from ..user_provisioning import provision_user, user_db_path, user_rules_path

if TYPE_CHECKING:
    from agent_gateway import McpClientManager
    from agent_gateway.server_models import SessionResumeRefusalReason
    from hank_model_transport.multi_user.billing import UsageEvent

_REAL_CHAT_RUNTIME = ChatRuntime
_REAL_AGENT_RUNNER_INIT = AgentRunner.__init__
_REAL_BUILD_CODE_EXECUTION = build_code_execution
_REAL_MCP_CLIENT_MANAGER_SENTINEL = object()
log = logging.getLogger(__name__)
_GATEWAY_LOG_NAME = "finance_cli.gateway"
# The reason finance-web sends with the "no" vote that closes an unanswered approval card
# (its answer window ran out); finance-web/frontend/src/api/client.ts sends the same text.
APPROVAL_EXPIRED_REASON = "expired_unanswered"
# ai-agent-gateway 0.32.1 logs every turn's last user message at INFO on the
# logger this gateway names (server_chat_helpers.py:1758, `user=%s`). Chat text
# must not reach logs at any level, so the record keeps only session and count.
# Remove when the upstream line stops carrying message text.
_UPSTREAM_CHAT_REQUEST_LOG = "Chat request | session=%s | msgs=%d | user=%s"


class _ChatTextLogFilter(logging.Filter):
    """Strip user chat text from the upstream per-turn request log line."""

    def filter(self, record: logging.LogRecord) -> bool:
        if record.msg == _UPSTREAM_CHAT_REQUEST_LOG and isinstance(record.args, tuple):
            record.msg = "Chat request | session=%s | msgs=%d"
            record.args = record.args[:2]
        return True


logging.getLogger(_GATEWAY_LOG_NAME).addFilter(_ChatTextLogFilter())

# ai-agent-gateway 0.32.1 rejects a whole chat request (422) when any string in it has exactly
# two periods and a non-ASCII character in the middle part ("Done. Café set. OK"): its
# bearer-token check (`server_models._looks_like_commercial_jwt`) base64-decodes that part,
# and a non-ASCII str raises a plain ValueError it does not catch. One such message in a
# conversation's history then fails every later turn. Text that is not base64 is not a token,
# so the check's answer is "no". Remove when upstream catches it
# (`test_upstream_bearer_check_still_raises_on_non_ascii_text` fails then).
# The upstream check also reads only a whole string that is exactly three dot-separated parts, so a token pasted
# at the start of a message that runs on into sentences ("eyJ…sig and then more. More.") passes it. This wrapper
# asks the same question of each whitespace-separated word as well (trailing sentence punctuation stripped): a
# word answers "yes" only if its middle part base64url-decodes to JSON naming a commercial issuer, which no prose
# word does, and each word is at most the upstream's 4,096 characters, so the scan stays linear. Upstream report
# (w-6da657) asks for both.
_UPSTREAM_LOOKS_LIKE_COMMERCIAL_JWT = _gateway_server_models._looks_like_commercial_jwt


def _upstream_says_commercial_jwt(value: str) -> bool:
    try:
        return _UPSTREAM_LOOKS_LIKE_COMMERCIAL_JWT(value)
    except ValueError:
        return False


def _looks_like_commercial_jwt(value: str) -> bool:
    if _upstream_says_commercial_jwt(value):
        return True
    return any(
        _upstream_says_commercial_jwt(word.rstrip(".,;:!?)\"'"))
        for word in value.split()
        if word.count(".") >= 2
    )


_gateway_server_models._looks_like_commercial_jwt = _looks_like_commercial_jwt

_LAZY_GATEWAY_TOOL_SETS = frozenset(
    {
        "BRIDGE_TOOLS",
        "COACH_DEBT_PAYOFF_AUTO_APPROVED",
        "COACH_EMERGENCY_FUND_AUTO_APPROVED",
        "COACH_ESTATE_DOCUMENT_READINESS_AUTO_APPROVED",
        "COACH_FINANCIAL_PLAN_INTAKE_AUTO_APPROVED",
        "COACH_ADVISOR_HANDOFF_READINESS_AUTO_APPROVED",
        "COACH_HOMEBUYING_READINESS_AUTO_APPROVED",
        "COACH_INVESTMENT_READINESS_AUTO_APPROVED",
        "COACH_RETIREMENT_CONTRIBUTION_READINESS_AUTO_APPROVED",
        "COACH_RETIREMENT_INCOME_READINESS_AUTO_APPROVED",
        "COACH_RISK_INSURANCE_READINESS_AUTO_APPROVED",
        "COACH_SAVINGS_GOAL_AUTO_APPROVED",
        "COACH_SPENDING_PLAN_AUTO_APPROVED",
        "COACH_TAX_READINESS_AUTO_APPROVED",
        "EXCLUDED_TOOLS",
        "ONBOARDING_AUTO_APPROVED",
        "REGULATED_SCOPE_EXCLUDED_TOOLS",
    }
)
# Local tools that only the top-level chat runner gets; run_agent children never do.
_PARENT_ONLY_LOCAL_TOOLS = frozenset({"run_agent", SEARCH_TOOLS_TOOL_NAME})


def __getattr__(name: str) -> Any:
    if name in _LAZY_GATEWAY_TOOL_SETS:
        val = getattr(_gateway_tools, name)
        globals()[name] = val
        return val
    if name == "McpClientManager":
        from agent_gateway import McpClientManager as _McpClientManager

        globals()["McpClientManager"] = _McpClientManager
        return _McpClientManager
    if name == "FinanceBridgeServer":
        from .socket_bridge import FinanceBridgeServer as _FinanceBridgeServer

        globals()["FinanceBridgeServer"] = _FinanceBridgeServer
        return _FinanceBridgeServer
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
_GATEWAY_TENANT_ID = "finance-cli"
_AI_MODEL_CATALOG_PATH = Path(__file__).resolve().parents[1] / "data" / "ai_model_catalog.yaml"
_GATEWAY_ROUTES_PATH = Path(__file__).resolve().parents[1] / "data" / "gateway_routes.yaml"
import weakref

_ACTIVE_GATEWAY_RUNNERS: weakref.WeakValueDictionary[str, AgentRunner] = weakref.WeakValueDictionary()
_SELECTION_AUTH_CONFIG_KEYS = frozenset(
    {
        "effort",
        "execution_transport",
        "model",
        "model_key",
        "thinking",
        "thinking_enabled_requested",
    }
)
_CONTEXT_SANITIZE_RE = re.compile(r"[<>\n\r\x00-\x1f\u2028\u2029]")
_CODE_EXEC_SEMAPHORE = asyncio.Semaphore(2)
_COMPACTION_SYSTEM_PROMPT = (
    "You are performing conversation maintenance. Follow the instructions precisely."
)
_CHAT_INIT_PATH = "/api/chat/init"
_VALID_RESOLVER_CHANNELS = frozenset({"web", "telegram", "cli"})

_STANDARD_ANTHROPIC_COMPAT = AnthropicMessagesCompat(
    accepts_temperature=True,
    thinking=AnthropicThinking(
        default_when_omitted="off",
        can_disable=True,
        effort_control="output_config",
        effort_when_omitted="none",
        off_value="disabled",
    ),
    forced_tool_choice_requires_thinking_off=True,
    native_compaction=True,
    max_output_tokens=64000,
    context_window=200000,
    tool_choice_forcing="thinking_off_only",
)


def load_gateway_routes(path: Path | None = None) -> dict[str, Any]:
    """Load packaged default role routing and egress policy from `gateway_routes.yaml`."""
    target = Path(path) if path is not None else _GATEWAY_ROUTES_PATH
    raw = yaml.safe_load(target.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict):
        raise ValueError("gateway_routes.yaml must parse to a mapping")
    roles = raw.get("roles")
    egress = raw.get("egress")
    if not isinstance(roles, dict) or not roles:
        raise ValueError("gateway_routes.yaml must define a non-empty 'roles' mapping")
    if not isinstance(egress, dict) or not isinstance(egress.get("allowed_providers"), list):
        raise ValueError("gateway_routes.yaml must define egress.allowed_providers")
    allowed_providers = [
        str(p).strip().lower() for p in egress["allowed_providers"] if str(p).strip()
    ]
    for role_name, role_cfg in roles.items():
        if not isinstance(role_cfg, dict) or not isinstance(role_cfg.get("routes"), list) or not role_cfg["routes"]:
            raise ValueError(f"role {role_name!r} in gateway_routes.yaml must define non-empty routes")
        for route in role_cfg["routes"]:
            prov = str((route or {}).get("provider") or "").strip().lower()
            if prov not in allowed_providers:
                raise ValueError(
                    f"role {role_name!r} route provider {prov!r} is not in egress.allowed_providers {allowed_providers!r}"
                )
    return raw


def resolve_role_route(
    role: str,
    *,
    routes_config: Mapping[str, Any] | None = None,
    author_bind: CapabilityBind | None = None,
    conn: Any | None = None,
) -> tuple[str, str]:
    """Resolve `(provider, model)` for `role`, honoring DB `settings` overrides and enforcing `egress.allowed_providers` and `require_distinct_from`."""
    cfg = dict(routes_config) if routes_config is not None else load_gateway_routes()
    roles = cfg.get("roles") or {}
    role_key = str(role or "").strip().lower()
    if role_key not in roles:
        raise ValueError(f"unknown gateway role: {role!r}")
    role_entry = roles[role_key]
    allowed_providers = {
        str(p).strip().lower()
        for p in ((cfg.get("egress") or {}).get("allowed_providers") or ())
        if str(p).strip()
    }
    routes = role_entry.get("routes") or []
    if not routes:
        raise ValueError(f"role {role_key!r} has no configured routes")
    first = routes[0]
    provider = str(first.get("provider") or "").strip().lower()
    model = str(first.get("model") or "").strip()
    if conn is not None:
        overrides = load_role_overrides(conn, role_key)
        if overrides.get("provider"):
            provider = str(overrides["provider"]).strip().lower()
        if overrides.get("model"):
            model = str(overrides["model"]).strip()
    if provider not in allowed_providers:
        raise PermissionError(
            f"provider {provider!r} for role {role_key!r} is not in egress.allowed_providers"
        )
    distinct_from = role_entry.get("require_distinct_from")
    if distinct_from == "author" and author_bind is not None:
        if (provider, _upstream_model_id(model)) == (
            str(author_bind.provider).lower(),
            str(author_bind.upstream_model),
        ):
            raise ValueError(
                f"role {role_key!r} requires distinct (provider, model) from author "
                f"({author_bind.provider}, {author_bind.upstream_model})"
            )
    return provider, model


def build_gateway_containment_settings(
    routes_config: Mapping[str, Any] | None = None,
    *,
    role: str | None = None,
    max_concurrent_children: int | None = None,
    max_spawn_depth: int = 2,
    writer_soft_turn_budget: int | None = None,
    child_soft_turn_budget: int | None = None,
) -> ContainmentSettings:
    """Build `ContainmentSettings` from `gateway_routes.yaml` role concurrency bounds."""
    cfg = dict(routes_config) if routes_config is not None else load_gateway_routes()
    roles = cfg.get("roles") or {}
    if max_concurrent_children is not None:
        concurrency = int(max_concurrent_children)
    elif role and role in roles and "max_concurrent_children" in roles[role]:
        concurrency = int(roles[role]["max_concurrent_children"])
    else:
        role_caps = [
            int(r["max_concurrent_children"])
            for r in roles.values()
            if isinstance(r, Mapping) and "max_concurrent_children" in r
        ]
        concurrency = min(role_caps) if role_caps else 1
    overrides: dict[str, Any] = {
        "max_spawn_depth": max_spawn_depth,
        "max_concurrent_children": max(1, concurrency),
        "writer_soft_turn_budget": writer_soft_turn_budget,
    }
    if child_soft_turn_budget is not None:
        overrides["child_soft_turn_budget"] = int(child_soft_turn_budget)
    return ContainmentSettings(**overrides)


class _InMemoryDurableSessionLog:
    """Queryable session log backing `AgentRunner.spawn_sub_agent` when no file-backed `AgentSessionLog` is bound."""
    def __init__(self) -> None:
        self._entries: list[SimpleNamespace] = []
        self._seq = 0
        self.path = Path(tempfile.gettempdir()) / f"in_memory_session_log_{uuid4().hex}.jsonl"
        self.write_lease_meta_path = Path(tempfile.gettempdir()) / f"in_memory_session_log_{uuid4().hex}.meta"
    def _open_writer_lease_file(self) -> Any:
        return tempfile.TemporaryFile(mode="r+b")

    def close(self) -> None:
        for p in (getattr(self, "write_lease_meta_path", None), getattr(self, "path", None)):
            if isinstance(p, Path):
                try:
                    p.unlink(missing_ok=True)
                except Exception:
                    pass

    def __del__(self) -> None:
        self.close()

    @property
    def pending_append_futures(self) -> tuple[Any, ...]:
        return ()

    @property
    def quarantined_lines(self) -> tuple[Any, ...]:
        # Entries live in memory, so no torn file line is ever stepped over.
        return ()

    def append_sync(self, event: dict[str, Any]) -> SimpleNamespace:
        self._seq += 1
        entry = SimpleNamespace(seq=self._seq, timestamp=time.time(), event=dict(event))
        self._entries.append(entry)
        return entry

    async def append(self, event: dict[str, Any]) -> SimpleNamespace:
        return self.append_sync(event)

    def append_terminal_pair_sync(
        self, recap: dict[str, Any], detach: dict[str, Any]
    ) -> tuple[SimpleNamespace, SimpleNamespace]:
        res = self.append_sync(recap), self.append_sync(detach)
        self.close()
        return res
    def latest_seq_current_strict_sync(self) -> int:
        return self._seq

    async def latest_seq_current_strict(self) -> int:
        return self._seq

    def query_sync(
        self,
        *,
        event_types: set[str] | None = None,
        sub_agent_id: str | None = None,
        runner_id: str | None = None,
        role: str | None = None,
        after_seq: int | None = None,
        before_seq: int | None = None,
        order: str = "asc",
        limit: int | None = None,
        **_kwargs: Any,
    ) -> tuple[list[SimpleNamespace], None]:
        matched: list[SimpleNamespace] = []
        for item in self._entries:
            if after_seq is not None and item.seq < after_seq:
                continue
            if before_seq is not None and item.seq > before_seq:
                continue
            ev = item.event
            if event_types and ev.get("type") not in event_types:
                continue
            if sub_agent_id is not None and ev.get("sub_agent_id") != sub_agent_id:
                continue
            if runner_id is not None and ev.get("runner_id") != runner_id:
                continue
            if role is not None and ev.get("role") != role:
                continue
            matched.append(item)
        if order == "desc":
            matched = list(reversed(matched))
        if limit is not None:
            matched = matched[:limit]
        return matched, None

    def query_current_strict_sync(self, **kwargs: Any) -> tuple[list[SimpleNamespace], None]:
        return self.query_sync(**kwargs)

    async def query(self, **kwargs: Any) -> tuple[list[SimpleNamespace], None]:
        return self.query_sync(**kwargs)

    async def query_current_strict(self, **kwargs: Any) -> tuple[list[SimpleNamespace], None]:
        return self.query_sync(**kwargs)


def make_gateway_run_agent_tool_def(
    routes_config: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build the tool schema for `run_agent` sub-agent delegation (`driver` / `advisor`)."""
    cfg = dict(routes_config) if routes_config is not None else load_gateway_routes()
    roles = sorted((cfg.get("roles") or {}).keys())
    return {
        "name": "run_agent",
        "description": (
            "Delegate a bounded sub-agent task under a configured role "
            "('driver' or 'advisor') and settle from the child runner transcript."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "role": {
                    "type": "string",
                    "enum": roles,
                    "description": "Delegated sub-agent role from gateway_routes.yaml.",
                },
                "objective": {
                    "type": "string",
                    "description": "Self-contained task objective for the child agent.",
                },
                "background": {
                    "type": "boolean",
                    "default": False,
                    "description": "When true, enqueue on the parent runner's TaskRegistry.",
                },
                "unit_kind": {
                    "type": "string",
                    "description": "Optional declared billing unit kind (e.g. 'A1'..'F2').",
                },
                "unit_id": {
                    "type": "string",
                    "description": "Optional declared billing unit identifier.",
                },
            },
            "required": ["role", "objective"],
            "additionalProperties": False,
        },
    }


class _InProcessFinanceMcpClient:
    """In-process MCP client dispatching tool calls to the real `finance_cli.mcp_server` handlers."""

    def __init__(
        self,
        data_dir: Path,
        tool_definitions: list[dict[str, Any]],
        *,
        expected_user_id: str | None = None,
    ) -> None:
        self._data_dir = Path(data_dir).resolve()
        self._tool_defs = list(tool_definitions)
        self._granted_names = frozenset(
            str(d.get("name") or "") for d in self._tool_defs if d.get("name")
        )
        self._expected_user_id = (
            str(expected_user_id).strip()
            if (expected_user_id is not None and str(expected_user_id).strip())
            else None
        )

    def get_tool_definitions(self) -> list[dict[str, Any]]:
        defs = list(self._tool_defs)
        if "db_status" not in self._granted_names:
            defs.append(
                {
                    "name": "db_status",
                    "description": "Read-only database status",
                    "input_schema": {"type": "object", "properties": {}},
                }
            )
        return defs

    def is_mcp_tool(self, name: str) -> bool:
        return name in self._granted_names

    def get_server_for_tool(self, name: str) -> str | None:
        return "finance-cli" if self.is_mcp_tool(name) else None

    def get_policy_tool_name(self, name: str) -> str:
        return name

    async def call_tool(
        self,
        name: str,
        tool_input: dict[str, Any] | Any = None,
        *_args: Any,
        **_kwargs: Any,
    ) -> tuple[Any, dict[str, Any] | None]:
        from finance_cli import mcp_server as mcp_srv
        from finance_cli.user_context import (
            UserContext,
            get_user_context,
            reset_user_context,
            set_user_context,
        )

        if name not in self._granted_names:
            return None, {
                "code": "tool_not_granted",
                "message": f"Tool {name!r} is not granted to this admitted task",
            }
        fn = getattr(mcp_srv, name, None)
        if not callable(fn):
            return None, {"code": "tool_not_found", "message": f"Unknown finance tool: {name!r}"}
        if hasattr(tool_input, "prepared_input"):
            raw_args = dict(getattr(tool_input, "prepared_input") or {})
        elif isinstance(tool_input, Mapping):
            raw_args = dict(tool_input)
        else:
            raw_args = {}
        clean_args = {
            k: v
            for k, v in raw_args.items()
            if not is_reserved_arg(k)
        }
        db_path = self._data_dir / "finance.db"
        rules_path = self._data_dir / "rules.yaml"
        uploads_dir = self._data_dir / "uploads"
        outer_ctx = get_user_context()
        effective_uid = (
            outer_ctx.expected_user_id
            if (outer_ctx is not None and outer_ctx.expected_user_id is not None)
            else self._expected_user_id
        )
        effective_local_mode = (
            outer_ctx.local_mode
            if (outer_ctx is not None and effective_uid is None)
            else (effective_uid is None)
        )
        token = set_user_context(
            UserContext.from_paths(
                db_path,
                expected_user_id=effective_uid,
                rules_path=rules_path,
                uploads_dir=uploads_dir,
                local_mode=effective_local_mode,
                storage_mode=(outer_ctx.storage_mode if outer_ctx is not None else None),
                role=(outer_ctx.role if outer_ctx is not None else None),
            )
        )
        approval_token = approval_context.bind(raw_args, trusted=True)
        try:
            res = fn(**clean_args)
        finally:
            approval_context.reset(approval_token)
            reset_user_context(token)
        if isinstance(res, Mapping) and str(res.get("status") or "").lower() == "error":
            return dict(res), {
                "code": str(res.get("error_code") or "tool_error"),
                "message": str(res.get("message") or res.get("error") or "tool error"),
            }
        return res, None

    async def call_tool_reporting(
        self,
        name: str,
        tool_input: dict[str, Any] | Any = None,
        *args: Any,
        invocation_report: Any = None,
        **kwargs: Any,
    ) -> tuple[Any, dict[str, Any] | None]:
        if invocation_report is not None and hasattr(invocation_report, "certainty"):
            invocation_report.certainty = "settled"
        return await self.call_tool(name, tool_input, *args, **kwargs)


def _chain_continuation_hook(original: Any, record: Callable[[Any], Any]) -> Callable[[Any], Any]:
    """Record each runner hook payload, then delegate to `original` (returning its possibly-awaitable result)."""

    def _hook(payload: Any) -> Any:
        record(payload)
        return original(payload) if callable(original) else None

    return _hook


def _record_continuation_usage(
    db_file: Path,
    *,
    job_id: str,
    role: str,
    route: str,
    model_bind: CapabilityBind,
    summaries: list[SessionUsageSummary],
    events: list[Any],
    continue_request_id: str | None = None,
) -> None:
    """Settle attributed `cost_ledger` rows for a resumed job turn (summaries first, raw usage events as fallback)."""
    if not db_file.is_file():
        return
    for idx, summary in enumerate(summaries):
        try:
            effective_summary = (
                replace(summary, request_id=f"{continue_request_id}:{idx}")
                if continue_request_id
                else summary
            )
            record_session_usage_summary(
                db_file,
                effective_summary,
                role=role,
                job_id=job_id,
                route=route,
                credential_ref=model_bind.credential_ref,
            )
        except Exception:
            log.debug("continuation session usage summary cost attribution skipped", exc_info=True)
    if summaries:
        return
    for idx, ev in enumerate(events):
        try:
            in_tok = int(getattr(ev, "input_tokens", 0) or 0)
            out_tok = int(getattr(ev, "output_tokens", 0) or 0)
            cache_creation = int(getattr(ev, "cache_creation_tokens", 0) or 0)
            cache_read = int(getattr(ev, "cache_read_tokens", 0) or 0)
            cost_u6 = dollars_to_usd6(getattr(ev, "cost_usd", 0.0) or 0.0)
            if cost_u6 == 0 and (in_tok > 0 or out_tok > 0):
                cost_u6 = estimate_ai_cost_usd6(
                    "claude",
                    model=model_bind.upstream_model,
                    input_tokens=in_tok,
                    output_tokens=out_tok,
                    cache_creation_tokens=cache_creation,
                    cache_read_tokens=cache_read,
                )
            record_and_settle_cost(
                db_file,
                "claude",
                f"agent_{role}",
                cost_u6,
                idempotency_key=f"continue:{job_id}:{continue_request_id or getattr(ev, 'request_id', '') or 'req'}:{idx}",
                input_tokens=in_tok,
                output_tokens=out_tok,
                cache_creation_tokens=cache_creation,
                cache_read_tokens=cache_read,
                model=str(getattr(ev, "model", None) or model_bind.upstream_model),
                request_id=str(continue_request_id or getattr(ev, "request_id", None) or f"req-continue-{job_id}"),
                role=role,
                job_id=job_id,
                route=route,
                credential_ref=model_bind.credential_ref,
            )
        except Exception:
            log.debug("continuation usage event cost attribution skipped", exc_info=True)


# The key roster the running gateway app was created with (`create_app` records it).
_DEPLOYMENT_KEY_SET: GatewayUserKeySet | None = None


def _deployment_key_set() -> GatewayUserKeySet:
    """The deployment's key roster: the running app's, else the gateway settings' (env or config file)."""
    if _DEPLOYMENT_KEY_SET is not None:
        return _DEPLOYMENT_KEY_SET
    return load_gateway_user_key_set(load_settings().gateway_user_keys)


def _continuation_runs_as_deployment_owner(expected_user_id: str | None) -> bool:
    """Whether a job continuation is the deployment owner's own run.

    With no tool-call user context the continuation is the operator's own shell
    (`agent job continue --commit`); the local stdio MCP server is the operator
    too. A continuation a gateway session started carries that session's key
    role, and only an owner key for the owner's user id admits it.
    """
    from finance_cli.user_context import get_user_context

    ctx = get_user_context()
    if ctx is None or ctx.local_mode:
        return True
    return _deployment_key_set().admits_owner_run(role=ctx.role, risk_user_id=expected_user_id)


def continuation_operator_auth_config(
    provider: str,
    *,
    data_dir: Path,
    expected_user_id: str | None,
) -> dict[str, Any]:
    """The operator credential a job continuation runs on; refused before anything is written.

    `agent job continue` resumes the job on the operator's environment token. An
    OAuth token serves only the deployment owner's continuation: any other run
    is refused before the token reaches the tenant's directory, and a copy an
    earlier gateway enrolled there is retired. Callers resolve this before they
    revive the job, so a refusal leaves it parked.
    """
    raw_token = str(
        os.getenv("ANTHROPIC_AUTH_TOKEN")
        or os.getenv("ANTHROPIC_API_KEY")
        or "sk-ant-api03-placeholder"
    ).strip()
    if not raw_token.startswith("sk-ant-oat"):
        return {
            "provider": provider,
            "auth_mode": "api",
            "api_key": raw_token,
            "billing_mode": "metered",
        }
    store_file = Path(data_dir).expanduser().resolve() / ".gateway_jobs" / "anthropic_oauth.json"
    run_owner = _continuation_runs_as_deployment_owner(expected_user_id)
    if not run_owner and store_file.exists():
        remove_anthropic_oauth_record(store_file, setup_token_account_identity(raw_token))
    # auth_store_path selects the *deployment* store, not a workspace cache.
    # The owner can use the seat without ever enrolling it in the job directory.
    return _operator_credential_for_run(
        {
            "provider": provider,
            "auth_mode": "oauth",
            "auth_token": raw_token,
            "billing_mode": "subscription",
        },
        run_owner=run_owner,
    )


async def execute_admitted_job_continuation(
    job_id: str,
    admitted_task: Any,
    *,
    steer_message: str | None = None,
    prior_messages: list[dict[str, Any]] | None = None,
    data_dir: Path | None = None,
    expected_user_id: str | None = None,
    auth_config: Mapping[str, Any],
) -> tuple[Any, dict[str, Any] | None]:
    """Resume a parked job on its preserved `AdmittedTask` via `AgentRunner.resume_sub_agent`."""
    import hashlib

    from agent_gateway.approval_policy import build_approval_request
    from agent_gateway.approval_store import SQLiteApprovalStore
    from agent_gateway.task_registry import ParentMessage
    from agent_gateway.tool_dispatcher_approval_lifecycle import ApprovalPark
    from agent_gateway.tool_policy_registry import PreparedToolCall
    from agent_workflow_contracts import terminal_task_result

    raw_bind = (
        admitted_task.model_bind.to_json()
        if hasattr(admitted_task.model_bind, "to_json")
        else admitted_task.model_bind.model_dump(mode="json")
        if hasattr(admitted_task.model_bind, "model_dump")
        else dict(admitted_task.model_bind)
    )
    rebuilt_bind = False
    if raw_bind.get("capability_id") not in CAPABILITY_IDS:
        raw_bind["capability_id"] = SESSION_DRIVER_CAPABILITY
        rebuilt_bind = True
    model_bind = CapabilityBind.from_json(raw_bind)
    if rebuilt_bind:
        from finance_cli.commands import agent_cmd as _agent_cmd

        admitted_task = _agent_cmd.build_admitted_task_for_job(
            job_id,
            agent_name=admitted_task.operation.operation.name,
            objective=admitted_task.objective,
            model_bind=model_bind,
            tool_definitions=[
                dict(td.definition)
                for td in (admitted_task.execution_snapshot.provider_tool_definitions or ())
            ],
        )
    provider = AnthropicProvider()
    models: dict[str, ModelRegistryEntry] = dict(INITIAL_MODEL_REGISTRY.models)
    _ensure_anthropic_model_entry(models, model_bind.upstream_model)
    registry = ProductModelRegistry(
        schema=INITIAL_MODEL_REGISTRY.schema,
        revision=model_bind.registry_revision,
        models=models,
    )
    _model_authority_current.INITIAL_MODEL_REGISTRY = registry
    _transport_provider_base.INITIAL_MODEL_REGISTRY = registry
    workspace_path = (
        Path(data_dir) if data_dir is not None else Path(get_db_path()).parent
    ).expanduser().resolve()
    continue_request_id = f"req-continue-{job_id}-{uuid4().hex[:12]}"
    # Resolved (and owner-gated) by the caller before it revived the job.
    auth_cfg: dict[str, Any] = dict(auth_config)
    bound_exec: BoundCapabilityExecution
    try:
        resume_actor_id = str(expected_user_id or "1")
        frozen_handle = CredentialHandle(
            handle_id=model_bind.credential_ref,
            provider=model_bind.provider,
            principal=model_bind.credential_principal,
            tenant_id=_GATEWAY_TENANT_ID,
            actor_id=resume_actor_id if model_bind.credential_principal == "user" else None,
        )
        resume_auth_ctx = AuthContext(
            run_mode=model_bind.run_mode,
            actor_id=resume_actor_id,
            tenant_id=_GATEWAY_TENANT_ID,
            user_provider_handles=(
                {model_bind.provider: frozen_handle}
                if model_bind.credential_principal == "user"
                else {}
            ),
            service_provider_handles=(
                {model_bind.provider: frozen_handle}
                if model_bind.credential_principal != "user"
                else {}
            ),
            entitled_capabilities=CAPABILITY_IDS,
            entitled_model_keys=frozenset(registry.models.keys()),
            allow_service_for_interactive=True,
        )
        resume_resolver = CapabilityExecutionResolver(
            registry=registry,
            selection_policy=INITIAL_MODEL_SELECTION_POLICY,
            auth_context=resume_auth_ctx,
            credential_materializer=lambda h: MaterializedCredential(handle=h, auth_config=auth_cfg),
            adapter_resolver=lambda _adapter_id: provider,
            trusted_channel="cli",
        )
        bound_exec = resume_resolver.with_frozen_credential(
            model_bind, auth_cfg
        ).materialize_bind(model_bind)
        log.info(
            "gateway_materialize_frozen_bind job_id=%s credential_ref=%s model=%s",
            job_id,
            model_bind.credential_ref,
            model_bind.upstream_model,
        )
    except Exception:
        log.debug("frozen bind re-materialization failed; using direct bind", exc_info=True)
        bound_exec = BoundCapabilityExecution(
            bind=model_bind,
            registry=registry,
            adapter=provider,
            auth_config=auth_cfg,
            resolver=None,
        )
    cont_role = str(admitted_task.operation.operation.name or "author").strip().lower()
    if cont_role not in {"author", "driver", "advisor", "reviewer"}:
        cont_role = "author"
    cont_route = f"{model_bind.provider}/{model_bind.upstream_model}"
    db_file = workspace_path / "finance.db"
    workspace = str(workspace_path)
    granted_tool_defs = [
        dict(td.definition)
        for td in (admitted_task.execution_snapshot.provider_tool_definitions or ())
    ]
    granted_tool_ids = frozenset(
        entry.tool_id for entry in admitted_task.tool_grant.tools
    )
    inproc_mcp = _InProcessFinanceMcpClient(
        workspace_path,
        granted_tool_defs,
        expected_user_id=expected_user_id,
    )
    jobs_dir = workspace_path / ".gateway_jobs"
    jobs_dir.mkdir(parents=True, exist_ok=True)
    approval_db_path = jobs_dir.resolve() / "approvals.sqlite3"
    approval_store = SQLiteApprovalStore(approval_db_path)
    tenant_uid = str(expected_user_id or "1")
    continuation_run_context = _finance_run_context(
        user_id=tenant_uid,
        request_id=continue_request_id,
        session_id=f"resume-root:{job_id}",
        run_id=job_id,
        channel="cli",
        role="owner",
    )

    async def _park_on_approval(req: Any) -> Any:
        from finance_cli.telegram_bot.approval import resolve_human_gate_definition

        t_name = str(getattr(req, "tool_name", "") or "")
        t_input = dict(getattr(req, "tool_input", None) or {})
        t_call_id = str(getattr(req, "tool_call_id", "") or f"call_{uuid4().hex[:10]}")
        nonce = f"nonce_{uuid4().hex[:12]}"
        raw_gate_id = str(
            t_input.get("gate_id")
            or ("ledger_mutation_approval" if ("expect_plan" in t_input or "plan_hash" in t_input) else "")
        ).strip()
        gate_suffix = ""
        if raw_gate_id:
            try:
                gate_def = resolve_human_gate_definition(raw_gate_id)
                gate_suffix = f" [gate={gate_def['gate_id']}]"
            except ValueError:
                pass
        pol_req = build_approval_request(
            tool_call_id=t_call_id,
            tool_name=t_name,
            tool_class="mutating",
            tool_args_redacted=t_input,
            args_hash=hashlib.sha256(json.dumps(t_input, sort_keys=True).encode("utf-8")).hexdigest(),
            run_context=continuation_run_context,
            reason=f"Approval required for {t_name}{gate_suffix}",
        )
        pol_req = replace(
            pol_req,
            state="pending_user",
            authorization_mode="HUMAN",
            expires_at=None,
        )
        created = await approval_store.create(pol_req)
        await approval_store.park_executable_binding(
            approval_id=created.approval_id,
            job_id=job_id,
            tool_call_id=t_call_id,
            nonce=nonce,
            tenant_storage_id=tenant_uid,
            tool_name=t_name,
            prepared_call=PreparedToolCall(t_input, "mcp"),
            dispatch_context={"channel": "cli", "user_id": tenant_uid},
            credential_generation_ref=model_bind.credential_ref,
        )
        raise ApprovalPark(
            job_id=job_id,
            original_tool_call_id=t_call_id,
            approval_id=created.approval_id,
            nonce=nonce,
        )

    active_runner = (
        _ACTIVE_GATEWAY_RUNNERS.get(job_id)
        or _ACTIVE_GATEWAY_RUNNERS.get(workspace)
    )
    recorded_cont_summaries: list[SessionUsageSummary] = []
    recorded_cont_events: list[Any] = []
    preexisting_runner_hooks: tuple[Any, Any] | None = None
    if active_runner is None:
        root_log = EventLog()
        root_disp = UserScopedDispatcher(
            mcp_client=inproc_mcp,  # type: ignore[arg-type]
            local_tool_handlers={},
            needs_approval=needs_approval,
            request_approval=_park_on_approval,
            capability_bind=model_bind,
            event_log=root_log,
            allowed_mcp_tools_by_server={"finance-cli": granted_tool_ids},
            get_tool_definitions=inproc_mcp.get_tool_definitions,
            run_context=continuation_run_context,
        )
        active_runner = AgentRunner(
            root_log,
            root_disp,
            f"resume-root:{job_id}",
            capability_execution=bound_exec,
            mcp_client=inproc_mcp,  # type: ignore[arg-type]
            get_tool_definitions=inproc_mcp.get_tool_definitions,
            on_usage=lambda ev: recorded_cont_events.append(ev),
            on_session_summary=lambda s: recorded_cont_summaries.append(s),
            user_id=tenant_uid,
            request_id=continue_request_id,
            billing_mode="metered",
            rate_table_version="v1",
            channel="cli",
            agent_session_log=_InMemoryDurableSessionLog(),  # type: ignore[arg-type]
            workspace_dir=workspace,
        )
        setattr(active_runner, "_workspace_dir", workspace)
    else:
        preexisting_runner_hooks = (
            getattr(active_runner, "_on_usage", None),
            getattr(active_runner, "_on_session_summary", None),
        )
        active_runner._on_usage = _chain_continuation_hook(
            preexisting_runner_hooks[0], recorded_cont_events.append
        )
        active_runner._on_session_summary = _chain_continuation_hook(
            preexisting_runner_hooks[1], recorded_cont_summaries.append
        )

    child_log = EventLog()
    child_disp = UserScopedDispatcher(
        mcp_client=inproc_mcp,  # type: ignore[arg-type]
        local_tool_handlers={},
        needs_approval=needs_approval,
        request_approval=_park_on_approval,
        capability_bind=model_bind,
        event_log=child_log,
        allowed_mcp_tools_by_server={"finance-cli": granted_tool_ids},
        get_tool_definitions=lambda: list(granted_tool_defs),
        run_context=continuation_run_context,
    )
    provenance = TaskResultProvenance(
        admitted_task_digest=admitted_task.admitted_task_digest,
        model_bind_digest=admitted_task.model_bind_digest,
        capability_binding_digest=admitted_task.capability_binding_digest,
        tool_grant_digest=admitted_task.tool_grant_digest,
    )
    reconstructed_messages: list[dict[str, Any]] = [
        dict(m) for m in (prior_messages or ()) if isinstance(m, Mapping)
    ]
    if not reconstructed_messages:
        reconstructed_messages = [
            {"role": "user", "content": str(admitted_task.objective or "Continue task")},
        ]
    parent_messages: list[ParentMessage] = []
    if steer_message:
        reconstructed_messages.append({"role": "user", "content": str(steer_message)})
    try:
        try:
            return await active_runner.resume_sub_agent(
                original_task_id=job_id,
                reconstructed_messages=reconstructed_messages,
                parent_messages=parent_messages,
                capability_execution=bound_exec,
                skill_name=admitted_task.operation.operation.name,
                logical_task=admitted_task.logical_task,
                attempt=admitted_task.attempt,
                result_requirement=admitted_task.result_requirement,
                result_provenance=provenance,
                system_prompt=admitted_task.execution_snapshot.system_prompt,
                dispatcher=child_disp,
                sub_session=None,
                excluded_tools=set(),
                admitted_task=admitted_task,
                bind_job_runner=lambda _r: None,
                usage_aggregator=active_runner._aggregator,
            )
        except ApprovalPark as park_exc:
            parked_res = terminal_task_result(
                admitted_task,
                status="awaiting_approval",
                reason=f"approval:{park_exc.approval_id} call:{park_exc.original_tool_call_id}",
                tools_used=(),
            )
            return parked_res, None
    finally:
        if preexisting_runner_hooks is not None:
            active_runner._on_usage, active_runner._on_session_summary = preexisting_runner_hooks
        _record_continuation_usage(
            db_file,
            job_id=job_id,
            role=cont_role,
            route=cont_route,
            model_bind=model_bind,
            summaries=recorded_cont_summaries,
            events=recorded_cont_events,
            continue_request_id=continue_request_id,
        )


def _canonical_model_key(raw_model: str | None, *, default_model: str = "claude-sonnet-4-6") -> str:
    candidate = str(raw_model or "").strip() or default_model
    if "." in candidate and candidate.split(".", 1)[0] in {"anthropic", "openai", "codex", "xai"}:
        return candidate
    if candidate.startswith("gpt-"):
        return f"openai.{candidate}"
    return f"anthropic.{candidate}"


def _upstream_model_id(raw_model: str | None, *, default_model: str = "claude-sonnet-4-6") -> str:
    candidate = str(raw_model or "").strip() or default_model
    if "." in candidate and candidate.split(".", 1)[0] in {"anthropic", "openai", "codex", "xai"}:
        return candidate.split(".", 1)[1]
    return candidate


def _ensure_anthropic_model_entry(
    models: dict[str, ModelRegistryEntry],
    model_id: str,
) -> str:
    upstream = _upstream_model_id(model_id)
    key = _canonical_model_key(upstream)
    existing = models.get(key)
    if existing is None or existing.adapter != "anthropic.messages":
        for candidate_key, candidate_entry in models.items():
            if (
                candidate_entry.provider == "anthropic"
                and candidate_entry.upstream_model == upstream
                and candidate_entry.adapter == "anthropic.messages"
                and candidate_entry.route == "anthropic.public"
            ):
                key = candidate_key
                existing = candidate_entry
                break

    if (
        existing is not None
        and existing.adapter == "anthropic.messages"
        and existing.route == "anthropic.public"
        and existing.lifecycle == "active"
        and existing.capabilities.get(SESSION_DRIVER_CAPABILITY) == "user_selectable"
        and "none" in existing.supported_efforts
    ):
        return key

    protocol_profile = (
        existing.protocol_profile
        if existing is not None and existing.adapter == "anthropic.messages"
        else "messages.adaptive"
    )
    supported_efforts = (
        frozenset({"none"})
        if protocol_profile == "messages.standard"
        else frozenset({"none", "low", "medium", "high", "xhigh", "max"})
    )
    default_effort = "none" if protocol_profile == "messages.standard" else "high"
    models[key] = ModelRegistryEntry(
        key=key,
        label=existing.label if existing is not None else upstream,
        provider="anthropic",
        upstream_model=upstream,
        adapter="anthropic.messages",
        protocol_profile=protocol_profile,
        route="anthropic.public",
        lifecycle="active",
        capabilities=MappingProxyType(
            {
                **(dict(existing.capabilities) if existing is not None else {}),
                SESSION_DRIVER_CAPABILITY: "user_selectable",
                "session.compact": "internal",
            }
        ),
        supported_efforts=supported_efforts,
        default_effort=default_effort,
        features=frozenset({"streaming", "vision", "tools"}),
        reported_identities=frozenset(
            (set(existing.reported_identities) if existing is not None else set()) | {upstream}
        ),
        compat=_STANDARD_ANTHROPIC_COMPAT,
    )
    return key


_RESTRICTED_POLICY_IDS: set[int] = set()


def _build_gateway_model_authority(
    settings: GatewaySettings,
) -> tuple[ProductModelRegistry, ProductModelSelectionPolicy]:
    """Construct ProductModelRegistry and ProductModelSelectionPolicy from ai_model_catalog.yaml."""
    models: dict[str, ModelRegistryEntry] = dict(INITIAL_MODEL_REGISTRY.models)
    configured_allowed = [
        model.strip() for model in (settings.allowed_models or []) if model and model.strip()
    ]
    catalog_models: list[str] = [
        settings.model,
        "claude-sonnet-4-6",
        "claude-opus-4-6",
        "claude-haiku-4-5-20251001",
        "claude-haiku-4-5",
        "claude-sonnet-5-5",
        "claude-opus-5-5",
        "claude-haiku-5-5",
        *configured_allowed,
    ]
    try:
        raw_catalog = yaml.safe_load(_AI_MODEL_CATALOG_PATH.read_text(encoding="utf-8")) or {}
        for item in raw_catalog.get("models") or ():
            if not isinstance(item, dict):
                continue
            provider_raw = str(item.get("provider") or "").strip().lower()
            prefix = str(item.get("prefix") or "").strip()
            if provider_raw in {"claude", "anthropic"} and prefix:
                catalog_models.append(prefix)
    except Exception:
        log.warning("Failed reading ai_model_catalog.yaml; using baseline model set", exc_info=True)

    admitted_keys: set[str] = set()
    for model_id in catalog_models:
        if not model_id:
            continue
        key = _canonical_model_key(model_id)
        if key.startswith("anthropic."):
            admitted_keys.add(_ensure_anthropic_model_entry(models, model_id))
        elif key in models:
            admitted_keys.add(key)

    default_key = _ensure_anthropic_model_entry(models, settings.model)
    admitted_keys.add(default_key)
    driver_policy = INITIAL_MODEL_SELECTION_POLICY.capabilities[SESSION_DRIVER_CAPABILITY]
    if configured_allowed:
        restricted_keys = {
            _ensure_anthropic_model_entry(models, model_id) for model_id in configured_allowed
        }
        if default_key not in restricted_keys:
            default_key = sorted(restricted_keys)[0]
        allowed_keys = restricted_keys
    else:
        allowed_keys = set(driver_policy.allowed_model_keys) | admitted_keys

    default_entry = models[default_key]
    default_effort = (
        "high"
        if settings.thinking and "high" in default_entry.supported_efforts
        else "none"
    )
    registry = ProductModelRegistry(
        schema=INITIAL_MODEL_REGISTRY.schema,
        revision=INITIAL_MODEL_REGISTRY.revision,
        models=models,
    )
    _model_authority_current.INITIAL_MODEL_REGISTRY = registry
    _transport_provider_base.INITIAL_MODEL_REGISTRY = registry

    selection_policy = replace(
        INITIAL_MODEL_SELECTION_POLICY,
        capabilities={
            **INITIAL_MODEL_SELECTION_POLICY.capabilities,
            SESSION_DRIVER_CAPABILITY: replace(
                driver_policy,
                default=CapabilityDefault(
                    kind="model",
                    model_key=default_key,
                    effort=default_effort,
                ),
                allowed_model_keys=frozenset(allowed_keys),
            ),
        },
    )
    selection_policy.admit_registry(registry)
    if configured_allowed:
        _RESTRICTED_POLICY_IDS.add(id(selection_policy))
    else:
        _RESTRICTED_POLICY_IDS.discard(id(selection_policy))
    return registry, selection_policy


def _strip_selection_auth_fields(raw_auth: Mapping[str, Any] | None) -> dict[str, Any]:
    if not isinstance(raw_auth, Mapping):
        return {}
    return {
        key: value
        for key, value in raw_auth.items()
        if key not in _SELECTION_AUTH_CONFIG_KEYS
    }


def _resolve_capability_execution_for_turn(
    *,
    registry: ProductModelRegistry,
    selection_policy: ProductModelSelectionPolicy,
    provider: AnthropicProvider,
    model_id: str | None,
    default_model: str,
    thinking: bool,
    session_auth: Any,
    fallback_auth: Mapping[str, Any],
    user_id: str,
    channel: str | None,
    existing_execution: BoundCapabilityExecution | None = None,
    allow_policy_admit: bool = True,
) -> BoundCapabilityExecution:
    target_upstream = _upstream_model_id(model_id, default_model=default_model)
    if (
        existing_execution is not None
        and isinstance(existing_execution, BoundCapabilityExecution)
        and (model_id is None or existing_execution.bind.upstream_model == target_upstream)
    ):
        return existing_execution

    models = dict(registry.models)
    target_key = _ensure_anthropic_model_entry(models, target_upstream)
    driver_policy = selection_policy.capabilities[SESSION_DRIVER_CAPABILITY]
    restricted = id(selection_policy) in _RESTRICTED_POLICY_IDS
    need_registry_update = target_key not in registry.models
    need_policy_update = (
        target_key not in driver_policy.allowed_model_keys
        and (allow_policy_admit or not restricted)
    )
    if need_registry_update or need_policy_update:
        if need_registry_update:
            registry = ProductModelRegistry(
                schema=registry.schema,
                revision=registry.revision,
                models=models,
            )
            _model_authority_current.INITIAL_MODEL_REGISTRY = registry
            _transport_provider_base.INITIAL_MODEL_REGISTRY = registry
        if need_policy_update:
            selection_policy = replace(
                selection_policy,
                capabilities={
                    **selection_policy.capabilities,
                    SESSION_DRIVER_CAPABILITY: replace(
                        driver_policy,
                        allowed_model_keys=frozenset(
                            set(driver_policy.allowed_model_keys) | {target_key}
                        ),
                    ),
                },
            )
    if isinstance(session_auth, Mapping):
        raw_auth = dict(session_auth)
    elif hasattr(session_auth, "to_dict"):
        try:
            raw_auth = dict(session_auth.to_dict())
        except Exception:
            raw_auth = dict(fallback_auth)
    else:
        raw_auth = dict(fallback_auth)

    clean_auth = _strip_selection_auth_fields(raw_auth)
    clean_auth.setdefault("provider", "anthropic")
    clean_auth.setdefault("billing_mode", "metered")
    if "auth_mode" not in clean_auth:
        if clean_auth.get("auth_token"):
            clean_auth["auth_mode"] = "oauth"
        else:
            clean_auth["auth_mode"] = "api"
            clean_auth.setdefault("api_key", "sk-ant-placeholder")
    env_base_url = str(os.getenv("ANTHROPIC_BASE_URL", "") or "").strip()
    if env_base_url and not clean_auth.get("base_url") and not clean_auth.get("baseURL"):
        clean_auth["base_url"] = env_base_url

    principal = "user" if clean_auth.get("billing_mode") == "byok" else "service"
    actor_id = str(user_id or "0").strip() or "0"
    default_handle_id = (
        existing_execution.bind.credential_ref
        if existing_execution is not None and isinstance(existing_execution, BoundCapabilityExecution)
        else f"gateway-{principal}-{actor_id}"
    )
    handle = CredentialHandle(
        handle_id=default_handle_id,
        provider="anthropic",
        principal=principal,
        tenant_id=_GATEWAY_TENANT_ID,
        actor_id=actor_id if principal == "user" else None,
    )
    auth_ctx = AuthContext(
        run_mode="interactive",
        actor_id=actor_id,
        tenant_id=_GATEWAY_TENANT_ID,
        user_provider_handles={"anthropic": handle} if principal == "user" else {},
        service_provider_handles={"anthropic": handle} if principal == "service" else {},
        entitled_capabilities=CAPABILITY_IDS,
        entitled_model_keys=frozenset(registry.models.keys()),
        allow_service_for_interactive=True,
    )
    resolver = CapabilityExecutionResolver(
        registry=registry,
        selection_policy=selection_policy,
        auth_context=auth_ctx,
        credential_materializer=lambda h: MaterializedCredential(
            handle=h,
            auth_config=clean_auth,
        ),
        adapter_resolver=lambda _adapter_id: provider,
        trusted_channel=channel,
    )
    target_entry = registry.require(target_key)
    effort = (
        "high"
        if thinking and "high" in target_entry.supported_efforts
        else "none"
    )
    resolved_execution = resolver.resolve(
        SESSION_DRIVER_CAPABILITY,
        explicit_intent=ModelSelectionIntent(
            model_key=target_key,
            effort=effort,
            source="explicit_user",
        ),
    )
    if existing_execution is not None and isinstance(existing_execution, BoundCapabilityExecution):
        object.__setattr__(existing_execution, "bind", resolved_execution.bind)
        object.__setattr__(existing_execution, "registry", resolved_execution.registry)
        object.__setattr__(existing_execution, "auth_config", resolved_execution.auth_config)
        object.__setattr__(existing_execution, "resolver", resolver)
        existing_execution.validate()
        return existing_execution
    return resolved_execution


def _is_credentials_unavailable_body(body: bytes) -> bool:
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return False
    if not isinstance(payload, dict):
        return False
    error = payload.get("error")
    if error == "credentials_unavailable":
        return True
    detail = payload.get("detail")
    return isinstance(detail, dict) and detail.get("error") == "credentials_unavailable"


def _truthy_tool_input(value: Any, *, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, str):
        return value.lower() in {"true", "1", "yes"}
    return bool(value)


def _dedup_cross_format_requires_key_only_approval(
    tool_name: str,
    tool_input: dict | None,
) -> bool:
    return False


# Every call CashNerd's `needs_approval` flags asks a human. The gateway's
# single-user policy decides by tool class from operator run settings, whose
# default (`approve_all`) would approve those calls with no card, and its
# delegated-run path reads the same settings directly. Pinning the settings
# around each request makes that decision independent of any settings file.
_CASHNERD_APPROVAL_SETTINGS = ApprovalSettings(approval_policy="ask_all", approve_live_orders=False)


class CashNerdApprovalSettingsMiddleware:
    """Run every gateway request, and the tasks it starts, under CashNerd's approval mode."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        with pin_approval_settings(_CASHNERD_APPROVAL_SETTINGS):
            await self.app(scope, receive, send)


def _new_user_message_chars(body: Any) -> int:
    """Characters of the turn's new message: the last user message of a `/api/chat` body."""
    messages = body.get("messages") if isinstance(body, Mapping) else None
    for message in reversed(messages if isinstance(messages, list) else []):
        if not isinstance(message, Mapping) or message.get("role") != "user":
            continue
        content = message.get("content")
        if isinstance(content, str):
            return len(content)
        if isinstance(content, list):
            return sum(
                len(block["text"])
                for block in content
                if isinstance(block, Mapping) and isinstance(block.get("text"), str)
            )
        return 0
    return 0


class ChatMessageLengthMiddleware:
    """Refuse a chat message longer than `MAX_CHAT_MESSAGE_CHARS` before anything reads it.

    The web chat router refuses it first (same constant, same 413 body); this is the gateway's one check
    for its other callers (Telegram, remote MCP). A longer message cannot be answered: the model provider
    refuses it (429 "Usage credits are required for long context requests") and no retry changes that.
    """

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        if scope.get("type") != "http" or scope.get("method") != "POST" or scope.get("path") != "/api/chat":
            await self.app(scope, receive, send)
            return
        chunks: list[bytes] = []
        while True:
            message = await receive()
            if message["type"] != "http.request":
                return  # the client went away before its body arrived: nothing to answer
            chunks.append(message.get("body", b""))
            if not message.get("more_body", False):
                break
        raw = b"".join(chunks)
        try:
            length = _new_user_message_chars(json.loads(raw))
        except ValueError:
            length = 0  # not JSON: the chat route's own validation answers it
        if length > MAX_CHAT_MESSAGE_CHARS:
            response = JSONResponse(
                {
                    "error": "message_too_long",
                    "message": (
                        f"This message is too long ({length:,} characters; the limit is "
                        f"{MAX_CHAT_MESSAGE_CHARS:,}). Shorten it and send again."
                    ),
                    "length": length,
                    "limit": MAX_CHAT_MESSAGE_CHARS,
                },
                status_code=413,
            )
            await response(scope, receive, send)
            return
        replayed = False

        async def replay() -> dict[str, Any]:
            nonlocal replayed
            if replayed:
                return await receive()
            replayed = True
            return {"type": "http.request", "body": raw, "more_body": False}

        await self.app(scope, replay, send)


class GatewayInitCredentialStatusMiddleware:
    """Rewrite gateway credential-missing init responses to product error status."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        if scope.get("type") != "http" or scope.get("path") != _CHAT_INIT_PATH:
            await self.app(scope, receive, send)
            return

        start_message: dict[str, Any] | None = None
        body_parts: list[bytes] = []

        async def send_wrapper(message: dict[str, Any]) -> None:
            nonlocal start_message
            if message["type"] == "http.response.start":
                start_message = message
                return

            if message["type"] != "http.response.body" or start_message is None:
                await send(message)
                return

            body_parts.append(message.get("body", b""))
            if message.get("more_body", False):
                return

            body = b"".join(body_parts)
            response_start = dict(start_message)
            if (
                response_start.get("status") == 401
                and _is_credentials_unavailable_body(body)
            ):
                response_start["status"] = 402
            await send(response_start)
            await send({**message, "body": body})
            start_message = None

        await self.app(scope, receive, send_wrapper)
        if start_message is not None:
            await send(start_message)


async def _stream_cleanup_wrapper(body_iterator, *, cleanup):
    try:
        async for chunk in body_iterator:
            yield chunk
    finally:
        cleanup()


async def _on_tool_result(ctx: ToolResultContext) -> None:
    strip_code_execute_base64_hook(ctx)


def _make_activate_skill_hook(
    session: Any,
    chain: Any | None = None,
) -> Any:
    """Return an on_tool_result hook that persists activate_skill() calls."""

    async def _hook(ctx: ToolResultContext) -> list[dict[str, Any]] | None:
        if chain is not None:
            await chain(ctx)
        if ctx.tool_name != "activate_skill" or ctx.error:
            return None

        skill_name = (ctx.tool_input or {}).get("name")
        if not skill_name or skill_name in _NON_ACTIVATABLE_SKILLS:
            return None

        profile = load_skill_profile(skill_name)
        if profile is None or not profile.tool_packs or not profile.tool_packs_enabled:
            return None

        conv_id = get_conversation_id()
        if conv_id:
            activated: dict[str, str] = getattr(session, "_activated_skills", {})
            activated[conv_id] = skill_name
            session._activated_skills = activated
        return None

    return _hook


def _fallback_capability_bind(model_id: str = "claude-sonnet-4-6") -> CapabilityBind:
    return CapabilityBind(
        schema_version="1.0",
        capability_id=SESSION_DRIVER_CAPABILITY,
        model_key=f"anthropic.{model_id}",
        provider="anthropic",
        upstream_model=model_id,
        adapter="anthropic.messages",
        protocol_profile="messages.adaptive",
        route="anthropic.public",
        effort="high",
        credential_principal="service",
        credential_ref="gateway-default",
        run_mode="interactive",
        registry_revision=INITIAL_MODEL_REGISTRY.revision,
        policy_revision=INITIAL_MODEL_SELECTION_POLICY.revision,
        selection_source="capability_default",
    )


def _finance_run_context(
    *,
    user_id: str,
    request_id: str,
    session_id: str,
    channel: str,
    role: str,
    run_id: str | None = None,
) -> RunContext:
    """The run identity a finance dispatcher or approval request carries; finance tools declare no citation registry."""
    return RunContext(
        user_id=user_id,
        request_id=request_id,
        session_id=session_id,
        run_id=run_id,
        channel=channel,
        decider_role=role,
        registry_scope=NoRegistryScope(),
    )


class OperatorSeatRefused(NoCredentialError, LookupError):
    """The operator's OAuth seat, refused to a run that is not the deployment owner's.

    A `NoCredentialError` where the gateway resolves credentials (typed
    `credentials_unavailable`), and a `LookupError` where the transport
    materializes a service credential (typed `credential_unavailable`).
    """


def _anthropic_material_config(raw: str) -> dict[str, str]:
    """Auth fields for Anthropic key material: OAuth (`sk-ant-oat…`) rides as a bearer, anything else as an API key."""
    if raw.startswith("sk-ant-oat"):
        return {"auth_mode": "oauth", "auth_token": raw}
    return {"auth_mode": "api", "api_key": raw}


def _operator_credential_for_run(auth_config: Mapping[str, Any], *, run_owner: bool) -> dict[str, Any]:
    """The operator's credential as one run may use it.

    An operator OAuth seat (`sk-ant-oat…` material) serves only the deployment
    owner's runs, so a non-owner never receives its bearer. An operator API key
    serves every run.
    """
    cfg = dict(auth_config)
    if str(cfg.get("auth_token") or "").startswith("sk-ant-oat") and not run_owner:
        raise OperatorSeatRefused(
            "The operator's Anthropic subscription seat serves only the deployment owner; "
            "connect your own Anthropic key."
        )
    cfg[ANTHROPIC_OPERATOR_SEATS_ADMITTED_FIELD] = run_owner
    return cfg


# The call a UserScopedDispatcher is running in this task, the approval a person gave it on a surface, and the
# preview its approval card shows (``card``, for a tool whose card is its own preview).
_DISPATCHING_CALL: ContextVar[dict[str, Any] | None] = ContextVar("finance_dispatching_call", default=None)


def _dispatching_card() -> dict[str, Any]:
    call = _DISPATCHING_CALL.get()
    return dict(call.get("card") or {}) if call is not None else {}


class _UserScopedMcpClient:
    """The finance MCP client as one user's dispatcher reaches it: every call leaves through `scoped_call_input`, with
    the dispatcher's user context and the approval a person gave the running call, whichever path dispatched it.

    The runner dispatches prepared calls (`prepare_tool_call_async` + `dispatch_prepared`) and never `dispatch`, so a
    user's context added in `dispatch` never reached the tools: since be1a4a98 (ai-agent-gateway 0.15 -> 0.26) web and
    Telegram chat calls ran on the MCP process's default ledger, and a `_user_db_path` the model wrote went through."""

    def __init__(self, inner: Any, user_paths: Mapping[str, str] | None) -> None:
        self._inner = inner
        self._user_paths = dict(user_paths) if user_paths else None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def _outgoing(self, tool_input: Any) -> Any:
        from agent_gateway.tool_policy_registry import PreparedToolCall

        call = _DISPATCHING_CALL.get()
        approval = call["approval"] if call is not None else None
        if isinstance(tool_input, PreparedToolCall):
            return PreparedToolCall(
                scoped_call_input(tool_input.prepared_input, self._user_paths, approval), tool_input.exact_backend
            )
        if isinstance(tool_input, Mapping):
            return scoped_call_input(tool_input, self._user_paths, approval)
        return tool_input

    async def call_tool(self, name: str, tool_input: Any = None, *args: Any, **kwargs: Any) -> Any:
        return await self._inner.call_tool(name, self._outgoing(tool_input), *args, **kwargs)

    async def call_tool_reporting(self, name: str, tool_input: Any = None, *args: Any, **kwargs: Any) -> Any:
        return await self._inner.call_tool_reporting(name, self._outgoing(tool_input), *args, **kwargs)


class UserScopedDispatcher(ToolDispatcher):
    """A dispatcher bound to one user: every finance tool call it sends carries that user's context
    (`_UserScopedMcpClient`)."""

    def __init__(self, *, user_paths: dict[str, str] | None = None, **kwargs) -> None:
        if "capability_bind" not in kwargs or kwargs["capability_bind"] is None:
            kwargs["capability_bind"] = _fallback_capability_bind()
        kwargs.setdefault("role", "owner")
        existing_interceptors = kwargs.get("interceptors")
        if isinstance(existing_interceptors, list) and existing_interceptors:
            def _user_gate_status(year: int) -> dict[str, Any]:
                from finance_cli import db as finance_db
                from finance_cli import tax_review

                db_p = (user_paths or {}).get("_user_db_path")
                u_id = (user_paths or {}).get("_user_id")
                target_path = Path(db_p) if db_p else None
                with finance_db.connect(target_path, busy_timeout=5000, expected_user_id=u_id) as conn:
                    return tax_review.gate_status(conn, year=year)

            kwargs["interceptors"] = [
                *existing_interceptors,
                make_tax_review_gate_interceptor(_user_gate_status),
            ]
        super().__init__(**kwargs)
        self._user_paths = user_paths
        self._mcp = _UserScopedMcpClient(self._mcp, user_paths)

    async def _bind_to_preview(self, tool_name: str, tool_input: dict[str, Any]) -> tuple[Any, Any] | None:
        """For a tool whose approval card is its own preview (``approval_preview``), a call that saves: run it as a
        preview first. The preview's ``approval_card`` becomes the card (``_dispatching_card``) and its plan hash the
        call's ``expect_plan``, so approving saves exactly what the card showed and the model never carries the hash.
        Returns the preview as the call's result (no card, nothing saved) when it has no card to approve: an error,
        nothing new to save, or totals that hold the import; else None, with ``tool_input`` bound and the card set."""
        if is_preview_call(tool_name, tool_input):
            return None
        meta = tool_registry.get(tool_name)
        if meta is None or not meta.approval_preview or meta.preview_arg is None:
            return None
        arg_name, preview_val = meta.preview_arg
        preview, error = await self._mcp.call_tool(tool_name, {**tool_input, arg_name: preview_val})
        data = preview.get("data") if isinstance(preview, Mapping) else None
        card = data.get("approval_card") if isinstance(data, Mapping) else None
        if error is not None or not isinstance(card, Mapping):
            return preview, error
        if data.get("plan_hash"):
            tool_input["expect_plan"] = data["plan_hash"]
        call = _DISPATCHING_CALL.get()
        if call is not None:
            call["card"] = dict(card)
        return None

    # The approval card shows the bound preview (``_bind_to_preview``) ahead of the call's arguments, on either
    # approval path: the pending-tools transport and the approval-store lifecycle.
    def _approval_transport_input(self, tool_name: str, tool_input: Dict[str, Any]) -> Dict[str, Any]:
        return {**_dispatching_card(), **super()._approval_transport_input(tool_name, tool_input)}

    def _redact_for_approval_request(self, tool_name: str, tool_input: Dict[str, Any]) -> tuple[dict[str, Any], str]:
        redacted, args_hash = super()._redact_for_approval_request(tool_name, tool_input)
        return {**_dispatching_card(), **redacted}, args_hash

    # The web card's answer window (finance-web ApprovalCard) closes with a vote whose
    # reason is APPROVAL_EXPIRED_REASON; ai-agent-gateway 0.32.1 has no approval clock
    # and records every "no" as the user's denial. The decided event and what the model
    # reads say the request expired unanswered instead.
    @staticmethod
    def _approval_denial_message(reason: str | None) -> str:
        if reason == APPROVAL_EXPIRED_REASON:
            return (
                "The approval request expired without an answer: the user neither approved nor "
                "denied it, and the tool did not run. Do not say the user denied it; tell them "
                "it expired and offer to ask again."
            )
        return ToolDispatcher._approval_denial_message(reason)

    def _emit_approval_decided(self, tool_call_id: str, tool_name: str, **kwargs: Any) -> Any:
        request = kwargs.get("request")
        reason = request.decision_reason if request is not None else kwargs.get("decision_reason")
        if reason == APPROVAL_EXPIRED_REASON and kwargs.get("outcome") == "denied":
            kwargs["outcome"] = "timeout"
            kwargs["decision_source"] = "approval_timeout"
        call = _DISPATCHING_CALL.get()
        if call is not None and call["tool_call_id"] == tool_call_id and kwargs.get("outcome") == "approved":
            call["approval"] = self._person_approval(request, kwargs.get("decision_source"), kwargs.get("approval_id"))
        return super()._emit_approval_decided(tool_call_id, tool_name, **kwargs)

    def _person_approval(self, request: Any, decision_source: Any, approval_id: Any) -> dict[str, Any] | None:
        """The approval a person gave on a surface, as the tool receives it; None for automatic approvals."""
        if request is not None:
            if request.decision != "approved" or request.decided_at is None:
                return None
            channel, approved_at, approval_id = request.channel, request.decided_at, request.approval_id
            decider = request.decider_id
        elif decision_source == "user_approved":
            channel = self._resolve_run_context().channel
            approved_at, decider = datetime.now(timezone.utc), None
        else:
            return None
        surface = approval_context.SURFACE_BY_CHANNEL.get(str(channel or "").lower())
        if surface is None:
            return None
        return {
            "surface": surface,
            "approved_at": approved_at.isoformat() if isinstance(approved_at, datetime) else str(approved_at),
            "approval_id": approval_id,
            "approved_by": decider,
        }

    # Every call runs here: the runner and `code_execute`'s bridge dispatch prepared calls, `dispatch` prepares and
    # arrives here too, and a call parked for approval runs after the vote here as well, with the decision it was
    # approved by (`executable_approval`): it was bound to its preview when it was first asked, so it is not previewed
    # again. What it sends the finance tools, the user's context included, is built at `_UserScopedMcpClient`.
    async def _dispatch_prepared_with_approval(
        self, tool_call_id: str, tool_name: str, prepared_call: Any, **kwargs: Any
    ) -> Any:
        from agent_gateway.tool_policy_registry import PreparedToolCall

        verified = kwargs.get("executable_approval")
        approval = self._person_approval(verified.decision, None, None) if verified is not None else None
        call_token = _DISPATCHING_CALL.set({"tool_call_id": tool_call_id, "approval": approval})
        try:
            if verified is None and isinstance(prepared_call, PreparedToolCall):
                tool_input = dict(prepared_call.prepared_input)
                previewed = await self._bind_to_preview(tool_name, tool_input)
                if previewed is not None:
                    return previewed
                if tool_input != prepared_call.prepared_input:
                    prepared_call = PreparedToolCall(tool_input, prepared_call.exact_backend)
            return await super()._dispatch_prepared_with_approval(tool_call_id, tool_name, prepared_call, **kwargs)
        except Exception as exc:
            capture_error(
                exc,
                source="gateway",
                endpoint=tool_name,
                context={"request_id": get_request_id() or "", "tool_name": tool_name},
                db_path=(self._user_paths or {}).get("_user_db_path"),
            )
            raise
        finally:
            _DISPATCHING_CALL.reset(call_token)


def _credit_purchase_url(settings: Any) -> str:
    base = (
        str(getattr(settings, "public_base_url", "") or "").strip()
        or str(os.getenv("CASHNERD_PUBLIC_BASE_URL", "") or "").strip()
        or str(os.getenv("FRONTEND_ORIGIN", "") or "").strip()
    ).rstrip("/")
    return f"{base}/settings/billing" if base else "/settings/billing"


def _credit_cta_message(settings: Any, prefix: str = "AI usage limit reached.") -> str:
    return f"{prefix} Buy credits in Billing settings: {_credit_purchase_url(settings)}"


def _billing_settings(settings: Any) -> Any:
    if hasattr(settings, "stripe_price_lite"):
        return settings
    return SimpleNamespace(stripe_price_lite=os.getenv("STRIPE_PRICE_LITE", ""))


def _load_user_billing_snapshot(settings: GatewaySettings, user_id: str) -> dict[str, Any]:
    """Load the Postgres billing fields needed by resolve_request()."""
    if not settings.database_url:
        return {"id": user_id, "user_id": user_id, "tier": "paid"}

    import psycopg2
    import psycopg2.extras

    with psycopg2.connect(
        settings.database_url,
        cursor_factory=psycopg2.extras.RealDictCursor,
    ) as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT id,
                       tier,
                       trial_ends_at,
                       lifetime_deal,
                       stripe_price_id,
                       anthropic_api_key_secret_ref,
                       anthropic_api_key_enc,
                       ai_egress_mode
                  FROM users
                 WHERE id = %s
                   AND deleted_at IS NULL
                """,
                (user_id,),
            )
            row = cursor.fetchone()
    if row is None:
        return {"id": user_id, "user_id": user_id, "tier": "paid"}
    return dict(row)


def _session_billing_mode(session: Any) -> str | None:
    auth_config = getattr(session, "auth_config", None)
    if isinstance(auth_config, dict):
        raw = auth_config.get("billing_mode")
    else:
        raw = getattr(auth_config, "billing_mode", None)
        if raw is None and hasattr(auth_config, "to_dict"):
            try:
                raw = auth_config.to_dict().get("billing_mode")
            except Exception:
                raw = None
    billing_mode = str(raw or "").strip().lower()
    return billing_mode or None


def _make_web_usage_hook(
    db_path: str,
    *,
    request_id: str | None,
    model: str | None,
    is_byok: bool,
    job_id: str | None = None,
    role: str | None = "author",
    route: str | None = None,
    credential_ref: str | None = None,
    operation: str = "web_chat",
):
    turn_counter = itertools.count()

    def _on_usage(event: "UsageEvent") -> None:
        if _is_child_usage(event):
            return
        turn = next(turn_counter)
        effective_request_id = request_id or get_request_id() or str(uuid4())
        eff_cred_ref = credential_ref
        event_bind = getattr(event, "capability_bind", None)
        if eff_cred_ref is None and isinstance(event_bind, Mapping):
            eff_cred_ref = event_bind.get("credential_ref")
        eff_model = getattr(event, "model", None) or model
        eff_route = route or (f"anthropic/{eff_model}" if eff_model else None)
        record_and_settle_cost(
            db_path,
            "claude",
            operation,
            dollars_to_usd6(getattr(event, "cost_usd", 0.0) or 0.0),
            idempotency_key=f"{operation}_{effective_request_id}_t{turn}",
            is_byok=is_byok,
            input_tokens=int(getattr(event, "input_tokens", 0) or 0),
            output_tokens=int(getattr(event, "output_tokens", 0) or 0),
            cache_creation_tokens=int(getattr(event, "cache_creation_tokens", 0) or 0),
            cache_read_tokens=int(getattr(event, "cache_read_tokens", 0) or 0),
            model=eff_model,
            request_id=effective_request_id,
            role=role,
            job_id=job_id,
            route=eff_route,
            credential_ref=eff_cred_ref,
        )

    return _on_usage


def _make_web_guardrail_post_runner_init(
    *,
    resolution: RequestResolution,
    settings: GatewaySettings,
):
    def _post_runner_init(runner: Any) -> None:
        original_run = runner.run

        def _terminate_with_error(message: str, *, status_code: int | None = None) -> None:
            event: dict[str, Any] = {"type": "error", "error": message}
            if status_code is not None:
                event["status_code"] = status_code
                event["code"] = "payment_required"
            runner._append(event)
            runner._append({"type": "stream_complete", "usage": {}})

        async def _guarded_run(*args, **kwargs):
            if resolution.action == "block":
                log.warning(
                    "web chat blocked by plan cap",
                    extra={
                        "request_id": get_request_id(),
                        "credits_available": resolution.credits_available,
                    },
                )
                _terminate_with_error(_credit_cta_message(settings), status_code=402)
                return None

            return await original_run(*args, **kwargs)

        runner.run = _guarded_run

    return _post_runner_init

def _is_child_usage(event: Any) -> bool:
    """A usage event of a delegated child runner (`run_agent`): its session id is `sub<n>:<parent session>`."""
    ev_sid = str(getattr(event, "session_id", "") or get_session_id() or "")
    return ev_sid.startswith("sub") or bool(getattr(event, "parent_session_id", None))


class _SpendCeiling:
    def __init__(self, runner: Any, limit_usd: float, children_only: bool, start_usd: float, on_reached: Any) -> None:
        self.runner = runner
        self.limit_usd = limit_usd
        self.children_only = children_only
        self.start_usd = start_usd
        self.on_reached = on_reached
        self.reached = False


class _TurnSpend:
    """What one chat turn has spent on model calls, and the dollar ceilings its runners are held to.

    It is the turn's usage callback (`AgentRunner(on_usage=...)`: one event per model call, the events the cost rows
    are written from; a delegated child reports through its parent's), wrapping the channel's own. A runner whose
    ceiling is reached is stopped with `AgentRunner.request_operator_pause()`: it ends at its next safe boundary, before
    the tools that model call asked for or its next model call, as `interrupted`, with the steps it completed kept.
    The root runner's ceiling counts its delegated children's calls too; a child's counts the children's calls from its
    start. ai-agent-gateway 0.32.1 has no supported spend ceiling of its own."""

    def __init__(self, on_usage: Callable[[Any], Any] | None) -> None:
        self._on_usage = on_usage
        self._spent_usd = {False: 0.0, True: 0.0}  # every call / the delegated children's calls
        self._ceilings: list[_SpendCeiling] = []

    def hold(
        self,
        runner: Any,
        limit_usd: float,
        *,
        children_only: bool,
        on_reached: Callable[[], None] | None = None,
    ) -> None:
        self._ceilings.append(
            _SpendCeiling(runner, float(limit_usd), children_only, self._spent_usd[children_only], on_reached)
        )

    async def __call__(self, event: Any) -> None:
        cost_usd = float(getattr(event, "cost_usd", 0.0) or 0.0)
        self._spent_usd[False] += cost_usd
        if _is_child_usage(event):
            self._spent_usd[True] += cost_usd
        for ceiling in self._ceilings:
            spent_usd = self._spent_usd[ceiling.children_only] - ceiling.start_usd
            if ceiling.reached or spent_usd < ceiling.limit_usd:
                continue
            ceiling.reached = True
            log.warning(
                "turn spend ceiling reached: spent $%.4f of $%.4f; stopping the run at its next safe boundary",
                spent_usd,
                ceiling.limit_usd,
            )
            ceiling.runner.request_operator_pause()
            if ceiling.on_reached is not None:
                ceiling.on_reached()
        if self._on_usage is not None:
            result = self._on_usage(event)
            if inspect.isawaitable(result):
                await result


def _install_runner_runtime_limits(
    runner: Any,
    *,
    per_turn_timeout: float | None,
    max_budget_usd: float | None,
    client_timeout: float | None,
    spend: _TurnSpend,
    child: bool = False,
    activity: "_TurnActivity | None" = None,
) -> None:
    """Enforce the per-step idle timeout, the client timeout and the dollar ceiling (`_TurnSpend`) on an AgentRunner.

    `spend` must be the `on_usage` the runner reports through (its own, or its parent's for a delegated `child`)."""
    runner._per_turn_timeout_limit = per_turn_timeout
    runner._max_budget_usd_limit = max_budget_usd
    runner._client_timeout_limit = client_timeout
    auth_cfg = getattr(runner, "_auth_config", None)
    if isinstance(auth_cfg, dict) and client_timeout is not None:
        auth_cfg["client_timeout"] = float(client_timeout)
    if max_budget_usd is not None:
        spend.hold(
            runner,
            max_budget_usd,
            children_only=child,
            on_reached=None if activity is None else (lambda: activity.stopped("spend", float(max_budget_usd))),
        )

    original_run: Any = getattr(runner, "run", None)
    if callable(original_run) and per_turn_timeout is not None and per_turn_timeout > 0:
        steps = activity or _TurnActivity()

        async def _timed_run(*args: Any, **kwargs: Any) -> Any:
            # `per_turn_timeout` bounds one step of the turn (a model call, a tool), not the whole turn and never the
            # user's reading: the clock restarts at each event the turn writes and stops while an approval card waits
            # for the user (`_TurnActivity`). Request count and cost are bounded by `ContainmentSettings` soft turn
            # ladders (`GatewaySettings.max_turns`) and `max_budget_usd` (`_TurnSpend`). A whole-turn clock cut every
            # teach-a-format turn at 120 s (bba3a8f4: register, stage,
            # test and activate with their cards took 165-180 s, 45-60 s of it the user reading the cards), cancelling
            # the activation card each time.
            started = time.monotonic()
            turn = asyncio.ensure_future(original_run(*args, **kwargs))
            try:
                while True:
                    quiet = time.monotonic() - max(started, steps.last_event)
                    remaining = float(per_turn_timeout) - quiet
                    if remaining <= 0 and not steps.waiting_on_user:
                        break
                    await asyncio.wait({turn}, timeout=1.0 if steps.waiting_on_user else max(remaining, 0.05))
                    if turn.done():
                        return turn.result()
            except BaseException:
                turn.cancel()
                raise
            turn.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await turn
            steps.stopped("step_time", float(per_turn_timeout))
            append_fn: Any = getattr(runner, "_append", None)
            if callable(append_fn):
                # The steps that already ran stand: the turn ends interrupted (its record and cards are kept and the
                # reply says why it stopped), not as an error to retry.
                append_fn(
                    {
                        "type": "stream_complete",
                        "usage": {},
                        "terminal_disposition": "interrupted",
                        "reason": "step_time_limit",
                    }
                )
            return None

        runner.run = _timed_run


def _usd_text(amount: float) -> str:
    return f"${amount:,.2f}" if amount >= 0.005 else "under $0.01"


def _stopped_notice(bound: str, limit: float | None) -> str:
    """The sentence a reply ends with when one of the turn's bounds stopped it: what happened and what the user can do.
    It is part of the reply, so the web, Telegram and the next turn's history all carry it."""
    if bound == "spend":
        why = f"this message reached its spending limit ({_usd_text(float(limit or 0.0))})"
    elif bound == "steps":
        why = "this message reached its step limit"
    else:
        why = f"one step went {float(limit or 0.0):.0f} seconds without finishing"
    return f"\n\nI stopped here because {why}. What I did so far is kept; send another message to continue."


class _TurnActivity:
    """What a turn's event log says about its progress: when it last wrote an event, whether an approval card is
    waiting for the user (open from its `tool_approval_request` to its `tool_approval_decided`, whichever path, the
    dispatcher's approval lifecycle or the request callback, asked), and which bound stopped it, if one did: the spend
    ceiling (`_TurnSpend`), the step clock (`_install_runner_runtime_limits`) or the step ladder (the runner's
    `soft_budget_steer` / `_final` / `_abort`: a model told to wrap up stops early even when it then finishes its reply).
    A stopped turn's reply ends with `_stopped_notice`, written just before its terminal; a spend stop on a reply that
    finished anyway (no tools asked) says nothing."""

    def __init__(self) -> None:
        self._open: set[str] = set()
        self.last_event = 0.0
        self._stopped_by: tuple[str, float | None] | None = None
        self._told = False

    @property
    def waiting_on_user(self) -> bool:
        return bool(self._open)

    def stopped(self, bound: str, limit: float | None = None) -> None:
        if self._stopped_by is None:
            self._stopped_by = (bound, limit)

    def watch(self, event_log: Any) -> None:
        append = event_log.append

        def observed_append(event: Dict[str, Any]) -> Any:
            kind, call_id = event.get("type"), str(event.get("tool_call_id") or "")
            if kind == "tool_approval_request":
                self._open.add(call_id)
            elif kind == "tool_approval_decided":
                self._open.discard(call_id)
            elif kind in ("soft_budget_steer", "soft_budget_final") or (
                kind == "stream_complete" and event.get("reason") == "soft_budget_abort"
            ):
                self.stopped("steps")
            if (
                kind == "stream_complete"
                and self._stopped_by is not None
                and not self._told
                and (self._stopped_by[0] == "steps" or event.get("terminal_disposition") == "interrupted")
            ):
                self._told = True
                append({"type": "text_delta", "text": _stopped_notice(*self._stopped_by)})
            self.last_event = time.monotonic()
            return append(event)

        event_log.append = observed_append


def _build_auth_config(settings: GatewaySettings) -> Dict[str, Any]:
    # Keep gateway auth isolated from process env because finance_cli also uses
    # ANTHROPIC_API_KEY for a separate categorization client. The operator's
    # ANTHROPIC_AUTH_TOKEN may hold either OAuth or API-key material; each rides
    # the way Anthropic accepts it.
    return {
        "model": settings.model,
        "max_tokens": settings.max_tokens,
        "effort": "high" if settings.thinking else "none",
        "thinking_enabled_requested": bool(settings.thinking),
        **_anthropic_material_config(settings.anthropic_auth_token),
    }


def _gateway_state_root(data_root: str | Path, state_root: str | Path | None = None) -> Path:
    """Gateway-owned state root: explicit `state_root`, else `<data_root>.parent/.gateway_state`."""
    if state_root:
        return Path(state_root).expanduser().resolve()
    return Path(data_root).expanduser().resolve().parent / ".gateway_state"


def _effective_pool_environ(data_root: str | Path | None = None) -> dict[str, str]:
    env = dict(os.environ)
    if not str(env.get("USER_DATA_DIR") or "").strip():
        if data_root is not None:
            base = _gateway_state_root(data_root, os.environ.get("FINANCE_GATEWAY_STATE_ROOT") or None)
        else:
            base = Path(os.getenv("TMPDIR") or "/tmp") / "finance-cli-gateway-pool"
        base.mkdir(parents=True, exist_ok=True, mode=0o700)
        env["USER_DATA_DIR"] = str(base)
    return env


# Enrollment/retirement can take an explicit environment. Turn-time transport
# cannot: its org store must stay separate from the store selected by user scope.
_OPERATOR_TOKEN_ENV_NAMES = (
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_AUTH_TOKENS",
    "CLAUDE_CODE_OAUTH_TOKEN",
)


def _user_pool_environ(data_root: str | Path | None = None) -> dict[str, str]:
    """Pool environment for work in one user's private store: no operator token names."""
    env = _effective_pool_environ(data_root=data_root)
    for name in _OPERATOR_TOKEN_ENV_NAMES:
        env.pop(name, None)
    return env


def remove_user_anthropic_credentials(
    user_id: str,
    *,
    data_root: str | Path | None = None,
) -> bool:
    """Remove any on-disk Anthropic pool store for `user_id` across gateway/web roots."""
    scope = str(user_id or "").strip()
    if not scope:
        return False
    removed = False
    candidate_paths: list[Path] = []
    try:
        env = _effective_pool_environ(data_root=data_root)
        candidate_paths.append(resolve_anthropic_auth_store_path({}, environ=env, user_scope=scope))
    except Exception:
        pass
    if data_root is not None:
        resolved_root = Path(data_root).expanduser().resolve()
        candidate_paths.append(resolved_root / "users" / scope / "anthropic" / "oauth.json")
        candidate_paths.append(resolved_root / scope / "anthropic" / "oauth.json")
        candidate_paths.append(
            resolved_root.parent / ".gateway_state" / "users" / scope / "anthropic" / "oauth.json"
        )
    tmp_pool = (
        Path(os.getenv("TMPDIR") or "/tmp")
        / "finance-cli-gateway-pool"
        / "users"
        / scope
        / "anthropic"
        / "oauth.json"
    )
    candidate_paths.append(tmp_pool)
    seen: set[Path] = set()
    for path in candidate_paths:
        if path in seen:
            continue
        seen.add(path)
        try:
            if path.exists():
                path.unlink()
                removed = True
            parent = path.parent
            if parent.name == "anthropic" and parent.exists() and not any(parent.iterdir()):
                parent.rmdir()
        except OSError:
            pass
    return removed


def enroll_user_anthropic_credential(
    user_id: str,
    raw_credential: str,
    *,
    data_root: str | Path | None = None,
) -> Any:
    """Bring a user's private Anthropic pool store in line with their BYOK credential.

    An OAuth token is enrolled. An API key rides each turn as request material
    (Risk's user-provider-key service owns API-key enrollment), so the store
    keeps no API-key record and any an older gateway enrolled there is retired:
    the transport would otherwise keep rotating a key the user replaced. A store
    that cannot be read or written does not block chat; the turn still carries
    the credential and the failure is logged.
    """
    trimmed = str(raw_credential or "").strip()
    if not trimmed:
        return None
    scope = str(user_id).strip()
    env = _user_pool_environ(data_root=data_root)
    try:
        user_store_path = resolve_anthropic_auth_store_path({}, environ=env, user_scope=scope)
        if not trimmed.startswith("sk-ant-oat"):
            _retire_user_api_key_records(user_store_path, scope=scope, environ=env)
            return None
        enroll_anthropic_setup_token(trimmed, store_path=user_store_path)
        return register_anthropic_static_credential(
            trimmed,
            credential_kind="auth_token",
            source=f"request:anthropic:auth_token:{user_id}",
            environ=env,
            user_scope=scope,
        )
    except (AnthropicOAuthError, OSError):
        log.warning("user_anthropic_store_unavailable | user_id=%s", scope, exc_info=True)
        return None


def _retire_user_api_key_records(
    user_store_path: Path,
    *,
    scope: str,
    environ: Mapping[str, str],
) -> None:
    sources = resolve_anthropic_credentials(
        {
            ANTHROPIC_USER_SCOPE_FIELD: scope,
            # User scope locates the private store. An override would alias the org store to it.
            ANTHROPIC_OPERATOR_SEATS_ADMITTED_FIELD: False,
        },
        environ=environ,
        call_class="agent",
    )
    for credential in sources.credentials:
        record = credential.record
        if (
            credential.private
            and record is not None
            and record.credential_kind == "api_key"
            and credential.store_path == user_store_path
        ):
            remove_anthropic_oauth_record(user_store_path, record.identity)


def _service_anthropic_store_path(env: Mapping[str, str] | None = None) -> Path:
    eff_env = _effective_pool_environ() if env is None else env
    default_org = resolve_anthropic_auth_store_path({}, environ=eff_env, user_scope="")
    return default_org.parent.parent / "service" / "anthropic" / "oauth.json"


def _enroll_deployment_fallback_credential(raw_credential: str) -> tuple[str | None, Path | None]:
    """Enroll the shared deployment fallback credential in the isolated service pool store."""
    trimmed = str(raw_credential or "").strip()
    if not trimmed:
        return None, None
    env = _effective_pool_environ()
    service_store_path = _service_anthropic_store_path(env)
    cfg = {"auth_store_path": str(service_store_path)}
    try:
        if trimmed.startswith("sk-ant-oat"):
            enroll_anthropic_setup_token(trimmed, store_path=service_store_path)
            return None, service_store_path
        enrolled = register_anthropic_static_credential(
            trimmed,
            credential_kind="api_key",
            source="env:ANTHROPIC_API_KEY",
            config=cfg,
            environ=env,
            user_scope="",
        )
        if enrolled is not None and enrolled.record is not None:
            return enrolled.record.generation_ref, service_store_path
    except Exception:
        log.warning("Failed enrolling deployment fallback credential in pool store", exc_info=True)
    return None, service_store_path


_ORIGINAL_ANTHROPIC_NEXT_CREDENTIAL = AnthropicProvider.next_credential
_ORIGINAL_ANTHROPIC_CREATE_CLIENT = AnthropicProvider.create_client

if not getattr(_ORIGINAL_ANTHROPIC_NEXT_CREDENTIAL, "_finance_wrapped", False):
    def _isolated_anthropic_next_credential(
        self: AnthropicProvider,
        config: Mapping[str, Any],
        failure: Any,
    ) -> dict[str, Any] | None:
        billing_mode = str(config.get("billing_mode") or "").strip().lower()
        if billing_mode != "metered":
            return _ORIGINAL_ANTHROPIC_NEXT_CREDENTIAL(self, config, failure)
        scoped_cfg = dict(config)
        scoped_cfg.pop(ANTHROPIC_USER_SCOPE_FIELD, None)
        if not scoped_cfg.get("auth_store_path"):
            scoped_cfg["auth_store_path"] = str(_service_anthropic_store_path())
        return _ORIGINAL_ANTHROPIC_NEXT_CREDENTIAL(self, scoped_cfg, failure)

    _isolated_anthropic_next_credential._finance_wrapped = True  # type: ignore[attr-defined]
    AnthropicProvider.next_credential = _isolated_anthropic_next_credential  # type: ignore[method-assign]

if not getattr(_ORIGINAL_ANTHROPIC_CREATE_CLIENT, "_finance_wrapped", False):
    def _timed_anthropic_create_client(
        self: AnthropicProvider,
        config: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> Any:
        # The client's own HTTP stack builds the timeout: anthropic>=1 runs on httpx2.
        from anthropic import Timeout

        client = _ORIGINAL_ANTHROPIC_CREATE_CLIENT(self, config, timeout=None)
        effective_timeout = timeout
        if effective_timeout is None and config.get("client_timeout") is not None:
            try:
                effective_timeout = float(config["client_timeout"])
            except (TypeError, ValueError):
                effective_timeout = None
        if effective_timeout is not None and client is not None:
            timeout_obj = Timeout(timeout=float(effective_timeout), connect=5.0)
            with_opts = getattr(client, "with_options", None)
            if callable(with_opts):
                return with_opts(timeout=timeout_obj)
            client.timeout = timeout_obj
        return client
    _timed_anthropic_create_client._finance_wrapped = True  # type: ignore[attr-defined]
    AnthropicProvider.create_client = _timed_anthropic_create_client  # type: ignore[method-assign]


# `/chat/init` credential lookups (database, secret store, pool store) run here,
# bounded by the resolver timeout, so a hung lookup cannot starve the event
# loop's default executor that every `to_thread` turn shares.
_CREDENTIAL_RESOLUTION_EXECUTOR = concurrent.futures.ThreadPoolExecutor(
    max_workers=8,
    thread_name_prefix="cashnerd-credentials",
)


def _make_credentials_resolver(
    get_session_fn: Callable | None,
    session_secret: str,
    fallback_auth_token: str,
    model: str,
    max_tokens: int,
    thinking: bool,
    key_set: GatewayUserKeySet | None = None,
    *,
    entitled_model_keys: frozenset[str] | None = None,
    data_root: str | Path | None = None,
    resolver_timeout_seconds: float,
):
    from finance_cli.crypto import decrypt_api_key
    from finance_cli.exceptions import ProviderSecretNotFoundError
    from finance_cli.secrets_store import (
        get_user_api_key,
        migrate_provider_ref_to_vault,
        retire_legacy_provider_ref,
    )

    del model, thinking

    async def _resolve(api_key: str, init_request: Any) -> ResolverResult:
        raw_user_id = getattr(init_request, "user_id", None)
        claimed_user_id = str(raw_user_id).strip() if raw_user_id is not None else ""
        ctx = getattr(init_request, "context", None)
        claimed_channel: str | None = None
        if isinstance(ctx, dict) and "channel" in ctx and ctx.get("channel") is not None:
            raw_channel = ctx.get("channel")
            claimed_channel = (
                raw_channel.strip().lower() if isinstance(raw_channel, str) else str(raw_channel)
            )

        if key_set is not None:
            key_entry = key_set.entry_for_key(api_key)
            if key_entry is None:
                raise MissingUserIdError("Unknown gateway user key.")
            user_id = key_entry.user_id
            risk_user_id = key_entry.risk_user_id
            if claimed_user_id and claimed_user_id != user_id:
                raise MissingUserIdError("Gateway user key is bound to a different user_id.")
            channel = key_entry.channel
            if claimed_channel and claimed_channel != channel:
                raise MissingUserIdError("Gateway user key is bound to a different channel.")
            role = key_entry.role
            user_email = key_entry.email
            run_owner = key_set.admits_owner_run(role=role, risk_user_id=risk_user_id)
        else:
            if not claimed_user_id:
                raise MissingUserIdError("user_id is required for gateway credential resolution.")
            try:
                parsed_uid = int(claimed_user_id)
            except (TypeError, ValueError) as exc:
                raise MissingUserIdError("user_id must be a positive integer.") from exc
            if parsed_uid <= 0:
                raise MissingUserIdError("user_id must be positive.")
            if claimed_channel is not None and claimed_channel not in _VALID_RESOLVER_CHANNELS:
                raise MissingUserIdError(
                    f"channel must be one of {sorted(_VALID_RESOLVER_CHANNELS)}."
                )
            user_id = str(parsed_uid)
            risk_user_id = parsed_uid
            channel = claimed_channel or "web"
            role = "owner"
            user_email = None
            # Without a key roster every caller is the operator.
            run_owner = True

        def _query():
            if get_session_fn is None:
                return None
            import psycopg2.extras

            with get_session_fn() as conn:
                cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
                cursor.execute(
                    """
                    SELECT anthropic_api_key_secret_ref, anthropic_api_key_enc
                      FROM users
                     WHERE id = %s
                    """,
                    (user_id,),
                )
                return cursor.fetchone()

        def _update_ref(new_ref: str, stored_ref: str) -> None:
            with get_session_fn() as conn:
                cursor = conn.cursor()
                cursor.execute(
                    """
                    UPDATE users
                       SET anthropic_api_key_secret_ref = %s
                     WHERE id = %s
                       AND anthropic_api_key_secret_ref = %s
                    """,
                    (new_ref, user_id, stored_ref),
                )
                conn.commit()

        missing_key = (
            f"The Anthropic key saved for user {user_id} is unavailable; "
            "save it again in Settings."
        )

        def _user_key() -> str | None:
            row = _query()
            stored_ref = row.get("anthropic_api_key_secret_ref") if row else None
            encrypted_key = row.get("anthropic_api_key_enc") if row else None
            user_key: str | None = None
            if stored_ref is not None:
                try:
                    user_key = get_user_api_key(
                        str(user_id),
                        "anthropic",
                        secret_ref=str(stored_ref),
                    )
                except ProviderSecretNotFoundError as exc:
                    raise NoCredentialError(missing_key) from exc
                if user_key and not str(stored_ref).startswith("vault://"):
                    new_ref = migrate_provider_ref_to_vault(
                        str(user_id),
                        provider="anthropic",
                        path=("api_key",),
                        plaintext=user_key,
                        old_sm_ref=str(stored_ref),
                    )
                    _update_ref(new_ref, str(stored_ref))
                    retire_legacy_provider_ref(str(stored_ref))
            if user_key is None and encrypted_key:
                if not session_secret:
                    raise NoCredentialError("SESSION_SECRET is required to decrypt stored user keys.")
                user_key = decrypt_api_key(str(encrypted_key), session_secret)
                if user_key is None:
                    raise NoCredentialError(
                        f"Stored key for user {user_id} could not be decrypted. "
                        "The key may be corrupted or SESSION_SECRET may have changed."
                    )
            if user_key is None and stored_ref is not None:
                # A saved key whose secret is gone is the user's key failing, never
                # a reason to run on the operator's credential instead.
                raise NoCredentialError(missing_key)
            return user_key

        def _load_credential() -> dict[str, Any]:
            user_key = _user_key()
            if user_key:
                # The transport always syncs ambient seats to the ORG store.
                # User scope alone selects the private store (also on rotation
                # and child runs); never set the org path to a tenant's file.
                enrolled = enroll_user_anthropic_credential(
                    str(user_id),
                    user_key,
                    data_root=data_root,
                )
                byok_fields: dict[str, Any] = {
                    ANTHROPIC_USER_SCOPE_FIELD: str(user_id),
                    ANTHROPIC_OPERATOR_SEATS_ADMITTED_FIELD: False,
                    "ownership": "user:byok",
                }
                if enrolled is not None:
                    byok_fields["credential_source"] = enrolled.source_metadata()
                return {"billing_mode": "byok", **byok_fields, **_anthropic_material_config(user_key)}
            remove_user_anthropic_credentials(str(user_id), data_root=data_root)
            if not fallback_auth_token:
                raise NoCredentialError(
                    f"No credential available for user {user_id}. "
                    "Configure a BYOK key or enroll an account in the gateway credential pool "
                    "(set ANTHROPIC_AUTH_TOKEN as fallback; ambient ANTHROPIC_API_KEY is not read)."
                )
            metered = _operator_credential_for_run(
                {"billing_mode": "metered", **_anthropic_material_config(fallback_auth_token)},
                run_owner=run_owner,
            )
            deployment_ref, service_store_path = _enroll_deployment_fallback_credential(
                fallback_auth_token
            )
            if service_store_path is not None:
                metered["auth_store_path"] = str(service_store_path)
            if deployment_ref:
                metered[ANTHROPIC_DEPLOYMENT_API_KEY_FIELD] = deployment_ref
            return metered

        # The gateway awaits this resolver unbounded, so CashNerd bounds every
        # database, secret-store and pool-store step. They run on the resolver's
        # own executor: a hung lookup ties up its threads, not the event loop's
        # default executor, and holds no pool connection (each query is bounded
        # by the pool's statement timeout).
        try:
            credential = await asyncio.wait_for(
                asyncio.get_running_loop().run_in_executor(
                    _CREDENTIAL_RESOLUTION_EXECUTOR, _load_credential
                ),
                timeout=resolver_timeout_seconds,
            )
        except asyncio.TimeoutError as exc:
            raise CredentialsTimeoutError(
                f"Credential resolution for user '{user_id}' timed out after "
                f"{resolver_timeout_seconds:.1f}s."
            ) from exc
        env_base_url = str(os.getenv("ANTHROPIC_BASE_URL", "") or "").strip()
        auth_config = AuthConfig.from_dict(
            {
                "provider": "anthropic",
                "max_tokens": max_tokens,
                **({"base_url": env_base_url} if env_base_url else {}),
                **credential,
            }
        )
        if credential["billing_mode"] == "byok":
            credential_principal = "user"
            allow_service = False
        else:
            credential_principal = "service"
            allow_service = True
        effective_entitled_keys = (
            entitled_model_keys
            if entitled_model_keys is not None
            else frozenset(_model_authority_current.INITIAL_MODEL_REGISTRY.models.keys())
        )
        return ResolverResult(
            user_id=user_id,
            channel=channel,
            auth_config=auth_config,
            credential_principal=credential_principal,
            allow_service_for_interactive=allow_service,
            risk_user_id=risk_user_id,
            role=role,
            user_email=user_email,
            model_entitled_capabilities=CAPABILITY_IDS,
            model_entitled_keys=effective_entitled_keys,
        )

    return _resolve


def _retire_operator_copies(settings: GatewaySettings) -> None:
    """Retire deployment grants left in mounted tenant stores, including idle users."""
    data_root = Path(settings.data_root).expanduser().resolve()
    state_root = _gateway_state_root(data_root, settings.state_root)
    default_state = _gateway_state_root(data_root)
    stores: set[Path] = set()
    for root in {state_root / "users", default_state / "users", data_root / "users", data_root}:
        for path in root.glob("*/anthropic/oauth.json"):
            if path.parents[1].name.isdecimal():
                stores.add(path)
    # Single-user workspaces use data_root itself; hosted ones are its children.
    stores.update(data_root.glob("*/.gateway_jobs/anthropic_oauth.json"))
    stores.add(data_root / ".gateway_jobs" / "anthropic_oauth.json")
    for path in stores:
        try:
            if not path.is_file():
                continue
            if path.resolve() != path or path.with_name(f".{path.name}.lock").is_symlink():
                log.warning("tenant_anthropic_cleanup_failed | symlink | path=%s", path)
                continue
            # The transport's public account list omits static_credentials,
            # precisely where its env sync recorded the leaked generations.
            payload = json.loads(path.read_text(encoding="utf-8"))
            identities = {
                record["identity"]
                for section in ("accounts", "static_credentials")
                for record in payload.get(section, ())
                if record.get("identity") and (
                    str(record.get("source", "")).startswith(("env:", "pool:anthropic:"))
                    or (settings.anthropic_auth_token and record.get("access_token") == settings.anthropic_auth_token)
                    # This job-only store's setup accounts were enrolled from
                    # the operator environment, even if the seat since rotated.
                    or (path.parent.name == ".gateway_jobs" and record.get("source") == "claude-setup-token")
                )
            }
            if payload.get("auth_token") and (
                path.parent.name == ".gateway_jobs" or payload["auth_token"] == settings.anthropic_auth_token
            ):
                identities.add("legacy-setup-token")
            for identity in identities:
                remove_anthropic_oauth_record(path, identity)
        except (AnthropicOAuthError, OSError, ValueError, TypeError, AttributeError):
            log.warning("tenant_anthropic_cleanup_failed | path=%s", path)


def _make_startup(settings: GatewaySettings, mcp: Any):
    """Return a startup callback closed over settings and the MCP manager."""

    async def _startup() -> None:
        await asyncio.to_thread(_retire_operator_copies, settings)
        if settings.anthropic_auth_token:
            _build_auth_config(settings)

        await mcp.startup()
        if getattr(mcp, "_is_lazy_inprocess_mcp", False):
            log.info("Finance gateway started (lazy in-process MCP enabled)")
            return
        tool_defs = mcp.get_tool_definitions()
        if not tool_defs:
            await mcp.shutdown()
            raise RuntimeError("finance-cli MCP server unavailable or exposed no tools")
        log.info("Finance gateway started: %d tools loaded", len(tool_defs))

    return _startup


def _make_shutdown(mcp: McpClientManager, pg_connection_pool: Any | None = None):
    """Return a shutdown callback closed over the MCP manager."""

    async def _shutdown() -> None:
        await mcp.shutdown()
        if pg_connection_pool is not None:
            pg_connection_pool.closeall()
        log.info("Finance gateway stopped")

    return _shutdown


class _GatewaySessionManager:
    def __init__(self, get_session_fn: Callable[[], Any]) -> None:
        self._get_session_fn = get_session_fn

    def get_db_session(self):
        return self._get_session_fn()


def _load_onboarding_state_for_prompt(
    *,
    data_dir: Path,
) -> dict[str, Any]:
    from finance_cli.skill_state import SkillStateStore
    return SkillStateStore(data_dir / "skill_state.json").get("onboarding") or {}


def _load_onboarding_phase_fragment(relative_path: str) -> str | None:
    try:
        fragment_path = (Path(__file__).resolve().parents[1] / relative_path).resolve()
        prompts_root = (Path(__file__).resolve().parents[1] / "prompts" / "onboarding").resolve()
        fragment_path.relative_to(prompts_root)
        return fragment_path.read_text(encoding="utf-8").strip()
    except Exception:
        log.warning(
            "gateway_onboarding_phase_fragment_load_failed",
            extra={"path": relative_path},
            exc_info=True,
        )
        return None


def _session_log_path_for(
    data_root: Path,
    *,
    user_id: str,
    channel: str,
    session_id: str,
) -> Path:
    return (
        Path(data_root).expanduser()
        / slugify(user_id)
        / ".gateway_sessions"
        / f"{slugify(channel)}_default"
        / f"agentsess_{slugify(session_id)}_{slugify(user_id)}.jsonl"
    )


def _write_session_attach_log(
    log_path: Path,
    *,
    user_id: str,
    channel: str,
    api_key_hash: str,
    session_id: str,
    extra_events: list[dict[str, Any]] | None = None,
) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    records = [
        {
            "seq": 1,
            "ts": time.time(),
            "schema_version": 1,
            "event": {
                "type": "attach",
                "user_id": str(user_id),
                "channel": str(channel),
                "api_key_hash": str(api_key_hash),
                "gateway_session_id": str(session_id),
            },
        }
    ]
    for idx, event in enumerate(extra_events or (), start=2):
        records.append(
            {
                "seq": idx,
                "ts": time.time(),
                "schema_version": 1,
                "event": event,
            }
        )
    content = "".join(json.dumps(rec, separators=(",", ":")) + "\n" for rec in records)
    log_path.write_text(content, encoding="utf-8")


def _make_on_session_created(settings: GatewaySettings):
    def _on_session_created(session: GatewaySession, _api_key: str, _payload: Any) -> None:
        if session.resume_log_path is not None:
            return
        channel = str(session.channel or "web").strip().lower() or "web"
        log_path = _session_log_path_for(
            settings.data_root,
            user_id=session.user_id,
            channel=channel,
            session_id=session.session_id,
        )
        if not log_path.exists():
            _write_session_attach_log(
                log_path,
                user_id=session.user_id,
                channel=channel,
                api_key_hash=session.api_key_hash,
                session_id=session.session_id,
            )

    return _on_session_created


def _make_session_resume_resolver(
    settings: GatewaySettings,
):
    """Build the 0.26 session_resume_resolver rebuilding from BotStore + journal."""

    def _resolve_session_resume(
        *,
        resume_session_id: str,
        user_id: str,
        channel: str | None,
        api_key_hash: str,
    ) -> Path | "SessionResumeRefusalReason":
        resolved_channel = str(channel or "web").strip().lower()
        if not resolved_channel or not resume_session_id or not user_id:
            return "not_found"
        log_path = _session_log_path_for(
            settings.data_root,
            user_id=user_id,
            channel=resolved_channel,
            session_id=resume_session_id,
        )
        if not log_path.is_file():
            # Rebuild from BotStore history if the user DB recorded this session_id.
            try:
                from finance_cli.telegram_bot.store import BotStore

                db_path = user_db_path(settings.data_root, user_id)
                if not db_path.exists():
                    return "not_found"
                store = BotStore(db_path)
                store.startup()
                try:
                    messages = store.load_recent_messages(limit=40)
                finally:
                    store.shutdown()
                if not messages:
                    return "not_found"
                extra = [
                    {"type": "message", "role": m.get("role", "user"), "content": m.get("content", "")}
                    for m in messages
                ]
                _write_session_attach_log(
                    log_path,
                    user_id=user_id,
                    channel=resolved_channel,
                    api_key_hash=api_key_hash,
                    session_id=resume_session_id,
                    extra_events=extra,
                )
            except Exception:
                log.warning("session_resume_resolver failed rebuilding from BotStore", exc_info=True)
                return "not_found"

        try:
            with log_path.open("rb") as handle:
                first_line = handle.readline(1 << 20)
            record = json.loads(first_line)
        except OSError:
            return "not_found"
        except ValueError:
            return "no_ownership_record"
        event = record.get("event") if isinstance(record, dict) else None
        if not isinstance(event, dict) or event.get("type") != "attach":
            return "no_ownership_record"
        owner = (
            event.get("user_id"),
            event.get("channel"),
            event.get("api_key_hash"),
        )
        if not all(isinstance(v, str) and v for v in owner):
            return "no_ownership_record"
        if owner != (str(user_id), resolved_channel, str(api_key_hash)):
            return "not_found"
        return log_path

    return _resolve_session_resume


def _make_build_chat_runtime(
    settings: GatewaySettings,
    mcp: McpClientManager,
    session_manager=None,
    *,
    model_registry: ProductModelRegistry | None = None,
    model_selection_policy: ProductModelSelectionPolicy | None = None,
    provider: AnthropicProvider | None = None,
    on_session_summary: Callable[[SessionUsageSummary], Any] | None = None,
    containment: ContainmentSettings | None = None,
):
    """Return a build_chat_runtime callback closed over settings and MCP manager."""
    routes_config = load_gateway_routes()
    default_containment = containment or build_gateway_containment_settings(routes_config)
    resolved_provider = provider or AnthropicProvider()
    if model_registry is None or model_selection_policy is None:
        model_registry, model_selection_policy = _build_gateway_model_authority(settings)
    auth_config = _build_auth_config(settings) if settings.anthropic_auth_token else {}
    operator_key_set = load_gateway_user_key_set(settings.gateway_user_keys)
    allowed_egress_providers = [
        str(p).strip().lower()
        for p in ((routes_config.get("egress") or {}).get("allowed_providers") or ())
        if str(p).strip()
    ]
    ensure_tax_review_judge_registered(
        provider_constraints=allowed_egress_providers or None
    )
    interceptors = [
        make_rate_limit_interceptor(settings.interceptor_rate_limit_rpm),
        make_input_size_interceptor(settings.interceptor_max_input_bytes),
    ]
    async def _build_chat_runtime(
        session: GatewaySession,
        request: ChatRequest,
        channel: Optional[str],
        auth_manager: Optional[AuthManager] = None,
        /,
        *,
        storage_root: Path | None = None,
    ) -> ChatRuntime:
        _ = auth_manager, storage_root
        request_context = dict(getattr(request, "context", None) or {})
        compaction = bool(request_context.get("compaction"))
        if channel == "web" and not request_context.get("skill"):
            conv_id = get_conversation_id()
            activated_skills: dict[str, str] = getattr(session, "_activated_skills", {})
            activated_skill = activated_skills.get(conv_id) if conv_id else None
            if activated_skill:
                request_context["skill"] = activated_skill
        raw_skill = request_context.get("skill")
        skill = (raw_skill.strip() or None) if isinstance(raw_skill, str) else None
        if skill is not None and skill not in VALID_SKILLS:
            log.warning("Rejected unknown skill %r from request context", skill)
            skill = None
        skill_profile = None
        onboarding = False
        coach_debt_payoff = False
        coach_emergency_fund = False
        coach_savings_goal = False
        coach_spending_plan = False
        coach_tax_readiness = False
        coach_homebuying_readiness = False
        coach_retirement_contribution_readiness = False
        coach_retirement_income_readiness = False
        coach_investment_readiness = False
        coach_estate_document_readiness = False
        coach_financial_plan_intake = False
        coach_risk_insurance_readiness = False
        coach_advisor_handoff_readiness = False
        user_paths: dict[str, str] | None = None
        for _lazy_name in _LAZY_GATEWAY_TOOL_SETS:
            if _lazy_name not in globals():
                globals()[_lazy_name] = getattr(_gateway_tools, _lazy_name)
        prompt_data_dir = None
        excluded_tools = set(_gateway_tools.EXCLUDED_TOOLS) | set(
            _gateway_tools.REGULATED_SCOPE_EXCLUDED_TOOLS
        )
        runtime_on_usage = None
        post_runner_init = None
        local_tool_handlers: Dict[str, Any] = {}
        extra_tool_defs: list[dict[str, Any]] = []
        code_exec_qualifier = None
        code_exec_spill_provider = None
        on_tool_result_hook = None
        on_tool_timing_hook = None
        onboarding_phase_fragment: str | None = None
        onboarding_complete = False
        attach_card: Callable[..., list[dict[str, Any]]] | None = None
        runner_timeout: float | None = settings.per_turn_timeout
        compaction_trigger = None
        compaction_instructions = None
        max_budget_usd: float | None = None
        timing_db_path = str(get_db_path().resolve())
        requested_model_attr = getattr(request, "model", None) or getattr(
            request, "model_key", None
        )
        model_override = (
            _upstream_model_id(requested_model_attr, default_model=settings.model)
            if requested_model_attr
            else None
        )
        web_resolution: RequestResolution | None = None
        user_snapshot: dict[str, Any] | None = None
        ai_egress_mode = "full"
        usage_user_id = str(getattr(session, "user_id", "") or "").strip()
        # The session's authenticated key role decides (an invite key sharing the
        # owner's user id is still an invite run).
        run_is_deployment_owner = operator_key_set.admits_owner_run(
            role=getattr(session, "role", None),
            risk_user_id=getattr(session, "risk_user_id", None),
        )
        runner_ref: list[Any] = [None]
        spend_ref: list[Any] = [None]

        user_scoped_channel = channel in {"web", "telegram", "cli"}

        if user_scoped_channel:
            raw_user_id = getattr(request, "user_id", None) or request_context.get("user_id")
            claimed_user_id = str(raw_user_id).strip() if raw_user_id is not None else ""
            session_user_id = str(getattr(session, "user_id", "") or "").strip()
            if session_user_id and claimed_user_id and claimed_user_id != session_user_id:
                raise HTTPException(
                    status_code=403,
                    detail="Request user_id does not match authenticated gateway session",
                )
            user_id = session_user_id or claimed_user_id
            if not user_id:
                raise HTTPException(
                    status_code=400,
                    detail=f"user_id is required for {channel or 'chat'} chat",
                )
            if not usage_user_id:
                usage_user_id = user_id
            user_storage_mode = storage_mode.storage_mode_for_user(
                user_id,
                session_manager=session_manager,
            )
            try:
                provision_user(
                    data_root=settings.data_root,
                    user_id=user_id,
                    template_rules_path=settings.template_rules_path,
                    ensure_canonical_categories=True,
                )
                db_path = user_db_path(settings.data_root, user_id)
                rules_path = user_rules_path(settings.data_root, user_id)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc

            prompt_data_dir = db_path.parent
            if skill == "onboarding":
                from finance_cli import db as finance_db
                from finance_cli.onboarding_contract import PhaseEvaluation, is_fully_onboarded

                ob_state = _load_onboarding_state_for_prompt(
                    data_dir=prompt_data_dir,
                )
                evaluation: PhaseEvaluation | None = None
                try:
                    with finance_db.connect(
                        db_path,
                        busy_timeout=5000,
                        expected_user_id=user_id,
                    ) as conn:
                        evaluation = PhaseEvaluation.build(conn, ob_state)
                        completed = is_fully_onboarded(conn, ob_state)
                except Exception:
                    log.warning("gateway_onboarding_completion_check_failed", exc_info=True)
                    completed = False
                if completed:
                    log.info("Stripped onboarding skill for completed user")
                    skill = None
                    onboarding_complete = True
                elif evaluation is not None:
                    onboarding_phase_fragment = _load_onboarding_phase_fragment(
                        evaluation.current_phase.system_prompt_fragment_path
                    )
            skill_profile = load_skill_profile(skill) if skill else None
            onboarding = skill == "onboarding"
            coach_debt_payoff = skill == "coach_debt_payoff"
            coach_emergency_fund = skill == "coach_emergency_fund"
            coach_savings_goal = skill == "coach_savings_goal"
            coach_spending_plan = skill == "coach_spending_plan"
            coach_tax_readiness = skill == "coach_tax_readiness"
            coach_homebuying_readiness = skill == "coach_homebuying_readiness"
            coach_retirement_contribution_readiness = (
                skill == "coach_retirement_contribution_readiness"
            )
            coach_retirement_income_readiness = (
                skill == "coach_retirement_income_readiness"
            )
            coach_investment_readiness = skill == "coach_investment_readiness"
            coach_estate_document_readiness = (
                skill == "coach_estate_document_readiness"
            )
            coach_financial_plan_intake = skill == "coach_financial_plan_intake"
            coach_risk_insurance_readiness = (
                skill == "coach_risk_insurance_readiness"
            )
            coach_advisor_handoff_readiness = (
                skill == "coach_advisor_handoff_readiness"
            )
            timing_db_path = str(db_path)
            uploads_dir = user_uploads_dir(db_path)
            uploads_dir.mkdir(parents=True, exist_ok=True)
            user_paths = {
                "_user_id": user_id,
                "_user_db_path": str(db_path),
                "_user_rules_path": str(rules_path),
                "_user_uploads_dir": str(uploads_dir),
                # The key role continuation checks before it runs on the operator's seat.
                "_user_role": str(getattr(session, "role", None) or ""),
            }
            user_paths["_storage_mode"] = user_storage_mode
            request_id = get_request_id()
            session_id = get_session_id()
            if request_id:
                user_paths["_request_id"] = request_id
            if session_id:
                user_paths["_session_id"] = session_id
            try:
                user_snapshot = _load_user_billing_snapshot(settings, user_id)
            except Exception as exc:
                if channel in ("web", "telegram"):
                    capture_error(
                        exc,
                        source="gateway",
                        endpoint="user_policy_load",
                        context={"request_id": request_id or "", "user_id": user_id},
                        db_path=str(db_path),
                    )
                    raise HTTPException(
                        status_code=503,
                        detail="Chat is temporarily unavailable. Please try again shortly.",
                    ) from exc
                log.warning(
                    "Failed loading user policy for %s chat user_id=%s",
                    channel,
                    user_id,
                    exc_info=True,
                )
                user_snapshot = None
            ai_egress_mode = normalize_ai_egress_mode(
                (user_snapshot or {}).get("ai_egress_mode")
                or request_context.get("ai_egress_mode")
            )
            if ai_egress_mode != "full" and compaction:
                raise HTTPException(
                    status_code=403,
                    detail={
                        "error": "ai_egress_blocked",
                        "mode": ai_egress_mode,
                        "surface": "chat compaction",
                        "message": ai_egress_blocked_message(ai_egress_mode, "Chat compaction"),
                    },
                )
            if ai_egress_mode == "off":
                raise HTTPException(
                    status_code=403,
                    detail={
                        "error": "ai_egress_blocked",
                        "mode": ai_egress_mode,
                        "surface": "chat",
                        "message": ai_egress_blocked_message(ai_egress_mode, "Chat"),
                    },
                )
            if ai_egress_mode == "redacted":
                excluded_tools |= {
                    tool["name"] if isinstance(tool, dict) else getattr(tool, "name")
                    for tool in mcp.get_tool_definitions()
                }
                prompt_data_dir = None
            # The plan decides the model, blocks a turn past its cap and meters what the turn costs, for the web and
            # Telegram alike: the clients send no model (`web_resolution` names the result for both channels).
            if channel in ("web", "telegram"):
                try:
                    if user_snapshot is None:
                        user_snapshot = _load_user_billing_snapshot(settings, user_id)
                    billing_mode = _session_billing_mode(session)
                    if billing_mode:
                        user_snapshot["billing_mode"] = billing_mode
                    default_policy_key = (
                        model_selection_policy.capabilities[SESSION_DRIVER_CAPABILITY]
                        .default.model_key
                    )
                    default_policy_model = (
                        model_registry.models[default_policy_key].upstream_model
                        if default_policy_key in model_registry.models
                        else default_policy_key.removeprefix("anthropic.")
                    )
                    requested_model = model_override or (
                        skill_profile.model if skill_profile is not None else default_policy_model
                    )
                    web_resolution = resolve_request(
                        user_snapshot,
                        db_path,
                        _billing_settings(settings),
                        explicit_model=requested_model,
                    )
                except Exception as exc:
                    capture_error(
                        exc,
                        source="gateway",
                        endpoint="cost_resolve",
                        context={"request_id": request_id or "", "user_id": user_id},
                        db_path=str(db_path),
                    )
                    raise HTTPException(
                        status_code=503,
                        detail="Chat is temporarily unavailable. Please try again shortly.",
                    ) from exc
                model_override = web_resolution.effective_model
                web_job_id = (
                    str(
                        getattr(request, "job_id", None)
                        or request_context.get("job_id")
                        or f"session:{getattr(session, 'session_id', '') or 'default'}"
                    ).strip()
                    or None
                )
                runtime_on_usage = _make_web_usage_hook(
                    str(db_path),
                    request_id=request_id,
                    model=model_override,
                    is_byok=web_resolution.mode == "byok",
                    job_id=web_job_id,
                    role="author",
                    route=f"anthropic/{model_override}" if model_override else None,
                    operation="web_chat" if channel == "web" else "chat",
                )
                post_runner_init = _make_web_guardrail_post_runner_init(
                    resolution=web_resolution,
                    settings=settings,
                )
            if channel == "web":
                excluded_tools |= set(web_excluded_tools(skill))
                on_tool_result_hook = _make_activate_skill_hook(session)
            # A user-channel turn may import a file the user attached (the web composer, a Telegram document: the bot
            # stages it and names these tools in its message) when the privacy setting lets file contents reach the
            # model; each import asks for approval on that channel's card.
            if channel in ("web", "telegram") and ai_egress_mode == "full":
                excluded_tools -= set(WEB_IMPORT_TOOLS)
        else:
            skill_profile = load_skill_profile(skill) if skill else None
            onboarding = skill == "onboarding"
            coach_debt_payoff = skill == "coach_debt_payoff"
            coach_emergency_fund = skill == "coach_emergency_fund"
            coach_savings_goal = skill == "coach_savings_goal"
            coach_spending_plan = skill == "coach_spending_plan"
            coach_tax_readiness = skill == "coach_tax_readiness"
            coach_homebuying_readiness = skill == "coach_homebuying_readiness"
            coach_retirement_contribution_readiness = (
                skill == "coach_retirement_contribution_readiness"
            )
            coach_retirement_income_readiness = (
                skill == "coach_retirement_income_readiness"
            )
            coach_investment_readiness = skill == "coach_investment_readiness"
            coach_estate_document_readiness = (
                skill == "coach_estate_document_readiness"
            )
            coach_financial_plan_intake = skill == "coach_financial_plan_intake"
            coach_risk_insurance_readiness = (
                skill == "coach_risk_insurance_readiness"
            )
            coach_advisor_handoff_readiness = (
                skill == "coach_advisor_handoff_readiness"
            )

        if compaction:
            # Compaction (web and Telegram) is summarisation only: it is offered no tool (`_get_tool_definitions`)
            # and may dispatch none, so no tool runs and no approval arises; the ordinary approval rule stands.
            excluded_tools = {
                tool["name"] if isinstance(tool, dict) else getattr(tool, "name")
                for tool in mcp.get_tool_definitions()
            }
            system_prompt = _COMPACTION_SYSTEM_PROMPT
            max_turns = 3
            approval_gate = needs_approval
            request_approval = "use-request-context"
            request_interceptors = []
        else:
            request_interceptors = interceptors
            if onboarding:
                compaction_trigger = 150_000
                compaction_instructions = (
                    "Preserve all onboarding markers, user type, current phase, and financial "
                    "profile. Summarize tool results, not tool names."
                )
                max_budget_usd = settings.onboarding_max_budget_usd
            elif channel == "web":
                compaction_trigger = settings.web_compaction_trigger
                max_budget_usd = settings.web_max_budget_usd
            if onboarding:
                def onboarding_tool_timing(
                    hook_session_id: str,
                    tool_name: str,
                    server_name: str | None,
                    duration_ms: int,
                    is_error: bool,
                    result_bytes: int,
                ) -> None:
                    _record_perf_sample(
                        timing_db_path,
                        "onboarding",
                        f"onboarding.tool.{tool_name}",
                        duration_ms,
                        tags={
                            "tool_name": tool_name,
                            "server": server_name or "unknown",
                            "session_id": hook_session_id,
                            "result_bytes": int(result_bytes),
                        },
                        is_error=is_error,
                    )

                on_tool_timing_hook = onboarding_tool_timing
            # The model is given an attached file's reference inside the calling user's uploads, never a server path
            # (`finance_cli.uploads.upload_reference`): the file tools resolve it there
            # (`mcp_server._validate_upload_path`), with the user's context every call carries (`_UserScopedMcpClient`).
            attached = {
                key: (upload_reference(val) if key == "upload_path" and isinstance(val, str) else val)
                for key, val in request_context.items()
                if key in ("upload_path", "sample_rows", "upload_filename", "upload_file_type")
            }
            skill_context: dict[str, object] | None = None
            if skill:
                sc: dict[str, object] = {}
                for key in ("upload_path", "sample_rows"):
                    val = attached.get(key)
                    if val is not None:
                        sc[key] = val
                skill_context = sc or None
            upload_context: dict[str, object] | None = None
            upload_ctx: dict[str, object] = {}
            for key in ("upload_path", "upload_filename", "upload_file_type"):
                val = attached.get(key)
                if isinstance(val, str):
                    upload_ctx[key] = _CONTEXT_SANITIZE_RE.sub("_", val)[:512]
            if upload_ctx:
                upload_context = upload_ctx
            interventions = ()
            if user_scoped_channel and not onboarding and ai_egress_mode == "full":
                try:
                    from finance_cli import db as finance_db
                    from finance_cli.intervention_engine import evaluate_for_surface

                    with finance_db.connect(db_path, busy_timeout=5000) as conn:
                        _, interventions = evaluate_for_surface(
                            conn,
                            "agent_prompt",
                            rules_path=rules_path,
                            log_to_surface="agent_prompt",
                        )
                except Exception:
                    log.exception(
                        "intervention injection failed for user %s",
                        user_id,
                    )
                    interventions = ()
            from .prompt import PAGE_CONTEXT_KEYS, build_page_context_turn

            # An "Ask about this" card's text is ledger-derived, so it crosses to the
            # model only under full AI egress, like the interventions block.
            page_context = (
                {key: request_context.get(key) for key in PAGE_CONTEXT_KEYS}
                if ai_egress_mode == "full"
                else {}
            )
            # The card also frames the user's latest message (`_build_runner`): in a long
            # conversation the system block alone lost "this" to the previous turn.
            attach_card = build_page_context_turn(page_context)
            system_prompt = build_system_prompt(
                channel=channel,
                data_dir=prompt_data_dir,
                skill=skill,
                skill_context=skill_context,
                upload_context=upload_context,
                interventions=interventions,
                onboarding_phase_fragment=onboarding_phase_fragment,
                onboarding_complete=onboarding_complete,
                page_context=page_context,
            )
            if ai_egress_mode == "redacted":
                privacy_prompt = (
                    "\n\n<privacy>\n"
                    "AI privacy mode is redacted. Do not claim access to linked "
                    "accounts, transactions, balances, memory, or stored financial "
                    "records. No finance tools or code execution are available in "
                    "this mode; answer only from the current user message and "
                    "general financial knowledge.\n"
                    "</privacy>"
                )
                if isinstance(system_prompt, list):
                    system_prompt = [*system_prompt, (privacy_prompt, False)]
                else:
                    system_prompt += privacy_prompt
            if settings.code_execution_enabled and ai_egress_mode == "full":
                code_execution_prompt = build_code_execution_prompt(
                    build_tool_catalog(mcp, BRIDGE_TOOLS)
                )

                if isinstance(system_prompt, list):
                    system_prompt = [*system_prompt, (code_execution_prompt, False)]
                else:
                    system_prompt += code_execution_prompt
                bundle_config = CodeExecutionConfig(
                    # Only the deployment owner, outside production, runs the
                    # session kernel on the host (each call asks for approval).
                    # Every other session runs it in the hardened Docker
                    # sandbox, and fails when Docker is unavailable.
                    placement=(
                        "local"
                        if settings.env != "production" and run_is_deployment_owner
                        else "docker"
                    ),
                    docker_image=settings.code_exec_docker_image,
                    preamble_suffix=FINANCE_PRELUDE,
                )
                if build_code_execution is _REAL_BUILD_CODE_EXECUTION:
                    bundle = build_code_execution(
                        session,
                        config=bundle_config,
                        job_runner=lambda: runner_ref[0],
                    )
                else:
                    bundle = build_code_execution(
                        session,
                        config=bundle_config,
                    )

                original_handler = bundle.handlers["code_execute"]

                bridge_state = getattr(session, "_finance_bridge_state", None)
                if not isinstance(bridge_state, dict):
                    bridge_state = {
                        "bridge": None,
                        "refcount": 0,
                        "lock": asyncio.Lock(),
                    }
                    try:
                        setattr(session, "_finance_bridge_state", bridge_state)
                    except Exception:
                        pass

                async def _acquire_session_bridge(work_dir: str) -> Any:
                    async with bridge_state["lock"]:
                        active = bridge_state.get("bridge")
                        if active is None or int(bridge_state.get("refcount") or 0) <= 0:
                            bridge_cls = globals().get("FinanceBridgeServer") or __getattr__(
                                "FinanceBridgeServer"
                            )
                            new_bridge = bridge_cls(
                                socket_path=os.path.join(
                                    work_dir,
                                    "_finance.sock",
                                ),
                                mcp_client=mcp,
                                user_paths=user_paths,
                                allowed_tools=BRIDGE_TOOLS,
                            )
                            await new_bridge.start()
                            bridge_state["bridge"] = new_bridge
                            bridge_state["refcount"] = 1
                            return new_bridge
                        active._user_paths = dict(user_paths or {})
                        bridge_state["refcount"] = int(bridge_state["refcount"]) + 1
                        return active

                async def _release_session_bridge() -> None:
                    async with bridge_state["lock"]:
                        count = int(bridge_state.get("refcount") or 0)
                        if count <= 1:
                            active = bridge_state.get("bridge")
                            bridge_state["bridge"] = None
                            bridge_state["refcount"] = 0
                            if active is not None:
                                await active.stop()
                        else:
                            bridge_state["refcount"] = count - 1

                async def _guarded_code_execute(tool_input, **kwargs):
                    await _CODE_EXEC_SEMAPHORE.acquire()
                    bridge_acquired = False
                    keep_alive_for_bg = False
                    try:
                        work_dir = bundle.ensure_work_dir()

                        client_module_path = os.path.join(
                            work_dir,
                            "finance_client.py",
                        )
                        with open(client_module_path, "w", encoding="utf-8") as handle:
                            handle.write(build_client_module_source())

                        await _acquire_session_bridge(work_dir)
                        bridge_acquired = True
                        result, err = await original_handler(tool_input, **kwargs)
                        if (
                            err is None
                            and isinstance(result, dict)
                            and result.get("status") == "running"
                            and result.get("task_id")
                        ):
                            task_id = str(result["task_id"])
                            active_runner = runner_ref[0]
                            registry = getattr(active_runner, "_task_registry", None)
                            entry = (
                                registry.get(task_id)
                                if registry is not None and hasattr(registry, "get")
                                else None
                            )
                            bg_task = getattr(entry, "asyncio_task", None)
                            if bg_task is not None or entry is not None:
                                keep_alive_for_bg = True

                                async def _release_bg_code_exec_when_done() -> None:
                                    try:
                                        if bg_task is not None and hasattr(bg_task, "__await__"):
                                            await asyncio.gather(bg_task, return_exceptions=True)
                                        elif entry is not None:
                                            for _ in range(1200):
                                                state_val = str(getattr(entry, "state", "") or "").lower()
                                                if state_val and "running" not in state_val and "queued" not in state_val:
                                                    break
                                                await asyncio.sleep(0.05)
                                    finally:
                                        try:
                                            await _release_session_bridge()
                                        finally:
                                            _CODE_EXEC_SEMAPHORE.release()

                                asyncio.create_task(_release_bg_code_exec_when_done())
                        return result, err
                    finally:
                        if not keep_alive_for_bg:
                            try:
                                if bridge_acquired:
                                    await _release_session_bridge()
                            finally:
                                _CODE_EXEC_SEMAPHORE.release()

                local_tool_handlers["code_execute"] = _guarded_code_execute
                extra_tool_defs.extend(bundle.tool_definitions)
                code_exec_qualifier = bundle.approval_qualifier
                code_exec_spill_provider = build_spill_sink(bundle.ensure_work_dir)
                if channel == "web":
                    on_tool_result_hook = _make_activate_skill_hook(session, chain=_on_tool_result)
                else:
                    on_tool_result_hook = _on_tool_result

                base_needs_approval = needs_approval

                def _scoped_base_needs_approval(
                    t_name: str,
                    t_input: dict | None = None,
                ) -> bool:
                    return evaluate_session_scoped_approval(
                        session,
                        t_name,
                        t_input,
                        skill=skill,
                    )
                bundle_needs_approval = getattr(
                    bundle,
                    "needs_approval",
                    lambda _name, _inp=None, qualifier="": qualifier != "docker",
                )

                def merged_needs_approval(
                    tool_name: str,
                    tool_input: dict | None = None,
                    qualifier: str = "",
                ) -> bool:
                    if tool_name == "code_execute":
                        return bundle_needs_approval(tool_name, tool_input or {}, qualifier)
                    if _dedup_cross_format_requires_key_only_approval(tool_name, tool_input):
                        return base_needs_approval(tool_name)
                    if asks_for_input(tool_name, tool_input):
                        return True
                    if onboarding and tool_name in ONBOARDING_AUTO_APPROVED:
                        return False
                    if coach_debt_payoff and tool_name in COACH_DEBT_PAYOFF_AUTO_APPROVED:
                        return False
                    if coach_emergency_fund and tool_name in COACH_EMERGENCY_FUND_AUTO_APPROVED:
                        return False
                    if coach_savings_goal and tool_name in COACH_SAVINGS_GOAL_AUTO_APPROVED:
                        return False
                    if coach_spending_plan and tool_name in COACH_SPENDING_PLAN_AUTO_APPROVED:
                        return False
                    if coach_tax_readiness and tool_name in COACH_TAX_READINESS_AUTO_APPROVED:
                        return False
                    if (
                        coach_homebuying_readiness
                        and tool_name in COACH_HOMEBUYING_READINESS_AUTO_APPROVED
                    ):
                        return False
                    if (
                        coach_retirement_contribution_readiness
                        and tool_name
                        in COACH_RETIREMENT_CONTRIBUTION_READINESS_AUTO_APPROVED
                    ):
                        return False
                    if (
                        coach_retirement_income_readiness
                        and tool_name
                        in COACH_RETIREMENT_INCOME_READINESS_AUTO_APPROVED
                    ):
                        return False
                    if (
                        coach_investment_readiness
                        and tool_name in COACH_INVESTMENT_READINESS_AUTO_APPROVED
                    ):
                        return False
                    if (
                        coach_estate_document_readiness
                        and tool_name in COACH_ESTATE_DOCUMENT_READINESS_AUTO_APPROVED
                    ):
                        return False
                    if (
                        coach_financial_plan_intake
                        and tool_name in COACH_FINANCIAL_PLAN_INTAKE_AUTO_APPROVED
                    ):
                        return False
                    if (
                        coach_risk_insurance_readiness
                        and tool_name
                        in COACH_RISK_INSURANCE_READINESS_AUTO_APPROVED
                    ):
                        return False
                    if (
                        coach_advisor_handoff_readiness
                        and tool_name
                        in COACH_ADVISOR_HANDOFF_READINESS_AUTO_APPROVED
                    ):
                        return False
                    return _scoped_base_needs_approval(tool_name, tool_input)

                approval_gate = merged_needs_approval
            else:
                base_needs_approval = needs_approval

                def _scoped_base_needs_approval_no_code(
                    t_name: str,
                    t_input: dict | None = None,
                    _qualifier: str = "",
                ) -> bool:
                    return evaluate_session_scoped_approval(
                        session,
                        t_name,
                        t_input,
                        skill=skill,
                    )
                if (
                    onboarding
                    or coach_debt_payoff
                    or coach_emergency_fund
                    or coach_savings_goal
                    or coach_spending_plan
                    or coach_tax_readiness
                    or coach_homebuying_readiness
                    or coach_retirement_contribution_readiness
                    or coach_retirement_income_readiness
                    or coach_investment_readiness
                    or coach_estate_document_readiness
                    or coach_financial_plan_intake
                    or coach_risk_insurance_readiness
                    or coach_advisor_handoff_readiness
                ):
                    base_needs_approval = needs_approval

                    def onboarding_needs_approval(
                        tool_name: str,
                        tool_input: dict | None = None,
                        qualifier: str = "",
                    ) -> bool:
                        del qualifier
                        if _dedup_cross_format_requires_key_only_approval(tool_name, tool_input):
                            return base_needs_approval(tool_name)
                        if asks_for_input(tool_name, tool_input):
                            return True
                        if tool_name in ONBOARDING_AUTO_APPROVED:
                            if onboarding:
                                return False
                        if tool_name in COACH_DEBT_PAYOFF_AUTO_APPROVED:
                            if coach_debt_payoff:
                                return False
                        if tool_name in COACH_EMERGENCY_FUND_AUTO_APPROVED:
                            if coach_emergency_fund:
                                return False
                        if tool_name in COACH_SAVINGS_GOAL_AUTO_APPROVED:
                            if coach_savings_goal:
                                return False
                        if tool_name in COACH_SPENDING_PLAN_AUTO_APPROVED:
                            if coach_spending_plan:
                                return False
                        if tool_name in COACH_TAX_READINESS_AUTO_APPROVED:
                            if coach_tax_readiness:
                                return False
                        if tool_name in COACH_HOMEBUYING_READINESS_AUTO_APPROVED:
                            if coach_homebuying_readiness:
                                return False
                        if (
                            tool_name
                            in COACH_RETIREMENT_CONTRIBUTION_READINESS_AUTO_APPROVED
                        ):
                            if coach_retirement_contribution_readiness:
                                return False
                        if (
                            tool_name
                            in COACH_RETIREMENT_INCOME_READINESS_AUTO_APPROVED
                        ):
                            if coach_retirement_income_readiness:
                                return False
                        if tool_name in COACH_INVESTMENT_READINESS_AUTO_APPROVED:
                            if coach_investment_readiness:
                                return False
                        if tool_name in COACH_ESTATE_DOCUMENT_READINESS_AUTO_APPROVED:
                            if coach_estate_document_readiness:
                                return False
                        if tool_name in COACH_FINANCIAL_PLAN_INTAKE_AUTO_APPROVED:
                            if coach_financial_plan_intake:
                                return False
                        if tool_name in COACH_RISK_INSURANCE_READINESS_AUTO_APPROVED:
                            if coach_risk_insurance_readiness:
                                return False
                        if (
                            tool_name
                            in COACH_ADVISOR_HANDOFF_READINESS_AUTO_APPROVED
                        ):
                            if coach_advisor_handoff_readiness:
                                return False
                        return _scoped_base_needs_approval_no_code(tool_name, tool_input)

                    approval_gate = onboarding_needs_approval
                else:
                    approval_gate = _scoped_base_needs_approval_no_code
            # One step bound for every path (`GatewaySettings.max_turns`, the runner's soft turn ladder); skills
            # declare none (fail-closed-local-guards rule 5: containment never varies per skill).
            max_turns = settings.max_turns
            request_approval = "use-request-context"
            runner_timeout = (
                skill_profile.timeout
                if skill_profile and skill_profile.timeout
                else settings.per_turn_timeout
            )
            if channel == "telegram" and not compaction:
                runner_timeout = max(runner_timeout, settings.telegram_per_turn_timeout)
            skill_budget = getattr(skill_profile, "max_budget_usd", None) if skill_profile is not None else None
            if skill_budget is not None:
                max_budget_usd = (
                    min(max_budget_usd, float(skill_budget))
                    if max_budget_usd is not None
                    else float(skill_budget)
                )

        effective_model_override = model_override or (
            skill_profile.model if skill_profile is not None else None
        )
        server_directed_model = bool(
            (
                web_resolution is not None
                and web_resolution.action in {"downgrade", "block"}
            )
            or (skill_profile is not None and skill_profile.model)
        )
        default_policy_key = (
            model_selection_policy.capabilities[SESSION_DRIVER_CAPABILITY]
            .default.model_key
        )
        default_policy_model = (
            model_registry.models[default_policy_key].upstream_model
            if default_policy_key in model_registry.models
            else default_policy_key.removeprefix("anthropic.")
        )
        # A session the credentials resolver did not bind runs on the operator's
        # own credential.
        effective_auth = getattr(session, "auth_config", None) or _operator_credential_for_run(
            auth_config, run_owner=run_is_deployment_owner
        )
        capability_execution = _resolve_capability_execution_for_turn(
            registry=model_registry,
            selection_policy=model_selection_policy,
            provider=resolved_provider,
            model_id=effective_model_override,
            default_model=default_policy_model,
            thinking=settings.thinking,
            session_auth=effective_auth,
            fallback_auth=auth_config,
            user_id=usage_user_id or "0",
            channel=channel,
            existing_execution=getattr(request, "capability_execution", None),
            allow_policy_admit=server_directed_model,
        )
        # Web chat with full egress advertises the request's core (WEB_CORE_TOOLS plus the tools
        # its conditional prompt blocks name) and loads the rest per conversation through
        # search_tools. The excluded set stays the only exclusion authority: search_tools only
        # grows what the getter returns, and the runner filters that through excluded_tools again.
        # A compaction request (web or Telegram summarising its own history) is offered no
        # tool and never touches the conversation's loaded tools.
        web_progressive_tools = channel == "web" and ai_egress_mode == "full" and not compaction
        web_core_tools: frozenset[str] = WEB_CORE_TOOLS
        web_loaded_tools: set[str] = set()
        if web_progressive_tools:
            from .prompt import WEB_TOOL_SEARCH_PROMPT
            web_core_tools = web_request_core_tools(
                skill_playbook=skill_profile.system_prompt if skill_profile is not None else None,
                upload=upload_context is not None,
                catalog=(str(tool.get("name") or "") for tool in mcp.get_tool_definitions()),
            )
            if isinstance(system_prompt, list):
                system_prompt = [*system_prompt, (WEB_TOOL_SEARCH_PROMPT, False)]
            else:
                system_prompt = f"{system_prompt}{WEB_TOOL_SEARCH_PROMPT}"
            web_conv_id = get_conversation_id()
            if web_conv_id:
                loaded_by_conv: dict[str, set[str]] = getattr(session, "_web_loaded_tools", {})
                web_loaded_tools = loaded_by_conv.setdefault(web_conv_id, set())
                session._web_loaded_tools = loaded_by_conv
                history = getattr(request, "messages", None) or ()
                if not any(
                    (msg.get("role") if isinstance(msg, Mapping) else getattr(msg, "role", None)) == "assistant"
                    for msg in history
                ):
                    # A history with no assistant turn makes the runner start a new tool
                    # anchor; earlier loads must not join it, so the anchor stays core-only.
                    web_loaded_tools.clear()

        def _full_tool_definitions() -> list[dict[str, Any]]:
            return mcp.get_tool_definitions() + extra_tool_defs

        def _get_tool_definitions() -> list[dict[str, Any]]:
            # Compaction is offered no tool at all. An empty offer, not an all-excluded one: the
            # provider refuses a request whose every tool is deferred.
            if compaction:
                return []
            if not web_progressive_tools:
                return _full_tool_definitions()
            visible = web_core_tools | web_loaded_tools
            return [
                tool for tool in mcp.get_tool_definitions() if tool.get("name") in visible
            ] + extra_tool_defs

        async def _handle_search_tools(
            tool_input: dict[str, Any],
            **_kwargs: Any,
        ) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
            if not isinstance(tool_input, dict):
                return None, {"code": "invalid_input", "message": "tool_input must be a mapping"}
            visible = web_core_tools | web_loaded_tools
            candidates = [
                tool
                for tool in mcp.get_tool_definitions()
                if tool.get("name") not in visible and tool.get("name") not in excluded_tools
            ]
            matches = rank_deferred_tools(
                tool_input.get("query"),
                tool_input.get("names"),
                tool_input.get("limit"),
                candidates,
            )
            loaded = [str(tool["name"]) for tool in matches]
            web_loaded_tools.update(loaded)
            result: dict[str, Any] = {
                "loaded": loaded,
                "tools": [
                    {
                        "name": str(tool["name"]),
                        "description": str(tool.get("description") or "").strip().split("\n", 1)[0][:200],
                    }
                    for tool in matches
                ],
                "_load_local_tools": loaded,
            }
            requested = tool_input.get("names")
            already = sorted(
                {str(name) for name in requested if str(name) in visible}
                if isinstance(requested, list)
                else set()
            )
            if already:
                result["already_available"] = already
            if not loaded and not already:
                result["message"] = "No matching tools are available in web chat."
            return result, None

        def _resolve_approval_route():
            route = getattr(session, "approval_route", NO_APPROVAL_ROUTE)
            if route is not NO_APPROVAL_ROUTE:
                return route
            store = getattr(session, "approval_store", None)
            policy = getattr(session, "approval_policy", None)
            if type(session) is GatewaySession and store is not None and policy is not None:
                return DurableLocalApprovalRoute(store, policy, session)
            return NO_APPROVAL_ROUTE

        def _build_dispatcher(req_ctx: RequestContext) -> ToolDispatcher:
            dispatcher_session_id = str(getattr(session, "session_id", "") or "")
            dispatcher_role = str(getattr(session, "role", None) or "owner")
            return UserScopedDispatcher(
                mcp_client=req_ctx.mcp_client or mcp,
                local_tool_handlers=local_tool_handlers,
                needs_approval=approval_gate,
                request_approval=None if request_approval is None else req_ctx.request_approval,
                approval_route=_resolve_approval_route(),
                capability_bind=capability_execution.bind,
                user_paths=user_paths,
                event_log=req_ctx.event_log,
                approval_key_qualifier=code_exec_qualifier,
                interceptors=request_interceptors,
                session_id=dispatcher_session_id,
                role=dispatcher_role,
                run_context=_finance_run_context(
                    user_id=session_owner_user_id(session),
                    request_id=get_request_id() or dispatcher_session_id,
                    session_id=dispatcher_session_id,
                    channel=str(channel or "web"),
                    role=dispatcher_role,
                ),
            )

        session_summaries: list[SessionUsageSummary] = getattr(
            session, "_session_usage_summaries", None
        )
        if session_summaries is None:
            session_summaries = []
            try:
                setattr(session, "_session_usage_summaries", session_summaries)
            except Exception:
                pass

        child_summary_meta_by_sid: dict[str, dict[str, Any]] = {}
        recorded_child_summary_keys: set[str] = set()

        def _record_child_summary(summary: SessionUsageSummary, meta: Mapping[str, Any]) -> None:
            if not timing_db_path:
                return
            dedup_k = f"{meta.get('job_id')}:{getattr(summary, 'session_id', '')}:{getattr(summary, 'request_id', '')}"
            if dedup_k in recorded_child_summary_keys:
                return
            recorded_child_summary_keys.add(dedup_k)
            try:
                record_session_usage_summary(
                    Path(timing_db_path),
                    summary,
                    role=str(meta.get("role") or "driver"),
                    job_id=meta.get("job_id"),
                    route=meta.get("route"),
                    credential_ref=meta.get("credential_ref"),
                    is_byok=bool(web_resolution is not None and web_resolution.mode == "byok"),
                )
            except Exception:
                log.debug("child session usage summary cost attribution skipped", exc_info=True)

        async def _combined_on_session_summary(summary: SessionUsageSummary) -> None:
            session_summaries.append(summary)
            active_runner = runner_ref[0]
            if active_runner is not None:
                delivered = getattr(active_runner, "_delivered_session_summaries", None)
                if isinstance(delivered, list):
                    delivered.append(summary)
            sid = str(getattr(summary, "session_id", "") or "")
            child_meta = child_summary_meta_by_sid.get(sid)
            if child_meta is not None:
                _record_child_summary(summary, child_meta)
            for hook in (on_session_summary, getattr(settings, "on_session_summary", None)):
                if callable(hook):
                    res = hook(summary)
                    if asyncio.iscoroutine(res):
                        await res
        call_counter = itertools.count(1)

        async def _handle_gateway_run_agent(
            tool_input: dict[str, Any],
            **_kwargs: Any,
        ) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
            active_runner: AgentRunner | None = runner_ref[0]
            if active_runner is None:
                return None, {"code": "runner_not_ready", "message": "Parent AgentRunner is not initialized"}
            if not isinstance(tool_input, dict):
                return None, {"code": "invalid_input", "message": "tool_input must be a mapping"}
            effective_egress = normalize_ai_egress_mode(
                getattr(session, "ai_egress_mode", None) or ai_egress_mode
            )
            if effective_egress == "off":
                return None, {
                    "code": "ai_egress_blocked",
                    "message": "AI egress is disabled (ai_egress_mode='off'); sub-agent delegation refused.",
                }
            role = str(tool_input.get("role") or "driver").strip().lower()
            objective = str(tool_input.get("objective") or "").strip()
            if not objective:
                return None, {"code": "invalid_input", "message": "objective is required"}
            if role not in {"driver", "advisor", "author", "reviewer"}:
                return None, {"code": "invalid_role", "message": f"unsupported sub-agent role: {role!r}"}
            skill_cap = (
                getattr(skill_profile, "max_budget_usd", None)
                if skill_profile is not None
                else None
            )
            active_job_id = (
                str(tool_input.get("job_id") or getattr(request, "job_id", None) or request_context.get("job_id") or "").strip()
                or None
            )
            effective_job_id = (
                active_job_id
                or f"session:{getattr(session, 'session_id', '') or 'default'}"
            )
            role_spent_usd = 0.0
            try:
                if timing_db_path and Path(timing_db_path).exists():
                    from finance_cli import db as finance_db

                    def _load_role_routing_and_spend():
                        with finance_db.connect(
                            Path(timing_db_path),
                            busy_timeout=5000,
                            expected_user_id=usage_user_id or None,
                        ) as role_conn:
                            r_prov, r_mod = resolve_role_route(
                                role,
                                routes_config=routes_config,
                                author_bind=capability_execution.bind,
                                conn=role_conn,
                            )
                            eff_bud = resolve_effective_role_budget_usd(
                                role,
                                conn=role_conn,
                                skill_max_budget_usd=skill_cap,
                            )
                            rep = cost_report_by_role(role_conn, job_id=effective_job_id)
                            spent = float(
                                ((rep.get("roles") or {}).get(role) or {}).get("cost_usd", 0.0) or 0.0
                            )
                            return r_prov, r_mod, eff_bud, spent

                    route_provider, route_model, effective_role_budget_usd, role_spent_usd = (
                        _load_role_routing_and_spend()
                    )
                else:
                    route_provider, route_model = resolve_role_route(
                        role,
                        routes_config=routes_config,
                        author_bind=capability_execution.bind,
                    )
                    effective_role_budget_usd = resolve_effective_role_budget_usd(
                        role,
                        skill_max_budget_usd=skill_cap,
                    )
            except PermissionError as exc:
                return None, {"code": "provider_egress_not_allowed", "message": str(exc)}
            except ValueError as exc:
                return None, {"code": "role_resolution_failed", "message": str(exc)}
            if effective_role_budget_usd is not None and role_spent_usd >= effective_role_budget_usd:
                return None, {
                    "code": "role_budget_exceeded",
                    "message": (
                        f"role {role!r} budget cap (${effective_role_budget_usd:.2f}) exceeded "
                        f"(spent ${role_spent_usd:.2f})"
                    ),
                }

            unit_kind_arg = tool_input.get("unit_kind") or request_context.get("unit_kind")
            unit_id_arg = tool_input.get("unit_id") or request_context.get("unit_id")
            if unit_kind_arg:
                await active_runner._aggregator.declare_unit(
                    str(unit_kind_arg),
                    str(unit_id_arg) if unit_id_arg is not None else None,
                )
            effective_child_model = (
                web_resolution.effective_model
                if (web_resolution is not None and web_resolution.action == "downgrade")
                else route_model
            )
            child_allow_policy_admit = bool(
                (web_resolution is not None and web_resolution.action == "downgrade")
                or not bool(settings.allowed_models)
            )
            try:
                child_execution = _resolve_capability_execution_for_turn(
                    registry=model_registry,
                    selection_policy=model_selection_policy,
                    provider=resolved_provider,
                    model_id=effective_child_model,
                    default_model=default_policy_model,
                    thinking=settings.thinking,
                    session_auth=effective_auth,
                    fallback_auth=auth_config,
                    user_id=usage_user_id or "0",
                    channel=channel,
                    existing_execution=None,
                    allow_policy_admit=child_allow_policy_admit,
                )
            except CapabilityResolutionError as exc:
                return None, {"code": exc.code, "message": str(exc)}
            effective_route_model = child_execution.bind.upstream_model
            call_idx = next(call_counter)
            task_id = f"subtask_{call_idx}_{uuid4().hex[:12]}"
            logical_task = OrdinaryDelegationTaskRef(
                delegation_id=f"inv_{task_id}",
                operation=AgentOperationRef(
                    namespace="agent-operation",
                    name=role,
                    version="1.0",
                    digest="sha256:" + "0" * 64,
                ),
            )
            attempt = AttemptRef(
                physical_task_id=task_id,
                attempt_number=1,
                attempt_id=f"att_{task_id}",
            )
            requirement = ResultRequirement(
                terminal_narrative="optional",
                outcome=OutcomeRequirement(required=False),
            )
            provenance = TaskResultProvenance(
                admitted_task_digest="sha256:" + "1" * 64,
                model_bind_digest="sha256:" + "2" * 64,
                capability_binding_digest="sha256:" + "3" * 64,
                tool_grant_digest="sha256:" + "4" * 64,
            )

            async def _execute_child(
                _bg_input: dict[str, Any],
                **bg_kwargs: Any,
            ) -> tuple[Any, dict[str, Any] | None]:
                task_entry = bg_kwargs.get("task_entry")
                last_tool_status: dict[str, str] = {}

                def _observe_sub_event(ev: dict[str, Any], _sub_sid: str) -> None:
                    if ev.get("type") == "tool_call_complete":
                        t_name = str(ev.get("tool_name") or ev.get("name") or "tool")
                        err = ev.get("error")
                        res_obj = ev.get("result")
                        res_err = (
                            isinstance(res_obj, Mapping)
                            and str(res_obj.get("status") or "").lower() == "error"
                        )
                        if err or res_err or ev.get("is_error") is True:
                            last_tool_status[t_name] = "failed"
                        else:
                            last_tool_status[t_name] = "succeeded"

                child_log = EventLog()
                child_req_ctx = RequestContext(
                    session,
                    child_log,
                    _make_request_approval(session, child_log),
                    getattr(session, "result_queue", None),
                    mcp,
                )
                child_user_paths = dict(user_paths) if user_paths is not None else None
                child_sid = f"sub{call_idx}:{getattr(session, 'session_id', '')}"
                child_role = str(getattr(session, "role", None) or "owner")
                child_dispatcher = UserScopedDispatcher(
                    mcp_client=mcp,
                    local_tool_handlers={
                        k: v
                        for k, v in local_tool_handlers.items()
                        if k not in _PARENT_ONLY_LOCAL_TOOLS
                    },
                    needs_approval=approval_gate,
                    request_approval=child_req_ctx.request_approval,
                    approval_route=_resolve_approval_route(),
                    capability_bind=child_execution.bind,
                    user_paths=child_user_paths,
                    event_log=child_log,
                    approval_key_qualifier=code_exec_qualifier,
                    interceptors=request_interceptors,
                    session_id=child_sid,
                    role=child_role,
                    run_context=_finance_run_context(
                        user_id=session_owner_user_id(session),
                        request_id=get_request_id() or child_sid,
                        session_id=child_sid,
                        channel=str(channel or "web"),
                        role=child_role,
                    ),
                    # Children are short-lived and reuse no cached prefix: they keep the full catalog.
                    get_tool_definitions=lambda: [
                        d
                        for d in _full_tool_definitions()
                        if d.get("name") not in _PARENT_ONLY_LOCAL_TOOLS
                    ],
                )
                child_meta_entry = {
                    "role": role,
                    "job_id": effective_job_id,
                    "route": f"{route_provider}/{effective_route_model}",
                    "credential_ref": getattr(child_execution.bind, "credential_ref", None),
                }
                child_summary_meta_by_sid[child_sid] = child_meta_entry
                summaries_before = len(session_summaries)
                remaining_role_budget = (
                    max(0.0, float(effective_role_budget_usd) - role_spent_usd)
                    if effective_role_budget_usd is not None
                    else None
                )

                def _bind_child_runner(child_runner: Any) -> None:
                    _install_runner_runtime_limits(
                        child_runner,
                        per_turn_timeout=runner_timeout,
                        max_budget_usd=remaining_role_budget,
                        client_timeout=settings.client_timeout,
                        spend=spend_ref[0],
                        child=True,
                    )

                child_excluded = set(excluded_tools) | _PARENT_ONLY_LOCAL_TOOLS
                task_result, spawn_err = await active_runner.spawn_sub_agent(
                    objective,
                    capability_execution=child_execution,
                    skill_name=role,
                    logical_task=logical_task,
                    attempt=attempt,
                    result_requirement=requirement,
                    result_provenance=provenance,
                    system_prompt=f"You are a delegated {role} sub-agent.",
                    dispatcher=child_dispatcher,
                    sub_session=None,
                    excluded_tools=child_excluded,
                    call_index=call_idx,
                    task_entry=task_entry,
                    on_sub_event=_observe_sub_event,
                    bind_job_runner=_bind_child_runner,
                )
                for new_sum in session_summaries[summaries_before:]:
                    if str(getattr(new_sum, "session_id", "") or "") == child_sid:
                        _record_child_summary(new_sum, child_meta_entry)
                if spawn_err is not None:
                    return None, spawn_err
                unresolved_failures = [
                    t for t, st in last_tool_status.items() if st == "failed"
                ]
                if task_result is not None and unresolved_failures:
                    # Settlement derives from the child's runner transcript, never worker prose:
                    # an unresolved tool failure forces execution.status = 'failed'.
                    failed_settlement = ExecutionSettlement(
                        status="failed",
                        terminal_reason=f"tool_execution_failed: {', '.join(unresolved_failures)}",
                    )
                    task_result = task_result.model_copy(
                        update={"execution": failed_settlement}
                    )
                return task_result, None

            if bool(tool_input.get("background", False)):
                sem = getattr(active_runner, "_sub_agent_semaphore", None)
                if sem is None:
                    sem = asyncio.Semaphore(active_runner._containment.max_concurrent_children)
                    setattr(active_runner, "_sub_agent_semaphore", sem)
                bg_entry = active_runner._task_registry.register(
                    "sub_agent",
                    agent_name=role,
                    task_id=task_id,
                )
                active_runner._task_registry.transition(task_id, TaskState.RUNNING)

                async def _bounded_bg_child(bg_in: dict[str, Any], **bg_kw: Any):
                    try:
                        async with sem:
                            t_res, t_err = await _execute_child(bg_in, task_entry=bg_entry, **bg_kw)
                    except asyncio.CancelledError:
                        active_runner._task_registry.transition(
                            task_id,
                            TaskState.INTERRUPTED,
                            error={"code": "cancelled", "message": "background sub-agent cancelled"},
                        )
                        raise
                    except Exception as exc:
                        err_obj = {"code": "child_exception", "message": str(exc)}
                        active_runner._task_registry.transition(
                            task_id,
                            TaskState.FAILED,
                            error=err_obj,
                        )
                        return None, err_obj
                    if t_err is not None:
                        active_runner._task_registry.transition(
                            task_id,
                            TaskState.FAILED,
                            error=t_err,
                        )
                        return None, t_err
                    payload = t_res.model_dump(mode="json") if hasattr(t_res, "model_dump") else t_res
                    if isinstance(payload, dict) and payload.get("execution", {}).get("status") == "failed":
                        err_obj = {
                            "code": "child_execution_failed",
                            "message": str(payload["execution"].get("terminal_reason") or "child failed"),
                        }
                        active_runner._task_registry.transition(
                            task_id,
                            TaskState.FAILED,
                            result=payload,
                            error=err_obj,
                        )
                        return payload, err_obj
                    active_runner._task_registry.transition(
                        task_id,
                        TaskState.COMPLETED,
                        result=payload,
                    )
                    return payload, None
                bg_task = asyncio.create_task(_bounded_bg_child(tool_input))
                bg_entry.asyncio_task = bg_task
                bg_tasks = getattr(active_runner, "_delegated_background_tasks", None)
                if bg_tasks is None:
                    bg_tasks = {}
                    setattr(active_runner, "_delegated_background_tasks", bg_tasks)
                bg_tasks[task_id] = bg_task
                return {
                    "status": "queued",
                    "task_id": task_id,
                    "role": role,
                    "provider": route_provider,
                    "model": effective_route_model,
                    "max_concurrent_children": active_runner._containment.max_concurrent_children,
                }, None

            # Note: `agent_gateway` (`runner_run_loop.py`) already holds `active_runner._sub_agent_semaphore`
            # around a foreground `run_agent` tool call, so only acquire `sem` if not already held.
            sem = getattr(active_runner, "_sub_agent_semaphore", None)
            if sem is not None and not sem.locked():
                async with sem:
                    task_result, err = await _execute_child(tool_input)
            else:
                task_result, err = await _execute_child(tool_input)
            if err is not None:
                return None, err
            serialized = (
                task_result.model_dump(mode="json")
                if hasattr(task_result, "model_dump")
                else task_result
            )
            exec_status = (
                serialized.get("execution", {}).get("status", "succeeded")
                if isinstance(serialized, dict)
                else "succeeded"
            )
            return {
                "status": exec_status,
                "task_id": task_id,
                "role": role,
                "provider": route_provider,
                "model": effective_route_model,
                "task_result": serialized,
            }, None

        if not compaction and ai_egress_mode != "off":
            local_tool_handlers["run_agent"] = _handle_gateway_run_agent
            if not any(d.get("name") == "run_agent" for d in extra_tool_defs):
                extra_tool_defs.append(make_gateway_run_agent_tool_def(routes_config))
        if web_progressive_tools:
            local_tool_handlers[SEARCH_TOOLS_TOOL_NAME] = _handle_search_tools
            extra_tool_defs.append(copy.deepcopy(SEARCH_TOOLS_TOOL_DEF))

        def _build_runner(
            event_log: EventLog,
            session_id: str,
            started_at: float | None = None,
        ) -> AgentRunner:
            # The turn's time limit is per step and leaves out the time spent waiting on the user's card answers.
            activity = _TurnActivity()
            activity.watch(event_log)
            turn_spend = _TurnSpend(runtime_on_usage)
            spend_ref[0] = turn_spend
            request_approval_cb = _make_request_approval(session, event_log)
            req_ctx = RequestContext(
                session,
                event_log,
                request_approval_cb,
                getattr(session, "result_queue", None),
                mcp,
            )
            dispatcher = _build_dispatcher(req_ctx)
            if isinstance(effective_auth, dict):
                effective_auth_data = effective_auth
            elif hasattr(effective_auth, "to_dict"):
                effective_auth_data = effective_auth.to_dict()
            else:
                effective_auth_data = {}
            rate_table = getattr(resolved_provider, "_rate_table", None)
            resolved_rate_table_version = str(
                effective_auth_data.get("rate_table_version")
                or getattr(rate_table, "version", "unknown")
                or "unknown"
            )
            resolved_billing_mode = str(effective_auth_data.get("billing_mode") or "metered")
            if containment is not None:
                containment_overrides = {
                    k: v
                    for k, v in default_containment._settings().to_dict().items()
                    if k not in ("approval_policy", "approve_live_orders")
                }
                containment_overrides["writer_soft_turn_budget"] = max_turns
                containment_overrides["child_soft_turn_budget"] = max_turns
                runner_containment = ContainmentSettings(**containment_overrides)
            else:
                runner_containment = build_gateway_containment_settings(
                    routes_config,
                    writer_soft_turn_budget=max_turns,
                    child_soft_turn_budget=max_turns,
                )
            runner_kwargs: Dict[str, Any] = dict(
                capability_execution=capability_execution,
                mcp_client=mcp,
                excluded_tools=excluded_tools,
                get_tool_definitions=_get_tool_definitions,
                on_tool_result=on_tool_result_hook,
                on_usage=turn_spend,
                on_session_summary=_combined_on_session_summary,
                on_tool_timing=on_tool_timing_hook if not compaction else None,
                compaction_trigger=compaction_trigger if not compaction else None,
                compaction_instructions=compaction_instructions if not compaction else None,
                user_id=usage_user_id or None,
                request_id=get_request_id(),
                billing_mode=resolved_billing_mode,
                rate_table_version=resolved_rate_table_version,
                channel=getattr(session, "channel", None) or channel,
                code_execution_spill_dir_provider=code_exec_spill_provider,
                # A session catalog makes the runner frame an excluded tool as a deferred
                # tool; a request whose only tool is deferred is refused by the provider,
                # so the tool-free compaction runs without one.
                gateway_session=(
                    session if type(session) is GatewaySession and not compaction else None
                ),
                containment=runner_containment,
                soft_budget_kind="writer",
                agent_session_log=_InMemoryDurableSessionLog(),
                started_at=started_at,
            )
            if AgentRunner.__init__ is not _REAL_AGENT_RUNNER_INIT:
                runner_kwargs["provider"] = resolved_provider
                runner_kwargs["auth_config"] = effective_auth
            runner = AgentRunner(
                event_log,
                dispatcher,
                session_id,
                **runner_kwargs,
            )
            if getattr(runner, "_workspace_dir", None) is None:
                setattr(runner, "_workspace_dir", str(prompt_data_dir or settings.data_root))
            setattr(runner, "_delivered_session_summaries", [])
            setattr(
                runner,
                "_sub_agent_semaphore",
                asyncio.Semaphore(runner_containment.max_concurrent_children),
            )
            runner_ref[0] = runner
            _ACTIVE_GATEWAY_RUNNERS[str(session_id)] = runner
            _ACTIVE_GATEWAY_RUNNERS[str((prompt_data_dir or settings.data_root).resolve())] = runner
            _install_runner_runtime_limits(
                runner,
                per_turn_timeout=runner_timeout if not compaction else settings.per_turn_timeout,
                max_budget_usd=max_budget_usd if not compaction else None,
                client_timeout=settings.client_timeout,
                spend=turn_spend,
                activity=activity,
            )
            if post_runner_init is not None:
                post_runner_init(runner)
            if not compaction and hasattr(runner, "run") and callable(getattr(runner, "run", None)):
                base_run_for_qhook = runner.run
                q_event_sink: list[dict[str, Any]] = getattr(session, "_advisory_events", None) or []
                try:
                    setattr(session, "_advisory_events", q_event_sink)
                except Exception:
                    pass

                def _open_qhook_conn():
                    from finance_cli import db as finance_db

                    return finance_db.connect(
                        Path(timing_db_path) if timing_db_path else None,
                        busy_timeout=5000,
                        expected_user_id=usage_user_id or None,
                    )

                post_q_hook = make_post_run_question_hook(
                    conn_factory=_open_qhook_conn if timing_db_path else None,
                    event_sink=q_event_sink,
                )

                async def _run_with_question_hook(*r_args: Any, **r_kwargs: Any) -> Any:
                    res = await base_run_for_qhook(*r_args, **r_kwargs)
                    try:
                        events_list = (
                            getattr(event_log, "entries", None)
                            or getattr(event_log, "_entries", None)
                            or getattr(event_log, "events", None)
                            or getattr(event_log, "_events", None)
                            or []
                        )
                        text_chunks: list[str] = []
                        saw_tools = False
                        for ev_item in events_list:
                            ev_d = getattr(ev_item, "event", ev_item)
                            if not isinstance(ev_d, Mapping):
                                continue
                            ev_t = ev_d.get("type")
                            if ev_t in {"text", "text_delta", "assistant_text"}:
                                text_chunks.append(str(ev_d.get("text") or ev_d.get("content") or ""))
                            elif ev_t in {"tool_call", "tool_call_start", "tool_call_complete"}:
                                saw_tools = True
                        user_prompt = str(getattr(request, "message", None) or "")
                        if not user_prompt:
                            for msg in reversed(getattr(request, "messages", None) or ()):
                                m_role = msg.get("role") if isinstance(msg, Mapping) else getattr(msg, "role", None)
                                if m_role == "user":
                                    m_content = msg.get("content") if isinstance(msg, Mapping) else getattr(msg, "content", "")
                                    if isinstance(m_content, str):
                                        user_prompt = m_content
                                    break
                        # The scan is linear (`interceptors._question_segments`) and the message is capped
                        # (`MAX_CHAT_MESSAGE_CHARS`), but it is still CPU over the user's whole text plus a
                        # DB write: run it on a worker thread so the loop keeps serving /health and other users.
                        await asyncio.to_thread(
                            post_q_hook,
                            user_text=user_prompt,
                            assistant_text="".join(text_chunks),
                            had_tool_calls=saw_tools,
                            request_id=get_request_id(),
                            job_id=str(getattr(request, "job_id", None) or request_context.get("job_id") or "") or None,
                        )
                    except Exception:
                        log.debug("post-run question hook skipped", exc_info=True)
                    return res
                runner.run = _run_with_question_hook
            if attach_card is not None:
                # ai-agent-gateway's `turn_context_message` can only append after the
                # user's text; the card has to name what "this" means before it.
                base_run_for_card = runner.run

                async def _run_with_card(*r_args: Any, messages: Any, **r_kwargs: Any) -> Any:
                    return await base_run_for_card(*r_args, messages=attach_card(messages), **r_kwargs)

                runner.run = _run_with_card
            return runner
        runtime_kwargs: Dict[str, Any] = dict(
            system_prompt=system_prompt,
            build_runner=_build_runner,
            capability_execution=capability_execution,
            get_tool_definitions=_get_tool_definitions,
            build_dispatcher=_build_dispatcher,
            excluded_tools=excluded_tools,
            on_usage=runtime_on_usage,
            on_tool_result=on_tool_result_hook,
            on_tool_timing=on_tool_timing_hook if not compaction else None,
            post_runner_init=post_runner_init,
            compaction_trigger=compaction_trigger if not compaction else None,
            compaction_instructions=compaction_instructions if not compaction else None,
        )
        if ChatRuntime is not _REAL_CHAT_RUNTIME:
            runtime_kwargs["model_override"] = effective_model_override
            runtime_kwargs["max_turns"] = max_turns
        runtime = ChatRuntime(**runtime_kwargs)
        runtime.model_override = effective_model_override  # type: ignore[attr-defined]
        runtime.max_turns = max_turns  # type: ignore[attr-defined]
        return runtime

    return _build_chat_runtime


class _LazyInProcessMcpManager:
    """In-process MCP manager that defers importing `finance_cli.mcp_server` until first tool/catalog access."""

    _is_lazy_inprocess_mcp = True

    def __init__(self, settings: GatewaySettings) -> None:
        self._settings = settings
        self.started = False
        self._tool_defs: list[dict[str, Any]] | None = None
        self._tool_names: frozenset[str] = frozenset()

    async def startup(self) -> None:
        self.started = True

    async def shutdown(self) -> None:
        self.started = False

    def _ensure_loaded(self) -> None:
        if self._tool_defs is not None:
            return
        from finance_cli import mcp_server as mcp_srv
        from finance_cli.tool_registry import validate_registry

        validate_registry(mcp_srv.REGISTERED_TOOL_NAMES, strict=True)
        defs: list[dict[str, Any]] = []
        names: set[str] = set()
        components = getattr(getattr(mcp_srv.mcp, "_local_provider", None), "_components", {})
        for key, comp in components.items():
            if not str(key).startswith("tool:"):
                continue
            t_name = str(getattr(comp, "name", "") or "")
            if not t_name:
                continue
            params = dict(getattr(comp, "parameters", None) or {"type": "object", "properties": {}})
            props = dict(params.get("properties") or {})
            for internal_key in list(props):
                if is_reserved_arg(internal_key):
                    props.pop(internal_key, None)
            params["properties"] = props
            defs.append(
                {
                    "name": t_name,
                    "description": str(getattr(comp, "description", "") or ""),
                    "input_schema": params,
                }
            )
            names.add(t_name)
        if not defs:
            raise RuntimeError("finance-cli MCP server unavailable or exposed no tools")
        self._tool_defs = defs
        self._tool_names = frozenset(names)
    def get_tool_definitions(self) -> list[dict[str, Any]]:
        self._ensure_loaded()
        return copy.deepcopy(self._tool_defs or [])

    def is_mcp_tool(self, name: str) -> bool:
        self._ensure_loaded()
        return name in self._tool_names

    def get_server_for_tool(self, name: str) -> str | None:
        return "finance-cli" if self.is_mcp_tool(name) else None

    def get_policy_tool_name(self, name: str) -> str | None:
        return name if self.is_mcp_tool(name) else None

    async def call_tool(
        self,
        name: str,
        tool_input: dict[str, Any] | Any = None,
        *_args: Any,
        **_kwargs: Any,
    ) -> tuple[Any, dict[str, Any] | None]:
        self._ensure_loaded()
        from finance_cli import mcp_server as mcp_srv
        from finance_cli.response_sanitizer import sanitize_envelope
        from finance_cli.user_context import (
            UserContext,
            get_user_context,
            reset_user_context,
            set_user_context,
        )

        if hasattr(tool_input, "prepared_input"):
            raw_args = dict(getattr(tool_input, "prepared_input") or {})
        elif isinstance(tool_input, Mapping):
            raw_args = dict(tool_input)
        else:
            raw_args = {}

        user_id_arg = raw_args.get("_user_id")
        db_path_arg = raw_args.get("_user_db_path")
        rules_path_arg = raw_args.get("_user_rules_path")
        uploads_dir_arg = raw_args.get("_user_uploads_dir")
        request_id_arg = raw_args.get("_request_id")
        session_id_arg = raw_args.get("_session_id")
        storage_mode_arg = raw_args.get("_storage_mode")
        role_arg = raw_args.get("_user_role")

        clean_args = {
            k: v
            for k, v in raw_args.items()
            if not is_reserved_arg(k)
        }
        fn = getattr(mcp_srv, name, None)
        if not callable(fn):
            return None, {"code": "tool_not_found", "message": f"Unknown finance tool: {name!r}"}

        resolved_db_path = (
            Path(str(db_path_arg)).expanduser().resolve() if db_path_arg else None
        )
        normalized_storage_mode = str(storage_mode_arg or "").strip().lower()
        user_context_storage_mode = (
            normalized_storage_mode
            if normalized_storage_mode in {"local", "private_runtime"}
            else None
        )
        outer_ctx = get_user_context()
        token_user_context = None
        if resolved_db_path is not None:
            token_user_context = set_user_context(
                UserContext.from_paths(
                    db_path=resolved_db_path,
                    expected_user_id=str(user_id_arg) if user_id_arg else None,
                    rules_path=rules_path_arg,
                    uploads_dir=uploads_dir_arg,
                    local_mode=False,
                    storage_mode=user_context_storage_mode,
                    role=role_arg,
                )
            )
        elif outer_ctx is None and self._settings.data_root:
            default_db = Path(self._settings.data_root).expanduser().resolve() / "finance.db"
            if default_db.is_file():
                token_user_context = set_user_context(
                    UserContext.from_paths(
                        db_path=default_db,
                        expected_user_id=str(user_id_arg) if user_id_arg else None,
                        local_mode=(user_id_arg is None),
                        role=role_arg,
                    )
                )
        token_request = set_request_id(str(request_id_arg)) if request_id_arg else None
        token_session = set_session_id(str(session_id_arg)) if session_id_arg else None
        def _invoke_sync() -> Any:
            active_u_ctx = get_user_context()
            log_op = active_u_ctx is not None and not active_u_ctx.local_mode
            started_at = mcp_srv.utc_now_iso() if log_op else ""
            started_mono = time.monotonic() if log_op else 0.0
            start_op_id = 0
            try:
                if log_op:
                    start_op_id = mcp_srv._operation_changelog_id()
                out = fn(**clean_args)
                if isinstance(out, dict):
                    out = sanitize_envelope(out)
                if log_op and isinstance(out, dict):
                    end_op_id = mcp_srv._operation_changelog_id()
                    err_meta = mcp_srv.operation_error_metadata(out)
                    try:
                        mcp_srv._record_mcp_operation(
                            tool_name=name,
                            status="error" if err_meta else "success",
                            started_at=started_at,
                            started_monotonic=started_mono,
                            start_changelog_id=start_op_id,
                            end_changelog_id=end_op_id,
                            arguments=clean_args,
                            result_metadata=mcp_srv.operation_result_metadata(out),
                            error_metadata=err_meta,
                        )
                    except Exception:
                        log.warning("mcp_operation_log_write_failed", exc_info=True)
                return out
            except Exception as exc:
                if log_op:
                    end_op_id = mcp_srv._operation_changelog_id()
                    try:
                        mcp_srv._record_mcp_operation(
                            tool_name=name,
                            status="error",
                            started_at=started_at,
                            started_monotonic=started_mono,
                            start_changelog_id=start_op_id,
                            end_changelog_id=end_op_id,
                            arguments=clean_args,
                            error_metadata=mcp_srv.exception_error_metadata(exc),
                        )
                    except Exception:
                        log.warning("mcp_operation_log_write_failed", exc_info=True)
                raise

        import contextvars as _contextvars

        ctx_copy = _contextvars.copy_context()
        try:
            res = await asyncio.to_thread(ctx_copy.run, _invoke_sync)
        finally:
            if token_user_context is not None:
                reset_user_context(token_user_context)
            if token_request is not None:
                _request_id_var.reset(token_request)
            if token_session is not None:
                _session_id_var.reset(token_session)
        return res, None

    async def call_tool_reporting(
        self,
        name: str,
        tool_input: dict[str, Any] | Any = None,
        *args: Any,
        invocation_report: Any = None,
        **kwargs: Any,
    ) -> tuple[Any, dict[str, Any] | None]:
        if invocation_report is not None and hasattr(invocation_report, "certainty"):
            invocation_report.certainty = "settled"
        return await self.call_tool(name, tool_input, *args, **kwargs)


def _default_inline_mcp_server(settings: GatewaySettings) -> Dict[str, Any]:
    """Build an inline stdio finance-cli MCP server config scoped to settings.data_root."""
    env: Dict[str, str] = {
        "FINANCE_WEB_DATA_ROOT": str(settings.data_root),
    }
    for key in (
        "FINANCE_CLI_DATA_DIR",
        "FINANCE_CLI_DB",
        "FINANCE_CLI_USER_ID",
        "FINANCE_CLI_DISABLE_DOTENV",
        "FINANCE_CLI_ENV_FILE",
        "FINANCE_CLI_REQUIRE_DB_ENCRYPTION",
        "FINANCE_CLI_ENVELOPE_BACKEND",
    ):
        value = os.getenv(key)
        if value is not None:
            env[key] = value
    return {
        "type": "stdio",
        "command": sys.executable,
        "args": ["-m", "finance_cli.mcp_gateway"],
        "cwd": str(Path(__file__).resolve().parents[2]),
        "env": env,
    }


def create_app(settings: GatewaySettings | None = None) -> Any:
    """Create and return the FastAPI gateway app."""
    if settings is None:
        settings = load_settings()

    mcp_kwargs: Dict[str, Any] = dict(
        allowed_servers={"finance-cli"},
        default_tool_timeout=120,
        timeout_overrides={"finance-cli": 120},
    )
    mcp: Any
    if settings.mcp_config_path:
        mcp_kwargs["config_path"] = Path(settings.mcp_config_path).expanduser()
        mcp_cls = globals().get("McpClientManager") or __getattr__("McpClientManager")
        mcp = mcp_cls(**mcp_kwargs)
    elif not os.getenv("MCP_CONFIG_PATH", "").strip():
        custom_mcp_cls = globals().get("McpClientManager")
        if custom_mcp_cls is not None:
            from agent_gateway import McpClientManager as _RealMcpClientManager
        else:
            _RealMcpClientManager = None
        if custom_mcp_cls is None or custom_mcp_cls is _RealMcpClientManager:
            mcp = _LazyInProcessMcpManager(settings)
        else:
            mcp_kwargs["config_path"] = None
            mcp_kwargs["inline_servers"] = {
                "finance-cli": _default_inline_mcp_server(settings),
            }
            mcp = custom_mcp_cls(**mcp_kwargs)
    else:
        mcp_cls = globals().get("McpClientManager") or __getattr__("McpClientManager")
        mcp = mcp_cls(**mcp_kwargs)
    provider = AnthropicProvider()
    model_registry, model_selection_policy = _build_gateway_model_authority(settings)
    gateway_auth_config: Dict[str, Any] = (
        _build_auth_config(settings) if settings.anthropic_auth_token else {}
    )
    gateway_user_key_set = load_gateway_user_key_set(settings.gateway_user_keys)
    global _DEPLOYMENT_KEY_SET
    _DEPLOYMENT_KEY_SET = gateway_user_key_set
    get_pg_session = None
    pg_connection_pool = None
    session_manager = None
    if settings.database_url:
        from psycopg2 import pool as pg_pool

        # Bounded so a hung database cannot hold `/chat/init` or a pool slot.
        pg_connection_pool = pg_pool.ThreadedConnectionPool(
            0,
            5,
            dsn=settings.database_url,
            connect_timeout=max(1, math.ceil(settings.resolver_timeout_seconds)),
            options=f"-c statement_timeout={int(settings.resolver_timeout_seconds * 1000)}",
        )

        @contextmanager
        def _get_pg_session():
            conn = pg_connection_pool.getconn()
            try:
                yield conn
            finally:
                pg_connection_pool.putconn(conn)

        get_pg_session = _get_pg_session
        session_manager = _GatewaySessionManager(_get_pg_session)

    credentials_resolver = _make_credentials_resolver(
        get_session_fn=get_pg_session,
        session_secret=settings.session_secret,
        fallback_auth_token=settings.anthropic_auth_token,
        model=settings.model,
        max_tokens=settings.max_tokens,
        thinking=settings.thinking,
        key_set=gateway_user_key_set,
        entitled_model_keys=model_selection_policy.capabilities[
            SESSION_DRIVER_CAPABILITY
        ].allowed_model_keys,
        data_root=settings.data_root,
        resolver_timeout_seconds=settings.resolver_timeout_seconds,
    )

    service_credential_handle = CredentialHandle(
        handle_id="finance-cli-service-anthropic",
        provider="anthropic",
        principal="service",
        tenant_id=_GATEWAY_TENANT_ID,
        actor_id=None,
    )
    rate_table = getattr(provider, "_rate_table", None)
    service_auth_config: Dict[str, Any] = {
        **_strip_selection_auth_fields(gateway_auth_config),
        "provider": "anthropic",
        "billing_mode": str(gateway_auth_config.get("billing_mode") or "metered"),
        "rate_table_version": str(
            gateway_auth_config.get("rate_table_version")
            or getattr(rate_table, "version", "unknown")
            or "unknown"
        ),
    }
    env_base_url = str(os.getenv("ANTHROPIC_BASE_URL", "") or "").strip()
    if env_base_url and not service_auth_config.get("base_url") and not service_auth_config.get("baseURL"):
        service_auth_config["base_url"] = env_base_url

    def _materialize_service_credential(
        handle: CredentialHandle, *, user_scope: object
    ) -> MaterializedCredential:
        if handle is not service_credential_handle:
            raise RuntimeError("unknown finance-cli service credential handle")
        # The gateway passes only the run's user scope here
        # (agent_gateway/server_chat_helpers.py `_materialize_credential`), so this
        # gate is user-id level; the key-role gate runs where the session is
        # visible (resolver, per-turn fallback, host placement).
        return MaterializedCredential(
            handle=handle,
            auth_config=_operator_credential_for_run(
                service_auth_config,
                run_owner=gateway_user_key_set.is_deployment_owner(user_scope),
            ),
        )

    def _on_gateway_event(event: Dict[str, Any], session_id: str) -> None:
        event_type = event.get("type", "unknown")
        short_session_id = session_id[:12]
        if event_type == "interceptor_decision":
            log.warning(
                "gateway event: %s session=%s action=%s code=%s message=%s",
                event_type,
                short_session_id,
                event.get("action", ""),
                event.get("code", ""),
                str(event.get("message", ""))[:200],
                extra={"session_id": session_id},
            )
        elif event_type == "budget_exceeded":
            log.warning(
                "gateway event: %s session=%s total_cost=%s budget=%s",
                event_type,
                short_session_id,
                event.get("total_cost", ""),
                event.get("budget", ""),
                extra={"session_id": session_id},
            )
        elif event_type == "error":
            log.warning(
                "gateway event: %s session=%s error=%s",
                event_type,
                short_session_id,
                str(event.get("error", ""))[:200],
                extra={"session_id": session_id},
            )
        elif event_type in ("tool_call_start", "tool_call_complete"):
            log.debug(
                "gateway event: %s session=%s tool=%s",
                event_type,
                short_session_id,
                event.get("tool_name", "?"),
            )

    cors_list = [origin.strip() for origin in settings.cors_origins if origin.strip()]
    session_resume_resolver = _make_session_resume_resolver(settings)
    on_session_created = _make_on_session_created(settings)

    kwargs: Dict[str, Any] = dict(
        jwt_secret=settings.jwt_secret,
        session_ttl=settings.session_ttl,
        valid_api_keys=gateway_user_key_set.valid_api_keys,
        cors_origins=cors_list,
        default_provider=provider,
        tenant_id=_GATEWAY_TENANT_ID,
        allow_service_credentials_for_interactive=True,
        model_registry=model_registry,
        model_selection_policy=model_selection_policy,
        service_provider_handles={"anthropic": service_credential_handle},
        service_auth_config_resolver=_materialize_service_credential,
        mcp_client=mcp,
        build_chat_runtime=_make_build_chat_runtime(
            settings,
            mcp,
            session_manager,
            model_registry=model_registry,
            model_selection_policy=model_selection_policy,
            provider=provider,
        ),
        on_event=_on_gateway_event,
        on_session_created=on_session_created,
        session_resume_resolver=session_resume_resolver,
        on_startup=_make_startup(settings, mcp),
        on_shutdown=_make_shutdown(mcp, pg_connection_pool),
        log_name=_GATEWAY_LOG_NAME,
    )
    kwargs["credentials_resolver"] = credentials_resolver

    gateway_state_root = _gateway_state_root(settings.data_root, settings.state_root)
    gateway_state_dir = gateway_state_root / "gateway"
    gateway_state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        gateway_state_root.chmod(0o700)
        gateway_state_dir.chmod(0o700)
    except OSError:
        pass
    os.environ["USER_DATA_DIR"] = str(gateway_state_root)
    os.environ["GATEWAY_APPROVAL_DB_PATH"] = str(gateway_state_dir / "approvals.sqlite3")
    config = GatewayServerConfig(**kwargs)
    config.auth_config = gateway_auth_config  # type: ignore[attr-defined]
    app = create_gateway_app(config)
    app.add_middleware(GatewayInitCredentialStatusMiddleware)
    app.add_middleware(ChatMessageLengthMiddleware)
    app.add_middleware(CashNerdApprovalSettingsMiddleware)

    @app.get("/api/health/ready")
    async def gateway_ready_health() -> JSONResponse:
        authority = dict(health_fact())
        authority["revision"] = model_registry.revision
        authority["policy_revision"] = model_selection_policy.revision
        return JSONResponse(
            {
                "status": "ok",
                "package": package_health(),
                "model_authority": authority,
            }
        )

    auth_manager = getattr(app.state, "auth", None)
    session_store = getattr(auth_manager, "session_store", None)
    if session_store is not None and settings.code_execution_enabled:
        session_store.set_on_expiry(cleanup_code_execution)

    @app.middleware("http")
    async def set_request_context(request: Request, call_next):
        request_id = request.headers.get("X-Request-ID") or get_request_id() or str(uuid4())
        session_id = request.headers.get("X-Session-ID") or None
        conversation_id = request.headers.get("X-Conversation-ID") or None

        request_token = set_request_id(request_id)
        session_token = set_session_id(session_id)
        conversation_token = set_conversation_id(conversation_id)
        db_key_cache_token = begin_request_cache()
        request.state.request_id = request_id
        request.state.session_id = session_id
        request.state.conversation_id = conversation_id

        cleanup_done = False

        def _finish_request_scope() -> None:
            nonlocal cleanup_done
            if cleanup_done:
                return
            cleanup_done = True
            end_request_cache(db_key_cache_token)
            _conversation_id_var.reset(conversation_token)
            _session_id_var.reset(session_token)
            _request_id_var.reset(request_token)

        try:
            response = await call_next(request)
        except Exception:
            _finish_request_scope()
            raise

        if isinstance(response, StreamingResponse):
            response.body_iterator = _stream_cleanup_wrapper(
                response.body_iterator,
                cleanup=_finish_request_scope,
            )
            return response

        _finish_request_scope()
        return response

    return app
