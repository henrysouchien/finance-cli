"""The approval surface's word that a person approved the tool call being run.

Owner of approvals: the gateway's tool dispatcher learns that a person approved a call on an approval surface (the
web card or Telegram) and attaches that fact to the call it sends as the reserved argument `APPROVAL_ARG`; the
dispatcher strips every `_user_*` argument a model supplies, so a model cannot claim an approval. A tool reads the
fact with `current_approval()`, which is set only at the gateway's tool-call boundary:

- the gateway's MCP child (`finance_cli.mcp_gateway`, which marks its process with `trust_gateway_boundary()`),
- the gateway's in-process finance client.

Every other way to call a tool (stdio or remote MCP, the CLI, any in-process caller) has no approval surface, so
`current_approval()` is None there and an argument named `APPROVAL_ARG` counts for nothing.
"""

from __future__ import annotations

from contextvars import ContextVar, Token
from typing import Any, Mapping

APPROVAL_ARG = "_user_approval"

# The surfaces a person approves on, by the channel the gateway session runs on.
SURFACE_BY_CHANNEL = {"web": "web_card", "telegram": "telegram"}

_current: ContextVar[dict[str, Any] | None] = ContextVar("finance_cli_tool_approval", default=None)
_gateway_boundary = False


def trust_gateway_boundary() -> None:
    """Mark this process as the gateway's MCP child, whose only caller is the gateway dispatcher."""
    global _gateway_boundary
    _gateway_boundary = True


def gateway_boundary() -> bool:
    return _gateway_boundary


def bind(args: Mapping[str, Any], *, trusted: bool) -> Token:
    """Set the current call's approval from the call's arguments when they come from the gateway boundary."""
    value = args.get(APPROVAL_ARG) if trusted else None
    approval = (
        dict(value)
        if isinstance(value, Mapping) and value.get("surface") in SURFACE_BY_CHANNEL.values() and value.get("approved_at")
        else None
    )
    return _current.set(approval)


def reset(token: Token) -> None:
    _current.reset(token)


def current_approval() -> dict[str, Any] | None:
    """Who approved the running call, on which surface and when; None when no person approved it on a surface."""
    return _current.get()
