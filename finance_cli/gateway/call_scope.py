"""The arguments a finance tool call carries out of the gateway: the model's own arguments, never its claims about
whose call it is, plus the calling user's context the gateway derived (database, rules, uploads, identity) and, when a
person approved the call on a surface, that approval."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from finance_cli.approval_context import APPROVAL_ARG

# Server-owned arguments a model must never supply. `_user_*` (the user's paths and identity, and `APPROVAL_ARG`) are
# matched by prefix.
RESERVED_ARG_KEYS = frozenset({"_approval_reason", "_request_id", "_session_id", "_storage_mode"})


def is_reserved_arg(key: object) -> bool:
    return str(key).startswith("_user_") or key in RESERVED_ARG_KEYS


def scoped_call_input(
    model_input: Mapping[str, Any],
    user_paths: Mapping[str, str] | None,
    approval: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """The call as it leaves the gateway: the model's arguments without any reserved key, then the user's context,
    then the person's approval. Every dispatch path (a call run at once, one run after its card, one resumed after a
    park, a sandboxed `code_execute` reaching the finance tools) sends this, so a call always lands in its own user's
    ledger and uploads, and the approval hash, computed over the model's arguments, never covers the context."""
    call = {key: value for key, value in model_input.items() if not is_reserved_arg(key)}
    call.update(user_paths or {})
    if approval is not None:
        call[APPROVAL_ARG] = dict(approval)
    return call
