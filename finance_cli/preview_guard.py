"""Read-only preview guard.

A preview (a ``--commit``-gated leaf run without ``--commit``, or a
``--dry-run`` leaf run with ``--dry-run``) must write nothing except the
allow-listed tables in :data:`PREVIEW_ALLOWED_TABLES`.  ``analytics`` and
``error_capture`` check :func:`is_preview_active` / :func:`is_telemetry_disabled`
and return early, so analytics and error tables stay untouched in preview.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

PREVIEW: ContextVar[bool] = ContextVar("finance_cli_preview", default=False)
_PREVIEW_COST_ROWS: ContextVar[int] = ContextVar("finance_cli_preview_cost_rows", default=0)

TELEMETRY_KILL_SWITCH_ENV = "CASHNERD_DISABLE_TELEMETRY"

PREVIEW_ALLOWED_TABLES: frozenset[str] = frozenset(
    {"cost_ledger", "agent_command_outcomes"}
)


def is_preview_active() -> bool:
    return bool(PREVIEW.get())


def is_telemetry_disabled() -> bool:
    return str(os.getenv(TELEMETRY_KILL_SWITCH_ENV) or "").strip().lower() in {
        "1",
        "true",
        "yes",
    }


@contextmanager
def preview_scope(active: bool = True) -> Iterator[None]:
    token = PREVIEW.set(bool(active))
    cost_token = _PREVIEW_COST_ROWS.set(0)
    try:
        yield
    finally:
        PREVIEW.reset(token)
        _PREVIEW_COST_ROWS.reset(cost_token)


def record_preview_cost_write(rows: int = 1) -> None:
    if is_preview_active():
        _PREVIEW_COST_ROWS.set(_PREVIEW_COST_ROWS.get() + int(rows))


def get_preview_cost_rows() -> int:
    return int(_PREVIEW_COST_ROWS.get())


def is_preview_args(args: Any) -> bool:
    """Return True when ``args`` describes a preview (non-committing) run.

    Dual-path leaves (both ``--commit`` and ``--dry-run``, marked with
    ``_dual_path_leaf``) are in preview when ``--dry-run`` is set.  Other
    ``--commit``-gated leaves are in preview when ``commit`` is False.
    Leaves with only ``--dry-run`` are in preview when it is True.
    """
    if args is None:
        return False
    if getattr(args, "_dual_path_leaf", False):
        return bool(getattr(args, "dry_run", False))
    if hasattr(args, "commit"):
        return getattr(args, "commit") is False
    return getattr(args, "dry_run", False) is True


def should_Run_Preview_Guard_For_Args(args: Any) -> bool:
    return is_preview_args(args)


def build_preview_side_effects(
    *, cost_rows: int | None = None, outcome_rows: int = 0
) -> list[dict[str, Any]]:
    effective_cost_rows = (
        get_preview_cost_rows()
        if cost_rows is None
        else int(cost_rows)
    )
    side_effects: list[dict[str, Any]] = []
    if effective_cost_rows > 0:
        side_effects.append(
            {"table": "cost_ledger", "rows": int(effective_cost_rows), "reason": "AI spend is real"}
        )
    if outcome_rows > 0 and not is_telemetry_disabled():
        side_effects.append(
            {
                "table": "agent_command_outcomes",
                "rows": int(outcome_rows),
                "reason": "outcome log, dry_run=1",
            }
        )
    return side_effects


__all__ = [
    "PREVIEW",
    "PREVIEW_ALLOWED_TABLES",
    "TELEMETRY_KILL_SWITCH_ENV",
    "build_preview_side_effects",
    "get_preview_cost_rows",
    "is_preview_active",
    "is_preview_args",
    "is_telemetry_disabled",
    "preview_scope",
    "record_preview_cost_write",
    "should_Run_Preview_Guard_For_Args",
]
