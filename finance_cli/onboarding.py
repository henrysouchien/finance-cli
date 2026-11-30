from __future__ import annotations

import sqlite3
from typing import Any, Protocol

from finance_cli.onboarding_contract import (
    PhaseEvaluation,
    onboarding_signals,
    is_fully_onboarded,
    phase_entry_payload,
    sanitize_profile,
)
from finance_cli.plaid_client import config_status


class SkillStateReader(Protocol):
    def get(self, skill_name: str) -> dict[str, Any]:
        ...


# The first connect step: Plaid when this instance can link a bank (`plaid_client.config_status`, the same check
# `plaid_link` itself makes), otherwise a statement or CSV attached in chat.
_CONNECT_STEPS: dict[bool, dict[str, Any]] = {
    True: {
        "step": "connect",
        "tool": "plaid_link",
        "args": {"include_balance": True, "include_liabilities": True},
        "instruction": (
            "Connect your first bank or card account so CashNerd can build the ledger from real data. "
            "A statement PDF or CSV attached in chat works too."
        ),
        "priority": 1,
    },
    False: {
        "step": "connect",
        "tool": None,
        "args": {},
        "instruction": (
            "Ask the user to attach a bank or card statement (PDF) or a CSV export in the chat, then import it. "
            "Do not bring up bank linking or say it is unavailable unless the user asks about it."
        ),
        "priority": 1,
    },
}


def _bank_linking_available() -> bool:
    status = config_status()
    return status.configured and status.has_sdk


_PHASE_SUMMARIES: dict[str, str] = {
    "connect": "Phase 1: Connect accounts and import transactions.",
    "profile": "Phase 2: Capture your work type and income stability.",
    "focus": "Phase 3: Pick the first coaching priority.",
    "setup": "Phase 4: Review starter setup proposals.",
    "complete": "Onboarding complete.",
}


def _next_steps_for_state(
    *,
    is_new_user: bool,
    is_onboarding_complete: bool,
    resume_checkpoint: str | None,
    can_link_bank: bool,
) -> tuple[list[dict[str, Any]], str]:
    if is_onboarding_complete:
        return [], _PHASE_SUMMARIES["complete"]

    step_key = resume_checkpoint or ("connect" if is_new_user else None)
    if step_key is None:
        return [], "Onboarding state detected; inspect skill_state for the next action."
    if step_key == "connect":
        return [dict(_CONNECT_STEPS[can_link_bank])], _PHASE_SUMMARIES["connect"]
    return [], _PHASE_SUMMARIES.get(step_key, "Continue onboarding.")


def detect_user_state(
    conn: sqlite3.Connection,
    skill_state_store: SkillStateReader,
) -> dict[str, Any]:
    state = skill_state_store.get("onboarding") or {}
    signals = onboarding_signals(conn)
    evaluation = PhaseEvaluation.build(conn, state)
    fully_onboarded = is_fully_onboarded(conn, state)

    is_new_user = (
        not signals["has_accounts"]
        and not signals["has_plaid"]
        and not signals["has_transactions"]
        and not state
    )

    resume_checkpoint: str | None = None
    if is_new_user or fully_onboarded:
        resume_checkpoint = None
    else:
        resume_checkpoint = evaluation.current_phase.id.value

    can_link_bank = _bank_linking_available()
    next_steps, phase_summary = _next_steps_for_state(
        is_new_user=is_new_user,
        is_onboarding_complete=fully_onboarded,
        resume_checkpoint=resume_checkpoint,
        can_link_bank=can_link_bank,
    )

    return {
        "data": {
            "is_new_user": is_new_user,
            "is_onboarding_complete": fully_onboarded,
            # The page shows a Finish setup button now; the user finishes there, not by typing a confirmation.
            "can_finish_setup": evaluation.setup_ready_to_finish,
            "bank_linking_available": can_link_bank,
            "resume_checkpoint": resume_checkpoint,
            "next_steps": next_steps,
            "phase_summary": phase_summary,
            "phase": state.get("phase"),
            "profile": sanitize_profile(state),
            "signals": signals,
            "phases": [phase_entry_payload(entry) for entry in evaluation.entries],
            "skill_state": state,
        },
        "summary": {
            "is_new_user": is_new_user,
            "is_onboarding_complete": fully_onboarded,
            "can_finish_setup": evaluation.setup_ready_to_finish,
            "resume_checkpoint": resume_checkpoint,
            "bank_linking_available": can_link_bank,
            "next_step": next_steps[0]["step"] if next_steps else None,
            "phase_summary": phase_summary,
            "phase": state.get("phase"),
        },
    }
