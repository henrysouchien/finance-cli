"""Derived onboarding phase contract.

The web shell, MCP onboarding detection, and gateway prompt routing should all
read the same phase checks.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import date
from enum import StrEnum
from typing import Any, Callable

from finance_cli.user_provisioning import is_local_program


class PhaseStatus(StrEnum):
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETE = "complete"


class PhaseId(StrEnum):
    CONNECT = "connect"
    PROFILE = "profile"
    FOCUS = "focus"
    SETUP = "setup"


@dataclass(frozen=True)
class PhaseDefinition:
    id: PhaseId
    order: int
    verb_name: str
    completion_check: Callable[[sqlite3.Connection, dict[str, Any]], bool]
    missing_fields: Callable[[sqlite3.Connection, dict[str, Any]], list[str]]
    system_prompt_fragment_path: str


@dataclass(frozen=True)
class PhaseStatusEntry:
    phase: PhaseDefinition
    status: PhaseStatus
    missing: tuple[str, ...]


@dataclass(frozen=True)
class PhaseEvaluation:
    entries: tuple[PhaseStatusEntry, ...]
    current_phase: PhaseDefinition
    is_complete: bool
    profile: dict[str, Any]

    @property
    def setup_ready_to_finish(self) -> bool:
        """Every phase before setup is complete and setup waits only on the user's acknowledgement (the shell's
        Finish setup action, or the model writing `setup_acknowledged` when the user says so in chat)."""
        return not self.is_complete and self.current_phase.id is PhaseId.SETUP

    @classmethod
    def build(cls, conn: sqlite3.Connection, state: dict[str, Any]) -> "PhaseEvaluation":
        entries: list[PhaseStatusEntry] = []
        first_incomplete_seen = False
        current = PHASES[-1]
        complete_count = 0

        for phase in PHASES:
            missing = tuple(phase.missing_fields(conn, state))
            is_complete = not missing and phase.completion_check(conn, state)
            if is_complete:
                complete_count += 1
                status = PhaseStatus.COMPLETE
            elif not first_incomplete_seen:
                first_incomplete_seen = True
                current = phase
                status = PhaseStatus.IN_PROGRESS
            else:
                status = PhaseStatus.PENDING
            entries.append(PhaseStatusEntry(phase=phase, status=status, missing=missing))

        # The local program's operator needs no setup interview: an established ledger
        # (an active account with transactions) completes onboarding there.
        all_complete = complete_count == len(PHASES) or (is_local_program() and _ledger_established(conn))
        if all_complete:
            current = PHASES[-1]
        return cls(
            entries=tuple(entries),
            current_phase=current,
            is_complete=all_complete,
            profile=sanitize_profile(state),
        )


def _row_value(row: Any, key: str, index: int, default: Any = None) -> Any:
    if row is None:
        return default
    try:
        return row[key]
    except Exception:
        pass
    try:
        return row[index]
    except Exception:
        return default


def _count(conn: sqlite3.Connection, sql: str) -> int:
    try:
        row = conn.execute(sql).fetchone()
        return int(_row_value(row, "count", 0, 0) or 0)
    except sqlite3.OperationalError:
        return 0


def _ledger_established(conn: sqlite3.Connection) -> bool:
    return (
        _count(conn, "SELECT COUNT(*) FROM accounts WHERE is_active = 1") > 0
        and _count(conn, "SELECT COUNT(*) FROM transactions WHERE is_active = 1") > 0
    )


def transaction_date_range(conn: sqlite3.Connection) -> tuple[date, date] | None:
    """First and latest dates of the ledger's active transactions; None when it has none."""
    try:
        row = conn.execute(
            """
            SELECT MIN(date) AS min_date, MAX(date) AS max_date
              FROM transactions
             WHERE is_active = 1
               AND date IS NOT NULL
            """
        ).fetchone()
    except sqlite3.OperationalError:
        return None

    min_raw = _row_value(row, "min_date", 0)
    max_raw = _row_value(row, "max_date", 1)
    if not min_raw or not max_raw:
        return None
    try:
        return date.fromisoformat(str(min_raw)[:10]), date.fromisoformat(str(max_raw)[:10])
    except ValueError:
        return None


def _months_of_history(conn: sqlite3.Connection) -> int:
    span = transaction_date_range(conn)
    if span is None:
        return 0
    min_d, max_d = span
    return max((max_d.year - min_d.year) * 12 + (max_d.month - min_d.month), 0)


def onboarding_signals(conn: sqlite3.Connection) -> dict[str, Any]:
    account_count = _count(conn, "SELECT COUNT(*) FROM accounts WHERE is_active = 1")
    plaid_count = _count(
        conn,
        "SELECT COUNT(*) FROM plaid_items WHERE status IN ('active', 'pending', 'error')",
    )
    txn_count = _count(conn, "SELECT COUNT(*) FROM transactions WHERE is_active = 1")
    categorized_count = (
        _count(
            conn,
            "SELECT COUNT(*) FROM transactions WHERE is_active = 1 AND category_id IS NOT NULL",
        )
        if txn_count > 0
        else 0
    )
    categorization_rate = round(categorized_count / txn_count, 3) if txn_count > 0 else 0.0
    vendor_memory_count = _count(conn, "SELECT COUNT(*) FROM vendor_memory WHERE is_enabled = 1")
    months = _months_of_history(conn)
    span = transaction_date_range(conn)
    return {
        "has_accounts": account_count > 0,
        "has_plaid": plaid_count > 0,
        "has_transactions": txn_count > 0,
        "account_count": account_count,
        "plaid_count": plaid_count,
        "txn_count": txn_count,
        "transaction_count": txn_count,
        "months_of_history": months,
        "categorization_rate": categorization_rate,
        "vendor_memory_count": vendor_memory_count,
        # The data's own dates. The latest may be months before today (an old statement): it is history, not
        # "this month", which the date block in the system prompt names.
        "first_transaction_date": span[0].isoformat() if span else None,
        "latest_transaction_date": span[1].isoformat() if span else None,
    }


# Connect is complete once the ledger holds money to coach on: an active account with active transactions. One
# imported statement month is enough; thin history is the insights' concern (they report their own coverage), not
# a gate here. The same fact completes onboarding on the local program (`LOCAL-ONBOARDED-BY-LEDGER`).
def _connect_check(conn: sqlite3.Connection, state: dict[str, Any]) -> bool:
    del state
    return _ledger_established(conn)


def _connect_missing(conn: sqlite3.Connection, state: dict[str, Any]) -> list[str]:
    del state
    if _count(conn, "SELECT COUNT(*) FROM accounts WHERE is_active = 1") == 0:
        return ["account"]
    if _count(conn, "SELECT COUNT(*) FROM transactions WHERE is_active = 1") == 0:
        return ["transactions"]
    return []


def _state_has_text(state: dict[str, Any], key: str) -> bool:
    value = state.get(key)
    return isinstance(value, str) and bool(value.strip())


def _profile_check(conn: sqlite3.Connection, state: dict[str, Any]) -> bool:
    del conn
    return _state_has_text(state, "user_type") and _state_has_text(state, "income_stability")


def _profile_missing(conn: sqlite3.Connection, state: dict[str, Any]) -> list[str]:
    del conn
    missing: list[str] = []
    if not _state_has_text(state, "user_type"):
        missing.append("user_type")
    if not _state_has_text(state, "income_stability"):
        missing.append("income_stability")
    return missing


def _focus_check(conn: sqlite3.Connection, state: dict[str, Any]) -> bool:
    del conn
    return _state_has_text(state, "priority")


def _focus_missing(conn: sqlite3.Connection, state: dict[str, Any]) -> list[str]:
    del conn
    return [] if _state_has_text(state, "priority") else ["priority"]


def _setup_check(conn: sqlite3.Connection, state: dict[str, Any]) -> bool:
    del conn
    return bool(state.get("setup_acknowledged"))


def _setup_missing(conn: sqlite3.Connection, state: dict[str, Any]) -> list[str]:
    del conn
    return [] if bool(state.get("setup_acknowledged")) else ["setup_acknowledged"]


PHASES: tuple[PhaseDefinition, ...] = (
    PhaseDefinition(
        PhaseId.CONNECT,
        1,
        "Connecting your money",
        _connect_check,
        _connect_missing,
        "prompts/onboarding/phase_connect.md",
    ),
    PhaseDefinition(
        PhaseId.PROFILE,
        2,
        "Understanding your profile",
        _profile_check,
        _profile_missing,
        "prompts/onboarding/phase_profile.md",
    ),
    PhaseDefinition(
        PhaseId.FOCUS,
        3,
        "Picking your first focus",
        _focus_check,
        _focus_missing,
        "prompts/onboarding/phase_focus.md",
    ),
    PhaseDefinition(
        PhaseId.SETUP,
        4,
        "Building your starter setup",
        _setup_check,
        _setup_missing,
        "prompts/onboarding/phase_setup.md",
    ),
)


def connect_phase_complete(conn: sqlite3.Connection, state: dict[str, Any]) -> bool:
    return _connect_check(conn, state)


def is_fully_onboarded(conn: sqlite3.Connection, state: dict[str, Any]) -> bool:
    if state.get("complete") and _connect_check(conn, state):
        return True
    return PhaseEvaluation.build(conn, state).is_complete


def is_gate_open(conn: sqlite3.Connection, state: dict[str, Any]) -> bool:
    if state.get("onboarding_skipped") and _connect_check(conn, state):
        return True
    return is_fully_onboarded(conn, state)


def current_phase(conn: sqlite3.Connection, state: dict[str, Any]) -> PhaseDefinition:
    return PhaseEvaluation.build(conn, state).current_phase


def sanitize_profile(state: dict[str, Any]) -> dict[str, Any]:
    return {
        "name": state.get("name"),
        "user_type": state.get("user_type"),
        "income_stability": state.get("income_stability"),
        "priority": state.get("priority"),
    }


def phase_entry_payload(entry: PhaseStatusEntry) -> dict[str, Any]:
    return {
        "id": entry.phase.id.value,
        "order": entry.phase.order,
        "verb_name": entry.phase.verb_name,
        "status": entry.status.value,
        "missing": list(entry.missing),
    }
