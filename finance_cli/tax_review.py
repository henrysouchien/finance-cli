"""Tax return review gate: single disposition store, D1-D12 checks, verdicts, deadline, entry verify.

Owns (04 W-C / W-D; W3-W8, W14, W15):

* ``tax_reviews`` / ``tax_review_items`` / ``tax_review_dispositions`` / ``tax_gate_events``
  (migration 113) read and write paths, including the idempotent :func:`open_items`
  ingestion API that the CLI, MCP and the gateway interceptors all share.
* :func:`gate_status` -- ``can_hand_off = G0 and ... and G7``, recomputed on every call
  (never cached) from the DB.
* :func:`run_deterministic_checks` -- D1-D12, recomputed in code; submitted verdict files can
  never overwrite a deterministic result.
* :func:`compute_deadline` -- taxpayer-local deadline math from verified statutory tables.
* :func:`verify_entry_readback` / :func:`build_presend_packet` / :func:`build_explainer`.
* The ``handle_*`` leaf handlers (``(args, conn) -> {"data", "summary", "cli_report"}``).

Persistence notes (no schema beyond migration 113 is assumed):

* Committed ``tax entry verify`` and ``tax presend-packet`` results are recorded as
  ``ledger_batches`` rows (op ``tax.entry.verify`` / ``tax.presend-packet``) whose
  ``selector_json`` carries the compact result; the gate reads the latest committed record
  for the year.  Their plan rows are virtual (no applied rows), so ``ledger undo`` is a no-op.
* The payments fingerprint, entry readback hash and snapshot hash the reviewer saw are bound
  to the review row (``tax_reviews`` columns and the D4 evidence inside ``report_json``).
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import random
import re
import secrets
import shlex
import sqlite3
from collections.abc import Iterable, Mapping, Sequence
from datetime import date, datetime, time, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from functools import lru_cache
from pathlib import Path
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml

from . import agent_artifacts, tax_closeout, tax_payments, tax_profile, txn_evidence
from .advisory.tax_tables import UnsupportedTaxYear, load_year
from .commands.common import default_prep_year
from .config import PACKAGE_TEMPLATE_DIR
from .exceptions import NotFoundError, ValidationError
from .ledger_guard import LedgerPlan, canonical_mutation_envelope, record_batch, reject_placeholder, require_reason, resolve_backup

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

SOURCES: tuple[str, ...] = ("advisor", "orchestrator", "user", "reviewer")
KINDS: tuple[str, ...] = ("finding", "advisor_blocker", "user_question")
SEVERITIES: tuple[str, ...] = ("blocker", "major", "minor", "info")
ACTIONS: tuple[str, ...] = ("fix", "waive", "defer_post_filing", "answered")
ACTION_STATUS: dict[str, str] = {
    "fix": "fixed",
    "waive": "waived",
    "defer_post_filing": "deferred_post_filing",
    "answered": "answered",
}
GATE_EVENT_TYPES: tuple[str, ...] = ("submitted", "accepted", "rejected", "login_state", "browser_mode")

# Review states that bind to a snapshot/readback/payments state and go STALE on drift.
DRIFT_STATES: frozenset[str] = frozenset(
    {"REVIEWED", "OPEN_ITEMS", "DISPOSITIONED", "GATE_PASSED", "HANDED_OFF"}
)
# Review states in which a review counts as completed (G0).
ACTIVE_REVIEW_STATES: frozenset[str] = DRIFT_STATES

ENTRY_VERIFY_OP = "tax.entry.verify"
PRESEND_PACKET_OP = "tax.presend-packet"

DEFAULT_TIMEZONE = "America/New_York"
DEFAULT_BUFFER_MIN = 60
DEFAULT_TOTALS_TOLERANCE_CENTS = 100
SUMMARY_MAX_WORDS = 120

_DATA_DIR = PACKAGE_TEMPLATE_DIR / "tax"
_CONFIRMED_STATUSES = frozenset({"CONFIRMED", "DERIVED"})
_NOT_ENTERED_STATUSES = frozenset({"skipped", "do_not_enter_ok"})
_PAYMENT_PAGE_TITLES = ("extension and other tax payments", "new york payments")
_NOL_PAGE_TITLE = "net operating loss carryforward information"
_EXPENSE_PAGE_TITLES = ("business expenses", "other income and returns expense")
_ACK_BLOCKER_KINDS = frozenset({"advisor_blocker", "user_question"})
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_D_CHECK_RE = re.compile(r"^D(\d+)$")

# Deterministic check -> gate condition (G1 is the verdict rule, evaluated separately).
_GATE_CHECKS: dict[str, tuple[str, ...]] = {
    "G0": ("D1", "D12"),
    "G2": ("D10", "D11"),
    "G3": ("D4",),
    "G4": ("D2", "D3", "D8"),
    "G5": ("D5",),
    "G6": ("D7",),
    "G7": ("D9",),
}
_ITEMLESS_CHECKS = frozenset({"D10", "D11", "D12"})  # never opens review items for itself
# Two-letter state jurisdictions (50 states + DC). The per-year tax tables say which of them the
# product knows a filing deadline for; every other state's deadline is reported as not checked.
_US_STATE_CODES = frozenset(
    "AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND "
    "OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY".split()
)


# ---------------------------------------------------------------------------
# Generic helpers
# ---------------------------------------------------------------------------


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False, default=str)


def _sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _fingerprint(value: Any) -> str:
    return "sha256:" + _sha256_hex(_canonical_json(value))


def _norm_sha(value: Any) -> str | None:
    """Lower-case hex digest without the optional ``sha256:`` prefix (None for empty)."""
    if value is None:
        return None
    text = str(value).strip().lower()
    if text.startswith("sha256:"):
        text = text[len("sha256:") :]
    return text or None


def _sha_equal(left: Any, right: Any) -> bool:
    return _norm_sha(left) == _norm_sha(right)


def _row_dict(row: Any) -> dict[str, Any]:
    if row is None:
        return {}
    if isinstance(row, Mapping):
        return dict(row)
    return {key: row[key] for key in row.keys()}


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso_utc(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid4().hex}"


def _resolve_year(year: Any) -> int:
    if year is None:
        return int(default_prep_year())
    if isinstance(year, bool):
        raise ValidationError("year must be an integer", error_code="invalid_year")
    try:
        return int(year)
    except (TypeError, ValueError):
        raise ValidationError(f"year must be an integer; got {year!r}", error_code="invalid_year") from None


def _args_year(args: Any) -> int:
    return _resolve_year(getattr(args, "year", None))


def _text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _is_commit(args: Any) -> bool:
    return bool(getattr(args, "commit", False))


def _require_reason(args: Any, command: str) -> str:
    return require_reason(
        _text(getattr(args, "reason", None)),
        error_code="missing_reason",
        next_steps=[f"finance_cli tax {command} --commit --reason <reason>"],
        context={"command": command},
    )


def _tokens(args: Any, default: Sequence[str]) -> tuple[str, ...]:
    """CLI tokens after ``tax`` for the invoked leaf (``command_name`` default, else ``default``)."""
    name = getattr(args, "command_name", None)
    if isinstance(name, str) and name.startswith("tax."):
        return tuple(name.split(".")[1:])
    return tuple(default)


class _Placeholder(str):
    """A user-supplied flag value shown verbatim (``<verdict.json>``) in a printed next command."""


def _next_command(tokens: Sequence[str], flags: Sequence[tuple[str, Any]]) -> str:
    parts = ["finance_cli", "tax", *tokens]
    for flag, value in flags:
        if value is None or value is False:
            continue
        parts.append(flag)
        if value is not True:
            parts.append(value if isinstance(value, _Placeholder) else shlex.quote(str(value)))
    parts.append("--commit")
    return " ".join(parts)


def _read_json_file(path: Any, *, what: str, error_code: str) -> Any:
    text = _text(path)
    if text is None:
        raise ValidationError(f"{what} path is required", error_code=error_code)
    target = Path(text).expanduser()
    try:
        raw = target.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValidationError(
            f"cannot read {what} file {text!r}: {exc.strerror or exc}", error_code=error_code, context={"path": text}
        ) from None
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise ValidationError(
            f"{what} file {text!r} is not valid JSON: {exc}", error_code=error_code, context={"path": text}
        ) from None


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _dollars(cents: Any) -> str:
    try:
        value = int(cents)
    except (TypeError, ValueError):
        return "n/a"
    sign = "-" if value < 0 else ""
    return f"{sign}${abs(value) / 100:,.2f}"


# ---------------------------------------------------------------------------
# Policy data (checklist, schemas) and thresholds
# ---------------------------------------------------------------------------


@lru_cache(maxsize=None)
def _load_yaml_cached(relpath: str) -> Any:
    path = _DATA_DIR / relpath
    try:
        with path.open("r", encoding="utf-8") as handle:
            return yaml.safe_load(handle)
    except OSError as exc:
        raise ValidationError(
            f"tax review data file {relpath} is missing ({exc.strerror or exc}); reinstall finance_cli",
            error_code="review_data_missing",
            context={"path": str(path)},
        ) from None


@lru_cache(maxsize=None)
def _load_json_cached(relpath: str) -> Any:
    path = _DATA_DIR / relpath
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ValidationError(
            f"tax review data file {relpath} is missing ({exc.strerror or exc}); reinstall finance_cli",
            error_code="review_data_missing",
            context={"path": str(path)},
        ) from None


def load_review_checklist() -> dict[str, Any]:
    """The D1-D12 / A1-A10 checklist (deep copy; safe to mutate)."""
    data = copy.deepcopy(_load_yaml_cached("review_checklist.yaml"))
    if not isinstance(data, dict) or data.get("version") != 1:
        raise ValidationError("review_checklist.yaml must declare version: 1", error_code="review_data_invalid")
    for key in ("deterministic_checks", "agent_checks", "thresholds"):
        if key not in data:
            raise ValidationError(f"review_checklist.yaml is missing {key!r}", error_code="review_data_invalid")
    return data


def load_state_checklist(jurisdiction: str) -> dict[str, Any] | None:
    """State checklist for ``US-NY`` / ``NY`` style jurisdictions; None when unsupported."""
    code = str(jurisdiction or "").strip().upper().split("-")[-1]
    if not re.fullmatch(r"[A-Z]{2}", code):
        return None
    try:
        data = _load_yaml_cached(f"state_checklists/{code}.yaml")
    except ValidationError:
        return None
    return copy.deepcopy(data) if isinstance(data, dict) else None


def load_verdict_schema() -> dict[str, Any]:
    return copy.deepcopy(_load_json_cached("verdict.schema.json"))


def load_entry_payload_schema() -> dict[str, Any]:
    return copy.deepcopy(_load_json_cached("entry_payload.v1.json"))


def load_ftu_screens() -> dict[str, Any]:
    return copy.deepcopy(_load_yaml_cached("ftu_screens.yaml"))


def required_agent_check_ids(checklist: Mapping[str, Any] | None = None) -> list[str]:
    data = checklist if checklist is not None else load_review_checklist()
    return [str(check["id"]) for check in data["agent_checks"] if check.get("required")]


def thresholds(conn: sqlite3.Connection | None = None) -> dict[str, Any]:
    """Checklist thresholds with ``tax_policy_overrides`` (policy ``review_checklist``) applied."""
    merged = dict(load_review_checklist()["thresholds"])
    if conn is None:
        return merged
    try:
        rows = conn.execute(
            """
            SELECT field, value_json FROM tax_policy_overrides
             WHERE policy = 'review_checklist' AND key = 'thresholds'
             ORDER BY created_at ASC, rowid ASC
            """
        ).fetchall()
    except sqlite3.Error:
        return merged
    for row in rows:
        try:
            merged[str(row["field"])] = json.loads(row["value_json"])
        except (TypeError, ValueError):
            continue
    return merged


def _require_distinct_model(conn: sqlite3.Connection) -> bool:
    """``settings`` key ``review.require_distinct_model`` (default True)."""
    try:
        row = conn.execute("SELECT value FROM settings WHERE key = ?", ("review.require_distinct_model",)).fetchone()
    except sqlite3.Error:
        return True
    if row is None or row[0] is None:
        return True
    return str(row[0]).strip().lower() not in {"0", "false", "no", "off"}


def _yoy_keys() -> frozenset[str]:
    """Entry/summary keys whose readback values feed the D6 year-over-year comparison."""
    return frozenset(key for line in load_review_checklist().get("yoy_lines") or [] for key in line["current_keys"])


# ---------------------------------------------------------------------------
# Row write helpers (ledger-batch aware)
# ---------------------------------------------------------------------------


def _insert_row(conn: sqlite3.Connection, table: str, values: Mapping[str, Any], applied: list[dict[str, Any]] | None) -> dict[str, Any]:
    columns = list(values)
    conn.execute(
        f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
        [values[column] for column in columns],
    )
    stored = _row_dict(conn.execute(f"SELECT * FROM {table} WHERE id = ?", (values["id"],)).fetchone())
    if applied is not None:
        applied.append({"table": table, "pk": values["id"], "old": None, "new": stored})
    return stored


def _update_row(
    conn: sqlite3.Connection,
    table: str,
    pk: str,
    changes: Mapping[str, Any],
    applied: list[dict[str, Any]] | None,
) -> None:
    columns = list(changes)
    old_row = _row_dict(conn.execute(f"SELECT * FROM {table} WHERE id = ?", (pk,)).fetchone())
    old = {column: old_row.get(column) for column in columns}
    conn.execute(
        f"UPDATE {table} SET {', '.join(f'{column} = ?' for column in columns)} WHERE id = ?",
        [changes[column] for column in columns] + [pk],
    )
    if applied is not None:
        applied.append({"table": table, "pk": pk, "old": old, "new": {column: changes[column] for column in columns}})


def _commit_with_batch(
    conn: sqlite3.Connection,
    plan: LedgerPlan,
    apply: Any,
    *,
    actor: str = "agent",
) -> tuple[str, str, Any]:
    """Run ``apply(applied_rows)`` in one transaction and record the ledger batch."""
    backup_path = resolve_backup(conn)
    applied: list[dict[str, Any]] = []
    try:
        if not conn.in_transaction:
            conn.execute("BEGIN")
        result = apply(applied)
        batch_id = record_batch(conn, plan, applied, backup_path=backup_path, actor=actor)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return batch_id, backup_path, result


def _empty_preview(tokens: Sequence[str], flags: Sequence[tuple[str, Any]], *, op: str, report: str, extra: Mapping[str, Any] | None = None) -> dict[str, Any]:
    plan = LedgerPlan(op=op, selector={}, rows=[])
    next_command = _next_command(tokens, flags)
    data = canonical_mutation_envelope(
        dry_run=True,
        would_change=0,
        plan_hash=plan.hash,
        batch_id=None,
        backup_path=None,
        next_command=next_command,
        extra={"side_effects": [], "commit_command": f"{next_command} --reason <reason>", **dict(extra or {})},
    )
    return {
        "data": data,
        "summary": {"dry_run": True, "would_change": 0},
        "cli_report": f"{report} Next: {next_command} --reason <reason>",
    }


def _mutation(
    args: Any,
    conn: sqlite3.Connection,
    *,
    op: str,
    tokens: Sequence[str],
    flags: Sequence[tuple[str, Any]],
    selector: Mapping[str, Any],
    plan_rows: list[dict[str, Any]],
    preview_extra: Mapping[str, Any],
    preview_report: str,
    apply: Any,
    commit_report: Any,
    actor: str = "agent",
    side_effects: Sequence[str] = (),
) -> dict[str, Any]:
    """Preview-by-default mutation: canonical envelope, ledger batch on ``--commit``."""
    plan = LedgerPlan(op=op, selector=dict(selector), rows=plan_rows)
    next_command = _next_command(tokens, flags)
    if not _is_commit(args):
        data = canonical_mutation_envelope(
            dry_run=True,
            would_change=len(plan_rows),
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=next_command,
            extra={"side_effects": [], "commit_command": f"{next_command} --reason <reason>", **dict(preview_extra)},
        )
        return {
            "data": data,
            "summary": {"dry_run": True, "would_change": len(plan_rows)},
            "cli_report": f"{preview_report} Next: {next_command} --reason <reason>",
        }
    plan.reason = _require_reason(args, " ".join(tokens))
    batch_id, backup_path, result = _commit_with_batch(conn, plan, apply, actor=actor)
    result = dict(result or {})
    data = canonical_mutation_envelope(
        dry_run=False,
        would_change=len(plan_rows),
        plan_hash=plan.hash,
        batch_id=batch_id,
        backup_path=backup_path,
        next_command=None,
        extra={"side_effects": list(side_effects), "reason": plan.reason, **result},
    )
    return {
        "data": data,
        "summary": {"dry_run": False, "changed": len(plan_rows), "batch_id": batch_id},
        "cli_report": commit_report(result, batch_id) if callable(commit_report) else str(commit_report),
    }


# ---------------------------------------------------------------------------
# Review / snapshot / record access
# ---------------------------------------------------------------------------


def _latest_review(conn: sqlite3.Connection, year: int) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT * FROM tax_reviews WHERE year = ? ORDER BY created_at DESC, rowid DESC LIMIT 1", (year,)
    ).fetchone()
    return _row_dict(row) if row is not None else None


def _get_review(conn: sqlite3.Connection, review_id: str) -> dict[str, Any]:
    row = conn.execute("SELECT * FROM tax_reviews WHERE id = ?", (review_id,)).fetchone()
    if row is None:
        raise NotFoundError(
            f"No tax review with id {review_id!r}",
            error_code="review_not_found",
            next_steps=["finance_cli tax review plan --year <year>"],
            context={"review_id": review_id},
        )
    return _row_dict(row)


def _snapshot(conn: sqlite3.Connection, year: int, snapshot_id: str | None = None, *, with_payload: bool = True) -> dict[str, Any] | None:
    """Latest frozen snapshot for ``year`` (or the named one); None when none exists."""
    columns = "id, version, sha256" + (", payload_json" if with_payload else "")
    if snapshot_id:
        row = conn.execute(
            f"SELECT {columns} FROM tax_filing_snapshots WHERE id = ? AND tax_year = ?", (snapshot_id, year)
        ).fetchone()
        if row is None:
            raise NotFoundError(
                f"No filing snapshot {snapshot_id!r} for tax year {year}",
                error_code="snapshot_not_found",
                next_steps=[f"finance_cli tax filing-export --year {year} --freeze"],
                context={"snapshot_id": snapshot_id, "year": year},
            )
    else:
        row = conn.execute(
            f"SELECT {columns} FROM tax_filing_snapshots WHERE tax_year = ? AND frozen = 1 ORDER BY version DESC LIMIT 1",
            (year,),
        ).fetchone()
    if row is None:
        return None
    out = {"id": row["id"], "version": row["version"], "sha256": row["sha256"]}
    if with_payload:
        out["payload"] = json.loads(row["payload_json"])
    return out


def _latest_record(conn: sqlite3.Connection, op: str, year: int) -> dict[str, Any] | None:
    """Latest committed ``ledger_batches`` record of ``op`` whose selector names ``year``."""
    try:
        rows = conn.execute(
            """
            SELECT id, selector_json, created_at FROM ledger_batches
             WHERE op = ? AND status = 'committed'
             ORDER BY created_at DESC, rowid DESC LIMIT 200
            """,
            (op,),
        ).fetchall()
    except sqlite3.Error:
        return None
    for row in rows:
        try:
            selector = json.loads(row["selector_json"] or "{}")
        except ValueError:
            continue
        if isinstance(selector, dict) and selector.get("year") == year:
            return {**selector, "batch_id": row["id"], "recorded_at": row["created_at"]}
    return None


def _public_item(row: Any) -> dict[str, Any]:
    data = _row_dict(row)
    raw = data.pop("evidence_json", None)
    try:
        data["evidence"] = json.loads(raw) if raw else []
    except ValueError:
        data["evidence"] = []
    return data


def _year_items(conn: sqlite3.Connection, year: int, *, status: str | None = None) -> list[dict[str, Any]]:
    """Items of ``year`` with their *effective* status for the current version of the return.

    - One item per (check, reason) per year: when a newer item for the same kind, check and reason
      (:func:`_reason_key`) exists, an older open, waived or deferred one reads ``status:
      "superseded"`` with ``superseded_by`` (ledgers from before the rule can hold such duplicates).
    - A waiver or deferral that no longer holds (another snapshot/readback, or a later escalation) has lapsed (:func:`_decision_lapse`):
      the item reads ``status: "open"`` with ``recorded_status`` and ``lapsed`` set, so every gate
      rule treats it as open until a fresh decision is recorded.
    - Except after the handoff for the current version was issued (:func:`filed_handoff`): a
      decision made for an earlier version that the handoff rested on keeps its recorded status and
      reads ``rested_on_by_handoff`` (information for the gate, packet, work order and D10, not a new
      blocker); a new handoff needs it decided again.

    ``status`` filters on the effective status.
    """
    rows = conn.execute("SELECT * FROM tax_review_items WHERE year = ? ORDER BY created_at ASC, rowid ASC", (year,)).fetchall()
    facts = _current_facts(conn, year)
    handed_off = rows != [] and filed_handoff(conn, year) is not None
    items = [_public_item(row) for row in rows]
    newest: dict[tuple[str, str, str], str] = {}
    for item in items:
        newest[_item_group(item)] = item["id"]
    for index, item in enumerate(items):
        live_id = newest[_item_group(item)]
        if live_id != item["id"] and item["status"] in _LIVE_STATUSES:
            item["recorded_status"] = item["status"]
            item["status"] = "superseded"
            item["superseded_by"] = live_id
        else:
            items[index] = _with_currency(conn, item, facts, handed_off=handed_off)
    return [item for item in items if status is None or item["status"] == status]


def _item_group(item: Mapping[str, Any]) -> tuple[str, str, str]:
    """The (kind, check, reason) an item stands for; one live item per group per year."""
    check_id = item.get("check_id")
    return (str(item["kind"]), str(check_id or ""), _reason_key(check_id, str(item["summary"]).strip()))


_LAPSING_STATUSES = frozenset({"waived", "deferred_post_filing"})
# The statuses of an item that is still the one item for its (check, reason): open, or decided (answered,
# waived or deferred). A re-raise of the same check and reason is that item, never a second one.
_LIVE_STATUSES = frozenset({"open", "answered", *_LAPSING_STATUSES})
LAPSED_LABEL = "waived for an earlier version - needs a fresh decision"
_DEFERRAL_LAPSED_LABEL = "deferred for an earlier version - needs a fresh decision"


def last_handoff(conn: sqlite3.Connection, year: int) -> dict[str, Any] | None:
    """The single owner of "which return of this year was handed off": the newest HANDED_OFF review with a
    ``handoff_issued`` gate event, whether or not a newer snapshot has been frozen since.

    A handed-off return is a fact. ``current`` says it covers the latest frozen snapshot (the year stands
    on the filed return); otherwise ``superseded_by`` names the snapshot frozen since for a new filing.
    """
    row = conn.execute(
        "SELECT * FROM tax_reviews WHERE year = ? AND state = 'HANDED_OFF' ORDER BY created_at DESC, rowid DESC LIMIT 1", (year,)
    ).fetchone()
    if row is None:
        return None
    review = _row_dict(row)
    events = [
        _row_dict(event)
        for event in conn.execute(
            "SELECT rowid AS seq, event, jurisdiction, at_utc, local_time, created_at FROM tax_gate_events WHERE year = ? ORDER BY rowid ASC",
            (year,),
        ).fetchall()
    ]
    issued = [event for event in events if event["event"] == "handoff_issued"]
    if not issued:
        return None
    latest_snapshot = _snapshot(conn, year, with_payload=False)
    current = latest_snapshot is not None and _sha_equal(review.get("snapshot_sha256"), latest_snapshot["sha256"])
    latest = _latest_review(conn, year)
    return {
        "review_id": review["id"],
        "snapshot_id": review.get("snapshot_id"),
        "snapshot_sha256": review.get("snapshot_sha256"),
        "entry_readback_sha256": review.get("entry_readback_sha256"),
        "payments_fingerprint": _review_payments_fingerprint(review),
        "issued_at": issued[-1]["at_utc"],
        "issued_local": issued[-1]["local_time"],
        # When the handoff row was written (the database clock every later row's created_at shares).
        "recorded_at": issued[-1]["created_at"],
        "events_since": [
            {key: event[key] for key in ("event", "jurisdiction", "at_utc", "local_time")}
            for event in events
            if event["event"] in GATE_EVENT_TYPES and event["seq"] > issued[-1]["seq"]
        ],
        "later_review": (
            {"review_id": latest["id"], "state": latest["state"], "created_at": latest["created_at"]}
            if latest is not None and latest["id"] != review["id"]
            else None
        ),
        "current": current,
        "superseded_by": (
            {"snapshot_id": latest_snapshot["id"], "version": latest_snapshot.get("version")}
            if latest_snapshot is not None and not current
            else None
        ),
    }


def filed_handoff(conn: sqlite3.Connection, year: int) -> dict[str, Any] | None:
    """"This year's return was handed off on the snapshot it still stands on" (:func:`last_handoff`, current).

    Bookkeeping recorded after it (payments, return facts, imports, recategorization, a new readback)
    never makes it stale; :func:`changes_since_filing` reports it as a difference from the filed return.
    Only freezing a new snapshot (a new filing or an amendment started on purpose) ends it. A review
    requested after the handoff (``later_review``) is a new review of the filed return.
    """
    handoff = last_handoff(conn, year)
    return handoff if handoff is not None and handoff["current"] else None


NO_AMENDMENT_PATH = (
    "the product has no amendment workflow: amend with your tax software, or freeze a new snapshot "
    "(tax filing-export --freeze) to start a new filing that needs its own review"
)


def _payment_label(row: Mapping[str, Any]) -> str:
    period = f" {row['period_label']}" if row.get("period_label") else ""
    return f"{row['jurisdiction']} {row['kind']}{period} {_dollars(int(row['amount_cents']))} paid {row['paid_on']}"


def _first_five(values: Sequence[str]) -> str:
    shown = ", ".join(values[:5]) if all(", " not in value for value in values[:5]) else "; ".join(values[:5])
    return shown + (f", and {len(values) - 5} more" if len(values) > 5 else "")


def _facts_changed_since(conn: sqlite3.Connection, year: int, frozen_at: Any) -> list[str]:
    """Return-fact keys written after ``frozen_at`` (the keys the filing export hashes)."""
    from .tax_intake.questions import CLOSEOUT_ONLY_KEYS  # noqa: PLC0415 - the export's own exclusion

    if not frozen_at:
        return []
    # Fact rows carry whole-second times: a write in the second of the freeze counts as after it.
    frozen = _parse_moment(frozen_at, timezone.utc).replace(microsecond=0)
    keys = {
        str(row["fact_key"])
        for row in conn.execute("SELECT fact_key, created_at, updated_at FROM tax_profile WHERE tax_year = ?", (year,)).fetchall()
        if not str(row["fact_key"]).startswith("prep.")
        and row["fact_key"] not in CLOSEOUT_ONLY_KEYS
        and max(_parse_moment(row["created_at"], timezone.utc), _parse_moment(row["updated_at"], timezone.utc)) >= frozen
    }
    return sorted(keys)


def snapshot_changes(
    conn: sqlite3.Connection, year: int, comparison: Mapping[str, Any], *, filed: bool
) -> list[dict[str, Any]]:
    """What changed in the books since a snapshot was frozen, from :func:`tax_bridge.compare_filing_snapshot`.

    The single wording for "the books changed after the freeze" (before a handoff) and "recorded after
    filing" (after it): ledger rows in the year (new imports, edits, recategorization), return facts by
    name, the return entries that now differ, else the filing export as a whole. ``filed`` adds what
    each means for the filed return.
    """
    changes: list[dict[str, Any]] = []
    against = "the filed return" if filed else "the frozen snapshot"
    if comparison["changed_row_ids"]:
        ids = list(comparison["changed_row_ids"])
        changes.append({
            "kind": "ledger_rows",
            "row_ids": ids,
            "summary": f"{len(ids)} ledger row(s) in {year} changed (new imports, edits or recategorization: {_first_five(ids)})"
            + (" - the filed return does not reflect them; amend if they change the return" if filed else ""),
        })
    if comparison["profile_changed"]:
        keys = _facts_changed_since(conn, year, comparison.get("frozen_at"))
        changes.append({
            "kind": "return_facts",
            "fact_keys": keys,
            "summary": "return facts (intake answers) changed" + (f": {_first_five(keys)}" if keys else "")
            + (" - the filed return used the earlier answers; amend if they change the return" if filed else ""),
        })
    entries = comparison["entry_changes"]
    if entries:
        changes.append({
            "kind": "return_entries",
            "entries": entries,
            "summary": f"{len(entries)} return entr{'y' if len(entries) == 1 else 'ies'} now differ from {against}: "
            + _first_five([
                f"{entry['entry_key']} {_entry_amount(entry['filed'])} {'filed' if filed else 'frozen'}, {_entry_amount(entry['now'])} now"
                for entry in entries
            ]),
        })
    if comparison["payload_changed"] and not changes:
        changes.append({"kind": "filing_export", "summary": f"the filing export now differs from {against}"})
    return changes


def changes_since_filing(
    conn: sqlite3.Connection,
    year: int,
    *,
    handoff: Mapping[str, Any] | None = None,
    comparison: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    """What was recorded after the handoff of the filed return, as differences from it (None: not filed).

    Covers everything the filed snapshot rests on: tax payments (the review's payments fingerprint),
    the entry readback, and every input of the filing export that ``tax filing-export --verify``
    hashes - ledger rows in the year (new imports, edits, recategorization, transfer links), return
    facts (intake answers), and the resulting return entries. ``comparison`` is the raw
    :func:`tax_bridge.compare_filing_snapshot` result when the caller already has it.
    """
    from . import tax_bridge  # noqa: PLC0415 - tax_bridge's verify reads this module back

    handoff = handoff if handoff is not None else filed_handoff(conn, year)
    if handoff is None:
        return None
    if comparison is None:
        comparison = tax_bridge.compare_filing_snapshot(conn, str(handoff["snapshot_id"]))
    changes: list[dict[str, Any]] = []
    handed_off_with = (_latest_record(conn, "tax.handoff", year) or {}).get("payment_ids")
    issued = _parse_moment(handoff["recorded_at"], timezone.utc)
    later_payments = [
        payment
        for payment in tax_payments.list_live_payments(conn, year)
        # Handoffs recorded before the payment ids were kept: payments written after the handoff row.
        if (str(payment["id"]) not in handed_off_with if isinstance(handed_off_with, list) else _parse_moment(payment["created_at"], timezone.utc) > issued)
    ]
    if later_payments:
        changes.append({
            "kind": "payments",
            "payment_ids": [row["id"] for row in later_payments],
            "summary": f"{len(later_payments)} payment(s) ({'; '.join(_payment_label(row) for row in later_payments)}) - "
            "the filed return did not include them; amend or carry to next year",
        })
    elif handoff.get("payments_fingerprint") and not _sha_equal(handoff["payments_fingerprint"], payments_fingerprint(conn, year)):
        changes.append({"kind": "payments", "payment_ids": [], "summary": "payment records changed - the filed return used the earlier ones; amend if this changes the return"})
    record = _latest_record(conn, ENTRY_VERIFY_OP, year)
    if handoff.get("entry_readback_sha256") and not _sha_equal(handoff["entry_readback_sha256"], (record or {}).get("readback_sha256")):
        changes.append({"kind": "entry_readback", "summary": "a new tax-software readback was verified - the filed return is the one read back before the handoff"})
    books = snapshot_changes(conn, year, comparison, filed=True)
    changes.extend(change for change in books if change["kind"] != "filing_export" or not changes)
    lines = [f"recorded after filing: {change['summary']}." for change in changes]
    if lines:
        lines.append(f"Nothing here reopens the filed return; {NO_AMENDMENT_PATH}.")
    return {
        "snapshot_id": handoff["snapshot_id"],
        "issued_at": handoff["issued_at"],
        "issued_local": handoff["issued_local"],
        "changed": bool(changes),
        "changes": changes,
        "lines": lines,
    }


def _entry_amount(cents: Any) -> str:
    return "absent" if cents is None else _dollars(int(cents))


def _decision_facts(
    conn: sqlite3.Connection, item: Mapping[str, Any], current_facts: tuple[str | None, str | None]
) -> tuple[str | None, str | None] | None:
    """``(snapshot sha, readback sha)`` the item's latest disposition was decided on (None: not known)."""
    row = conn.execute(
        "SELECT id FROM tax_review_dispositions WHERE item_id = ? ORDER BY created_at DESC, rowid DESC LIMIT 1", (item["id"],)
    ).fetchone()
    if row is None:
        return _item_facts(conn, item)
    return _disposition_facts(conn, row["id"], item, current_facts)


def _disposition_decided_on(conn: sqlite3.Connection, disposition_id: str) -> tuple[bool, Mapping[str, Any] | None, str]:
    """``(in_flight, decided_on, created_at)`` for one disposition.

    ``tax review disposition`` records ``decided_on`` (snapshot, readback, severity) in its ledger
    batch selector.  A disposition whose batch is not written yet is the one being recorded in this
    transaction (``in_flight``).
    """
    row = conn.execute(
        """
        SELECT d.id, d.created_at, b.selector_json FROM tax_review_dispositions d
          LEFT JOIN ledger_batch_rows r ON r.table_name = 'tax_review_dispositions' AND r.row_pk = d.id
          LEFT JOIN ledger_batches b ON b.id = r.batch_id
         WHERE d.id = ?
        """,
        (disposition_id,),
    ).fetchone()
    if row["selector_json"] is None:
        return True, None, str(row["created_at"])
    try:
        decided = json.loads(row["selector_json"] or "{}").get("decided_on")
    except ValueError:
        decided = None
    return False, decided if isinstance(decided, Mapping) else None, str(row["created_at"])


def _disposition_facts(
    conn: sqlite3.Connection, disposition_id: str, item: Mapping[str, Any], current_facts: tuple[str | None, str | None]
) -> tuple[str | None, str | None] | None:
    """``(snapshot sha, readback sha)`` one disposition was decided on (None: not known).

    An in-flight disposition is decided on the current version.  Dispositions from before
    ``decided_on`` existed use the versions of the latest review submitted by the time of the
    decision (else of the review that opened the item).
    """
    in_flight, decided, created_at = _disposition_decided_on(conn, disposition_id)
    if in_flight:
        return current_facts
    if decided is not None:
        return (_norm_sha(decided.get("snapshot_sha256")), _norm_sha(decided.get("readback_sha256")))
    in_force = conn.execute(
        """
        SELECT snapshot_sha256, entry_readback_sha256 FROM tax_reviews
         WHERE year = ? AND submitted_at IS NOT NULL AND substr(replace(submitted_at, ' ', 'T'), 1, 19) <= ?
         ORDER BY submitted_at DESC, rowid DESC LIMIT 1
        """,
        (item["year"], created_at.replace(" ", "T")[:19]),
    ).fetchone()
    if in_force is not None:
        return (_norm_sha(in_force["snapshot_sha256"]), _norm_sha(in_force["entry_readback_sha256"]))
    return _item_facts(conn, item)


_SEVERITY_RANK = {"info": 0, "minor": 1, "major": 2, "blocker": 3}


def _severity_changes(item: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The item's append-only severity history (entries ``kind: severity_change`` in its evidence)."""
    return [dict(entry) for entry in item.get("evidence") or [] if isinstance(entry, Mapping) and entry.get("kind") == "severity_change"]


def _decided_severity(conn: sqlite3.Connection, item: Mapping[str, Any]) -> str:
    """The severity the item had when its latest disposition was decided.

    Recorded in the disposition's ``decided_on``; an in-flight disposition is decided at the current
    severity; a disposition from before severities were recorded was decided at the item's original
    severity (any severity change is recorded after it).
    """
    row = conn.execute(
        "SELECT id FROM tax_review_dispositions WHERE item_id = ? ORDER BY created_at DESC, rowid DESC LIMIT 1", (item["id"],)
    ).fetchone()
    if row is not None:
        in_flight, decided, _created = _disposition_decided_on(conn, row["id"])
        if in_flight:
            return str(item["severity"])
        if decided is not None and decided.get("severity") in _SEVERITY_RANK:
            return str(decided["severity"])
    changes = _severity_changes(item)
    return str(changes[0]["from"]) if changes else str(item["severity"])


def _snapshot_label(conn: sqlite3.Connection, year: int, snapshot_sha: str | None) -> str:
    """A snapshot's id (and version) for display, from its hash."""
    if snapshot_sha is None:
        return "an unknown snapshot"
    for row in conn.execute("SELECT id, version, sha256 FROM tax_filing_snapshots WHERE tax_year = ?", (year,)).fetchall():
        if _sha_equal(row["sha256"], snapshot_sha):
            return f"snapshot {row['id']} (version {row['version']})"
    return f"snapshot sha256 {snapshot_sha[:12]}…"


def _decision_lapse(conn: sqlite3.Connection, item: Mapping[str, Any], current_facts: tuple[str | None, str | None]) -> str | None:
    """The single owner of "is this disposition current": None when it holds, else why it lapsed.

    A waiver or deferral holds only while the frozen snapshot and verified readback it was decided
    on are still the current ones (when that version is not known it is treated as lapsed), and
    only while the item is no more severe than when it was decided: an escalation by a later
    verdict needs a fresh decision; a downgrade leaves the decision standing.
    """
    if item["status"] not in _LAPSING_STATUSES:
        return None
    decided_severity = _decided_severity(conn, item)
    if _SEVERITY_RANK.get(str(item["severity"]), 0) > _SEVERITY_RANK.get(decided_severity, 0):
        return f"decided when this was {decided_severity}; it is now {item['severity']} - needs a fresh decision"
    if _decision_facts(conn, item, current_facts) != current_facts:
        return LAPSED_LABEL if item["status"] == "waived" else _DEFERRAL_LAPSED_LABEL
    return None


def _with_currency(
    conn: sqlite3.Connection, item: dict[str, Any], current_facts: tuple[str | None, str | None], *, handed_off: bool = False
) -> dict[str, Any]:
    lapse = _decision_lapse(conn, item, current_facts)
    if lapse is not None:
        decided = _decision_facts(conn, item, current_facts)
        item["decided_for_snapshot"] = _snapshot_label(conn, int(item["year"]), decided[0] if decided else None)
        if handed_off and lapse in {LAPSED_LABEL, _DEFERRAL_LAPSED_LABEL}:
            item["rested_on_by_handoff"] = lapse
            return item
        item["recorded_status"] = item["status"]
        item["status"] = "open"
        item["lapsed"] = lapse
    return item


def _has_open_major(conn: sqlite3.Connection, year: int) -> bool:
    return any(item["severity"] in {"blocker", "major"} for item in _year_items(conn, year, status="open"))


def _is_blocker_item(item: Mapping[str, Any]) -> bool:
    return item.get("severity") == "blocker" or item.get("kind") in _ACK_BLOCKER_KINDS


def _item_statuses(conn: sqlite3.Connection, year: int) -> dict[tuple[str, str], str]:
    """``(check_id, summary) -> effective status`` (later items win) for waiver/explanation lookups."""
    out: dict[tuple[str, str], str] = {}
    for item in _year_items(conn, year):
        if item.get("check_id"):
            out[(str(item["check_id"]), str(item["summary"]))] = str(item["status"])
    return out


def _reconcile_state(conn: sqlite3.Connection, year: int, applied: list[dict[str, Any]] | None) -> None:
    """Move the latest review between REVIEWED / OPEN_ITEMS / DISPOSITIONED as items change."""
    review = _latest_review(conn, year)
    if review is None or review["state"] not in {"REVIEWED", "OPEN_ITEMS", "DISPOSITIONED"}:
        return
    if _has_open_major(conn, year):
        target = "OPEN_ITEMS"
    elif review["state"] == "OPEN_ITEMS":
        target = "DISPOSITIONED"
    else:
        target = review["state"]
    if target != review["state"]:
        _update_row(conn, "tax_reviews", review["id"], {"state": target}, applied)


# ---------------------------------------------------------------------------
# open_items: the single ingestion API
# ---------------------------------------------------------------------------


def _item_evidence(raw: Any, extras: Mapping[str, Any]) -> list[Any]:
    evidence: list[Any]
    if raw is None:
        evidence = []
    elif isinstance(raw, (list, tuple)):
        evidence = list(raw)
    elif isinstance(raw, Mapping):
        evidence = [dict(raw)]
    else:
        evidence = [str(raw)]
    meta = {key: value for key, value in extras.items() if value not in (None, "", [], {})}
    if meta:
        evidence.append({"kind": "meta", **meta})
    return evidence


_NOT_PERFORMED_RE = re.compile(r"^Required check (\S+) was not performed:")


def _reason_key(check_id: str | None, summary: str) -> str:
    """The reason an item exists, for one-item-per-(check, reason) dedupe.

    A required check left unperformed is one reason however the reviewer words it; any other
    item's reason is its exact summary.
    """
    match = _NOT_PERFORMED_RE.match(summary)
    if match and match.group(1) == (check_id or ""):
        return f"not_performed:{check_id}"
    return _sha256_hex(summary)


def _current_facts(conn: sqlite3.Connection, year: int) -> tuple[str | None, str | None]:
    """``(snapshot sha, entry readback sha)`` the return currently stands on."""
    snapshot = _snapshot(conn, year, with_payload=False)
    record = _latest_record(conn, ENTRY_VERIFY_OP, year)
    return (_norm_sha(snapshot["sha256"]) if snapshot else None, _norm_sha((record or {}).get("readback_sha256")))


def _item_facts(conn: sqlite3.Connection, item: Mapping[str, Any]) -> tuple[str | None, str | None] | None:
    """``(snapshot sha, entry readback sha)`` of the review that opened ``item`` (None: not known)."""
    if not item["review_id"]:
        return None
    review = conn.execute("SELECT snapshot_sha256, entry_readback_sha256 FROM tax_reviews WHERE id = ?", (item["review_id"],)).fetchone()
    if review is None:
        return None
    return (_norm_sha(review["snapshot_sha256"]), _norm_sha(review["entry_readback_sha256"]))


def _plan_items(
    conn: sqlite3.Connection,
    year: int,
    source: str,
    items: Iterable[Mapping[str, Any]],
    review_id: str | None,
    *,
    from_verdict: bool = False,
) -> list[dict[str, Any]]:
    """Validate ``items`` and split them into dedupe hits and rows to insert."""
    if source not in SOURCES:
        raise ValidationError(
            f"source must be one of {', '.join(SOURCES)}; got {source!r}",
            error_code="invalid_source",
            context={"source": source},
        )
    if review_id is not None:
        _get_review(conn, str(review_id))
    existing_submitted_ids = sorted(
        str(r["id"])
        for r in conn.execute(
            "SELECT id FROM tax_reviews WHERE year = ? AND verdict IS NOT NULL",
            (year,),
        ).fetchall()
    )
    live_items = {_item_group(item): item for item in _year_items(conn, year) if item["status"] in _LIVE_STATUSES}
    seen: dict[tuple[str, str, str], dict[str, Any]] = {}
    planned: list[dict[str, Any]] = []
    for index, raw in enumerate(items):
        if not isinstance(raw, Mapping):
            raise ValidationError(f"items[{index}] must be an object", error_code="invalid_item")
        kind = str(raw.get("kind") or "finding").strip()
        if kind not in KINDS:
            raise ValidationError(
                f"items[{index}].kind must be one of {', '.join(KINDS)}; got {kind!r}", error_code="invalid_kind"
            )
        severity = str(raw.get("severity") or "blocker").strip()
        if severity not in SEVERITIES:
            raise ValidationError(
                f"items[{index}].severity must be one of {', '.join(SEVERITIES)}; got {severity!r}",
                error_code="invalid_severity",
            )
        summary = _text(raw.get("summary")) or _text(raw.get("title"))
        if summary is None:
            raise ValidationError(f"items[{index}].summary is required", error_code="missing_summary")
        check_id = _text(raw.get("check_id"))
        key = (kind, check_id or "", _reason_key(check_id, summary))
        if key in seen:
            planned.append({"existing": seen[key], "row": None})
            continue
        # One item per (check, reason) per year, whoever raised it: the group's live item (see
        # :func:`_year_items`).  A waived or deferred item is the same item: its decision carries over
        # while current for this version, and reads as open (needing a fresh decision) once it lapsed.
        # The newest raise owns the item's severity: a different severity is recorded against the
        # same item (append-only history; an escalation lapses a decision made at the lower severity).
        existing = live_items.get(key)
        if existing is not None:
            seen[key] = existing
            change = None
            # Escalation from any raise; a downgrade only from a submitted reviewer verdict, so re-adding an
            # item can never weaken what a verdict raised.
            new_rank, old_rank = _SEVERITY_RANK[severity], _SEVERITY_RANK[str(existing["severity"])]
            if new_rank > old_rank or (new_rank < old_rank and from_verdict):
                change = {"item_id": existing["id"], "from": existing["severity"], "to": severity}
            # The newest verdict's wording is the item's title (a not-performed reason restated for the current
            # snapshot); the earlier wording stays in the item's history.
            retitle = (
                {"item_id": existing["id"], "from": existing["summary"], "to": summary}
                if from_verdict and summary != existing["summary"]
                else None
            )
            planned.append({"existing": existing, "row": None, "severity_change": change, "summary_change": retitle})
            continue
        item_review_id = str(review_id) if review_id is not None else _text(raw.get("review_id"))
        preexisting_ids = sorted(
            {*existing_submitted_ids, *([item_review_id] if item_review_id is not None else [])}
        )
        extras = {
            "detail": _text(raw.get("description")) or _text(raw.get("detail")),
            "title": _text(raw.get("title")) if _text(raw.get("title")) != summary else None,
            "finding_id": _text(raw.get("finding_id")),
            "request_id": _text(raw.get("request_id")),
            "recommended_action": _text(raw.get("recommended_action")),
            "affects": raw.get("affects"),
            "amount_cents": raw.get("amount_cents"),
            "preexisting_review_ids": preexisting_ids,
        }
        row = {
            "id": _new_id("tri"),
            "review_id": item_review_id,
            "year": year,
            "source": source,
            "kind": kind,
            "severity": severity,
            "check_id": check_id,
            "summary": summary,
            "evidence_json": _canonical_json(_item_evidence(raw.get("evidence"), extras)),
            "status": "open",
        }
        seen[key] = {**row, "evidence": json.loads(row["evidence_json"])}
        planned.append({"existing": None, "row": row})
    return planned


def _record_severity_change(
    conn: sqlite3.Connection, change: Mapping[str, Any], *, source: str, review_id: str | None, applied: list[dict[str, Any]] | None
) -> None:
    """Set an item's current severity and append who changed it, from what, and when (append-only history)."""
    row = conn.execute("SELECT severity, evidence_json FROM tax_review_items WHERE id = ?", (change["item_id"],)).fetchone()
    evidence = json.loads(row["evidence_json"] or "[]")
    evidence.append(
        {
            "kind": "severity_change",
            "from": row["severity"],
            "to": change["to"],
            "source": source,
            "review_id": review_id,
            "at": _iso_utc(_utc_now()),
        }
    )
    _update_row(conn, "tax_review_items", change["item_id"], {"severity": change["to"], "evidence_json": _canonical_json(evidence)}, applied)


def _record_summary_change(
    conn: sqlite3.Connection, change: Mapping[str, Any], *, review_id: str | None, applied: list[dict[str, Any]] | None
) -> None:
    """Retitle an item with the newest verdict's wording, keeping the earlier title in its history."""
    row = conn.execute("SELECT evidence_json FROM tax_review_items WHERE id = ?", (change["item_id"],)).fetchone()
    evidence = json.loads(row["evidence_json"] or "[]")
    evidence.append({"kind": "summary_change", "from": change["from"], "to": change["to"], "review_id": review_id, "at": _iso_utc(_utc_now())})
    _update_row(conn, "tax_review_items", change["item_id"], {"summary": change["to"], "evidence_json": _canonical_json(evidence)}, applied)


def open_items(
    conn: sqlite3.Connection,
    year: int | None = None,
    *,
    source: str = "reviewer",
    items: Sequence[Mapping[str, Any]] = (),
    review_id: str | None = None,
    _applied_rows: list[dict[str, Any]] | None = None,
    _commit: bool = True,
    _from_verdict: bool = False,
) -> list[dict[str, Any]]:
    """Idempotently open review items (the single store; CLI, MCP and gateway all call this).

    One item per ``(year, kind, check_id or "", reason)`` (see :func:`_reason_key`): an open row with
    the same key, or a waived/deferred one whose snapshot and readback are unchanged, is returned
    with ``"deduped": True`` instead of inserting a duplicate.  The keyword-only underscore
    parameters are for in-package callers that batch the write.
    """
    year = _resolve_year(year)
    planned = _plan_items(conn, year, source, items, review_id, from_verdict=_from_verdict)
    new_rows = [entry["row"] for entry in planned if entry["row"] is not None]
    changes = [entry["severity_change"] for entry in planned if entry.get("severity_change")]
    retitles = [entry["summary_change"] for entry in planned if entry.get("summary_change")]
    if new_rows or changes or retitles:
        try:
            for row in new_rows:
                _insert_row(conn, "tax_review_items", row, _applied_rows)
            for change in changes:
                _record_severity_change(conn, change, source=source, review_id=review_id, applied=_applied_rows)
            for retitle in retitles:
                _record_summary_change(conn, retitle, review_id=review_id, applied=_applied_rows)
            _reconcile_state(conn, year, _applied_rows)
            if _commit:
                conn.commit()
        except Exception:
            if _commit:
                conn.rollback()
            raise
    results: list[dict[str, Any]] = []
    for entry in planned:
        if entry["existing"] is not None:
            change = entry.get("severity_change")
            touched = change or entry.get("summary_change")
            current = _public_item(conn.execute("SELECT * FROM tax_review_items WHERE id = ?", (entry["existing"]["id"],)).fetchone()) if touched else {}
            results.append({
                **entry["existing"],
                **({key: current[key] for key in ("severity", "summary", "evidence")} if touched else {}),
                "deduped": True,
                "severity_change": change,
            })
        else:
            stored = conn.execute("SELECT * FROM tax_review_items WHERE id = ?", (entry["row"]["id"],)).fetchone()
            results.append({**_public_item(stored), "deduped": False})
    return results


# ---------------------------------------------------------------------------
# Readback normalization and verification (W14 / W15)
# ---------------------------------------------------------------------------


def _round_half_up_dollars(cents: int) -> int:
    return int((Decimal(int(cents)) / Decimal(100)).quantize(Decimal(1), rounding=ROUND_HALF_UP))


def _parse_money(text: Any) -> int | None:
    if text is None:
        return None
    raw = str(text).strip()
    if not raw:
        return None
    negative = raw.startswith("(") and raw.endswith(")")
    cleaned = raw.strip("()").replace("$", "").replace(",", "").strip()
    if cleaned.startswith("-"):
        negative = True
        cleaned = cleaned[1:]
    if not re.fullmatch(r"\d+(?:\.\d+)?", cleaned):
        return None
    try:
        cents = int((Decimal(cleaned) * 100).quantize(Decimal(1), rounding=ROUND_HALF_UP))
    except InvalidOperation:
        return None
    return -cents if negative else cents


def _row_cents(row: Mapping[str, Any]) -> int | None:
    value = row.get("readback_value_cents")
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str) and re.fullmatch(r"-?\d+", value.strip()):
        return int(value.strip())
    return _parse_money(row.get("readback_text"))


def _norm_text(value: Any) -> str:
    text = re.sub(r"\s+", " ", str(value if value is not None else "")).strip().casefold()
    return text


def _sanitize_text(value: Any) -> str:
    """Quirk 3: explanation fields reject parentheses, so compare without them."""
    return _norm_text(str(value if value is not None else "").replace("(", "").replace(")", ""))


def normalize_readback(data: Any) -> dict[str, Any]:
    """Normalize an ``entry_readback`` v1 file (array, or object with entries/summaries/...)."""
    if isinstance(data, list):
        entries: Any = data
        container: Mapping[str, Any] = {}
    elif isinstance(data, Mapping):
        container = data
        entries = data.get("entries")
        if entries is None:
            entries = data.get("readback", data.get("rows", []))
    else:
        raise ValidationError(
            "entry readback must be a JSON array of readback rows or an object with an 'entries' array",
            error_code="invalid_readback",
        )
    if not isinstance(entries, list):
        raise ValidationError("entry readback 'entries' must be an array", error_code="invalid_readback")
    rows: list[dict[str, Any]] = []
    for index, row in enumerate(entries):
        if not isinstance(row, Mapping) or not isinstance(row.get("entry_key"), str) or not row["entry_key"].strip():
            raise ValidationError(
                f"entry readback row {index} must be an object with a non-empty string entry_key",
                error_code="invalid_readback",
                context={"index": index},
            )
        rows.append(dict(row))
    out: dict[str, Any] = {"entries": rows}
    for section in ("summaries", "diagnostics", "worksheets"):
        value = container.get(section, [])
        if not isinstance(value, list) or not all(isinstance(item, Mapping) for item in value):
            raise ValidationError(f"entry readback '{section}' must be an array of objects", error_code="invalid_readback")
        out[section] = [dict(item) for item in value]
    printed = container.get("printed_return", container.get("return_pdf"))
    out["printed_return"] = dict(printed) if isinstance(printed, Mapping) else None
    software_totals = container.get("software_totals")
    out["software_totals"] = dict(software_totals) if isinstance(software_totals, Mapping) else {}
    return out


def _latest_rows_by_key(rows: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    latest: dict[str, dict[str, Any]] = {}
    for row in rows:
        latest[str(row["entry_key"])] = dict(row)  # the log is append-only: last row wins
    return latest


def _is_payment_row(row: Mapping[str, Any]) -> bool:
    key = str(row.get("entry_key", "")).lower()
    return (
        key.startswith(("payment.", "payments."))
        or row.get("kind") == "payment"
        or _norm_text(row.get("page_title")).endswith(_PAYMENT_PAGE_TITLES)
    )


def _readback_payments(readback: Mapping[str, Any]) -> list[dict[str, Any]]:
    payments: list[dict[str, Any]] = []
    for key, row in _latest_rows_by_key(readback["entries"]).items():
        if not _is_payment_row(row) or row.get("status") in _NOT_ENTERED_STATUSES:
            continue
        cents = _row_cents(row)
        if cents is None or cents == 0:
            continue
        payments.append(
            {
                "entry_key": key,
                "amount_cents": cents,
                "jurisdiction": _text(row.get("jurisdiction")),
                "page_title": _text(row.get("page_title")),
            }
        )
    return sorted(payments, key=lambda item: item["entry_key"])


def _readback_artifacts(readback: Mapping[str, Any]) -> dict[str, Any]:
    titles = [str(item.get("page_title") or "") for item in readback["summaries"]]
    printed = readback.get("printed_return") or {}
    printed_sha = _norm_sha(printed.get("sha256")) if isinstance(printed, Mapping) else None
    return {
        "diagnostics": len(readback["diagnostics"]),
        "worksheets": len(readback["worksheets"]),
        "summary_titles": titles,
        # What each summary page actually carries, so the packet never claims a screenshot it does not have.
        "summary_pages": [
            {
                "page_title": str(item.get("page_title") or ""),
                "text": bool(item.get("text_sha256") or item.get("text") or item.get("key_values")),
                "screenshot": bool(item.get("screenshot")),
            }
            for item in readback["summaries"]
        ],
        "printed_return_sha256": printed_sha if printed_sha and _HEX64_RE.fullmatch(printed_sha) else None,
    }


def _is_human_only(key: str, entry: Mapping[str, Any] | None, human_only: Sequence[str]) -> bool:
    lowered = key.lower()
    for token in human_only:
        token = str(token).lower()
        if lowered == token or lowered.startswith(token + ".") or lowered.startswith(token + "_"):
            return True
        if entry is not None and str(entry.get("section", "")).lower() == token:
            return True
    return False


def _is_nol_key(key: str) -> bool:
    lowered = key.lower()
    return bool(re.search(r"(^|[._-])nol([._-]|$)", lowered)) or "nol_carryforward" in lowered or "nol_as_deduction" in lowered


def _truthy_text(value: Any) -> bool | None:
    text = _norm_text(value)
    if text in {"yes", "true", "checked", "1", "on", "y"}:
        return True
    if text in {"no", "false", "unchecked", "0", "off", "n", ""}:
        return False
    return None


_AMOUNT_KINDS = frozenset({"amount", "document_box", "carryforward", "payment"})


def _expected_value(entry: Mapping[str, Any]) -> dict[str, Any]:
    """The frozen value of one payload entry, keyed as in mismatch records."""
    kind = entry.get("kind")
    if kind in _AMOUNT_KINDS:
        return {"expected_cents": int(entry.get("amount_cents", 0))}
    if kind == "election":
        return {"expected": entry.get("choice")}
    if kind == "text":
        return {"expected": entry.get("text")}
    return {}


def _compare_entry(entry: Mapping[str, Any], row: Mapping[str, Any]) -> dict[str, Any] | None:
    """Mismatch dict for one expected payload entry vs its (latest) readback row, else None."""
    kind = entry.get("kind")
    key = entry["entry_key"]
    base = {"entry_key": key, "kind": kind, "page_title": row.get("page_title"), "worker_status": row.get("status")}
    if kind in _AMOUNT_KINDS:
        expected = int(entry.get("amount_cents", 0))
        got = _row_cents(row)
        precision = entry.get("precision", "whole_dollar")
        if got is None:
            return {**base, "expected_cents": expected, "readback_cents": None, "reason": "no_readback_value"}
        if precision == "whole_dollar":
            equal = _round_half_up_dollars(expected) == _round_half_up_dollars(got)
        else:
            equal = expected == got
        if equal:
            return None
        return {
            **base,
            "expected_cents": expected,
            "readback_cents": got,
            "delta_cents": got - expected,
            "precision": precision,
            "reason": "value_differs",
        }
    text = row.get("readback_text")
    if kind == "election":
        choice = entry.get("choice")
        if isinstance(choice, bool):
            got_bool = _truthy_text(text)
            if got_bool is None and isinstance(row.get("readback_value"), bool):
                got_bool = row["readback_value"]
            equal = got_bool is choice
        else:
            equal = _norm_text(choice) == _norm_text(text)
        return None if equal else {**base, "expected": choice, "readback": text, "reason": "choice_differs"}
    if kind == "text":
        equal = _sanitize_text(entry.get("text")) == _sanitize_text(text)
        return None if equal else {**base, "expected": entry.get("text"), "readback": text, "reason": "text_differs"}
    return None


def _duplicate_groups(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Expense rows repeated under distinct keys (or distinct ``row_index``) with identical content.

    Quirk 2 (hidden template rows) produces duplicated "other expenses" groups; the same
    (page, description, amount) appearing twice is a duplicate expense group.
    """
    groups: dict[tuple[str, str, int | None], list[tuple[str, Any]]] = {}
    for row in rows:
        title = _norm_text(row.get("page_title"))
        if not title.endswith(_EXPENSE_PAGE_TITLES):
            continue
        description = _norm_text(row.get("readback_text"))
        cents = _row_cents(row)
        if not description or cents is None or row.get("status") in _NOT_ENTERED_STATUSES:
            continue
        groups.setdefault((title, description, cents), []).append((str(row["entry_key"]), row.get("row_index")))
    out: list[dict[str, Any]] = []
    for (title, description, cents), members in sorted(groups.items(), key=lambda item: str(item[0])):
        keys = sorted({key for key, _ in members})
        indexed = {index for _, index in members if index is not None}
        if len(keys) > 1 or len(indexed) > 1:
            out.append(
                {
                    "page_title": title,
                    "description": description,
                    "amount_cents": cents,
                    "entry_keys": keys,
                    "occurrences": len(members),
                }
            )
    return out


def _software_value(key: str, latest: Mapping[str, Mapping[str, Any]], readback: Mapping[str, Any]) -> int | None:
    row = latest.get(key)
    if row is not None and row.get("status") not in _NOT_ENTERED_STATUSES:
        cents = _row_cents(row)
        if cents is not None:
            return cents
    totals = readback.get("software_totals") or {}
    for name in (key, f"{key}_cents"):
        value = totals.get(name)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
    for summary in reversed(readback.get("summaries") or []):
        values = summary.get("key_values")
        if isinstance(values, Mapping):
            for name in (key, f"{key}_cents"):
                value = values.get(name)
                if isinstance(value, int) and not isinstance(value, bool):
                    return value
    return None


# Federal Tax Summary labels (normalized) that carry a year-over-year key when the readback has no
# entry row, software total or summary value under the key itself (the software prints labels).
_FEDERAL_SUMMARY_LABELS: dict[str, str] = {
    "agi": "adjusted gross income",
    "total_income": "total income",
    "total_tax": "total tax",
}


def _readback_software_values(readback: Mapping[str, Any]) -> dict[str, int]:
    """The software's own figures for the year-over-year keys, as one verified readback carried them."""
    latest = _latest_rows_by_key(readback["entries"])
    values = {key: cents for key in sorted(_yoy_keys()) if (cents := _software_value(key, latest, readback)) is not None}
    federal = next(
        (item for item in reversed(readback.get("summaries") or []) if "federal tax summary" in _norm_text(item.get("page_title"))),
        None,
    )
    labelled = federal.get("key_values") if federal else None
    if isinstance(labelled, Mapping):
        by_label = {_norm_text(label): value for label, value in labelled.items()}
        for key, label in _FEDERAL_SUMMARY_LABELS.items():
            if key not in values and (cents := _parse_money(by_label.get(label))) is not None:
                values[key] = cents
    return values


def verify_entry_readback(
    payload: Mapping[str, Any],
    readback: Mapping[str, Any],
    *,
    tolerance_cents: int = DEFAULT_TOTALS_TOLERANCE_CENTS,
) -> dict[str, Any]:
    """Deterministic diff of the worker's ``entry_readback`` v1 log against the frozen payload.

    Per ``entry_key`` comparison after whole-dollar half-up rounding (``precision ==
    "whole_dollar"``).  Reports ``matched | mismatched | missing | extra |
    do_not_enter_violations | duplicate_groups`` and totals vs ``expected_totals``; ``ready`` is
    False on any delta.  ``readback`` is the output of :func:`normalize_readback`.
    """
    entries = [dict(entry) for entry in payload.get("entry_payload") or []]
    human_only = [str(item) for item in payload.get("human_only") or []]
    by_key = {entry["entry_key"]: entry for entry in entries}
    do_not_enter = {str(item) for item in payload.get("do_not_enter") or []}
    do_not_enter.update(key for key, entry in by_key.items() if entry.get("do_not_enter"))
    rows = readback["entries"]
    latest = _latest_rows_by_key(rows)

    expected_entries = []
    for entry in entries:
        key = entry["entry_key"]
        ready = entry.get("entry_ready", entry.get("status") in _CONFIRMED_STATUSES)
        if not ready or key in do_not_enter or _is_human_only(key, entry, human_only):
            continue
        expected_entries.append(entry)

    matched: list[dict[str, Any]] = []
    mismatched: list[dict[str, Any]] = []
    missing: list[dict[str, Any]] = []
    for entry in expected_entries:
        key = entry["entry_key"]
        row = latest.get(key)
        if row is None or row.get("status") in _NOT_ENTERED_STATUSES:
            missing.append({"entry_key": key, "kind": entry.get("kind"), "reason": "not_in_readback", **_expected_value(entry)})
            continue
        if row.get("status") == "human_entered" and entry.get("kind") not in {"payment"}:
            # Human-entered rows are the human's responsibility; they are not compared.
            matched.append({"entry_key": key, "kind": entry.get("kind"), "human_entered": True})
            continue
        problem = _compare_entry(entry, row)
        if problem is None:
            matched.append({"entry_key": key, "kind": entry.get("kind")})
        elif problem.get("reason") == "no_readback_value":
            missing.append({"entry_key": key, "kind": entry.get("kind"), "reason": "no_readback_value", **_expected_value(entry)})
        else:
            mismatched.append(problem)

    # Schedule C Part V travels as the other-expenses line's statement rows. A readback row that carries
    # `statement_rows` is compared; one that does not leaves a named gap (not read back), not a delta.
    statements_not_read_back: list[dict[str, Any]] = []
    statements_compared: list[dict[str, Any]] = []
    for entry in expected_entries:
        key = entry["entry_key"]
        expected_rows = entry.get("statement_rows") if key.startswith("schedule_c.") else None
        if not expected_rows:
            continue
        row = latest.get(key)
        got_rows = row.get("statement_rows") if row is not None and row.get("status") not in _NOT_ENTERED_STATUSES else None
        if not isinstance(got_rows, list):
            statements_not_read_back.append({"entry_key": key, "statement": "Schedule C Part V",
                                             "expected": _statement_text(expected_rows)})
            continue
        problem = _compare_statement_rows(entry, got_rows)
        if problem is not None:
            mismatched.append({**problem, "page_title": row.get("page_title"), "worker_status": row.get("status")})
        else:
            statements_compared.append({"entry_key": key, "statement": "Schedule C Part V",
                                        "expected": _statement_text(expected_rows)})

    violations: list[dict[str, Any]] = []
    violation_keys: set[str] = set()
    for key, row in latest.items():
        status = row.get("status")
        cents = _row_cents(row)
        on_nol_screen = _norm_text(row.get("page_title")).endswith(_NOL_PAGE_TITLE)
        nonzero = (cents is not None and cents != 0) or bool(_text(row.get("readback_text")) and cents is None and on_nol_screen)
        if key in do_not_enter:
            entered = status not in _NOT_ENTERED_STATUSES
            if entered:
                violations.append({"entry_key": key, "reason": "entered_but_do_not_enter", "readback_cents": cents, "page_title": row.get("page_title")})
                violation_keys.add(key)
            elif (_is_nol_key(key) or on_nol_screen) and nonzero:
                violations.append({"entry_key": key, "reason": "nol_value_present", "readback_cents": cents, "page_title": row.get("page_title")})
                violation_keys.add(key)
        elif (on_nol_screen or _is_nol_key(key)) and key not in by_key and nonzero and status not in _NOT_ENTERED_STATUSES:
            violations.append({"entry_key": key, "reason": "nol_entered_as_current_year_deduction", "readback_cents": cents, "page_title": row.get("page_title")})
            violation_keys.add(key)

    extra: list[dict[str, Any]] = []
    for key, row in latest.items():
        if key in by_key or key in do_not_enter or key in violation_keys:
            continue
        if row.get("status") in _NOT_ENTERED_STATUSES or row.get("status") == "human_entered":
            continue
        if _is_payment_row(row) or _is_human_only(key, None, human_only):
            continue
        extra.append({"entry_key": key, "reason": "not_in_payload", "page_title": row.get("page_title"), "readback_cents": _row_cents(row)})

    duplicates = _duplicate_groups(list(latest.values()))

    checked: list[dict[str, Any]] = []
    out_of_tolerance: list[dict[str, Any]] = []
    unchecked: list[dict[str, Any]] = []
    for total in payload.get("expected_totals") or []:
        key = str(total["entry_key"])
        expected = int(total["amount_cents"])
        software = _software_value(key, latest, readback)
        if software is None:
            unchecked.append({"entry_key": key, "expected_cents": expected, "reason": "no_software_value"})
            continue
        if total.get("precision") == "whole_dollar":
            delta = abs(_round_half_up_dollars(software) - _round_half_up_dollars(expected)) * 100
        else:
            delta = abs(software - expected)
        record = {"entry_key": key, "expected_cents": expected, "software_cents": software, "delta_cents": delta}
        checked.append(record)
        if delta > int(tolerance_cents):
            out_of_tolerance.append(record)
    totals = {
        "tolerance_cents": int(tolerance_cents),
        "checked": checked,
        "out_of_tolerance": out_of_tolerance,
        "unchecked": unchecked,
        "ok": not out_of_tolerance and not unchecked,
    }
    counts = {
        "expected": len(expected_entries),
        "matched": len(matched),
        "mismatched": len(mismatched),
        "missing": len(missing),
        "extra": len(extra),
        "do_not_enter_violations": len(violations),
        "duplicate_groups": len(duplicates),
        "totals_out_of_tolerance": len(out_of_tolerance),
        "totals_unchecked": len(unchecked),
        "statements_not_read_back": len(statements_not_read_back),
    }
    # A statement the readback does not carry is a named gap, not an unexplained delta.
    unexplained = sum(counts[name] for name in counts if name not in {"expected", "matched", "statements_not_read_back"})
    return {
        "ready": unexplained == 0,
        "unexplained": unexplained,
        "counts": counts,
        "matched": matched,
        "mismatched": mismatched,
        "missing": missing,
        "extra": extra,
        "do_not_enter_violations": violations,
        "duplicate_groups": duplicates,
        "totals": totals,
        "statements_not_read_back": statements_not_read_back,
        "statements_compared": statements_compared,
    }


def _statement_rows_by_label(rows: Sequence[Mapping[str, Any]]) -> dict[str, tuple[str, int | None]]:
    """``normalized label -> (label, cents)`` of statement rows from the payload or a readback row.

    A readback statement row names its line by ``label`` (or ``description`` / ``readback_text``) and its amount by
    ``amount_cents`` (or ``readback_value_cents``); repeated labels add up.
    """
    out: dict[str, tuple[str, int | None]] = {}
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        label = str(row.get("label") or row.get("description") or row.get("readback_text") or "")
        cents = _row_cents({"readback_value_cents": row.get("amount_cents", row.get("readback_value_cents"))})
        previous = out.get(_norm_text(label))
        if previous is not None and previous[1] is not None and cents is not None:
            cents += previous[1]
        out[_norm_text(label)] = (label, cents)
    return out


def _statement_text(rows: Sequence[Mapping[str, Any]]) -> str:
    return "; ".join(f"{label} {_dollars(cents)}" for label, cents in _statement_rows_by_label(rows).values())


def _compare_statement_rows(entry: Mapping[str, Any], got_rows: Sequence[Mapping[str, Any]]) -> dict[str, Any] | None:
    """Mismatch record when the read-back Part V rows differ from the payload's (label set or amount), else None."""
    expected = _statement_rows_by_label(entry["statement_rows"])
    got = _statement_rows_by_label(got_rows)
    whole = entry.get("precision", "whole_dollar") == "whole_dollar"

    def same(a: int | None, b: int | None) -> bool:
        if a is None or b is None:
            return a == b
        return _round_half_up_dollars(a) == _round_half_up_dollars(b) if whole else a == b

    if set(expected) == set(got) and all(same(expected[key][1], got[key][1]) for key in expected):
        return None
    return {"entry_key": entry["entry_key"], "kind": entry.get("kind"), "reason": "statement_rows_differ",
            "expected": _statement_text(entry["statement_rows"]), "readback": _statement_text(got_rows)}


def _verify_findings(verify: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Stable ``{ref, summary}`` findings for each unexplained verify delta."""
    findings: list[dict[str, Any]] = []
    for item in verify.get("mismatched") or []:
        if "expected_cents" in item:
            detail = f"expected {item.get('expected_cents')} cents, software shows {item.get('readback_cents')}"
        else:
            detail = f"expected {item.get('expected')!r}, software shows {item.get('readback')!r}"
        part = ":part_v" if item.get("reason") == "statement_rows_differ" else ""
        findings.append({"ref": f"mismatched:{item['entry_key']}{part}", "summary": f"Entry {item['entry_key']} mismatched: {detail}"})
    for item in verify.get("missing") or []:
        findings.append({"ref": f"missing:{item['entry_key']}", "summary": f"Entry {item['entry_key']} is missing from the readback ({item.get('reason')})"})
    for item in verify.get("extra") or []:
        findings.append({"ref": f"extra:{item['entry_key']}", "summary": f"Readback entry {item['entry_key']} is not in the frozen payload"})
    for item in verify.get("do_not_enter_violations") or []:
        findings.append(
            {
                "ref": f"do_not_enter:{item['entry_key']}",
                "summary": f"do_not_enter violation: {item['entry_key']} was entered ({item.get('reason')})",
            }
        )
    for item in verify.get("duplicate_groups") or []:
        findings.append(
            {
                "ref": "duplicate:" + "+".join(item["entry_keys"]),
                "summary": f"Duplicate expense group on {item['page_title']}: {item['description']} {item['amount_cents']} cents x{item['occurrences']}",
            }
        )
    return findings


def _totals_findings(verify: Mapping[str, Any]) -> list[dict[str, Any]]:
    totals = verify.get("totals") or {}
    findings = []
    for item in totals.get("out_of_tolerance") or []:
        findings.append(
            {
                "ref": f"total:{item['entry_key']}",
                "summary": (
                    f"Software total {item['entry_key']} differs from expected by {item['delta_cents']} cents "
                    f"(tolerance {totals.get('tolerance_cents')})"
                ),
            }
        )
    for item in totals.get("unchecked") or []:
        findings.append({"ref": f"total:{item['entry_key']}", "summary": f"Software total {item['entry_key']} was not captured in the readback"})
    return findings


def _expected_text(item: Mapping[str, Any]) -> str:
    return _dollars(item["expected_cents"]) if "expected_cents" in item else repr(item.get("expected"))


def _verify_delta_lines(result: Mapping[str, Any]) -> list[str]:
    """One readable line per unexplained verify delta: the entry key with expected vs read-back value."""
    lines: list[str] = []
    for item in result.get("mismatched") or []:
        if item.get("reason") == "statement_rows_differ":
            lines.append(f"  mismatched {item['entry_key']} Part V: expected {item['expected']}, read back {item['readback'] or 'none'}")
            continue
        got = _dollars(item.get("readback_cents")) if "expected_cents" in item else repr(item.get("readback"))
        lines.append(f"  mismatched {item['entry_key']}: expected {_expected_text(item)}, read back {got}")
    for item in result.get("missing") or []:
        why = "entered but no value was read back" if item.get("reason") == "no_readback_value" else "not in the readback"
        lines.append(f"  missing {item['entry_key']}: expected {_expected_text(item)}, {why}")
    for item in result.get("extra") or []:
        lines.append(f"  extra {item['entry_key']}: read back {_dollars(item.get('readback_cents'))} on {item.get('page_title')!r}, not in the frozen payload")
    for item in result.get("do_not_enter_violations") or []:
        lines.append(f"  do_not_enter {item['entry_key']}: read back {_dollars(item.get('readback_cents'))} ({item.get('reason')}); it must not be entered")
    for item in result.get("duplicate_groups") or []:
        lines.append(
            f"  duplicate {item['description']!r} {_dollars(item['amount_cents'])} x{item['occurrences']} on {item['page_title']!r} "
            f"({', '.join(item['entry_keys'])})"
        )
    totals = result.get("totals") or {}
    for item in totals.get("out_of_tolerance") or []:
        lines.append(
            f"  total {item['entry_key']}: expected {_dollars(item['expected_cents'])}, software shows {_dollars(item['software_cents'])} "
            f"(tolerance {_dollars(totals.get('tolerance_cents'))})"
        )
    for item in totals.get("unchecked") or []:
        lines.append(f"  total {item['entry_key']}: expected {_dollars(item['expected_cents'])}, not captured in the readback")
    for item in (result.get("payments") or {}).get("failures") or []:
        lines.append(f"  payment {item['entry_key']}: {_dollars(item['amount_cents'])} does not tie to a verified tax payment ({item['reason']})")
    return lines


# ---------------------------------------------------------------------------
# Payments (W7: D4 / G3)
# ---------------------------------------------------------------------------


def _entry_token(value: Any) -> str:
    return re.sub(r"[^A-Za-z0-9._-]", "_", str(value))


def payments_fingerprint(conn: sqlite3.Connection, year: int) -> str:
    """Fingerprint of every live ``tax_payments`` row for ``year`` (changes on any payment edit)."""
    rows = [
        {
            key: payment.get(key)
            for key in (
                "id",
                "jurisdiction",
                "kind",
                "amount_cents",
                "paid_on",
                "designated_year",
                "verification",
                "designation_verified",
                "origin",
                "excluded",
                "txn_id",
            )
        }
        for payment in tax_payments.list_live_payments(conn, year)
    ]
    return _fingerprint(rows)


def _payment_reason(payment: Mapping[str, Any]) -> str:
    if int(payment.get("excluded") or 0) == 1:
        return "excluded"
    if payment.get("origin") == "software_prefill" and payment.get("verification") != "agency_record":
        return "software_prefill_unverified"
    if int(payment.get("designation_verified") or 0) != 1:
        return "designation_unverified"
    if payment.get("verification") == "none":
        return "verification_none"
    return "not_included_in_filing"


def _payment_ok(payment: Mapping[str, Any]) -> bool:
    return (
        bool(payment.get("included_in_filing"))
        and int(payment.get("designation_verified") or 0) == 1
        and int(payment.get("excluded") or 0) == 0
    )


def tie_readback_payments(conn: sqlite3.Connection, year: int, readback_payments: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Match every payment in the readback to a live ``tax_payments`` row that may reach the filing.

    A match needs ``designation_verified = 1``, ``included_in_filing`` (verified via ledger txn,
    agency record or confirmed attestation; ``software_prefill`` rows only with agency-record
    verification), ``excluded = 0`` and a live (non-superseded) row.  Each ``tax_payments`` row may
    back at most one readback payment.
    """
    live = tax_payments.list_live_payments(conn, year)
    by_token = {_entry_token(payment["id"]): payment for payment in live}
    used: set[str] = set()
    rows: list[dict[str, Any]] = []
    for item in readback_payments:
        key = str(item["entry_key"])
        amount = int(item["amount_cents"])
        candidates: list[dict[str, Any]] = []
        for prefix in ("payment.", "payments."):
            if key.lower().startswith(prefix):
                token_hit = by_token.get(key[len(prefix) :])
                if token_hit is not None:
                    candidates = [token_hit]
                break
        if not candidates:
            wanted = _norm_text(item.get("jurisdiction")) if item.get("jurisdiction") else None
            for payment in live:
                same_amount = int(payment["amount_cents"]) == amount or _round_half_up_dollars(int(payment["amount_cents"])) == _round_half_up_dollars(amount)
                if not same_amount:
                    continue
                if wanted and wanted not in {_norm_text(payment["jurisdiction"]), _norm_text(str(payment["jurisdiction"]).split("-")[-1])}:
                    continue
                candidates.append(payment)
        chosen = next((p for p in candidates if _payment_ok(p) and p["id"] not in used), None)
        record = {"entry_key": key, "amount_cents": amount, "jurisdiction": item.get("jurisdiction"), "page_title": item.get("page_title")}
        if chosen is not None:
            used.add(str(chosen["id"]))
            rows.append({**record, "payment_id": chosen["id"], "ok": True, "reason": None})
            continue
        if not candidates:
            reason, payment_id = "no_matching_payment", None
        elif any(_payment_ok(p) for p in candidates):
            reason, payment_id = "duplicate_readback_payment", str(candidates[0]["id"])
        else:
            reason, payment_id = _payment_reason(candidates[0]), str(candidates[0]["id"])
        rows.append({**record, "payment_id": payment_id, "ok": False, "reason": reason})
    failures = [row for row in rows if not row["ok"]]
    return {
        "ok": not failures,
        "rows": rows,
        "failures": failures,
        "fingerprint": payments_fingerprint(conn, year),
    }


# ---------------------------------------------------------------------------
# Deadline (W6)
# ---------------------------------------------------------------------------


def _truthy_fact(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "y", "on"}
    return bool(value)


def _live_fact_value(conn: sqlite3.Connection, year: int, key: str) -> Any:
    try:
        fact = tax_profile.get_fact(conn, year, key)
    except sqlite3.Error:
        return None
    if fact is None or fact.get("status") in {"unknown", "declined"}:
        return None
    return fact.get("value")


def _parse_moment(value: Any, zone: ZoneInfo) -> datetime:
    if value is None:
        return _utc_now()
    if isinstance(value, datetime):
        moment = value
    else:
        text = str(value).strip()
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        try:
            moment = datetime.fromisoformat(text)
        except ValueError:
            raise ValidationError(f"cannot parse ISO timestamp {value!r}", error_code="invalid_timestamp") from None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=zone)  # naive timestamps are taxpayer-local
    return moment


def _normalize_jurisdiction(value: Any) -> str:
    text = str(value or "federal").strip()
    lowered = text.lower()
    if lowered in {"federal", "fed", "us-fed", "us", "irs"}:
        return "federal"
    code = text.upper().split("-")[-1]
    return code if code else "federal"


def compute_deadline(
    conn: sqlite3.Connection,
    year: int | None = None,
    *,
    jurisdiction: str = "federal",
    now: datetime | str | None = None,
    buffer_min: int | None = None,
) -> dict[str, Any]:
    """Taxpayer-local filing deadline from verified tables and ``tax_profile`` facts.

    The deadline is the end of the due date (local midnight) in ``identity.timezone`` (until intake records
    it, ``America/New_York``, and ``tz_note`` says so), using the extended due date when ``identity.extension_filed``.  Math is
    done in UTC instants, so DST transitions are exact.  Refuses (``deadline_unverified``) when the
    table entry's ``status`` is not ``verified``.
    """
    year = _resolve_year(year)
    jur = _normalize_jurisdiction(jurisdiction)
    try:
        tables = load_year(year)
    except UnsupportedTaxYear as exc:
        raise ValidationError(
            f"No statutory tax tables for tax year {year}; cannot compute a deadline",
            error_code="unsupported_tax_year",
            context={"year": year},
        ) from exc
    entry = tables.deadlines.get(jur) or tables.deadlines.get(f"US-{jur}")
    if entry is None and jur not in _US_STATE_CODES:
        raise ValidationError(
            f"{jur!r} is not a filing jurisdiction (use federal or a two-letter state code such as CA)",
            error_code="unsupported_jurisdiction",
            next_steps=[f"finance_cli tax deadline --year {year} --jurisdiction federal"],
            context={"jurisdiction": jur, "known": sorted(tables.deadlines)},
        )
    tz_name, tz_note = _deadline_timezone(conn, year)
    if entry is None:
        # The per-year tables are the product's knowledge of state deadlines; a state they omit is
        # answered honestly as not checked rather than refused.
        return {
            "year": year,
            "jurisdiction": jur,
            "checked": False,
            "status": "not_checked",
            "due_date": None,
            "due_local": None,
            "due_display": None,
            "tz": tz_name,
            "tz_note": tz_note,
            "minutes_remaining": None,
            "past_deadline": None,
            "ack_required": False,
            "source": None,
            "source_url": None,
            "verified_on": None,
            "message": f"The {jur} filing deadline for tax year {year} is not checked by the product (the TY{year} tax tables have no {jur} deadline).",
            "what_to_do": (
                f"Look up the {jur} due date and extension rule on the {jur} tax agency's website and make sure the {jur} "
                "return is filed on time; the review gate keeps this as an open non-blocking item until you acknowledge it."
            ),
        }
    source_url = entry.get("url")
    if entry.get("status") != "verified":
        raise ValidationError(
            f"The {jur} {year} deadline entry is {entry.get('status')!r}, not verified; verify live at "
            f"{source_url} before relying on it",
            error_code="deadline_unverified",
            next_steps=[f"verify live: {source_url}", f"finance_cli tax tables verify --year {year}"],
            context={"jurisdiction": jur, "year": year, "source_url": source_url, "status": entry.get("status")},
        )
    try:
        zone = ZoneInfo(tz_name)
    except (ZoneInfoNotFoundError, ValueError):
        raise ValidationError(
            f"identity.timezone {tz_name!r} is not a valid IANA timezone",
            error_code="invalid_timezone",
            context={"tz": tz_name},
        ) from None
    extended = _truthy_fact(_live_fact_value(conn, year, "identity.extension_filed"))
    due_raw = entry.get("extended_due_date") if extended else entry.get("due_date")
    try:
        due_date = date.fromisoformat(str(due_raw))
    except (TypeError, ValueError):
        raise ValidationError(
            f"deadline table entry for {jur} {year} has an invalid due date {due_raw!r}", error_code="deadline_invalid"
        ) from None
    buffer = int(buffer_min) if buffer_min is not None else int(thresholds(conn).get("deadline_buffer_min", DEFAULT_BUFFER_MIN))
    due_end = datetime.combine(due_date + timedelta(days=1), time.min, tzinfo=zone)  # local midnight ending the due date
    moment = _parse_moment(now, zone)
    remaining_seconds = (due_end.astimezone(timezone.utc) - moment.astimezone(timezone.utc)).total_seconds()
    minutes_remaining = math.floor(remaining_seconds / 60)
    past_deadline = remaining_seconds <= 0
    ack_required = (not past_deadline) and 0 <= minutes_remaining <= buffer
    status = "past_deadline" if past_deadline else "ack_required" if ack_required else "ok"
    return {
        "year": year,
        "jurisdiction": jur,
        "checked": True,
        "due_date": due_date.isoformat(),
        "due_local": due_end.isoformat(),
        "due_display": deadline_display(due_date, tz_name),
        "tz": tz_name,
        "tz_note": tz_note,
        "extended": extended,
        "buffer_min": buffer,
        "local_now": moment.astimezone(zone).isoformat(),
        "minutes_remaining": minutes_remaining,
        "past_deadline": past_deadline,
        "ack_required": ack_required,
        "status": status,
        "source": entry.get("source"),
        "source_url": source_url,
        "verified_on": entry.get("as_of"),
    }


# The names people use for the US timezones; any other zone is shown by its IANA name.
_ZONE_NAMES = {
    "America/New_York": "Eastern",
    "America/Detroit": "Eastern",
    "America/Chicago": "Central",
    "America/Denver": "Mountain",
    "America/Boise": "Mountain",
    "America/Phoenix": "Arizona",
    "America/Los_Angeles": "Pacific",
    "America/Anchorage": "Alaska",
    "Pacific/Honolulu": "Hawaii",
    "America/Puerto_Rico": "Atlantic",
}


def deadline_display(due_date: date | str, tz_name: str) -> str:
    """A filing deadline as the user knows it: "October 15, 2026, end of day, Pacific time".

    The one way a deadline is shown to a user. ``due_date`` is the due DATE; the deadline is the end of that
    day in ``tz_name`` (``compute_deadline`` keeps the instant, the following local midnight, as ``due_local``).
    """
    day = date.fromisoformat(due_date) if isinstance(due_date, str) else due_date
    return f"{day:%B} {day.day}, {day.year}, end of day, {_ZONE_NAMES.get(tz_name, tz_name)} time"


def _deadline_timezone(conn: sqlite3.Connection, year: int) -> tuple[str, str | None]:
    """The timezone a deadline is computed in, and the sentence saying it was assumed (None: intake recorded it)."""
    recorded = _text(_live_fact_value(conn, year, "identity.timezone"))
    if recorded:
        return recorded, None
    return DEFAULT_TIMEZONE, (
        f"Intake has no timezone recorded for you (identity.timezone), so this deadline is computed in "
        f"{DEFAULT_TIMEZONE}, the IRS's; once intake records yours, deadlines use it."
    )


def _deadline_jurisdictions(conn: sqlite3.Connection, year: int) -> list[str]:
    """Federal plus the taxpayer's state (``identity.state``, e.g. ``CA`` or ``NY-NYC`` -> ``NY``)."""
    jurisdictions = ["federal"]
    state = _text(_live_fact_value(conn, year, "identity.state"))
    if state:
        jurisdictions.append(state.upper().removeprefix("US-").split("-")[0])
    return jurisdictions


# ---------------------------------------------------------------------------
# Deterministic checks D1-D12
# ---------------------------------------------------------------------------


def _check_def(checklist: Mapping[str, Any], check_id: str) -> dict[str, Any]:
    for check in checklist["deterministic_checks"]:
        if check["id"] == check_id:
            return check
    raise KeyError(check_id)


def _result(
    checklist: Mapping[str, Any],
    check_id: str,
    status: str,
    *,
    notes: str,
    findings: Sequence[Mapping[str, Any]] = (),
    evidence: Sequence[Mapping[str, Any]] = (),
    statuses: Mapping[tuple[str, str], str] | None = None,
    resolved_statuses: frozenset[str] = frozenset({"waived"}),
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build one check result; findings with a resolving item become ``waived`` (``resolved_as`` names how: waived, answered, ...)."""
    definition = _check_def(checklist, check_id)
    default_severity = str(definition.get("severity", "blocker"))
    final: list[dict[str, Any]] = []
    for finding in findings:
        summary = f"{check_id}: {finding['summary']}"
        severity = str(finding.get("severity") or default_severity)
        recorded = statuses.get((check_id, summary)) if statuses else None
        resolved = recorded in resolved_statuses
        final.append({
            "ref": finding["ref"], "summary": summary, "severity": severity, "waived": resolved,
            "resolved_as": recorded if resolved else None,
            **({"due_display": finding["due_display"]} if "due_display" in finding else {}),
        })
    blocking = status == "fail" and any(f["severity"] == "blocker" and not f["waived"] for f in final)
    if status == "fail" and not final:
        blocking = default_severity == "blocker"
    waived = status == "fail" and bool(final) and all(f["waived"] for f in final)
    result = {
        "id": check_id,
        "title": definition["title"],
        "severity": default_severity,
        "mode": "deterministic",
        "required": bool(definition.get("required", True)),
        "status": status,
        "notes": notes,
        "evidence": [dict(item) for item in evidence],
        "findings": final,
        "blocking": blocking,
        "waived": waived,
    }
    if extra:
        result.update(extra)
    return result


def _check_ok(result: Mapping[str, Any] | None) -> bool:
    """A check clears its gate when it passes, is not blocking, or all its findings are waived."""
    return result is not None and not result["blocking"]


def _snapshot_evidence(snapshot: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    if snapshot is None:
        return []
    return [{"kind": "db_row", "ref": f"tax_filing_snapshots:{snapshot['id']}", "sha256": _norm_sha(snapshot["sha256"])}]


def _yoy_findings(
    conn: sqlite3.Connection, year: int, snapshot: Mapping[str, Any] | None, record: Mapping[str, Any] | None, limits: Mapping[str, Any], checklist: Mapping[str, Any]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """D6: ``(findings, lines)``: lines whose YoY variance exceeds both thresholds, and every configured
    line marked ``compared`` or ``not_compared`` with the reason.

    Current-year figures come from the frozen payload, then from the software values the verified
    readback carried (AGI, total income and total tax from the Federal Tax Summary; the same values
    the earned income credit screen reads).  Prior-year values are never reported, only the change.
    """
    configured = list(checklist.get("yoy_lines") or [])
    try:
        prior = conn.execute(
            "SELECT schedule_c_net_cents, agi_cents, total_income_cents, total_tax_cents "
            "FROM tax_prior_returns WHERE tax_year = ? AND supersedes_id IS NULL",
            (year - 1,),
        ).fetchone()
    except sqlite3.Error:
        prior = None
    current: dict[str, int] = {}
    if snapshot is not None and snapshot.get("payload"):
        for entry in snapshot["payload"].get("entry_payload") or []:
            if entry.get("kind") == "amount" and "amount_cents" in entry:
                current[str(entry["entry_key"])] = int(entry["amount_cents"])
    for key, value in ((record or {}).get("software_values") or {}).items():
        if isinstance(value, int) and not isinstance(value, bool):
            current.setdefault(str(key), value)
    pct_limit = Decimal(str(limits.get("yoy_pct", 0.25)))
    abs_limit = int(limits.get("yoy_abs_cents", 500000))
    findings: list[dict[str, Any]] = []
    lines: list[dict[str, Any]] = []
    for line in configured:
        prior_value = prior[line["prior_field"]] if prior is not None else None
        key = next((candidate for candidate in line["current_keys"] if candidate in current), None)
        missing = []
        if prior is None:
            missing.append(f"no {year - 1} prior-year return is on file")
        elif prior_value is None:
            missing.append(f"the {year - 1} prior-year return has no {line['label']}")
        if key is None:
            summary_label = next((_FEDERAL_SUMMARY_LABELS[k] for k in line["current_keys"] if k in _FEDERAL_SUMMARY_LABELS), None)
            missing.append(
                f"the verified readback has no {line['label']}: add \"{summary_label.capitalize()}\" to the Federal Tax Summary "
                "page's key_values in the readback and verify it again"
                if summary_label
                else f"neither the frozen figures nor the verified readback carry the {line['label']}"
            )
        if missing:
            lines.append({"label": line["label"], "status": "not_compared", "reason": "; ".join(missing)})
            continue
        delta = abs(current[key] - int(prior_value))
        pct = (Decimal(delta) / Decimal(abs(int(prior_value)))) if int(prior_value) else Decimal("Infinity")
        pct_text = "n/a (prior year was zero)" if pct.is_infinite() else f"{(pct * 100).quantize(Decimal('0.1'))}%"
        flagged = delta > abs_limit and pct > pct_limit
        # Prior-year AGI is sensitive: report the change, never the prior value itself.
        lines.append({"label": line["label"], "status": "compared", "current_key": key, "change": pct_text, "exceeds_thresholds": flagged})
        if flagged:
            findings.append(
                {
                    "ref": f"yoy:{line['prior_field']}",
                    "severity": "major",
                    "summary": f"{line['label']} changed {pct_text} year over year (needs an explanation)",
                }
            )
    return findings, lines


def _yoy_notes(lines: Sequence[Mapping[str, Any]]) -> str:
    compared = [line for line in lines if line["status"] == "compared"]
    parts = [
        f"{line['label']}: compared (changed {line['change']})" if line["status"] == "compared" else f"{line['label']}: not compared ({line['reason']})"
        for line in lines
    ]
    return f"Compared {len(compared)} of {len(lines)} year-over-year line(s). " + "; ".join(parts) + "."


def _distinctness(
    author: Mapping[str, Any] | None,
    reviewer: Mapping[str, Any] | None,
    *,
    require_distinct: bool,
    mode: str,
) -> dict[str, Any]:
    """D9 evaluation: returns ``{ok, distinctness, same_provider_disclosure, reason}``."""

    def ident(party: Mapping[str, Any] | None) -> tuple[str, str, str]:
        party = party or {}
        return (
            _norm_text(party.get("run")),
            _norm_text(party.get("provider")),
            _norm_text(party.get("model_id") or party.get("model")),
        )

    a_run, a_provider, a_model = ident(author)
    r_run, r_provider, r_model = ident(reviewer)
    if not (a_provider and a_model and r_provider and r_model):
        return {"ok": False, "distinctness": None, "same_provider_disclosure": False, "reason": "author and reviewer (provider, model_id) must both be recorded"}
    if a_run and r_run and a_run == r_run:
        return {"ok": False, "distinctness": None, "same_provider_disclosure": a_provider == r_provider, "reason": "reviewer ran in the same session as the author"}
    same_model = (a_provider, a_model) == (r_provider, r_model)
    if same_model:
        if require_distinct:
            return {"ok": False, "distinctness": "same_model", "same_provider_disclosure": True, "reason": "reviewer (provider, model_id) matches the author; use a different model or have the user waive D9"}
        return {"ok": True, "distinctness": "same_model", "same_provider_disclosure": True, "reason": None}
    return {"ok": True, "distinctness": mode, "same_provider_disclosure": a_provider == r_provider, "reason": None}


def _review_identities(review: Mapping[str, Any] | None) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    if review is None:
        return None, None
    author = {"run": review.get("author_run"), "provider": review.get("author_provider"), "model_id": review.get("author_model")}
    reviewer = {"run": review.get("reviewer_run"), "provider": review.get("reviewer_provider"), "model_id": review.get("reviewer_model")}
    return author, reviewer


def _review_payments_fingerprint(review: Mapping[str, Any] | None) -> str | None:
    """The payments fingerprint stored in the review's D4 evidence."""
    if review is None or not review.get("report_json"):
        return None
    try:
        report = json.loads(review["report_json"])
    except ValueError:
        return None
    for check in report.get("checks") or []:
        if check.get("id") == "D4":
            for item in check.get("evidence") or []:
                if str(item.get("ref", "")).startswith("tax_payments:") and item.get("sha256"):
                    return str(item["sha256"])
    return None


def review_drift(
    conn: sqlite3.Connection,
    year: int,
    review: Mapping[str, Any] | None,
    *,
    snapshot: Mapping[str, Any] | None = None,
    record: Mapping[str, Any] | None = None,
    books: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Whether the frozen snapshot, the books it was frozen from, the entry readback or payments changed since the review.

    ``books`` is :func:`tax_bridge.snapshot_staleness` for the latest snapshot (computed when not given):
    the books changing after the freeze (``books_changed``) makes a review of that snapshot stale.
    A HANDED_OFF review still on the latest frozen snapshot is the filed return (:func:`filed_handoff`):
    later readback, payment or book changes are differences from the filed return
    (:func:`changes_since_filing`), not drift. Only a new freeze makes it stale.
    """
    from . import tax_bridge  # noqa: PLC0415 - tax_bridge's verify reads this module back

    reasons: list[str] = []
    if review is not None and review["state"] == "STALE":
        reasons.append("marked_stale")
    if review is not None and review["state"] in DRIFT_STATES:
        snapshot_changed = review.get("snapshot_sha256") is None or snapshot is None or not _sha_equal(review["snapshot_sha256"], snapshot["sha256"])
        if snapshot_changed:
            reasons.append("snapshot_changed")
        elif review["state"] == "HANDED_OFF":
            return {"stale": False, "reasons": []}
        else:
            books = books if books is not None else tax_bridge.snapshot_staleness(conn, year)
            if books["status"] == "stale":
                reasons.append("books_changed")
        if not _sha_equal(review.get("entry_readback_sha256"), (record or {}).get("readback_sha256")):
            reasons.append("entry_readback_changed")
        reviewed_fp = _review_payments_fingerprint(review)
        if reviewed_fp is not None and not _sha_equal(reviewed_fp, payments_fingerprint(conn, year)):
            reasons.append("payments_changed")
    return {"stale": bool(reasons), "reasons": reasons}


def _readiness_blockers(conn: sqlite3.Connection, year: int) -> tuple[list[dict[str, Any]], str | None]:
    from . import tax_readiness  # lazy: tax_readiness pulls in the command layer

    try:
        data = tax_readiness.aggregate_readiness(conn, year)
    except Exception as exc:  # noqa: BLE001 - an unevaluable readiness is a failed D5, not a crash
        return [], f"{type(exc).__name__}: {exc}"
    return list(data.get("blockers") or []), None


def run_deterministic_checks(
    conn: sqlite3.Connection,
    year: int | None = None,
    *,
    now: datetime | str | None = None,
    payload: Mapping[str, Any] | None = None,
    review: Mapping[str, Any] | None = None,
    phase: str = "gate",
    planned_items: Sequence[Mapping[str, Any]] = (),
    distinctness_mode: str = "attested",
    context: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Evaluate D1-D12 against the DB (never trusting a submitted verdict file).

    ``payload`` is a submitted verdict (D9 reads author/reviewer from it); ``review`` is the review
    row (gate flow).  ``phase="plan"`` marks the review-dependent checks (D9, D12) not applicable.
    ``planned_items`` are items about to be opened (counted by D10/D11).
    """
    year = _resolve_year(year)
    checklist = load_review_checklist()
    limits = thresholds(conn)
    ctx = dict(context or {})
    snapshot = ctx["snapshot"] if "snapshot" in ctx else _snapshot(conn, year)
    record = ctx["record"] if "record" in ctx else _latest_record(conn, ENTRY_VERIFY_OP, year)
    packet = ctx["packet"] if "packet" in ctx else _latest_record(conn, PRESEND_PACKET_OP, year)
    if review is None and payload is None and phase == "gate":
        review = ctx.get("review") if "review" in ctx else _latest_review(conn, year)
    statuses = _item_statuses(conn, year)
    results: list[dict[str, Any]] = []

    def add(check_id: str, status: str, **kwargs: Any) -> dict[str, Any]:
        result = _result(checklist, check_id, status, statuses=statuses, **kwargs)
        results.append(result)
        return result

    # D1 -- snapshot hash equals the entered payload hash.
    if snapshot is None:
        add("D1", "fail", notes="No frozen snapshot exists.", findings=[{"ref": "snapshot", "summary": "No frozen filing snapshot exists; run `tax filing-export --freeze`"}])
    elif record is None:
        add(
            "D1",
            "fail",
            notes="No entry readback has been verified against a snapshot.",
            findings=[{"ref": "entry_verify", "summary": "No committed `tax entry verify` result exists for the latest snapshot"}],
            evidence=_snapshot_evidence(snapshot),
        )
    elif not _sha_equal(record.get("snapshot_sha256"), snapshot["sha256"]):
        add(
            "D1",
            "fail",
            notes="The entered payload hash differs from the latest frozen snapshot.",
            findings=[{"ref": "snapshot_drift", "summary": "The entry readback was verified against a snapshot that is no longer the latest frozen snapshot"}],
            evidence=_snapshot_evidence(snapshot),
        )
    else:
        add("D1", "pass", notes="Entered payload hash equals the latest frozen snapshot.", evidence=_snapshot_evidence(snapshot))

    # D2 -- entry verify clean.
    verify = (record or {}).get("verify")
    if record is None or not isinstance(verify, Mapping):
        add("D2", "fail", notes="No entry verify result.", findings=[{"ref": "entry_verify", "summary": "No committed `tax entry verify` result exists"}])
    else:
        findings = _verify_findings(verify)
        evidence = [{"kind": "db_row", "ref": f"ledger_batches:{record['batch_id']}", "sha256": _norm_sha(record.get("readback_sha256"))}]
        if findings:
            add("D2", "fail", notes=f"{len(findings)} unexplained entry delta(s).", findings=findings, evidence=evidence)
        else:
            add("D2", "pass", notes="Zero unexplained entry deltas.", evidence=evidence)

    # D3 -- software totals vs expected_totals.
    if record is None or not isinstance(verify, Mapping):
        add("D3", "fail", notes="No entry verify result.", findings=[{"ref": "entry_verify", "summary": "No committed `tax entry verify` result exists"}])
    else:
        totals = verify.get("totals") or {}
        findings = _totals_findings(verify)
        if findings:
            add("D3", "fail", notes=f"{len(findings)} payload expected_totals field(s) not tied to the software readback.", findings=findings)
        elif not (totals.get("checked") or totals.get("unchecked")):
            add("D3", "not_applicable", notes="The payload declares no expected totals.")
        else:
            keys = ", ".join(str(item["entry_key"]) for item in totals.get("checked") or [])
            add("D3", "pass", notes=(f"{len(totals.get('checked') or [])} payload expected_totals field(s) ({keys}) match the software readback "
                                     f"within {totals.get('tolerance_cents')} cents; AGI, tax, refund and balance due are not compared by D3."))

    # D4 -- payments tied (always carries the payments fingerprint as evidence).
    fingerprint = payments_fingerprint(conn, year)
    fp_evidence = [{"kind": "db_row", "ref": f"tax_payments:{year}", "sha256": _norm_sha(fingerprint)}]
    if record is None:
        add("D4", "fail", notes="No entry readback to tie payments against.", findings=[{"ref": "entry_verify", "summary": "No committed entry readback; payments cannot be tied"}], evidence=fp_evidence)
    else:
        tie = tie_readback_payments(conn, year, record.get("payments") or [])
        findings = [
            {
                "ref": f"payment:{row['entry_key']}",
                "summary": (
                    f"Readback payment {row['entry_key']} ({row['amount_cents']} cents) is not tied to a verified "
                    f"tax_payments row ({row['reason']})"
                ),
            }
            for row in tie["failures"]
        ]
        if findings:
            add("D4", "fail", notes=f"{len(findings)} readback payment(s) not verified.", findings=findings, evidence=fp_evidence)
        else:
            add("D4", "pass", notes=f"{len(tie['rows'])} readback payment(s) tied to verified tax_payments rows.", evidence=fp_evidence)

    # D5 -- readiness blockers and duplicate expense groups.
    blockers, readiness_error = _readiness_blockers(conn, year)
    findings = [
        {"ref": f"readiness:{item.get('id')}", "summary": f"Readiness blocker {item.get('id')} ({item.get('kind')})"}
        for item in blockers
    ]
    if readiness_error:
        findings.append({"ref": "readiness:unavailable", "summary": "`tax readiness` could not be evaluated"})
    for item in (verify or {}).get("duplicate_groups") or []:
        findings.append(
            {
                "ref": "duplicate:" + "+".join(item["entry_keys"]),
                "summary": f"Duplicate Schedule C expense group: {item['description']} {item['amount_cents']} cents x{item['occurrences']}",
            }
        )
    if findings:
        add("D5", "fail", notes=f"{len(findings)} readiness/duplicate-expense finding(s).", findings=findings)
    else:
        add("D5", "pass", notes="Zero readiness blockers and no duplicate expense groups.")

    # D6 -- year-over-year variance needs an explanation item.
    yoy, yoy_lines = _yoy_findings(conn, year, snapshot, record, limits, checklist)
    compared = sum(1 for line in yoy_lines if line["status"] == "compared")
    yoy_extra = {"yoy_lines": yoy_lines, "yoy_compared": compared}
    if not compared:
        # A check that compared nothing is not evaluated; it never reads as "within thresholds".
        add(
            "D6",
            "not_applicable",
            notes="Not evaluated: no year-over-year line had figures on both sides. " + _yoy_notes(yoy_lines),
            extra=yoy_extra,
        )
    elif yoy:
        add(
            "D6",
            "fail",
            notes=f"{len(yoy)} line(s) exceed the year-over-year thresholds. " + _yoy_notes(yoy_lines),
            findings=yoy,
            resolved_statuses=frozenset({"answered", "waived", "fixed", "deferred_post_filing"}),
            extra=yoy_extra,
        )
    else:
        add("D6", "pass", notes="The compared lines are within the year-over-year thresholds. " + _yoy_notes(yoy_lines), extra=yoy_extra)

    # D7 -- deadline.
    deadline_findings: list[dict[str, Any]] = []
    deadline_evidence: list[dict[str, Any]] = []
    for jurisdiction in _deadline_jurisdictions(conn, year):
        try:
            deadline = compute_deadline(conn, year, jurisdiction=jurisdiction, now=now)
        except ValidationError as exc:
            deadline_findings.append({"ref": f"deadline:{jurisdiction}", "summary": f"{jurisdiction} deadline cannot be evaluated: {exc.user_message}"})
            continue
        if not deadline["checked"]:
            # Not a blocker: the user acknowledges (waives) the open item after checking it themselves.
            deadline_findings.append({
                "ref": f"deadline_unchecked:{jurisdiction}",
                "severity": "major",
                "summary": f"{jurisdiction} filing deadline is not checked by the product; check it yourself with the {jurisdiction} tax agency",
            })
            continue
        deadline_evidence.append({"kind": "url", "ref": str(deadline["source_url"]), "as_of": str(deadline["verified_on"])})
        if deadline["past_deadline"]:
            # The summary is the review item's identity (waivers and answers match it), so it keeps the ISO instant;
            # ``due_display`` is the due date as the user knows it.
            deadline_findings.append({
                "ref": f"deadline:{jurisdiction}",
                "summary": f"{jurisdiction} filing deadline {deadline['due_local']} has passed",
                "due_display": deadline["due_display"],
            })
    if deadline_findings:
        add(
            "D7", "fail", notes="Past the filing deadline, deadline unverifiable, or a state deadline the product does not check.",
            findings=deadline_findings, evidence=deadline_evidence,
            # A passed deadline is waived by the user; a state deadline the product does not check is answered by them.
            resolved_statuses=frozenset({"waived", "answered"}),
        )
    else:
        add("D7", "pass", notes="Not past the taxpayer-local filing deadline.", evidence=deadline_evidence)

    # D8 -- required pre-send packet artifacts.
    artifacts = (packet or {}).get("artifacts") or {}
    packet_current = (
        bool(packet)
        and snapshot is not None
        and _sha_equal(packet.get("snapshot_sha256"), snapshot["sha256"])
        and (record is None or _sha_equal(packet.get("readback_sha256"), record.get("readback_sha256")))
    )
    findings = []
    state_needed = bool(_text(_live_fact_value(conn, year, "identity.state")))
    for required in checklist["required_artifacts"]:
        info = artifacts.get(required["id"]) if packet_current else None
        if info is None and required["id"] == "state_summary" and not state_needed:
            continue
        if info is not None and not info.get("required", True):
            continue
        if info is None or not info.get("present"):
            reason = "no current pre-send packet" if not packet_current else "artifact missing"
            findings.append({"ref": f"artifact:{required['id']}", "severity": required["severity"], "summary": f"Pre-send packet artifact '{required['id']}' ({required['title']}) is missing ({reason})"})
    if findings:
        add("D8", "fail", notes=f"{len(findings)} pre-send artifact(s) missing.", findings=findings)
    else:
        add("D8", "pass", notes="All required pre-send packet artifacts are present.")

    # D9 -- reviewer distinct from author.
    if phase == "plan":
        add("D9", "not_applicable", notes="Evaluated when the verdict is submitted.")
    else:
        if payload is not None:
            author, reviewer = payload.get("author"), payload.get("reviewer")
            mode = distinctness_mode
        else:
            author, reviewer = _review_identities(review)
            mode = (review or {}).get("distinctness") or "attested"
        if review is not None and payload is None and review.get("distinctness") == "waived":
            add("D9", "pass", notes="Distinctness waived by the user (disclosed).", extra={"distinctness": "waived", "same_provider_disclosure": False})
        else:
            evaluation = _distinctness(author, reviewer, require_distinct=_require_distinct_model(conn), mode=mode if mode in {"enforced", "attested"} else "attested")
            extra = {"distinctness": evaluation["distinctness"], "same_provider_disclosure": evaluation["same_provider_disclosure"]}
            if evaluation["ok"]:
                note = "Reviewer is distinct from the author."
                if evaluation["same_provider_disclosure"]:
                    note += " Same provider, different model (disclosed)."
                add("D9", "pass", notes=note, extra=extra)
            else:
                add("D9", "fail", notes=evaluation["reason"], findings=[{"ref": "distinctness", "summary": str(evaluation["reason"])}], extra=extra)

    # D10 / D11 -- open items (planned items count as open).
    # Planned items: new rows, and existing items whose severity this submission changes (their new
    # severity replaces the stored one; an escalated waiver or deferral reads as open again).
    planned_rows = [
        {"id": item.get("id") or f"planned:{index}", "kind": item.get("kind", "finding"), "severity": item.get("severity", "blocker"), "summary": item["summary"]}
        for index, item in enumerate(planned_items)
    ]
    planned_ids = {row["id"] for row in planned_rows}
    open_rows = [item for item in _year_items(conn, year, status="open") if item["id"] not in planned_ids] + planned_rows
    blocker_items = [item for item in open_rows if item.get("kind") != "user_question" and _is_blocker_item(item)]
    question_items = [item for item in open_rows if item.get("kind") == "user_question"]
    if blocker_items:
        add("D10", "fail", notes=f"{len(blocker_items)} open blocker item(s).", findings=[{"ref": f"item:{item['id']}", "summary": str(item["summary"])} for item in blocker_items])
    else:
        add("D10", "pass", notes="Zero open blocker or advisor_blocker items.")
    if question_items:
        add("D11", "fail", notes=f"{len(question_items)} unanswered user question(s).", findings=[{"ref": f"item:{item['id']}", "summary": str(item["summary"])} for item in question_items])
    else:
        add("D11", "pass", notes="Zero open user questions.")

    # D12 -- review not stale.
    if phase == "plan" or (review is None and payload is not None):
        add("D12", "not_applicable", notes="No prior review to be stale.")
    elif review is None:
        add("D12", "fail", notes="No review exists.", findings=[{"ref": "review", "summary": "No review has been recorded for the current snapshot"}])
    else:
        drift = ctx["drift"] if "drift" in ctx else review_drift(conn, year, review, snapshot=snapshot, record=record)
        if drift["stale"]:
            add("D12", "fail", notes="Review is STALE: " + ", ".join(drift["reasons"]), findings=[{"ref": "stale", "summary": "The review is STALE (" + ", ".join(drift["reasons"]) + "); request a new review"}])
        else:
            add("D12", "pass", notes="Review is current.")
    return results


# ---------------------------------------------------------------------------
# Verdict validation (W4)
# ---------------------------------------------------------------------------


def _schema_errors(payload: Any) -> list[str]:
    schema = load_verdict_schema()
    try:
        import jsonschema  # noqa: PLC0415 - optional at runtime; fallback below
    except ImportError:
        return _fallback_schema_errors(payload, schema)
    validator = jsonschema.Draft202012Validator(schema)
    errors = []
    for error in sorted(validator.iter_errors(payload), key=lambda item: list(item.absolute_path)):
        location = "/".join(str(part) for part in error.absolute_path) or "(root)"
        errors.append(f"{location}: {error.message}")
    return errors


def _fallback_schema_errors(payload: Any, schema: Mapping[str, Any]) -> list[str]:
    """Structural subset of the schema used only when ``jsonschema`` is not installed."""
    if not isinstance(payload, Mapping):
        return ["(root): verdict must be an object"]
    errors = [f"(root): '{name}' is a required property" for name in schema["required"] if name not in payload]
    if payload.get("schema_version") != 1:
        errors.append("schema_version: must be 1")
    if payload.get("verdict") not in {"GO", "GO_WITH_CONDITIONS", "NO_GO"}:
        errors.append("verdict: must be GO, GO_WITH_CONDITIONS or NO_GO")
    for name in ("checks", "findings", "not_performed", "resolves"):
        if name in payload and not isinstance(payload[name], list):
            errors.append(f"{name}: must be an array")
    return errors


def validate_verdict_payload(payload: Any, *, checklist: Mapping[str, Any] | None = None) -> list[str]:
    """Validate a verdict against ``verdict.schema.json`` plus checklist-aware rules.

    Returns the list of error strings (empty when valid).  ``GO`` is rejected when any blocker
    finding is present or when any ``required: true`` agent check is ``not_performed`` (declared in
    ``not_performed`` / ``checks[]`` or simply missing); ``NO_GO`` needs at least one blocker; the
    plain summary is limited to 120 words.
    """
    errors = _schema_errors(payload)
    if not isinstance(payload, Mapping):
        return errors
    checklist = checklist if checklist is not None else load_review_checklist()
    summary = payload.get("summary_plain")
    if isinstance(summary, str) and len(summary.split()) > SUMMARY_MAX_WORDS:
        errors.append(f"summary_plain: {len(summary.split())} words exceeds the {SUMMARY_MAX_WORDS}-word limit")
    findings = [item for item in payload.get("findings") or [] if isinstance(item, Mapping)]
    has_blocker = any(item.get("severity") == "blocker" for item in findings)
    unperformed = required_not_performed(payload, checklist)
    verdict = payload.get("verdict")
    if verdict == "GO":
        if has_blocker:
            errors.append("verdict: GO is not allowed while a blocker finding is present")
        if unperformed:
            errors.append("verdict: GO is not allowed while required checks are not performed: " + ", ".join(sorted(unperformed)))
    elif verdict == "NO_GO" and not has_blocker:
        errors.append("verdict: NO_GO requires at least one blocker finding")
    # Deduplicate while keeping order (schema and semantic rules can report the same fact).
    seen: set[str] = set()
    return [error for error in errors if not (error in seen or seen.add(error))]


def required_not_performed(payload: Mapping[str, Any], checklist: Mapping[str, Any] | None = None) -> dict[str, str]:
    """Required agent checks the verdict did not perform: ``{check_id: reason}``."""
    checklist = checklist if checklist is not None else load_review_checklist()
    required = set(required_agent_check_ids(checklist))
    out: dict[str, str] = {}
    performed: set[str] = set()
    for check in payload.get("checks") or []:
        if not isinstance(check, Mapping) or check.get("mode") == "deterministic":
            continue
        check_id = str(check.get("id"))
        if check.get("status") == "not_performed":
            out[check_id] = str(check.get("notes") or "not performed")
        else:
            performed.add(check_id)
    for item in payload.get("not_performed") or []:
        if isinstance(item, Mapping):
            out[str(item.get("check_id"))] = str(item.get("reason") or "not performed")
    for check_id in required - performed - set(out):
        out[check_id] = "required check missing from the verdict"
    return {check_id: reason for check_id, reason in out.items() if check_id in required}


def require_valid_verdict(payload: Any) -> None:
    errors = validate_verdict_payload(payload)
    if errors:
        raise ValidationError(
            "verdict failed validation: " + "; ".join(errors[:8]) + (" ..." if len(errors) > 8 else ""),
            error_code="invalid_verdict",
            next_steps=["finance_cli tax review plan --year <year>"],
            context={"errors": errors},
        )


# ---------------------------------------------------------------------------
# Gate
# ---------------------------------------------------------------------------


# What each gate condition requires, in the user's terms (printed with every blocker).
_GATE_MEANING: dict[str, str] = {
    "G0": "a completed review that covers the current frozen snapshot",
    "G1": "a reviewer verdict that allows sending",
    "G2": "no open blocker items and no unanswered user questions",
    "G3": "every payment on the return tied to a verified payment record",
    "G4": "the entered return matching the frozen payload, with the pre-send artifacts captured",
    "G5": "no readiness blockers and no duplicate expense groups",
    "G6": "a return that is not past its filing deadline (or a user waiver)",
    "G7": "a reviewer independent of the author",
}
_WAIVER_PLAN_TEMPLATE = '{"if_wrong": "amend", "owner": "<who>", "evidence_needed": "<what>"}'
_USER_WAIVER_NOTE = "The user may instead waive it once a review item is open for it (`tax review submit` opens one per failing finding)."


def _submit_command(year: int) -> str:
    return f"finance_cli tax review submit --year {year} --file <verdict.json> --commit --reason <reason>"


def _plan_command(year: int) -> str:
    # The author identity is the user's (or the authoring agent's) to fill; the placeholder rule refuses it unfilled.
    return (
        f"finance_cli tax review plan --year {year} --author-run <author run id> --author-provider <author provider> "
        "--author-model <author model id> --commit --reason <reason>"
    )


def _verify_command(year: int) -> str:
    return f"finance_cli tax entry verify --year {year} --readback <readback.json> --commit --reason <reason>"


def _packet_command(year: int) -> str:
    return f"finance_cli tax presend-packet --year {year} --commit --reason <reason>"


def _waive_command(item_id: str) -> str:
    return (
        f"finance_cli tax review disposition --item {item_id} --action waive --by user --user-ack '<user quote>' "
        f"--amendment-plan '{_WAIVER_PLAN_TEMPLATE}' --rationale '<why>' --commit --reason <reason>"
    )


def _fix_command(item_id: str) -> str:
    return f"finance_cli tax review disposition --item {item_id} --action fix --rationale '<what was fixed>' --commit --reason <reason>"


def _answer_command(item: Mapping[str, Any]) -> str:
    """Record the answer to a user question, or the user's explanation of an explainable finding."""
    if item.get("kind") == "user_question":
        return (
            f"finance_cli tax review disposition --item {item['id']} --action answered --evidence-ref <turn_or_message_id> "
            "--rationale '<answer>' --commit --reason <reason>"
        )
    return (
        f"finance_cli tax review disposition --item {item['id']} --action answered --evidence-ref <message id of the user's explanation> "
        "--rationale '<the user's explanation>' --commit --reason <reason>"
    )


# A state deadline the product does not check (D7 ``deadline_unchecked``): the user looks it up and says what they found.
_D7_UNCHECKED_RE = re.compile(r"^D7: \S+ filing deadline is not checked by the product")


def _explainable(item: Mapping[str, Any]) -> bool:
    """A non-blocking finding that asks for the user's statement rather than a fix: a D6 year-over-year change, a
    state deadline the product does not check (D7), or a reviewer finding whose recommended action is ``answer``.
    Recorded with ``--action answered``. A deterministic item clears the way its check says, whoever raised it, so
    it reads the same on every review of every version."""
    if item.get("kind") != "finding" or item.get("severity") == "blocker":
        return False
    check_id = str(item.get("check_id") or "")
    if _D_CHECK_RE.fullmatch(check_id):
        return check_id == "D6" or _D7_UNCHECKED_RE.match(str(item["summary"])) is not None
    return any(
        isinstance(entry, Mapping) and entry.get("kind") == "meta" and entry.get("recommended_action") == "answer"
        for entry in item.get("evidence") or []
    )


def _needs_reviewer_confirmation(item: Mapping[str, Any]) -> bool:
    """Marking this blocker ``fixed`` needs a later verdict that lists it in ``resolves`` (reviewer/advisor blockers)."""
    check_id = str(item.get("check_id") or "")
    return (
        _is_blocker_item(item)
        and _D_CHECK_RE.fullmatch(check_id) is None
        and (
            item.get("source") in {"reviewer", "advisor"}
            or item.get("kind") == "advisor_blocker"
            or item.get("review_id") is not None
            or re.fullmatch(r"A\d+", check_id) is not None
        )
    )


def _resolving_review(conn: sqlite3.Connection, item: Mapping[str, Any]) -> dict[str, Any] | None:
    """The latest verdict submitted after ``item`` was opened whose ``resolves`` names it (None: none does).

    Reviews that already had a verdict when the item was opened (``preexisting_review_ids``) and the
    review that opened it never count: only a later verdict can say it is fixed.
    """
    meta = next((entry for entry in item.get("evidence") or [] if isinstance(entry, Mapping) and entry.get("kind") == "meta"), {})
    preexisting = meta.get("preexisting_review_ids")
    excluded = {str(rid) for rid in preexisting} if isinstance(preexisting, list) else set()
    if item.get("review_id") is not None:
        excluded.add(str(item["review_id"]))
    for row in conn.execute(
        "SELECT * FROM tax_reviews WHERE year = ? AND verdict IS NOT NULL ORDER BY submitted_at DESC, rowid DESC",
        (item["year"],),
    ).fetchall():
        review = _row_dict(row)
        if str(review["id"]) in excluded:
            continue
        if not isinstance(preexisting, list) and str(review.get("submitted_at") or "") <= str(item.get("created_at") or ""):
            continue
        try:
            report = json.loads(review.get("report_json") or "{}")
        except ValueError:
            continue
        if any(isinstance(entry, Mapping) and entry.get("item_id") == item["id"] for entry in report.get("resolves") or []):
            return review
    return None


def _check_fix(check_id: str, ref: str, summary: str, year: int, record: Mapping[str, Any] | None) -> tuple[str, list[str]]:
    """How to clear one failing deterministic finding at its cause: ``(plain resolution, commands)``."""
    if check_id == "D1" and ref == "snapshot":
        return "Freeze the filing snapshot.", [f"finance_cli tax filing-export --year {year} --freeze"]
    if ref == "entry_verify" or (check_id == "D1" and ref == "snapshot_drift"):
        return "Verify the tax software's readback against the latest frozen snapshot.", [_verify_command(year)]
    if check_id in {"D2", "D3"}:
        return "Correct the entry in the tax software, capture a fresh readback and verify it again.", [_verify_command(year)]
    if check_id == "D4":
        return (
            "Record or verify the payment (tax payments add / tax payments verify) so it ties to a verified payment record.",
            [f"finance_cli tax payments list --year {year}"],
        )
    if check_id == "D5":
        return "Clear the readiness blocker or remove the duplicate expense entry.", [f"finance_cli tax readiness --year {year}"]
    if check_id == "D7":
        if ref.startswith("deadline_unchecked:"):
            state = ref.partition(":")[2]
            return (
                f"The product has no {state} deadline for {year}: look up the {state} due date on the {state} tax agency's website "
                "and file on time. It does not block the handoff, but it stays open until the user says what they found "
                "(recorded on its review item with --action answered).",
                [],
            )
        if "cannot be evaluated" in summary:
            return "Verify the deadline table for this year.", [f"finance_cli tax tables verify --year {year}"]
        return "A passed filing deadline cannot be fixed; only the user can waive it (filing late is the user's decision).", []
    if check_id == "D8":
        artifact = ref.partition(":")[2]
        captured = _captured_artifacts((record or {}).get("artifacts") or {}).get(artifact, (True, None))[0]
        if captured:
            return "Rebuild the pre-send packet from the latest verified readback.", [_packet_command(year)]
        return (
            f"Add it to the readback file as {_ARTIFACT_READBACK_FIELD[artifact]}; verify the readback again, "
            "then rebuild the pre-send packet.",
            [_verify_command(year), _packet_command(year)],
        )
    if check_id == "D9":
        return (
            "Submit the reviewer's verdict file naming author and reviewer (provider, model_id); the reviewer must run in a "
            "different session and, unless the review.require_distinct_model setting is off, on a different model.",
            [_submit_command(year)],
        )
    if check_id == "D6":
        return (
            "Explain or correct: if the change is real (for example wages one year and a first-year business the next), "
            "record the user's own explanation on its review item with --action answered (`tax review submit` opens one), or, "
            "as the alternative, the user waives it; if it is an error, correct the return and verify the readback again.",
            [_verify_command(year)],
        )
    return "Fix the cause and request a new review.", [_plan_command(year), _submit_command(year)]


def _item_resolution(
    item: Mapping[str, Any],
    year: int,
    record: Mapping[str, Any] | None,
    failing: Mapping[tuple[str, str], str],
    *,
    state_confirmation: str | None = None,
) -> tuple[str, list[str]]:
    """How to clear one open review item: ``(plain resolution, commands)``.

    ``failing`` maps ``(check_id, summary)`` of every still-failing deterministic finding to its ref;
    ``state_confirmation`` is the statement :func:`not_covered` asks of the user when no state checklist ships.
    """
    item_id = str(item["id"])
    if item.get("kind") == "user_question":
        return (
            "Ask the user, show the answer in the conversation, then record it with that message id.",
            [_answer_command(item)],
        )
    waive = _waive_command(item_id)
    if state_confirmation is not None and item.get("check_id") == "A5" and _NOT_PERFORMED_RE.match(str(item["summary"])):
        return (
            "No review checklist ships for this state, so check A5 cannot be performed; it is cleared only by the user's own "
            f"confirmation of the state return. The user says, in their own words: \"{state_confirmation}\" - record those words "
            "as the waiver's --user-ack.",
            [waive],
        )
    check_id = str(item.get("check_id") or "")
    if _explainable(item) and _D7_UNCHECKED_RE.match(str(item["summary"])):
        return (
            "The product does not check this state's due date: the user looks it up with the state tax agency and says what they "
            "found (record it with --action answered: the message id where they said it, and their words as the rationale).",
            [_answer_command(item)],
        )
    if _explainable(item):
        return (
            "Explain or correct: if the change is real, record the user's own explanation with --action answered (the message id "
            "where they gave it, and their words as the rationale), or, as the alternative, the user waives it (accepting it "
            "without an explanation); if it is an error, correct the return, verify the readback again, and mark it fixed.",
            [_answer_command(item), waive, _verify_command(year), _fix_command(item_id)],
        )
    if _D_CHECK_RE.fullmatch(check_id):
        ref = failing.get((check_id, str(item["summary"])))
        if ref is None:
            return "The check no longer fails; mark the item fixed.", [_fix_command(item_id)]
        resolution, steps = _check_fix(check_id, ref, str(item["summary"]), year, record)
        if not steps:
            return f"{resolution} Waive it with the user's own words and an amendment plan.", [waive]
        return f"{resolution} Then mark the item fixed, or the user waives it.", [*steps, _fix_command(item_id), waive]
    if _needs_reviewer_confirmation(item):
        return (
            "Fix the return, then request a new review: the item can be marked fixed only after a later verdict lists it "
            "in `resolves`; or the user waives it.",
            [_plan_command(year), _submit_command(year), _fix_command(item_id), waive],
        )
    return "Fix the return and mark the item fixed, or the user waives it.", [_fix_command(item_id), waive]


def _finding_resolution(
    check_id: str,
    finding: Mapping[str, Any],
    year: int,
    *,
    record: Mapping[str, Any] | None,
    review: Mapping[str, Any] | None,
    open_by_finding: Mapping[tuple[str, str], Mapping[str, Any]],
    failing: Mapping[tuple[str, str], str],
) -> tuple[str, list[str]]:
    """How to clear one blocking deterministic finding: through its open review item when one exists."""
    item = open_by_finding.get((check_id, str(finding["summary"])))
    if item is not None:
        resolution, steps = _item_resolution(item, year, record, failing)
        return f"Review item {item['id']}: {resolution}", steps
    resolution, steps = _check_fix(check_id, str(finding["ref"]), str(finding["summary"]), year, record)
    if steps:
        return f"{resolution}{'' if check_id == 'D6' else ' ' + _USER_WAIVER_NOTE}", steps
    # Waiver-only finding (a passed deadline): open the review item the waiver is recorded against.
    if review is None or review.get("verdict") is None:
        return (
            f"{resolution} Submitting the reviewer's verdict opens a review item for it; then waive that item "
            "(tax review disposition --item <item_id> --action waive --by user --user-ack ... --amendment-plan ...; "
            "`tax gate` prints the exact command).",
            [_submit_command(year)],
        )
    return (
        f"{resolution} Open a review item for it, then waive that item (`tax gate` prints the exact command).",
        [
            f"finance_cli tax review item-add --year {year} --source user --kind finding --severity {finding['severity']} "
            f"--check-id {check_id} --summary {shlex.quote(str(finding['summary']))} --commit --reason <reason>"
        ],
    )


def gate_blocker_lines(status: Mapping[str, Any]) -> list[str]:
    """Readable rendering of every gate blocker: what it is, what the gate requires, and how to clear it."""
    lines: list[str] = []
    for index, blocker in enumerate(status.get("blockers") or [], 1):
        gate, code = str(blocker["gate"]), str(blocker["code"])
        label = gate if code == gate else f"{gate}/{code}"
        lines.append(f"{index}. [{label}] {blocker['summary']}")
        lines.append(f"   Gate {gate} requires {_GATE_MEANING.get(gate, 'this condition')}.")
        if blocker.get("resolution"):
            lines.append(f"   To clear: {blocker['resolution']}")
        lines.extend(f"   Run: {step}" for step in blocker.get("next_steps") or [])
    return lines


def _blocker(blocker_id: str, code: str, gate: str, summary: str, resolution: str, steps: Sequence[str], **extra: Any) -> dict[str, Any]:
    return {
        "id": blocker_id,
        "code": code,
        "gate": gate,
        **extra,
        "summary": summary,
        "resolution": resolution,
        "next": steps[0] if steps else None,
        "next_steps": list(steps),
    }


def gate_status(
    conn: sqlite3.Connection,
    year: int | None = None,
    *,
    now: datetime | str | None = None,
    ack_deadline: bool = False,
) -> dict[str, Any]:
    """``can_hand_off = G0 and ... and G7`` recomputed from the DB on every call (never cached).

    Pure read: drift of the frozen snapshot hash, entry readback hash or payment rows after the
    review reports ``review_state = "STALE"`` with ``reviewed_snapshot_matches = False`` (the
    mutating handlers persist the flip).  ``ack_deadline`` is the handoff-time acknowledgement for
    the deadline buffer window (G6).
    """
    year = _resolve_year(year)
    review = _latest_review(conn, year)
    snapshot = _snapshot(conn, year)
    record = _latest_record(conn, ENTRY_VERIFY_OP, year)
    packet = _latest_record(conn, PRESEND_PACKET_OP, year)
    from . import tax_bridge  # noqa: PLC0415 - tax_bridge's verify reads this module back

    # The one answer to "does the frozen snapshot still match the books" (and whether it is the filed return).
    books = tax_bridge.snapshot_staleness(conn, year)
    drift = review_drift(conn, year, review, snapshot=snapshot, record=record, books=books)
    checks = run_deterministic_checks(
        conn,
        year,
        now=now,
        review=review,
        context={"snapshot": snapshot, "record": record, "packet": packet, "review": review, "drift": drift},
    )
    by_id = {check["id"]: check for check in checks}
    # What the user confirms in their own words for check A5 when no checklist ships for their state.
    confirmation = state_confirmation(conn, year)
    review_state = review["state"] if review is not None else None
    if review is not None and drift["stale"] and review_state in DRIFT_STATES | {"STALE"}:
        review_state = "STALE"
    verdict = review["verdict"] if review is not None else None
    reviewed_matches = bool(review is not None and review.get("snapshot_sha256") and not drift["stale"] and snapshot is not None)

    items = _year_items(conn, year)
    open_items_list = [item for item in items if item["status"] == "open"]
    blocker_statuses = [item["status"] for item in items if _is_blocker_item(item)]
    conditions: dict[str, bool] = {}
    conditions["G0"] = bool(
        review is not None
        and review_state in ACTIVE_REVIEW_STATES
        and reviewed_matches
        and all(_check_ok(by_id[check]) for check in _GATE_CHECKS["G0"])
    )
    # Before a handoff, books changed after the freeze mean the snapshot's figures no longer match them.
    books_stale = books["status"] == "stale"
    if books_stale:
        conditions["G0"] = False
    conditions["G1"] = bool(
        review is not None
        and (
            verdict == "GO"
            or (
                verdict == "GO_WITH_CONDITIONS"
                and all(status != "open" for status in blocker_statuses)
            )
            or (
                verdict == "NO_GO"
                and bool(blocker_statuses)
                and all(status != "open" for status in blocker_statuses)
            )
        )
    )
    for gate, check_ids in _GATE_CHECKS.items():
        if gate == "G0":
            continue
        conditions[gate] = all(_check_ok(by_id[check]) for check in check_ids)

    deadline: dict[str, Any]
    try:
        deadline = compute_deadline(conn, year, jurisdiction="federal", now=now)
    except ValidationError as exc:
        deadline = {"status": "unverified", "error_code": exc.error_code, "message": exc.user_message, "ack_required": False, "minutes_remaining": None, "tz": None, "local_now": None}
    ack_needed = any(
        _deadline_ack_required(conn, year, jurisdiction, now) for jurisdiction in _deadline_jurisdictions(conn, year)
    )
    conditions["G6"] = bool(conditions["G6"] and (not ack_needed or ack_deadline))
    conditions = {gate: bool(conditions[gate]) for gate in ("G0", "G1", "G2", "G3", "G4", "G5", "G6", "G7")}
    can_hand_off = all(conditions.values())

    failing = {
        (check["id"], str(finding["summary"])): str(finding["ref"])
        for check in checks
        if check["status"] == "fail"
        for finding in check["findings"]
        if not finding["waived"]
    }
    open_blocker_items = [item for item in open_items_list if _is_blocker_item(item)]
    item_resolutions = {item["id"]: _item_resolution(item, year, record, failing, state_confirmation=confirmation) for item in open_blocker_items}
    open_by_finding = {(str(item["check_id"]), str(item["summary"])): item for item in open_items_list if item.get("check_id")}

    blockers: list[dict[str, Any]] = []
    if books_stale:
        blockers.append(_blocker(
            "books_changed", "D12", "G0",
            "The books changed after the freeze: " + "; ".join(change["summary"] for change in books["changes"])
            + "; freeze again and request a new review.",
            "The frozen snapshot no longer matches the books, so the return would not match them: freeze a new snapshot, "
            "verify the tax software's readback against it, and request a new review.",
            [f"finance_cli tax filing-export --year {year} --freeze", _verify_command(year), _plan_command(year), _submit_command(year)],
        ))
    stale_reasons = [reason for reason in drift["reasons"] if reason != "books_changed"]
    if review is None:
        blockers.append(_blocker(
            "review_missing", "G0", "G0", "No return review has been recorded.",
            "Request a review of the frozen snapshot, then submit the reviewer's verdict file.",
            [_plan_command(year), _submit_command(year)],
        ))
    elif not conditions["G0"] and drift["stale"]:
        if stale_reasons:
            blockers.append(_blocker(
                f"review:{review['id']}", "D12", "G0", "The review is STALE (" + ", ".join(stale_reasons) + ").",
                "The return changed after the review; request a new review and submit a verdict for the current snapshot.",
                [_plan_command(year), _submit_command(year)],
            ))
    elif not conditions["G0"] and review_state not in ACTIVE_REVIEW_STATES:
        blockers.append(_blocker(
            f"review:{review['id']}", "G0", "G0", f"The review is {review_state}; submit a verdict.",
            "Submit the reviewer's verdict file (verdict.schema.json) for the current snapshot.",
            [_submit_command(year)],
        ))
    if review is not None and not conditions["G1"]:
        if verdict is None:
            resolution, steps = "No reviewer verdict has been submitted yet; submit one.", [_submit_command(year)]
        elif not open_blocker_items and verdict == "NO_GO":
            resolution = "A NO_GO verdict with no blocker items cannot pass; fix the return, request a new review and submit its verdict."
            steps = [_plan_command(year), _submit_command(year)]
        else:
            resolution = "Every open blocker item must be fixed or waived by the user (each is listed with its commands)."
            steps = list(dict.fromkeys(item_resolutions[item["id"]][1][0] for item in open_blocker_items))
        blockers.append(_blocker(
            f"verdict:{review['id']}", "G1", "G1", f"Reviewer verdict is {verdict}.", resolution, steps,
            lapsed=LAPSED_LABEL if open_blocker_items and all(item.get("lapsed") for item in open_blocker_items) else None,
        ))
    for item in open_blocker_items:
        resolution, steps = item_resolutions[item["id"]]
        blockers.append(_blocker(
            item["id"], item.get("check_id") or item["kind"], "G2",
            f"{item['summary']} ({item['lapsed']})" if item.get("lapsed") else item["summary"], resolution, steps,
            item_id=item["id"], kind=item["kind"], severity=item["severity"], lapsed=item.get("lapsed"),
        ))
    # The filed return is not re-gated (see :func:`filed_handoff`): what the deterministic checks find in the
    # books after the handoff belongs to a new or amended filing, and is reported by `since_filing`. A review
    # requested after the handoff is gated in full.
    handoff = filed_handoff(conn, year)
    regate = handoff is None or handoff["later_review"] is not None
    check_blockers: list[dict[str, Any]] = []
    for gate, check_ids in _GATE_CHECKS.items():
        for check_id in check_ids:
            check = by_id[check_id]
            # D10/D11 are the open items above; D12 is the review_missing / STALE blocker.
            if check_id in _ITEMLESS_CHECKS or check["status"] != "fail" or not check["blocking"]:
                continue
            for finding in check["findings"]:
                if finding["severity"] == "blocker" and not finding["waived"]:
                    resolution, steps = _finding_resolution(
                        check_id, finding, year, record=record, review=review, open_by_finding=open_by_finding, failing=failing
                    )
                    check_blockers.append(_blocker(
                        f"{check_id}:{finding['ref']}", check_id, gate, finding["summary"], resolution, steps, severity="blocker",
                        lapsed=(open_by_finding.get((check_id, str(finding["summary"]))) or {}).get("lapsed"),
                    ))
    if ack_needed and not ack_deadline:
        check_blockers.append(_blocker(
            "deadline_ack", "G6", "G6", "The deadline is inside the acknowledgement window.",
            "Hand off with --ack-deadline to acknowledge how little time is left.",
            [f"finance_cli tax handoff --year {year} --gate send --ack-deadline --commit --reason <reason>"],
        ))
    if regate:
        blockers.extend(check_blockers)
    # Open items and findings that do not block the handoff still need the user's attention; the
    # gate and the handoff message both list them.
    non_blocking: list[dict[str, Any]] = []
    for item in open_items_list:
        if not _is_blocker_item(item):
            resolution, steps = _item_resolution(item, year, record, failing, state_confirmation=confirmation)
            non_blocking.append({
                "item_id": item["id"],
                "check_id": item.get("check_id"),
                "severity": item["severity"],
                "summary": f"{item['summary']} ({item['lapsed']})" if item.get("lapsed") else item["summary"],
                "resolution": resolution,
                "next_steps": steps,
            })
    for check in checks:
        if not regate or check["id"] in _ITEMLESS_CHECKS or check["status"] != "fail":
            continue
        for finding in check["findings"]:
            if finding["severity"] == "blocker" or finding["waived"] or (check["id"], str(finding["summary"])) in open_by_finding:
                continue
            resolution, steps = _finding_resolution(
                check["id"], finding, year, record=record, review=review, open_by_finding=open_by_finding, failing=failing
            )
            non_blocking.append({"item_id": None, "check_id": check["id"], "severity": finding["severity"], "summary": finding["summary"], "resolution": resolution, "next_steps": steps})
    since_filing = books["since_filing"] if handoff is not None else None
    # A new freeze on a handed-off year starts a new filing; the earlier handoff is still a fact to report.
    earlier = last_handoff(conn, year) if handoff is None else None
    earlier_handoff = earlier if earlier is not None and not earlier["current"] else None
    # After the handoff for the current version was issued, decisions it rested on that were made for an
    # earlier version are information (see :func:`_year_items`); a new handoff needs them decided again.
    rested_on_lapsed: list[dict[str, Any]] = []
    lapsed_blockers: list[dict[str, Any]] = []
    for item in items:
        if not item.get("rested_on_by_handoff"):
            continue
        rested_on_lapsed.append({
            "item_id": item["id"],
            "severity": item["severity"],
            "summary": item["summary"],
            "recorded_status": item["status"],
            "decided_for_snapshot": item.get("decided_for_snapshot"),
        })
        lapsed_blockers.append(_blocker(
            item["id"], item.get("check_id") or item["kind"], "G2", f"{item['summary']} ({item['rested_on_by_handoff']})",
            "The earlier handoff rested on this decision, made for an earlier version; the user decides again before a new handoff.",
            [_waive_command(item["id"])] if item["status"] == "waived" else _item_resolution(item, year, record, failing, state_confirmation=confirmation)[1],
            item_id=item["id"], kind=item["kind"], severity=item["severity"], lapsed=item["rested_on_by_handoff"],
        ))
    if lapsed_blockers:
        can_hand_off = False
    if handoff is not None:
        status = "handed_off"
    elif not can_hand_off:
        status = "open"
    elif any(item["status"] == "waived" for item in items):
        status = "waived"
    else:
        status = "go"
    d9 = by_id["D9"]
    distinctness = (review or {}).get("distinctness") or d9.get("distinctness")
    return {
        "status": status,
        "can_hand_off": can_hand_off,
        "year": year,
        "review_id": review["id"] if review is not None else None,
        "review_state": review_state,
        "verdict": verdict,
        "snapshot_id": review.get("snapshot_id") if review is not None else (snapshot["id"] if snapshot else None),
        "snapshot_sha256": review.get("snapshot_sha256") if review is not None else (snapshot["sha256"] if snapshot else None),
        "current_snapshot_sha256": snapshot["sha256"] if snapshot else None,
        "reviewed_snapshot_matches": reviewed_matches,
        "reviewer_verdict": review_version(review, snapshot),
        "stale_reasons": drift["reasons"],
        "distinctness": distinctness,
        "same_provider_disclosure": bool(d9.get("same_provider_disclosure")),
        "conditions": conditions,
        "blockers": blockers,
        "open_items": open_items_list,
        "non_blocking": non_blocking,
        "waivers": current_waivers(conn, year),
        "explanations": current_explanations(conn, year),
        "verification_scope": verification_scope(conn, year, record),
        "handoff": handoff,
        "since_filing": since_filing,
        "earlier_handoff": earlier_handoff,
        "handoff_rested_on_lapsed": rested_on_lapsed,
        # Blockers from lapsed decisions after the handoff: information on the gate; a new handoff needs them cleared.
        "lapsed_blockers": lapsed_blockers,
        # Deterministic-check blockers the filed return is not re-gated on; a new handoff needs them cleared.
        "after_filing_blockers": [] if regate else check_blockers,
        "superseded_items": [
            {"item_id": item["id"], "summary": item["summary"], "recorded_status": item["recorded_status"], "superseded_by": item["superseded_by"]}
            for item in items
            if item["status"] == "superseded"
        ],
        "checks": [
            {"id": check["id"], "status": check["status"], "blocking": check["blocking"], "waived": check["waived"]}
            for check in checks
        ],
        "deadline": deadline,
        "ack_deadline": bool(ack_deadline),
    }


def _deadline_ack_required(conn: sqlite3.Connection, year: int, jurisdiction: str, now: Any) -> bool:
    try:
        return bool(compute_deadline(conn, year, jurisdiction=jurisdiction, now=now)["ack_required"])
    except ValidationError:
        return False


def _stale_updates(conn: sqlite3.Connection, year: int, applied: list[dict[str, Any]]) -> list[str]:
    """Persist the STALE flip for a drifted latest review (called inside mutating commits)."""
    review = _latest_review(conn, year)
    # A handed-off review is the record of what was filed (:func:`last_handoff`): it never turns STALE; a new
    # freeze starts a new filing with its own review instead.
    if review is None or review["state"] not in DRIFT_STATES or review["state"] == "HANDED_OFF":
        return []
    drift = review_drift(
        conn, year, review, snapshot=_snapshot(conn, year, with_payload=False), record=_latest_record(conn, ENTRY_VERIFY_OP, year)
    )
    if not drift["stale"]:
        return []
    _update_row(conn, "tax_reviews", review["id"], {"state": "STALE"}, applied)
    return [review["id"]]


# ---------------------------------------------------------------------------
# Explainer / presend packet / handoff message (W15)
# ---------------------------------------------------------------------------

# Waterfall steps; each is labeled from the year's Schedule C line map.
_PROFIT_LINES: tuple[str, ...] = ("1", "2", "4", "7", "28", "29", "30", "31")
_FILING_STATUS_NAMES = {
    "single": "single",
    "mfj": "married_filing_jointly",
    "mfs": "married_filing_separately",
    "hoh": "head_of_household",
    "qss": "single",
}


def _unavailable(reason: str) -> dict[str, Any]:
    return {"status": "unavailable", "reason": reason}


def _estimates(conn: sqlite3.Connection, year: int, net_profit_cents: int | None) -> dict[str, Any]:
    """SE tax shown as an estimate only (the filing software computes the real figure)."""
    se: dict[str, Any] = {"mode": "estimate", "label": "Self-employment tax (estimate; the filing software computes the real figure)", "amount_cents": None, "basis": "Schedule C net profit"}
    if net_profit_cents is None:
        return {"se_tax": {**se, "status": "unavailable", "reason": "no frozen Schedule C net profit"}}
    try:
        from .commands import biz_cmd  # noqa: PLC0415 - heavy, only for the estimate

        se_result = biz_cmd._compute_se_tax(int(net_profit_cents), tax_profile.get_tax_config(conn, year), year)  # noqa: SLF001
        se = {**se, "amount_cents": int(se_result["total_se_cents"]), "deductible_half_cents": int(se_result["deductible_half_cents"])}
    except Exception as exc:  # noqa: BLE001 - estimates are best-effort
        se = {**se, "status": "unavailable", "reason": f"{type(exc).__name__}: {exc}"}
    return {"se_tax": se}


# The QBI deduction is not estimated: its taxable-income cap needs the whole return (every income, adjustment and
# deduction), which the product does not compute, so a figure here would differ from the software's real one.
_QBI_DEDUCTION: dict[str, str] = {
    "computed_by": "tax_software",
    "form": "Form 8995 (Form 8995-A above the taxable-income threshold)",
    "summary": (
        "QBI deduction: your tax software computes it on Form 8995 (Form 8995-A above the taxable-income threshold): "
        "20% of qualified business income (Schedule C net profit less the deductible half of self-employment tax, the "
        "self-employed health insurance deduction and self-employed retirement contributions), capped at 20% of "
        "taxable income before the deduction. Use the software's figure; this packet does not estimate it, because the "
        "cap depends on income and deductions the product does not compute."
    ),
}


def build_explainer(conn: sqlite3.Connection, year: int | None = None, *, snapshot: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """``explainer.json``: profit waterfall, labeled estimates, where the QBI deduction comes from, carryforwards,
    home-office comparison."""
    year = _resolve_year(year)
    if snapshot is None:
        snapshot = _snapshot(conn, year)
    amounts: dict[str, int] = {}
    if snapshot is not None and snapshot.get("payload"):
        for entry in snapshot["payload"].get("entry_payload") or []:
            if entry.get("kind") == "amount" and "amount_cents" in entry:
                amounts[str(entry["entry_key"])] = int(entry["amount_cents"])
    present = [number for number in _PROFIT_LINES if f"schedule_c.line_{number}" in amounts]
    labels = load_year(year).schedule_c_lines if present else {}
    steps = [
        {"line": f"schedule_c.line_{number}", "label": labels[number], "amount_cents": amounts[f"schedule_c.line_{number}"]}
        for number in present
    ]
    waterfall = {
        "status": "ok" if steps else "unavailable",
        "steps": steps,
        "net_profit_cents": amounts.get("schedule_c.line_31"),
    }
    if not steps:
        waterfall["reason"] = "no frozen snapshot with Schedule C lines"
    try:
        from . import tax_prior_year  # noqa: PLC0415

        carryforwards = [
            {key: item.get(key) for key in ("item", "jurisdiction", "from_tax_year", "amount_cents", "evidence_class", "included_in_filing")}
            for item in tax_prior_year.list_live_carryforwards(conn, year)
        ]
    except Exception as exc:  # noqa: BLE001
        carryforwards = []
        carry_status: dict[str, Any] = _unavailable(f"{type(exc).__name__}: {exc}")
    else:
        carry_status = {"status": "ok"}
    try:
        from . import home_office_tracking  # noqa: PLC0415

        compare = getattr(home_office_tracking, "compare_home_office_methods", None) or home_office_tracking.compare_home_office
        home_office = {"status": "ok", **json.loads(json.dumps(compare(conn, year=year)["data"], default=str))}
    except Exception as exc:  # noqa: BLE001
        home_office = _unavailable(f"{type(exc).__name__}: {exc}")
    return {
        "schema_version": 1,
        "year": year,
        "snapshot_sha256": snapshot["sha256"] if snapshot else None,
        "profit_waterfall": waterfall,
        "estimates": _estimates(conn, year, waterfall["net_profit_cents"]),
        "qbi_deduction": dict(_QBI_DEDUCTION),
        "carryforwards": {**carry_status, "items": carryforwards},
        "home_office_comparison": home_office,
    }


def _summary_present(titles: Sequence[str], needle: str) -> bool:
    return any(needle in _norm_text(title) for title in titles)


# Where each readback-captured pre-send artifact lives in the entry_readback file: the exact JSON
# shape the readback needs (refusals and previews print it verbatim).
_ARTIFACT_READBACK_FIELD: dict[str, str] = {
    "diagnostics": '"diagnostics": [{"page_title": "<diagnostics page title>"}] (a non-empty array of objects, one per diagnostics page)',
    "federal_summary": (
        '"summaries": [{"page_title": "Federal Tax Summary"}] (an object in "summaries" whose "page_title" contains '
        '"Federal Tax Summary"; other keys such as "title" are not read)'
    ),
    "state_summary": (
        '"summaries": [{"page_title": "California Tax Summary"}] (an object in "summaries" whose "page_title" contains '
        '"Tax Summary" and not "Federal", named for your state; a page without a "page_title" counts for nothing)'
    ),
    "worksheets": '"worksheets": [{"page_title": "<worksheet page title>"}] (a non-empty array of objects: carryforward / NOL / Form 8829 worksheet pages)',
    "printed_return": '"printed_return": {"path": "<printed return PDF>", "sha256": "<64 hex characters>"}',
}


def _captured_artifacts(captured: Mapping[str, Any]) -> dict[str, tuple[bool, str | None]]:
    """``artifact id -> (present, sha256)`` for the artifacts a verified readback captured."""
    titles = captured.get("summary_titles") or []
    state_titles = [title for title in titles if "tax summary" in _norm_text(title) and "federal" not in _norm_text(title)]
    return {
        "diagnostics": (int(captured.get("diagnostics") or 0) > 0, None),
        "federal_summary": (_summary_present(titles, "federal tax summary"), None),
        "state_summary": (bool(state_titles), None),
        "worksheets": (int(captured.get("worksheets") or 0) > 0, None),
        "printed_return": (bool(captured.get("printed_return_sha256")), captured.get("printed_return_sha256")),
    }


def _summary_captures(captured: Mapping[str, Any]) -> dict[str, str]:
    """What the readback actually captured for each summary artifact: text and/or screenshot, per matched page."""
    pages = captured.get("summary_pages")
    if not isinstance(pages, list):
        return {"federal_summary": "not recorded by this readback", "state_summary": "not recorded by this readback"}

    def describe(matched: list[Mapping[str, Any]]) -> str:
        if not matched:
            return "not captured"
        text = any(page.get("text") for page in matched)
        shot = any(page.get("screenshot") for page in matched)
        return "text and screenshot" if text and shot else "text only (no screenshot)" if text else "screenshot only (no text)" if shot else "page title only"

    federal = [page for page in pages if "federal tax summary" in _norm_text(page.get("page_title"))]
    state = [page for page in pages if "tax summary" in _norm_text(page.get("page_title")) and "federal" not in _norm_text(page.get("page_title"))]
    return {"federal_summary": describe(federal), "state_summary": describe(state)}


# Return amounts no deterministic check computes or ties; each moves to "verified" only when a
# software total or matched entry key covering it was actually read back and tied.
_UNVERIFIED_TOPICS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("federal adjusted gross income (AGI), taxable income and total tax", ("agi", "adjusted_gross", "taxable_income", "total_tax")),
    ("credits and eligibility for them (e.g. the earned income credit)", ("credit", "eic", "eitc")),
    ("the refund or balance due", ("refund", "balance_due", "amount_owed", "amount_you_owe")),
)


def verification_scope(conn: sqlite3.Connection, year: int, record: Mapping[str, Any] | None) -> dict[str, Any]:
    """What the product's deterministic checks verified for this return, and what they did not.

    The single owner of the scope statement shown by the packet, ``tax entry verify``, the gate,
    the handoff message and the reviewer work order.  Field presence is never reported as content.
    """
    verify = (record or {}).get("verify") or {}
    counts = verify.get("counts") or {}
    matched_keys = [str(key) for key in verify.get("matched_keys") or []]
    tied = [str(item["entry_key"]) for item in (verify.get("totals") or {}).get("checked") or []]
    verified: list[str] = []
    if record is None:
        verified.append("nothing yet: no entry readback has been verified")
    else:
        groups: dict[str, int] = {}
        for key in matched_keys:
            prefix = key.split(".")[0]
            groups[prefix] = groups.get(prefix, 0) + 1
        grouped = ", ".join(f"{prefix} ({count})" for prefix, count in groups.items()) or (
            "the matched keys were not recorded by this readback; run `tax entry verify` again to list them" if counts.get("matched") else "none"
        )
        verified.append(
            f"{counts.get('matched', 0)} of {counts.get('expected', 0)} entry keys read back from the tax software match the frozen payload: {grouped}"
        )
        verified.append(f"software totals tied to the payload: {', '.join(tied) if tied else 'none'}")
        verified.append(f"{len(record.get('payments') or [])} readback payment(s) checked against recorded tax payments")
        present = [name for name, (ok, _digest) in _captured_artifacts(record.get("artifacts") or {}).items() if ok]
        verified.append(
            f"artifact fields present in the readback: {', '.join(present) or 'none'} (field presence only; their contents are not checked)"
        )
    covered = [key.lower() for key in [*matched_keys, *tied]]
    not_verified = [topic for topic, needles in _UNVERIFIED_TOPICS if not any(needle in key for key in covered for needle in needles)]
    not_verified.append("the printed return's contents (only its sha256 is recorded)")
    state = _return_state(conn, year)
    if state:
        if load_state_checklist(state) is None:
            not_verified.append(f"the {state} state return (no {state} state checklist ships; no product check reviews it)")
        else:
            not_verified.append(f"the {state} state return amounts (only the reviewer's {state} state checklist covers it)")
    return {
        "verified": verified,
        "not_verified": not_verified,
        "not_covered": not_covered(conn, year),
        "statement": "Product checks show that the keys listed as verified match what was frozen; they do not verify the finished return.",
    }


def verification_scope_lines(scope: Mapping[str, Any]) -> list[str]:
    return [
        scope["statement"],
        "Verified by the product:",
        *(f"  - {line}" for line in scope["verified"]),
        "NOT verified by the product (a reviewer or the user must check these):",
        *(f"  - {line}" for line in scope["not_verified"]),
        *not_covered_lines(scope["not_covered"]),
    ]


def _return_state(conn: sqlite3.Connection, year: int) -> str:
    return (_text(_live_fact_value(conn, year, "identity.state")) or "").upper().removeprefix("US-").split("-")[0]


def state_confirmation(conn: sqlite3.Connection, year: int) -> str | None:
    """What the user confirms, in their own words, to clear check A5 when no checklist ships for their state."""
    state = _return_state(conn, year)
    if not state or load_state_checklist(state) is not None:
        return None
    snapshot = _snapshot(conn, year, with_payload=False)
    version = f"snapshot {snapshot['id']} (version {snapshot['version']})" if snapshot else "the snapshot I am about to file"
    return f"I reviewed this {state} state return, {version}, myself, and I accept it as it will be filed."


def not_covered(conn: sqlite3.Connection, year: int) -> list[dict[str, Any]]:
    """The single list of what this product does not cover for THIS return, from its books and intake answers.

    Information only (decisions index TAX-PRODUCT-VERIFIES-SCHEDULE-C-ONLY): nothing here blocks or refuses.
    Each entry says what the product does not do (``summary``) and what the user does about it (``action``).
    Shown by readiness, the freeze, the pre-send packet, the review work order and the handoff message.
    """
    items: list[dict[str, Any]] = []
    method = _text(_live_fact_value(conn, year, "home_office.method"))
    if method == "simplified":
        try:
            deadline = compute_deadline(conn, year, jurisdiction="federal")
        except ValidationError:
            deadline = None
        if deadline is not None and deadline.get("status") == "past_deadline":
            items.append({
                "id": "home_office_simplified_late",
                "summary": (
                    "Home office, simplified method, on a late original return: the simplified method can be elected only on a "
                    f"timely filed original return (Rev. Proc. 2013-13 sec. 4.03), and the federal due date ({deadline['due_display']}) "
                    "has passed; the export still carries the simplified line 30 amount."
                ),
                "action": (
                    "You decide between the actual-expense method (Form 8829, which this product does not produce; "
                    f"`finance_cli tax home-office compare --year {year}` shows its amount) and taking no home-office deduction; "
                    "record your choice as your home_office.method answer and freeze again."
                ),
            })
    if method == "actual":
        items.append({
            "id": "home_office_form_8829",
            "summary": "Home office, actual-expense method: the export carries the Schedule C line 30 amount only; this product does not produce Form 8829.",
            "action": "Complete Form 8829 in your tax software from your home's expenses and square footage, and check it gives the same line 30 amount.",
        })
    equipment = conn.execute(
        """
        SELECT t.id, t.date, t.description, t.amount_cents, t.split_pct, p.amount_cents AS parent_amount_cents
          FROM transactions t
          JOIN schedule_c_map m ON m.category_id = t.category_id AND m.tax_year = ?
          LEFT JOIN transactions p ON p.id = t.parent_transaction_id
         WHERE m.line_number = '13' AND t.is_active = 1 AND t.use_type = 'Business' AND t.date BETWEEN ? AND ?
         ORDER BY t.date, t.id
        """,
        (year, f"{year}-01-01", f"{year}-12-31"),
    ).fetchall()
    if equipment:
        rows = []
        for row in equipment:
            cost = abs(int(row["parent_amount_cents"] if row["parent_amount_cents"] is not None else row["amount_cents"]))
            share = f"{float(row['split_pct']) * 100:g}%" if row["split_pct"] is not None else "100%"
            rows.append(f"{row['date']} {row['description']} cost {_dollars(cost)}, business share {share} ({row['id']})")
        items.append({
            "id": "equipment_depreciation",
            "summary": (
                f"Equipment on Schedule C line 13 ({len(rows)} row(s): {'; '.join(rows)}): the export carries the line 13 total only - "
                "no Form 4562, no asset schedule, no section 179 / bonus depreciation / de minimis safe harbor election, and no state conformity."
            ),
            "action": (
                "Enter each asset in your tax software: what it is, its cost, its business-use share and the date you placed it in "
                "service; choose the election there and check the state treatment."
            ),
        })
    state = _return_state(conn, year)
    if state:
        confirmation = state_confirmation(conn, year)
        items.append({
            "id": "state_return",
            "summary": (
                f"{state} state return: this product computes no {state} tax, no {state} penalties or interest, no {state} adjustments "
                f"(for example Schedule CA or state depreciation differences) and does not check the {state} due date."
                + (f" No {state} review checklist ships, so required review check A5 can be cleared only by your own confirmation." if confirmation else "")
            ),
            "action": (
                f"Prepare and check the {state} return in your tax software, including its adjustments, and look up the {state} due date; "
                f"if it is filed or paid late, the {state} agency bills any penalty and interest, which this product does not estimate."
                + (f" Then confirm it in your own words, for example: \"{confirmation}\"" if confirmation else "")
            ),
            **({"user_statement": confirmation} if confirmation else {}),
        })
        if _live_fact_value(conn, year, "business.payments_requiring_1099") is True:
            items.append({
                "id": "state_contractor_reporting",
                "summary": (
                    "California independent-contractor reporting to the EDD (form DE 542) is not checked."
                    if state == "CA"
                    else f"{state} reporting of payments to contractors (state information returns or contractor reporting) is not checked."
                ),
                "action": (
                    "Confirm with the EDD that a DE 542 was filed for each independent contractor you paid $600 or more, and file any that are missing."
                    if state == "CA"
                    else f"Check {state}'s rules for reporting contractor payments and file what it requires."
                ),
            })
    return items


def not_covered_lines(items: Sequence[Mapping[str, Any]]) -> list[str]:
    """Readable lines for :func:`not_covered`: what the product does not cover here, and what the user does."""
    if not items:
        return []
    return [
        "Not covered by this product for this return (information; nothing here blocks):",
        *(f"  - {item['summary']} What you do: {item['action']}" for item in items),
    ]


def build_presend_packet(conn: sqlite3.Connection, year: int | None = None, *, record: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Pre-send packet manifest plus ``explainer.json`` (deterministic; read-only)."""
    year = _resolve_year(year)
    checklist = load_review_checklist()
    snapshot = _snapshot(conn, year)
    if record is None:
        record = _latest_record(conn, ENTRY_VERIFY_OP, year)
    explainer = build_explainer(conn, year, snapshot=snapshot)
    explainer_sha = _fingerprint(explainer)
    state = (_text(_live_fact_value(conn, year, "identity.state")) or "").upper()
    present = {
        **_captured_artifacts((record or {}).get("artifacts") or {}),
        "explainer": (True, _norm_sha(explainer_sha)),
    }
    captures = _summary_captures((record or {}).get("artifacts") or {}) if record else {}
    artifacts: dict[str, Any] = {}
    for required in checklist["required_artifacts"]:
        is_present, digest = present.get(required["id"], (False, None))
        artifacts[required["id"]] = {
            "title": required["title"],
            "severity": required["severity"],
            "required": required["id"] != "state_summary" or bool(state),
            "present": bool(is_present),
            "sha256": digest,
            **({"captured_as": captures[required["id"]]} if required["id"] in captures else {}),
        }
    payments = tie_readback_payments(conn, year, (record or {}).get("payments") or []) if record else None
    review = _latest_review(conn, year)
    effective = {item["id"]: item for item in _year_items(conn, year)}
    history = _waiver_history(conn, year)
    superseded = {entry["id"]: entry for item in history.values() for entry in item["superseded"]}
    dispositions = []
    latest_for_item: dict[str, int] = {}
    for row in conn.execute(
        """
        SELECT d.id, d.item_id, d.action, d.by_actor, d.user_ack, d.rationale, d.evidence_ref, d.created_at
          FROM tax_review_dispositions d JOIN tax_review_items i ON i.id = d.item_id
         WHERE i.year = ? ORDER BY d.created_at ASC, d.rowid ASC
        """,
        (year,),
    ).fetchall():
        latest_for_item[row["item_id"]] = len(dispositions)
        replaced = superseded.get(row["id"])
        dispositions.append({
            **_row_dict(row),
            "lapsed": None,
            "superseded_by": replaced["superseded_by"] if replaced else None,
            "superseded_at": replaced["superseded_at"] if replaced else None,
        })
    for item_id, index in latest_for_item.items():
        dispositions[index]["lapsed"] = effective[item_id].get("lapsed")
    lapsed = [
        {"item_id": item["id"], "severity": item["severity"], "summary": item["summary"], "lapsed": item["lapsed"]}
        for item in effective.values()
        if item.get("lapsed")
    ]
    waivers = current_waivers(conn, year, history=history)
    try:
        deadline: Any = compute_deadline(conn, year, jurisdiction="federal")
    except ValidationError as exc:
        deadline = {"status": "unavailable", "error_code": exc.error_code, "message": exc.user_message}
    verify = (record or {}).get("verify") or {}
    manifest = {
        "schema_version": 1,
        "year": year,
        "snapshot": {"id": snapshot["id"], "sha256": snapshot["sha256"]} if snapshot else None,
        "entry_readback_sha256": (record or {}).get("readback_sha256"),
        "entry_verify": {"ready": bool((record or {}).get("verify_ready")), "counts": verify.get("counts")} if record else None,
        "artifacts": artifacts,
        "totals_tie_table": (verify.get("totals") or {}).get("checked") if record else None,
        "payments_tie_table": payments["rows"] if payments else None,
        "reviewer_verdict": review_version(review, snapshot),
        "decisions_needing_fresh_decision": lapsed,
        "handoff_rested_on_lapsed": [
            {"item_id": item["id"], "severity": item["severity"], "summary": item["summary"], "recorded_status": item["status"], "decided_for_snapshot": item["decided_for_snapshot"]}
            for item in effective.values()
            if item.get("rested_on_by_handoff")
        ],
        "dispositions": dispositions,
        "deadline": deadline,
        "explainer_sha256": explainer_sha,
        "artifact_fields_present": all(item["present"] for item in artifacts.values() if item["required"]),
        "missing_artifact_fields": sorted(name for name, item in artifacts.items() if item["required"] and not item["present"]),
        "verification_scope": verification_scope(conn, year, record),
        "waivers": waivers,
        "explanations": current_explanations(conn, year),
    }
    return {"manifest": manifest, "explainer": explainer}


def _waiver_history(conn: sqlite3.Connection, year: int) -> dict[str, dict[str, Any]]:
    """``item_id -> {"current", "superseded"}`` for every item waived in ``year`` (append-only record).

    The latest waive disposition of an item is its current statement; each earlier one is superseded,
    with ``superseded_by`` (the disposition that replaced it), ``superseded_at`` (when) and ``how``:
    ``restated`` (the user corrected their words for the same version and severity), ``decided_again``
    (a fresh decision for a newer version; ``earlier_snapshot`` names the version the earlier one was
    for) or ``decided_again_severity`` (a fresh decision after the item was escalated; ``earlier_severity``
    and ``later_severity`` name both).
    """
    current_facts = _current_facts(conn, year)
    history: dict[str, dict[str, Any]] = {}
    for row in conn.execute(
        """
        SELECT d.id, d.item_id, d.user_ack, d.amendment_plan_json, d.rationale, d.created_at, i.summary, i.check_id,
               i.year, i.review_id
          FROM tax_review_dispositions d JOIN tax_review_items i ON i.id = d.item_id
         WHERE i.year = ? AND d.action = 'waive'
         ORDER BY d.created_at ASC, d.rowid ASC
        """,
        (year,),
    ).fetchall():
        _in_flight, decided_on, _created = _disposition_decided_on(conn, row["id"])
        decision = {
            **_row_dict(row),
            "facts": _disposition_facts(conn, row["id"], {"id": row["item_id"], "year": row["year"], "review_id": row["review_id"]}, current_facts),
            "severity": (decided_on or {}).get("severity"),
        }
        entry = history.setdefault(row["item_id"], {"current": None, "superseded": []})
        earlier = entry["current"]
        if earlier is not None:
            if earlier["facts"] != decision["facts"]:
                how = "decided_again"
            elif earlier["severity"] and decision["severity"] and earlier["severity"] != decision["severity"]:
                how = "decided_again_severity"
            else:
                how = "restated"
            entry["superseded"].append(
                {
                    **earlier,
                    "superseded_by": row["id"],
                    "superseded_at": row["created_at"],
                    "how": how,
                    "earlier_snapshot": _snapshot_label(conn, year, earlier["facts"][0] if earlier["facts"] else None),
                    "earlier_severity": earlier["severity"],
                    "later_severity": decision["severity"],
                }
            )
        entry["current"] = decision
    return history


def current_waivers(conn: sqlite3.Connection, year: int, *, history: Mapping[str, Mapping[str, Any]] | None = None) -> list[dict[str, Any]]:
    """The user's current waiver statement per waived item (current for this version), with what it superseded.

    The gate, the pre-send packet and the handoff message quote only these statements.
    """
    history = history if history is not None else _waiver_history(conn, year)
    out = []
    for item in _year_items(conn, year, status="waived"):
        entry = history.get(item["id"])
        if entry is None or entry["current"] is None:
            continue
        current = entry["current"]
        out.append(
            {
                "item_id": item["id"],
                "summary": item["summary"],
                "disposition_id": current["id"],
                "user_ack": current["user_ack"],
                "amendment_plan": json.loads(current["amendment_plan_json"]) if current["amendment_plan_json"] else {},
                "recorded_at": current["created_at"],
                "superseded": [
                    {
                        "disposition_id": old["id"],
                        "superseded_by": old["superseded_by"],
                        "superseded_at": old["superseded_at"],
                        "how": old["how"],
                        "earlier_snapshot": old["earlier_snapshot"],
                        "earlier_severity": old["earlier_severity"],
                        "later_severity": old["later_severity"],
                    }
                    for old in entry["superseded"]
                ],
            }
        )
    return out


def waiver_lines(waivers: Sequence[Mapping[str, Any]]) -> list[str]:
    """One line per current waiver: the user's current words only, saying how an earlier statement was replaced."""
    lines = []
    for waiver in waivers:
        plan = waiver["amendment_plan"]
        line = (
            f"- {waiver['summary']} -- you said: \"{waiver['user_ack']}\"; if this is wrong: "
            f"{plan.get('if_wrong', 'n/a')} (owner: {plan.get('owner', 'n/a')})."
        )
        if waiver["superseded"]:
            last = waiver["superseded"][-1]
            if last["how"] == "restated":
                line += f" (This restates your decision: an earlier statement was superseded on {last['superseded_at']} by {last['superseded_by']}.)"
            elif last["how"] == "decided_again_severity":
                line += (
                    f" (Decided again at {last['later_severity']} severity; the earlier decision was made when this was "
                    f"{last['earlier_severity']}.)"
                )
            else:
                line += f" (Decided again for this version; the earlier decision was for {last['earlier_snapshot']}.)"
        lines.append(line)
    return lines


def current_explanations(conn: sqlite3.Connection, year: int) -> list[dict[str, Any]]:
    """The user's explanation per answered finding (``--action answered``): quoted wherever waivers are."""
    out = []
    for item in _year_items(conn, year, status="answered"):
        if item["kind"] == "user_question":
            continue
        row = conn.execute(
            "SELECT id, rationale, evidence_ref, created_at FROM tax_review_dispositions WHERE item_id = ? AND action = 'answered' "
            "ORDER BY created_at DESC, rowid DESC LIMIT 1",
            (item["id"],),
        ).fetchone()
        if row is None:
            continue
        out.append({
            "item_id": item["id"],
            "summary": item["summary"],
            "disposition_id": row["id"],
            "explanation": row["rationale"],
            "evidence_ref": row["evidence_ref"],
            "recorded_at": row["created_at"],
        })
    return out


def explanation_lines(explanations: Sequence[Mapping[str, Any]]) -> list[str]:
    """One line per explained finding, quoting the user's explanation."""
    return [
        f"- {entry['summary']} -- you explained: \"{entry['explanation']}\" (said in {entry['evidence_ref']})."
        for entry in explanations
    ]


def review_version(review: Mapping[str, Any] | None, snapshot: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """A review's verdict labelled with the snapshot it reviewed; ``superseded`` once a newer snapshot is frozen."""
    if review is None:
        return None
    superseded = snapshot is not None and not _sha_equal(review.get("snapshot_sha256"), snapshot["sha256"])
    label = f"{review['verdict'] or 'no verdict yet'} ({review['state']}) for snapshot {review.get('snapshot_id') or 'none'}"
    if superseded:
        label += f"; superseded: snapshot {snapshot['id']} was frozen after it, so this verdict does not cover the current return"
    return {
        "review_id": review["id"],
        "verdict": review["verdict"],
        "state": review["state"],
        "snapshot_id": review.get("snapshot_id"),
        "snapshot_sha256": review.get("snapshot_sha256"),
        "superseded": superseded,
        "label": label,
    }


def passed_over_no_go(status: Mapping[str, Any]) -> bool:
    """The gate passes on a NO_GO verdict because the user decided each of the reviewer's blockers (04 W3:
    "after `tax review disposition --action waive --by user ...` for each blocker => gate true and handoff
    returns a token"). The gate and the handoff message then say so, and only that."""
    return bool(status.get("can_hand_off")) and status.get("verdict") == "NO_GO"


def build_handoff_message(conn: sqlite3.Connection, year: int, status: Mapping[str, Any], explainer: Mapping[str, Any]) -> str:
    """Plain-language handoff text: verdict, waived items verbatim, post-filing items, deadline, explainer."""
    waivers = current_waivers(conn, year)
    if passed_over_no_go(status):
        # The reviewer's own summary was written for a return with open blockers ("do not file"); the user has
        # since decided each one, so the message says that, once, and quotes the decisions.
        lines = [
            f"Return review gate for {year}: the reviewer did not approve this version (verdict NO_GO). The gate passed "
            "because you decided each of the reviewer's blockers yourself; your decisions are quoted below. "
            "This is not an independent verification of the finished return.",
            "Your decisions on the reviewer's blockers (your current words, verbatim):",
            *waiver_lines(waivers),
        ]
    else:
        lines = [
            f"Return review gate for {year}: PASSED ({status['status']}). The workflow's checks passed; "
            "this is not an independent verification of the finished return."
        ]
        review = _latest_review(conn, year)
        verdict_text = f"Reviewer verdict: {status.get('verdict')}."
        if review is not None and review.get("report_json"):
            try:
                summary = json.loads(review["report_json"]).get("summary_plain")
            except ValueError:
                summary = None
            if summary:
                verdict_text += f" {summary}"
        lines.append(verdict_text)
        # Only the user's current statement per waived item (current for this version; restated ones note the supersession).
        if waivers:
            lines.append("Waived items (your current words, verbatim):")
            lines.extend(waiver_lines(waivers))
    explanations = current_explanations(conn, year)
    if explanations:
        lines.append("Explained items (your explanation, verbatim):")
        lines.extend(explanation_lines(explanations))
    deferred = [item for item in _year_items(conn, year) if item["status"] == "deferred_post_filing"]
    if deferred:
        lines.append("Open items to handle after filing:")
        lines.extend(f"- {item['summary']}" for item in deferred)
    if status.get("non_blocking"):
        lines.append("Still open (these do not block Send; deal with each before you send):")
        lines.extend(f"- [{item['severity']}] {item['summary']}" for item in status["non_blocking"])
    deadline = status.get("deadline") or {}
    if deadline.get("due_display"):
        note = f"Deadline ({deadline.get('jurisdiction')}): {deadline['due_display']}; {deadline.get('minutes_remaining')} minutes remaining."
        if deadline.get("ack_required"):
            note += " You acknowledged the deadline window."
        lines.append(note)
    waterfall = explainer.get("profit_waterfall") or {}
    if waterfall.get("steps"):
        lines.append("Profit waterfall: " + "; ".join(f"{step['label']} {_dollars(step['amount_cents'])}" for step in waterfall["steps"]) + ".")
    se_tax = (explainer.get("estimates") or {}).get("se_tax") or {}
    if se_tax.get("amount_cents") is not None:
        lines.append(f"{se_tax['label']}: about {_dollars(se_tax['amount_cents'])}.")
    if explainer.get("qbi_deduction"):
        lines.append(explainer["qbi_deduction"]["summary"])
    carry = (explainer.get("carryforwards") or {}).get("items") or []
    if carry:
        lines.append("Carryforwards: " + "; ".join(f"{item['item']} {_dollars(item['amount_cents'])}" for item in carry) + ".")
    home = explainer.get("home_office_comparison") or {}
    if home.get("status") == "ok" and home.get("preferred_method"):
        lines.append(f"Home office: the {home['preferred_method']} method is better by {_dollars(abs(home.get('dollar_impact_cents') or 0))}.")
    lines.extend(verification_scope_lines(status["verification_scope"]))
    lines.append("You may now open payment / Send yourself. This message and the handoff token are the only authorization.")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Handlers: review plan / submit / item / disposition
# ---------------------------------------------------------------------------


def _check_summary(check: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "id": check["id"],
        "status": check["status"],
        "blocking": check["blocking"],
        "waived": check["waived"],
        "severity": check["severity"],
        "notes": check["notes"],
        "findings": check["findings"],
        **{key: check[key] for key in ("yoy_lines", "yoy_compared") if key in check},
    }


def _row_evidence(conn: sqlite3.Connection, row: Mapping[str, Any]) -> dict[str, Any]:
    """What evidence is linked to one sampled ledger row, and what categorization reasons claim.

    The ledger links statements (``tax_source_evidence``) to accounts and months and receipts
    (``transaction_evidence``) to transactions; a reason that says "receipt on file" is a claim, not a link.
    """
    txn = conn.execute("SELECT date, description, amount_cents, account_id FROM transactions WHERE id = ?", (row["row_id"],)).fetchone()
    if txn is None:
        return {**row, "date": None, "description": None, "evidence_linked": "none", "evidence": [], "receipt_linked": txn_evidence.NONE_LINKED, "receipts": [], "categorization_reasons": []}
    evidence = [
        {"id": item["id"], "kind": item["evidence_kind"], "period": item["period"], "state": item["state"], "artifact_sha256": item["artifact_sha256"]}
        for item in conn.execute(
            """
            SELECT id, evidence_kind, period, state, artifact_sha256 FROM tax_source_evidence
             WHERE evidence_kind = 'statement_month' AND period = substr(?, 1, 7)
               AND state IN ('acquired', 'reconciled', 'attested')
               AND (account_id = ? OR source_id IN (SELECT source_id FROM tax_source_accounts WHERE account_id = ?))
             ORDER BY created_at ASC, rowid ASC
            """,
            (txn["date"], txn["account_id"], txn["account_id"]),
        ).fetchall()
    ] if txn["account_id"] else []
    reasons = [
        {"batch_id": item["id"], "op": item["op"], "reason": item["reason"]}
        for item in conn.execute(
            """
            SELECT DISTINCT b.id, b.op, b.reason, b.created_at FROM ledger_batches b JOIN ledger_batch_rows r ON r.batch_id = b.id
             WHERE r.table_name = 'transactions' AND r.row_pk = ? AND b.status = 'committed'
             ORDER BY b.created_at ASC
            """,
            (row["row_id"],),
        ).fetchall()
    ]
    receipts = txn_evidence.linked_evidence(conn, row["row_id"])
    return {
        **row,
        "date": txn["date"],
        "description": txn["description"],
        "evidence_linked": ("yes: " + ", ".join(item["id"] for item in evidence)) if evidence else "none",
        "evidence": evidence,
        "receipt_linked": "; ".join(f"{item['kind']} linked {item['artifact_id']}" for item in receipts) or txn_evidence.NONE_LINKED,
        "receipts": receipts,
        "categorization_reasons": reasons,
    }


def _sampling_plan(conn: sqlite3.Connection, snapshot: Mapping[str, Any] | None, checklist: Mapping[str, Any]) -> dict[str, Any]:
    cfg = checklist.get("sampling") or {}
    top_n, random_k = int(cfg.get("top_n", 10)), int(cfg.get("random_k", 5))
    payload_obj = snapshot.get("payload") if snapshot is not None else None
    if snapshot is None or not isinstance(payload_obj, Mapping):
        return {"top_n": top_n, "random_k": random_k, "seed": None, "top": [], "random": []}
    seed = int(_norm_sha(snapshot["sha256"])[:8], 16)
    rows: list[dict[str, Any]] = []
    for part in payload_obj.get("row_partition") or []:
        key = str(part.get("key", ""))
        match = re.fullmatch(r"schedule_c\.line_(\d+)[a-z]?", key)
        if not match or not 8 <= int(match.group(1)) <= 27:
            continue
        for item in part.get("contributions") or []:
            if item.get("row_id") is not None:
                rows.append({"row_id": item["row_id"], "line": key, "deductible_cents": int(item.get("deductible_cents") or 0)})
    rows.sort(key=lambda item: (-item["deductible_cents"], str(item["row_id"])))
    top, rest = rows[:top_n], rows[top_n:]
    picked = random.Random(seed).sample(rest, min(random_k, len(rest))) if rest else []
    return {
        "top_n": top_n,
        "random_k": random_k,
        "seed": seed,
        "top": [_row_evidence(conn, row) for row in top],
        "random": [_row_evidence(conn, row) for row in picked],
    }


def _author_from_args(args: Any) -> dict[str, Any]:
    return {
        "run": _text(getattr(args, "author_run", None)),
        "provider": _text(getattr(args, "author_provider", None)),
        "model_id": _text(getattr(args, "author_model", None)),
    }


def handle_review_plan(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """``tax review plan``: work order (D1-D12 results, A1-A10 list, sampling plan, author identity)."""
    year = _args_year(args)
    tax_profile.require_prep_mode(conn, year)
    tokens = _tokens(args, ("review", "plan"))
    snapshot_id = _text(getattr(args, "snapshot", None))
    flags = [
        ("--year", getattr(args, "year", None)), ("--snapshot", snapshot_id),
        ("--author-run", getattr(args, "author_run", None)),
        ("--author-provider", getattr(args, "author_provider", None)),
        ("--author-model", getattr(args, "author_model", None)),
    ]
    for flag, value in flags:
        if flag.startswith("--author"):
            reject_placeholder(value, flag=flag)
    checklist = load_review_checklist()
    snapshot = _snapshot(conn, year, snapshot_id)
    record = _latest_record(conn, ENTRY_VERIFY_OP, year)
    checks = run_deterministic_checks(conn, year, phase="plan", context={"snapshot": snapshot, "record": record})
    state = (_text(_live_fact_value(conn, year, "identity.state")) or "").upper()
    state_checklist = load_state_checklist(state) if state else None
    from . import tax_intake, tax_prior_year  # noqa: PLC0415 - owners of the taxpayer answers and the prior return

    answers = tax_intake.review_facts(conn, year)
    prior_return = tax_prior_year.prior_return_summary(conn, year)
    agent_checks = []
    for check in checklist["agent_checks"]:
        item = {key: check[key] for key in ("id", "title", "severity", "required", "description", "evidence_required")}
        item["inputs"] = {"snapshot_id": snapshot["id"] if snapshot else None, "snapshot_sha256": snapshot["sha256"] if snapshot else None, "entry_readback_sha256": (record or {}).get("readback_sha256")}
        if check["id"] == "A5":
            item["inputs"]["state_checklist"] = (
                {"path": f"finance_cli/data/tax/state_checklists/{state}.yaml", "jurisdiction": state_checklist["jurisdiction"], "checks": [c["id"] for c in state_checklist["checks"]]}
                if state_checklist
                else {"jurisdiction": state or None, "status": "not_supported"}
            )
        answer_keys = [row["fact_key"] for row in answers["facts"] if check["id"] in row["review_checks"]]
        if answer_keys:
            # Taxpayer statements listed under `taxpayer_answers`; never verification.
            item["inputs"]["taxpayer_answers"] = answer_keys
        if check["id"] in answers["earned_income_credit_screen"]["review_checks"]:
            # Whether the credit questions were asked at all, and why (asked / reason / basis / figures).
            item["inputs"]["earned_income_credit_screen"] = answers["earned_income_credit_screen"]
        if check["id"] == "A6":
            # The imported prior return (year, forms, source sha256, artifact ids) and the carryforwards entering this year.
            item["inputs"]["prior_return"] = prior_return
        agent_checks.append(item)
    sampling = _sampling_plan(conn, snapshot, checklist)
    scope = verification_scope(conn, year, record)
    # Every open item the reviewer must answer: list it in the verdict's `resolves` when the return
    # now fixes it; leave it out to keep it open.
    prior_items = [
        {
            "item_id": item["id"],
            "check_id": item.get("check_id"),
            "severity": item["severity"],
            "source": item["source"],
            "summary": item["summary"],
            "fix_needs_resolves": _needs_reviewer_confirmation(item),
            "lapsed": item.get("lapsed"),
        }
        for item in _year_items(conn, year, status="open")
    ]
    author = _author_from_args(args)
    latest = _latest_review(conn, year)
    reuse = (
        latest
        if latest is not None
        and latest["state"] == "REVIEW_REQUESTED"
        and snapshot is not None
        and _sha_equal(latest.get("snapshot_sha256"), snapshot["sha256"])
        and _sha_equal(latest.get("entry_readback_sha256"), (record or {}).get("readback_sha256"))
        else None
    )
    work_order = {
        "year": year,
        "snapshot": {"id": snapshot["id"], "sha256": snapshot["sha256"]} if snapshot else None,
        "author": author,
        "deterministic_checks": [_check_summary(check) for check in checks],
        "agent_checks": agent_checks,
        "sampling": sampling,
        "verification_scope": scope,
        "outside_deterministic_checks": scope["not_verified"],
        # What the product does not check for this return: a finding on one is the user's decision (answered or waived).
        "not_covered": scope["not_covered"],
        "open_prior_items": prior_items,
        # After the handoff for this version: decisions it rested on, made for an earlier version (information).
        "handoff_rested_on_lapsed": [
            {"item_id": item["id"], "severity": item["severity"], "summary": item["summary"], "recorded_status": item["status"], "decided_for_snapshot": item["decided_for_snapshot"]}
            for item in _year_items(conn, year)
            if item.get("rested_on_by_handoff")
        ],
        "taxpayer_answers": answers,
        "prior_return": prior_return,
        "required_agent_checks": required_agent_check_ids(checklist),
        "verdict_schema": "finance_cli/data/tax/verdict.schema.json",
    }
    plan_rows: list[dict[str, Any]] = []
    if snapshot is not None and reuse is None:
        plan_rows.append(
            {
                "table": "tax_reviews",
                "pk": "new:tax_reviews",
                "old": None,
                "new": {"year": year, "snapshot_sha256": snapshot["sha256"], "state": "REVIEW_REQUESTED", "entry_readback_sha256": (record or {}).get("readback_sha256")},
            }
        )
    state_note = f"snapshot {snapshot['id']}" if snapshot else "no frozen snapshot yet"
    plan_header = f"tax review plan TY{year}: work order for {state_note}; {sum(1 for c in checks if c['status'] == 'fail')} deterministic check(s) failing."
    handed_off = filed_handoff(conn, year)
    work_order["handed_off"] = (
        {"review_id": handed_off["review_id"], "snapshot_id": handed_off["snapshot_id"], "issued_at": handed_off["issued_at"]} if handed_off else None
    )
    handed_off_line = (
        [
            f"TY{year} is already handed off (snapshot {handed_off['snapshot_id']}, handoff issued {handed_off['issued_local']}). "
            "Requesting a review now opens a new review of the filed return: the handoff and the recorded gate events stand, "
            "and a new handoff needs that review's verdict and the gate again."
        ]
        if handed_off
        else []
    )
    check_lines: list[str] = []
    for check in checks:
        if check["status"] == "fail":
            check_lines.append(f"  {check['id']} failing ({check['title']}): {check['notes']}")
            check_lines.extend(
                f"    - {finding['summary']}" + (f" ({str(finding['resolved_as']).replace('_', ' ')})" if finding.get("resolved_as") else "")
                for finding in check["findings"]
            )
        elif check["id"] == "D6":
            check_lines.append(f"  D6 {check['status'].replace('_', ' ')}: {check['notes']}")
    plan_lines = [
        *(["Deterministic checks to know about:", *check_lines] if check_lines else []),
        "Outside the product's deterministic checks (the reviewer must examine these):",
        *(f"  - {line}" for line in scope["not_verified"]),
        *(
            [
                "The product does not check these for this return; a finding on one is the user's decision: give it recommended_action "
                "`answer` (the user records it with `--action answered`), or make it a blocker the user waives:",
                *(f"  - {item['summary']} The user is told: {item['action']}" for item in scope["not_covered"]),
            ]
            if scope["not_covered"]
            else []
        ),
        *tax_intake.review_fact_lines(answers),
        "A6 prior-year return (open it by artifact id or sha256; AGI is not shown here):",
        *(f"  {line}" for line in tax_prior_year.prior_return_lines(prior_return)),
        "Open prior items (answer each: list it in the verdict's `resolves` with notes when the return now fixes it; leave it out to keep it open):",
        *(f"  {item['item_id']} [{item['severity']}] {item['summary']}" + (f" ({item['lapsed']})" if item["lapsed"] else "") for item in prior_items),
        *([] if prior_items else ["  none"]),
        *(
            [
                "For information: the handoff for this version rested on these decisions, made for an earlier version "
                "(the handoff stands; a new handoff needs them decided again):",
                *(
                    f"  {item['item_id']} [{item['severity']}] {item['summary']} ({item['recorded_status'].replace('_', ' ')} for {item['decided_for_snapshot']})"
                    for item in work_order["handoff_rested_on_lapsed"]
                ),
            ]
            if work_order["handoff_rested_on_lapsed"]
            else []
        ),
        "Sample rows (evidence linked to each; a categorization reason is a claim, not evidence):",
        *(
            f"  {row['line']} {row['date']} {row['description']!r} {_dollars(row['deductible_cents'])}: statement evidence {row['evidence_linked']}; "
            f"{row['receipt_linked']}; reasons: {'; '.join(repr(item['reason']) for item in row['categorization_reasons']) or 'none'}"
            for row in [*sampling["top"], *sampling["random"]]
        ),
    ]

    if _is_commit(args) and snapshot is None:
        raise ValidationError(
            f"No frozen filing snapshot for {year}; freeze one before requesting a review",
            error_code="snapshot_required",
            next_steps=[f"finance_cli tax filing-export --year {year} --freeze"],
        )

    def apply(applied: list[dict[str, Any]]) -> dict[str, Any]:
        stale_ids = _stale_updates(conn, year, applied)
        if reuse is not None:
            return {"review_id": reuse["id"], "state": "REVIEW_REQUESTED", "stale_review_ids": stale_ids, "work_order": work_order}
        assert snapshot is not None
        review_id = _new_id("trv")
        _insert_row(
            conn,
            "tax_reviews",
            {
                "id": review_id,
                "year": year,
                "snapshot_id": snapshot["id"],
                "snapshot_sha256": snapshot["sha256"],
                "entry_readback_sha256": (record or {}).get("readback_sha256"),
                "state": "REVIEW_REQUESTED",
                "author_run": author["run"],
                "author_provider": author["provider"],
                "author_model": author["model_id"],
            },
            applied,
        )
        return {"review_id": review_id, "state": "REVIEW_REQUESTED", "stale_review_ids": stale_ids, "work_order": work_order}

    return _mutation(
        args,
        conn,
        op="tax.review.plan",
        tokens=tokens,
        flags=flags,
        selector={"year": year, "snapshot_id": snapshot["id"] if snapshot else None},
        plan_rows=plan_rows,
        preview_extra={"year": year, "review_id": reuse["id"] if reuse else None, "work_order": work_order},
        preview_report="\n".join([plan_header, *handed_off_line, *plan_lines, "Committing records the review request."]),
        apply=apply,
        commit_report=lambda result, batch_id: "\n".join(
            [f"tax review plan TY{year}: review {result['review_id']} REVIEW_REQUESTED (batch {batch_id}).", *handed_off_line, *plan_lines]
        ),
        side_effects=["tax_reviews"],
    )


def _attach_checks(payload: Mapping[str, Any], deterministic: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Stored report: agent checks from the file plus the CLI-computed deterministic checks."""
    report = copy.deepcopy(dict(payload))
    agent_checks = [check for check in report.get("checks") or [] if check.get("mode") != "deterministic"]
    report["checks"] = agent_checks + [
        {
            "id": check["id"],
            "mode": "deterministic",
            "status": check["status"],
            "notes": check["notes"],
            "evidence": check["evidence"],
            "blocking": check["blocking"],
            "waived": check["waived"],
            "findings": check["findings"],
            "severity": check["severity"],
        }
        for check in deterministic
    ]
    return report


def _verdict_items(payload: Mapping[str, Any], unperformed: Mapping[str, str], deterministic: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for finding in payload.get("findings") or []:
        items.append(
            {
                "kind": "finding",
                "severity": finding["severity"],
                "check_id": finding["check_id"],
                "summary": finding["title"],
                "evidence": list(finding.get("evidence") or []),
                "detail": finding.get("detail"),
                "finding_id": finding.get("id"),
                "recommended_action": finding.get("recommended_action"),
                "affects": finding.get("affects"),
                "amount_cents": finding.get("amount_cents"),
            }
        )
    for check_id, reason in sorted(unperformed.items()):
        items.append({"kind": "finding", "severity": "blocker", "check_id": check_id, "summary": f"Required check {check_id} was not performed: {reason}"})
    for check in deterministic:
        if check["id"] in _ITEMLESS_CHECKS or check["status"] != "fail":
            continue
        for finding in check["findings"]:
            if finding.get("waived"):
                continue
            items.append({"kind": "finding", "severity": finding["severity"], "check_id": check["id"], "summary": finding["summary"]})
    return items


def handle_review_submit(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """``tax review submit``: validate a verdict file, recompute D1-D12, store, open items."""
    year = _args_year(args)
    tax_profile.require_prep_mode(conn, year)
    tokens = _tokens(args, ("review", "submit"))
    file_arg = _text(getattr(args, "file", None))
    flags = [("--year", getattr(args, "year", None)), ("--file", file_arg)]
    if file_arg is None:
        flags = [("--year", getattr(args, "year", None)), ("--file", _Placeholder("<verdict.json>"))]
        return _empty_preview(tokens, flags, op="tax.review.submit", report=f"tax review submit TY{year}: no --file given; nothing to validate. Pass the reviewer's verdict file (verdict.schema.json).")
    payload = _read_json_file(file_arg, what="verdict", error_code="invalid_verdict_file")
    require_valid_verdict(payload)
    if int(payload["year"]) != year:
        raise ValidationError(f"verdict is for tax year {payload['year']}, not {year}", error_code="verdict_year_mismatch", context={"verdict_year": payload["year"], "year": year})
    open_now = {item["id"] for item in _year_items(conn, year, status="open")}
    for entry in payload.get("resolves") or []:
        target = conn.execute("SELECT id, year, status, summary FROM tax_review_items WHERE id = ?", (entry["item_id"],)).fetchone()
        if target is None or int(target["year"]) != year or target["id"] not in open_now:
            state = "does not exist" if target is None else f"belongs to tax year {target['year']}" if int(target["year"]) != year else f"is already {target['status']}"
            raise ValidationError(
                f"verdict resolves item {entry['item_id']}, which {state}; `resolves` may name only open items of {year} "
                "(the work order's open_prior_items)",
                error_code="invalid_resolves",
                next_steps=[f"finance_cli tax review plan --year {year}"],
                context={"item_id": entry["item_id"], "year": year},
            )
    snapshot = _snapshot(conn, year)
    record = _latest_record(conn, ENTRY_VERIFY_OP, year)
    # A verdict answers the review request (`tax review plan --commit`) for the current snapshot and readback.
    latest = _latest_review(conn, year)
    request = (
        latest
        if latest is not None
        and snapshot is not None
        and latest["state"] == "REVIEW_REQUESTED"
        and _sha_equal(latest.get("snapshot_sha256"), snapshot["sha256"])
        and _sha_equal(latest.get("entry_readback_sha256"), (record or {}).get("readback_sha256"))
        else None
    )
    if snapshot is None or not _sha_equal(payload["snapshot_sha256"], snapshot["sha256"]):
        context = {"verdict_snapshot_sha256": payload["snapshot_sha256"], "current_snapshot_sha256": snapshot["sha256"] if snapshot else None}
        if request is not None:
            # The request for the current snapshot is already open: what it needs is a verdict that reviewed that snapshot.
            raise ValidationError(
                f"verdict reviewed a different snapshot than the latest frozen snapshot {snapshot['id']}. Review request "
                f"{request['id']} is open for snapshot {snapshot['id']} and needs a verdict that reviewed that snapshot "
                f"(snapshot_sha256 {snapshot['sha256']}): give its work order (`tax review plan --year {year}`) to the reviewer, "
                "then submit their verdict",
                error_code="snapshot_mismatch",
                next_steps=[_submit_command(year)],
                context={**context, "open_request_id": request["id"], "snapshot_id": snapshot["id"]},
            )
        raise ValidationError(
            "verdict reviewed a different snapshot than the latest frozen snapshot"
            + (f" {snapshot['id']}" if snapshot else "")
            + "; request a review of it, give the work order to the reviewer, then submit their verdict",
            error_code="snapshot_mismatch",
            next_steps=[_plan_command(year), _submit_command(year)] if snapshot else [f"finance_cli tax filing-export --year {year} --freeze"],
            context=context,
        )
    if record is not None and not _sha_equal(payload["entry_readback_sha256"], record.get("readback_sha256")):
        raise ValidationError(
            "verdict reviewed a different entry readback than the latest verified readback",
            error_code="readback_mismatch",
            next_steps=[f"finance_cli tax entry verify --year {year} --readback <file> --commit --reason <reason>"],
            context={"verdict_readback_sha256": payload["entry_readback_sha256"], "current_readback_sha256": record.get("readback_sha256")},
        )
    if request is None:
        answered_by = f"; the latest review {latest['id']} is {latest['state']}" if latest is not None else ""
        raise ValidationError(
            f"no review request is open for snapshot {snapshot['id']}{answered_by}. A verdict answers a review request: "
            "run `tax review plan` first, give its work order to the reviewer, then submit their verdict",
            error_code="no_review_request",
            next_steps=[_plan_command(year), _submit_command(year)],
            context={"year": year, "snapshot_id": snapshot["id"], "latest_review_id": latest["id"] if latest else None, "latest_state": latest["state"] if latest else None},
        )
    request_line = f"This verdict answers review request {request['id']} (requested {request['created_at']} for snapshot {snapshot['id']})."
    distinctness_mode = str(getattr(args, "distinctness", None) or "attested")
    if distinctness_mode not in {"enforced", "attested"}:
        raise ValidationError("distinctness must be enforced or attested", error_code="invalid_distinctness")
    checklist = load_review_checklist()
    unperformed = required_not_performed(payload, checklist)
    # First pass: deterministic results and the items this submission would open.
    deterministic = run_deterministic_checks(
        conn, year, payload=payload, distinctness_mode=distinctness_mode, context={"snapshot": snapshot, "record": record}
    )
    candidates = _verdict_items(payload, unperformed, deterministic)
    planned = _plan_items(conn, year, "reviewer", candidates, None, from_verdict=True)
    new_items = [entry["row"] for entry in planned if entry["row"] is not None]
    severity_changes = [entry for entry in planned if entry.get("severity_change")]
    # An item this verdict re-raises at a new severity counts at that severity; an escalation reopens a
    # waiver or deferral made at the lower severity.
    changed_open = [
        {**entry["existing"], "severity": entry["severity_change"]["to"]}
        for entry in severity_changes
        if entry["existing"]["status"] == "open"
        or (
            entry["existing"]["status"] in _LAPSING_STATUSES
            and _SEVERITY_RANK[entry["severity_change"]["to"]] > _SEVERITY_RANK[entry["severity_change"]["from"]]
        )
    ]
    # Second pass: D10/D11 account for the items about to be opened or re-raised.
    deterministic = run_deterministic_checks(
        conn, year, payload=payload, distinctness_mode=distinctness_mode, planned_items=[*new_items, *changed_open], context={"snapshot": snapshot, "record": record}
    )
    d9 = next(check for check in deterministic if check["id"] == "D9")
    reviewer = payload["reviewer"]
    author = payload["author"]
    report = _attach_checks(payload, deterministic)
    report_json = _canonical_json(report)
    # The same rule as `_reconcile_state`, applied to the state after this submission: only blocker/major
    # items keep a review in OPEN_ITEMS, at their new severity when this verdict changes it.
    changed_ids = {entry["existing"]["id"] for entry in severity_changes}
    has_open = any(item["severity"] in {"blocker", "major"} for item in [*new_items, *changed_open]) or any(
        item["severity"] in {"blocker", "major"} for item in _year_items(conn, year, status="open") if item["id"] not in changed_ids
    )
    target_state = "OPEN_ITEMS" if has_open else "REVIEWED"
    distinctness = d9.get("distinctness") if d9["status"] == "pass" else (d9.get("distinctness") or "attested")
    values = {
        "snapshot_id": snapshot["id"],
        "snapshot_sha256": snapshot["sha256"],
        "entry_readback_sha256": (record or {}).get("readback_sha256"),
        "state": target_state,
        "verdict": payload["verdict"],
        "author_run": author["run"],
        "author_provider": author["provider"],
        "author_model": author["model_id"],
        "reviewer_run": reviewer["run"],
        "reviewer_provider": reviewer["provider"],
        "reviewer_model": reviewer["model_id"],
        "distinctness": distinctness,
        "report_json": report_json,
        "report_sha256": _fingerprint(report),
        "submitted_at": _iso_utc(_utc_now()),
    }
    failing = [check["id"] for check in deterministic if check["status"] == "fail" and check["blocking"]]
    plan_rows = [
        {"table": "tax_reviews", "pk": request["id"], "old": {"state": request["state"]}, "new": {"state": target_state, "verdict": payload["verdict"], "report_sha256": values["report_sha256"], "snapshot_sha256": snapshot["sha256"]}}
    ] + [
        {"table": "tax_review_items", "pk": f"new:{_sha256_hex((row['check_id'] or '') + row['summary'])[:16]}", "old": None, "new": {"kind": row["kind"], "severity": row["severity"], "check_id": row["check_id"], "summary": row["summary"]}}
        for row in new_items
    ] + [
        {"table": "tax_review_items", "pk": entry["severity_change"]["item_id"], "old": {"severity": entry["severity_change"]["from"]}, "new": {"severity": entry["severity_change"]["to"]}}
        for entry in severity_changes
    ]

    def apply(applied: list[dict[str, Any]]) -> dict[str, Any]:
        stale_ids = [rid for rid in _stale_updates(conn, year, applied) if rid != request["id"]]
        review_id = request["id"]
        _update_row(conn, "tax_reviews", review_id, values, applied)
        # An earlier, not handed-off review of the same snapshot is superseded by this one (the schema has no
        # SUPERSEDED state: it reads STALE, and the commit report names the review that replaced it).
        superseded = [
            _row_dict(row)
            for row in conn.execute(
                "SELECT id, state, snapshot_sha256 FROM tax_reviews WHERE year = ? AND id != ? AND state IN ('REVIEWED', 'OPEN_ITEMS', 'DISPOSITIONED', 'GATE_PASSED')",
                (year, review_id),
            ).fetchall()
            if _sha_equal(row["snapshot_sha256"], snapshot["sha256"])
        ]
        for older in superseded:
            _update_row(conn, "tax_reviews", older["id"], {"state": "STALE"}, applied)
        opened = open_items(conn, year, source="reviewer", items=candidates, review_id=review_id, _applied_rows=applied, _commit=False, _from_verdict=True)
        _reconcile_state(conn, year, applied)
        final = _get_review(conn, review_id)
        return {
            "review_id": review_id,
            "state": final["state"],
            "verdict": payload["verdict"],
            "items_opened": [{"id": item["id"], "severity": item["severity"], "check_id": item["check_id"], "deduped": item["deduped"]} for item in opened],
            "stale_review_ids": stale_ids,
            "superseded_reviews": [{"review_id": older["id"], "was": older["state"]} for older in superseded],
        }

    result = _mutation(
        args,
        conn,
        op="tax.review.submit",
        tokens=tokens,
        flags=flags,
        selector={"year": year, "snapshot_sha256": snapshot["sha256"], "verdict": payload["verdict"]},
        plan_rows=plan_rows,
        preview_extra={
            "year": year,
            "verdict": payload["verdict"],
            "target_state": target_state,
            "checks": [_check_summary(check) for check in deterministic],
            "deterministic_failures": failing,
            "items_to_open": [{"kind": row["kind"], "severity": row["severity"], "check_id": row["check_id"], "summary": row["summary"]} for row in new_items],
            "not_performed_required": dict(unperformed),
            "resolves": [dict(entry) for entry in payload.get("resolves") or []],
            "distinctness": distinctness,
            "same_provider_disclosure": bool(d9.get("same_provider_disclosure")),
        },
        preview_report="\n".join(
            [
                f"tax review submit TY{year}: verdict {payload['verdict']}; deterministic failures: {', '.join(failing) or 'none'}; {len(new_items)} item(s) to open:",
                request_line,
                *(f"  open [{row['severity']}] {row['summary']}" for row in new_items),
                *(
                    f"  already {item.get('lapsed') or item['status'].replace('_', ' ')}, kept: {item['id']} [{item['severity']}] {item['summary']}"
                    for item in {
                        entry["existing"]["id"]: entry["existing"]
                        for entry in planned
                        if entry["existing"] is not None
                        and entry["existing"]["id"] not in {row["id"] for row in new_items}
                        and entry["existing"]["id"] not in changed_ids
                    }.values()
                ),
                *(
                    (
                        f"  raised {entry['severity_change']['from']} -> {entry['severity_change']['to']}: {entry['existing']['id']} "
                        f"{entry['existing']['summary']} (it was {entry['existing']['status'].replace('_', ' ')} at "
                        f"{entry['severity_change']['from']}; that decision lapses and the user decides again at {entry['severity_change']['to']})"
                    )
                    if entry["existing"]["status"] in _LAPSING_STATUSES
                    and _SEVERITY_RANK[entry["severity_change"]["to"]] > _SEVERITY_RANK[entry["severity_change"]["from"]]
                    else (
                        f"  severity {entry['severity_change']['from']} -> {entry['severity_change']['to']}: {entry['existing']['id']} "
                        f"{entry['existing']['summary']} ({entry['existing'].get('lapsed') or entry['existing']['status'].replace('_', ' ')})"
                    )
                    for entry in severity_changes
                ),
                *(f"  resolves {entry['item_id']}: {entry['notes']}" for entry in payload.get("resolves") or []),
                *(
                    f"  left open (not in `resolves`): {item['id']} [{item['severity']}] {item['summary']}"
                    for item in _year_items(conn, year, status="open")
                    if item["id"] not in {entry["item_id"] for entry in payload.get("resolves") or []}
                    and item["id"] not in {entry["existing"]["id"] for entry in planned if entry["existing"] is not None}
                ),
                "Committing records the verdict and these items.",
            ]
        ),
        apply=apply,
        commit_report=lambda res, batch_id: (
            f"tax review submit TY{year}: review {res['review_id']} now {res['state']} (batch {batch_id}). {request_line}"
            + "".join(
                f" Review {older['review_id']} ({older['was']}) of the same snapshot is superseded by this one; it now reads STALE."
                for older in res["superseded_reviews"]
            )
        ),
        side_effects=["tax_reviews", "tax_review_items"],
    )
    result["data"].update(
        {
            "checks": [_check_summary(check) for check in deterministic],
            "deterministic_failures": failing,
            "distinctness": distinctness,
            "same_provider_disclosure": bool(d9.get("same_provider_disclosure")),
        }
    )
    return result


def _evidence_arg(value: Any) -> list[dict[str, Any]]:
    text = _text(value)
    if text is None:
        return []
    path = Path(text).expanduser()
    if path.is_file():
        return [{"kind": "file", "ref": str(path), "sha256": _sha256_file(path)}]
    return [{"kind": "text", "ref": text}]


def handle_review_item_add(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """``tax review item|item-add``: open one review item through :func:`open_items`."""
    year = _args_year(args)
    tax_profile.require_prep_mode(conn, year)
    tokens = _tokens(args, ("review", "item-add"))
    summary = _text(getattr(args, "summary", None))
    source = _text(getattr(args, "source", None))
    kind = _text(getattr(args, "kind", None))
    severity = _text(getattr(args, "severity", None))
    check_id = _text(getattr(args, "check_id", None))
    review_id = _text(getattr(args, "review_id", None))
    evidence_arg = _text(getattr(args, "evidence", None))
    flags = [
        ("--year", getattr(args, "year", None)),
        ("--source", source),
        ("--kind", kind),
        ("--severity", severity),
        ("--check-id", check_id),
        ("--review-id", review_id),
        ("--summary", summary),
        ("--evidence", evidence_arg),
    ]
    if summary is None:
        flags = [*(pair for pair in flags if pair[0] != "--summary"), ("--summary", _Placeholder("<summary>"))]
        return _empty_preview(tokens, flags, op="tax.review.item-add", report=f"tax review item TY{year}: no --summary given; nothing to open.")
    reject_placeholder(summary, flag="--summary")
    reject_placeholder(evidence_arg, flag="--evidence")
    item = {
        "kind": kind or "finding",
        "severity": severity or "blocker",
        "check_id": check_id,
        "summary": summary,
        "evidence": _evidence_arg(evidence_arg),
    }
    source = source or "user"
    planned = _plan_items(conn, year, source, [item], review_id)
    new_rows = [entry["row"] for entry in planned if entry["row"] is not None]
    existing = [entry["existing"] for entry in planned if entry["existing"] is not None]
    changes = [entry["severity_change"] for entry in planned if entry.get("severity_change")]
    plan_rows = [
        {"table": "tax_review_items", "pk": f"new:{_sha256_hex(summary)[:16]}", "old": None, "new": {"year": year, "source": source, "kind": row["kind"], "severity": row["severity"], "check_id": row["check_id"], "summary": summary}}
        for row in new_rows
    ] + [
        {"table": "tax_review_items", "pk": change["item_id"], "old": {"severity": change["from"]}, "new": {"severity": change["to"]}}
        for change in changes
    ]

    def apply(applied: list[dict[str, Any]]) -> dict[str, Any]:
        opened = open_items(conn, year, source=source, items=[item], review_id=review_id, _applied_rows=applied, _commit=False)
        return {"item": opened[0], "deduped": opened[0]["deduped"]}

    return _mutation(
        args,
        conn,
        op="tax.review.item-add",
        tokens=tokens,
        flags=flags,
        selector={"year": year, "source": source, "kind": item["kind"]},
        plan_rows=plan_rows,
        preview_extra={"year": year, "item": {**item, "source": source}, "deduped": bool(existing), "existing": existing[0] if existing else None},
        preview_report=(
            f"tax review item TY{year}: would open {item['kind']} ({item['severity']}): {summary}"
            if new_rows
            else f"tax review item TY{year}: item {changes[0]['item_id']} already exists; its severity would change {changes[0]['from']} -> {changes[0]['to']} (recorded against the same item)."
            if changes
            else f"tax review item TY{year}: an identical item already exists; nothing to open."
        ),
        apply=apply,
        commit_report=lambda res, batch_id: f"tax review item TY{year}: item {res['item']['id']} {'already existed' if res['deduped'] else 'opened'} (batch {batch_id}).",
        side_effects=["tax_review_items"] if new_rows or changes else [],
    )


def _parse_amendment_plan(raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        plan: Any = dict(raw)
    else:
        text = _text(raw)
        if text is None:
            raise ValidationError(
                "waiving a blocker requires --amendment-plan JSON {if_wrong: amend|none, owner, evidence_needed}",
                error_code="amendment_plan_required",
            )
        try:
            plan = json.loads(text)
        except ValueError:
            raise ValidationError("--amendment-plan must be valid JSON", error_code="invalid_amendment_plan") from None
    if not isinstance(plan, dict):
        raise ValidationError("--amendment-plan must be a JSON object", error_code="invalid_amendment_plan")
    if plan.get("if_wrong") not in {"amend", "none"}:
        raise ValidationError("amendment_plan.if_wrong must be 'amend' or 'none'", error_code="invalid_amendment_plan")
    if not _text(plan.get("owner")):
        raise ValidationError("amendment_plan.owner is required", error_code="invalid_amendment_plan")
    evidence_needed = plan.get("evidence_needed")
    if not (_text(evidence_needed) if not isinstance(evidence_needed, (list, tuple)) else any(_text(part) for part in evidence_needed)):
        raise ValidationError("amendment_plan.evidence_needed is required", error_code="invalid_amendment_plan")
    return plan


def handle_review_disposition(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """``tax review disposition``: fix | waive | defer_post_filing | answered (append-only)."""
    # Gated on the item's own tax year (below); a bare call gates on the default year.
    tokens = _tokens(args, ("review", "disposition"))
    item_id = _text(getattr(args, "item_id", None) or getattr(args, "item", None))
    action = _text(getattr(args, "action", None))
    rationale = _text(getattr(args, "rationale", None))
    by = _text(getattr(args, "by", None))
    user_ack = _text(getattr(args, "user_ack", None))
    plan_arg = getattr(args, "amendment_plan", None)
    evidence_ref = _text(getattr(args, "evidence_ref", None))
    flags = [
        ("--item", item_id),
        ("--action", action),
        ("--rationale", rationale),
        ("--by", by),
        ("--user-ack", user_ack),
        ("--amendment-plan", _text(plan_arg) if not isinstance(plan_arg, Mapping) else _canonical_json(plan_arg)),
        ("--evidence-ref", evidence_ref),
    ]
    if item_id is None:
        tax_profile.require_prep_mode(conn, _args_year(args))
        flags = [("--item", _Placeholder("<item_id>")), ("--action", action or _Placeholder("<action>")), ("--rationale", rationale or _Placeholder("<why>")), *flags[3:]]
        return _empty_preview(
            tokens, flags, op="tax.review.disposition",
            report=f"tax review disposition: no --item given; nothing to disposition (--action is one of {', '.join(ACTIONS)}; `tax gate` lists each open item with its exact command).",
        )
    if action not in ACTIONS:
        raise ValidationError(f"--action must be one of {', '.join(ACTIONS)}; got {action!r}", error_code="invalid_action", context={"action": action})
    by = by or "agent"
    if by not in {"agent", "user"}:
        raise ValidationError("--by must be agent or user", error_code="invalid_actor", context={"by": by})
    if rationale is None:
        raise ValidationError("--rationale is required", error_code="missing_rationale", next_steps=["finance_cli tax review disposition --help"])
    for flag, value in flags:
        if flag in {"--rationale", "--user-ack", "--amendment-plan", "--evidence-ref"}:
            reject_placeholder(value, flag=flag)
    row = conn.execute("SELECT * FROM tax_review_items WHERE id = ?", (item_id,)).fetchone()
    if row is None:
        raise NotFoundError(f"No review item {item_id!r}", error_code="item_not_found", next_steps=["finance_cli tax gate"], context={"item_id": item_id})
    year = int(row["year"])
    tax_profile.require_prep_mode(conn, year)
    current_facts = _current_facts(conn, year)
    # The item's effective status (see :func:`_year_items`): a lapsed waiver/deferral reads as open and
    # the fresh decision is recorded on the same item; a superseded older duplicate is acted on via its live item.
    item = next(entry for entry in _year_items(conn, year) if entry["id"] == item_id)
    # The user may restate their own waiver: a later `--action waive --by user` supersedes the earlier
    # acknowledgement (both stay in the append-only record; see :func:`_waiver_history`).
    restating = item["status"] == "waived" and action == "waive" and by == "user"
    if item["status"] == "superseded":
        raise ValidationError(
            f"item {item_id} is superseded by {item['superseded_by']}, the newer item for the same check and reason; "
            f"decide on {item['superseded_by']} instead",
            error_code="item_not_open",
            next_steps=["finance_cli tax gate"],
            context={"item_id": item_id, "status": "superseded", "superseded_by": item["superseded_by"]},
        )
    if item["status"] != "open" and not restating:
        raise ValidationError(
            f"item {item_id} is already {item['status']}"
            + ("; the user can restate the waiver with --action waive --by user --user-ack '<their words>'" if item["status"] == "waived" else ""),
            error_code="item_not_open",
            next_steps=[_waive_command(item_id)] if item["status"] == "waived" else [],
            context={"item_id": item_id, "status": item["status"]},
        )
    if restating and user_ack is None:
        raise ValidationError(
            "restating a waiver requires --user-ack with the user's own words",
            error_code="waiver_requires_ack",
            next_steps=[_waive_command(item_id)],
            context={"item_id": item_id},
        )
    blocker = _is_blocker_item(item)
    amendment_plan: dict[str, Any] | None = None
    if action == "answered":
        if item["kind"] != "user_question" and not _explainable(item):
            raise ValidationError(
                "only a user question, or a non-blocking finding that asks for an explanation (a D6 year-over-year change, or a "
                "reviewer finding whose recommended action is 'answer'), can be marked answered",
                error_code="answered_only_for_user_question",
                next_steps=[_fix_command(item_id), _waive_command(item_id)],
                context={"kind": item["kind"], "check_id": item.get("check_id"), "severity": item["severity"]},
            )
        if evidence_ref is None:
            what = "the visible reply" if item["kind"] == "user_question" else "the user's explanation"
            raise ValidationError(
                f"marking an item answered requires --evidence-ref naming the turn/message id of {what}",
                error_code="evidence_ref_required",
                next_steps=[_answer_command(item)],
            )
    elif item["kind"] == "user_question" and action == "fix":
        raise ValidationError("a user question is resolved with --action answered, not fix", error_code="question_requires_answered")
    if action == "defer_post_filing" and blocker:
        raise ValidationError(
            "a blocker cannot be deferred to after filing ('amend later' is not a resolution)",
            error_code="blocker_defer_forbidden",
            next_steps=[_fix_command(item_id), _waive_command(item_id)],
            context={"item_id": item_id},
        )
    if action == "waive":
        if blocker:
            if by != "user":
                raise ValidationError("waiving a blocker requires --by user", error_code="waiver_requires_user", next_steps=[_waive_command(item_id)], context={"item_id": item_id})
            if user_ack is None:
                raise ValidationError("waiving a blocker requires --user-ack with the user's verbatim words", error_code="waiver_requires_ack", next_steps=[_waive_command(item_id)], context={"item_id": item_id})
            amendment_plan = _parse_amendment_plan(plan_arg)
        elif plan_arg is not None and _text(plan_arg if not isinstance(plan_arg, Mapping) else "x"):
            amendment_plan = _parse_amendment_plan(plan_arg)
    if action == "fix":
        match = _D_CHECK_RE.fullmatch(str(item.get("check_id") or ""))
        if match:
            checks = run_deterministic_checks(conn, year)
            origin = next((check for check in checks if check["id"] == item["check_id"]), None)
            failing_finding = next(
                (
                    finding
                    for finding in (origin or {}).get("findings") or []
                    if origin["status"] == "fail" and finding["summary"] == item["summary"] and not finding["waived"]
                ),
                None,
            )
            if failing_finding is not None:
                _, cause_steps = _check_fix(str(item["check_id"]), str(failing_finding["ref"]), str(item["summary"]), year, _latest_record(conn, ENTRY_VERIFY_OP, year))
                raise ValidationError(
                    f"{item['check_id']} still fails for this item; fix the return and re-verify before marking it fixed, or have the user waive it",
                    error_code="fix_not_effective",
                    next_steps=[*cause_steps, _waive_command(item_id)],
                    context={"item_id": item_id, "check_id": item["check_id"]},
                )
        elif _needs_reviewer_confirmation(item):
            resolving = _resolving_review(conn, item)
            if resolving is None:
                opened_by = f"review {item['review_id']}, which opened it" if item.get("review_id") else "the review in force when it was opened"
                raise ValidationError(
                    f"item {item_id} ({item['summary']}) can be marked fixed only after a later review verdict resolves it: "
                    f"a verdict submitted after this item was opened (not {opened_by}) must list "
                    f'{{"item_id": "{item_id}", "notes": "<how the fix was confirmed>"}} in its `resolves` array. '
                    "No submitted verdict does. Fix the return, request a new review, and submit its verdict; or the user waives the item.",
                    error_code="fix_requires_reviewer_confirmation",
                    next_steps=[_plan_command(year), _submit_command(year), _waive_command(item_id)],
                    context={"item_id": item_id, "check_id": item.get("check_id"), "review_id": item.get("review_id"), "required_resolves_entry": {"item_id": item_id}},
                )
            evidence_ref = evidence_ref or f"tax_reviews:{resolving['id']}"
    new_status = ACTION_STATUS[action]
    disposition_id = _new_id("trd")
    plan_rows = [
        {"table": "tax_review_dispositions", "pk": f"new:{item_id}:{action}", "old": None, "new": {"item_id": item_id, "action": action, "by_actor": by}},
        {"table": "tax_review_items", "pk": item_id, "old": {"status": item.get("recorded_status", item["status"])}, "new": {"status": new_status}},
    ]

    def apply(applied: list[dict[str, Any]]) -> dict[str, Any]:
        _insert_row(
            conn,
            "tax_review_dispositions",
            {
                "id": disposition_id,
                "item_id": item_id,
                "action": action,
                "by_actor": by,
                "user_ack": user_ack,
                "rationale": rationale,
                "amendment_plan_json": _canonical_json(amendment_plan) if amendment_plan is not None else None,
                "evidence_ref": evidence_ref,
            },
            applied,
        )
        _update_row(conn, "tax_review_items", item_id, {"status": new_status}, applied)
        _reconcile_state(conn, year, applied)
        review = _latest_review(conn, year)
        return {"disposition_id": disposition_id, "item_id": item_id, "action": action, "status": new_status, "review_state": review["state"] if review else None}

    return _mutation(
        args,
        conn,
        op="tax.review.disposition",
        tokens=tokens,
        flags=flags,
        selector={
            "item_id": item_id,
            "action": action,
            "year": year,
            # The version this decision is about; a waiver or deferral lapses when it changes.
            "decided_on": {"snapshot_sha256": current_facts[0], "readback_sha256": current_facts[1], "severity": item["severity"]},
        },
        plan_rows=plan_rows,
        preview_extra={"item": {"id": item_id, "kind": item["kind"], "severity": item["severity"], "summary": item["summary"]}, "action": action, "by": by, "would_set_status": new_status},
        preview_report=(
            f"tax review disposition: item {item_id} stays waived; these words would supersede the user's earlier statement "
            "(both stay in the record)." if restating else f"tax review disposition: item {item_id} would become {new_status}."
        ),
        apply=apply,
        commit_report=lambda _res, batch_id: (
            f"tax review disposition: item {item_id} waiver restated; the earlier statement is superseded by {disposition_id} (batch {batch_id})."
            if restating else f"tax review disposition: item {item_id} {new_status} (batch {batch_id})."
        ),
        actor="user" if by == "user" else "agent",
        side_effects=["tax_review_dispositions", "tax_review_items"],
    )


# Gates itself on the item's tax year, so prep_gated wrappers must not pre-gate on the default year.
handle_review_disposition._prep_gated = True  # type: ignore[attr-defined]


# ---------------------------------------------------------------------------
# Handlers: gate / handoff / deadline / gate-event
# ---------------------------------------------------------------------------


def handle_gate(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """``tax gate``: pure read of :func:`gate_status`."""
    year = _args_year(args)
    status = gate_status(conn, year, ack_deadline=bool(getattr(args, "ack_deadline", False)))
    handoff = status.get("handoff")
    if handoff is not None:
        # The handoff for the current version was issued: report it; the conditions describe sending, which is done.
        headline = (
            f"Tax review gate TY{year}: handed off (the handoff for snapshot {handoff['snapshot_id']} was issued at {handoff['issued_local']})"
        )
    else:
        headline = f"Tax review gate TY{year}: {status['status']} (can_hand_off={status['can_hand_off']})"
        if passed_over_no_go(status):
            headline = (
                f"Tax review gate TY{year}: passed on the user's decisions (can_hand_off=True)\n"
                "The reviewer did not approve this version (verdict NO_GO). The gate passes because the user decided each of "
                "the reviewer's blockers; their decisions are quoted under 'Waived by the user'."
            )
        earlier = status["earlier_handoff"]
        if earlier is not None:
            new = earlier["superseded_by"]
            headline += (
                f"\nTY{year} was handed off on {earlier['issued_local']} for snapshot {earlier['snapshot_id']}; a new filing was "
                f"started by freezing snapshot {new['snapshot_id']} (version {new['version']}), and this gate is for that new filing."
            )
    report = [
        headline,
        f"Review: {status['review_state']} verdict={status['verdict']} distinctness={status['distinctness']}"
        + (f"; {status['reviewer_verdict']['label']}" if status["reviewer_verdict"] else ""),
    ]
    later = (handoff or {}).get("later_review")
    if later is not None:
        report.append(
            f"A new review was requested after the handoff ({later['review_id']}, {later['state']}): a new review of the filed "
            "return; the handoff and its recorded events stand."
        )
    if status["since_filing"] and status["since_filing"]["lines"]:
        report.extend(status["since_filing"]["lines"])
    if status["blockers"]:
        failing = [gate for gate, ok in status["conditions"].items() if not ok]
        if later is not None:
            report.append(f"The new review {later['review_id']} has {len(status['blockers'])} blocker(s) before a new handoff:")
        else:
            lead = "Raised since the handoff" if handoff is not None else f"Unmet conditions: {', '.join(failing)}"
            report.append(f"{lead}; {len(status['blockers'])} blocker(s):")
    report.extend(gate_blocker_lines(status))
    if status["handoff_rested_on_lapsed"]:
        report.append(
            "For information: the handoff rested on these decisions, made for an earlier version "
            "(the handoff stands; a new handoff needs them decided again):"
        )
        report.extend(
            f"  - {item['item_id']} [{item['severity']}] {item['summary']} ({item['recorded_status'].replace('_', ' ')} for {item['decided_for_snapshot']})"
            for item in status["handoff_rested_on_lapsed"]
        )
    if status["superseded_items"]:
        report.append("Superseded by a newer item for the same check and reason (no decision needed on these):")
        report.extend(f"  - {item['item_id']} -> {item['superseded_by']}: {item['summary']}" for item in status["superseded_items"])
    report.extend(verification_scope_lines(status["verification_scope"]))
    if status["waivers"]:
        report.append("Waived by the user (current words only):")
        report.extend(f"  {line}" for line in waiver_lines(status["waivers"]))
    if status["explanations"]:
        report.append("Explained by the user:")
        report.extend(f"  {line}" for line in explanation_lines(status["explanations"]))
    if status["non_blocking"]:
        report.append(f"Open but not blocking the handoff: {len(status['non_blocking'])}")
        for item in status["non_blocking"]:
            label = item["item_id"] or "no review item yet"
            report.append(f"- [{item['severity']}] {item['summary']} ({label})")
            report.append(f"   To clear: {item['resolution']}")
            report.extend(f"   Run: {step}" for step in item["next_steps"])
        if any(item["item_id"] and not _D_CHECK_RE.fullmatch(str(item["check_id"] or "")) for item in status["non_blocking"]):
            report.append(
                "  A non-blocking item may instead be deferred to after filing: finance_cli tax review disposition --item <id> "
                "--action defer_post_filing --rationale '<why>' --commit --reason <reason>"
            )
    if handoff is not None:
        report.append(
            f"Handoff already issued at {handoff['issued_local']}. The user opens payment / Send in the tax software themselves; "
            "then record what happened from the confirmation page."
        )
        latest: dict[str, str] = {}
        for event in handoff["events_since"]:
            report.append(f"  recorded: {event['event']}{' ' + event['jurisdiction'] if event['jurisdiction'] else ''} at {event['local_time']}")
            if event["event"] in {"submitted", "accepted", "rejected"}:
                latest[_normalize_jurisdiction(event["jurisdiction"])] = event["event"]
        steps = []
        for code in _deadline_jurisdictions(conn, year):
            last = latest.get(code)
            if last == "accepted":
                continue
            # Not yet sent, or rejected and to be sent again -> submitted; sent -> the agency's answer.
            event_type = "<accepted|rejected>" if last == "submitted" else "submitted"
            steps.append(
                f"finance_cli tax gate-event record --year {year} --type {event_type} --jurisdiction {code} "
                "--at <local time shown on the confirmation> --evidence <confirmation file> --commit --reason <reason>"
            )
        if steps:
            report.extend(f"Next: {step}" for step in steps)
        else:
            report.append(f"Every return is recorded as accepted. Next: finance_cli tax closeout checklist --year {year}")
    elif status["can_hand_off"]:
        report.append(f"Next: finance_cli tax handoff --year {year} --gate send --commit --reason <reason>")
    return {
        "data": status,
        "summary": {"status": status["status"], "can_hand_off": status["can_hand_off"], "blockers": len(status["blockers"]), "open_items": len(status["open_items"])},
        "cli_report": "\n".join(report),
    }


def handle_handoff(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """``tax handoff --gate send``: re-run the gate; on pass issue the handoff token."""
    year = _args_year(args)
    tax_profile.require_prep_mode(conn, year)
    tokens = _tokens(args, ("handoff",))
    gate = _text(getattr(args, "gate", None))
    ack = bool(getattr(args, "ack_deadline", False))
    # The only gate is send, so every next command names it.
    flags = [("--year", getattr(args, "year", None)), ("--gate", "send"), ("--ack-deadline", ack)]
    if gate is None:
        return _empty_preview(tokens, flags, op="tax.handoff", report=f"tax handoff TY{year}: no --gate given; pass --gate send.")
    if gate != "send":
        raise ValidationError(f"--gate must be 'send'; got {gate!r}", error_code="invalid_gate", context={"gate": gate})
    status = gate_status(conn, year, ack_deadline=ack)
    if not status["can_hand_off"]:
        unmet = ", ".join(g for g, ok in status["conditions"].items() if not ok) or "G2: decisions made for an earlier version"
        # A new handoff of an already handed-off year also needs the decisions that lapsed since then made again.
        refused = {"blockers": [*status["blockers"], *status["lapsed_blockers"], *status["after_filing_blockers"]]}
        raise ValidationError(
            "\n".join([f"tax handoff refused for {year}: {len(refused['blockers'])} gate blocker(s) ({unmet} unmet)", *gate_blocker_lines(refused)]),
            error_code="gate_blocked",
            next_steps=list(dict.fromkeys(step for blocker in refused["blockers"] for step in blocker["next_steps"])) or [f"finance_cli tax gate --year {year}"],
            context={"year": year, "blockers": refused["blockers"], "conditions": status["conditions"]},
        )
    explainer = build_explainer(conn, year)
    message = build_handoff_message(conn, year, status, explainer)
    review = _latest_review(conn, year)
    assert review is not None
    deadline = status["deadline"]
    tz_name = deadline.get("tz") or DEFAULT_TIMEZONE
    plan_rows = [
        {"table": "tax_gate_events", "pk": "new:handoff_issued", "old": None, "new": {"year": year, "event": "handoff_issued", "snapshot_sha256": status["snapshot_sha256"]}},
        {"table": "tax_reviews", "pk": review["id"], "old": {"state": review["state"]}, "new": {"state": "HANDED_OFF"}},
    ]

    def apply(applied: list[dict[str, Any]]) -> dict[str, Any]:
        moment = _utc_now()
        zone = ZoneInfo(tz_name)
        token = "handoff_" + _sha256_hex(f"{year}:{status['snapshot_sha256']}:{review['id']}:{secrets.token_hex(16)}")[:40]
        reason = _text(getattr(args, "reason", None)) or ""
        _insert_row(
            conn,
            "tax_gate_events",
            {
                "id": _new_id("tge"),
                "year": year,
                "event": "handoff_issued",
                "jurisdiction": "US-FED",
                "at_utc": _iso_utc(moment),
                "tz": tz_name,
                "local_time": moment.astimezone(zone).isoformat(),
                "token": token,
                "reason": reason + ("; deadline_ack=true" if ack else ""),
            },
            applied,
        )
        _update_row(conn, "tax_reviews", review["id"], {"state": "HANDED_OFF"}, applied)
        return {"token": token, "handoff_message": message, "year": year, "review_id": review["id"], "gate": status, "explainer": explainer}

    return _mutation(
        args,
        conn,
        op="tax.handoff",
        tokens=tokens,
        flags=flags,
        # The payments the handed-off return rests on, so later ones read as recorded after filing.
        selector={
            "year": year, "review_id": review["id"], "snapshot_sha256": status["snapshot_sha256"], "ack_deadline": ack,
            "payment_ids": sorted(str(payment["id"]) for payment in tax_payments.list_live_payments(conn, year)),
        },
        plan_rows=plan_rows,
        preview_extra={"year": year, "gate": status, "handoff_message": message, "would_issue_token": True, "explainer": explainer},
        preview_report=(
            f"tax handoff TY{year}: gate passed "
            + ("on the user's decisions (the reviewer's verdict is NO_GO)" if passed_over_no_go(status) else f"({status['status']})")
            + f"; a token would be issued with this message:\n{message}\nTo issue it:"
        ),
        apply=apply,
        commit_report=lambda res, batch_id: f"tax handoff TY{year}: token {res['token']} issued (batch {batch_id}).\n{message}",
        side_effects=["tax_gate_events", "tax_reviews"],
    )


def handle_deadline(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """``tax deadline``: ungated read-only deadline in the taxpayer's timezone."""
    year = _args_year(args)
    result = compute_deadline(conn, year, jurisdiction=getattr(args, "jurisdiction", None) or "federal")
    summary = {"status": result["status"], "minutes_remaining": result["minutes_remaining"], "ack_required": result["ack_required"]}
    if not result["checked"]:
        return {
            "data": result,
            "summary": summary,
            "cli_report": f"{result['message']} {result['what_to_do']}"
            + (f"\n{result['tz_note']}" if result["tz_note"] else ""),
        }
    note = ""
    if result["ack_required"]:
        note = " Inside the acknowledgement window: `tax handoff` needs --ack-deadline."
    elif result["past_deadline"]:
        note = " The deadline has passed."
    return {
        "data": result,
        "summary": summary,
        "cli_report": (
            f"{result['jurisdiction']} TY{year} deadline {result['due_display']} "
            f"({'extended' if result['extended'] else 'original'} due date): {result['minutes_remaining']} minutes remaining.{note} "
            f"Source: {result['source_url']} (verified {result['verified_on']})."
            + (f"\n{result['tz_note']}" if result["tz_note"] else "")
        ),
    }


def _resolve_event_time(at: Any, tz: Any, conn: sqlite3.Connection, year: int) -> tuple[datetime, str]:
    tz_name = _text(tz) or _text(_live_fact_value(conn, year, "identity.timezone")) or DEFAULT_TIMEZONE
    try:
        zone = ZoneInfo(tz_name)
    except (ZoneInfoNotFoundError, ValueError):
        raise ValidationError(f"--tz {tz_name!r} is not a valid IANA timezone", error_code="invalid_timezone", context={"tz": tz_name}) from None
    return _parse_moment(_text(at), zone), tz_name


def handle_gate_event_record(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """``tax gate-event record``: append-only submitted/accepted/rejected/... timestamps."""
    year = _args_year(args)
    tokens = _tokens(args, ("gate-event", "record"))
    event_type = _text(getattr(args, "event_type", None) or getattr(args, "type", None))
    jurisdiction = _text(getattr(args, "jurisdiction", None))
    evidence_arg = _text(getattr(args, "evidence", None))
    bare_flags = [("--year", getattr(args, "year", None)), ("--type", _Placeholder("<event-type>")), ("--jurisdiction", jurisdiction), ("--at", _text(getattr(args, "at", None))), ("--tz", _text(getattr(args, "tz", None))), ("--evidence", evidence_arg)]
    if event_type is None:
        return _empty_preview(tokens, bare_flags, op="tax.gate-event.record", report=f"tax gate-event record TY{year}: no --type given; nothing to record (--type is one of {', '.join(GATE_EVENT_TYPES)}).")
    if event_type not in GATE_EVENT_TYPES:
        raise ValidationError(f"--type must be one of {', '.join(GATE_EVENT_TYPES)}; got {event_type!r}", error_code="invalid_event_type", context={"type": event_type})
    moment, tz_name = _resolve_event_time(getattr(args, "at", None), getattr(args, "tz", None), conn, year)
    at_utc = _iso_utc(moment)
    local_time = moment.astimezone(ZoneInfo(tz_name)).isoformat()
    evidence_path = evidence_sha = None
    if evidence_arg is not None:
        path = Path(evidence_arg).expanduser()
        if not path.is_file():
            raise ValidationError(f"evidence file {evidence_arg!r} does not exist", error_code="evidence_not_found", context={"path": evidence_arg})
        evidence_path, evidence_sha = str(path), _sha256_file(path)
    # The preview echoes the resolved instant; the next command carries it so a delayed commit
    # stores exactly these values and can never back-date the timeliness proof.
    flags = [("--year", getattr(args, "year", None)), ("--type", event_type), ("--jurisdiction", jurisdiction), ("--at", at_utc), ("--tz", tz_name), ("--evidence", evidence_arg)]
    timeliness = None
    if event_type in {"submitted", "accepted", "rejected"}:
        try:
            deadline = compute_deadline(conn, year, jurisdiction=jurisdiction or "federal", now=moment)
            timeliness = {
                "jurisdiction": deadline["jurisdiction"],
                "due_local": deadline["due_local"],
                "due_display": deadline["due_display"],
                "on_time": None if deadline["past_deadline"] is None else not deadline["past_deadline"],
                "minutes_before_deadline": deadline["minutes_remaining"],
                "checked": deadline["checked"],
            }
        except ValidationError as exc:
            timeliness = {"status": "unavailable", "error_code": exc.error_code, "message": exc.user_message}
    resolved = {"event": event_type, "year": year, "jurisdiction": jurisdiction, "at_utc": at_utc, "tz": tz_name, "local_time": local_time, "evidence_path": evidence_path, "evidence_sha256": evidence_sha}
    plan_rows = [{"table": "tax_gate_events", "pk": f"new:{event_type}:{at_utc}", "old": None, "new": resolved}]
    notes: list[str] = []
    if moment > _utc_now():
        notes.append(
            f"Warning: {at_utc} is in the future. A gate event records when something already happened; "
            "check --at and --tz against the confirmation page."
        )
    if timeliness is not None and timeliness.get("on_time") is False:
        notes.append(f"This is after the {timeliness['jurisdiction']} filing deadline ({timeliness['due_display']}).")
    elif timeliness is not None and timeliness.get("checked") is False:
        notes.append(f"The {timeliness['jurisdiction']} filing deadline is not checked by the product, so whether this was on time is not known.")
    handoff = None
    if event_type == "submitted":
        # Detective control (TAXPREP-GATE-ENFORCEMENT): an ungated submission is recorded, never refused.
        gated = tax_closeout.submission_gated(conn, year, jurisdiction, at_utc)
        handoff = {"handoff_issued_before": gated, "send_without_gate": not gated}
        if not gated:
            notes.append(
                f"No handoff token was issued before this submission: `tax handoff --gate send` never passed for TY{year}"
                f"{' ' + jurisdiction if jurisdiction else ''} before {at_utc}. It is recorded as sent without the review gate; "
                "`tax closeout checklist` reports it as P0 finding send_without_gate."
            )
    # Evidence files go into the agent artifact byte index as part of this same commit (one ledger batch,
    # so undo removes both), through the `agent artifact put` owner; an already-indexed file is reused.
    # The closeout manifest then finds them indexed instead of asking again.
    index_plan: dict[str, Any] | None = None
    if evidence_path is not None:
        existing_artifact = conn.execute("SELECT id, name FROM agent_artifacts WHERE sha256 = ? ORDER BY id LIMIT 1", (evidence_sha,)).fetchone()
        if existing_artifact is not None:
            notes.append(f"The evidence file is already in the agent artifact byte index ({existing_artifact['id']}); it is reused.")
        else:
            evidence_bytes = Path(evidence_path).read_bytes()
            evidence_name = Path(evidence_path).name
            try:
                evidence_magic = agent_artifacts.artifact_magic(evidence_bytes, evidence_name)
            except ValueError as exc:
                raise ValidationError(f"evidence file {evidence_arg!r}: {exc}", error_code="invalid_evidence", context={"path": evidence_arg}) from None
            index_plan = {
                "name": evidence_name,
                "sha256": evidence_sha,
                "rel_path": agent_artifacts.artifact_rel_path(evidence_sha, evidence_name),
                "size_bytes": len(evidence_bytes),
                "magic": evidence_magic,
            }
            plan_rows.append({"table": "agent_artifacts", "pk": f"new:{evidence_sha}", "old": None, "new": dict(index_plan)})
            notes.append(
                f"{'Indexed' if _is_commit(args) else 'Will index'} the evidence file into the agent artifact byte index: "
                f"{evidence_name} (sha256 {evidence_sha})."
            )
    note_text = "".join(f"\n{note}" for note in notes)

    def apply(applied: list[dict[str, Any]]) -> dict[str, Any]:
        if index_plan is not None:
            agent_artifacts.write_artifact_bytes(conn, index_plan["rel_path"], evidence_bytes)
            # The confirmation is the user's own evidence of what the agency answered.
            artifact = agent_artifacts.register_artifact(
                conn, sha256=index_plan["sha256"], rel_path=index_plan["rel_path"], name=index_plan["name"],
                size_bytes=index_plan["size_bytes"], magic=index_plan["magic"], producer="user",
            )
            applied.append({"table": "agent_artifacts", "pk": artifact["id"], "old": None, "new": artifact})
        stored = _insert_row(
            conn,
            "tax_gate_events",
            {
                "id": _new_id("tge"),
                "year": year,
                "event": event_type,
                "jurisdiction": jurisdiction,
                "at_utc": at_utc,
                "tz": tz_name,
                "local_time": local_time,
                "evidence_path": evidence_path,
                "evidence_sha256": evidence_sha,
                "reason": _text(getattr(args, "reason", None)),
            },
            applied,
        )
        return {"event": {key: stored[key] for key in ("id", "year", "event", "jurisdiction", "at_utc", "tz", "local_time", "evidence_path", "evidence_sha256")}, "timeliness": timeliness, "handoff": handoff}

    return _mutation(
        args,
        conn,
        op="tax.gate-event.record",
        tokens=tokens,
        flags=flags,
        selector={"year": year, "event": event_type, "at_utc": at_utc},
        plan_rows=plan_rows,
        preview_extra={"resolved": resolved, "timeliness": timeliness, "handoff": handoff},
        preview_report=f"tax gate-event record: {event_type} at {at_utc} ({local_time} {tz_name}); no changes written.{note_text}",
        apply=apply,
        commit_report=lambda _res, batch_id: f"tax gate-event record: {event_type} stored at {at_utc} ({local_time}) (batch {batch_id}).{note_text}",
        side_effects=["tax_gate_events"],
    )


# ---------------------------------------------------------------------------
# Handlers: entry verify / presend packet
# ---------------------------------------------------------------------------


def _load_payload_for_verify(conn: sqlite3.Connection, year: int, payload_arg: str | None) -> tuple[dict[str, Any], str | None, str | None]:
    """Frozen payload to verify against: ``--payload FILE`` (schema-validated) or the latest snapshot."""
    if payload_arg is not None:
        payload = _read_json_file(payload_arg, what="entry payload", error_code="invalid_entry_payload")
        try:
            import jsonschema  # noqa: PLC0415
        except ImportError:
            errors: list[str] = [] if isinstance(payload, dict) and "entry_payload" in payload else ["(root): 'entry_payload' is a required property"]
        else:
            validator = jsonschema.Draft202012Validator(load_entry_payload_schema())
            errors = [f"{'/'.join(str(p) for p in e.absolute_path) or '(root)'}: {e.message}" for e in validator.iter_errors(payload)]
        if errors:
            raise ValidationError("entry payload failed entry_payload.v1.json validation: " + "; ".join(errors[:6]), error_code="invalid_entry_payload", context={"errors": errors})
        snapshot_meta = payload.get("snapshot") or {}
        file_snap_id = _text(snapshot_meta.get("id"))
        file_snap_sha = _text(snapshot_meta.get("sha256"))
        db_snapshot = _snapshot(conn, year, file_snap_id) if file_snap_id else _snapshot(conn, year)
        if db_snapshot is None and file_snap_id is not None:
            db_snapshot = _snapshot(conn, year)
        if db_snapshot is not None:
            compare_keys = ("entry_payload", "do_not_enter", "human_only", "elections", "expected_totals")
            file_canonical = _canonical_json({k: payload.get(k) for k in compare_keys})
            db_canonical = _canonical_json({k: db_snapshot["payload"].get(k) for k in compare_keys})
            sha_matches = bool(file_snap_sha and _norm_sha(file_snap_sha) == _norm_sha(db_snapshot["sha256"]))
            if file_canonical != db_canonical or not sha_matches:
                raise ValidationError(
                    f"supplied --payload file does not match frozen snapshot {db_snapshot['id']} ({db_snapshot['sha256']})",
                    error_code="payload_snapshot_mismatch",
                    next_steps=[f"finance_cli tax filing-export --year {year} --freeze"],
                    context={"snapshot_id": db_snapshot["id"], "expected_sha256": db_snapshot["sha256"], "file_sha256": file_snap_sha},
                )
            return payload, db_snapshot["id"], db_snapshot["sha256"]
        return payload, file_snap_id, file_snap_sha
    snapshot = _snapshot(conn, year)
    if snapshot is None:
        raise ValidationError(
            f"No frozen filing snapshot for {year}; entry verify needs the frozen payload",
            error_code="snapshot_required",
            next_steps=[f"finance_cli tax filing-export --year {year} --freeze"],
        )
    payload = snapshot["payload"]
    for name in ("entry_payload", "do_not_enter", "expected_totals"):
        if name not in payload:
            raise ValidationError(f"frozen snapshot payload has no {name!r}", error_code="invalid_entry_payload")
    return payload, snapshot["id"], snapshot["sha256"]


def handle_entry_verify(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """``tax entry verify``: diff the readback log against the frozen payload (read-only unless --commit)."""
    year = _args_year(args)
    tax_profile.require_prep_mode(conn, year)
    tokens = _tokens(args, ("entry", "verify"))
    readback_arg = _text(getattr(args, "readback", None))
    payload_arg = _text(getattr(args, "payload", None))
    flags = [("--year", getattr(args, "year", None)), ("--readback", readback_arg), ("--payload", payload_arg)]
    if readback_arg is None:
        flags = [("--year", getattr(args, "year", None)), ("--readback", _Placeholder("<readback.json>")), ("--payload", payload_arg)]
        return _empty_preview(tokens, flags, op=ENTRY_VERIFY_OP, report=f"tax entry verify TY{year}: no --readback given; nothing to verify.")
    raw = _read_json_file(readback_arg, what="readback", error_code="invalid_readback")
    readback = normalize_readback(raw)
    readback_sha = _fingerprint(raw)
    payload, snapshot_id, snapshot_sha = _load_payload_for_verify(conn, year, payload_arg)
    limits = thresholds(conn)
    verify = verify_entry_readback(payload, readback, tolerance_cents=int(limits.get("totals_tolerance_cents", DEFAULT_TOTALS_TOLERANCE_CENTS)))
    readback_payments = _readback_payments(readback)
    tie = tie_readback_payments(conn, year, readback_payments)
    ready = bool(verify["ready"] and tie["ok"])
    result = {**verify, "ready": ready, "verify_ready": bool(verify["ready"]), "payments": tie}
    artifacts = _readback_artifacts(readback)
    stored_verify = {key: value for key, value in verify.items() if key != "matched"}
    stored_verify["matched_keys"] = [str(item["entry_key"]) for item in verify["matched"]]
    record = {
        "year": year,
        "kind": "entry_verify",
        "snapshot_id": snapshot_id,
        "snapshot_sha256": snapshot_sha,
        "readback_sha256": readback_sha,
        "verify_ready": bool(verify["ready"]),
        "ready": ready,
        "verify": stored_verify,
        "payments": readback_payments,
        "artifacts": artifacts,
        "software_values": _readback_software_values(readback),
    }
    plan_rows = [{"table": "tax_entry_verify", "pk": readback_sha, "old": None, "new": {"year": year, "snapshot_sha256": snapshot_sha, "readback_sha256": readback_sha, "ready": ready, "counts": verify["counts"]}}]
    counts = verify["counts"]
    report = (
        f"tax entry verify TY{year}: ready={ready}; matched {counts['matched']}/{counts['expected']}, "
        f"mismatched {counts['mismatched']}, missing {counts['missing']}, extra {counts['extra']}, "
        f"do_not_enter violations {counts['do_not_enter_violations']}, duplicate groups {counts['duplicate_groups']}, "
        f"payments tied={tie['ok']}."
    )
    details = _verify_delta_lines(result)
    details.extend(
        f"Not read back: {item['entry_key']} {item['statement']} ({item['expected']}); the readback row carries no "
        "statement_rows, so it was not compared - check it in the software"
        for item in verify["statements_not_read_back"]
    )
    details.extend(
        f"Compared: {item['entry_key']} {item['statement']} ({item['expected']}) matches the readback"
        for item in verify["statements_compared"]
    )
    state_needed = bool(_text(_live_fact_value(conn, year, "identity.state")))
    uncaptured = [
        f"{name} -> {_ARTIFACT_READBACK_FIELD[name]}"
        for name, (present, _digest) in _captured_artifacts(artifacts).items()
        if not present and (name != "state_summary" or state_needed)
    ]
    if uncaptured:
        details.append("Pre-send artifacts not captured in this readback (the gate's D8 needs them):")
        details.extend(f"  {line}" for line in uncaptured)
    details.extend(verification_scope_lines(verification_scope(conn, year, record)))
    report = "\n".join([report, *details])
    rerun = _next_command(tokens, flags).removesuffix(" --commit")
    fix_text = f"correct each difference in the tax software, capture a fresh readback, then re-run: {rerun}"
    blocked_text = "the gate stays blocked (D2-D4) until each difference is fixed or waived by the user"
    commit_suffix = f" Not ready: {blocked_text}. Next: {fix_text}" if not ready else ""

    def apply(_applied: list[dict[str, Any]]) -> dict[str, Any]:
        return {"recorded": True, "readback_sha256": readback_sha}

    response = _mutation(
        args,
        conn,
        op=ENTRY_VERIFY_OP,
        tokens=tokens,
        flags=flags,
        selector=record,
        plan_rows=plan_rows,
        preview_extra={"year": year, "readback_sha256": readback_sha, "snapshot_sha256": snapshot_sha, "result": result},
        preview_report=report,
        apply=apply,
        commit_report=lambda _res, batch_id: f"{report}\nRecorded (batch {batch_id}).{commit_suffix}",
        side_effects=["ledger_batches"],
    )
    if not _is_commit(args):
        commit_command = response["data"]["commit_command"]
        if ready:
            response["cli_report"] = f"{report}\nNext: {commit_command}"
        else:
            response["data"]["next"] = rerun
            response["cli_report"] = f"{report}\nNext: {fix_text}\nTo record this result as-is ({blocked_text}): {commit_command}"
    response["data"]["result"] = result
    response["data"]["readback_sha256"] = readback_sha
    response["summary"].update({"ready": ready, "unexplained": verify["unexplained"]})
    return response


def handle_presend_packet(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """``tax presend-packet``: packet manifest + ``explainer.json`` (recorded on --commit)."""
    year = _args_year(args)
    tax_profile.require_prep_mode(conn, year)
    tokens = _tokens(args, ("presend-packet",))
    output_dir = _text(getattr(args, "output_dir", None))
    flags = [("--year", getattr(args, "year", None)), ("--output-dir", output_dir)]
    packet = build_presend_packet(conn, year)
    manifest, explainer = packet["manifest"], packet["explainer"]
    snapshot_sha = (manifest.get("snapshot") or {}).get("sha256")
    plan_rows = [{"table": "tax_presend_packet", "pk": manifest["explainer_sha256"], "old": None, "new": {"year": year, "snapshot_sha256": snapshot_sha, "artifact_fields_present": manifest["artifact_fields_present"], "missing_artifact_fields": manifest["missing_artifact_fields"]}}]
    selector = {
        "year": year,
        "kind": "presend_packet",
        "snapshot_sha256": snapshot_sha,
        "readback_sha256": manifest["entry_readback_sha256"],
        "explainer_sha256": manifest["explainer_sha256"],
        "artifacts": manifest["artifacts"],
        "artifact_fields_present": manifest["artifact_fields_present"],
    }
    missing = manifest["missing_artifact_fields"]
    packet_line = (
        f"tax presend-packet TY{year}: required artifact fields "
        + ("all present" if manifest["artifact_fields_present"] else "missing: " + ", ".join(missing))
        + " (field presence only; this does not mean the return is complete or verified)."
    )
    verdict = manifest["reviewer_verdict"]
    captured_lines = [
        f"{name}: {info['captured_as']}" for name, info in manifest["artifacts"].items() if "captured_as" in info and info["required"]
    ]
    scope_lines = [
        *(
            [
                f"Summary pages as captured: {'; '.join(captured_lines)}"
                + (
                    f"; re-run tax entry verify to record how each page was captured: {_verify_command(year)}."
                    if any(info.get("captured_as") == "not recorded by this readback" for info in manifest["artifacts"].values())
                    else "."
                )
            ]
            if captured_lines
            else []
        ),
        f"Reviewer verdict: {verdict['label']}." if verdict else "Reviewer verdict: none recorded yet.",
        *(
            f"Needs a fresh decision: {item['item_id']} [{item['severity']}] {item['summary']} ({item['lapsed']})"
            for item in manifest["decisions_needing_fresh_decision"]
        ),
        *(
            [
                "For information: the handoff rested on these decisions, made for an earlier version (the handoff stands; "
                "a new handoff needs them decided again):",
                *(
                    f"  - {item['item_id']} [{item['severity']}] {item['summary']} ({item['recorded_status'].replace('_', ' ')} for {item['decided_for_snapshot']})"
                    for item in manifest["handoff_rested_on_lapsed"]
                ),
            ]
            if manifest["handoff_rested_on_lapsed"]
            else []
        ),
        *(["Waived by the user (current words only):", *waiver_lines(manifest["waivers"])] if manifest["waivers"] else []),
        *(["Explained by the user:", *explanation_lines(manifest["explanations"])] if manifest["explanations"] else []),
        *verification_scope_lines(manifest["verification_scope"]),
    ]

    if _is_commit(args) and snapshot_sha is None:
        raise ValidationError(
            f"No frozen filing snapshot for {year}; the pre-send packet needs one",
            error_code="snapshot_required",
            next_steps=[f"finance_cli tax filing-export --year {year} --freeze"],
        )

    def apply(_applied: list[dict[str, Any]]) -> dict[str, Any]:
        written: list[str] = []
        if output_dir is not None:
            target = Path(output_dir).expanduser()
            target.mkdir(parents=True, exist_ok=True)
            for name, content in (("explainer.json", explainer), ("manifest.json", manifest)):
                (target / name).write_text(json.dumps(content, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
                written.append(str(target / name))
        return {"packet_recorded": True, "files_written": written}

    response = _mutation(
        args,
        conn,
        op=PRESEND_PACKET_OP,
        tokens=tokens,
        flags=flags,
        selector=selector,
        plan_rows=plan_rows,
        preview_extra={"year": year, "manifest": manifest, "explainer": explainer},
        preview_report="\n".join([packet_line, *scope_lines, "Committing records this packet."]),
        apply=apply,
        commit_report=lambda _res, batch_id: "\n".join([f"{packet_line} Recorded (batch {batch_id}).", *scope_lines]),
        side_effects=["ledger_batches"],
    )
    response["data"].setdefault("manifest", manifest)
    response["data"].setdefault("explainer", explainer)
    response["summary"].update({"artifact_fields_present": manifest["artifact_fields_present"], "missing_artifact_fields": len(manifest["missing_artifact_fields"])})
    return response
