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

from . import tax_payments, tax_profile
from .advisory.tax_tables import UnsupportedTaxYear, default_prep_year, load_year
from .config import PACKAGE_TEMPLATE_DIR
from .exceptions import NotFoundError, ValidationError
from .ledger_guard import LedgerPlan, canonical_mutation_envelope, record_batch, resolve_backup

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
    reason = _text(getattr(args, "reason", None))
    if not reason:
        raise ValidationError(
            "--reason is required with --commit",
            error_code="missing_reason",
            next_steps=[f"finance_cli tax {command} --commit --reason <reason>"],
            context={"command": command},
        )
    return reason


def _tokens(args: Any, default: Sequence[str]) -> tuple[str, ...]:
    """CLI tokens after ``tax`` for the invoked leaf (``command_name`` default, else ``default``)."""
    name = getattr(args, "command_name", None)
    if isinstance(name, str) and name.startswith("tax."):
        return tuple(name.split(".")[1:])
    return tuple(default)


def _next_command(tokens: Sequence[str], flags: Sequence[tuple[str, Any]]) -> str:
    parts = ["finance_cli", "tax", *tokens]
    for flag, value in flags:
        if value is None or value is False:
            continue
        parts.append(flag)
        if value is not True:
            parts.append(shlex.quote(str(value)))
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
    sql = "SELECT * FROM tax_review_items WHERE year = ?"
    params: list[Any] = [year]
    if status is not None:
        sql += " AND status = ?"
        params.append(status)
    sql += " ORDER BY created_at ASC, rowid ASC"
    return [_public_item(row) for row in conn.execute(sql, params).fetchall()]


def _is_blocker_item(item: Mapping[str, Any]) -> bool:
    return item.get("severity") == "blocker" or item.get("kind") in _ACK_BLOCKER_KINDS


def _item_statuses(conn: sqlite3.Connection, year: int) -> dict[tuple[str, str], str]:
    """``(check_id, summary) -> status`` (later items win) for waiver/explanation lookups."""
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
    has_open = conn.execute(
        "SELECT 1 FROM tax_review_items WHERE year = ? AND status = 'open' AND severity IN ('blocker', 'major') LIMIT 1",
        (year,),
    ).fetchone()
    if has_open is not None:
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


def _plan_items(
    conn: sqlite3.Connection,
    year: int,
    source: str,
    items: Iterable[Mapping[str, Any]],
    review_id: str | None,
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
        key = (kind, check_id or "", _sha256_hex(summary))
        if key in seen:
            planned.append({"existing": seen[key], "row": None})
            continue
        existing = None
        for row in conn.execute(
            """
            SELECT * FROM tax_review_items
             WHERE year = ? AND source = ? AND kind = ? AND COALESCE(check_id, '') = ? AND status = 'open'
             ORDER BY created_at ASC, rowid ASC
            """,
            (year, source, kind, check_id or ""),
        ).fetchall():
            if _sha256_hex(str(row["summary"]).strip()) == key[2]:
                existing = _public_item(row)
                break
        if existing is not None:
            seen[key] = existing
            planned.append({"existing": existing, "row": None})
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


def open_items(
    conn: sqlite3.Connection,
    year: int | None = None,
    *,
    source: str = "reviewer",
    items: Sequence[Mapping[str, Any]] = (),
    review_id: str | None = None,
    _applied_rows: list[dict[str, Any]] | None = None,
    _commit: bool = True,
) -> list[dict[str, Any]]:
    """Idempotently open review items (the single store; CLI, MCP and gateway all call this).

    Idempotent on ``(year, source, kind, check_id or "", sha256(summary))``: an existing row with
    the same tuple is returned with ``"deduped": True`` instead of inserting a duplicate.  The
    keyword-only underscore parameters are for in-package callers that batch the write.
    """
    year = _resolve_year(year)
    planned = _plan_items(conn, year, source, items, review_id)
    new_rows = [entry["row"] for entry in planned if entry["row"] is not None]
    if new_rows:
        try:
            for row in new_rows:
                _insert_row(conn, "tax_review_items", row, _applied_rows)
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
            results.append({**entry["existing"], "deduped": True})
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


def _compare_entry(entry: Mapping[str, Any], row: Mapping[str, Any]) -> dict[str, Any] | None:
    """Mismatch dict for one expected payload entry vs its (latest) readback row, else None."""
    kind = entry.get("kind")
    key = entry["entry_key"]
    base = {"entry_key": key, "kind": kind, "page_title": row.get("page_title"), "worker_status": row.get("status")}
    if kind in {"amount", "document_box", "carryforward", "payment"}:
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
            missing.append({"entry_key": key, "kind": entry.get("kind"), "reason": "not_in_readback"})
            continue
        if row.get("status") == "human_entered" and entry.get("kind") not in {"payment"}:
            # Human-entered rows are the human's responsibility; they are not compared.
            matched.append({"entry_key": key, "kind": entry.get("kind"), "human_entered": True})
            continue
        problem = _compare_entry(entry, row)
        if problem is None:
            matched.append({"entry_key": key, "kind": entry.get("kind")})
        elif problem.get("reason") == "no_readback_value":
            missing.append({"entry_key": key, "kind": entry.get("kind"), "reason": "no_readback_value"})
        else:
            mismatched.append(problem)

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
    }
    unexplained = sum(counts[name] for name in counts if name not in {"expected", "matched"})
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
    }


def _verify_findings(verify: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Stable ``{ref, summary}`` findings for each unexplained verify delta."""
    findings: list[dict[str, Any]] = []
    for item in verify.get("mismatched") or []:
        if "expected_cents" in item:
            detail = f"expected {item.get('expected_cents')} cents, software shows {item.get('readback_cents')}"
        else:
            detail = f"expected {item.get('expected')!r}, software shows {item.get('readback')!r}"
        findings.append({"ref": f"mismatched:{item['entry_key']}", "summary": f"Entry {item['entry_key']} mismatched: {detail}"})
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

    The deadline is the end of the due date (local midnight) in ``identity.timezone`` (default
    ``America/New_York``), using the extended due date when ``identity.extension_filed``.  Math is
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
    if entry is None:
        raise ValidationError(
            f"No deadline table for jurisdiction {jur!r} in tax year {year}",
            error_code="unsupported_jurisdiction",
            context={"jurisdiction": jur, "known": sorted(tables.deadlines)},
        )
    source_url = entry.get("url")
    if entry.get("status") != "verified":
        raise ValidationError(
            f"The {jur} {year} deadline entry is {entry.get('status')!r}, not verified; verify live at "
            f"{source_url} before relying on it",
            error_code="deadline_unverified",
            next_steps=[f"verify live: {source_url}", f"finance_cli tax tables verify --year {year}"],
            context={"jurisdiction": jur, "year": year, "source_url": source_url, "status": entry.get("status")},
        )
    tz_name = _text(_live_fact_value(conn, year, "identity.timezone")) or DEFAULT_TIMEZONE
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
        "due_date": due_date.isoformat(),
        "due_local": due_end.isoformat(),
        "tz": tz_name,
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


def _deadline_jurisdictions(conn: sqlite3.Connection, year: int) -> list[str]:
    jurisdictions = ["federal"]
    state = _text(_live_fact_value(conn, year, "identity.state"))
    if state and state.upper() == "NY":
        jurisdictions.append("NY")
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
    """Build one check result; findings with a resolving item become ``waived``/explained."""
    definition = _check_def(checklist, check_id)
    default_severity = str(definition.get("severity", "blocker"))
    final: list[dict[str, Any]] = []
    for finding in findings:
        summary = f"{check_id}: {finding['summary']}"
        severity = str(finding.get("severity") or default_severity)
        resolved = bool(statuses) and statuses.get((check_id, summary)) in resolved_statuses
        final.append({"ref": finding["ref"], "summary": summary, "severity": severity, "waived": resolved})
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


def _yoy_findings(conn: sqlite3.Connection, year: int, snapshot: Mapping[str, Any] | None, record: Mapping[str, Any] | None, limits: Mapping[str, Any], checklist: Mapping[str, Any]) -> tuple[list[dict[str, Any]], bool]:
    """D6: lines whose YoY variance exceeds both thresholds. Returns (findings, evaluable)."""
    try:
        prior = conn.execute(
            "SELECT schedule_c_net_cents, agi_cents, total_income_cents, total_tax_cents "
            "FROM tax_prior_returns WHERE tax_year = ? AND supersedes_id IS NULL",
            (year - 1,),
        ).fetchone()
    except sqlite3.Error:
        return [], False
    if prior is None:
        return [], False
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
    for line in checklist.get("yoy_lines") or []:
        prior_value = prior[line["prior_field"]]
        if prior_value is None:
            continue
        key = next((candidate for candidate in line["current_keys"] if candidate in current), None)
        if key is None:
            continue
        delta = abs(current[key] - int(prior_value))
        if delta <= abs_limit:
            continue
        pct = (Decimal(delta) / Decimal(abs(int(prior_value)))) if int(prior_value) else Decimal("Infinity")
        if pct <= pct_limit:
            continue
        pct_text = "n/a (prior year was zero)" if pct.is_infinite() else f"{(pct * 100).quantize(Decimal('0.1'))}%"
        findings.append(
            {
                "ref": f"yoy:{line['prior_field']}",
                "severity": "major",
                # Prior-year AGI is sensitive: report the change, never the prior value itself.
                "summary": f"{line['label']} changed {pct_text} year over year (needs an explanation)",
            }
        )
    return findings, True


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
) -> dict[str, Any]:
    """Whether the frozen snapshot, entry readback or payments changed since the review."""
    reasons: list[str] = []
    if review is not None and review["state"] == "STALE":
        reasons.append("marked_stale")
    if review is not None and review["state"] in DRIFT_STATES:
        if review.get("snapshot_sha256") is None or snapshot is None or not _sha_equal(review["snapshot_sha256"], snapshot["sha256"]):
            reasons.append("snapshot_changed")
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
            add("D3", "fail", notes=f"{len(findings)} software total(s) not tied.", findings=findings)
        elif not (totals.get("checked") or totals.get("unchecked")):
            add("D3", "not_applicable", notes="The payload declares no expected totals.")
        else:
            add("D3", "pass", notes=f"{len(totals.get('checked') or [])} software total(s) within {totals.get('tolerance_cents')} cents.")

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
    yoy, evaluable = _yoy_findings(conn, year, snapshot, record, limits, checklist)
    if not evaluable:
        add("D6", "not_applicable", notes="No prior-year return on file to compare against.")
    elif yoy:
        add(
            "D6",
            "fail",
            notes=f"{len(yoy)} line(s) exceed the year-over-year thresholds.",
            findings=yoy,
            resolved_statuses=frozenset({"answered", "waived", "fixed", "deferred_post_filing"}),
        )
    else:
        add("D6", "pass", notes="Year-over-year variance within thresholds.")

    # D7 -- deadline.
    deadline_findings: list[dict[str, Any]] = []
    deadline_evidence: list[dict[str, Any]] = []
    for jurisdiction in _deadline_jurisdictions(conn, year):
        try:
            deadline = compute_deadline(conn, year, jurisdiction=jurisdiction, now=now)
        except ValidationError as exc:
            deadline_findings.append({"ref": f"deadline:{jurisdiction}", "summary": f"{jurisdiction} deadline cannot be evaluated: {exc.user_message}"})
            continue
        deadline_evidence.append({"kind": "url", "ref": str(deadline["source_url"]), "as_of": str(deadline["verified_on"])})
        if deadline["past_deadline"]:
            deadline_findings.append({"ref": f"deadline:{jurisdiction}", "summary": f"{jurisdiction} filing deadline {deadline['due_local']} has passed"})
    if deadline_findings:
        add("D7", "fail", notes="Past the filing deadline (or deadline unverifiable).", findings=deadline_findings, evidence=deadline_evidence)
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
    open_rows = _year_items(conn, year, status="open") + [
        {"id": f"planned:{index}", "kind": item.get("kind", "finding"), "severity": item.get("severity", "blocker"), "summary": item["summary"]}
        for index, item in enumerate(planned_items)
    ]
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
    for name in ("checks", "findings", "not_performed"):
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


def _next_for_item(item: Mapping[str, Any]) -> str:
    action = "answered --evidence-ref <turn_or_message_id>" if item.get("kind") == "user_question" else "fix"
    return f"finance_cli tax review disposition --item {item['id']} --action {action} --rationale <why> --commit --reason <reason>"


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
    drift = review_drift(conn, year, review, snapshot=snapshot, record=record)
    checks = run_deterministic_checks(
        conn,
        year,
        now=now,
        review=review,
        context={"snapshot": snapshot, "record": record, "packet": packet, "review": review, "drift": drift},
    )
    by_id = {check["id"]: check for check in checks}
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

    blockers: list[dict[str, Any]] = []
    if review is None:
        blockers.append({"id": "review_missing", "code": "G0", "gate": "G0", "summary": "No return review has been recorded.", "next": f"finance_cli tax review plan --year {year}"})
    elif not conditions["G0"] and drift["stale"]:
        blockers.append({"id": f"review:{review['id']}", "code": "D12", "gate": "G0", "summary": "The review is STALE (" + ", ".join(drift["reasons"]) + ").", "next": f"finance_cli tax review plan --year {year}"})
    elif not conditions["G0"] and review_state not in ACTIVE_REVIEW_STATES:
        blockers.append({"id": f"review:{review['id']}", "code": "G0", "gate": "G0", "summary": f"The review is {review_state}; submit a verdict.", "next": f"finance_cli tax review submit --year {year} --file <verdict.json>"})
    if review is not None and not conditions["G1"]:
        blockers.append({"id": f"verdict:{review['id']}", "code": "G1", "gate": "G1", "summary": f"Reviewer verdict is {verdict}; every blocker must be fixed or waived.", "next": f"finance_cli tax gate --year {year}"})
    for item in open_items_list:
        if _is_blocker_item(item):
            blockers.append({"id": item["id"], "item_id": item["id"], "code": item.get("check_id") or item["kind"], "gate": "G2", "kind": item["kind"], "severity": item["severity"], "summary": item["summary"], "next": _next_for_item(item)})
    for gate, check_ids in _GATE_CHECKS.items():
        for check_id in check_ids:
            check = by_id[check_id]
            if check_id in {"D10", "D11"} or check["status"] != "fail" or not check["blocking"]:
                continue
            for finding in check["findings"]:
                if finding["severity"] == "blocker" and not finding["waived"]:
                    blockers.append({"id": f"{check_id}:{finding['ref']}", "code": check_id, "gate": gate, "severity": "blocker", "summary": finding["summary"], "next": f"finance_cli tax review plan --year {year}"})
    if ack_needed and not ack_deadline:
        blockers.append({"id": "deadline_ack", "code": "G6", "gate": "G6", "summary": "The deadline is inside the acknowledgement window; hand off with --ack-deadline.", "next": f"finance_cli tax handoff --year {year} --gate send --ack-deadline"})

    if not can_hand_off:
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
        "stale_reasons": drift["reasons"],
        "distinctness": distinctness,
        "same_provider_disclosure": bool(d9.get("same_provider_disclosure")),
        "conditions": conditions,
        "blockers": blockers,
        "open_items": open_items_list,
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
    if review is None or review["state"] not in DRIFT_STATES:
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

_PROFIT_LINES: tuple[tuple[str, str], ...] = (
    ("1", "Gross receipts"),
    ("2", "Returns and allowances"),
    ("4", "Cost of goods sold"),
    ("7", "Gross income"),
    ("28", "Total expenses"),
    ("29", "Tentative profit"),
    ("30", "Home office"),
    ("31", "Net profit"),
)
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
    """SE tax and QBI shown as estimates only (the filing software computes the real figures)."""
    se: dict[str, Any] = {"mode": "estimate", "label": "Self-employment tax (estimate; the filing software computes the real figure)", "amount_cents": None, "basis": "Schedule C net profit"}
    qbi: dict[str, Any] = {"mode": "estimate", "label": "QBI deduction (estimate; the filing software computes the real figure)", "amount_cents": None, "basis": "Schedule C net profit less half of SE tax"}
    if net_profit_cents is None:
        reason = "no frozen Schedule C net profit"
        return {"se_tax": {**se, "status": "unavailable", "reason": reason}, "qbi": {**qbi, "status": "unavailable", "reason": reason}}
    try:
        from .commands import biz_cmd  # noqa: PLC0415 - heavy, only for the estimate

        config = tax_profile.get_tax_config(conn, year)
        se_result = biz_cmd._compute_se_tax(int(net_profit_cents), config, year)  # noqa: SLF001
        se = {**se, "amount_cents": int(se_result["total_se_cents"]), "deductible_half_cents": int(se_result["deductible_half_cents"])}
    except Exception as exc:  # noqa: BLE001 - estimates are best-effort
        se = {**se, "status": "unavailable", "reason": f"{type(exc).__name__}: {exc}"}
        return {"se_tax": se, "qbi": {**qbi, "status": "unavailable", "reason": "SE tax estimate unavailable"}}
    try:
        status_name = _FILING_STATUS_NAMES.get(str(config.get("filing_status", "single")).lower(), "single")
        standard = int(load_year(year).standard_deduction[status_name])
        half = int(se["deductible_half_cents"])
        qbi_result = biz_cmd._compute_qbi(int(net_profit_cents), half, 0, int(net_profit_cents) - half, standard, status_name, year)  # noqa: SLF001
        qbi = {**qbi, "amount_cents": int(qbi_result["qbi_deduction_cents"]), "warnings": list(qbi_result.get("warnings") or [])}
    except Exception as exc:  # noqa: BLE001
        qbi = {**qbi, "status": "unavailable", "reason": f"{type(exc).__name__}: {exc}"}
    return {"se_tax": se, "qbi": qbi}


def build_explainer(conn: sqlite3.Connection, year: int | None = None, *, snapshot: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """``explainer.json``: profit waterfall, labeled estimates, carryforwards, home-office comparison."""
    year = _resolve_year(year)
    if snapshot is None:
        snapshot = _snapshot(conn, year)
    amounts: dict[str, int] = {}
    if snapshot is not None and snapshot.get("payload"):
        for entry in snapshot["payload"].get("entry_payload") or []:
            if entry.get("kind") == "amount" and "amount_cents" in entry:
                amounts[str(entry["entry_key"])] = int(entry["amount_cents"])
    steps = [
        {"line": f"schedule_c.line_{number}", "label": label, "amount_cents": amounts[f"schedule_c.line_{number}"]}
        for number, label in _PROFIT_LINES
        if f"schedule_c.line_{number}" in amounts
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
        "carryforwards": {**carry_status, "items": carryforwards},
        "home_office_comparison": home_office,
    }


def _summary_present(titles: Sequence[str], needle: str) -> bool:
    return any(needle in _norm_text(title) for title in titles)


def build_presend_packet(conn: sqlite3.Connection, year: int | None = None, *, record: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Pre-send packet manifest plus ``explainer.json`` (deterministic; read-only)."""
    year = _resolve_year(year)
    checklist = load_review_checklist()
    snapshot = _snapshot(conn, year)
    if record is None:
        record = _latest_record(conn, ENTRY_VERIFY_OP, year)
    explainer = build_explainer(conn, year, snapshot=snapshot)
    explainer_sha = _fingerprint(explainer)
    captured = (record or {}).get("artifacts") or {}
    titles = captured.get("summary_titles") or []
    state = (_text(_live_fact_value(conn, year, "identity.state")) or "").upper()
    state_titles = [title for title in titles if "federal" not in _norm_text(title)]
    present = {
        "diagnostics": (int(captured.get("diagnostics") or 0) > 0, None),
        "federal_summary": (_summary_present(titles, "federal tax summary"), None),
        "state_summary": (bool(state_titles), None),
        "worksheets": (int(captured.get("worksheets") or 0) > 0, None),
        "printed_return": (bool(captured.get("printed_return_sha256")), captured.get("printed_return_sha256")),
        "explainer": (True, _norm_sha(explainer_sha)),
    }
    artifacts: dict[str, Any] = {}
    for required in checklist["required_artifacts"]:
        is_present, digest = present.get(required["id"], (False, None))
        artifacts[required["id"]] = {
            "title": required["title"],
            "severity": required["severity"],
            "required": required["id"] != "state_summary" or bool(state),
            "present": bool(is_present),
            "sha256": digest,
        }
    payments = tie_readback_payments(conn, year, (record or {}).get("payments") or []) if record else None
    review = _latest_review(conn, year)
    dispositions = []
    if review is not None:
        for row in conn.execute(
            """
            SELECT d.id, d.item_id, d.action, d.by_actor, d.rationale, d.evidence_ref
              FROM tax_review_dispositions d JOIN tax_review_items i ON i.id = d.item_id
             WHERE i.year = ? ORDER BY d.created_at ASC, d.rowid ASC
            """,
            (year,),
        ).fetchall():
            dispositions.append(_row_dict(row))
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
        "reviewer_verdict": {"review_id": review["id"], "verdict": review["verdict"], "state": review["state"]} if review else None,
        "dispositions": dispositions,
        "deadline": deadline,
        "explainer_sha256": explainer_sha,
        "complete": all(item["present"] for item in artifacts.values() if item["required"]),
        "missing": sorted(name for name, item in artifacts.items() if item["required"] and not item["present"]),
    }
    return {"manifest": manifest, "explainer": explainer}


def build_handoff_message(conn: sqlite3.Connection, year: int, status: Mapping[str, Any], explainer: Mapping[str, Any]) -> str:
    """Plain-language handoff text: verdict, waived items verbatim, post-filing items, deadline, explainer."""
    lines = [f"Return review gate for {year}: PASSED ({status['status']})."]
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
    waived = conn.execute(
        """
        SELECT i.summary, i.check_id, d.user_ack, d.amendment_plan_json, d.rationale
          FROM tax_review_dispositions d JOIN tax_review_items i ON i.id = d.item_id
         WHERE i.year = ? AND d.action = 'waive' AND i.status = 'waived'
         ORDER BY d.created_at ASC, d.rowid ASC
        """,
        (year,),
    ).fetchall()
    if waived:
        lines.append("Waived items (your words, verbatim):")
        for row in waived:
            plan = json.loads(row["amendment_plan_json"]) if row["amendment_plan_json"] else {}
            lines.append(f"- {row['summary']} -- you said: \"{row['user_ack']}\"; if this is wrong: {plan.get('if_wrong', 'n/a')} (owner: {plan.get('owner', 'n/a')}).")
    deferred = [item for item in _year_items(conn, year) if item["status"] == "deferred_post_filing"]
    if deferred:
        lines.append("Open items to handle after filing:")
        lines.extend(f"- {item['summary']}" for item in deferred)
    deadline = status.get("deadline") or {}
    if deadline.get("due_local"):
        note = f"Deadline ({deadline.get('jurisdiction')}): {deadline['due_local']} ({deadline.get('tz')}); {deadline.get('minutes_remaining')} minutes remaining."
        if deadline.get("ack_required"):
            note += " You acknowledged the deadline window."
        lines.append(note)
    waterfall = explainer.get("profit_waterfall") or {}
    if waterfall.get("steps"):
        lines.append("Profit waterfall: " + "; ".join(f"{step['label']} {_dollars(step['amount_cents'])}" for step in waterfall["steps"]) + ".")
    estimates = explainer.get("estimates") or {}
    for name in ("se_tax", "qbi"):
        item = estimates.get(name) or {}
        if item.get("amount_cents") is not None:
            lines.append(f"{item['label']}: about {_dollars(item['amount_cents'])}.")
    carry = (explainer.get("carryforwards") or {}).get("items") or []
    if carry:
        lines.append("Carryforwards: " + "; ".join(f"{item['item']} {_dollars(item['amount_cents'])}" for item in carry) + ".")
    home = explainer.get("home_office_comparison") or {}
    if home.get("status") == "ok" and home.get("preferred_method"):
        lines.append(f"Home office: the {home['preferred_method']} method is better by {_dollars(abs(home.get('dollar_impact_cents') or 0))}.")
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
    }


def _sampling_plan(snapshot: Mapping[str, Any] | None, checklist: Mapping[str, Any]) -> dict[str, Any]:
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
    return {"top_n": top_n, "random_k": random_k, "seed": seed, "top": top, "random": picked}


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
    flags = [("--year", getattr(args, "year", None)), ("--snapshot", snapshot_id)]
    checklist = load_review_checklist()
    snapshot = _snapshot(conn, year, snapshot_id)
    record = _latest_record(conn, ENTRY_VERIFY_OP, year)
    checks = run_deterministic_checks(conn, year, phase="plan", context={"snapshot": snapshot, "record": record})
    state = (_text(_live_fact_value(conn, year, "identity.state")) or "").upper()
    state_checklist = load_state_checklist(state) if state else None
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
        agent_checks.append(item)
    sampling = _sampling_plan(snapshot, checklist)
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
        preview_report=f"tax review plan TY{year}: work order for {state_note}; {sum(1 for c in checks if c['status'] == 'fail')} deterministic check(s) failing.",
        apply=apply,
        commit_report=lambda result, batch_id: f"tax review plan TY{year}: review {result['review_id']} REVIEW_REQUESTED (batch {batch_id}).",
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
        return _empty_preview(tokens, flags, op="tax.review.submit", report=f"tax review submit TY{year}: no --file given; nothing to validate.")
    payload = _read_json_file(file_arg, what="verdict", error_code="invalid_verdict_file")
    require_valid_verdict(payload)
    if int(payload["year"]) != year:
        raise ValidationError(f"verdict is for tax year {payload['year']}, not {year}", error_code="verdict_year_mismatch", context={"verdict_year": payload["year"], "year": year})
    snapshot = _snapshot(conn, year)
    record = _latest_record(conn, ENTRY_VERIFY_OP, year)
    if snapshot is None or not _sha_equal(payload["snapshot_sha256"], snapshot["sha256"]):
        raise ValidationError(
            "verdict reviewed a different snapshot than the latest frozen snapshot; request a new review",
            error_code="snapshot_mismatch",
            next_steps=[f"finance_cli tax review plan --year {year} --commit --reason <reason>"],
            context={"verdict_snapshot_sha256": payload["snapshot_sha256"], "current_snapshot_sha256": snapshot["sha256"] if snapshot else None},
        )
    if record is not None and not _sha_equal(payload["entry_readback_sha256"], record.get("readback_sha256")):
        raise ValidationError(
            "verdict reviewed a different entry readback than the latest verified readback",
            error_code="readback_mismatch",
            next_steps=[f"finance_cli tax entry verify --year {year} --readback <file> --commit --reason <reason>"],
            context={"verdict_readback_sha256": payload["entry_readback_sha256"], "current_readback_sha256": record.get("readback_sha256")},
        )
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
    planned = _plan_items(conn, year, "reviewer", candidates, None)
    new_items = [entry["row"] for entry in planned if entry["row"] is not None]
    # Second pass: D10/D11 account for the items about to be opened.
    deterministic = run_deterministic_checks(
        conn, year, payload=payload, distinctness_mode=distinctness_mode, planned_items=new_items, context={"snapshot": snapshot, "record": record}
    )
    d9 = next(check for check in deterministic if check["id"] == "D9")
    reviewer = payload["reviewer"]
    author = payload["author"]
    report = _attach_checks(payload, deterministic)
    report_json = _canonical_json(report)
    latest = _latest_review(conn, year)
    reuse = latest if latest is not None and latest["state"] == "REVIEW_REQUESTED" and _sha_equal(latest.get("snapshot_sha256"), snapshot["sha256"]) else None
    has_open = bool(new_items) or conn.execute(
        "SELECT 1 FROM tax_review_items WHERE year = ? AND status = 'open' AND severity IN ('blocker', 'major') LIMIT 1", (year,)
    ).fetchone() is not None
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
        {"table": "tax_reviews", "pk": "review", "old": {"state": reuse["state"] if reuse else None}, "new": {"state": target_state, "verdict": payload["verdict"], "report_sha256": values["report_sha256"], "snapshot_sha256": snapshot["sha256"]}}
    ] + [
        {"table": "tax_review_items", "pk": f"new:{_sha256_hex((row['check_id'] or '') + row['summary'])[:16]}", "old": None, "new": {"kind": row["kind"], "severity": row["severity"], "check_id": row["check_id"], "summary": row["summary"]}}
        for row in new_items
    ]

    def apply(applied: list[dict[str, Any]]) -> dict[str, Any]:
        stale_ids = [rid for rid in _stale_updates(conn, year, applied) if reuse is None or rid != reuse["id"]]
        if reuse is not None:
            review_id = reuse["id"]
            _update_row(conn, "tax_reviews", review_id, values, applied)
        else:
            review_id = _new_id("trv")
            _insert_row(conn, "tax_reviews", {"id": review_id, "year": year, **values}, applied)
        opened = open_items(conn, year, source="reviewer", items=candidates, review_id=review_id, _applied_rows=applied, _commit=False)
        _reconcile_state(conn, year, applied)
        final = _get_review(conn, review_id)
        return {
            "review_id": review_id,
            "state": final["state"],
            "verdict": payload["verdict"],
            "items_opened": [{"id": item["id"], "severity": item["severity"], "check_id": item["check_id"], "deduped": item["deduped"]} for item in opened],
            "stale_review_ids": stale_ids,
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
            "distinctness": distinctness,
            "same_provider_disclosure": bool(d9.get("same_provider_disclosure")),
        },
        preview_report=f"tax review submit TY{year}: verdict {payload['verdict']}; deterministic failures: {', '.join(failing) or 'none'}; {len(new_items)} item(s) to open.",
        apply=apply,
        commit_report=lambda res, batch_id: f"tax review submit TY{year}: review {res['review_id']} now {res['state']} (batch {batch_id}).",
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
        return _empty_preview(tokens, flags, op="tax.review.item-add", report=f"tax review item TY{year}: no --summary given; nothing to open.")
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
    plan_rows = [
        {"table": "tax_review_items", "pk": f"new:{_sha256_hex(summary)[:16]}", "old": None, "new": {"year": year, "source": source, "kind": row["kind"], "severity": row["severity"], "check_id": row["check_id"], "summary": summary}}
        for row in new_rows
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
        preview_report=f"tax review item TY{year}: would open {item['kind']} ({item['severity']}): {summary}" if new_rows else f"tax review item TY{year}: an identical item already exists; nothing to open.",
        apply=apply,
        commit_report=lambda res, batch_id: f"tax review item TY{year}: item {res['item']['id']} {'already existed' if res['deduped'] else 'opened'} (batch {batch_id}).",
        side_effects=["tax_review_items"] if new_rows else [],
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
        return _empty_preview(tokens, flags, op="tax.review.disposition", report="tax review disposition: no --item given; nothing to disposition.")
    if action not in ACTIONS:
        raise ValidationError(f"--action must be one of {', '.join(ACTIONS)}; got {action!r}", error_code="invalid_action", context={"action": action})
    by = by or "agent"
    if by not in {"agent", "user"}:
        raise ValidationError("--by must be agent or user", error_code="invalid_actor", context={"by": by})
    if rationale is None:
        raise ValidationError("--rationale is required", error_code="missing_rationale", next_steps=["finance_cli tax review disposition --help"])
    row = conn.execute("SELECT * FROM tax_review_items WHERE id = ?", (item_id,)).fetchone()
    if row is None:
        raise NotFoundError(f"No review item {item_id!r}", error_code="item_not_found", next_steps=["finance_cli tax gate"], context={"item_id": item_id})
    item = _public_item(row)
    year = int(item["year"])
    tax_profile.require_prep_mode(conn, year)
    if item["status"] != "open":
        raise ValidationError(f"item {item_id} is already {item['status']}", error_code="item_not_open", context={"item_id": item_id, "status": item["status"]})
    blocker = _is_blocker_item(item)
    amendment_plan: dict[str, Any] | None = None
    if action == "answered":
        if item["kind"] != "user_question":
            raise ValidationError("only user_question items can be marked answered", error_code="answered_only_for_user_question", context={"kind": item["kind"]})
        if evidence_ref is None:
            raise ValidationError(
                "answering a user question requires --evidence-ref naming the turn/message id of the visible reply",
                error_code="evidence_ref_required",
                next_steps=[f"finance_cli tax review disposition --item {item_id} --action answered --evidence-ref <turn_or_message_id> --rationale <why> --commit --reason <reason>"],
            )
    elif item["kind"] == "user_question" and action == "fix":
        raise ValidationError("a user question is resolved with --action answered, not fix", error_code="question_requires_answered")
    if action == "defer_post_filing" and blocker:
        raise ValidationError(
            "a blocker cannot be deferred to after filing ('amend later' is not a resolution)",
            error_code="blocker_defer_forbidden",
            next_steps=[f"finance_cli tax review disposition --item {item_id} --action fix --rationale <why>", f"finance_cli tax review disposition --item {item_id} --action waive --by user --user-ack '<quote>' --amendment-plan '<json>'"],
            context={"item_id": item_id},
        )
    if action == "waive":
        if blocker:
            if by != "user":
                raise ValidationError("waiving a blocker requires --by user", error_code="waiver_requires_user", context={"item_id": item_id})
            if user_ack is None:
                raise ValidationError("waiving a blocker requires --user-ack with the user's verbatim words", error_code="waiver_requires_ack", context={"item_id": item_id})
            amendment_plan = _parse_amendment_plan(plan_arg)
        elif plan_arg is not None and _text(plan_arg if not isinstance(plan_arg, Mapping) else "x"):
            amendment_plan = _parse_amendment_plan(plan_arg)
    if action == "fix":
        match = _D_CHECK_RE.fullmatch(str(item.get("check_id") or ""))
        if match:
            checks = run_deterministic_checks(conn, year)
            origin = next((check for check in checks if check["id"] == item["check_id"]), None)
            still_failing = origin is not None and origin["status"] == "fail" and any(
                finding["summary"] == item["summary"] and not finding["waived"] for finding in origin["findings"]
            )
            if still_failing:
                raise ValidationError(
                    f"{item['check_id']} still fails for this item; fix the return and re-verify before marking it fixed",
                    error_code="fix_not_effective",
                    next_steps=[f"finance_cli tax review plan --year {year}"],
                    context={"item_id": item_id, "check_id": item["check_id"]},
                )
        elif blocker and (
            item.get("source") in {"reviewer", "advisor"}
            or item.get("kind") == "advisor_blocker"
            or item.get("review_id") is not None
            or re.fullmatch(r"A\d+", str(item.get("check_id") or "")) is not None
        ):
            latest = _latest_review(conn, year)
            meta_entry = next(
                (
                    entry
                    for entry in (item.get("evidence") or [])
                    if isinstance(entry, Mapping) and entry.get("kind") == "meta"
                ),
                {},
            )
            preexisting = meta_entry.get("preexisting_review_ids")
            if isinstance(preexisting, list):
                forbidden_ids = {str(rid) for rid in preexisting}
                if item.get("review_id") is not None:
                    forbidden_ids.add(str(item["review_id"]))
                confirmed = (
                    latest is not None
                    and latest["verdict"] in {"GO", "GO_WITH_CONDITIONS"}
                    and str(latest["id"]) not in forbidden_ids
                )
            elif item.get("review_id") is not None:
                confirmed = (
                    latest is not None
                    and latest["id"] != item["review_id"]
                    and latest["verdict"] in {"GO", "GO_WITH_CONDITIONS"}
                    and str(latest.get("submitted_at") or latest.get("created_at") or "") > str(item.get("created_at") or "")
                )
            else:
                confirmed = (
                    latest is not None
                    and latest["verdict"] in {"GO", "GO_WITH_CONDITIONS"}
                    and str(latest.get("submitted_at") or latest.get("created_at") or "") > str(item.get("created_at") or "")
                )
            if not confirmed:
                raise ValidationError(
                    "fixing a reviewer or advisor blocker requires reviewer confirmation (a subsequent GO/GO_WITH_CONDITIONS review after fixing the return) or a user waiver (--action waive --by user --user-ack ...)",
                    error_code="fix_requires_reviewer_confirmation",
                    next_steps=[
                        f"finance_cli tax review submit --year {year} --file <verdict.json> --commit --reason <why>",
                        f"finance_cli tax review disposition --item {item_id} --action waive --by user --user-ack '<quote>' --amendment-plan '<json>' --commit --reason <why>",
                    ],
                    context={"item_id": item_id, "check_id": item.get("check_id"), "review_id": item.get("review_id")},
                )
    new_status = ACTION_STATUS[action]
    disposition_id = _new_id("trd")
    plan_rows = [
        {"table": "tax_review_dispositions", "pk": f"new:{item_id}:{action}", "old": None, "new": {"item_id": item_id, "action": action, "by_actor": by}},
        {"table": "tax_review_items", "pk": item_id, "old": {"status": "open"}, "new": {"status": new_status}},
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
        selector={"item_id": item_id, "action": action, "year": year},
        plan_rows=plan_rows,
        preview_extra={"item": {"id": item_id, "kind": item["kind"], "severity": item["severity"], "summary": item["summary"]}, "action": action, "by": by, "would_set_status": new_status},
        preview_report=f"tax review disposition: item {item_id} would become {new_status}.",
        apply=apply,
        commit_report=lambda _res, batch_id: f"tax review disposition: item {item_id} {new_status} (batch {batch_id}).",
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
    failing = [gate for gate, ok in status["conditions"].items() if not ok]
    report = [f"Tax review gate TY{year}: {status['status']} (can_hand_off={status['can_hand_off']})", f"Review: {status['review_state']} verdict={status['verdict']} distinctness={status['distinctness']}"]
    if failing:
        report.append("Unmet conditions: " + ", ".join(failing))
    report.extend(f"[{blocker['gate']}/{blocker['code']}] {blocker['summary']} Next: {blocker.get('next')}" for blocker in status["blockers"])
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
    flags = [("--year", getattr(args, "year", None)), ("--gate", gate), ("--ack-deadline", ack)]
    if gate is None:
        return _empty_preview(tokens, flags, op="tax.handoff", report=f"tax handoff TY{year}: no --gate given; pass --gate send.")
    if gate != "send":
        raise ValidationError(f"--gate must be 'send'; got {gate!r}", error_code="invalid_gate", context={"gate": gate})
    status = gate_status(conn, year, ack_deadline=ack)
    if not status["can_hand_off"]:
        raise ValidationError(
            f"tax handoff refused for {year}: {len(status['blockers'])} gate blocker(s) ({', '.join(g for g, ok in status['conditions'].items() if not ok)} unmet)",
            error_code="gate_blocked",
            next_steps=[blocker["next"] for blocker in status["blockers"] if blocker.get("next")][:10] or [f"finance_cli tax gate --year {year}"],
            context={"year": year, "blockers": status["blockers"], "conditions": status["conditions"]},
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
        selector={"year": year, "review_id": review["id"], "snapshot_sha256": status["snapshot_sha256"], "ack_deadline": ack},
        plan_rows=plan_rows,
        preview_extra={"year": year, "gate": status, "handoff_message": message, "would_issue_token": True, "explainer": explainer},
        preview_report=f"tax handoff TY{year}: gate passed ({status['status']}); a token would be issued.",
        apply=apply,
        commit_report=lambda res, batch_id: f"tax handoff TY{year}: token {res['token']} issued (batch {batch_id}).\n{message}",
        side_effects=["tax_gate_events", "tax_reviews"],
    )


def handle_deadline(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    """``tax deadline``: ungated read-only deadline in the taxpayer's timezone."""
    year = _args_year(args)
    result = compute_deadline(conn, year, jurisdiction=getattr(args, "jurisdiction", None) or "federal")
    note = ""
    if result["ack_required"]:
        note = " Inside the acknowledgement window: `tax handoff` needs --ack-deadline."
    elif result["past_deadline"]:
        note = " The deadline has passed."
    return {
        "data": result,
        "summary": {"status": result["status"], "minutes_remaining": result["minutes_remaining"], "ack_required": result["ack_required"]},
        "cli_report": (
            f"{result['jurisdiction']} TY{year} deadline {result['due_local']} ({result['tz']}, "
            f"{'extended' if result['extended'] else 'original'}): {result['minutes_remaining']} minutes remaining.{note} "
            f"Source: {result['source_url']} (verified {result['verified_on']})."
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
    bare_flags = [("--year", getattr(args, "year", None)), ("--type", event_type), ("--jurisdiction", jurisdiction), ("--at", _text(getattr(args, "at", None))), ("--tz", _text(getattr(args, "tz", None))), ("--evidence", evidence_arg)]
    if event_type is None:
        return _empty_preview(tokens, bare_flags, op="tax.gate-event.record", report=f"tax gate-event record TY{year}: no --type given; nothing to record.")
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
            timeliness = {"jurisdiction": deadline["jurisdiction"], "due_local": deadline["due_local"], "on_time": not deadline["past_deadline"], "minutes_before_deadline": deadline["minutes_remaining"]}
        except ValidationError as exc:
            timeliness = {"status": "unavailable", "error_code": exc.error_code, "message": exc.user_message}
    resolved = {"event": event_type, "year": year, "jurisdiction": jurisdiction, "at_utc": at_utc, "tz": tz_name, "local_time": local_time, "evidence_path": evidence_path, "evidence_sha256": evidence_sha}
    plan_rows = [{"table": "tax_gate_events", "pk": f"new:{event_type}:{at_utc}", "old": None, "new": resolved}]

    def apply(applied: list[dict[str, Any]]) -> dict[str, Any]:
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
        return {"event": {key: stored[key] for key in ("id", "year", "event", "jurisdiction", "at_utc", "tz", "local_time", "evidence_path", "evidence_sha256")}, "timeliness": timeliness}

    return _mutation(
        args,
        conn,
        op="tax.gate-event.record",
        tokens=tokens,
        flags=flags,
        selector={"year": year, "event": event_type, "at_utc": at_utc},
        plan_rows=plan_rows,
        preview_extra={"resolved": resolved, "timeliness": timeliness},
        preview_report=f"tax gate-event record: {event_type} at {at_utc} ({local_time} {tz_name}); no changes written.",
        apply=apply,
        commit_report=lambda _res, batch_id: f"tax gate-event record: {event_type} stored at {at_utc} ({local_time}) (batch {batch_id}).",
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
        "software_values": {
            key: cents
            for key, row in _latest_rows_by_key(readback["entries"]).items()
            if key in _yoy_keys() and (cents := _row_cents(row)) is not None
        },
    }
    plan_rows = [{"table": "tax_entry_verify", "pk": readback_sha, "old": None, "new": {"year": year, "snapshot_sha256": snapshot_sha, "readback_sha256": readback_sha, "ready": ready, "counts": verify["counts"]}}]
    counts = verify["counts"]
    report = (
        f"tax entry verify TY{year}: ready={ready}; matched {counts['matched']}/{counts['expected']}, "
        f"mismatched {counts['mismatched']}, missing {counts['missing']}, extra {counts['extra']}, "
        f"do_not_enter violations {counts['do_not_enter_violations']}, duplicate groups {counts['duplicate_groups']}, "
        f"payments tied={tie['ok']}."
    )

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
        commit_report=lambda _res, batch_id: f"{report} Recorded (batch {batch_id}).",
        side_effects=["ledger_batches"],
    )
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
    plan_rows = [{"table": "tax_presend_packet", "pk": manifest["explainer_sha256"], "old": None, "new": {"year": year, "snapshot_sha256": snapshot_sha, "complete": manifest["complete"], "missing": manifest["missing"]}}]
    selector = {
        "year": year,
        "kind": "presend_packet",
        "snapshot_sha256": snapshot_sha,
        "readback_sha256": manifest["entry_readback_sha256"],
        "explainer_sha256": manifest["explainer_sha256"],
        "artifacts": manifest["artifacts"],
        "complete": manifest["complete"],
    }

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
        preview_report=f"tax presend-packet TY{year}: packet {'complete' if manifest['complete'] else 'incomplete (missing: ' + ', '.join(manifest['missing']) + ')'}.",
        apply=apply,
        commit_report=lambda _res, batch_id: f"tax presend-packet TY{year}: packet recorded (batch {batch_id}); missing: {', '.join(manifest['missing']) or 'none'}.",
        side_effects=["ledger_batches"],
    )
    response["data"].setdefault("manifest", manifest)
    response["data"].setdefault("explainer", explainer)
    response["summary"].update({"complete": manifest["complete"], "missing": len(manifest["missing"])})
    return response
