"""Tax closeout: versioned, hash-verified post-filing record (03 D8 / T16).

``tax closeout manifest|record-filing|finalize`` preview by default and persist a
``tax_closeouts`` row plus a ``ledger_batches`` row on ``--commit --reason``;
``tax closeout checklist`` is read-only. Manifest generation never deletes or
moves a file: it hashes and classifies the archive directory and *proposes* a
``review_only_cleanup`` list. Every manifest ``sha256`` must resolve to the
``agent_artifacts`` byte index. A finalized row is immutable (also enforced by the
``tax_closeouts_immutable_when_final`` trigger); later changes insert a new
``version`` with ``supersedes_id``.

Closeout only *reads* ``tax_gate_events`` / ``tax_reviews`` / ``tax_filing_snapshots``.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shlex
import sqlite3
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from . import tax_profile
from .advisory.tax_tables import UnsupportedTaxYear, default_prep_year, load_year
from .exceptions import ValidationError
from .ledger_guard import LedgerPlan, LedgerRowChange, canonical_mutation_envelope, commit_plan

FILE_CLASSES: tuple[str, ...] = ("source", "workpaper", "return", "evidence", "review")
FILING_STATUSES: tuple[str, ...] = ("submitted", "accepted", "rejected", "unknown")
FEDERAL_JURISDICTION = "US-FED"

_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_JURISDICTION = re.compile(r"[A-Z]{2}-[A-Z][A-Z0-9-]*\Z")
_ATTACH_NAME = re.compile(r"[a-z][a-z0-9_]*\Z")
_RESERVED_ATTACHMENTS = frozenset({"snapshot", "gate"})
_VALUELESS_FACT_STATUSES = frozenset({"unknown", "declined"})
_READ_CHUNK = 1024 * 1024
_RESOLVE_CHUNK = 500
_PUT_FILES_PER_COMMAND = 20
_PUT_MAX_COMMANDS = 5

# Classification rules (data, evaluated in order): (class, directory names,
# file-name tokens, extensions). Pass 1 matches any parent directory name, pass 2
# a name token, pass 3 the extension. A file matching no pass is unclassified:
# it is reported as ``workpaper`` and proposed for review-only cleanup.
_CLASS_RULES: tuple[tuple[str, frozenset[str], tuple[str, ...], tuple[str, ...]], ...] = (
    ("review", frozenset({"review", "reviews"}), ("review", "verdict", "disposition"), ()),
    (
        "return",
        frozenset({"return", "returns", "filed"}),
        ("1040", "it-201", "it201", "it-204", "it204", "8829", "return", "filed"),
        (),
    ),
    (
        "evidence",
        frozenset({"evidence", "acceptance", "confirmations", "receipts"}),
        ("accepted", "acknowledg", "confirmation", "receipt", "screenshot"),
        (".png", ".jpg", ".jpeg", ".heic"),
    ),
    (
        "source",
        frozenset({"source", "sources", "documents", "docs", "inputs"}),
        ("1099", "w-2", "w2", "k-1", "k1", "1098", "statement"),
        (".csv", ".ofx", ".qfx"),
    ),
    (
        "workpaper",
        frozenset({"workpaper", "workpapers", "worksheets", "snapshots"}),
        ("workpaper", "worksheet", "snapshot"),
        (".json", ".md", ".xlsx", ".txt"),
    ),
)
_JUNK_NAMES = frozenset({".ds_store", "thumbs.db", "desktop.ini"})
_JUNK_SUFFIXES = (".tmp", ".bak", ".swp", "~")


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------


def _year(args: Any) -> int:
    value = getattr(args, "year", None)
    return default_prep_year() if value is None else int(value)


def _arg(args: Any, name: str) -> Any:
    value = getattr(args, name, None)
    if isinstance(value, str):
        value = value.strip()
    return None if value == "" else value


def _commit_reason(args: Any) -> tuple[bool, str]:
    commit = bool(getattr(args, "commit", False))
    reason = str(getattr(args, "reason", None) or "").strip()
    if commit and not reason:
        raise ValidationError("--reason is required with --commit", error_code="missing_reason")
    return commit, reason


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (name,)).fetchone() is not None


def _rows(conn: sqlite3.Connection, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    return [dict(row) for row in conn.execute(sql, tuple(params)).fetchall()]


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _parse_ts(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


def _utc_arg(value: str, flag: str) -> str:
    try:
        parsed = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    except ValueError:
        parsed = None
    if parsed is None or parsed.tzinfo is None:
        raise ValidationError(
            f"{flag} must be an ISO-8601 datetime with a UTC offset (e.g. 2026-04-15T20:30:00Z)",
            error_code="invalid_timestamp",
        )
    return parsed.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _flags(pairs: Iterable[tuple[str, Any]]) -> str:
    return "".join(f" {flag} {shlex.quote(str(value))}" for flag, value in pairs if value is not None)


def _fact_value(conn: sqlite3.Connection, year: int, key: str) -> Any:
    if not _table_exists(conn, "tax_profile"):
        return None
    fact = tax_profile.get_fact(conn, year, key)
    if fact is None or fact["status"] in _VALUELESS_FACT_STATUSES:
        return None
    return fact["value"]


def _latest_closeout(conn: sqlite3.Connection, year: int) -> dict[str, Any] | None:
    rows = _rows(conn, "SELECT * FROM tax_closeouts WHERE tax_year = ? ORDER BY version DESC LIMIT 1", (year,))
    return rows[0] if rows else None


def _closeout_id(year: int, version: int) -> str:
    return f"tax_closeout_{year}_v{version}"


def _closeout_summary(row: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return {
        "id": row["id"],
        "version": row["version"],
        "status": row["status"],
        "manifest_sha256": row["manifest_sha256"],
        "supersedes_id": row["supersedes_id"],
        "finalized_at": row["finalized_at"],
    }


def _hash_file(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    size = 0
    try:
        with path.open("rb") as handle:
            while chunk := handle.read(_READ_CHUNK):
                size += len(chunk)
                digest.update(chunk)
    except OSError as exc:
        raise ValidationError(
            f"Cannot read {path.name}: {exc.strerror or exc}", error_code="file_unreadable", context={"path": str(path)}
        ) from exc
    return size, digest.hexdigest()


def _indexed_digests(conn: sqlite3.Connection, digests: Iterable[str]) -> set[str]:
    wanted = sorted(set(digests))
    if not wanted or not _table_exists(conn, "agent_artifacts"):
        return set()
    found: set[str] = set()
    for start in range(0, len(wanted), _RESOLVE_CHUNK):
        chunk = wanted[start : start + _RESOLVE_CHUNK]
        marks = ",".join("?" for _ in chunk)
        found.update(
            row["sha256"] for row in _rows(conn, f"SELECT DISTINCT sha256 FROM agent_artifacts WHERE sha256 IN ({marks})", chunk)
        )
    return found


def _put_next_steps(paths: Sequence[Path], reason: str) -> list[str]:
    unique = sorted({str(path) for path in paths})
    steps = []
    for start in range(0, len(unique), _PUT_FILES_PER_COMMAND):
        group = unique[start : start + _PUT_FILES_PER_COMMAND]
        steps.append(
            "finance_cli agent artifact put --file "
            + " ".join(shlex.quote(item) for item in group)
            + f" --commit --reason {shlex.quote(reason or '<reason>')}"
        )
    return steps[:_PUT_MAX_COMMANDS]


def _mutation_result(
    conn: sqlite3.Connection,
    *,
    op: str,
    year: int,
    rows: list[LedgerRowChange],
    extra: dict[str, Any],
    next_command: str,
    commit: bool,
    reason: str,
) -> dict[str, Any]:
    plan = LedgerPlan(op=op, selector={"tax_year": year}, rows=list(rows), reason=reason)
    label = op.replace(".", " ")
    if commit and rows:
        tables = sorted({row.table_name for row in rows})
        data = commit_plan(conn, plan, extra={**extra, "side_effects": tables})
    else:
        data = canonical_mutation_envelope(
            dry_run=not commit,
            would_change=len(rows),
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=None if commit else next_command,
            extra={**extra, "side_effects": []},
        )
    state = "committed" if commit and rows else "no change" if commit else "preview; no changes written"
    return {
        "data": data,
        "summary": {"dry_run": not commit, "would_change": len(rows)},
        "cli_report": f"{label}: {state} ({len(rows)} row(s)).",
    }


def _closeout_columns(
    year: int, version: int, *, manifest_sha256: str, manifest: list[dict[str, Any]],
    filings: Mapping[str, Any], checklist: Sequence[Any], attachments: Mapping[str, Any], supersedes_id: str | None,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "id": _closeout_id(year, version),
        "tax_year": year,
        "version": version,
        "status": "draft",
        "manifest_sha256": manifest_sha256,
        "manifest_json": _canonical(manifest),
        "filings_json": _canonical(filings),
        "checklist_json": _canonical(list(checklist)),
        "attachments_json": _canonical(attachments),
    }
    if supersedes_id is not None:
        row["supersedes_id"] = supersedes_id
    return row


EMPTY_MANIFEST_SHA256 = hashlib.sha256(_canonical([]).encode("utf-8")).hexdigest()


def _new_version_row(year: int, latest: Mapping[str, Any], **overrides: Any) -> dict[str, Any]:
    """Draft row superseding the finalized ``latest``; unspecified columns copy forward."""
    manifest = overrides.get("manifest")
    if manifest is None:
        manifest = json.loads(latest["manifest_json"])
    return _closeout_columns(
        year,
        int(latest["version"]) + 1,
        manifest_sha256=overrides.get("manifest_sha256", latest["manifest_sha256"]),
        manifest=manifest,
        filings=overrides.get("filings", json.loads(latest["filings_json"])),
        checklist=json.loads(latest["checklist_json"]),
        attachments=json.loads(latest["attachments_json"]),
        supersedes_id=latest["id"],
    )


# ---------------------------------------------------------------------------
# manifest
# ---------------------------------------------------------------------------


def _classify(relpath: str) -> tuple[str, bool]:
    """Return ``(class, standard)``; ``standard`` is False when no rule matched."""
    parts = relpath.lower().split("/")
    name = parts[-1]
    directories = set(parts[:-1])
    for klass, dir_names, _tokens, _exts in _CLASS_RULES:
        if directories & dir_names:
            return klass, True
    for klass, _dirs, tokens, _exts in _CLASS_RULES:
        if any(token in name for token in tokens):
            return klass, True
    suffix = os.path.splitext(name)[1]
    for klass, _dirs, _tokens, exts in _CLASS_RULES:
        if suffix and suffix in exts:
            return klass, True
    return "workpaper", False


def _is_junk(relpath: str) -> bool:
    name = relpath.rsplit("/", 1)[-1].lower()
    return name in _JUNK_NAMES or name.startswith("~$") or name.endswith(_JUNK_SUFFIXES)


def scan_directory(root: Path) -> tuple[list[dict[str, Any]], list[dict[str, str]], list[dict[str, Any]]]:
    """Hash and classify ``root`` without touching it.

    Returns ``(manifest entries sorted by relpath, skipped symlinks, cleanup proposals)``.
    """
    entries: list[dict[str, Any]] = []
    skipped: list[dict[str, str]] = []
    standard: dict[str, bool] = {}
    for current, dirnames, filenames in os.walk(root, followlinks=False):
        dirnames.sort()
        for name in list(dirnames):
            path = Path(current, name)
            if path.is_symlink():
                dirnames.remove(name)
                skipped.append({"relpath": path.relative_to(root).as_posix(), "reason": "symlink"})
        for name in sorted(filenames):
            path = Path(current, name)
            relpath = path.relative_to(root).as_posix()
            if path.is_symlink() or not path.is_file():
                skipped.append({"relpath": relpath, "reason": "symlink" if path.is_symlink() else "not_a_regular_file"})
                continue
            size, digest = _hash_file(path)
            klass, is_standard = _classify(relpath)
            standard[relpath] = is_standard
            entries.append({"relpath": relpath, "size": size, "sha256": digest, "class": klass})
    entries.sort(key=lambda item: item["relpath"])
    skipped.sort(key=lambda item: item["relpath"])

    first_seen: dict[str, str] = {}
    cleanup: list[dict[str, Any]] = []
    for entry in entries:
        relpath = entry["relpath"]
        reasons: list[str] = []
        if _is_junk(relpath):
            reasons.append("junk")
        original = first_seen.setdefault(entry["sha256"], relpath)
        if original != relpath:
            reasons.append(f"duplicate_of:{original}")
        if not standard[relpath]:
            reasons.append("unclassified")
        if reasons:
            cleanup.append({"relpath": relpath, "class": entry["class"], "reasons": reasons})
    return entries, skipped, cleanup


def manifest_digest(entries: Sequence[Mapping[str, Any]]) -> str:
    return hashlib.sha256(_canonical(list(entries)).encode("utf-8")).hexdigest()


def handle_closeout_manifest(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    year = _year(args)
    commit, reason = _commit_reason(args)
    directory = _arg(args, "dir")
    require_indexed = bool(getattr(args, "require_indexed", False))
    op = "tax.closeout.manifest"
    if directory is None:
        if commit:
            raise ValidationError("--dir is required with --commit", error_code="missing_dir")
        return _mutation_result(
            conn,
            op=op,
            year=year,
            rows=[],
            extra={"tax_year": year, "input_help": "finance_cli tax closeout manifest --help"},
            next_command="finance_cli tax closeout manifest --commit",
            commit=False,
            reason=reason,
        )

    root = Path(directory).expanduser()
    if not root.is_dir():
        raise ValidationError(f"--dir is not a directory: {directory}", error_code="dir_not_found")
    root = root.resolve()
    entries, skipped, cleanup = scan_directory(root)
    digest = manifest_digest(entries)
    indexed = _indexed_digests(conn, (entry["sha256"] for entry in entries))
    unresolved = [entry for entry in entries if entry["sha256"] not in indexed]
    if unresolved and (commit or require_indexed):
        raise ValidationError(
            f"{len(unresolved)} manifest file(s) are not in the agent artifact byte index",
            error_code="artifact_unresolved",
            next_steps=_put_next_steps([root / entry["relpath"] for entry in unresolved], reason)
            or ["finance_cli agent artifact put --file <path> --commit --reason <reason>"],
            context={
                "unresolved": [{"relpath": entry["relpath"], "sha256": entry["sha256"]} for entry in unresolved],
            },
        )

    latest = _latest_closeout(conn, year)
    manifest_json = _canonical(entries)
    rows: list[LedgerRowChange] = []
    if latest is None:
        row = _closeout_columns(
            year, 1, manifest_sha256=digest, manifest=entries, filings={}, checklist=[], attachments={}, supersedes_id=None
        )
        rows.append(LedgerRowChange("tax_closeouts", row["id"], new=row))
        version = 1
    elif latest["status"] == "final":
        row = _new_version_row(year, latest, manifest=entries, manifest_sha256=digest)
        rows.append(LedgerRowChange("tax_closeouts", row["id"], new=row))
        version = row["version"]
    else:
        version = int(latest["version"])
        if latest["manifest_sha256"] != digest or latest["manifest_json"] != manifest_json:
            rows.append(
                LedgerRowChange(
                    "tax_closeouts",
                    latest["id"],
                    old={"manifest_sha256": latest["manifest_sha256"], "manifest_json": latest["manifest_json"]},
                    new={"manifest_sha256": digest, "manifest_json": manifest_json},
                )
            )

    next_command = (
        f"finance_cli tax closeout manifest{_flags([('--year', getattr(args, 'year', None)), ('--dir', directory)])}"
        + (" --require-indexed" if require_indexed else "")
        + " --commit --reason <reason>"
    )
    return _mutation_result(
        conn,
        op=op,
        year=year,
        rows=rows,
        extra={
            "tax_year": year,
            "version": version,
            "supersedes_id": latest["id"] if latest is not None and latest["status"] == "final" else None,
            "dir": str(root),
            "manifest_sha256": digest,
            "file_count": len(entries),
            "manifest": entries,
            "review_only_cleanup": cleanup,
            "cleanup_policy": "review_only: no file is deleted or moved",
            "skipped": skipped,
            "indexed": not unresolved,
            "unresolved": [{"relpath": entry["relpath"], "sha256": entry["sha256"]} for entry in unresolved],
        },
        next_command=next_command,
        commit=commit,
        reason=reason,
    )


# ---------------------------------------------------------------------------
# record-filing
# ---------------------------------------------------------------------------


def handle_closeout_record_filing(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    year = _year(args)
    commit, reason = _commit_reason(args)
    op = "tax.closeout.record-filing"
    raw_jurisdiction = _arg(args, "jurisdiction")
    if raw_jurisdiction is None:
        if commit:
            raise ValidationError("--jurisdiction is required with --commit", error_code="missing_jurisdiction")
        return _mutation_result(
            conn,
            op=op,
            year=year,
            rows=[],
            extra={"tax_year": year, "input_help": "finance_cli tax closeout record-filing --help"},
            next_command="finance_cli tax closeout record-filing --commit",
            commit=False,
            reason=reason,
        )

    jurisdiction = str(raw_jurisdiction).upper()
    if not _JURISDICTION.fullmatch(jurisdiction):
        raise ValidationError(
            f"--jurisdiction must look like US-FED or US-NY; got {raw_jurisdiction!r}", error_code="invalid_jurisdiction"
        )
    status = _arg(args, "status")
    if status is not None and status not in FILING_STATUSES:
        raise ValidationError(f"--status must be one of {', '.join(FILING_STATUSES)}", error_code="invalid_status")

    updates: dict[str, Any] = {}
    if status is not None:
        updates["status"] = status
    submitted_at = _arg(args, "submitted_at")
    if submitted_at is not None:
        updates["submitted_at_utc"] = _utc_arg(submitted_at, "--submitted-at")
    if _arg(args, "submitted_local") is not None:
        updates["submitted_local"] = _arg(args, "submitted_local")
    accepted_at = _arg(args, "accepted_at")
    if accepted_at is not None:
        updates["accepted_at"] = _utc_arg(accepted_at, "--accepted-at")
    evidence = _arg(args, "evidence_sha256")
    if evidence is not None:
        evidence = str(evidence).lower()
        if not _SHA256.fullmatch(evidence):
            raise ValidationError("--evidence-sha256 must be 64 lowercase hex characters", error_code="invalid_sha256")
        if evidence not in _indexed_digests(conn, [evidence]):
            raise ValidationError(
                f"Evidence sha256 {evidence} is not in the agent artifact byte index",
                error_code="artifact_unresolved",
                next_steps=["finance_cli agent artifact put --file <evidence-path> --commit --reason <reason>"],
                context={"unresolved": [{"sha256": evidence}]},
            )
        updates["ack_evidence_sha256"] = evidence
    balance = getattr(args, "balance_or_refund_cents", None)
    if balance is not None:
        if isinstance(balance, bool) or not isinstance(balance, int):
            raise ValidationError("--balance-or-refund-cents must be an integer", error_code="invalid_amount")
        updates["balance_or_refund_cents"] = balance
    debit_date = _arg(args, "debit_or_refund_date")
    if debit_date is not None:
        try:
            date.fromisoformat(debit_date)
        except ValueError as exc:
            raise ValidationError("--debit-or-refund-date must be YYYY-MM-DD", error_code="invalid_date") from exc
        updates["debit_or_refund_date"] = debit_date

    latest = _latest_closeout(conn, year)
    filings: dict[str, Any] = json.loads(latest["filings_json"]) if latest is not None else {}
    entry = {**filings.get(jurisdiction, {}), **updates}
    if "status" not in entry:
        raise ValidationError(
            f"--status is required to record the first filing for {jurisdiction}", error_code="filing_status_required"
        )
    merged = {**filings, jurisdiction: entry}
    changed = merged != filings

    rows: list[LedgerRowChange] = []
    supersedes_id = None
    if latest is None:
        row = _closeout_columns(
            year, 1, manifest_sha256=EMPTY_MANIFEST_SHA256, manifest=[], filings=merged,
            checklist=[], attachments={}, supersedes_id=None,
        )
        rows.append(LedgerRowChange("tax_closeouts", row["id"], new=row))
        version = 1
    elif latest["status"] == "final":
        version = int(latest["version"])
        if changed:
            row = _new_version_row(year, latest, filings=merged)
            rows.append(LedgerRowChange("tax_closeouts", row["id"], new=row))
            version = row["version"]
            supersedes_id = latest["id"]
    else:
        version = int(latest["version"])
        if changed:
            rows.append(
                LedgerRowChange(
                    "tax_closeouts",
                    latest["id"],
                    old={"filings_json": latest["filings_json"]},
                    new={"filings_json": _canonical(merged)},
                )
            )

    next_command = (
        "finance_cli tax closeout record-filing"
        + _flags(
            [
                ("--year", getattr(args, "year", None)),
                ("--jurisdiction", jurisdiction),
                ("--status", status),
                ("--submitted-at", submitted_at),
                ("--submitted-local", _arg(args, "submitted_local")),
                ("--accepted-at", accepted_at),
                ("--evidence-sha256", evidence),
                ("--balance-or-refund-cents", balance),
                ("--debit-or-refund-date", debit_date),
            ]
        )
        + " --commit --reason <reason>"
    )
    return _mutation_result(
        conn,
        op=op,
        year=year,
        rows=rows,
        extra={
            "tax_year": year,
            "version": version,
            "supersedes_id": supersedes_id,
            "jurisdiction": jurisdiction,
            "filing": entry,
            "new_version": supersedes_id is not None,
        },
        next_command=next_command,
        commit=commit,
        reason=reason,
    )


# ---------------------------------------------------------------------------
# checklist
# ---------------------------------------------------------------------------

_PRIORITY_ORDER = {"P0": 0, "P1": 1, "P2": 2}


def _item(
    item_id: str, *, priority: str, severity: str, status: str, summary: str,
    next_command: str | None = None, **detail: Any,
) -> dict[str, Any]:
    item: dict[str, Any] = {
        "id": item_id,
        "priority": priority,
        "severity": severity,
        "status": status,
        "summary": summary,
        "next_command": next_command,
    }
    item.update({key: value for key, value in detail.items() if value is not None})
    return item


def _before(handoff_at: str, submitted_at: str) -> bool:
    left, right = _parse_ts(handoff_at), _parse_ts(submitted_at)
    if left is None or right is None:
        return handoff_at <= submitted_at
    return left <= right

def _norm_gate_jurisdiction(value: Any) -> str | None:
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    up = raw.upper()
    if up in {"FEDERAL", "FED", "US-FED", "ALL"}:
        return "US-FED"
    if len(up) == 2 and up.isalpha():
        return f"US-{up}"
    return up


def _handoff_covers_submission(handoff_jur: Any, submitted_jur: Any) -> bool:
    h_norm = _norm_gate_jurisdiction(handoff_jur)
    s_norm = _norm_gate_jurisdiction(submitted_jur)
    if h_norm in (None, "US-FED"):
        return True
    return h_norm == s_norm


def _send_without_gate(conn: sqlite3.Connection, year: int) -> dict[str, Any]:
    summary = "Every submission has an earlier handoff_issued gate event"
    if not _table_exists(conn, "tax_gate_events"):
        return _item(
            "send_without_gate", priority="P0", severity="blocker", status="not_evaluable",
            summary="tax_gate_events is absent; cannot verify the review gate preceded submission",
        )
    events = _rows(
        conn,
        "SELECT * FROM tax_gate_events WHERE year = ? AND event IN ('handoff_issued', 'submitted') ORDER BY at_utc ASC, id ASC",
        (year,),
    )
    handoffs = [event for event in events if event["event"] == "handoff_issued"]
    violations = []
    for submitted in (event for event in events if event["event"] == "submitted"):
        jurisdiction = submitted["jurisdiction"]
        gated = any(
            _handoff_covers_submission(handoff["jurisdiction"], jurisdiction)
            and _before(handoff["at_utc"], submitted["at_utc"])
            for handoff in handoffs
        )
        if not gated:
            violations.append(
                {"event_id": submitted["id"], "jurisdiction": jurisdiction, "submitted_at_utc": submitted["at_utc"]}
            )
    if violations:
        return _item(
            "send_without_gate", priority="P0", severity="blocker", status="failed",
            summary=f"{len(violations)} submission(s) have no earlier handoff_issued gate event",
            next_command=f"finance_cli tax gate --year {year}", violations=violations,
        )
    submitted_count = sum(1 for event in events if event["event"] == "submitted")
    return _item(
        "send_without_gate", priority="P0", severity="blocker", status="passed", summary=summary,
        submitted_events=submitted_count,
    )


def _snapshot_hash_mismatch(conn: sqlite3.Connection, year: int) -> dict[str, Any]:
    def unevaluable(reason: str) -> dict[str, Any]:
        return _item(
            "snapshot_hash_mismatch", priority="P0", severity="blocker", status="not_evaluable",
            summary=reason, next_command=f"finance_cli tax filing-export --year {year} --freeze",
        )

    if not _table_exists(conn, "tax_reviews") or not _table_exists(conn, "tax_filing_snapshots"):
        return unevaluable("tax_reviews or tax_filing_snapshots is absent")
    reviews = _rows(
        conn,
        "SELECT * FROM tax_reviews WHERE year = ? AND snapshot_sha256 IS NOT NULL ORDER BY created_at DESC, rowid DESC LIMIT 1",
        (year,),
    )
    if not reviews:
        return unevaluable("no review gate record with a snapshot hash for this year")
    review = reviews[0]
    snapshots = _rows(
        conn, "SELECT id, version, sha256 FROM tax_filing_snapshots WHERE tax_year = ? ORDER BY version DESC LIMIT 1", (year,)
    )
    if not snapshots:
        return unevaluable("no frozen filing snapshot for this year")
    latest = snapshots[0]
    mismatches = []
    if latest["sha256"] != review["snapshot_sha256"]:
        mismatches.append(
            {"snapshot_id": latest["id"], "snapshot_sha256": latest["sha256"], "reviewed_sha256": review["snapshot_sha256"]}
        )
    if review["snapshot_id"] and review["snapshot_id"] != latest["id"]:
        reviewed = _rows(conn, "SELECT id, sha256 FROM tax_filing_snapshots WHERE id = ?", (review["snapshot_id"],))
        if reviewed and reviewed[0]["sha256"] != review["snapshot_sha256"]:
            mismatches.append(
                {
                    "snapshot_id": reviewed[0]["id"],
                    "snapshot_sha256": reviewed[0]["sha256"],
                    "reviewed_sha256": review["snapshot_sha256"],
                }
            )
    if mismatches:
        return _item(
            "snapshot_hash_mismatch", priority="P0", severity="blocker", status="failed",
            summary="Frozen filing snapshot differs from the snapshot the review gate recorded",
            next_command=f"finance_cli tax review plan --year {year}", review_id=review["id"], mismatches=mismatches,
        )
    return _item(
        "snapshot_hash_mismatch", priority="P0", severity="blocker", status="passed",
        summary="Frozen filing snapshot matches the reviewed snapshot hash", review_id=review["id"],
    )


def _acceptance_items(conn: sqlite3.Connection, year: int, closeout: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    filings: dict[str, Any] = json.loads(closeout["filings_json"]) if closeout is not None else {}
    jurisdictions = {FEDERAL_JURISDICTION, *filings}
    state = _fact_value(conn, year, "identity.state")
    if isinstance(state, str) and re.fullmatch(r"[A-Za-z]{2}", state.strip()):
        jurisdictions.add(f"US-{state.strip().upper()}")
    items = []
    for jurisdiction in sorted(jurisdictions):
        entry = filings.get(jurisdiction) or {}
        status = entry.get("status", "unknown")
        record = (
            f"finance_cli tax closeout record-filing --year {year} --jurisdiction {jurisdiction} "
            "--status {status} --commit --reason <reason>"
        )
        common = {"jurisdiction": jurisdiction, "filing_status": status}
        if status == "accepted":
            items.append(
                _item(f"acceptance:{jurisdiction}", priority="P2", severity="info", status="done",
                      summary=f"{jurisdiction} return accepted", **common)
            )
        elif status == "rejected":
            items.append(
                _item(f"acceptance:{jurisdiction}", priority="P0", severity="major", status="failed",
                      summary=f"{jurisdiction} return was rejected; correct and resubmit",
                      next_command=record.format(status="submitted"), **common)
            )
        elif status == "submitted":
            items.append(
                _item(f"acceptance:{jurisdiction}", priority="P1", severity="major", status="open",
                      summary=f"{jurisdiction} return submitted; record the acceptance",
                      next_command=record.format(status="accepted"), **common)
            )
        else:
            items.append(
                _item(f"acceptance:{jurisdiction}", priority="P1", severity="major", status="open",
                      summary=f"No filing recorded for {jurisdiction}",
                      next_command=record.format(status="submitted"), **common)
            )
    return items


def _side_filing_items(conn: sqlite3.Connection, year: int, closeout: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    try:
        side_filings = list(load_year(year).side_filings)
    except UnsupportedTaxYear:
        return [
            _item("side_filings", priority="P1", severity="major", status="not_evaluable",
                  summary=f"No tax tables for {year}; side filings cannot be derived",
                  next_command="finance_cli tax tables verify")
        ]
    entity = _fact_value(conn, year, "business.entity_type")
    entity_text = str(entity).lower() if entity is not None else None
    items = []
    for side in side_filings:
        form = str(side.get("form", "unknown"))
        jurisdiction = side.get("jurisdiction")
        applies = str(side.get("applies_to", "")).lower()
        entity_bound = any(token in applies for token in ("llc", "partnership"))
        if entity_bound and entity_text is not None and not any(t in entity_text for t in ("llc", "partnership")):
            status, summary = "not_applicable", f"{form} does not apply to entity type {entity}"
        else:
            status, summary = "open", f"{form}: {side.get('name', form)}"
        items.append(
            _item(
                f"side_filing:{form}", priority="P1", severity="major", status=status, summary=summary,
                next_command=None if status == "not_applicable" else f"finance_cli tax tables verify --year {year}",
                form=form, jurisdiction=jurisdiction, applies_to=side.get("applies_to"), due_rule=side.get("due_rule"),
            )
        )
    return items


def _profile_items(conn: sqlite3.Connection, year: int) -> list[dict[str, Any]]:
    items = []
    employees = _fact_value(conn, year, "business.employees")
    if employees not in (None, False, 0, "", "no", "none"):
        items.append(
            _item("payroll_filings", priority="P1", severity="major", status="open",
                  summary="Business paid employees; annual payroll filings are outside the estimator",
                  next_command=f"finance_cli tax profile get --year {year} --fact-key business.employees")
        )
    if _fact_value(conn, year, "business.entity_type") is not None:
        items.append(
            _item("form_1099_review", priority="P2", severity="minor", status="open",
                  summary="Review contractor payments for 1099 filing obligations",
                  next_command=f"finance_cli biz 1099-report --year {year}")
        )
    if _table_exists(conn, "tax_payments"):
        live = "tax_year = ? AND supersedes_id IS NULL AND excluded = 0"
        unverified = _rows(
            conn, f"SELECT id FROM tax_payments WHERE {live} AND verification = 'none' ORDER BY id", (year,)
        )
        total = conn.execute(f"SELECT COUNT(*) FROM tax_payments WHERE {live}", (year,)).fetchone()[0]
        if unverified:
            items.append(
                _item("unverified_payments", priority="P1", severity="major", status="open",
                      summary=f"{len(unverified)} of {total} recorded tax payment(s) are unverified",
                      next_command=f"finance_cli tax payments list --year {year}",
                      payment_ids=[row["id"] for row in unverified])
            )
        items.append(
            _item("estimated_tax_payments", priority="P2", severity="info",
                  status="done" if total else "open",
                  summary=f"{total} estimated/balance payment(s) recorded for {year}" if total
                  else f"No tax payments recorded for {year}",
                  next_command=f"finance_cli tax payments list --year {year}")
        )
    return items


def _open_review_items(conn: sqlite3.Connection, year: int) -> list[dict[str, Any]]:
    if not _table_exists(conn, "tax_review_items"):
        return []
    open_items = _rows(
        conn, "SELECT id, severity, summary FROM tax_review_items WHERE year = ? AND status = 'open' ORDER BY id", (year,)
    )
    if not open_items:
        return []
    blockers = [row for row in open_items if row["severity"] == "blocker"]
    return [
        _item("open_review_items", priority="P0" if blockers else "P1", severity="blocker" if blockers else "major",
              status="open", summary=f"{len(open_items)} open review item(s) ({len(blockers)} blocker)",
              next_command=f"finance_cli tax gate --year {year}", item_ids=[row["id"] for row in open_items])
    ]


def build_checklist(conn: sqlite3.Connection, year: int, closeout: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
    """Deterministic post-filing checklist for ``year`` (reads only)."""
    if closeout is None:
        closeout = _latest_closeout(conn, year)
    items = [
        _send_without_gate(conn, year),
        _snapshot_hash_mismatch(conn, year),
        *_acceptance_items(conn, year, closeout),
        *_side_filing_items(conn, year, closeout),
        *_profile_items(conn, year),
        *_open_review_items(conn, year),
    ]
    items.sort(key=lambda item: (_PRIORITY_ORDER[item["priority"]], item["id"]))
    return items


def _checklist_summary(items: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    by_status: dict[str, int] = {}
    for item in items:
        by_status[item["status"]] = by_status.get(item["status"], 0) + 1
    return {
        "items": len(items),
        "by_status": dict(sorted(by_status.items())),
        "p0_findings": [item["id"] for item in items if item["priority"] == "P0" and item["status"] == "failed"],
    }


def handle_closeout_checklist(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    year = _year(args)
    closeout = _latest_closeout(conn, year)
    items = build_checklist(conn, year, closeout)
    summary = _checklist_summary(items)
    return {
        "data": {"tax_year": year, "closeout": _closeout_summary(closeout), "items": items, "summary": summary},
        "summary": {"items": summary["items"], "p0_findings": len(summary["p0_findings"])},
        "cli_report": (
            f"tax closeout checklist {year}: {summary['items']} item(s), "
            f"{len(summary['p0_findings'])} P0 finding(s)"
            + (f" ({', '.join(summary['p0_findings'])})" if summary["p0_findings"] else "")
        ),
    }


# ---------------------------------------------------------------------------
# finalize
# ---------------------------------------------------------------------------


def _parse_attachments(conn: sqlite3.Connection, values: Sequence[str] | None, reason: str) -> dict[str, dict[str, Any]]:
    attachments: dict[str, dict[str, Any]] = {}
    for raw in values or ():
        name, sep, ref = str(raw).partition("=")
        name, ref = name.strip(), ref.strip()
        if not sep or not ref or not _ATTACH_NAME.fullmatch(name) or name in _RESERVED_ATTACHMENTS:
            raise ValidationError(
                f"--attach must be NAME=<path-or-sha256> with NAME in [a-z][a-z0-9_]*; got {raw!r}",
                error_code="invalid_attach",
            )
        entry: dict[str, Any]
        path: Path | None = None
        if _SHA256.fullmatch(ref):
            entry = {"sha256": ref}
        else:
            path = Path(ref).expanduser()
            if not path.is_file():
                raise ValidationError(f"--attach file not found: {ref}", error_code="attach_not_found")
            entry = {"sha256": _hash_file(path)[1], "name": path.name}
        if entry["sha256"] not in _indexed_digests(conn, [entry["sha256"]]):
            raise ValidationError(
                f"Attachment {name!r} (sha256 {entry['sha256']}) is not in the agent artifact byte index",
                error_code="artifact_unresolved",
                next_steps=_put_next_steps([path], reason) if path is not None
                else ["finance_cli agent artifact put --file <path> --commit --reason <reason>"],
                context={"unresolved": [{"attachment": name, "sha256": entry["sha256"]}]},
            )
        attachments[name] = entry
    return attachments


def _gate_attachments(conn: sqlite3.Connection, year: int) -> dict[str, dict[str, Any]]:
    attachments: dict[str, dict[str, Any]] = {}
    if _table_exists(conn, "tax_reviews"):
        reviews = _rows(conn, "SELECT * FROM tax_reviews WHERE year = ? ORDER BY created_at DESC, rowid DESC LIMIT 1", (year,))
        if reviews:
            review = reviews[0]
            attachments["gate"] = {
                "review_id": review["id"],
                "state": review["state"],
                "verdict": review["verdict"],
                "snapshot_id": review["snapshot_id"],
                "snapshot_sha256": review["snapshot_sha256"],
            }
    if _table_exists(conn, "tax_filing_snapshots"):
        snapshots = _rows(
            conn, "SELECT id, version, sha256 FROM tax_filing_snapshots WHERE tax_year = ? ORDER BY version DESC LIMIT 1", (year,)
        )
        if snapshots:
            attachments["snapshot"] = {"id": snapshots[0]["id"], "version": snapshots[0]["version"], "sha256": snapshots[0]["sha256"]}
    return attachments


def handle_closeout_finalize(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    year = _year(args)
    commit, reason = _commit_reason(args)
    op = "tax.closeout.finalize"
    attach_values = getattr(args, "attach", None)
    if isinstance(attach_values, str):
        attach_values = [attach_values]
    attachments_new = _parse_attachments(conn, attach_values, reason)

    latest = _latest_closeout(conn, year)
    if latest is None or latest["status"] == "final":
        if commit:
            raise ValidationError(
                f"No draft closeout for {year} to finalize",
                error_code="closeout_draft_missing",
                next_steps=[
                    f"finance_cli tax closeout manifest --year {year} --dir <archive-dir> --commit --reason <reason>",
                    f"finance_cli tax closeout record-filing --year {year} --jurisdiction US-FED --status submitted "
                    "--commit --reason <reason>",
                ],
            )
        bare = getattr(args, "year", None) is None and not attach_values
        return _mutation_result(
            conn,
            op=op,
            year=year,
            rows=[],
            extra={
                "tax_year": year,
                "closeout": _closeout_summary(latest),
                "finalizable": False,
                "blockers": ["closeout_draft_missing"],
                "input_help": "finance_cli tax closeout finalize --help",
            },
            next_command="finance_cli tax closeout finalize --commit" if bare else
            f"finance_cli tax closeout finalize --year {year} --commit --reason <reason>",
            commit=False,
            reason=reason,
        )

    checklist = build_checklist(conn, year, latest)
    summary = _checklist_summary(checklist)
    existing = json.loads(latest["attachments_json"])
    attachments = {**existing, **_gate_attachments(conn, year), **attachments_new}
    finalized_at = _utc_now()
    old = {
        "status": "draft",
        "finalized_at": latest["finalized_at"],
        "checklist_json": latest["checklist_json"],
        "attachments_json": latest["attachments_json"],
    }
    new = {
        "status": "final",
        "finalized_at": finalized_at,
        "checklist_json": _canonical(checklist),
        "attachments_json": _canonical(attachments),
    }
    attach_flags = "".join(f" --attach {shlex.quote(str(item))}" for item in attach_values or ())
    return _mutation_result(
        conn,
        op=op,
        year=year,
        rows=[LedgerRowChange("tax_closeouts", latest["id"], old=old, new=new)],
        extra={
            "tax_year": year,
            "version": latest["version"],
            "closeout": _closeout_summary({**latest, "status": "final", "finalized_at": finalized_at}),
            "finalizable": True,
            "checklist_summary": summary,
            "attachments": attachments,
        },
        next_command=f"finance_cli tax closeout finalize{_flags([('--year', getattr(args, 'year', None))])}"
        f"{attach_flags} --commit --reason <reason>",
        commit=commit,
        reason=reason,
    )
