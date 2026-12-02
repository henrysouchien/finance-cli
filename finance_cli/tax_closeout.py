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

from . import tax_bridge, tax_profile
from .advisory.tax_tables import UnsupportedTaxYear, load_year
from .commands.common import default_prep_year
from .exceptions import ValidationError
from .ledger_guard import LedgerPlan, LedgerRowChange, canonical_mutation_envelope, commit_plan, require_reason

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
# file-name tokens, extensions). A file the ledger already knows (``_LEDGER_ROLES``) takes that role's class first;
# then pass 1 matches any parent directory name, pass 2 a name token, pass 3 the extension. A file matching nothing
# is unclassified: it is reported as ``workpaper`` and proposed for review-only cleanup.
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

# What the ledger records a file as, by its sha256 (first match wins), and the archive class each role is.
_LEDGER_ROLES: tuple[tuple[str, str, str], ...] = (
    ("tax form", "source", "SELECT file_sha256 AS sha256 FROM tax_documents WHERE file_sha256 IN ({marks})"),
    ("tax form", "source",
     "SELECT artifact_sha256 AS sha256 FROM tax_source_evidence WHERE evidence_kind = 'tax_form' AND artifact_sha256 IN ({marks})"),
    ("statement", "source",
     "SELECT artifact_sha256 AS sha256 FROM tax_source_evidence WHERE evidence_kind <> 'tax_form' AND artifact_sha256 IN ({marks})"),
    ("statement", "source", "SELECT file_hash_sha256 AS sha256 FROM import_batches WHERE file_hash_sha256 IN ({marks})"),
    ("prior-year return", "source", "SELECT source_pdf_sha256 AS sha256 FROM tax_prior_returns WHERE source_pdf_sha256 IN ({marks})"),
    ("payment confirmation", "evidence", "SELECT evidence_sha256 AS sha256 FROM tax_payments WHERE evidence_sha256 IN ({marks})"),
    ("filing confirmation", "evidence", "SELECT evidence_sha256 AS sha256 FROM tax_gate_events WHERE evidence_sha256 IN ({marks})"),
    ("receipt", "evidence",
     "SELECT a.sha256 FROM transaction_evidence e JOIN agent_artifacts a ON a.id = e.artifact_id WHERE a.sha256 IN ({marks})"),
)


def _ledger_roles(conn: sqlite3.Connection, digests: Iterable[str]) -> dict[str, tuple[str, str]]:
    """``{sha256: (role, class)}`` for each file the ledger records: a tax form, a statement, a prior-year return, a
    tax payment's confirmation, a filing confirmation or a transaction's receipt."""
    wanted = sorted(set(digests))
    roles: dict[str, tuple[str, str]] = {}
    for role, klass, sql in _LEDGER_ROLES:
        for start in range(0, len(wanted), _RESOLVE_CHUNK):
            chunk = wanted[start : start + _RESOLVE_CHUNK]
            for row in _rows(conn, sql.format(marks=",".join("?" for _ in chunk)), chunk):
                roles.setdefault(row["sha256"], (role, klass))
    return roles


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
    if commit:
        reason = require_reason(reason, error_code="missing_reason")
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


def closeout_state(conn: sqlite3.Connection, year: int) -> dict[str, Any] | None:
    """The year's latest closeout version (``status`` ``draft`` or ``final``), or ``None`` before any.

    ``unresolved_items`` are the open/failed checklist items the version records (a finalized version froze them
    as-is; the same items ``tax closeout finalize`` reported); ``deferred_items`` are the ones it records as left
    for after filing (``status`` ``deferred``, each listing its review items and their follow-ups).
    """
    latest = _latest_closeout(conn, year)
    if latest is None:
        return None
    checklist = json.loads(latest["checklist_json"])
    return {
        **_closeout_summary(latest),
        "unresolved_items": _unresolved(checklist),
        "deferred_items": [dict(item) for item in checklist if item["status"] == "deferred"],
    }


def changes_since_final(conn: sqlite3.Connection, year: int, latest: Mapping[str, Any] | None = None) -> dict[str, Any] | None:
    """How the checklist reads now against what the year's final closeout version froze, or ``None`` when the
    latest version is not final.

    A final version is immutable; when the checklist has changed since (a line closed by a later answer or
    payment, or a new one opened), ``tax closeout finalize`` records a new final version superseding it, the way
    ``record-filing`` after final starts a new version. ``closed_since`` are the frozen open/failed lines that
    now read resolved, as they read now.
    """
    if latest is None:
        latest = _latest_closeout(conn, year)
    if latest is None or latest["status"] != "final":
        return None
    frozen = {item["id"]: item for item in json.loads(latest["checklist_json"])}
    current = build_checklist(conn, year, latest)
    now = {item["id"]: item for item in current}
    closed_since = [
        now[item_id] for item_id, item in frozen.items()
        if item["status"] in _UNRESOLVED_STATUSES and item_id in now and now[item_id]["status"] not in _UNRESOLVED_STATUSES
    ]
    # Information lines (status "info") report, they never need recording: only actionable lines count as a change.
    changed = {key: item["status"] for key, item in frozen.items() if item["status"] != "info"} != {
        key: item["status"] for key, item in now.items() if item["status"] != "info"
    }
    return {
        "version": int(latest["version"]),
        "changed": changed,
        "closed_since": closed_since,
        "current": current,
        "open_now": _unresolved(current),
        "finalize_command": f"finance_cli tax closeout finalize --year {year} --commit --reason <reason>" if changed else None,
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


def scan_directory(
    root: Path, conn: sqlite3.Connection,
) -> tuple[list[dict[str, Any]], list[dict[str, str]], list[dict[str, Any]], dict[str, str]]:
    """Hash and classify ``root`` without touching it; a file the ledger records takes its role's class.

    Returns ``(manifest entries sorted by relpath, skipped symlinks, cleanup proposals, {relpath: ledger role})``.
    """
    entries: list[dict[str, Any]] = []
    skipped: list[dict[str, str]] = []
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
            entries.append({"relpath": relpath, "size": size, "sha256": digest})
    entries.sort(key=lambda item: item["relpath"])
    skipped.sort(key=lambda item: item["relpath"])
    known = _ledger_roles(conn, (entry["sha256"] for entry in entries))
    standard: dict[str, bool] = {}
    roles: dict[str, str] = {}
    for entry in entries:
        relpath = entry["relpath"]
        if entry["sha256"] in known:
            roles[relpath], entry["class"] = known[entry["sha256"]]
            standard[relpath] = True
        else:
            entry["class"], standard[relpath] = _classify(relpath)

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
    return entries, skipped, cleanup, roles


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
            raise ValidationError(
                "--dir is required with --commit",
                error_code="missing_dir",
                next_steps=[f"finance_cli tax closeout manifest --year {year} --dir <archive-dir> --commit --reason {shlex.quote(reason or '<reason>')}"],
            )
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
    entries, skipped, cleanup, roles = scan_directory(root, conn)
    digest = manifest_digest(entries)
    indexed = _indexed_digests(conn, (entry["sha256"] for entry in entries))
    unresolved = [entry for entry in entries if entry["sha256"] not in indexed]
    index_commands = _put_next_steps([root / entry["relpath"] for entry in unresolved], reason)
    if unresolved and (commit or require_indexed):
        rerun = (
            f"finance_cli tax closeout manifest --year {year} --dir {shlex.quote(str(root))}"
            + (" --require-indexed" if require_indexed else "")
            + (f" --commit --reason {shlex.quote(reason or '<reason>')}" if commit else "")
        )
        raise ValidationError(
            f"{len(unresolved)} manifest file(s) are not in the agent artifact byte index; store their bytes, then re-run the manifest",
            error_code="artifact_unresolved",
            next_steps=[*index_commands, rerun],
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
        + f" --commit --reason {shlex.quote(reason) if reason else '<reason>'}"
    )
    result = _mutation_result(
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
            "ledger_roles": roles,
            "cleanup_policy": "review_only: no file is deleted or moved",
            "skipped": skipped,
            "indexed": not unresolved,
            "unresolved": [{"relpath": entry["relpath"], "sha256": entry["sha256"]} for entry in unresolved],
            "index_commands": index_commands,
        },
        next_command=next_command,
        commit=commit,
        reason=reason,
    )
    classes: dict[str, int] = {}
    for entry in entries:
        classes[entry["class"]] = classes.get(entry["class"], 0) + 1
    lines = [
        result["cli_report"],
        f"Archive {root}: {len(entries)} file(s)"
        + (f" ({', '.join(f'{count} {klass}' for klass, count in sorted(classes.items()))})" if classes else "")
        + f"; manifest sha256 {digest}",
    ]
    if roles:
        counts: dict[str, int] = {}
        for role in roles.values():
            counts[role] = counts.get(role, 0) + 1
        lines.append("Classified by what the ledger records: " + ", ".join(
            f"{count} {role}{'' if count == 1 else 's'}" for role, count in sorted(counts.items())
        ))
    if unresolved:
        lines.append(
            f"Not in the agent artifact byte index ({len(unresolved)}); --commit refuses until their bytes are stored:"
        )
        lines.extend(f"  {entry['relpath']}" for entry in unresolved)
    if cleanup:
        lines.append(f"Review-only cleanup proposals ({len(cleanup)}; nothing is deleted or moved):")
        lines.extend(f"  {item['relpath']}: {', '.join(item['reasons'])}" for item in cleanup)
    if skipped:
        lines.append(f"Skipped ({len(skipped)}):")
        lines.extend(f"  {item['relpath']}: {item['reason']}" for item in skipped)
    if not commit:
        if not reason:
            lines.append(
                "In the commands below, put your own words in place of <reason> (why these files are stored and "
                "archived); run with <reason> left in, they refuse it."
            )
        lines.extend(f"Next: {command}" for command in index_commands)
        lines.append(f"{'Then' if index_commands else 'Next'}: {next_command}")
    return {**result, "cli_report": "\n".join(lines)}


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


def _gated(handoffs: Sequence[Mapping[str, Any]], jurisdiction: Any, at_utc: str) -> bool:
    return any(
        _handoff_covers_submission(handoff["jurisdiction"], jurisdiction) and _before(handoff["at_utc"], at_utc)
        for handoff in handoffs
    )


def submission_gated(conn: sqlite3.Connection, year: int, jurisdiction: Any, at_utc: str) -> bool:
    """Whether a submission at ``at_utc`` follows a covering ``handoff_issued`` event (the send_without_gate rule)."""
    handoffs = _rows(
        conn, "SELECT jurisdiction, at_utc FROM tax_gate_events WHERE year = ? AND event = 'handoff_issued'", (year,)
    )
    return _gated(handoffs, jurisdiction, at_utc)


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
    violations = [
        {"event_id": submitted["id"], "jurisdiction": submitted["jurisdiction"], "submitted_at_utc": submitted["at_utc"]}
        for submitted in events
        if submitted["event"] == "submitted" and not _gated(handoffs, submitted["jurisdiction"], submitted["at_utc"])
    ]
    if violations:
        return _item(
            "send_without_gate", priority="P0", severity="blocker", status="failed",
            summary=(
                f"{len(violations)} submission(s) were sent with no earlier handoff token from `tax handoff --gate send` "
                "(detective finding: it stays in the closeout record; `tax gate` shows what the review gate would have blocked)"
            ),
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


def _home_jurisdiction(conn: sqlite3.Connection, year: int) -> str | None:
    state = _fact_value(conn, year, "identity.state")
    if isinstance(state, str) and re.fullmatch(r"[A-Za-z]{2}", state.strip()):
        return f"US-{state.strip().upper()}"
    return None


def _latest_confirmations(conn: sqlite3.Connection, year: int) -> dict[str, Mapping[str, Any]]:
    """The latest submitted/accepted/rejected gate event per jurisdiction: the tax software's own confirmation,
    recorded in Phase 8, which is the only source a filing may be recorded from."""
    if not _table_exists(conn, "tax_gate_events"):
        return {}
    latest: dict[str, Mapping[str, Any]] = {}
    for event in _rows(
        conn,
        "SELECT event, jurisdiction, at_utc, evidence_sha256 FROM tax_gate_events "
        "WHERE year = ? AND event IN ('submitted', 'accepted', 'rejected') ORDER BY at_utc ASC, id ASC",
        (year,),
    ):
        latest[_norm_gate_jurisdiction(event["jurisdiction"]) or FEDERAL_JURISDICTION] = event
    return latest


def _acceptance_items(conn: sqlite3.Connection, year: int, closeout: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    filings: dict[str, Any] = json.loads(closeout["filings_json"]) if closeout is not None else {}
    jurisdictions = {FEDERAL_JURISDICTION, *filings}
    home = _home_jurisdiction(conn, year)
    if home is not None:
        jurisdictions.add(home)
    confirmations = _latest_confirmations(conn, year)
    items = []
    for jurisdiction in sorted(jurisdictions):
        entry = filings.get(jurisdiction) or {}
        status = entry.get("status", "unknown")
        common = {"jurisdiction": jurisdiction, "filing_status": status}
        if status == "accepted":
            items.append(
                _item(f"acceptance:{jurisdiction}", priority="P2", severity="info", status="done",
                      summary=f"{jurisdiction} return accepted", **common)
            )
            continue
        confirmation = confirmations.get(jurisdiction)
        # The software's latest confirmation is newer evidence than a status recorded without one.
        seen = confirmation["event"] if confirmation is not None else status
        gate_jurisdiction = "federal" if jurisdiction == FEDERAL_JURISDICTION else jurisdiction.removeprefix("US-")
        # The guide's rule: a filing is recorded only from the software's acceptance page or email, which Phase 8
        # records as an `accepted` gate event; until then the step is recording that confirmation.
        record_event = (
            f"finance_cli tax gate-event record --year {year} --type {{event}} --jurisdiction {gate_jurisdiction} "
            "--at <ISO8601> --evidence <EVIDENCE_FILE>"
        )
        if seen == "rejected":
            items.append(
                _item(f"acceptance:{jurisdiction}", priority="P0", severity="major", status="failed",
                      summary=(f"{jurisdiction} return was rejected; correct it, resubmit, and record the software's "
                               "submission confirmation"),
                      next_command=record_event.format(event="submitted"), **common)
            )
        elif seen == "accepted":
            evidence = (f" --evidence-sha256 {confirmation['evidence_sha256']}"
                        if confirmation["evidence_sha256"] else "")
            items.append(
                _item(f"acceptance:{jurisdiction}", priority="P1", severity="major", status="open",
                      summary=(f"{jurisdiction} acceptance confirmation recorded at {confirmation['at_utc']}; "
                               "record the filing from it"),
                      next_command=(f"finance_cli tax closeout record-filing --year {year} --jurisdiction {jurisdiction} "
                                    f"--status accepted --accepted-at {confirmation['at_utc']}{evidence} "
                                    "--commit --reason <reason>"),
                      **common)
            )
        elif seen == "submitted":
            items.append(
                _item(f"acceptance:{jurisdiction}", priority="P1", severity="major", status="open",
                      summary=(f"{jurisdiction} return submitted; record the acceptance from the tax software's "
                               "acceptance page or email"),
                      next_command=record_event.format(event="accepted"), **common)
            )
        else:
            items.append(
                _item(f"acceptance:{jurisdiction}", priority="P1", severity="major", status="open",
                      summary=(f"No filing recorded for {jurisdiction}; once the return is sent, record the tax "
                               "software's submission page or email"),
                      next_command=record_event.format(event="submitted"), **common)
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
    # A side filing is the filer's when it belongs to their own jurisdictions (federal and the answered state).
    filer_jurisdictions = {FEDERAL_JURISDICTION, _home_jurisdiction(conn, year)}
    entity = _fact_value(conn, year, "business.entity_type")
    entity_text = str(entity).lower() if entity is not None else None
    items = []
    for side in side_filings:
        form = str(side.get("form", "unknown"))
        jurisdiction = side.get("jurisdiction")
        if jurisdiction not in filer_jurisdictions:
            continue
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
    """Lines that rest on the taxpayer's own answers. An attested answer closes a line as the taxpayer's
    statement, never as verified; each open line names the command that records what closes it."""

    def fact(key: str) -> dict[str, Any] | None:
        return tax_profile.get_fact(conn, year, key) if _table_exists(conn, "tax_profile") else None

    def answered(found: Mapping[str, Any] | None) -> bool:
        return found is not None and found["status"] not in {"unknown", "declined", "needs_reconfirm"}

    def answer_command(key: str, value: str = "<true|false>") -> str:
        facts = f'[{{"fact_key":"{key}","value":{value},"status":"attested"}}]'
        return f"finance_cli tax intake answer --year {year} --facts '{facts}' --commit --reason <reason>"

    def statement(found: Mapping[str, Any]) -> tuple[str, dict[str, Any]]:
        given_at = found.get("answered_at") or found.get("created_at")
        how = "attested" if found["status"] == "attested" else "answered (not attested)"
        detail = {"fact_key": found["fact_key"], "answer": found["value"], "answer_status": found["status"],
                  "answered_by": found["source"], "answered_at": given_at, "verified": False}
        return f"{how} by {found['source']} at {given_at}; the taxpayer's statement, not verified", detail

    items = []
    employees = _fact_value(conn, year, "business.employees")
    if employees not in (None, False, 0, "", "no", "none"):
        items.append(
            _item("payroll_filings", priority="P1", severity="major", status="open",
                  summary="Business paid employees; annual payroll filings are outside the estimator",
                  next_command=f"finance_cli tax profile get --year {year} --fact-key business.employees")
        )
    if _fact_value(conn, year, "business.entity_type") is not None:
        required, filed = fact("business.payments_requiring_1099"), fact("business.filed_required_1099s")
        common = {"priority": "P2", "severity": "minor"}
        if not answered(required):
            item = _item("form_1099_review", status="open", **common,
                         summary=f"Say whether the business made payments that require Forms 1099 "
                                 f"(`finance_cli biz 1099-report --year {year}` lists contractor payments)",
                         next_command=answer_command("business.payments_requiring_1099"))
        elif required["value"] is False:
            words, detail = statement(required)
            item = _item("form_1099_review", status="done", **common,
                         summary=f"No payments required Forms 1099 ({words})", **detail)
        elif unlinked := tax_bridge.unlinked_contract_labor(conn, tax_year=year)["transaction_ids"]:
            words, detail = statement(required)
            item = _item("form_1099_review", status="open", **common,
                         summary=(f"Payments required Forms 1099 ({words}); {len(unlinked)} Contract Labor payment(s) "
                                  "are not linked to a contractor, so the forms they need cannot be checked; "
                                  "name the contractor and link each payment"),
                         next_command=tax_bridge.contract_labor_next_commands(conn, tax_year=year)[0],
                         unlinked_transaction_ids=unlinked, **detail)
        elif not answered(filed):
            words, detail = statement(required)
            item = _item("form_1099_review", status="open", **common,
                         summary=f"Payments required Forms 1099 ({words}); say whether every required form was filed",
                         next_command=answer_command("business.filed_required_1099s"), **detail)
        elif filed["value"] is True:
            words, detail = statement(filed)
            # A linked issued form or IRS receipt backs the answer as a document on file; CashNerd does not check
            # the filing itself.
            required_rows = [row for row in tax_bridge.contractor_rows_for_year(conn, tax_year=year, include_inactive=True)
                             if row["requires_1099"]]
            on_file = [f"{row['name']}: {', '.join(doc['name'] for doc in row['issued_form_documents'])}"
                       for row in required_rows if row["issued_form_documents"]]
            missing = [row["name"] for row in required_rows if not row["issued_form_documents"]]
            backing = "".join([
                f"; document on file for {'; '.join(on_file)} (not a filing CashNerd verified)" if on_file else "",
                f"; no issued form or IRS receipt linked for {', '.join(missing)}" if missing else "",
            ])
            link = tax_bridge.contract_labor_next_commands(conn, tax_year=year)
            item = _item("form_1099_review", status="done", **common,
                         summary=f"Every required Form 1099 was filed ({words}){backing}",
                         next_command=link[0] if missing and link else None,
                         documents_on_file={row["id"]: row["issued_form_documents"]
                                            for row in required_rows if row["issued_form_documents"]},
                         **detail)
        else:
            words, detail = statement(filed)
            item = _item("form_1099_review", status="open", priority="P1", severity="major",
                         summary=f"Forms 1099 are required and not filed ({words}); file them, then record that they were filed",
                         next_command=answer_command("business.filed_required_1099s", "true"), **detail)
        items.append(item)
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
        made = fact("payments.estimated_payments_made")
        common = {"priority": "P2", "severity": "info"}
        record = (f"finance_cli tax payments add --year {year} --kind estimated --amount-cents <amount_cents> "
                  "--paid-on <YYYY-MM-DD> --commit --reason <reason>")
        if total:
            item = _item("estimated_tax_payments", status="done", **common,
                         summary=f"{total} estimated/balance payment(s) recorded for {year}")
        elif not answered(made):
            item = _item("estimated_tax_payments", status="open", **common,
                         summary=f"No tax payments recorded for {year}: say whether any estimated or extension payment "
                                 f"was made (record each one made with `{record}`)",
                         next_command=answer_command("payments.estimated_payments_made"))
        elif made["value"] is False:
            words, detail = statement(made)
            item = _item("estimated_tax_payments", status="done", **common,
                         summary=f"No estimated or extension payment was made for {year} ({words})", **detail)
        else:
            words, detail = statement(made)
            item = _item("estimated_tax_payments", status="open", priority="P1", severity="major",
                         summary=f"Payments were made for {year} ({words}) but none is recorded; record each one",
                         next_command=record, **detail)
        items.append(item)
    return items


def _review_gate(conn: sqlite3.Connection, year: int) -> dict[str, Any] | None:
    """The review gate's view of the year's items (effective statuses), or None without review tables."""
    if not _table_exists(conn, "tax_review_items"):
        return None
    from . import tax_review  # noqa: PLC0415 - tax_review imports this module

    return tax_review.gate_status(conn, year)


def _open_review_items(gate: Mapping[str, Any] | None, year: int) -> list[dict[str, Any]]:
    """Open review items as the gate counts them: superseded older duplicates and the lapsed decisions the
    issued handoff rested on (reported by :func:`_handoff_decision_items`) are not open work."""
    if gate is None:
        return []
    rested = {item["item_id"] for item in gate["handoff_rested_on_lapsed"]}
    open_items = sorted((item for item in gate["open_items"] if item["id"] not in rested), key=lambda item: item["id"])
    if not open_items:
        return []
    blockers = [row for row in open_items if row["severity"] == "blocker"]
    return [
        _item("open_review_items", priority="P0" if blockers else "P1", severity="blocker" if blockers else "major",
              status="open", summary=f"{len(open_items)} open review item(s) ({len(blockers)} blocker)",
              next_command=f"finance_cli tax gate --year {year}", item_ids=[row["id"] for row in open_items])
    ]


def _handoff_decision_items(gate: Mapping[str, Any] | None, year: int) -> list[dict[str, Any]]:
    """One informational line when the issued handoff rested on a decision that now reads as made for an earlier version."""
    rested = (gate or {}).get("handoff_rested_on_lapsed") or []
    if not rested:
        return []
    return [
        _item("handoff_decision_lapsed", priority="P2", severity="info", status="info",
              summary=f"handoff rested on a decision made for an earlier version ({len(rested)} item(s): "
              + ", ".join(item["item_id"] for item in rested) + ")",
              next_command=f"finance_cli tax gate --year {year}", item_ids=[item["item_id"] for item in rested])
    ]


def _since_filing_items(gate: Mapping[str, Any] | None, year: int) -> list[dict[str, Any]]:
    """One informational line for what was recorded after the filed return was handed off (never staleness)."""
    since = (gate or {}).get("since_filing")
    if not since or not since["changed"]:
        return []
    return [
        _item("changed_since_filing", priority="P2", severity="info", status="info",
              summary="recorded after filing: " + "; ".join(change["summary"] for change in since["changes"])
              + f" ({since['lines'][-1][0].lower() + since['lines'][-1][1:].rstrip('.')})",
              next_command=f"finance_cli tax gate --year {year}", changes=since["changes"])
    ]


def _deferred_review_items(conn: sqlite3.Connection, year: int) -> list[dict[str, Any]]:
    """Review items deferred to after filing: what was left, with the follow-up recorded for each."""
    if not _table_exists(conn, "tax_review_items"):
        return []
    deferred = _rows(
        conn,
        """
        SELECT i.id, i.severity, i.summary,
               (SELECT d.rationale FROM tax_review_dispositions d
                 WHERE d.item_id = i.id AND d.action = 'defer_post_filing'
                 ORDER BY d.created_at DESC, d.rowid DESC LIMIT 1) AS follow_up
          FROM tax_review_items i
         WHERE i.year = ? AND i.status = 'deferred_post_filing'
         ORDER BY i.created_at ASC, i.rowid ASC
        """,
        (year,),
    )
    if not deferred:
        return []
    return [
        _item("deferred_review_items", priority="P2", severity="minor", status="deferred",
              summary=f"{len(deferred)} review item(s) were deferred to after filing; each still needs its follow-up",
              deferred_items=[
                  {"id": row["id"], "severity": row["severity"], "title": row["summary"], "follow_up": row["follow_up"] or "none recorded"}
                  for row in deferred
              ])
    ]


def build_checklist(conn: sqlite3.Connection, year: int, closeout: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
    """Deterministic post-filing checklist for ``year`` (reads only)."""
    if closeout is None:
        closeout = _latest_closeout(conn, year)
    gate = _review_gate(conn, year)
    items = [
        _send_without_gate(conn, year),
        _snapshot_hash_mismatch(conn, year),
        *_acceptance_items(conn, year, closeout),
        *_side_filing_items(conn, year, closeout),
        *_profile_items(conn, year),
        *_open_review_items(gate, year),
        *_deferred_review_items(conn, year),
        *_handoff_decision_items(gate, year),
        *_since_filing_items(gate, year),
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
        # Every P0 line that is not resolved (failed, open or not evaluable): the header counts what it lists.
        "p0_findings": [item["id"] for item in items if item["priority"] == "P0" and item["status"] in _UNRESOLVED_STATUSES],
    }


_UNRESOLVED_STATUSES = frozenset({"open", "failed", "not_evaluable"})


def _unresolved(items: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    return [dict(item) for item in items if item["status"] in _UNRESOLVED_STATUSES]


def checklist_item_line(item: Mapping[str, Any]) -> str:
    """One checklist item as the CLI shows it: priority, status, id and summary, its deferred items, then its next command."""
    line = f"  {item['priority']} {item['status']:<14} {item['id']}: {item['summary']}"
    for deferred in item.get("deferred_items") or ():
        line += f"\n      - {deferred['id']} [{deferred['severity']}] {deferred['title']} -- follow-up: {deferred['follow_up']}"
    return line + (f"\n      Next: {item['next_command']}" if item.get("next_command") else "")


def handle_closeout_checklist(args: Any, conn: sqlite3.Connection) -> dict[str, Any]:
    year = _year(args)
    closeout = _latest_closeout(conn, year)
    items = build_checklist(conn, year, closeout)
    summary = _checklist_summary(items)
    header = (
        f"tax closeout checklist {year}: {summary['items']} item(s), "
        f"{len(summary['p0_findings'])} P0 finding(s)"
        + (f" ({', '.join(summary['p0_findings'])})" if summary["p0_findings"] else "")
    )
    return {
        "data": {"tax_year": year, "closeout": _closeout_summary(closeout), "items": items, "summary": summary},
        "summary": {"items": summary["items"], "p0_findings": len(summary["p0_findings"])},
        "cli_report": "\n".join([header, *(checklist_item_line(item) for item in items)]),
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
    since = changes_since_final(conn, year, latest) if latest is not None else None
    if latest is None or (since is not None and not since["changed"]):
        already_final = latest is not None
        if commit and not already_final:
            raise ValidationError(
                f"No draft closeout for {year} to finalize",
                error_code="closeout_draft_missing",
                next_steps=[
                    f"finance_cli tax closeout manifest --year {year} --dir <archive-dir> --commit --reason <reason>",
                    # Each jurisdiction's filing step depends on its recorded confirmations; the checklist names it.
                    f"finance_cli tax closeout checklist --year {year}",
                ],
            )
        bare = getattr(args, "year", None) is None and not attach_values
        # A final version whose checklist still reads as it froze has nothing to record: preview and commit agree.
        result = _mutation_result(
            conn,
            op=op,
            year=year,
            rows=[],
            extra={
                "tax_year": year,
                "closeout": _closeout_summary(latest),
                "finalizable": False,
                "blockers": ["already_final"] if already_final else ["closeout_draft_missing"],
                "input_help": "finance_cli tax closeout finalize --help",
            },
            next_command=None if already_final else (
                "finance_cli tax closeout finalize --commit" if bare else
                f"finance_cli tax closeout finalize --year {year} --commit --reason <reason>"
            ),
            commit=commit,
            reason=reason,
        )
        if already_final:
            result["cli_report"] = (
                f"tax closeout finalize {year}: nothing to finalize (version {latest['version']} is already final "
                "and the checklist reads as it froze)."
            )
        else:
            result["cli_report"] = (
                f"tax closeout finalize {year}: nothing to finalize (no closeout exists yet). Start a draft with: "
                f"finance_cli tax closeout manifest --year {year} --dir <archive-dir> --commit --reason <reason>"
            )
        return result

    checklist = since["current"] if since is not None else build_checklist(conn, year, latest)
    summary = _checklist_summary(checklist)
    existing = json.loads(latest["attachments_json"])
    attachments = {**existing, **_gate_attachments(conn, year), **attachments_new}
    finalized_at = _utc_now()
    new = {
        "status": "final",
        "finalized_at": finalized_at,
        "checklist_json": _canonical(checklist),
        "attachments_json": _canonical(attachments),
    }
    if since is not None:
        # A final version is immutable: the changed checklist is recorded as a new final version superseding it.
        row = {**_new_version_row(year, latest), **new}
        change = LedgerRowChange("tax_closeouts", row["id"], new=row)
        version, recorded = row["version"], row
    else:
        old = {
            "status": "draft",
            "finalized_at": latest["finalized_at"],
            "checklist_json": latest["checklist_json"],
            "attachments_json": latest["attachments_json"],
        }
        change = LedgerRowChange("tax_closeouts", latest["id"], old=old, new=new)
        version, recorded = latest["version"], {**latest, "status": "final", "finalized_at": finalized_at}
    attach_flags = "".join(f" --attach {shlex.quote(str(item))}" for item in attach_values or ())
    unresolved = _unresolved(checklist)
    next_command = (
        f"finance_cli tax closeout finalize{_flags([('--year', getattr(args, 'year', None))])}"
        f"{attach_flags} --commit --reason <reason>"
    )
    result = _mutation_result(
        conn,
        op=op,
        year=year,
        rows=[change],
        extra={
            "tax_year": year,
            "version": version,
            "closeout": _closeout_summary(recorded),
            "supersedes_final_version": since["version"] if since is not None else None,
            "closed_since": since["closed_since"] if since is not None else [],
            "finalizable": True,
            "checklist_summary": summary,
            "unresolved_items": unresolved,
            "attachments": attachments,
        },
        next_command=next_command,
        commit=commit,
        reason=reason,
    )
    # Detective closeout (TAXPREP-GATE-ENFORCEMENT): open and failed items are frozen into the final
    # record as-is, so the report names every one of them.
    supersedes = f", superseding final version {since['version']}" if since is not None else ""
    if commit:
        head = f"tax closeout finalize {year}: froze version {version} as final{supersedes} (batch {result['data'].get('batch_id')})"
    else:
        head = f"tax closeout finalize {year}: preview; would freeze version {version} as final{supersedes}"
    if unresolved:
        p0 = f", including P0 finding(s) {', '.join(summary['p0_findings'])}" if summary["p0_findings"] else ""
        head += f"; {len(unresolved)} open/failed checklist item(s) {'are' if commit else 'would be'} recorded in it as-is{p0}:"
    else:
        head += "; every checklist item is resolved" + (" except the deferred items below." if any(item["status"] == "deferred" for item in checklist) else ".")
    left = [item for item in checklist if item["status"] == "deferred"]
    lines = [head, *(checklist_item_line(item) for item in unresolved)]
    if since is not None and since["closed_since"]:
        lines += [f"Closed after closeout v{since['version']} (recorded in this version):",
                  *(checklist_item_line(item) for item in since["closed_since"])]
    if left:
        lines += ["Left for after filing (recorded in the final closeout):", *(checklist_item_line(item) for item in left)]
    if not commit:
        lines.append(f"Next: {next_command}")
    result["cli_report"] = "\n".join(lines)
    return result
