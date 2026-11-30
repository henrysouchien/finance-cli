"""Acquisition manifest v1: local byte validation and auditable source evidence.

Files use ``institution_last4_kind_YYYY[_MM].pdf|csv`` (``none`` for an
unknown account). Entries without files record issuer/portal verdicts explicitly;
``portal_none`` is never an issuer attestation. Monthly coverage defaults to the
whole year, bounded by a matching tax source's opened/closed dates when available.
A committed ``ingest statement|batch`` moves an acquired file to
``processed_path``; the manifest keeps its acquisition path and resolves it there.
"""
from __future__ import annotations

import hashlib
import json
import re
import shlex
import sqlite3
from collections import defaultdict
from pathlib import Path
from typing import Any

from . import agent_artifacts
from .exceptions import ValidationError
from .institution_names import canonicalize
from .ledger_guard import LedgerPlan, commit_plan, preview_plan
from .statement_sections import detect_sections
from .tax_constants import ACCESS_MODES, FETCH_TECHNIQUE_SET
from .tax_sources import expected_periods_for_source, mark_source_evidence

_FILENAME = re.compile(
    r"(?P<institution>[a-zA-Z0-9][a-zA-Z0-9_-]*)_(?P<last4>[0-9]{4}|none)_"
    r"(?P<kind>stmt|activity|tax|annual)_(?P<year>[0-9]{4})"
    r"(?:_(?P<month>0[1-9]|1[0-2]))?\.(?P<ext>pdf|csv)\Z"
)
_FILENAME_PATTERN = "{institution}_{last4|none}_{stmt|activity|tax|annual}_{YYYY}[_{MM}].{pdf|csv}"
_PERIOD = re.compile(r"[0-9]{4}(?:-(?:0[1-9]|1[0-2]))?\Z")
_KINDS = {"stmt", "activity", "tax", "annual"}
_VERDICTS = {"acquired", "none_issued", "portal_none", "unavailable", "auth_blocked"}
_TECHNIQUES = set(FETCH_TECHNIQUE_SET)


def _institution(value: str) -> str:
    return canonicalize(str(value).replace("_", " "))


def _table_exists(conn: sqlite3.Connection | None, name: str) -> bool:
    return conn is not None and conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone() is not None


def _load_manifest(path: Path) -> dict[str, Any]:
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ValidationError(f"Cannot read manifest {path}: {exc}", error_code="invalid_manifest") from exc
    if not isinstance(manifest, dict) or manifest.get("version") != 1 or not isinstance(manifest.get("entries"), list):
        raise ValidationError("manifest.json requires version 1 and an entries list", error_code="invalid_manifest")
    return manifest


def _local_path(directory: Path, value: Any) -> Path:
    if not isinstance(value, str) or not value.strip():
        raise ValidationError("Acquired entries require a relative path", error_code="invalid_manifest")
    path = Path(value)
    resolved = (directory / path).resolve()
    if path.is_absolute() or ".." in path.parts or resolved == directory.resolve() or not resolved.is_relative_to(directory.resolve()):
        raise ValidationError(f"Manifest path escapes its directory: {value}", error_code="invalid_manifest")
    return resolved


def processed_path(folder: Path, file_path: Path) -> Path:
    """Where a committed import moves ``file_path`` from the import folder ``folder``."""
    return Path(folder) / "processed" / Path(file_path).relative_to(folder)


def _acquired_file(directory: Path, value: Any) -> Path:
    """The file an acquired entry names: at its path, or where a committed import moved it."""
    path = _local_path(directory, value)
    if path.is_file():
        return path
    return processed_path(directory.resolve(), path)


def _not_included(directory: Path, listed: set[Path]) -> list[dict[str, str]]:
    """Findings for PDF/CSV files in ``directory`` that the manifest does not hold."""
    findings = []
    for path in sorted(directory.iterdir()) if directory.is_dir() else []:
        if not path.is_file() or path.suffix.lower() not in {".pdf", ".csv"} or path.resolve() in listed:
            continue
        if _parse_name(path.name) is None:
            reason = (
                f"name does not say institution/account/kind/period; rename to {_FILENAME_PATTERN} "
                "(last4 'none' when the account ending is unknown) and scan again"
            )
        else:
            reason = "not in manifest.json; scan again to include it"
        findings.append({"file": path.name, "reason": reason})
    return findings


def not_included_report(findings: list[dict[str, str]]) -> str:
    """CLI lines for the ``not_included`` Findings of scan, verify and sync-evidence ('' when none)."""
    if not findings:
        return ""
    lines = [f"NOT INCLUDED: {len(findings)} file(s) in the folder are not in the manifest"]
    lines.extend(f"- not included: {finding['file']} - {finding['reason']}" for finding in findings)
    return "\n".join(lines)


def _parse_name(name: str) -> dict[str, Any] | None:
    match = _FILENAME.fullmatch(name)
    if match is None:
        return None
    parts = match.groupdict()
    return {
        "institution_key": _institution(parts["institution"]),
        "account_last4": None if parts["last4"] == "none" else parts["last4"],
        "kind": parts["kind"],
        "period": parts["year"] + (f"-{parts['month']}" if parts["month"] else ""),
    }


def _inspect_file(path: Path) -> dict[str, Any]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        prefix = stream.read(5)
        digest.update(prefix)
        size += len(prefix)
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
            size += len(chunk)
    if path.suffix.lower() == ".pdf":
        magic_ok = prefix == b"%PDF-" and size >= 5120
    else:
        try:
            magic_ok = bool(path.read_text(encoding="utf-8").strip())
        except UnicodeError:
            magic_ok = False
    return {"sha256": digest.hexdigest(), "size": size, "magic_ok": magic_ok}


def _summary(entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str | None], dict[str, list[str]]] = {}
    for entry in entries:
        if not entry.get("institution_key"):
            continue
        key = (entry["institution_key"], entry.get("account_last4"))
        groups.setdefault(key, {}).setdefault(entry.get("verdict", "acquired"), []).append(entry.get("period"))
    return [
        {"institution_key": institution, "account_last4": last4, "periods_by_verdict": verdicts}
        for (institution, last4), verdicts in sorted(groups.items(), key=lambda item: (item[0][0], item[0][1] or ""))
    ]


def scan_manifest(dir_path, *, year: int, conn=None, method: str = "manual_upload", write_file: bool = True):
    """Merge current canonically named PDF/CSV receipts into a manifest, retaining explicit verdicts.

    The filename is the only source of an entry's institution, account, kind and period, so a file named
    otherwise is left out; the result's ``not_included`` lists each such file with the rename to make.
    """
    if method not in ACCESS_MODES:
        raise ValidationError(f"Invalid acquisition method: {method}")
    directory = Path(dir_path)
    if not directory.is_dir():
        raise ValidationError(f"Directory not found: {directory}")
    manifest_path = directory / "manifest.json"
    manifest = _load_manifest(manifest_path) if manifest_path.exists() else {"version": 1, "entries": []}
    existing = manifest["entries"]
    if any(not isinstance(entry, dict) for entry in existing):
        raise ValidationError("Manifest entries must be objects", error_code="invalid_manifest")
    by_path = {entry.get("path"): entry for entry in existing if entry.get("verdict") == "acquired"}
    scanned = []
    scanned_paths = set()
    artifacts = _table_exists(conn, "agent_artifacts")
    files = [
        path for path in sorted(directory.iterdir())
        if path.is_file() and path.suffix.lower() in {".pdf", ".csv"} and _parse_name(path.name) is not None
    ]
    for path in files:
        _local_path(directory, path.name)
        parsed = _parse_name(path.name)
        prior = by_path.get(path.name, {})
        entry = {
            **prior, "path": path.name, **_inspect_file(path), **parsed,
            "method": prior.get("method", method), "native": prior.get("native", True),
            "verdict": "acquired", "note": prior.get("note", ""),
        }
        if artifacts:
            entry["artifact_registered"] = conn.execute(
                "SELECT 1 FROM agent_artifacts WHERE sha256=?", (entry["sha256"],)
            ).fetchone() is not None
        entry.pop("sections", None)
        if path.suffix.lower() == ".pdf" and entry["magic_ok"]:
            try:
                entry["sections"] = [section.to_dict() for section in detect_sections(path, conn=conn)]
                entry.pop("section_warning", None)
            except Exception as exc:
                # Magic validation is independent of optional extraction hints.
                entry["section_warning"] = str(exc)
        scanned.append(entry)
        scanned_paths.add(path.name)
    retained = [
        entry for entry in existing
        if entry.get("verdict") != "acquired"
        or (entry.get("path") not in scanned_paths
            and _acquired_file(directory, entry.get("path")).is_file())
    ]
    entries = retained + scanned
    manifest.update(version=1, year=int(year), entries=entries)
    # Explicit summaries supplied by acquisition recipes must not be discarded.
    if not manifest.get("verdicts") or all("periods_by_verdict" in row for row in manifest["verdicts"] if isinstance(row, dict)):
        manifest["verdicts"] = _summary(entries)
    if write_file:
        manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    listed = {
        _acquired_file(directory, entry["path"]).resolve()
        for entry in entries if entry.get("verdict") == "acquired" and entry.get("path")
    }
    return {**manifest, "not_included": _not_included(directory, listed)}


def _entry_errors(entry: Any) -> list[str]:
    if not isinstance(entry, dict):
        return ["Manifest entries must be objects"]
    errors = []
    if entry.get("method") not in ACCESS_MODES:
        errors.append(f"Invalid method: {entry.get('method')!r}")
    if entry.get("technique") is not None and (not isinstance(entry["technique"], str) or entry["technique"] not in _TECHNIQUES):
        errors.append(f"Invalid technique: {entry['technique']!r}")
    if not isinstance(entry.get("verdict"), str) or entry["verdict"] not in _VERDICTS:
        errors.append(f"Invalid verdict: {entry.get('verdict')!r}")
    if not isinstance(entry.get("kind"), str) or entry["kind"] not in _KINDS:
        errors.append(f"Invalid kind: {entry.get('kind')!r}")
    if not isinstance(entry.get("institution_key"), str) or not entry["institution_key"].strip():
        errors.append("Missing institution_key")
    if entry.get("account_last4") is not None and not re.fullmatch(r"[0-9]{4}", str(entry["account_last4"])):
        errors.append("account_last4 must be four digits or null")
    if not isinstance(entry.get("period"), str) or not _PERIOD.fullmatch(entry["period"]):
        errors.append(f"Invalid period: {entry.get('period')!r}")
    if "native" in entry and not isinstance(entry["native"], bool):
        errors.append("native must be a boolean")
    return errors


def _monthly_missing(entries, *, year, conn):
    groups = defaultdict(list)
    for entry in entries:
        if _entry_errors(entry):
            continue
        if isinstance(entry, dict) and entry.get("kind") == "stmt" and isinstance(entry.get("period"), str) and len(entry["period"]) == 7:
            if year is None or entry["period"][:4] == str(year):
                groups[(_institution(entry.get("institution_key") or ""), entry.get("account_last4"), entry["period"][:4])].append(entry)
    missing = {}
    for (institution, last4, entry_year), receipts in groups.items():
        expected = {f"{entry_year}-{month:02d}" for month in range(1, 13)}
        if _table_exists(conn, "tax_sources"):
            try:
                match = _match_source(conn, {"institution_key": institution, "account_last4": last4}, int(entry_year))
            except ValidationError:
                match = None
            if match:
                source, _ = match
                months, _ = expected_periods_for_source(source, int(entry_year))
                expected = set(months) if months else {
                    period for period in expected
                    if (not source.get("opened_on") or period >= source["opened_on"][:7])
                    and (not source.get("closed_on") or period <= source["closed_on"][:7])
                }
        fulfilled = {entry["period"] for entry in receipts if entry.get("verdict") == "none_issued" or (entry.get("verdict") == "acquired" and entry.get("magic_ok") is True)}
        gaps = sorted(expected - fulfilled)
        if gaps:
            key = f"{institution}:{last4 or 'none'}"
            missing.setdefault(key, []).extend(gaps)
    return missing


def verify_manifest(dir_path, *, year: int | None = None, conn=None):
    """Validate receipts against bytes; incomplete coverage is reported separately."""
    directory = Path(dir_path)
    try:
        manifest = _load_manifest(directory / "manifest.json")
    except ValidationError as exc:
        return {"ok": False, "errors": [exc.user_message], "warnings": [], "missing_periods": {},
                "duplicate_shas": [], "naming_errors": [], "magic_errors": [], "not_included": []}
    return _verify_manifest(directory, manifest, year=year, conn=conn)


def _verify_manifest(directory, manifest, *, year, conn):
    report = {"ok": False, "errors": [], "warnings": [], "missing_periods": {}, "duplicate_shas": [], "naming_errors": [], "magic_errors": []}
    errors, warnings = report["errors"], report["warnings"]
    sha_paths = defaultdict(set)
    listed = set()
    checked = []
    artifacts = _table_exists(conn, "agent_artifacts")
    for index, original in enumerate(manifest["entries"]):
        entry_errors = _entry_errors(original)
        label = (original.get("path") or f"entry {index}") if isinstance(original, dict) else f"entry {index}"
        errors.extend(f"{label}: {error}" for error in entry_errors)
        if not isinstance(original, dict):
            continue
        entry = dict(original)
        checked.append(entry)
        if entry.get("verdict") != "acquired":
            if entry.get("path"):
                try:
                    _local_path(directory, entry["path"])
                except ValidationError as exc:
                    errors.append(exc.user_message)
            continue
        entry["magic_ok"] = False
        valid_receipt = not entry_errors
        try:
            path = _acquired_file(directory, entry.get("path"))
        except ValidationError as exc:
            errors.append(exc.user_message)
            continue
        if path in listed:
            errors.append(f"{label}: file occurs more than once in manifest")
        listed.add(path)
        parsed = _parse_name(Path(entry["path"]).name)
        if parsed is None:
            report["naming_errors"].append(entry["path"])
            valid_receipt = False
        else:
            for field in ("institution_key", "account_last4", "kind", "period"):
                value = _institution(str(entry.get(field) or "")) if field == "institution_key" else entry.get(field)
                if value != parsed[field]:
                    errors.append(f"{label}: {field} does not match filename")
                    valid_receipt = False
        if not path.is_file():
            errors.append(f"{label}: file not found")
            entry["magic_ok"] = False
            continue
        try:
            actual = _inspect_file(path)
        except OSError as exc:
            errors.append(f"{label}: {exc}")
            entry["magic_ok"] = False
            continue
        if original.get("magic_ok") is not True or actual["magic_ok"] is not True:
            report["magic_errors"].append(entry["path"])
        entry["magic_ok"] = valid_receipt and actual["magic_ok"] and original.get("magic_ok") is True
        for field in ("sha256", "size"):
            if entry.get(field) != actual[field]:
                errors.append(f"{label}: {field} does not match file")
                entry["magic_ok"] = False
        if isinstance(entry.get("sha256"), str):
            sha_paths[entry["sha256"]].add(entry["path"])
        sha_paths[actual["sha256"]].add(entry["path"])
        if artifacts and conn.execute("SELECT 1 FROM agent_artifacts WHERE sha256=?", (actual["sha256"],)).fetchone() is None:
            (errors if manifest.get("require_artifacts", False) else warnings).append(f"{label}: sha256 is not registered in agent_artifacts")
    # A folder file the manifest does not hold is not evidence and not a failure: a Finding for the reader.
    report["not_included"] = _not_included(directory, listed)
    report["duplicate_shas"] = [{"sha256": sha, "paths": sorted(paths)} for sha, paths in sorted(sha_paths.items()) if len(paths) > 1]
    errors.extend(f"Non-canonical filename: {name}" for name in report["naming_errors"])
    errors.extend(f"Invalid file magic or size: {name}" for name in report["magic_errors"])
    errors.extend(f"Duplicate sha256: {item['sha256']} ({', '.join(item['paths'])})" for item in report["duplicate_shas"])
    report["missing_periods"] = _monthly_missing(checked, year=year, conn=conn)
    if report["missing_periods"]:
        warnings.append("Monthly evidence coverage is incomplete; portal_none does not fulfill a period")
    report["ok"] = not errors
    return report


def _match_source(conn, entry, year):
    sources = [dict(row) for row in conn.execute("SELECT * FROM tax_sources WHERE tax_year=?", (year,)) if _institution(row["institution_name"]) == _institution(entry["institution_key"])]
    matches = []
    for source in sources:
        accounts = [dict(row) for row in conn.execute(
            "SELECT a.* FROM accounts a JOIN tax_source_accounts l ON l.account_id=a.id WHERE l.source_id=?", (source["id"],)
        )]
        if not accounts and not entry.get("account_id") and len(sources) == 1:
            matches.append((source, None))
            continue
        account_id = entry.get("account_id")
        last4 = entry.get("account_last4")
        if account_id or last4:
            accounts = [account for account in accounts if (not account_id or account["id"] == account_id) and (not last4 or account.get("card_ending") == last4)]
            matches.extend((source, account["id"]) for account in accounts)
        else:
            matches.append((source, accounts[0]["id"] if len(accounts) == 1 else None))
    if len(matches) > 1:
        raise ValidationError(f"Ambiguous tax source/account for {entry['institution_key']} {entry.get('account_last4') or 'none'}", error_code="ambiguous_manifest_source")
    return matches[0] if matches else None


def sync_manifest_evidence(conn, *, dir_path: Path | None = None, manifest_path: Path | None = None, year: int, commit: bool = False, reason: str | None = None, expect_plan: str | None = None):
    """Preview a unified, atomic LedgerPlan validated by tax_sources.mark_source_evidence.

    Evidence and artifact IDs derive from validated receipts, keeping preview and
    commit hashes stable. New artifacts use the owner's uploads storage convention;
    bytes are retained on undo, while their registration and evidence are undone
    together. Preview writes neither bytes nor database rows. Reconciled cells are
    never downgraded; monthly protection spans evidence kinds within the account/
    source scope. Authentication blocks use the canonical ``auth_failed`` reason.
    """
    if commit and not str(reason or "").strip():
        raise ValidationError("--reason is required with --commit", error_code="reason_required")
    if manifest_path is None and dir_path is None:
        raise ValidationError("--dir or manifest_path is required")
    path = Path(manifest_path) if manifest_path is not None else Path(dir_path) / "manifest.json"
    manifest = _load_manifest(path)
    report = _verify_manifest(path.parent, manifest, year=year, conn=conn)
    if not report["ok"]:
        raise ValidationError("Manifest verification failed", error_code="invalid_manifest", context=report)
    warnings = list(report["warnings"])
    results = []
    rows = []
    planned_cells = set()
    pending_artifacts = {}
    artifacts_available = _table_exists(conn, "agent_artifacts")
    acquired_cells = {
        (_institution(entry["institution_key"]), entry.get("account_last4"), entry["kind"], entry["period"], entry.get("form"))
        for entry in manifest["entries"] if entry.get("verdict") == "acquired"
    }
    for entry in manifest["entries"]:
        problems = _entry_errors(entry)
        if problems:
            raise ValidationError("; ".join(problems), error_code="invalid_manifest")
        if int(entry["period"][:4]) != int(year):
            continue
        receipt_cell = (_institution(entry["institution_key"]), entry.get("account_last4"), entry["kind"], entry["period"], entry.get("form"))
        if entry["verdict"] != "acquired" and receipt_cell in acquired_cells:
            warnings.append(f"{entry['institution_key']} {entry['period']}: acquired receipt takes precedence over {entry['verdict']}")
            continue
        if entry["verdict"] == "portal_none":
            warnings.append(f"{entry['institution_key']} {entry['period']}: portal_none skipped; issuer confirmation required")
            continue
        match = _match_source(conn, entry, int(year))
        if match is None:
            warnings.append(f"{entry['institution_key']} {entry['period']}: no matching tax source/account")
            continue
        source, account_id = match
        kind = {"stmt": "statement_month", "activity": "activity_export", "tax": "tax_form", "annual": "tax_form"}[entry["kind"]]
        period = entry["period"]
        form = entry.get("form")
        _, expected_forms = expected_periods_for_source(source, int(year))
        if kind == "tax_form" and not form:
            if len(expected_forms) == 1:
                form = expected_forms[0]
        cell = (source["id"], account_id, kind, period, form)
        if cell in planned_cells:
            raise ValidationError(f"Multiple manifest verdicts target the same evidence cell: {cell}", error_code="conflicting_manifest_verdicts")
        planned_cells.add(cell)
        cell_rows = [dict(row) for row in conn.execute(
            "SELECT * FROM tax_source_evidence WHERE source_id=? AND (COALESCE(account_id,'')=? OR account_id IS NULL) AND period=? AND supersedes_id IS NULL",
            (source["id"], account_id or "", period),
        )]
        visible = [row for row in cell_rows if row["evidence_kind"] == kind and (
            json.loads(row["detail_json"] or "{}").get("form") == form
            or (form is not None and len(expected_forms) == 1 and json.loads(row["detail_json"] or "{}").get("form") is None))]
        prior = [row for row in visible if row["account_id"] == account_id]
        if any(row["state"] == "reconciled" for row in (cell_rows if kind != "tax_form" else visible)):
            results.append({"source_id": source["id"], "period": period, "state": "reconciled", "preserved": True})
            continue
        state = {"acquired": "acquired", "none_issued": "attested", "unavailable": "blocked", "auth_blocked": "blocked"}[entry["verdict"]]
        detail = {"verdict": entry["verdict"], "method": entry["method"], "manifest_path": str(path.resolve())}
        if state == "attested":
            detail["attestation_kind"] = "no_form_issued"
        artifact_sha256 = entry.get("sha256") if state == "acquired" else None
        artifact_pending = False
        if artifact_sha256 and artifacts_available:
            registered = conn.execute(
                "SELECT 1 FROM agent_artifacts WHERE sha256=?", (artifact_sha256,),
            ).fetchone() is not None
            artifact_pending = not registered
            if artifact_pending and artifact_sha256 not in pending_artifacts:
                local_path = _acquired_file(path.parent, entry["path"])
                data = local_path.read_bytes()
                if len(data) != entry["size"] or hashlib.sha256(data).hexdigest() != artifact_sha256:
                    raise ValidationError(f"{entry['path']}: file changed after verification", error_code="invalid_manifest")
                record = agent_artifacts._record(
                    sha256=artifact_sha256,
                    rel_path=f"uploads/artifacts/{artifact_sha256}/{local_path.name}",
                    name=local_path.name, size_bytes=len(data),
                    magic=agent_artifacts.artifact_magic(data, local_path.name),
                    producer="ingest.manifest.sync-evidence",
                    metadata={"manifest_path": str(path.resolve()), "source_path": entry["path"]},
                )
                pending_artifacts[artifact_sha256] = (record, data)
                rows.append({"table_name": "agent_artifacts", "row_pk": record["id"], "old": None, "new": record})
        preview = mark_source_evidence(
            conn, source_id=source["id"], account_id=account_id, tax_year=int(year), evidence_kind=kind,
            period=period, state=state,
            artifact_sha256=None if artifact_pending else artifact_sha256,
            artifact_relpath=entry.get("path") if state == "acquired" else None,
            detail=detail, form=form,
            blocked_reason=("not_available" if entry["verdict"] == "unavailable" else "auth_failed") if state == "blocked" else None,
            statement=(entry.get("note") or f"Acquisition manifest records issuer verdict none_issued for {period}") if state == "attested" else None,
            commit=False,
        )
        evidence = dict(preview["evidence"])
        evidence.pop("tax_year", None)
        if artifact_pending:
            # Validation cannot resolve an insert that is only in this plan yet.
            # Its verified registration precedes this evidence in the same batch.
            evidence["artifact_sha256"] = artifact_sha256
        warnings.extend(preview["warnings"])
        if any(all(old.get(field) == value for field, value in evidence.items() if field != "reason") for old in prior):
            results.append({"source_id": source["id"], "period": period, "state": state, "preserved": True})
            continue
        # The audit batch owns the commit reason, keeping preview identity stable
        # when the caller supplies --reason only for commit.
        identity = json.dumps([cell, evidence, prior], sort_keys=True)
        new_id = "tev_" + hashlib.sha256(identity.encode()).hexdigest()[:32]
        evidence["id"] = new_id
        rows.append({"table_name": "tax_source_evidence", "row_pk": new_id, "old": None, "new": evidence})
        for old in prior:
            rows.append({"table_name": "tax_source_evidence", "row_pk": old["id"], "old": old, "new": {"supersedes_id": new_id}})
        results.append({"source_id": source["id"], "period": period, "state": state, "evidence_id": new_id})
    plan = LedgerPlan(op="ingest.manifest.sync-evidence", selector={"manifest_path": str(path.resolve()), "year": int(year)}, reason=str(reason or "").strip() or None, rows=rows)
    next_command = f"finance_cli ingest manifest sync-evidence --dir {shlex.quote(str(path.parent))} --year {int(year)} --commit --reason '<reason>' --expect-plan {plan.hash}"
    extra = {"results": results, "warnings": warnings, "not_included": report["not_included"]}
    if expect_plan is not None and expect_plan != plan.hash:
        raise ValidationError(f"Manifest plan changed: expected {expect_plan}, current {plan.hash}", error_code="plan_mismatch")
    envelope = preview_plan(
        plan, next_command=f"finance_cli tax sources status --year {int(year)}" if commit else next_command, extra=extra
    )
    if not commit or not rows:
        envelope["dry_run"] = not commit
        return envelope
    for record, data in pending_artifacts.values():
        agent_artifacts.write_artifact_bytes(conn, record["rel_path"], data)
    return commit_plan(conn, plan, expect_plan=expect_plan, next_command=f"finance_cli tax sources status --year {int(year)}", extra=extra)
