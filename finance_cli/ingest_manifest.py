"""Acquisition manifest v1: local byte validation and auditable source evidence.

Files use ``institution_last4_kind_YYYY[_MM].pdf|csv`` (``none`` for an
unknown account). Entries without files record issuer/portal verdicts explicitly;
``portal_none`` is never an issuer attestation. Monthly coverage defaults to the
whole year, bounded by a matching tax source's opened/closed dates when available;
an account whose institution has tax sources but none linked to it has months not known yet.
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
from .institution_names import CANONICAL_NAMES, canonicalize, is_known, normalize_key, similar_names
from .ledger_guard import LedgerPlan, commit_plan, preview_plan
from .statement_sections import detect_sections
from .tax_constants import ACCESS_MODES, FETCH_TECHNIQUE_SET, SOURCE_KINDS
from .tax_sources import expected_periods_for_source, mark_source_evidence

_FILENAME = re.compile(
    r"(?P<institution>[a-zA-Z0-9][a-zA-Z0-9_-]*)_(?P<last4>[0-9]{4}|none)_"
    r"(?P<kind>stmt|activity|tax|annual)_(?P<year>[0-9]{4})"
    r"(?:_(?P<month>0[1-9]|1[0-2]))?\.(?P<ext>pdf|csv)\Z"
)
_FILENAME_PATTERN = "{institution}_{last4|none}_{stmt|activity|tax|annual}_{YYYY}[_{MM}].{pdf|csv}"
_NAME_RULE = (
    f"name does not say institution/account/kind/period; rename to {_FILENAME_PATTERN} "
    "(last4 'none' when the account ending is unknown) and scan again"
)
_PDF_MIN_BYTES = 5120
_PERIOD = re.compile(r"[0-9]{4}(?:-(?:0[1-9]|1[0-2]))?\Z")
_KINDS = {"stmt", "activity", "tax", "annual"}
_VERDICTS = {"acquired", "none_issued", "portal_none", "unavailable", "auth_blocked"}
_TECHNIQUES = set(FETCH_TECHNIQUE_SET)


def _institution(value: str) -> str:
    return canonicalize(str(value).replace("_", " "))


def _institution_key(value: str) -> str:
    """One institution's identity through the name registry: every registered spelling of it gives the same key."""
    return normalize_key(_institution(value))


def scan_command(directory: Path | str, year: int | None) -> str:
    """The command that rebuilds the manifest of ``directory``."""
    return (
        f"finance_cli ingest manifest scan --dir {shlex.quote(str(directory))} "
        f"--year {int(year) if year is not None else '<YYYY>'}"
    )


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
    """Where a committed import moves ``file_path`` from the import folder ``folder``.

    A file imported from a ``processed/`` folder has been moved there already and stays where it is.
    """
    if Path(folder).name == "processed":
        return Path(file_path)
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
        reason = _receipt_problem(path) or "not in manifest.json; scan again to include it"
        findings.append({"file": path.name, "reason": reason})
    return findings


def _receipt_problem(path: Path) -> str | None:
    """The one acceptance rule for a receipt file, naming the rule it breaks and its fix (None: accepted).

    Scan leaves out a file this refuses and lists it as not included; verify refuses a manifest entry it refuses.
    """
    if _parse_name(path.name) is None:
        return _NAME_RULE
    return _inspect_file(path)[1]


def not_included_report(findings: list[dict[str, str]], next_command: str | None = None) -> str:
    """CLI lines for the ``not_included`` Findings of scan, verify and sync-evidence ('' when none)."""
    if not findings:
        return ""
    lines = [f"NOT INCLUDED: {len(findings)} file(s) in the folder are not in the manifest"]
    lines.extend(f"- not included: {finding['file']} - {finding['reason']}" for finding in findings)
    if next_command:
        lines.append(f"After fixing them run: {next_command}")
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


def _bytes_problem(path: Path, prefix: bytes, size: int) -> str | None:
    if path.suffix.lower() == ".pdf":
        if prefix != b"%PDF-":
            return (
                "not a PDF (its bytes do not start with %PDF-; often a saved sign-in or error page); "
                "download the statement again as PDF and scan again"
            )
        if size < _PDF_MIN_BYTES:
            return (
                f"PDF is {size} bytes, under the {_PDF_MIN_BYTES}-byte minimum for a complete statement; "
                "download the full statement again and scan again"
            )
        return None
    try:
        text = path.read_text(encoding="utf-8")
    except UnicodeError:
        return "CSV is not UTF-8 text; export it again as CSV and scan again"
    if not text.strip():
        return "CSV is empty; export it again and scan again"
    return None


def _inspect_file(path: Path) -> tuple[dict[str, Any], str | None]:
    """A file's recorded facts and the byte rule it breaks (None: its bytes are a receipt)."""
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        prefix = stream.read(5)
        digest.update(prefix)
        size += len(prefix)
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
            size += len(chunk)
    problem = _bytes_problem(path, prefix, size)
    return {"sha256": digest.hexdigest(), "size": size, "magic_ok": problem is None}, problem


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
    """Merge current receipts into a manifest, retaining explicit verdicts.

    A file is a receipt when ``_receipt_problem`` accepts it: its canonical name (the only source of an entry's
    institution, account, kind and period) and its bytes. Any other file is left out; the result's ``not_included``
    lists each with the rule it breaks and the fix, as verify does.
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
    files = [path for path in sorted(directory.iterdir()) if path.is_file() and path.suffix.lower() in {".pdf", ".csv"}]
    for path in files:
        parsed = _parse_name(path.name)
        if parsed is None:
            continue
        _local_path(directory, path.name)
        facts, problem = _inspect_file(path)
        if problem is not None:
            continue
        prior = by_path.get(path.name, {})
        entry = {
            **prior, "path": path.name, **facts, **parsed,
            "method": prior.get("method", method), "native": prior.get("native", True),
            "verdict": "acquired", "note": prior.get("note", ""),
        }
        if artifacts:
            entry["artifact_registered"] = conn.execute(
                "SELECT 1 FROM agent_artifacts WHERE sha256=?", (entry["sha256"],)
            ).fetchone() is not None
        entry.pop("sections", None)
        if path.suffix.lower() == ".pdf":
            try:
                entry["sections"] = [section.to_dict() for section in detect_sections(path, conn=conn)]
                entry.pop("section_warning", None)
            except Exception as exc:
                # Byte validation is independent of optional extraction hints.
                entry["section_warning"] = str(exc)
        scanned.append(entry)
        scanned_paths.add(path.name)
    retained = []
    # Files outside the folder's top level (``processed/`` after a committed import) are not listed by
    # ``_not_included``; a retained entry whose file the rule now refuses is reported here instead.
    dropped = []
    for entry in existing:
        if entry.get("verdict") != "acquired":
            retained.append(entry)
            continue
        if entry.get("path") in scanned_paths:
            continue
        file = _acquired_file(directory, entry.get("path"))
        if not file.is_file():
            continue
        problem = _receipt_problem(file)
        if problem is None:
            retained.append(entry)
        elif file.parent.resolve() != directory.resolve():
            dropped.append({"file": str(file.resolve().relative_to(directory.resolve())), "reason": problem})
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
    return {**manifest, "not_included": _not_included(directory, listed) + dropped}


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


def _monthly_coverage(entries, *, year, conn, directory):
    """Missing statement months per account, and the accounts whose months are not known yet.

    An account's months are its matched tax source's (bounded by its opened/closed dates); an institution with no
    tax source defaults to the whole year. When the year has tax sources for the institution but the files'
    account is linked to none of them, which source's dates apply is not known: the account is listed under
    ``coverage_unknown`` with why and the command that links it, instead of a whole year of months.
    """
    groups = defaultdict(list)
    for entry in entries:
        if _entry_errors(entry):
            continue
        if isinstance(entry, dict) and entry.get("kind") == "stmt" and isinstance(entry.get("period"), str) and len(entry["period"]) == 7:
            if year is None or entry["period"][:4] == str(year):
                groups[(_institution(entry.get("institution_key") or ""), entry.get("account_last4"), entry["period"][:4])].append(entry)
    missing = {}
    unknown = {}
    for (institution, last4, entry_year), receipts in groups.items():
        key = f"{institution}:{last4 or 'none'}"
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
            elif any(
                _institution_key(row["institution_name"]) == _institution_key(institution)
                for row in conn.execute("SELECT institution_name FROM tax_sources WHERE tax_year=?", (int(entry_year),))
            ):
                finding = _unmatched(conn, receipts[0], int(entry_year), directory)
                unknown[key] = {"reason": finding["reason"], "next": finding["next"]}
                continue
        fulfilled = {entry["period"] for entry in receipts if entry.get("verdict") == "none_issued" or (entry.get("verdict") == "acquired" and entry.get("magic_ok") is True)}
        gaps = sorted(expected - fulfilled)
        if gaps:
            missing.setdefault(key, []).extend(gaps)
    return missing, unknown


def verify_manifest(dir_path, *, year: int | None = None, conn=None):
    """Validate receipts against bytes; incomplete coverage is reported separately."""
    directory = Path(dir_path)
    try:
        manifest = _load_manifest(directory / "manifest.json")
    except ValidationError as exc:
        return {"ok": False, "errors": [exc.user_message], "warnings": [], "missing_periods": {}, "coverage_unknown": {},
                "duplicate_shas": [], "naming_errors": [], "magic_errors": [], "unregistered_artifacts": [],
                "not_included": [], "year": year}
    report = _verify_manifest(directory, manifest, year=year, conn=conn)
    if report["unregistered_artifacts"]:
        report["warnings"].append(
            f"{len(report['unregistered_artifacts'])} file(s) are not registered in agent_artifacts yet "
            f"({', '.join(report['unregistered_artifacts'])}); ingest manifest sync-evidence --commit registers "
            "each file it records as evidence"
        )
    return report


def _verify_manifest(directory, manifest, *, year, conn):
    """Each error names the file (or entry), the rule it breaks and the fix."""
    report = {"ok": False, "errors": [], "warnings": [], "missing_periods": {}, "coverage_unknown": {}, "duplicate_shas": [], "naming_errors": [], "magic_errors": [], "unregistered_artifacts": []}
    errors, warnings = report["errors"], report["warnings"]
    byte_problems = {}
    sha_paths = defaultdict(set)
    listed = set()
    checked = []
    artifacts = _table_exists(conn, "agent_artifacts")
    for index, original in enumerate(manifest["entries"]):
        entry_errors = _entry_errors(original)
        label = (original.get("path") or f"entry {index}") if isinstance(original, dict) else f"entry {index}"
        errors.extend(f"{label}: {error}; correct it in manifest.json" for error in entry_errors)
        if not isinstance(original, dict):
            continue
        entry = dict(original)
        checked.append(entry)
        if entry.get("verdict") != "acquired":
            if entry.get("path"):
                try:
                    _local_path(directory, entry["path"])
                except ValidationError as exc:
                    errors.append(f"{exc.user_message}; correct the path in manifest.json")
            continue
        entry["magic_ok"] = False
        valid_receipt = not entry_errors
        try:
            path = _acquired_file(directory, entry.get("path"))
        except ValidationError as exc:
            errors.append(f"{exc.user_message}; correct the path in manifest.json")
            continue
        if path in listed:
            errors.append(f"{label}: file occurs more than once in manifest; remove the extra entry from manifest.json")
        listed.add(path)
        parsed = _parse_name(Path(entry["path"]).name)
        if parsed is None:
            report["naming_errors"].append(entry["path"])
            valid_receipt = False
        else:
            for field in ("institution_key", "account_last4", "kind", "period"):
                value = _institution(str(entry.get(field) or "")) if field == "institution_key" else entry.get(field)
                if value != parsed[field]:
                    errors.append(f"{label}: {field} does not match filename; scan again")
                    valid_receipt = False
        if not path.is_file():
            errors.append(f"{label}: file not found in the folder or its processed/ folder; put it back, or scan again to drop its entry")
            entry["magic_ok"] = False
            continue
        try:
            actual, problem = _inspect_file(path)
        except OSError as exc:
            errors.append(f"{label}: cannot read the file ({exc})")
            entry["magic_ok"] = False
            continue
        if original.get("magic_ok") is not True or problem is not None:
            report["magic_errors"].append(entry["path"])
            byte_problems[entry["path"]] = problem or "manifest.json does not record it as a valid receipt; scan again"
        entry["magic_ok"] = valid_receipt and problem is None and original.get("magic_ok") is True
        for field in ("sha256", "size"):
            if entry.get(field) != actual[field]:
                errors.append(f"{label}: {field} does not match file (it changed after the scan); scan again")
                entry["magic_ok"] = False
        if isinstance(entry.get("sha256"), str):
            sha_paths[entry["sha256"]].add(entry["path"])
        sha_paths[actual["sha256"]].add(entry["path"])
        if artifacts and conn.execute("SELECT 1 FROM agent_artifacts WHERE sha256=?", (actual["sha256"],)).fetchone() is None:
            if manifest.get("require_artifacts", False):
                errors.append(
                    f"{label}: sha256 is not registered in agent_artifacts, which this manifest requires; register it: "
                    f"finance_cli agent artifact put --file {shlex.quote(str(path))} --producer user --commit --reason \"<why>\""
                )
            else:
                report["unregistered_artifacts"].append(entry["path"])
    # A folder file the manifest does not hold is not evidence and not a failure: a Finding for the reader.
    report["not_included"] = _not_included(directory, listed)
    report["duplicate_shas"] = [{"sha256": sha, "paths": sorted(paths)} for sha, paths in sorted(sha_paths.items()) if len(paths) > 1]
    errors.extend(f"{name}: {_NAME_RULE}" for name in report["naming_errors"])
    errors.extend(f"{name}: {byte_problems[name]}" for name in report["magic_errors"])
    errors.extend(
        f"{', '.join(item['paths'])}: the same bytes (sha256 {item['sha256']}) under more than one name; "
        "keep the file whose name is right, delete the others and scan again"
        for item in report["duplicate_shas"]
    )
    report["missing_periods"], report["coverage_unknown"] = _monthly_coverage(
        checked, year=year, conn=conn, directory=directory
    )
    if report["missing_periods"]:
        warnings.append("Monthly evidence coverage is incomplete; portal_none does not fulfill a period")
    report["ok"] = not errors
    report["year"] = year if year is not None else manifest.get("year")
    return report


def verification_error(directory: Path | str, report: dict[str, Any]) -> ValidationError:
    """The refusal of a manifest that fails verification: every failing file with its rule and fix, then the
    command that rebuilds the manifest."""
    lines = [f"Acquisition manifest verification failed ({len(report['errors'])} problem(s)):"]
    lines.extend(f"- {error}" for error in report["errors"])
    return ValidationError(
        "\n".join(lines), error_code="invalid_manifest", next_steps=[scan_command(directory, report.get("year"))], context=report,
    )


def _match_source(conn, entry, year):
    key = _institution_key(entry["institution_key"])
    sources = [dict(row) for row in conn.execute("SELECT * FROM tax_sources WHERE tax_year=?", (year,)) if _institution_key(row["institution_name"]) == key]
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


def _unmatched(conn, entry, year: int, directory: Path) -> dict[str, Any]:
    """Why ``_match_source`` finds no tax source/account for ``entry``, and the commands that fix it."""
    name = entry["institution_key"]
    last4 = entry.get("account_last4")
    finding = {
        "file": entry.get("path"), "institution_key": name, "account_last4": last4,
        "period": entry["period"], "verdict": entry["verdict"],
    }
    year_sources = [dict(row) for row in conn.execute(
        "SELECT * FROM tax_sources WHERE tax_year=? ORDER BY institution_name, id", (year,)
    )]
    same = [source for source in year_sources if _institution_key(source["institution_name"]) == _institution_key(name)]
    if same:
        source_ids = ", ".join(source["id"] for source in same)
        # The account to link is an active one: a deactivated account (closed, or a duplicate the user
        # turned off) is not where the file's statements go.
        candidates = [
            row["id"] for row in conn.execute(
                "SELECT id, institution_name FROM accounts WHERE card_ending=? AND is_active=1 ORDER BY id", (last4,)
            )
            if _institution_key(row["institution_name"] or "") == _institution_key(name)
        ] if last4 else []
        account = candidates[0] if len(candidates) == 1 else "'<account-id>'"
        source = same[0]["id"] if len(same) == 1 else "'<source-id>'"
        finding["reason"] = (
            f"no account ending {last4 or '(none)'} is linked to the TY{year} {same[0]['institution_name']} "
            f"tax source ({source_ids}); link the account the file is for"
        )
        finding["next"] = [f"finance_cli tax sources link --year {year} --source {source} --account {account}"]
        if len(candidates) != 1:
            finding["next"].insert(0, "finance_cli account list")
        return finding
    similar = sorted({
        _institution(source["institution_name"]) for source in year_sources if similar_names(source["institution_name"], name)
    })
    if len(similar) == 1:
        canonical = similar[0]
        if normalize_key(canonical) not in CANONICAL_NAMES and not is_known(name):
            finding["reason"] = (
                f"the file names institution '{name}', which is not a registered name of the TY{year} tax source "
                f"'{canonical}'; register it as that institution's other name"
            )
            finding["next"] = [
                f"finance_cli ingest normalizer register --name {shlex.quote(canonical)} --alias {shlex.quote(name)} --commit"
            ]
            return finding
        slug = normalize_key(canonical).replace(" ", "_")
        finding["reason"] = (
            f"the file names institution '{name}', which is not a name of the TY{year} tax source '{canonical}'; "
            f"rename the file to start with '{slug}_', then scan again"
        )
        finding["next"] = [scan_command(directory, year)]
        return finding
    add = f"finance_cli tax sources add --year {year} --kind '<kind>' --institution {shlex.quote(name)}"
    role, why = "--role '<business|personal|mixed>'", "--reason '<why>'"
    finding["next"] = [f"finance_cli tax sources list --year {year}", f"{add} {role} {why}"]
    if entry["kind"] not in ("tax", "annual"):
        finding["reason"] = (
            f"no TY{year} tax source is for institution '{name}'; add one with the kind that fits "
            f"({', '.join(SOURCE_KINDS)}), or, if a listed source is this institution under another name, register "
            "this name as its alias with finance_cli ingest normalizer register"
        )
        return finding
    # A tax form's issuer (a client's 1099-NEC, a platform's 1099-K) is a source that sends that form and no statements.
    imported = conn.execute(
        "SELECT doc_type FROM tax_documents WHERE file_sha256=? AND tax_year=? ORDER BY version DESC LIMIT 1",
        (entry.get("sha256"), year),
    ).fetchone()
    form = entry.get("form") or (imported["doc_type"] if imported else None)
    expect = json.dumps({"statements": "none", "forms": [form or "<FORM_TYPE>"]})
    # A client that issues a 1099-NEC paid for the user's work: the source is business (tax_sources.handle_sources_add's
    # default for such a source).
    role = "--role business" if form == "1099-NEC" else role
    finding["next"][1] = f"{add} --expect {shlex.quote(expect)} {role} {why}"
    finding["reason"] = (
        f"no TY{year} tax source is for '{name}', the issuer of this tax form; add the issuer as a source that sends "
        f"{form or 'this form'} and no statements, with the kind that fits ({', '.join(SOURCE_KINDS)}), or, if a listed "
        "source is this issuer under another name, register this name as its alias with finance_cli ingest normalizer register"
        + ("" if form else "; <FORM_TYPE> is the form printed on the document (1099-NEC, 1099-K, 1099-INT, ...)")
    )
    return finding


def sync_manifest_evidence(conn, *, dir_path: Path | None = None, manifest_path: Path | None = None, year: int, commit: bool = False, reason: str | None = None, expect_plan: str | None = None):
    """Preview a unified, atomic LedgerPlan validated by tax_sources.mark_source_evidence.

    Evidence and artifact IDs derive from validated receipts, keeping preview and
    commit hashes stable. New artifacts use the owner's uploads storage convention;
    bytes are retained on undo, while their registration and evidence are undone
    together. Preview writes neither bytes nor database rows. Reconciled cells are
    never downgraded; monthly protection spans evidence kinds within the account/
    source scope. Authentication blocks use the canonical ``auth_failed`` reason.
    An entry reaches the source whose institution is the same one through the
    institution-name registry (any registered spelling); an entry no source/account
    takes is listed in ``unmatched`` with why and the commands that fix it.
    """
    if commit and not str(reason or "").strip():
        raise ValidationError("--reason is required with --commit", error_code="reason_required")
    if manifest_path is None and dir_path is None:
        raise ValidationError("--dir or manifest_path is required")
    path = Path(manifest_path) if manifest_path is not None else Path(dir_path) / "manifest.json"
    manifest = _load_manifest(path)
    report = _verify_manifest(path.parent, manifest, year=year, conn=conn)
    if not report["ok"]:
        raise verification_error(path.parent, report)
    warnings = list(report["warnings"])
    results = []
    unmatched = []
    outside_year = []
    rows = []
    planned_cells = set()
    pending_artifacts = {}
    artifacts_available = _table_exists(conn, "agent_artifacts")
    acquired_cells = {
        (_institution_key(entry["institution_key"]), entry.get("account_last4"), entry["kind"], entry["period"], entry.get("form"))
        for entry in manifest["entries"] if entry.get("verdict") == "acquired"
    }
    for entry in manifest["entries"]:
        problems = _entry_errors(entry)
        if problems:
            raise ValidationError("; ".join(problems), error_code="invalid_manifest")
        if int(entry["period"][:4]) != int(year):
            # Accounted for, not recorded: the entry belongs to another tax year's sources.
            outside_year.append({"file": entry.get("path"), "institution_key": entry["institution_key"],
                                 "period": entry["period"], "verdict": entry["verdict"]})
            continue
        receipt_cell = (_institution_key(entry["institution_key"]), entry.get("account_last4"), entry["kind"], entry["period"], entry.get("form"))
        if entry["verdict"] != "acquired" and receipt_cell in acquired_cells:
            warnings.append(f"{entry['institution_key']} {entry['period']}: acquired receipt takes precedence over {entry['verdict']}")
            continue
        if entry["verdict"] == "portal_none":
            warnings.append(f"{entry['institution_key']} {entry['period']}: portal_none skipped; issuer confirmation required")
            continue
        match = _match_source(conn, entry, int(year))
        if match is None:
            unmatched.append(_unmatched(conn, entry, int(year), path.parent))
            continue
        source, account_id = match
        label = {"source_id": source["id"], "institution": source["institution_name"], "file": entry.get("path")}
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
            results.append({**label, "period": period, "state": "reconciled", "preserved": True})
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
                    rel_path=agent_artifacts.artifact_rel_path(artifact_sha256, local_path.name),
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
        # The same evidence already recorded for the source as a whole (before its account was linked) counts too:
        # the source-level row speaks for every account.
        if any(all(old.get(field) == value for field, value in evidence.items() if field not in ("reason", "account_id"))
               for old in visible):
            results.append({**label, "period": period, "state": state, "preserved": True})
            continue
        # The audit batch owns the commit reason, keeping preview identity stable
        # when the caller supplies --reason only for commit.
        identity = json.dumps([cell, evidence, prior], sort_keys=True)
        new_id = "tev_" + hashlib.sha256(identity.encode()).hexdigest()[:32]
        evidence["id"] = new_id
        rows.append({"table_name": "tax_source_evidence", "row_pk": new_id, "old": None, "new": evidence})
        for old in prior:
            rows.append({"table_name": "tax_source_evidence", "row_pk": old["id"], "old": old, "new": {"supersedes_id": new_id}})
        results.append({**label, "period": period, "state": state, "evidence_id": new_id})
    plan = LedgerPlan(op="ingest.manifest.sync-evidence", selector={"manifest_path": str(path.resolve()), "year": int(year)}, reason=str(reason or "").strip() or None, rows=rows)
    next_command = f"finance_cli ingest manifest sync-evidence --dir {shlex.quote(str(path.parent))} --year {int(year)} --commit --reason '<reason>' --expect-plan {plan.hash}"
    extra = {"results": results, "unmatched": unmatched, "outside_year": outside_year, "warnings": warnings,
             "not_included": report["not_included"]}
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
