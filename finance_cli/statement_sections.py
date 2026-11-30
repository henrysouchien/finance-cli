"""Deterministic multi-account PDF section detection and routing.

Partitions per-page PDF text into typed sections (summary / checking /
savings / credit_card / non_ledger / unknown) using a packaged regex pack
(``data/statement_section_patterns.yaml``) merged with the DB-resident
``settings`` key ``statement_section_patterns``. Ledger sections are routed
to accounts via explicit ``--route`` overrides, ``--account-map`` /
``settings`` key ``ingest_routes`` rules, ``accounts.card_ending``, canonical
institution names, and ``account_aliases``.
The explicit ``ingest sections --split-to`` diagnostic writes verified section
PDFs without changing the logical page-range ingestion path or database state.
Account markers and last-four routing hints come only from non-transaction
lines; pages with ledger rows are never summaries. Persistent section keys use
absolute source pages, while detection indices remain UI routing selectors and
diagnostic PDF filename components.
"""

from __future__ import annotations

import fnmatch
import hashlib
import json
import re
import sqlite3
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

SETTINGS_KEY_SECTION_PATTERNS = "statement_section_patterns"
SETTINGS_KEY_INGEST_ROUTES = "ingest_routes"

_PATTERNS_PATH = Path(__file__).resolve().parent / "data" / "statement_section_patterns.yaml"

LEDGER_KINDS = ("checking", "savings", "credit_card", "unknown")
_MARKER_KINDS = ("checking", "savings", "credit_card", "summary")
_NON_LEDGER_REASONS = ("check_images", "disclosures", "how_to_balance")
_VALID_ADD_KINDS = frozenset(_MARKER_KINDS + ("non_ledger",) + _NON_LEDGER_REASONS)
_FIGURES = ("opening", "closing", "credits", "debits")

_PACKAGED_CACHE: dict[str, Any] | None = None


@dataclass
class Section:
    index: int
    pages: list[int]
    kind: str
    last4: str | None = None
    ledger_rows_estimate: int = 0
    reason: str | None = None
    route: dict[str, Any] | None = None

    @property
    def section_key(self) -> str:
        return "p" + "-".join(str(page) for page in self.pages)

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "index": self.index,
            "section_key": self.section_key,
            "pages": list(self.pages),
            "kind": self.kind,
            "last4": self.last4,
            "ledger_rows_estimate": int(self.ledger_rows_estimate),
            "reason": self.reason,
            "route": self.route,
        }
        return data


# ---------------------------------------------------------------- patterns

def _packaged_patterns() -> dict[str, Any]:
    global _PACKAGED_CACHE
    if _PACKAGED_CACHE is None:
        parsed = yaml.safe_load(_PATTERNS_PATH.read_text(encoding="utf-8")) or {}
        if not isinstance(parsed, dict):
            raise ValueError("statement_section_patterns.yaml root must be a mapping")
        markers_raw = parsed.get("markers") or {}
        non_ledger_raw = parsed.get("non_ledger") or {}
        pack: dict[str, Any] = {
            "markers": {
                kind: [str(p) for p in (markers_raw.get(kind) or []) if str(p).strip()]
                for kind in _MARKER_KINDS
            },
            "non_ledger": {
                reason: [str(p) for p in (non_ledger_raw.get(reason) or []) if str(p).strip()]
                for reason in _NON_LEDGER_REASONS
            },
            "last4_patterns": [str(p) for p in (parsed.get("last4_patterns") or []) if str(p).strip()],
            "ledger_row_pattern": str(parsed.get("ledger_row_pattern") or "").strip(),
        }
        _PACKAGED_CACHE = pack
    # deep-ish copy so callers cannot mutate the cache
    return {
        "markers": {k: list(v) for k, v in _PACKAGED_CACHE["markers"].items()},
        "non_ledger": {k: list(v) for k, v in _PACKAGED_CACHE["non_ledger"].items()},
        "last4_patterns": list(_PACKAGED_CACHE["last4_patterns"]),
        "ledger_row_pattern": _PACKAGED_CACHE["ledger_row_pattern"],
    }


def _read_setting(conn: sqlite3.Connection | None, key: str) -> Any:
    if conn is None:
        return None
    try:
        row = conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
    except sqlite3.Error:
        return None
    if row is None:
        return None
    try:
        return row["value"]
    except (IndexError, KeyError, TypeError):
        return row[0]


def _parse_json_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", errors="ignore")
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return json.loads(text)
        except (TypeError, ValueError):
            return None
    return value


def _as_str_list(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value] if value.strip() else []
    if isinstance(value, (list, tuple)):
        return [str(v) for v in value if str(v).strip()]
    return []


def _apply_overlay(pack: dict[str, Any], overlay: Any) -> None:
    if overlay is None:
        return
    if isinstance(overlay, Mapping):
        markers = overlay.get("markers")
        if isinstance(markers, Mapping):
            for kind in _MARKER_KINDS:
                pack["markers"].setdefault(kind, []).extend(_as_str_list(markers.get(kind)))
        for kind in _MARKER_KINDS:
            if kind in overlay:
                pack["markers"].setdefault(kind, []).extend(_as_str_list(overlay.get(kind)))
        non_ledger = overlay.get("non_ledger")
        if isinstance(non_ledger, Mapping):
            for reason in _NON_LEDGER_REASONS:
                pack["non_ledger"].setdefault(reason, []).extend(_as_str_list(non_ledger.get(reason)))
        elif non_ledger is not None:
            pack["non_ledger"].setdefault("disclosures", []).extend(_as_str_list(non_ledger))
        if overlay.get("last4_patterns"):
            pack["last4_patterns"].extend(_as_str_list(overlay.get("last4_patterns")))
        if overlay.get("ledger_row_pattern"):
            pack["ledger_row_pattern"] = str(overlay["ledger_row_pattern"])
        entries = overlay.get("patterns")
        if isinstance(entries, (list, tuple)):
            _apply_overlay(pack, list(entries))
        return
    if isinstance(overlay, (list, tuple)):
        for item in overlay:
            if not isinstance(item, Mapping):
                continue
            kind = str(item.get("kind") or "").strip().lower()
            pats = _as_str_list(item.get("patterns", item.get("pattern")))
            if not pats:
                continue
            if kind in _MARKER_KINDS:
                pack["markers"].setdefault(kind, []).extend(pats)
            elif kind in _NON_LEDGER_REASONS:
                pack["non_ledger"].setdefault(kind, []).extend(pats)
            elif kind == "non_ledger":
                pack["non_ledger"].setdefault("disclosures", []).extend(pats)


def load_section_patterns(
    conn: sqlite3.Connection | None = None,
    patterns: Any = None,
) -> dict[str, Any]:
    """Packaged defaults merged with DB overlay and/or an explicit override."""
    pack = _packaged_patterns()
    if conn is not None:
        _apply_overlay(pack, _parse_json_value(_read_setting(conn, SETTINGS_KEY_SECTION_PATTERNS)))
    if patterns is not None:
        _apply_overlay(pack, patterns)
    return pack


def _compile(patterns: list[str]) -> list[re.Pattern[str]]:
    return [re.compile(pattern, re.IGNORECASE) for pattern in patterns]


def _extract_last4s(text: str, compiled: list[re.Pattern[str]]) -> list[str]:
    found: list[str] = []
    for pat in compiled:
        for match in pat.finditer(text):
            value = match.group(1) if match.groups() else match.group(0)
            digits = re.sub(r"\D", "", str(value))[-4:]
            if len(digits) == 4 and digits not in found:
                found.append(digits)
    return found


# ---------------------------------------------------------------- detection

def detect_sections(
    pdf_path_or_pages: Path | str | Sequence[str],
    *,
    conn: sqlite3.Connection | None = None,
    patterns: Any = None,
) -> list[Section]:
    if isinstance(pdf_path_or_pages, Path):
        from .importers.pdf import extract_pdf_pages_text

        pages_text = extract_pdf_pages_text(pdf_path_or_pages)
    elif isinstance(pdf_path_or_pages, str):
        pages_text = [pdf_path_or_pages]
    else:
        pages_text = [str(p) for p in pdf_path_or_pages]

    pack = load_section_patterns(conn=conn, patterns=patterns)
    marker_res = {kind: _compile(pack["markers"].get(kind, [])) for kind in _MARKER_KINDS}
    non_ledger_res = {r: _compile(pack["non_ledger"].get(r, [])) for r in _NON_LEDGER_REASONS}
    last4_res = _compile(pack["last4_patterns"])
    ledger_re = re.compile(pack["ledger_row_pattern"], re.IGNORECASE)

    per_page: list[dict[str, Any]] = []
    for text in pages_text:
        lines = str(text).splitlines()
        header_lines = [line for line in lines if not ledger_re.search(line.strip())]
        ledger_rows = len(lines) - len(header_lines)
        page_last4s = _extract_last4s("\n".join(header_lines), last4_res)
        kind_present: list[str] = []
        kind_last4s: dict[str, list[str]] = {}
        for kind in ("checking", "savings", "credit_card"):
            hits: list[str] = []
            present = False
            for line in header_lines:
                if any(p.search(line) for p in marker_res[kind]):
                    present = True
                    for last4 in _extract_last4s(line, last4_res):
                        if last4 not in hits:
                            hits.append(last4)
            if present:
                kind_present.append(kind)
                if not hits and len(page_last4s) == 1:
                    hits = list(page_last4s)
                kind_last4s[kind] = hits
        summary_present = any(p.search(str(text)) for p in marker_res["summary"])
        non_ledger_reason: str | None = None
        for reason in _NON_LEDGER_REASONS:
            if any(p.search(str(text)) for p in non_ledger_res[reason]):
                non_ledger_reason = reason
                break

        distinct: set[tuple[str, str | None]] = set()
        for kind in kind_present:
            last4s = kind_last4s.get(kind) or [None]  # type: ignore[list-item]
            for last4 in last4s:
                distinct.add((kind, last4))

        kind: str
        last4: str | None = None
        reason: str | None = None
        if ledger_rows == 0 and (
            len(distinct) >= 2 or len(page_last4s) >= 2
            or (summary_present and not kind_present)
        ):
            kind = "summary"
        elif non_ledger_reason is not None:
            kind = "non_ledger"
            reason = non_ledger_reason
        elif kind_present:
            kind = kind_present[0]
            hits = kind_last4s.get(kind) or []
            last4 = hits[0] if hits else (page_last4s[0] if page_last4s else None)
        elif page_last4s:
            kind = "unknown"
            last4 = page_last4s[0]
        elif ledger_rows > 0:
            kind = "_continuation"
        else:
            kind = "unknown"
        per_page.append(
            {"kind": kind, "last4": last4, "reason": reason, "ledger_rows": int(ledger_rows)}
        )

    # Resolve continuations.
    prev_ledger: tuple[str, str | None] | None = None
    for page in per_page:
        if page["kind"] in LEDGER_KINDS and page["last4"] is not None:
            prev_ledger = (page["kind"], page["last4"])
        elif page["kind"] == "_continuation":
            if prev_ledger is not None:
                page["kind"], page["last4"] = prev_ledger
            else:
                page["kind"] = "unknown"
        elif (
            prev_ledger is not None and page["kind"] == prev_ledger[0]
            and page["last4"] is None and page["ledger_rows"] > 0
        ):
            page["last4"] = prev_ledger[1]

    sections: list[Section] = []
    for offset, page in enumerate(per_page):
        page_no = offset + 1
        key = (page["kind"], page["last4"], page["reason"])
        matching = next(
            (
                section for section in sections
                if (section.kind, section.last4, section.reason) == key
                and (section.pages[-1] == page_no - 1 or page["last4"] is not None)
            ),
            None,
        )
        if matching is not None:
            matching.pages.append(page_no)
            matching.ledger_rows_estimate += int(page["ledger_rows"])
            continue
        sections.append(
            Section(
                index=len(sections) + 1,
                pages=[page_no],
                kind=page["kind"],
                last4=page["last4"],
                ledger_rows_estimate=int(page["ledger_rows"]),
                reason=page["reason"],
            )
        )
    return sections


def split_section_pdfs(
    source: Path, sections: Sequence[Section], output_dir: Path
) -> list[dict[str, Any]]:
    """Write one PDF per detected section and verify its physical page count."""
    from pypdf import PdfReader, PdfWriter

    output_dir.mkdir(parents=True, exist_ok=True)
    split_files: list[dict[str, Any]] = []
    with source.open("rb") as source_file:
        reader = PdfReader(source_file)
        for section in sections:
            out_path = output_dir / f"{source.stem}_s{section.index}_{section.kind}.pdf"
            if not section.pages:
                raise ValueError(f"No pages selected for section {section.section_key}")
            with PdfWriter() as writer:
                for page_no in section.pages:
                    if not 1 <= page_no <= len(reader.pages):
                        raise ValueError(f"Invalid page {page_no} for {source.name}")
                    writer.add_page(reader.pages[page_no - 1])
                with out_path.open("wb") as output_file:
                    writer.write(output_file)
            with out_path.open("rb") as output_file:
                if output_file.read(5) != b"%PDF-":
                    raise ValueError(f"Invalid PDF written for section {section.section_key}")
                output_file.seek(0)
                page_count = len(PdfReader(output_file).pages)
                if page_count != len(section.pages):
                    raise ValueError(
                        f"Page count mismatch for section {section.section_key}: "
                        f"expected {len(section.pages)}, got {page_count}"
                    )
                output_file.seek(0)
                sha256 = hashlib.file_digest(output_file, "sha256").hexdigest()
            split_files.append(
                {
                    "index": section.index,
                    "section_key": section.section_key,
                    "kind": section.kind,
                    "path": str(out_path),
                    "pages": list(section.pages),
                    "page_count": page_count,
                    "sha256": sha256,
                }
            )
    return split_files


# ---------------------------------------------------------------- routing

def _normalize_account_type(value: Any) -> str | None:
    if value is None:
        return None
    probe = str(value).strip().lower().replace(" ", "_").replace("-", "_")
    if probe in {"credit", "card", "creditcard"}:
        return "credit_card"
    if probe in {"checking", "savings", "credit_card"}:
        return probe
    return probe or None


def _account_exists(conn: sqlite3.Connection, account_id: str) -> bool:
    return conn.execute("SELECT 1 FROM accounts WHERE id = ?", (account_id,)).fetchone() is not None


def _parse_routes_override(routes_override: Any) -> dict[int, str]:
    out: dict[int, str] = {}
    if routes_override is None:
        return out
    if isinstance(routes_override, Mapping):
        items = list(routes_override.items())
    elif isinstance(routes_override, (list, tuple)):
        items = []
        for raw in routes_override:
            if isinstance(raw, Mapping):
                for k, v in raw.items():
                    items.append((k, v))
                continue
            text = str(raw)
            if "=" in text:
                k, v = text.split("=", 1)
                items.append((k.strip(), v.strip()))
    else:
        return out
    for key, value in items:
        try:
            idx = int(str(key).strip().lstrip("sS"))
        except ValueError:
            continue
        out[idx] = str(value).strip()
    return out


def _load_account_map_rules(account_map: Any, conn: sqlite3.Connection | None) -> list[dict[str, Any]]:
    rules: list[dict[str, Any]] = []
    def _add(value: Any) -> None:
        parsed = _parse_json_value(value) if isinstance(value, (str, bytes, bytearray)) else value
        if isinstance(parsed, Mapping):
            if "account_id" in parsed:
                rules.append(dict(parsed))
            else:
                _add(parsed.get("routes", parsed.get("rules", [])))
        elif isinstance(parsed, (list, tuple)):
            rules.extend(dict(rule) for rule in parsed if isinstance(rule, Mapping))

    if account_map is not None:
        if isinstance(account_map, (str, Path)):
            candidate = Path(account_map)
            if candidate.exists():
                _add(candidate.read_text(encoding="utf-8"))
            else:
                _add(str(account_map))
        else:
            _add(account_map)
    if conn is not None:
        _add(_parse_json_value(_read_setting(conn, SETTINGS_KEY_INGEST_ROUTES)))
    return rules


def _rule_matches(
    rule: Mapping[str, Any],
    section: Section,
    *,
    institution_hint: str | None,
    file_name: str,
    conn: sqlite3.Connection,
) -> bool:
    match = rule.get("match") if isinstance(rule.get("match"), Mapping) else rule
    if not isinstance(match, Mapping):
        return False
    last4 = match.get("last4")
    if last4 is not None and str(last4).strip() != str(section.last4 or ""):
        return False
    glob = match.get("filename_glob") or match.get("filename") or match.get("glob")
    if glob is not None and not fnmatch.fnmatch(file_name, str(glob)):
        return False
    institution = match.get("institution")
    if institution is not None:
        from .institution_names import canonicalize

        actual_institution = institution_hint
        if not actual_institution:
            row = conn.execute(
                "SELECT institution_name FROM accounts WHERE id = ?",
                (str(rule.get("account_id") or ""),),
            ).fetchone()
            actual_institution = str(row[0]) if row is not None else ""
        if canonicalize(str(institution)).casefold() != canonicalize(actual_institution).casefold():
            return False
    return True


def route_sections(
    conn: sqlite3.Connection,
    sections: list[Section],
    *,
    institution_hint: str | None = None,
    routes_override: Any = None,
    account_map: Any = None,
    file_path: Any = None,
) -> list[Section]:
    overrides = _parse_routes_override(routes_override)
    rules = _load_account_map_rules(account_map, conn)
    file_name = Path(str(file_path)).name if file_path else "statement.pdf"

    for section in sections:
        if section.kind not in LEDGER_KINDS or int(section.ledger_rows_estimate) <= 0:
            continue
        # 1. explicit --route
        if section.index in overrides:
            value = overrides[section.index]
            if value.lower() == "skip":
                section.route = {"status": "skipped", "via": "route_flag"}
                continue
            if not _account_exists(conn, value):
                raise ValueError(f"Account '{value}' not found (route for section {section.index})")
            section.route = {"status": "routed", "account_id": value, "via": "route_flag"}
            continue
        # 2. account-map / ingest_routes rules
        routed = False
        for rule in rules:
            account_id = rule.get("account_id")
            if not account_id:
                continue
            if _rule_matches(rule, section, institution_hint=institution_hint, file_name=file_name, conn=conn):
                acct = str(account_id)
                if not _account_exists(conn, acct):
                    continue
                section.route = {"status": "routed", "account_id": acct, "via": "account_map"}
                routed = True
                break
        if routed:
            continue
        # Resolve alias targets before narrowing or deciding uniqueness.
        from .institution_names import canonicalize

        candidates: list[str] = []
        alias_candidates: set[str] = set()
        if section.last4:
            rows = conn.execute(
                """
                SELECT a.id, COALESCE(target.id, a.id) AS target_id,
                       COALESCE(target.institution_name, a.institution_name) AS institution_name,
                       COALESCE(target.account_type, a.account_type) AS account_type
                  FROM accounts a
                  LEFT JOIN account_aliases aa ON aa.hash_account_id = a.id
                  LEFT JOIN accounts target ON target.id = aa.canonical_id
                 WHERE a.card_ending = ?
                """,
                (section.last4,),
            ).fetchall()
            for row in rows:
                source_id, target_id, institution, account_type = tuple(row)
                if institution_hint and canonicalize(str(institution)).casefold() != canonicalize(institution_hint).casefold():
                    continue
                if section.kind != "unknown" and _normalize_account_type(account_type) != section.kind:
                    continue
                target_id = str(target_id)
                if target_id not in candidates:
                    candidates.append(target_id)
                if target_id != str(source_id):
                    alias_candidates.add(target_id)
        candidates.sort()
        if len(candidates) == 1:
            account_id = candidates[0]
            section.route = {
                "status": "routed",
                "account_id": account_id,
                "via": "account_alias" if account_id in alias_candidates else "card_ending",
            }
            continue
        section.route = {
            "status": "unrouted",
            "candidates": candidates,
            "next_step": (
                f"ingest statement --file {file_name} "
                f"--route {section.index}=<account_id> | --route {section.index}=skip"
            ),
        }
    return sections


# ---------------------------------------------------------------- overlay writers

def _settings_old_row(conn: sqlite3.Connection, key: str) -> tuple[Any, dict[str, Any] | None]:
    raw = _read_setting(conn, key)
    if raw is None:
        # Distinguish missing row from NULL value.
        try:
            row = conn.execute("SELECT 1 FROM settings WHERE key = ?", (key,)).fetchone()
        except Exception:
            row = None
        if row is None:
            return None, None
    return raw, {"key": key, "value": raw}


def _commit_or_preview(
    conn: sqlite3.Connection,
    *,
    op: str,
    key: str,
    old_row: dict[str, Any] | None,
    new_value: str,
    selector: dict[str, Any],
    commit: bool,
    reason: str | None,
    expect_plan: str | None,
    next_command: str,
    extra: dict[str, Any],
) -> dict[str, Any]:
    from .ledger_guard import LedgerPlan, commit_plan, preview_plan

    plan = LedgerPlan(
        op=op,
        selector=selector,
        reason=reason,
        rows=[("settings", key, old_row, {"key": key, "value": new_value})],
    )
    # Rebuild next command with the real plan hash.
    next_with_hash = next_command.replace("{plan_hash}", plan.hash)
    if not commit:
        return preview_plan(plan, next_command=next_with_hash, extra=extra)
    if not reason or not str(reason).strip():
        raise ValueError("--reason is required for --commit (reason is required for ledger commit)")
    return commit_plan(conn, plan, expect_plan=expect_plan, extra=extra)


def add_section_pattern(
    conn: sqlite3.Connection,
    *,
    kind: str,
    pattern: str,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
) -> dict[str, Any]:
    cleaned_kind = str(kind or "").strip().lower()
    if cleaned_kind not in _VALID_ADD_KINDS:
        raise ValueError(
            f"unsupported section kind {kind!r}; expected one of {sorted(_VALID_ADD_KINDS)}"
        )
    cleaned_pattern = str(pattern or "").strip()
    if not cleaned_pattern:
        raise ValueError("--pattern is required")
    try:
        re.compile(cleaned_pattern)
    except re.error as exc:
        raise ValueError(f"invalid regex pattern {cleaned_pattern!r}: {exc}") from exc

    raw, old_row = _settings_old_row(conn, SETTINGS_KEY_SECTION_PATTERNS)
    existing = _parse_json_value(raw)
    base = dict(existing) if isinstance(existing, Mapping) else None
    prior = base.get("patterns", []) if base is not None else existing
    entries = [dict(entry) for entry in prior if isinstance(entry, Mapping)] if isinstance(prior, list) else []
    new_entry = {"kind": cleaned_kind, "pattern": cleaned_pattern}
    if new_entry not in entries:
        entries.append(new_entry)
    if base is not None:
        base["patterns"] = entries
    new_value = json.dumps(base if base is not None else entries, sort_keys=True)
    return _commit_or_preview(
        conn,
        op="ingest.sections.patterns.add",
        key=SETTINGS_KEY_SECTION_PATTERNS,
        old_row=old_row,
        new_value=new_value,
        selector={"key": SETTINGS_KEY_SECTION_PATTERNS, "kind": cleaned_kind, "pattern": cleaned_pattern},
        commit=commit,
        reason=reason,
        expect_plan=expect_plan,
        next_command=(
            f'finance_cli ingest sections patterns add --kind {cleaned_kind} '
            f'--pattern "{cleaned_pattern}" --expect-plan {{plan_hash}} --commit --reason "{reason or "..."}"'
        ),
        extra={"kind": cleaned_kind, "pattern": cleaned_pattern, "settings_key": SETTINGS_KEY_SECTION_PATTERNS},
    )


def add_summary_label(
    conn: sqlite3.Connection,
    *,
    figure: str,
    label: str,
    commit: bool = False,
    reason: str | None = None,
    expect_plan: str | None = None,
) -> dict[str, Any]:
    from .statement_totals import SETTINGS_KEY_SUMMARY_LABELS

    cleaned_figure = str(figure or "").strip().lower()
    if cleaned_figure not in _FIGURES:
        raise ValueError(f"unsupported figure {figure!r}; expected one of {list(_FIGURES)}")
    cleaned_label = " ".join(str(label or "").strip().split())
    if not cleaned_label:
        raise ValueError("--label is required")

    raw, old_row = _settings_old_row(conn, SETTINGS_KEY_SUMMARY_LABELS)
    existing = _parse_json_value(raw)
    overlay: dict[str, list[str]] = {}
    if isinstance(existing, Mapping):
        for fig in _FIGURES:
            overlay[fig] = _as_str_list(existing.get(fig))
    elif isinstance(existing, list):
        for item in existing:
            if isinstance(item, Mapping):
                fig = str(item.get("figure") or "").strip().lower()
                if fig in _FIGURES:
                    overlay.setdefault(fig, []).extend(
                        _as_str_list(item.get("labels", item.get("label")))
                    )
    labels = overlay.setdefault(cleaned_figure, [])
    if cleaned_label.lower() not in [existing_label.lower() for existing_label in labels]:
        labels.append(cleaned_label)
    overlay = {fig: vals for fig, vals in overlay.items() if vals}
    new_value = json.dumps(overlay, sort_keys=True)
    return _commit_or_preview(
        conn,
        op="ingest.labels.add",
        key=SETTINGS_KEY_SUMMARY_LABELS,
        old_row=old_row,
        new_value=new_value,
        selector={"key": SETTINGS_KEY_SUMMARY_LABELS, "figure": cleaned_figure, "label": cleaned_label},
        commit=commit,
        reason=reason,
        expect_plan=expect_plan,
        next_command=(
            f'finance_cli ingest labels add --figure {cleaned_figure} '
            f'--label "{cleaned_label}" --expect-plan {{plan_hash}} --commit --reason "{reason or "..."}"'
        ),
        extra={"figure": cleaned_figure, "label": cleaned_label, "settings_key": SETTINGS_KEY_SUMMARY_LABELS},
    )


__all__ = [
    "LEDGER_KINDS",
    "SETTINGS_KEY_INGEST_ROUTES",
    "SETTINGS_KEY_SECTION_PATTERNS",
    "Section",
    "add_section_pattern",
    "add_summary_label",
    "detect_sections",
    "load_section_patterns",
    "route_sections",
    "split_section_pdfs",
]
