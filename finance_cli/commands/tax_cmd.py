"""Tax command group skeleton (T18).

Phase 0 contract only: registration, flag discipline, hook points, and
preview/error envelopes. Business logic for every leaf lands in later
phases; mutating leaves preview by default and require ``--commit``
(except declared dual-path leaves ``tax sources add|link|dismiss``, which
commit by default and preview with ``--dry-run``), refusing commit paths
with ``not_implemented`` until their owning phase implements them.
"""

from __future__ import annotations

import functools
import hashlib
import json
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable

from .. import tax_intake, tax_payments, tax_profile, tax_sources
from .. import tax_adjustments
from .. import tax_prior_year
from .. import tax_readiness
from .. import tax_bridge
from ..advisory.tax_tables import UnsupportedTaxYear, default_prep_year, default_year, load_year
from ..exceptions import ValidationError
from ..ledger_guard import LedgerPlan, canonical_mutation_envelope, commit_plan, record_batch, resolve_backup

DECLARED_DUAL_PATH_TAX_LEAVES: frozenset[str] = frozenset(
    {"tax.sources.add", "tax.sources.link", "tax.sources.dismiss"}
)

# Leaves that prepare, freeze, or record a return. Each requires ``prep.mode == self_prep``
# for the tax year (``tax prep enable``) before any computation or write. Ungated leaves
# (intake, profile, sources, readiness, tables, payments suggest/list, prep, deadline,
# gates show, hostility, driver-brief, doc) stay open by design (03 D9).
GATED_TAX_LEAVES: frozenset[str] = frozenset(
    {
        "tax.filing-export",
        "tax.adjustments.approve",
        "tax.closeout.manifest",
        "tax.closeout.record-filing",
        "tax.closeout.finalize",
        "tax.prior-year.import",
        "tax.payments.verify",
        "tax.review.plan",
        "tax.review.submit",
        "tax.review.item",
        "tax.review.item-add",
        "tax.review.disposition",
        "tax.handoff",
        "tax.entry.verify",
        "tax.presend-packet",
    }
)

_TAX_DESCRIPTION = (
    "Use when running tax readiness, intake, source reconciliation, "
    "filing-export, review gate, or closeout workflows."
)
_TAX_EPILOG = (
    "Next: start with `finance_cli setup check --profile tax`.\n"
    "Safety: mutating leaves preview by default and require `--commit` "
    "(`--reason` on agent writes); `tax sources add|link|dismiss` commit by "
    "default and preview with `--dry-run`."
)

Configure = Callable[[Any], None]


# ---------------------------------------------------------------------------
# Handlers
# ---------------------------------------------------------------------------

def _make_mutating_handler(command_name: str):
    def handler(args, conn) -> dict[str, Any]:
        is_dual_path = bool(getattr(args, "_dual_path_leaf", False))
        if is_dual_path:
            is_preview = bool(getattr(args, "dry_run", False))
        else:
            is_preview = not bool(getattr(args, "commit", False))
        if is_preview:
            if is_dual_path:
                next_command = f"finance_cli {command_name.replace('.', ' ')}"
            else:
                next_command = f"finance_cli {command_name.replace('.', ' ')} --commit"
            data = canonical_mutation_envelope(
                dry_run=True,
                would_change=0,
                plan_hash=LedgerPlan(op=command_name).hash,
                batch_id=None,
                backup_path=None,
                next_command=next_command,
                extra={"implemented": False, "op": command_name},
            )
            return {
                "data": data,
                "summary": {"dry_run": True, "would_change": 0},
                "cli_report": f"{command_name}: preview only (dry_run); no changes written. Next: {next_command}",
            }
        raise ValidationError(
            f"{command_name} is not implemented yet (Phase 0 skeleton)",
            error_code="not_implemented",
            next_steps=[f"finance_cli {command_name.replace('.', ' ')} --help"],
            context={"command": command_name},
        )

    return handler


def _make_readonly_handler(command_name: str):
    def handler(args, conn) -> dict[str, Any]:
        return {
            "data": {
                "op": command_name,
                "status": "skeleton",
                "year": getattr(args, "year", None),
            },
            "summary": {"ok": True},
            "cli_report": f"{command_name}: skeleton ready",
        }

    return handler


# ---------------------------------------------------------------------------
# tax prep gate / enable / status
# ---------------------------------------------------------------------------

def _year_or_default(args) -> int:
    year = getattr(args, "year", None)
    return default_prep_year() if year is None else year


def prep_gated(handler: Callable[..., dict[str, Any]]) -> Callable[..., dict[str, Any]]:
    """Wrap ``handler`` so ``require_prep_mode`` runs before any computation or write."""
    if getattr(handler, "_prep_gated", False):
        return handler

    @functools.wraps(handler)
    def gated(args, conn, *extra, **kwargs) -> dict[str, Any]:
        tax_profile.require_prep_mode(conn, _year_or_default(args))
        return handler(args, conn, *extra, **kwargs)

    gated._prep_gated = True  # type: ignore[attr-defined]
    return gated


def gated_leaf_handler(command_name: str) -> Callable[..., dict[str, Any]]:
    """Prep-gated handler for a gated leaf that has no owning-phase implementation yet."""
    if command_name not in GATED_TAX_LEAVES:
        raise ValueError(f"{command_name} is not a gated tax leaf")
    if command_name == "tax.filing-export":
        return prep_gated(handle_filing_export)
    if command_name == "tax.adjustments.approve":
        return prep_gated(tax_adjustments.handle_adjustments_approve)
    if command_name == "tax.prior-year.import":
        return prep_gated(tax_prior_year.handle_prior_year_import)
    return prep_gated(_make_mutating_handler(command_name))


def _apply_prep_gate(parser) -> None:
    """Gate every ``GATED_TAX_LEAVES`` leaf under ``parser`` regardless of which module registered it."""
    for action in parser._actions:  # noqa: SLF001 - argparse has no public tree API
        choices = getattr(action, "choices", None)
        if not isinstance(choices, dict) or not hasattr(action, "_name_parser_map"):
            continue
        seen: set[int] = set()
        for child in choices.values():
            if id(child) in seen:
                continue
            seen.add(id(child))
            command_name = child.get_default("command_name")
            handler = child.get_default("func")
            if command_name in GATED_TAX_LEAVES and handler is not None:
                child.set_defaults(func=prep_gated(handler))
            _apply_prep_gate(child)


def _public_fact(fact: dict[str, Any] | None) -> dict[str, Any] | None:
    if fact is None:
        return None
    return {
        "id": fact["id"],
        "tax_year": fact["tax_year"],
        "fact_key": fact["fact_key"],
        "value": fact["value"],
        "status": fact["status"],
        "source": fact["source"],
        "evidence": fact["evidence"],
        "answered_at": fact.get("answered_at"),
    }


def _prep_enable_error(message: str, *, error_code: str, next_command: str) -> ValidationError:
    exc = ValidationError(message, error_code=error_code, next_steps=[next_command])
    exc.next_command = next_command  # type: ignore[attr-defined]
    return exc


def handle_prep_enable(args, conn) -> dict[str, Any]:
    year = _year_or_default(args)
    commit = bool(getattr(args, "commit", False))
    ack_version = getattr(args, "ack_version", None)
    reason = getattr(args, "reason", None)
    next_command = tax_profile.prep_enable_command(year)
    ack_text = tax_profile.prep_ack_text()
    statement_sha256 = hashlib.sha256(ack_text.encode("utf-8")).hexdigest()
    ack_value = {
        "version": tax_profile.ACK_VERSION_V1,
        "acknowledged_at": None,
        "statement_sha256": statement_sha256,
    }
    plan = LedgerPlan(
        op="tax.prep.enable",
        selector={"tax_year": year},
        reason=reason,
        rows=[
            {
                "table": "tax_profile",
                "pk": f"{year}:{tax_profile.PREP_MODE_FACT_KEY}",
                "old": _public_fact(tax_profile.get_fact(conn, year, tax_profile.PREP_MODE_FACT_KEY)),
                "new": {"value": tax_profile.PREP_MODE_SELF_PREP, "status": "attested"},
            },
            {
                "table": "tax_profile",
                "pk": f"{year}:{tax_profile.PREP_ACK_FACT_KEY}",
                "old": _public_fact(tax_profile.get_fact(conn, year, tax_profile.PREP_ACK_FACT_KEY)),
                "new": {"version": tax_profile.ACK_VERSION_V1, "statement_sha256": statement_sha256},
            },
        ],
    )

    if not commit:
        bare_next = (
            "finance_cli tax prep enable --commit"
            if getattr(args, "year", None) is None and getattr(args, "ack_version", None) is None
            else next_command
        )
        data = canonical_mutation_envelope(
            dry_run=True,
            would_change=2,
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=bare_next,
            extra={
                "tax_year": year,
                "ack_text": ack_text,
                "ack_version": tax_profile.ACK_VERSION_V1,
                "statement_sha256": statement_sha256,
                "prep_mode": tax_profile.prep_mode_enabled(conn, year),
                "side_effects": [],
            },
        )
        return {
            "data": data,
            "summary": {"dry_run": True, "would_change": 2},
            "cli_report": (
                f"tax prep enable TY{year}: preview; no changes written.\n{ack_text}\nNext: {next_command}"
            ),
        }

    if ack_version != tax_profile.ACK_VERSION_V1:
        raise _prep_enable_error(
            f"--ack-version must be {tax_profile.ACK_VERSION_V1!r}; got {ack_version!r}",
            error_code="invalid_ack_version",
            next_command=f"{next_command} --reason <reason>",
        )
    if not str(reason or "").strip():
        raise _prep_enable_error(
            "--reason is required with --commit",
            error_code="missing_reason",
            next_command=f"{next_command} --reason <reason>",
        )

    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    ack_value["acknowledged_at"] = now
    backup_path = resolve_backup(conn)
    applied: list[dict] = []
    try:
        if not conn.in_transaction:
            conn.execute("BEGIN")
        mode_fact = tax_profile.set_fact(
            conn,
            year,
            tax_profile.PREP_MODE_FACT_KEY,
            tax_profile.PREP_MODE_SELF_PREP,
            status="attested",
            source="user",
            evidence={"reason": str(reason).strip(), "ack_version": tax_profile.ACK_VERSION_V1},
            answered_at=now,
            commit=False,
            applied_rows=applied,
        )
        ack_fact = tax_profile.set_fact(
            conn,
            year,
            tax_profile.PREP_ACK_FACT_KEY,
            ack_value,
            status="attested",
            source="user",
            evidence={"reason": str(reason).strip()},
            answered_at=now,
            commit=False,
            applied_rows=applied,
        )
        batch_id = record_batch(conn, plan, applied, backup_path=backup_path)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    data = canonical_mutation_envelope(
        dry_run=False,
        would_change=2,
        plan_hash=plan.hash,
        batch_id=batch_id,
        backup_path=backup_path,
        next_command=None,
        extra={
            "tax_year": year,
            "ack_version": tax_profile.ACK_VERSION_V1,
            "prep_mode": True,
            "reason": str(reason).strip(),
            "written": [_public_fact(mode_fact), _public_fact(ack_fact)],
            "side_effects": ["tax_profile"],
        },
    )
    return {
        "data": data,
        "summary": {"dry_run": False, "would_change": 2, "prep_mode": True},
        "cli_report": f"tax prep enable TY{year}: committed; prep mode is on.",
    }


def handle_prep_status(args, conn) -> dict[str, Any]:
    year = _year_or_default(args)
    mode_fact = tax_profile.get_fact(conn, year, tax_profile.PREP_MODE_FACT_KEY)
    ack_fact = tax_profile.get_fact(conn, year, tax_profile.PREP_ACK_FACT_KEY)
    enabled = tax_profile.prep_mode_enabled(conn, year)
    return {
        "data": {
            "tax_year": year,
            "prep_mode": enabled,
            "prep_mode_fact": _public_fact(mode_fact),
            "prep_ack_fact": _public_fact(ack_fact),
            "next": None if enabled else tax_profile.prep_enable_command(year),
        },
        "summary": {"prep_mode": enabled},
        "cli_report": f"tax prep status TY{year}: prep mode is {'on' if enabled else 'off'}.",
    }


# ---------------------------------------------------------------------------
# tax tables verify / diff
# ---------------------------------------------------------------------------

_STALE_AFTER_DAYS = 90
_VALID_STATUSES = frozenset({"verified", "provisional", "unverified"})
_BRACKET_FILING_STATUSES = ("single", "married_filing_jointly", "married_filing_separately", "head_of_household")


def _today() -> date:
    return date.today()


def _verify_command(year: int) -> str:
    return f"finance_cli tax tables verify --year {year} --live-checklist"


def _bracket_violations(rows: list[Any]) -> list[str]:
    """Return human-readable monotonicity violations for ``(lower, upper, rate)`` rows."""
    problems: list[str] = []
    if not rows:
        return ["no brackets"]
    if rows[0][0] != 0:
        problems.append(f"first lower bound is {rows[0][0]!r}, expected 0")
    if rows[-1][1] is not None:
        problems.append(f"last upper bound is {rows[-1][1]!r}, expected None")
    for index, (lower, upper, rate) in enumerate(rows):
        if index + 1 < len(rows):
            next_lower, _next_upper, next_rate = rows[index + 1]
            if upper is None or not lower < upper:
                problems.append(f"bracket {index} lower {lower!r} is not below upper {upper!r}")
            if upper != next_lower:
                problems.append(f"bracket {index} upper {upper!r} != bracket {index + 1} lower {next_lower!r}")
            if not rate < next_rate:
                problems.append(f"bracket {index} rate {rate!r} is not below next rate {next_rate!r}")
        elif upper is not None and not lower < upper:
            problems.append(f"bracket {index} lower {lower!r} is not below upper {upper!r}")
    return problems


def verify_tax_year(year: int, *, today: date | None = None, tables: Any = None) -> dict[str, Any]:
    """Deterministic checks over one tax year's shipped statutory tables."""
    if tables is None:
        try:
            tables = load_year(year)
        except UnsupportedTaxYear as exc:
            return {
                "year": int(year),
                "ok": False,
                "shipped": False,
                "issues": [{"key": "*", "kind": "unshipped_year", "detail": str(exc)}],
                "verified_count": 0,
                "total_count": 0,
                "verified_ratio": 0.0,
                "next_command": _verify_command(year),
            }
    effective_today = today if today is not None else _today()
    issues: list[dict[str, Any]] = []

    def _stale_issue(key: str, as_of_text: str, parsed: date, kind: str = "stale_as_of") -> dict[str, Any]:
        age_days = (effective_today - parsed).days
        return {
            "key": key,
            "kind": kind,
            "age_days": age_days,
            "as_of": as_of_text,
            "detail": f"{key} as_of {as_of_text} is {age_days} days old (> {_STALE_AFTER_DAYS}d)",
        }

    def _parse_as_of(raw: Any) -> date | None:
        try:
            return date.fromisoformat(str(raw))
        except ValueError:
            return None

    # 1-3. Schema/provenance, freshness, status.
    for key, item in tables.entries.items():
        problems: list[str] = []
        if item.get("value") is None:
            problems.append("value is None")
        for field in ("source", "url", "as_of"):
            if not str(item.get(field) or "").strip():
                problems.append(f"{field} is empty")
        parsed = _parse_as_of(item.get("as_of")) if str(item.get("as_of") or "").strip() else None
        if str(item.get("as_of") or "").strip() and parsed is None:
            problems.append(f"as_of {item.get('as_of')!r} is not YYYY-MM-DD")
        status = item.get("status")
        if status not in _VALID_STATUSES:
            problems.append(f"status {status!r} not in {sorted(_VALID_STATUSES)}")
        if problems:
            issues.append({"key": key, "kind": "schema_invalid", "detail": f"{key}: " + "; ".join(problems)})
        if parsed is not None and (effective_today - parsed).days > _STALE_AFTER_DAYS:
            issues.append(_stale_issue(key, str(item["as_of"]), parsed))
        if status in _VALID_STATUSES and status != "verified":
            issues.append(
                {
                    "key": key,
                    "kind": "unverified_status",
                    "status": status,
                    "detail": f"{key} has status={status!r}",
                }
            )

    # 4. Monotonic brackets.
    for name, by_status in (
        ("federal_brackets", tables.federal_brackets_bounds),
        ("ny_brackets", tables.ny_brackets),
        ("nyc_brackets", tables.nyc_brackets),
    ):
        for filing_status in _BRACKET_FILING_STATUSES:
            for problem in _bracket_violations(list(by_status[filing_status])):
                key = f"{name}.{filing_status}"
                issues.append({"key": key, "kind": "non_monotonic_brackets", "detail": f"{key}: {problem}"})

    # 5. Statutory mfj == 2 x single relations.
    for name, mapping in (("standard_deduction", tables.standard_deduction), ("qbi_thresholds", tables.qbi_thresholds)):
        if mapping["married_filing_jointly"] != 2 * mapping["single"]:
            key = f"{name}.married_filing_jointly"
            issues.append(
                {
                    "key": key,
                    "kind": "mfj_double_single_violation",
                    "detail": f"{key} {mapping['married_filing_jointly']!r} != 2 x single {mapping['single']!r}",
                }
            )
    single_rows = tables.federal_brackets_bounds["single"]
    mfj_rows = tables.federal_brackets_bounds["married_filing_jointly"]
    for index in range(min(6, len(single_rows), len(mfj_rows))):
        if mfj_rows[index][0] != 2 * single_rows[index][0]:
            key = "federal_brackets.married_filing_jointly"
            issues.append(
                {
                    "key": key,
                    "kind": "mfj_double_single_violation",
                    "detail": (
                        f"{key} bracket {index} lower {mfj_rows[index][0]!r} != "
                        f"2 x single lower {single_rows[index][0]!r}"
                    ),
                }
            )

    # 6. verify_live register.
    for item in tables.verify_live:
        live_key = str(item.get("key"))
        parsed = _parse_as_of(item.get("as_of"))
        stale = parsed is None or (effective_today - parsed).days > _STALE_AFTER_DAYS
        if item.get("status") == "verified" and not stale:
            continue
        if any(iss["key"] == live_key or str(iss["key"]).startswith(f"{live_key}.") for iss in issues):
            continue
        issues.append(
            {
                "key": f"verify_live.{live_key}",
                "kind": "unresolved_verify_live",
                "status": item.get("status"),
                "as_of": item.get("as_of"),
                "detail": f"verify_live item {live_key} is status={item.get('status')!r} as_of={item.get('as_of')!r}",
            }
        )

    blocked = {iss["key"] for iss in issues if iss["kind"] in {"stale_as_of", "schema_invalid"}}
    total_count = len(tables.entries)
    verified_count = sum(
        1 for key, item in tables.entries.items() if item.get("status") == "verified" and key not in blocked
    )
    ok = not issues
    return {
        "year": int(tables.year),
        "ok": ok,
        "shipped": True,
        "issues": issues,
        "verified_count": verified_count,
        "total_count": total_count,
        "verified_ratio": round(verified_count / total_count, 4) if total_count else 0.0,
        "next_command": None if ok else _verify_command(tables.year),
    }


def _load_year_or_raise(year: int):
    try:
        return load_year(year)
    except UnsupportedTaxYear as exc:
        raise ValidationError(
            str(exc),
            error_code="unsupported_tax_year",
            next_steps=[f"finance_cli tax tables verify --year {year}"],
            context={"year": int(year)},
        ) from exc


def handle_tables_verify(args, conn) -> dict[str, Any]:
    year = args.year if getattr(args, "year", None) is not None else default_year()
    if getattr(args, "live_checklist", False):
        tables = _load_year_or_raise(year)
        items = list(tables.verify_live)
        return {
            "data": {"year": tables.year, "verify_live": items, "count": len(items)},
            "summary": {"year": tables.year, "count": len(items)},
            "cli_report": f"Live verification checklist for TY{tables.year}: {len(items)} item(s)",
        }
    report = verify_tax_year(year)
    lines = [
        f"TY{report['year']} tax tables: {'OK' if report['ok'] else 'ISSUES'} "
        f"(verified {report['verified_count']}/{report['total_count']}, ratio={report['verified_ratio']})"
    ]
    lines.extend(f"- [{issue['kind']}] {issue['detail']}" for issue in report["issues"])
    if report["next_command"]:
        lines.append(f"Next: {report['next_command']}")
    return {
        "status": "success" if report["ok"] else "partial_error",
        "data": report,
        "summary": {
            "year": report["year"],
            "ok": report["ok"],
            "verified_ratio": report["verified_ratio"],
            "issue_count": len(report["issues"]),
            "next_command": report["next_command"],
        },
        "cli_report": "\n".join(lines),
    }


def _plain(value: Any) -> Any:
    """JSON-comparable form: tuples -> lists, Decimal -> int/float."""
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _plain(item) for key, item in value.items()}
    return value


def _parse_observed(raw: str) -> list[dict[str, Any]]:
    stripped = raw.strip()
    try:
        if stripped.startswith(("{", "[")):
            text = raw
        else:
            try:
                is_file = Path(raw).is_file()
            except OSError:
                is_file = False
            text = Path(raw).read_text(encoding="utf-8") if is_file else raw
        parsed = json.loads(text)
    except (OSError, ValueError) as exc:
        raise ValidationError(
            f"--observed must be a JSON file path or inline JSON: {exc}",
            error_code="invalid_observed",
            next_steps=["finance_cli tax tables diff --help"],
        ) from exc
    if isinstance(parsed, dict):
        return [{"key": key, "value": value} for key, value in parsed.items()]
    if isinstance(parsed, list) and all(isinstance(item, dict) and "key" in item and "value" in item for item in parsed):
        return parsed
    raise ValidationError(
        "--observed must be a {key: value} mapping or a list of {key, value, source_url} objects",
        error_code="invalid_observed",
        next_steps=["finance_cli tax tables diff --help"],
    )


def _diff_observed(year: int, observed_raw: str) -> dict[str, Any]:
    tables = _load_year_or_raise(year)
    mismatches: list[dict[str, Any]] = []
    matched: list[str] = []
    unknown_keys: list[str] = []
    for item in _parse_observed(observed_raw):
        key = str(item["key"])
        if key in tables.entries:
            expected = tables.entries[key]["value"]
        elif not key.startswith("_") and key in tables.__dataclass_fields__ and key != "entries":
            expected = getattr(tables, key)
        else:
            unknown_keys.append(key)
            continue
        expected, observed = _plain(expected), _plain(item["value"])
        if expected == observed:
            matched.append(key)
        else:
            mismatches.append(
                {"key": key, "expected": expected, "observed": observed, "source_url": item.get("source_url")}
            )
    ok = not mismatches and not unknown_keys
    lines = [
        f"TY{tables.year} observed diff: {len(matched)} matched, {len(mismatches)} mismatched, "
        f"{len(unknown_keys)} unknown"
    ]
    lines.extend(f"- {m['key']}: expected {m['expected']!r}, observed {m['observed']!r}" for m in mismatches)
    lines.extend(f"- unknown key: {key}" for key in unknown_keys)
    return {
        "status": "success" if ok else "partial_error",
        "data": {
            "year": tables.year,
            "ok": ok,
            "mismatches": mismatches,
            "matched": matched,
            "unknown_keys": unknown_keys,
        },
        "summary": {"year": tables.year, "mismatch_count": len(mismatches), "matched_count": len(matched)},
        "cli_report": "\n".join(lines),
    }


def _diff_years(from_year: int, to_year: int) -> dict[str, Any]:
    left = _load_year_or_raise(from_year).entries
    right = _load_year_or_raise(to_year).entries
    changed = [
        {"key": key, "from": _plain(left[key]["value"]), "to": _plain(right[key]["value"])}
        for key in sorted(left.keys() & right.keys())
        if _plain(left[key]["value"]) != _plain(right[key]["value"])
    ]
    unchanged = sorted(key for key in left.keys() & right.keys() if _plain(left[key]["value"]) == _plain(right[key]["value"]))
    only_in_from = sorted(left.keys() - right.keys())
    only_in_to = sorted(right.keys() - left.keys())
    return {
        "data": {
            "from_year": int(from_year),
            "to_year": int(to_year),
            "changed": changed,
            "unchanged": unchanged,
            "only_in_from": only_in_from,
            "only_in_to": only_in_to,
        },
        "summary": {
            "from_year": int(from_year),
            "to_year": int(to_year),
            "changed_count": len(changed),
            "unchanged_count": len(unchanged),
        },
        "cli_report": f"TY{from_year} vs TY{to_year} tax tables: {len(changed)} changed, {len(unchanged)} unchanged",
    }


def handle_tables_diff(args, conn) -> dict[str, Any]:
    observed = getattr(args, "observed", None)
    year = getattr(args, "year", None)
    from_year = getattr(args, "from_year", None)
    to_year = getattr(args, "to_year", None)
    if observed is not None:
        if from_year is not None or to_year is not None:
            raise ValidationError(
                "--observed cannot be combined with --from/--to",
                error_code="invalid_arguments",
                next_steps=["finance_cli tax tables diff --help"],
            )
        return _diff_observed(year if year is not None else default_year(), observed)
    if year is not None:
        raise ValidationError(
            "--year requires --observed; use --from/--to to diff two shipped years",
            error_code="invalid_arguments",
            next_steps=["finance_cli tax tables diff --help"],
        )
    if (from_year is None) != (to_year is None):
        raise ValidationError(
            "--from and --to must be provided together",
            error_code="invalid_arguments",
            next_steps=["finance_cli tax tables diff --help"],
        )
    if from_year is None:
        from_year, to_year = default_year() - 1, default_year()
    return _diff_years(from_year, to_year)


# ---------------------------------------------------------------------------
# tax map rollover
# ---------------------------------------------------------------------------

def _valid_year_or_raise(year: int, *, flag: str) -> int:
    if not isinstance(year, int) or isinstance(year, bool) or not 1000 <= year <= 9999:
        raise ValidationError(
            f"{flag} must be a four-digit year, got {year!r}",
            error_code="invalid_year",
            next_steps=["finance_cli tax map rollover --from 2025 --to 2026"],
            context={"flag": flag},
        )
    return year


def _rollover_next_command(args) -> str:
    parts = ["finance_cli", "tax", "map", "rollover"]
    if getattr(args, "from_year", None) is not None:
        parts += ["--from", str(args.from_year)]
    if getattr(args, "to_year", None) is not None:
        parts += ["--to", str(args.to_year)]
    parts.append("--commit")
    return " ".join(parts)


def handle_map_rollover(args, conn) -> dict[str, Any]:
    to_year = args.to_year if getattr(args, "to_year", None) is not None else default_year()
    from_year = args.from_year if getattr(args, "from_year", None) is not None else to_year - 1
    _valid_year_or_raise(from_year, flag="--from")
    _valid_year_or_raise(to_year, flag="--to")
    if from_year == to_year:
        raise ValidationError(
            "from and to years must differ",
            error_code="invalid_year_range",
            next_steps=["finance_cli tax map rollover --from 2025 --to 2026"],
            context={"from_year": from_year, "to_year": to_year},
        )
    valid_lines = _load_year_or_raise(to_year).schedule_c_lines

    commit = bool(getattr(args, "commit", False))
    reason = str(getattr(args, "reason", None) or "").strip()
    if commit and not reason:
        raise ValidationError(
            "--reason is required with --commit",
            error_code="missing_reason",
            next_steps=[f"finance_cli tax map rollover --from {from_year} --to {to_year} --commit --reason 'rollover'"],
            context={"from_year": from_year, "to_year": to_year},
        )

    source_rows = conn.execute(
        """
        SELECT sm.id, sm.category_id, c.name AS category_name, sm.schedule_c_line,
               sm.line_number, sm.deduction_pct, sm.notes
          FROM schedule_c_map sm
          JOIN categories c ON c.id = sm.category_id
         WHERE sm.tax_year = ?
         ORDER BY sm.line_number ASC, c.name ASC
        """,
        (from_year,),
    ).fetchall()
    existing_category_ids = {
        str(row["category_id"])
        for row in conn.execute("SELECT category_id FROM schedule_c_map WHERE tax_year = ?", (to_year,)).fetchall()
    }

    invalid_lines: list[dict[str, Any]] = []
    already_mapped: list[dict[str, Any]] = []
    to_copy: list[dict[str, Any]] = []
    for row in source_rows:
        category_id = str(row["category_id"])
        if str(row["line_number"]) not in valid_lines:
            invalid_lines.append(
                {
                    "category_id": category_id,
                    "category_name": row["category_name"],
                    "line_number": row["line_number"],
                    "schedule_c_line": row["schedule_c_line"],
                    "reason": f"Line {row['line_number']!r} is not valid in TY{to_year} schedule_c_lines",
                }
            )
        elif category_id in existing_category_ids:
            already_mapped.append(
                {
                    "category_id": category_id,
                    "category_name": row["category_name"],
                    "line_number": row["line_number"],
                }
            )
        else:
            to_copy.append(
                {
                    "category_id": category_id,
                    "category_name": row["category_name"],
                    "schedule_c_line": row["schedule_c_line"],
                    "line_number": row["line_number"],
                    "deduction_pct": float(row["deduction_pct"]),
                    "notes": row["notes"],
                }
            )

    mapped_after = existing_category_ids | {item["category_id"] for item in to_copy}
    unmapped_with_rows = [
        {
            "category_id": str(row["category_id"]),
            "category_name": row["category_name"],
            "txn_count": int(row["txn_count"]),
            "total_cents": int(row["total_cents"]),
        }
        for row in conn.execute(
            """
            SELECT c.id AS category_id, c.name AS category_name,
                   COUNT(*) AS txn_count, COALESCE(SUM(t.amount_cents), 0) AS total_cents
              FROM transactions t
              JOIN categories c ON c.id = t.category_id
             WHERE t.is_active = 1
               AND t.use_type = 'Business'
               AND t.is_payment = 0
               AND t.amount_cents < 0
               AND c.is_income = 0
               AND substr(t.date, 1, 4) IN (?, ?)
             GROUP BY c.id, c.name
             ORDER BY c.name ASC
            """,
            (str(from_year), str(to_year)),
        ).fetchall()
        if str(row["category_id"]) not in mapped_after
    ]
    warnings = [
        f"Category {item['category_name']!r} has {item['txn_count']} active Business expense transaction(s) "
        f"in {from_year}-{to_year} but no TY{to_year} schedule_c_map entry"
        for item in unmapped_with_rows
    ]
    warnings.extend(
        f"Category {item['category_name']!r}: {item['reason']}; not copied" for item in invalid_lines
    )

    plan = LedgerPlan(
        op="tax.map.rollover",
        selector={"from_year": from_year, "to_year": to_year},
        reason=reason,
        rows=[
            {
                "table": "schedule_c_map",
                "pk": f"{to_year}:{item['category_id']}",
                "old": None,
                "new": {
                    "id": f"{to_year}:{item['category_id']}",
                    "category_id": item["category_id"],
                    "schedule_c_line": item["schedule_c_line"],
                    "line_number": item["line_number"],
                    "deduction_pct": item["deduction_pct"],
                    "tax_year": to_year,
                    "notes": item["notes"],
                },
            }
            for item in to_copy
        ],
    )
    extra = {
        "from_year": from_year,
        "to_year": to_year,
        "would_copy": len(to_copy),
        "copied": 0,
        "rows": to_copy,
        "already_mapped": already_mapped,
        "invalid_lines": invalid_lines,
        "unmapped_categories_with_rows": unmapped_with_rows,
        "warnings": warnings,
    }

    if not commit:
        next_command = _rollover_next_command(args)
        extra["commit_command"] = (
            f"finance_cli tax map rollover --from {from_year} --to {to_year} --commit --reason <reason>"
        )
        data = canonical_mutation_envelope(
            dry_run=True,
            would_change=len(to_copy),
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=next_command,
            extra={"side_effects": [], **extra},
        )
        return {
            "data": data,
            "summary": {"dry_run": True, "would_change": len(to_copy), "would_copy": len(to_copy)},
            "cli_report": (
                f"tax map rollover TY{from_year}->TY{to_year}: preview, {len(to_copy)} row(s) to copy, "
                f"{len(invalid_lines)} invalid, {len(already_mapped)} already mapped; no changes written. "
                f"Next: {extra['commit_command']}"
            ),
        }

    extra["copied"] = len(to_copy)
    extra["reason"] = reason
    result = commit_plan(
        conn,
        plan,
        next_command=None,
        extra={"side_effects": ["schedule_c_map"] if to_copy else [], **extra},
    )
    return {
        "data": result,
        "summary": {"dry_run": False, "copied": len(to_copy), "invalid_lines": len(invalid_lines)},
        "cli_report": (
            f"tax map rollover TY{from_year}->TY{to_year}: copied {len(to_copy)} row(s); "
            f"{len(invalid_lines)} invalid, {len(already_mapped)} already mapped."
        ),
    }


def handle_filing_export(args, conn) -> dict[str, Any]:
    """Export read-only, append with --freeze, or verify the selected frozen year."""
    verify = getattr(args, "verify", None)
    if verify:
        row = tax_bridge._filing_snapshot_row(conn, str(verify))
        tax_profile.require_prep_mode(conn, int(row["tax_year"]))
        data = tax_bridge.verify_filing_snapshot(conn, str(verify))
        changed = ", ".join(data["changed_row_ids"]) or "none"
        return {
            "data": data, "summary": {"stale": data["stale"], "changed_rows": len(data["changed_row_ids"])},
            "cli_report": f"Filing snapshot {verify}: {data['status']}; changed row ids: {changed}",
        }
    year = _year_or_default(args)
    tax_profile.require_prep_mode(conn, year)
    freeze = bool(getattr(args, "freeze", False))
    output_format = getattr(args, "output_format", "json")
    output_dir = getattr(args, "output_dir", None)
    rendered: dict[str, str] = {}

    def emit_outputs(built: dict[str, Any]) -> None:
        # For --freeze this runs before the snapshot commits, so an output failure persists nothing.
        markdown = tax_bridge.render_filing_markdown(built)
        rendered["markdown"] = markdown
        if output_format in {"md", "both"}:
            built["markdown"] = markdown
        if output_dir:
            directory = Path(output_dir).expanduser()
            directory.mkdir(parents=True, exist_ok=True)
            stem = f"filing-export-{year}"
            if output_format in {"json", "both"}:
                (directory / f"{stem}.json").write_text(
                    json.dumps(built, sort_keys=True, indent=2, ensure_ascii=False) + "\n", encoding="utf-8",
                )
            if output_format in {"md", "both"}:
                (directory / f"{stem}.md").write_text(markdown, encoding="utf-8")

    if freeze:
        payload = tax_bridge.freeze_filing_export(
            conn, year, allow_blockers=bool(getattr(args, "allow_blockers", False)),
            reason=getattr(args, "reason", None), note=getattr(args, "note", None),
            before_commit=emit_outputs,
        )
    else:
        payload = tax_bridge.build_filing_export(conn, year)
        emit_outputs(payload)
    markdown = rendered["markdown"]
    next_command = None if freeze else f"finance_cli tax filing-export --year {year} --freeze"
    data = canonical_mutation_envelope(
        dry_run=not freeze, would_change=1, plan_hash=payload["meta"]["sha256"],
        next_command=next_command, extra=payload,
    )
    return {
        "data": data, "summary": {**payload["summary"], "dry_run": not freeze, "would_change": 1},
        "cli_report": markdown if output_format in {"md", "both"} else (
            f"Schedule C filing export TY{year}: {payload['meta']['sha256']}; "
            f"{payload['summary']['blockers']} blocker(s)"
            + (f"; frozen snapshot {payload['snapshot']['id']}" if freeze else "; preview")
        ),
    }


# The selected snapshot, not a caller's unrelated --year/default, owns verification gating.
handle_filing_export._prep_gated = True  # type: ignore[attr-defined]


# ---------------------------------------------------------------------------
# Parser helpers
# ---------------------------------------------------------------------------

def _add_year(parser) -> None:
    parser.add_argument(
        "--year", type=int, default=None,
        help="Tax year (default: the last completed calendar year, the return being prepared)",
    )


def _add_tables_year(parser) -> None:
    parser.add_argument(
        "--year", type=int, default=None, help=f"Tax-table year (default: {default_year()}, the planning year)"
    )


def _add_from_to(parser) -> None:
    parser.add_argument("--from", dest="from_year", type=int, default=None)
    parser.add_argument("--to", dest="to_year", type=int, default=None)


def _leaf(subparsers, name, format_parent, command_name, mode, help_text, configure: Configure | None = None):
    """Register one leaf. ``mode`` is ``read``, ``mut`` or ``dual``."""
    parser = subparsers.add_parser(name, parents=[format_parent], help=help_text, description=help_text)
    if configure is not None:
        configure(parser)
    dual = mode == "dual"
    if dual and command_name not in DECLARED_DUAL_PATH_TAX_LEAVES:
        raise ValueError(f"un-declared dual-path tax leaf: {command_name}")
    if mode in {"mut", "dual"}:
        parser.add_argument("--commit", action="store_true", default=False)
        parser.add_argument("--reason", default=None)
        if dual:
            parser.add_argument("--dry-run", action="store_true", default=False)
        parser.set_defaults(
            func=_make_mutating_handler(command_name),
            command_name=command_name,
            _dual_path_leaf=dual,
        )
    elif mode == "read":
        parser.set_defaults(
            func=_make_readonly_handler(command_name),
            command_name=command_name,
            _dual_path_leaf=False,
        )
    else:  # pragma: no cover - internal guard
        raise ValueError(f"unknown tax leaf mode {mode!r}")
    return parser


def _group(subparsers, name, format_parent, dest, help_text):
    parser = subparsers.add_parser(name, parents=[format_parent], help=help_text, description=help_text)
    return parser, parser.add_subparsers(dest=dest, required=True)


# ---------------------------------------------------------------------------
# Core 03 subcommands
# ---------------------------------------------------------------------------

def _register_core(tax_sub, format_parent) -> None:
    # 1. intake
    _, sub = _group(tax_sub, "intake", format_parent, "tax_intake_command", "Tax intake")

    def _intake_next(p):
        _add_year(p)
        p.add_argument("--section", default=None)
        p.add_argument("--limit", type=int, default=8)

    def _facts_arg(raw: str) -> str:
        """CLI-only: read ``--facts`` from a local file when it names one; else pass the text through."""
        if raw.lstrip().startswith(("{", "[")):
            return raw
        path = Path(raw.strip())
        try:
            is_file = path.is_file()
        except OSError:
            return raw
        return path.read_text(encoding="utf-8") if is_file else raw

    def _intake_answer(p):
        _add_year(p)
        p.add_argument(
            "--facts",
            default=None,
            type=_facts_arg,
            help="Inline JSON or an existing local UTF-8 JSON file of answered facts (CLI only)",
        )

    _leaf(sub, "next", format_parent, "tax.intake.next", "read", "Next intake questions", _intake_next).set_defaults(
        func=tax_intake.handle_intake_next
    )
    _leaf(sub, "answer", format_parent, "tax.intake.answer", "mut", "Answer an intake question", _intake_answer).set_defaults(
        func=tax_intake.handle_intake_answer
    )
    _leaf(sub, "rollover", format_parent, "tax.intake.rollover", "mut", "Roll intake forward", _add_from_to).set_defaults(
        func=tax_intake.handle_intake_rollover
    )

    # 2. profile
    _, sub = _group(tax_sub, "profile", format_parent, "tax_profile_command", "Tax profile facts")

    def _profile_get(p):
        _add_year(p)
        p.add_argument("key", nargs="?", default=None)
        p.add_argument("--fact-key", dest="fact_key", default=None)

    def _profile_list(p):
        _add_year(p)
        p.add_argument("--prefix", default=None)

    def _profile_set(p):
        _add_year(p)
        p.add_argument("key", nargs="?", default=None)
        p.add_argument("value", nargs="?", default=None)
        p.add_argument("--fact-key", dest="fact_key", default=None)
        p.add_argument("--value", dest="value_opt", default=None)
        p.add_argument("--status", default="asserted")
        p.add_argument("--evidence", default=None)

    _leaf(sub, "get", format_parent, "tax.profile.get", "read", "Get a profile fact", _profile_get).set_defaults(
        func=tax_intake.handle_profile_get
    )
    _leaf(sub, "list", format_parent, "tax.profile.list", "read", "List profile facts", _profile_list).set_defaults(
        func=tax_intake.handle_profile_list
    )
    _leaf(sub, "set", format_parent, "tax.profile.set", "mut", "Set a profile fact", _profile_set).set_defaults(
        func=tax_intake.handle_profile_set
    )

    # 3. sources
    _, sub = _group(tax_sub, "sources", format_parent, "tax_sources_command", "Tax sources")

    def _sources_add(p):
        _add_year(p)
        p.add_argument("--kind", default=None)
        p.add_argument("--institution", default=None)
        p.add_argument("--profile-label", dest="profile_label", default="")
        p.add_argument("--role", default="unknown")
        p.add_argument("--status", default="active")
        p.add_argument("--opened-on", dest="opened_on", default=None)
        p.add_argument("--closed-on", dest="closed_on", default=None)
        p.add_argument("--access-mode", dest="access_mode", default=None)
        p.add_argument("--discovered-via", dest="discovered_via", default="user")
        p.add_argument("--expect", default=None)
        p.add_argument("--notes", default=None)

    def _sources_link(p):
        _add_year(p)
        p.add_argument("--source", default=None)
        p.add_argument("--account", default=None)

    def _sources_mark(p):
        _add_year(p)
        p.add_argument("--source", default=None)
        p.add_argument("--account", default=None)
        p.add_argument("--kind", default="statement_month")
        p.add_argument("--period", default=None)
        p.add_argument("--state", default=None)
        p.add_argument("--reconcile-method", dest="reconcile_method", default=None)
        p.add_argument("--detail-json", dest="detail_json", default=None)
        p.add_argument("--artifact-sha256", dest="artifact_sha256", default=None)
        p.add_argument("--artifact-relpath", dest="artifact_relpath", default=None)
        p.add_argument("--blocked-reason", dest="blocked_reason", default=None)
        p.add_argument("--statement", default=None)
        p.add_argument("--form", default=None)
        p.add_argument("--actor", default="agent")

    def _sources_candidates(p):
        _add_year(p)
        p.add_argument("--refresh", action="store_true", default=False,
                       help="Preview candidates derived by fingerprint; --commit --reason derives and stores them (implies --refresh)")

    def _sources_dismiss(p):
        _add_year(p)
        p.add_argument("--candidate", default=None)

    _leaf(sub, "add", format_parent, "tax.sources.add", "dual", "Add a tax source", _sources_add).set_defaults(
        func=tax_sources.handle_sources_add
    )
    _leaf(sub, "list", format_parent, "tax.sources.list", "read", "List tax sources", _add_year).set_defaults(
        func=tax_sources.handle_sources_list
    )
    _leaf(sub, "link", format_parent, "tax.sources.link", "dual", "Link a source account", _sources_link).set_defaults(
        func=tax_sources.handle_sources_link
    )
    _leaf(sub, "mark", format_parent, "tax.sources.mark", "mut", "Mark source state", _sources_mark).set_defaults(
        func=tax_sources.handle_sources_mark
    )
    _leaf(sub, "status", format_parent, "tax.sources.status", "read", "Source reconciliation status", _add_year).set_defaults(
        func=tax_sources.handle_sources_status
    )
    _leaf(
        sub, "candidates", format_parent, "tax.sources.candidates", "mut",
        "List candidates or preview/commit a discovery refresh", _sources_candidates,
    ).set_defaults(func=tax_sources.handle_sources_candidates)
    _leaf(
        sub, "dismiss", format_parent, "tax.sources.dismiss", "dual", "Dismiss a source candidate", _sources_dismiss
    ).set_defaults(func=tax_sources.handle_sources_dismiss)

    # 4. readiness (single read-only leaf)
    def _readiness(p):
        _add_year(p)
        p.add_argument("--explain", action="store_true", default=False)

    _leaf(tax_sub, "readiness", format_parent, "tax.readiness", "read", "Tax readiness", _readiness).set_defaults(
        func=tax_readiness.handle_readiness
    )

    # 5. tables
    _, sub = _group(tax_sub, "tables", format_parent, "tax_tables_command", "Tax tables")

    def _tables_verify(p):
        _add_tables_year(p)
        p.add_argument("--live-checklist", action="store_true", default=False)

    def _tables_diff(p):
        _add_tables_year(p)
        _add_from_to(p)
        p.add_argument(
            "--observed",
            default=None,
            help="JSON file path or inline JSON: {key: value} mapping or list of {key, value, source_url}",
        )

    _leaf(sub, "verify", format_parent, "tax.tables.verify", "read", "Verify tax tables", _tables_verify).set_defaults(
        func=handle_tables_verify
    )
    _leaf(sub, "diff", format_parent, "tax.tables.diff", "read", "Diff tax tables", _tables_diff).set_defaults(
        func=handle_tables_diff
    )

    # 6. payments
    _, sub = _group(tax_sub, "payments", format_parent, "tax_payments_command", "Tax payments")

    def _payments_add(p):
        _add_year(p)
        p.add_argument("--jurisdiction", default="US-FED")
        p.add_argument("--kind", default="estimated")
        p.add_argument("--period-label", dest="period_label", default=None)
        p.add_argument("--amount-cents", dest="amount_cents", type=int, default=None)
        p.add_argument("--paid-on", dest="paid_on", default=None)
        p.add_argument("--designated-year", dest="designated_year", type=int, default=None)
        p.add_argument("--method", default=None)
        p.add_argument("--txn-id", dest="txn_id", default=None)
        p.add_argument("--verification", default="none")
        p.add_argument("--origin", default="user")
        p.add_argument("--evidence-sha256", dest="evidence_sha256", default=None)
        p.add_argument("--evidence-relpath", dest="evidence_relpath", default=None)
        p.add_argument("--notes", default=None)

    def _payments_verify(p):
        _add_year(p)
        p.add_argument("--id", dest="payment_id", default=None)
        p.add_argument("--verification", default="agency_record")
        p.add_argument("--designated-year", dest="designated_year", type=int, default=None)
        p.add_argument("--evidence-sha256", dest="evidence_sha256", default=None)
        p.add_argument("--evidence-relpath", dest="evidence_relpath", default=None)
        p.add_argument("--confirm", action="store_true", default=False)

    def _payments_exclude(p):
        _add_year(p)
        p.add_argument("--id", dest="payment_id", default=None)

    _leaf(sub, "suggest", format_parent, "tax.payments.suggest", "mut", "Suggest tax payments", _add_year).set_defaults(
        func=tax_payments.handle_payments_suggest
    )
    _leaf(sub, "add", format_parent, "tax.payments.add", "mut", "Add a tax payment", _payments_add).set_defaults(
        func=tax_payments.handle_payments_add
    )
    _leaf(sub, "verify", format_parent, "tax.payments.verify", "mut", "Verify a tax payment", _payments_verify).set_defaults(
        func=tax_payments.handle_payments_verify
    )
    _leaf(sub, "exclude", format_parent, "tax.payments.exclude", "mut", "Exclude a tax payment", _payments_exclude).set_defaults(
        func=tax_payments.handle_payments_exclude
    )
    _leaf(sub, "list", format_parent, "tax.payments.list", "read", "List tax payments", _add_year).set_defaults(
        func=tax_payments.handle_payments_list
    )

    # 7. prior-year
    _, sub = _group(tax_sub, "prior-year", format_parent, "tax_prior_year_command", "Prior-year return")

    def _prior_import(p):
        _add_year(p)
        p.add_argument("--from-json", dest="from_json", default=None,
                       help="Agent-extracted strict JSON, not a PDF. AGI and carryover lines require page cites; see finance_cli.tax_prior_year.")

    def _prior_show(p):
        _add_year(p)
        p.add_argument("--reveal", action="store_true", default=False)

    _leaf(sub, "import", format_parent, "tax.prior-year.import", "mut", "Import prior-year return", _prior_import).set_defaults(
        func=tax_prior_year.handle_prior_year_import
    )
    _leaf(sub, "show", format_parent, "tax.prior-year.show", "read", "Show prior-year return", _prior_show).set_defaults(
        func=tax_prior_year.handle_prior_year_show
    )

    # 8. carryforwards
    _, sub = _group(tax_sub, "carryforwards", format_parent, "tax_carryforwards_command", "Carryforwards")
    def _carry_set(p):
        _add_year(p)
        p.add_argument("--from-year", dest="from_year", type=int, default=None)
        p.add_argument("--item", choices=tax_prior_year.ITEMS, default=None)
        p.add_argument("--jurisdiction", default="US-FED")
        p.add_argument("--amount-cents", dest="amount_cents", type=int, default=None)
        p.add_argument("--evidence-class", dest="evidence_class", choices=tax_prior_year.EVIDENCE_CLASSES, default="SRC")
        p.add_argument("--source-pdf-sha256", dest="source_pdf_sha256", default=None)
        p.add_argument("--page-cite", dest="page_cite", default=None)
        p.add_argument("--derivation-json", dest="derivation_json", default=None)
        p.add_argument("--notes", default=None)

    def _carry_confirm(p):
        _add_year(p)
        p.add_argument("--id", dest="carryforward_id", default=None)

    _leaf(sub, "list", format_parent, "tax.carryforwards.list", "read", "List carryforwards", _add_year).set_defaults(
        func=tax_prior_year.handle_carryforwards_list
    )
    _leaf(sub, "set", format_parent, "tax.carryforwards.set", "mut", "Set a carryforward", _carry_set).set_defaults(
        func=tax_prior_year.handle_carryforwards_set
    )
    _leaf(sub, "confirm", format_parent, "tax.carryforwards.confirm", "mut", "Confirm a carryforward", _carry_confirm).set_defaults(
        func=tax_prior_year.handle_carryforwards_confirm
    )

    # 9. adjustments
    _, sub = _group(tax_sub, "adjustments", format_parent, "tax_adjustments_command", "Filing adjustments")
    def _adjustments_propose(p):
        _add_year(p)
        p.add_argument("--form", default=None)
        p.add_argument("--line", default=None)
        p.add_argument("--amount-cents", dest="amount_cents", type=int, default=None)
        p.add_argument("--kind", choices=tax_adjustments.VALID_KINDS, default="manual")
        p.add_argument("--fact-key", dest="fact_key", default=None)
        p.add_argument("--evidence-json", dest="evidence_json", default=None)
        p.add_argument("--supersedes", default=None, help="Replace a live adjustment, keeping its history")
        p.add_argument("--actor", choices=("user", "agent", "system"), default="agent")

    def _adjustments_status(p):
        _add_year(p)
        p.add_argument("--id", dest="adjustment_id", default=None)
        p.add_argument("--actor", choices=("user", "agent", "system"), default="user")

    _leaf(sub, "propose", format_parent, "tax.adjustments.propose", "mut", "Propose an adjustment", _adjustments_propose).set_defaults(
        func=tax_adjustments.handle_adjustments_propose
    )
    _leaf(sub, "approve", format_parent, "tax.adjustments.approve", "mut", "Approve one adjustment or all proposals for the year", _adjustments_status).set_defaults(
        func=tax_adjustments.handle_adjustments_approve
    )
    _leaf(sub, "reject", format_parent, "tax.adjustments.reject", "mut", "Reject an adjustment", _adjustments_status).set_defaults(
        func=tax_adjustments.handle_adjustments_reject
    )
    _leaf(sub, "list", format_parent, "tax.adjustments.list", "read", "List adjustments", _add_year).set_defaults(
        func=tax_adjustments.handle_adjustments_list
    )

    # 10. filing-export (single leaf)
    def _filing_export(p):
        _add_year(p)
        action = p.add_mutually_exclusive_group()
        action.add_argument("--freeze", action="store_true", default=False, help="Append a frozen snapshot")
        action.add_argument("--verify", metavar="SNAPSHOT_ID", default=None)
        p.add_argument("--allow-blockers", action="store_true", default=False)
        p.add_argument("--reason", default=None, help="Required to override blockers when freezing")
        p.add_argument("--note", default=None)
        p.add_argument("--output-format", choices=("json", "md", "both"), default="json")
        p.add_argument("--output-dir", default=None)

    _leaf(tax_sub, "filing-export", format_parent, "tax.filing-export", "read", "Export filing payload", _filing_export).set_defaults(
        func=handle_filing_export
    )

    # 11. closeout
    _, sub = _group(tax_sub, "closeout", format_parent, "tax_closeout_command", "Tax closeout")

    def _manifest(p):
        _add_year(p)
        p.add_argument("--dir", dest="dir", default=None, help="Archive directory to hash and classify (never modified)")
        p.add_argument(
            "--require-indexed",
            dest="require_indexed",
            action="store_true",
            default=False,
            help="Fail (even on preview) when a manifest sha256 is not in agent_artifacts",
        )

    def _record_filing(p):
        _add_year(p)
        p.add_argument("--jurisdiction", default=None, help="US-FED, US-NY, ...")
        p.add_argument("--status", choices=("submitted", "accepted", "rejected", "unknown"), default=None)
        p.add_argument("--submitted-at", dest="submitted_at", default=None, help="ISO-8601 with UTC offset")
        p.add_argument("--submitted-local", dest="submitted_local", default=None, help="Local submission time as shown")
        p.add_argument("--accepted-at", dest="accepted_at", default=None, help="ISO-8601 with UTC offset")
        p.add_argument("--evidence-sha256", dest="evidence_sha256", default=None, help="Acknowledgement artifact sha256")
        p.add_argument(
            "--balance-or-refund-cents",
            dest="balance_or_refund_cents",
            type=int,
            default=None,
            help="Integer cents (balance due positive, refund negative)",
        )
        p.add_argument("--debit-or-refund-date", dest="debit_or_refund_date", default=None, help="YYYY-MM-DD")

    def _finalize(p):
        _add_year(p)
        p.add_argument(
            "--attach",
            action="append",
            default=None,
            metavar="NAME=PATH_OR_SHA256",
            help="Attach an indexed artifact, e.g. review=<path or sha256> (repeatable)",
        )

    from .. import tax_closeout

    _leaf(sub, "manifest", format_parent, "tax.closeout.manifest", "mut", "Build closeout manifest", _manifest).set_defaults(
        func=prep_gated(tax_closeout.handle_closeout_manifest)
    )
    _leaf(sub, "record-filing", format_parent, "tax.closeout.record-filing", "mut", "Record a filing", _record_filing).set_defaults(
        func=prep_gated(tax_closeout.handle_closeout_record_filing)
    )
    _leaf(sub, "checklist", format_parent, "tax.closeout.checklist", "read", "Closeout checklist", _add_year).set_defaults(
        func=tax_closeout.handle_closeout_checklist
    )
    _leaf(sub, "finalize", format_parent, "tax.closeout.finalize", "mut", "Finalize closeout", _finalize).set_defaults(
        func=prep_gated(tax_closeout.handle_closeout_finalize)
    )

    # 12. map
    _, sub = _group(tax_sub, "map", format_parent, "tax_map_command", "Schedule C map")
    _leaf(sub, "rollover", format_parent, "tax.map.rollover", "mut", "Roll map forward", _add_from_to).set_defaults(
        func=handle_map_rollover
    )

    # 13. home-office
    _, sub = _group(tax_sub, "home-office", format_parent, "tax_home_office_command", "Home office")
    from ..home_office_tracking import handle_compare

    _leaf(sub, "compare", format_parent, "tax.home-office.compare", "read", "Compare home-office methods", _add_year).set_defaults(
        func=handle_compare
    )

    # 14. prep
    _, sub = _group(tax_sub, "prep", format_parent, "tax_prep_command", "Tax prep mode")

    def _prep_enable(p):
        _add_year(p)
        p.add_argument("--ack-version", dest="ack_version", default=None)

    _leaf(sub, "enable", format_parent, "tax.prep.enable", "mut", "Enable prep mode", _prep_enable).set_defaults(
        func=handle_prep_enable
    )
    _leaf(sub, "status", format_parent, "tax.prep.status", "read", "Prep mode status", _add_year).set_defaults(
        func=handle_prep_status
    )


# ---------------------------------------------------------------------------
# Hook point 1: 04 review/gate leaves (Phase 7 provider: tax_review_cmd)
# ---------------------------------------------------------------------------

def _register_review_hooks(tax_sub, format_parent) -> None:
    try:
        from . import tax_review_cmd

        tax_review_cmd.register(tax_sub, format_parent)
        return
    except ImportError:
        pass

    # Skeleton fallback until 04 lands.
    _, sub = _group(tax_sub, "review", format_parent, "tax_review_command", "Return review gate")

    def _review_plan(p):
        _add_year(p)
        p.add_argument("--snapshot", default=None)

    def _review_submit(p):
        _add_year(p)
        p.add_argument("--file", default=None)

    def _review_item(p):
        _add_year(p)
        p.add_argument("--source", default=None)
        p.add_argument("--kind", default=None)
        p.add_argument("--severity", default=None)
        p.add_argument("--summary", default=None)
        p.add_argument("--evidence", default=None)

    def _review_disposition(p):
        p.add_argument("--item", dest="item_id", default=None)
        p.add_argument("--action", default=None)
        p.add_argument("--rationale", default=None)

    _leaf(sub, "plan", format_parent, "tax.review.plan", "mut", "Plan a return review", _review_plan)
    _leaf(sub, "submit", format_parent, "tax.review.submit", "mut", "Submit a review verdict", _review_submit)
    _leaf(sub, "item", format_parent, "tax.review.item", "mut", "Add a review item", _review_item)
    _leaf(sub, "item-add", format_parent, "tax.review.item-add", "mut", "Add a review item", _review_item)
    _leaf(sub, "disposition", format_parent, "tax.review.disposition", "mut", "Disposition a review item", _review_disposition)

    def _handoff(p):
        _add_year(p)
        p.add_argument("--gate", default=None)
        p.add_argument("--ack-deadline", dest="ack_deadline", default=None)

    _leaf(tax_sub, "handoff", format_parent, "tax.handoff", "mut", "Issue handoff token", _handoff)

    def _deadline(p):
        _add_year(p)
        p.add_argument("--jurisdiction", default=None)

    _leaf(tax_sub, "deadline", format_parent, "tax.deadline", "read", "Filing deadline", _deadline)

    _, gates_sub = _group(tax_sub, "gates", format_parent, "tax_gates_command", "Review gates")

    def _gates_show(p):
        p.add_argument("--phase", default=None)

    _leaf(gates_sub, "show", format_parent, "tax.gates.show", "read", "Show gate state", _gates_show)
    _leaf(gates_sub, "set", format_parent, "tax.gates.set", "mut", "Set gate state")

    _leaf(tax_sub, "gate", format_parent, "tax.gate", "read", "Evaluate the review gate", _add_year)

    _, gate_event_sub = _group(tax_sub, "gate-event", format_parent, "tax_gate_event_command", "Gate events")

    def _gate_event_record(p):
        p.add_argument("--type", dest="event_type", default=None)
        p.add_argument("--jurisdiction", default=None)
        p.add_argument("--at", default=None)
        p.add_argument("--tz", default=None)
        p.add_argument("--evidence", default=None)

    _leaf(gate_event_sub, "record", format_parent, "tax.gate-event.record", "mut", "Record a gate event", _gate_event_record)

    _, hostility_sub = _group(tax_sub, "hostility", format_parent, "tax_hostility_command", "Hostility checks")
    _leaf(hostility_sub, "list", format_parent, "tax.hostility.list", "read", "List hostility checks")
    _leaf(hostility_sub, "show", format_parent, "tax.hostility.show", "read", "Show a hostility check")
    _leaf(hostility_sub, "set", format_parent, "tax.hostility.set", "mut", "Set a hostility check")

    def _driver_brief(p):
        p.add_argument("--source", default=None)
        p.add_argument("--tab", default=None)

    _leaf(tax_sub, "driver-brief", format_parent, "tax.driver-brief", "read", "Driver brief", _driver_brief)

    _, entry_sub = _group(tax_sub, "entry", format_parent, "tax_entry_command", "Return entry")

    def _entry_verify(p):
        _add_year(p)
        p.add_argument("--readback", default=None)

    _leaf(entry_sub, "verify", format_parent, "tax.entry.verify", "mut", "Verify entered return", _entry_verify)

    _leaf(tax_sub, "presend-packet", format_parent, "tax.presend-packet", "mut", "Build presend packet", _add_year)


# ---------------------------------------------------------------------------
# Hook point 2: 02 tax-doc leaves (Phase 5 provider: tax_doc_cmd)
# ---------------------------------------------------------------------------

def _register_doc_hooks(tax_sub, format_parent) -> None:
    try:
        from . import tax_doc_cmd

        tax_doc_cmd.register(tax_sub, format_parent)
        return
    except ImportError:
        pass

    # Skeleton fallback until 02 I20/I21 lands.
    _, sub = _group(tax_sub, "doc", format_parent, "tax_doc_command", "Tax documents")

    def _doc_import(p):
        p.add_argument("--file", default=None)
        _add_year(p)
        p.add_argument("--issuer-key", dest="issuer_key", default=None)
        p.add_argument("--type", dest="doc_type", default=None)
        p.add_argument("--account-id", dest="account_id", default=None)
        p.add_argument("--payload", default=None)

    def _doc_show(p):
        p.add_argument("--id", dest="doc_id", default=None)

    def _doc_verify(p):
        p.add_argument("--id", dest="doc_id", default=None)
        p.add_argument("--visual-ok-hash", dest="visual_ok_hash", default=None)

    def _doc_reconcile(p):
        _add_year(p)
        p.add_argument("--doc", dest="doc_id", default=None)
        p.add_argument("--explain", default=None)

    def _doc_expectations(p):
        p.add_argument("--issuer-key", dest="issuer_key", default=None)
        p.add_argument("--type", dest="doc_type", default=None)

    def _doc_attest_none(p):
        _add_year(p)
        p.add_argument("--issuer-key", dest="issuer_key", default=None)
        p.add_argument("--type", dest="doc_type", default=None)

    _leaf(sub, "import", format_parent, "tax.doc.import", "mut", "Import a tax document", _doc_import)
    _leaf(sub, "list", format_parent, "tax.doc.list", "read", "List tax documents", _add_year)
    _leaf(sub, "show", format_parent, "tax.doc.show", "read", "Show a tax document", _doc_show)
    _leaf(sub, "verify", format_parent, "tax.doc.verify", "mut", "Verify a tax document", _doc_verify)
    _leaf(sub, "reconcile", format_parent, "tax.doc.reconcile", "mut", "Reconcile a tax document", _doc_reconcile)
    _leaf(sub, "expected", format_parent, "tax.doc.expected", "read", "Expected tax documents", _add_year)
    _leaf(sub, "expectations", format_parent, "tax.doc.expectations", "mut", "Add a document expectation", _doc_expectations)
    _leaf(sub, "expectations-add", format_parent, "tax.doc.expectations-add", "mut", "Add a document expectation", _doc_expectations)
    _leaf(sub, "recheck-corrected", format_parent, "tax.doc.recheck-corrected", "mut", "Recheck corrected documents", _add_year)
    _leaf(sub, "attest-none", format_parent, "tax.doc.attest-none", "mut", "Attest no document expected", _doc_attest_none)


# ---------------------------------------------------------------------------
# Registration
# ---------------------------------------------------------------------------

def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser(
        "tax",
        parents=[format_parent],
        help=_TAX_DESCRIPTION,
        description=_TAX_DESCRIPTION,
        epilog=_TAX_EPILOG,
    )
    tax_sub = parser.add_subparsers(dest="tax_command", required=True)
    _register_core(tax_sub, format_parent)
    _register_review_hooks(tax_sub, format_parent)
    _register_doc_hooks(tax_sub, format_parent)
    _apply_prep_gate(parser)
