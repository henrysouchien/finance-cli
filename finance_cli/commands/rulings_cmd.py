"""Rulings CLI group: deterministic classification rulings (D2/D7)."""

from __future__ import annotations

import json
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from .. import approval_context, rulings as rulings_engine
from ..exceptions import ValidationError
from ..ledger_guard import count_key, require_reason


def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser("rulings", parents=[format_parent], help="Classification rulings")
    sub = parser.add_subparsers(dest="rulings_command", required=True)

    p_add = sub.add_parser("add", parents=[format_parent], help="Add a ruling")
    p_add.add_argument("--label", required=True)
    p_add.add_argument("--description-contains", dest="description_contains", action="append")
    p_add.add_argument("--description-regex", dest="description_regex")
    p_add.add_argument("--match-scope", dest="match_scope", choices=["vendor", "account", "category", "txn_ids"])
    p_add.add_argument("--match-spec", dest="match_spec")
    p_add.add_argument("--txn-ids", dest="txn_ids", action="append")
    p_add.add_argument("--account-ids", dest="account_ids", action="append")
    p_add.add_argument("--account-id", dest="account_id_single", action="append")
    p_add.add_argument("--category", dest="category")
    p_add.add_argument("--category-id", dest="category_id")
    p_add.add_argument("--business-category", dest="business_category")
    p_add.add_argument("--personal-category", dest="personal_category")
    p_add.add_argument("--personal-category-id", dest="personal_category_id")
    p_add.add_argument("--business-pct", dest="business_pct")
    p_add.add_argument("--business-pct-bp", dest="business_pct_bp", type=int)
    p_add.add_argument("--business-amount-cents", dest="business_cents", type=int,
                       help="exact business share in cents of the one transaction the ruling names "
                            "(--match-scope txn_ids --txn-ids <id>); the rest is personal; not with --business-pct")
    p_add.add_argument("--use-type", dest="use_type", choices=["Business", "Personal"])
    p_add.add_argument("--treatment", choices=["ledger", "filing_adjustment"])
    p_add.add_argument("--schedule-c-line", dest="schedule_c_line")
    p_add.add_argument("--effective-from", dest="effective_from")
    p_add.add_argument("--effective-to", dest="effective_to")
    p_add.add_argument("--source", choices=["user", "agent", "migrated_yaml"], default="agent")
    p_add.add_argument("--evidence")
    p_add.add_argument("--intake-fact-key", dest="intake_fact_key")
    p_add.add_argument("--priority", type=int, default=0)
    p_add.add_argument("--ack-vendors", dest="ack_vendors")
    p_add.add_argument("--status", choices=["proposed", "active", "retired"])
    p_add.add_argument("--year", type=int)
    _commit_args(p_add)
    p_add.set_defaults(func=handle_add, command_name="rulings.add")

    p_list = sub.add_parser("list", parents=[format_parent], help="List rulings")
    p_list.add_argument("--status", choices=["proposed", "active", "retired"])
    p_list.add_argument("--year", type=int)
    p_list.add_argument("--stale-vs-intake", dest="stale_vs_intake", action="store_true", default=False)
    p_list.set_defaults(func=handle_list, command_name="rulings.list")

    p_show = sub.add_parser("show", parents=[format_parent], help="Show a ruling")
    p_show.add_argument("ruling_id", nargs="?")
    p_show.add_argument("--id", dest="id_opt")
    p_show.set_defaults(func=handle_show, command_name="rulings.show")

    p_propose = sub.add_parser(
        "propose", parents=[format_parent],
        help="Propose rulings: --from-uncategorized (vendor groups to rule on) or --from-intake --year Y",
    )
    p_propose.add_argument("--from-intake", dest="from_intake", action="store_true", default=False,
                           help="Propose rulings from the tax intake answers for --year (preview; --commit saves)")
    p_propose.add_argument("--from-uncategorized", dest="from_uncategorized", action="store_true", default=False,
                           help="List uncategorized transactions grouped by vendor (read-only)")
    p_propose.add_argument("--year", type=int)
    p_propose.add_argument("--limit", type=int, default=25)
    _commit_args(p_propose)
    p_propose.set_defaults(func=handle_propose, command_name="rulings.propose")

    p_preview = sub.add_parser("preview", parents=[format_parent], help="Preview ruling impact")
    p_preview.add_argument("--year", type=int, required=True)
    p_preview.set_defaults(func=handle_preview, command_name="rulings.preview")

    p_apply = sub.add_parser("apply", parents=[format_parent], help="Apply active rulings")
    p_apply.add_argument("--year", type=int, required=True)
    _commit_args(p_apply)
    p_apply.set_defaults(func=handle_apply, command_name="rulings.apply")

    p_confirm = sub.add_parser("confirm", parents=[format_parent], help="Confirm proposed ruling(s)")
    p_confirm.add_argument("ruling_id", nargs="?")
    p_confirm.add_argument("--id", dest="id_opt")
    p_confirm.add_argument("--all-proposed", dest="all_proposed", action="store_true", default=False)
    _commit_args(p_confirm)
    p_confirm.set_defaults(func=handle_confirm, command_name="rulings.confirm")

    p_retire = sub.add_parser("retire", parents=[format_parent], help="Retire a ruling")
    p_retire.add_argument("ruling_id", nargs="?")
    p_retire.add_argument("--id", dest="id_opt")
    _commit_args(p_retire)
    p_retire.set_defaults(func=handle_retire, command_name="rulings.retire")

    p_import = sub.add_parser("import", parents=[format_parent], help="Import rulings")
    p_import.add_argument("--from-file", dest="from_file")
    p_import.add_argument("--file", dest="file_opt")
    p_import.add_argument("--payload")
    _commit_args(p_import)
    p_import.set_defaults(func=handle_import, command_name="rulings.import")

    p_export = sub.add_parser("export", parents=[format_parent], help="Export rulings")
    p_export.add_argument("--year", type=int)
    p_export.add_argument("--output", dest="output")
    p_export.set_defaults(func=handle_export, command_name="rulings.export")

    p_explain = sub.add_parser("explain", parents=[format_parent], help="Explain ruling for a transaction")
    p_explain.add_argument("txn_id", nargs="?")
    p_explain.add_argument("--txn", dest="txn_opt")
    p_explain.add_argument("--txn-id", dest="txn_id_opt")
    p_explain.set_defaults(func=handle_explain, command_name="rulings.explain")


def _commit_args(p) -> None:
    p.add_argument("--commit", action="store_true", default=False)
    p.add_argument("--reason")
    p.add_argument("--expect-plan", dest="expect_plan")


def _g(args, name, default=None):
    if isinstance(args, dict):
        return args.get(name, default)
    return getattr(args, name, default)


def _commit_reason(args) -> str | None:
    commit = bool(_g(args, "commit", False))
    reason = _g(args, "reason")
    if commit:
        return require_reason(reason, message="reason is required when commit=True (--reason)")
    return reason


def _surface(args) -> str:
    return str(_g(args, "surface", "cli") or "cli")


def _actor(args, default="user") -> str:
    return str(_g(args, "actor", default) or default)


def _wrap(command: str, data: dict[str, Any], summary: dict[str, Any] | None = None) -> dict[str, Any]:
    return {"data": data, "summary": summary or {}, "cli_report": None}


def _resolve_category(conn, value):
    if value is None:
        return None
    return rulings_engine._resolve_category_id(conn, value)


def _parse_json_arg(value, *, field: str):
    if value is None or isinstance(value, (dict, list)):
        return value
    try:
        return json.loads(str(value))
    except Exception as exc:
        raise ValidationError(f"{field} must be valid JSON: {exc}") from exc


def _build_ruling_from_args(args, conn) -> dict[str, Any]:
    spec: dict[str, Any] = {}
    raw_spec = _parse_json_arg(_g(args, "match_spec"), field="--match-spec")
    if isinstance(raw_spec, dict):
        spec.update(raw_spec)
    contains = _g(args, "description_contains")
    if contains:
        items = [contains] if isinstance(contains, str) else list(contains)
        # CLI repeat flag may contain comma-separated values.
        expanded: list[str] = []
        for item in items:
            expanded.extend([p.strip() for p in str(item).split(",") if p.strip()])
        spec["description_contains"] = expanded
    if _g(args, "description_regex"):
        spec["description_regex"] = str(_g(args, "description_regex"))
    txn_ids = _g(args, "txn_ids")
    if txn_ids:
        ids = [txn_ids] if isinstance(txn_ids, str) else list(txn_ids)
        expanded_ids: list[str] = []
        for item in ids:
            expanded_ids.extend([p.strip() for p in str(item).split(",") if p.strip()])
        spec["txn_ids"] = expanded_ids
    account_ids = list(_g(args, "account_ids") or []) + list(_g(args, "account_id_single") or [])
    if account_ids:
        expanded_accts: list[str] = []
        for item in account_ids:
            expanded_accts.extend([p.strip() for p in str(item).split(",") if p.strip()])
        spec["account_ids"] = expanded_accts

    scope = _g(args, "match_scope")
    if not scope:
        if spec.get("txn_ids"):
            scope = "txn_ids"
        elif spec.get("account_ids") and not (spec.get("description_contains") or spec.get("description_regex")):
            scope = "account"
        elif _g(args, "category") and not (spec.get("description_contains") or spec.get("description_regex")):
            scope = "category"
            spec.setdefault("category", str(_g(args, "category")))
        else:
            scope = "vendor"

    bp = _g(args, "business_pct_bp")
    if bp is None and _g(args, "business_pct") is not None:
        try:
            scaled = Decimal(str(_g(args, "business_pct"))) * 100
            if not scaled.is_finite() or scaled != scaled.to_integral_value():
                raise InvalidOperation
            bp = int(scaled)
        except (InvalidOperation, ValueError):
            raise ValidationError("--business-pct must have at most two decimal places")
    if scope == "category" and _g(args, "category"):
        spec.setdefault("category", str(_g(args, "category")))

    business_cat = _g(args, "business_category") or _g(args, "category_id") or (
        _g(args, "category") if scope != "category" else None
    )
    # When scope is category and a separate business category wasn't given,
    # the matched category itself is the target category.
    if scope == "category" and business_cat is None and _g(args, "category"):
        business_cat = _g(args, "category")

    evidence = _parse_json_arg(_g(args, "evidence"), field="--evidence")

    ruling: dict[str, Any] = {
        "label": _g(args, "label"),
        "match_scope": scope,
        "match_spec": spec,
        "category_id": _resolve_category(conn, business_cat),
        "personal_category_id": _resolve_category(
            conn, _g(args, "personal_category") or _g(args, "personal_category_id")
        ),
        "use_type": _g(args, "use_type"),
        "business_pct_bp": bp,
        "business_cents": _g(args, "business_cents"),
        "treatment": _g(args, "treatment") or "ledger",
        "schedule_c_line": _g(args, "schedule_c_line"),
        "effective_from": _g(args, "effective_from"),
        "effective_to": _g(args, "effective_to"),
        "source": _g(args, "source") or "agent",
        "evidence": evidence,
        "intake_fact_key": _g(args, "intake_fact_key"),
        "priority": int(_g(args, "priority", 0) or 0),
    }
    if _g(args, "status"):
        ruling["status"] = _g(args, "status")
    return ruling


def handle_add(args, conn) -> dict[str, Any]:
    reason = _commit_reason(args)
    ruling = _build_ruling_from_args(args, conn)
    result = rulings_engine.create_ruling(
        conn, ruling, commit=bool(_g(args, "commit", False)), reason=reason,
        expect_plan=_g(args, "expect_plan"), actor=_actor(args, "agent"), surface=_surface(args),
        year=_g(args, "year"), ack_vendors=_g(args, "ack_vendors"),
    )
    out = _wrap("rulings.add", result, {"ruling_id": result.get("ruling_id"), "status": result.get("status")})
    out["cli_report"] = _add_report(result, year=_g(args, "year"))
    return out


def _add_report(result: dict[str, Any], *, year: Any) -> str:
    """What an add did or would do, and the step that follows: a user's ruling is active once saved and goes
    straight to preview/apply; an agent's ruling is saved as a proposal the user must confirm first."""
    ruling = result["ruling"]
    rid, status = result["ruling_id"], result["status"]
    year = year or (str(ruling["effective_from"])[:4] if ruling.get("effective_from") else "<year>")
    words = f"  {ruling.get('label')}: {rulings_engine.ruling_in_words(ruling)} (source {ruling.get('source')})"
    after = (f"Then: finance_cli rulings confirm {rid}" if status == "proposed"
             else f"Then: finance_cli rulings preview --year {year}")
    if result["dry_run"]:
        if not result["would_change"]:
            return "\n".join([f"Ruling {rid} is already stored as {status}; nothing to save.", words,
                              after.replace("Then", "Next")])
        return "\n".join([
            f"[PREVIEW] Would add ruling {rid} as {status}. Nothing saved.",
            words,
            f"Save: {result['next']}",
            after + (" (the user confirms it; an agent's ruling does nothing until then)" if status == "proposed"
                     else " (a user's ruling is active once saved; no confirm step)"),
        ])
    lines = [f"Saved ruling {rid} as {status}" + (f" ({result['batch_id']})." if result.get("batch_id") else "; it was already stored."), words]
    if status == "proposed":
        lines.append(f"Next: the user confirms it: finance_cli rulings confirm {rid}")
    else:
        lines.append(f"Next: finance_cli rulings preview --year {year}, then finance_cli rulings apply --year {year}")
    if result.get("batch_id"):
        lines.append(f"Undo: finance_cli ledger undo {result['batch_id']} --commit")
    return "\n".join(lines)


def handle_adopt(args, conn) -> dict[str, Any]:
    """`rulings_add` over MCP: adds the ruling, and confirms and applies it when a person approved the call."""
    ruling = _build_ruling_from_args(args, conn)
    commit = bool(_g(args, "commit", False))
    result = rulings_engine.adopt_ruling(
        conn, ruling, approval=approval_context.current_approval(), commit=commit,
        reason=_g(args, "reason"), expect_plan=_g(args, "expect_plan"), actor=_actor(args, "agent"),
        surface=_surface(args), year=_g(args, "year"), ack_vendors=_g(args, "ack_vendors"),
    )
    changed = count_key("transactions_changed", saved=commit)
    return _wrap("rulings.add", result, {
        "rule": result["rule"],
        "took_effect": result["took_effect"],
        changed: result.get(changed, 0),
        "matching_transactions": result["matching_transactions"],
        "effect": result["effect"],
    })


def handle_list(args, conn) -> dict[str, Any]:
    stale = bool(_g(args, "stale_vs_intake", False))
    rulings = rulings_engine.list_rulings(
        conn, status=_g(args, "status"), year=_g(args, "year"), stale_vs_intake=stale
    )
    data = {"rulings": rulings, "count": len(rulings), "stale_vs_intake": stale}
    out = _wrap("rulings.list", data, {"count": len(rulings)})
    out["cli_report"] = _list_report(rulings, stale=stale)
    return out


def _list_report(rulings: list[dict[str, Any]], *, stale: bool) -> str:
    if not rulings:
        return "No stale intake rulings." if stale else "No rulings."
    lines = [f"{len(rulings)} {'stale intake ' if stale else ''}ruling(s):"]
    for ruling in rulings:
        start, end = ruling.get("effective_from"), ruling.get("effective_to")
        span = f"; effective {start or 'any date'} to {end or 'open-ended'}" if start or end else ""
        lines.append(f"  {ruling['id']}  [{ruling.get('status')}, {ruling.get('provenance') or ruling.get('source')}]  {ruling.get('label')}: "
                     f"{rulings_engine.ruling_in_words(ruling)}{span}"
                     + (f"; stale: {ruling['stale_reason']}" if ruling.get("stale_reason") else ""))
        lines.extend(_override_lines(ruling.get("user_overrides") or []))
    proposed = [r for r in rulings if r.get("status") == "proposed"]
    if proposed:
        lines.append(f"{len(proposed)} proposed ruling(s) change nothing until the user confirms them: "
                     "finance_cli rulings confirm --all-proposed")
    return "\n".join(lines)


def _override_lines(overrides: list[dict[str, Any]]) -> list[str]:
    """A ruling's rows the user recategorized since: the user's category stands; the rule's no longer applies there."""
    return [f"    recategorized by the user: {item['txn_id']} is {item['row_category'] or 'uncategorized'}, not the rule's "
            f"{item['rule_category']}; the user's category stands and the rules do not change it back"
            for item in overrides]


def handle_show(args, conn) -> dict[str, Any]:
    rid = _g(args, "ruling_id") or _g(args, "id_opt") or _g(args, "id")
    if not rid:
        raise ValidationError("ruling id is required")
    ruling = rulings_engine.get_ruling(conn, str(rid))
    return _wrap("rulings.show", {"ruling": ruling, "ruling_id": str(rid)}, {"ruling_id": str(rid)})


def handle_propose(args, conn) -> dict[str, Any]:
    from_intake = bool(_g(args, "from_intake", False))
    from_uncat = bool(_g(args, "from_uncategorized", False))
    if from_uncat:
        year = _g(args, "year")
        result = rulings_engine.propose_rulings_from_uncategorized(
            conn, int(year) if year is not None else None, limit=int(_g(args, "limit", 25) or 25)
        )
        out = _wrap("rulings.propose", result, {"count": result.get("count", 0)})
        out["cli_report"] = _uncategorized_report(result)
        return out
    if not from_intake:
        raise ValidationError(
            "rulings propose needs a source: --from-uncategorized [--year YYYY] lists uncategorized transactions "
            "grouped by vendor, or --from-intake --year YYYY proposes rulings from that year's tax intake answers"
        )
    year = _g(args, "year")
    if year is None:
        raise ValidationError("--year is required for propose --from-intake")
    reason = _commit_reason(args)
    result = rulings_engine.propose_rulings_from_intake(
        conn, int(year), commit=bool(_g(args, "commit", False)), reason=reason,
        expect_plan=_g(args, "expect_plan"), actor=_actor(args, "agent"), surface=_surface(args),
    )
    out = _wrap("rulings.propose", result, {"count": result.get("count", 0)})
    out["cli_report"] = _intake_proposal_report(result)
    return out


def _uncategorized_report(result: dict[str, Any]) -> str:
    clusters = result.get("clusters") or []
    where = f" in {result['year']}" if result.get("year") is not None else ""
    if not clusters:
        return f"No uncategorized or unclassified transactions{where}."
    lines = [f"{len(clusters)} vendor group(s) with uncategorized or unclassified transactions{where}:"]
    for cluster in clusters:
        lines.append(
            f"  {cluster['count']:>4} txn  ${cluster['sum_cents'] / 100:>12,.2f}  {cluster['vendor_family']}"
            f"  ids: {', '.join(cluster['sample_ids'])}"
            + (f" (+{cluster['count'] - len(cluster['sample_ids'])} more)" if cluster["count"] > len(cluster["sample_ids"]) else "")
        )
    lines.append("Categories: finance_cli cat list")
    lines.append(
        "Categorize one (category, use type and reason are your decision): finance_cli txn categorize <id> "
        "--category '<category>' --use-type Business --reason '<why>'"
    )
    return "\n".join(lines)


def _intake_proposal_report(result: dict[str, Any]) -> str:
    labels = [str(r.get("label")) for r in result.get("rulings") or []]
    year = result.get("year")
    if result["dry_run"]:
        if not labels:
            return f"[PREVIEW] No new rulings to propose from the {year} intake answers. Nothing saved."
        lines = [f"[PREVIEW] Would propose {len(labels)} ruling(s) from the {year} intake answers. Nothing saved."]
        lines += [f"  {label}" for label in labels]
        lines.append(
            f"Save as proposals: finance_cli rulings propose --from-intake --year {year} --commit "
            f"--reason 'rulings from the {year} intake answers' --expect-plan {result['plan_hash']}"
        )
        return "\n".join(lines)
    if not result.get("batch_id"):
        return f"No new rulings to propose from the {year} intake answers."
    lines = [f"Proposed {len(labels)} ruling(s) from the {year} intake answers (batch {result['batch_id']}):"]
    lines += [f"  {label}" for label in labels]
    lines.append("Review and confirm them: finance_cli rulings confirm --all-proposed")
    return "\n".join(lines)


def handle_preview(args, conn) -> dict[str, Any]:
    result = rulings_engine.preview_rulings(conn, int(_g(args, "year")))
    out = _wrap("rulings.preview", result, {"year": int(_g(args, "year"))})
    overridden = [{**ruling, "user_overrides": overrides}
                  for ruling in rulings_engine.list_rulings(conn, status="active", year=int(_g(args, "year")))
                  if (overrides := ruling["user_overrides"])]
    result["user_overrides"] = [{"ruling_id": ruling["id"], "label": ruling.get("label"), "rows": ruling["user_overrides"]}
                                for ruling in overridden]
    lines = [_apply_report(result, commit=False, conn=conn)]
    for ruling in overridden:
        lines.append(f"Rule {ruling.get('label')} ({ruling['id']}) no longer sets these rows' category:")
        lines.extend(_override_lines(ruling["user_overrides"]))
    out["cli_report"] = "\n".join(lines)
    return out


def handle_apply(args, conn) -> dict[str, Any]:
    reason = _commit_reason(args)
    commit = bool(_g(args, "commit", False))
    result = rulings_engine.apply_rulings(
        conn, int(_g(args, "year")), commit=commit, reason=reason,
        expect_plan=_g(args, "expect_plan"), actor=_actor(args, "agent"), surface=_surface(args),
    )
    out = _wrap("rulings.apply", result, {"year": int(_g(args, "year"))})
    out["cli_report"] = _apply_report(result, commit=commit, conn=conn)
    return out


def _apply_report(result: dict[str, Any], *, commit: bool, conn) -> str:
    year = result["year"]
    applied = result.get(count_key("applied", saved=commit)) or []
    transactions = len(applied)
    conflicts = len(result.get("conflicts") or [])
    if not commit:
        head = (
            f"[PREVIEW] rulings apply {year}: would change {transactions} transaction(s) "
            f"({result['would_change']} ledger row(s)). Nothing saved."
        )
    elif result.get("batch_id"):
        head = (
            f"Applied rulings for {year}: changed {transactions} transaction(s) "
            f"({result['changed']} ledger row(s)) as {result['batch_id']}."
        )
    else:
        head = f"Applied rulings for {year}: no transaction needed a change."
    lines = [head]

    def side(values: dict[str, Any] | None) -> str:
        values = values or {}
        category = rulings_engine._category_name(conn, values.get("category_id")) if values.get("category_id") else None
        return ", ".join(part for part in (
            f"category {category or 'none'}" if "category_id" in values else None,
            f"use {values.get('use_type') or 'none'}" if "use_type" in values else None,
        ) if part) or "unchanged"

    def half(cents: int, values: dict[str, Any]) -> str:
        category = rulings_engine._category_name(conn, values.get("category_id")) if values.get("category_id") else None
        return f"{cents / 100:,.2f} {str(values['use_type']).lower()} ({category or 'uncategorized'})"

    for item in applied:
        if item["action"] == "split":
            change = (f"{side(item['from'])} -> split {half(item['business_cents'], item['to']['business'])} / "
                      f"{half(item['personal_cents'], item['to']['personal'])}")
        else:
            change = f"{side(item['from'])} -> {side(item['to'])}"
        lines.append(
            f"  {item['txn_id']}  {item['date']}  {str(item['description'] or '')[:32]:<32}  "
            f"{int(item['amount_cents'] or 0) / 100:>12,.2f}  {change}  (rule: {item['label']})"
        )
    if conflicts:
        lines.append(f"{conflicts} transaction(s) match rulings that disagree and are left unchanged.")
    pending = result.get("not_applied")
    if pending:
        # An apply changes only its own year's rows; rows the active rules match in other years wait for theirs.
        for other, count in sorted(pending["by_year"].items()):
            if str(other) == str(year):
                lines.append(f"{count} {year} transaction(s) the active rules match were not changed by this apply.")
            else:
                lines.append(
                    f"Not changed by this {year} apply: {count} transaction(s) dated {other} the active rules match; "
                    f"an apply changes only its own year's rows. Preview theirs: finance_cli rulings apply --year {other}"
                )
    if result.get("next"):
        lines.append(f"{'Next' if not commit else 'Undo'}: {result['next']}")
    return "\n".join(lines)


def handle_confirm(args, conn) -> dict[str, Any]:
    reason = _commit_reason(args)
    commit = bool(_g(args, "commit", False))
    if bool(_g(args, "all_proposed", False)):
        result = rulings_engine.confirm_all_proposed_rulings(
            conn, commit=commit, reason=reason, expect_plan=_g(args, "expect_plan"),
            actor=_actor(args, "user"), surface=_surface(args),
        )
        out = _wrap("rulings.confirm", result, {"count": result.get("count", 0)})
        out["cli_report"] = _confirm_report(result, result["rulings"], target="--all-proposed", conn=conn)
        return out
    rid = _g(args, "ruling_id") or _g(args, "id_opt") or _g(args, "id")
    if not rid:
        raise ValidationError("ruling id or --all-proposed is required")
    result = rulings_engine.confirm_ruling(
        conn, str(rid), commit=commit, reason=reason, expect_plan=_g(args, "expect_plan"),
        actor=_actor(args, "user"), surface=_surface(args),
    )
    out = _wrap("rulings.confirm", result, {"ruling_id": str(rid)})
    changing = [result["ruling"]] if result["would_change"] else []
    out["cli_report"] = _confirm_report(result, changing, target=str(rid), conn=conn)
    return out


def _confirm_report(result: dict[str, Any], rulings: list[dict[str, Any]], *, target: str, conn) -> str:
    """What a confirm did or would do: each ruling it turns on, in the words the user reads on the card."""
    if not rulings:
        if target == "--all-proposed":
            return "No proposed ruling to confirm; nothing changed."
        return f"Ruling {target} is already active; nothing changed."
    def category(ruling: dict[str, Any]) -> str:
        name = rulings_engine._category_name(conn, ruling.get("category_id")) if ruling.get("category_id") else None
        return f"; category {name}" if name else ""

    shown = [f"  {ruling.get('label')}: {rulings_engine.ruling_in_words(ruling)}{category(ruling)}" for ruling in rulings]
    if result["dry_run"]:
        return "\n".join([
            f"[PREVIEW] Would confirm {len(rulings)} ruling(s). Nothing saved.",
            *shown,
            f"Confirm with: finance_cli rulings confirm {target} --commit --reason 'user confirms these rulings' "
            f"--expect-plan {result['plan_hash']}",
        ])
    years = sorted({str(ruling["effective_from"])[:4] for ruling in rulings if ruling.get("effective_from")})
    return "\n".join([
        f"Confirmed {len(rulings)} ruling(s) as {result['batch_id']}:",
        *shown,
        "Transactions change once the rulings are applied: finance_cli rulings preview --year "
        + (years[0] if len(years) == 1 else "<year>"),
        f"Undo: {result['next']}",
    ])


def handle_retire(args, conn) -> dict[str, Any]:
    reason = _commit_reason(args)
    rid = _g(args, "ruling_id") or _g(args, "id_opt") or _g(args, "id")
    if not rid:
        raise ValidationError("ruling id is required")
    result = rulings_engine.retire_ruling(
        conn, str(rid), commit=bool(_g(args, "commit", False)), reason=reason,
        expect_plan=_g(args, "expect_plan"), actor=_actor(args, "user"), surface=_surface(args),
    )
    return _wrap("rulings.retire", result, {"ruling_id": str(rid)})


def handle_import(args, conn) -> dict[str, Any]:
    reason = _commit_reason(args)
    payload_raw = _g(args, "payload")
    from_file = _g(args, "from_file") or _g(args, "file_opt")
    if payload_raw:
        payload = _parse_json_arg(payload_raw, field="--payload")
    elif from_file:
        payload = json.loads(Path(str(from_file)).expanduser().read_text(encoding="utf-8"))
    else:
        raise ValidationError("import requires --from-file or --payload")
    result = rulings_engine.import_rulings(
        conn, payload, commit=bool(_g(args, "commit", False)), reason=reason,
        expect_plan=_g(args, "expect_plan"), actor=_actor(args, "user"), surface=_surface(args),
    )
    return _wrap("rulings.import", result, {"count": result.get("count", 0)})


def handle_export(args, conn) -> dict[str, Any]:
    year = _g(args, "year")
    result = rulings_engine.export_rulings(conn, year=int(year) if year is not None else None)
    output = _g(args, "output")
    if output:
        Path(str(output)).expanduser().write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    return _wrap("rulings.export", result, {"count": result.get("count", 0)})


def handle_explain(args, conn) -> dict[str, Any]:
    txn_id = _g(args, "txn_id") or _g(args, "txn_opt") or _g(args, "txn_id_opt") or _g(args, "id")
    if not txn_id:
        raise ValidationError("transaction id is required (--txn)")
    result = rulings_engine.explain_ruling_for_txn(conn, str(txn_id))
    return _wrap("rulings.explain", result, {"txn_id": str(txn_id)})
