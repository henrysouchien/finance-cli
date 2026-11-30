"""User rules commands."""

from __future__ import annotations

import json
import os
import shlex
from decimal import Decimal, InvalidOperation
import sqlite3
import subprocess
from pathlib import Path
from typing import Any

import yaml

from ..user_rules import (
    _read_raw_rules_dict,
    get_category_override,
    get_split_rule,
    load_rules,
    match_keyword_rule,
    match_payment_keyword,
    resolve_category_alias,
    resolve_rules_path,
)


def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser("rules", parents=[format_parent], help="User rules config")
    rules_sub = parser.add_subparsers(dest="rules_command", required=True)

    p_add_keyword = rules_sub.add_parser(
        "add-keyword",
        parents=[format_parent],
        help="Add a keyword categorization rule",
    )
    p_add_keyword.add_argument("--keyword", required=True)
    p_add_keyword.add_argument("--category", required=True)
    p_add_keyword.add_argument("--use-type", dest="use_type", choices=["Business", "Personal"])
    p_add_keyword.add_argument("--priority", type=int, default=0)
    p_add_keyword.set_defaults(func=handle_add_keyword, command_name="rules.add-keyword")

    p_migrate = rules_sub.add_parser(
        "migrate-splits",
        parents=[format_parent],
        help="Preview migration of retired YAML splits to proposed rulings",
    )
    p_migrate.add_argument("--year", type=int)
    p_migrate.add_argument("--commit", action="store_true")
    p_migrate.add_argument("--reason")
    p_migrate.add_argument("--expect-plan")
    p_migrate.set_defaults(func=handle_migrate_splits, command_name="rules.migrate-splits")

    p_remove_keyword = rules_sub.add_parser(
        "remove-keyword",
        parents=[format_parent],
        help="Remove a keyword categorization rule",
    )
    p_remove_keyword.add_argument("--keyword", required=True)
    p_remove_keyword.set_defaults(func=handle_remove_keyword, command_name="rules.remove-keyword")

    p_show = rules_sub.add_parser("show", parents=[format_parent], help="Show rules.yaml")
    p_show.set_defaults(func=handle_show, command_name="rules.show")

    p_edit = rules_sub.add_parser("edit", parents=[format_parent], help="Edit rules.yaml")
    p_edit.set_defaults(func=handle_edit, command_name="rules.edit")

    p_validate = rules_sub.add_parser("validate", parents=[format_parent], help="Validate rules.yaml")
    p_validate.set_defaults(func=handle_validate, command_name="rules.validate")

    p_test = rules_sub.add_parser("test", parents=[format_parent], help="Test rules against a description")
    p_test.add_argument("--description", required=True)
    p_test.add_argument("--category")
    p_test.add_argument("--source", default="plaid")
    p_test.set_defaults(func=handle_test, command_name="rules.test")

    p_explain = rules_sub.add_parser(
        "explain", parents=[format_parent], help="Explain the full matching waterfall for a transaction"
    )
    p_explain.add_argument("txn_id", nargs="?")
    p_explain.add_argument("--txn", dest="txn")
    p_explain.set_defaults(func=handle_rules_explain, command_name="rules.explain")

    p_audit = rules_sub.add_parser(
        "audit", parents=[format_parent], help="Audit rule coverage and armed automation"
    )
    p_audit.add_argument("--year", type=int)
    p_audit.set_defaults(func=handle_rules_audit, command_name="rules.audit")


def _ensure_rules_file(rules_path: Path | None = None) -> Path:
    target = resolve_rules_path(rules_path)
    if target.exists():
        return target

    target.parent.mkdir(parents=True, exist_ok=True)
    from ..config import PACKAGE_TEMPLATE_DIR
    package_default = PACKAGE_TEMPLATE_DIR / "rules_template.yaml"
    if package_default.exists():
        template = yaml.safe_load(package_default.read_text(encoding="utf-8")) or {}
        if not template.get("split_rules"):
            template.pop("split_rules", None)
        target.write_text(yaml.safe_dump(template, sort_keys=False), encoding="utf-8")
    else:
        target.write_text("{}\n", encoding="utf-8")
    return target


def _known_categories(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM categories").fetchall()
    return {str(row["name"]).strip().lower() for row in rows if str(row["name"]).strip()}


def _load_raw_rules_yaml(path: Path) -> dict[str, Any]:
    payload = _read_raw_rules_dict(path)
    keyword_rules = payload.get("keyword_rules")
    if keyword_rules is None:
        payload["keyword_rules"] = []
    elif not isinstance(keyword_rules, list):
        raise ValueError("keyword_rules must be a list")
    split_rules = payload.get("split_rules")
    if split_rules is not None and not isinstance(split_rules, list):
        raise ValueError("split_rules must be a list")
    return payload


def _write_raw_rules_yaml(path: Path, payload: dict[str, Any]) -> None:
    rendered = yaml.safe_dump(payload, sort_keys=False)
    path.write_text(rendered, encoding="utf-8")
    # Invalidate mtime cache so load_rules() re-reads immediately
    from ..user_rules import invalidate_rules_cache

    invalidate_rules_cache()



def _validate_rules_against_categories(
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> list[str]:
    rules = load_rules(path=rules_path)
    known = _known_categories(conn)

    unknown: set[str] = set()

    for rule in rules.keyword_rules:
        if rule.category.strip().lower() not in known:
            unknown.add(rule.category)

    for split_rule in rules.split_rules:
        if split_rule.match_category and split_rule.match_category.strip().lower() not in known:
            unknown.add(split_rule.match_category)
        if split_rule.business_category.strip().lower() not in known:
            unknown.add(split_rule.business_category)
        if split_rule.personal_category.strip().lower() not in known:
            unknown.add(split_rule.personal_category)

    for override in rules.category_overrides:
        for category in override.categories:
            if category.strip().lower() not in known:
                unknown.add(category)

    for canonical in rules.category_aliases.values():
        if canonical is None:
            continue
        if canonical.strip().lower() not in known:
            unknown.add(canonical)

    essential_categories_raw = rules.raw.get("essential_categories") if isinstance(rules.raw, dict) else None
    if isinstance(essential_categories_raw, list):
        for category in essential_categories_raw:
            normalized = str(category).strip()
            if not normalized:
                continue
            if normalized.lower() not in known:
                unknown.add(normalized)

    for source_name, source_cfg in rules.income_sources.items():
        category = str(source_cfg.get("category") or "").strip()
        if category and category.lower() not in known:
            unknown.add(f"{category} (income_sources.{source_name})")

    return sorted(unknown)



def handle_add_keyword(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    keyword = str(args.keyword or "").strip()
    if not keyword:
        raise ValueError("--keyword is required")

    category = str(args.category or "").strip()
    if not category:
        raise ValueError("--category is required")

    use_type = args.use_type
    if use_type is not None:
        use_type = str(use_type).strip()
        if use_type not in {"Business", "Personal"}:
            raise ValueError("--use-type must be Business or Personal")

    if category.lower() not in _known_categories(conn):
        raise ValueError(f"Category '{category}' not found")

    path = _ensure_rules_file(rules_path=rules_path)
    payload = _load_raw_rules_yaml(path)
    keyword_rules = payload["keyword_rules"]
    if not isinstance(keyword_rules, list):  # pragma: no cover (guarded by loader)
        raise ValueError("keyword_rules must be a list")

    needle = keyword.lower()
    for index, rule in enumerate(keyword_rules):
        if not isinstance(rule, dict):
            raise ValueError(f"keyword_rules[{index}] must be a mapping")
        keywords = rule.get("keywords") or []
        if not isinstance(keywords, list):
            raise ValueError(f"keyword_rules[{index}].keywords must be a list")
        for existing in keywords:
            if str(existing).strip().lower() == needle:
                raise ValueError(f"Keyword '{keyword}' already exists")

    action = "added"
    matched_rule: dict[str, Any] | None = None
    for index, rule in enumerate(keyword_rules):
        if not isinstance(rule, dict):
            raise ValueError(f"keyword_rules[{index}] must be a mapping")
        rule_category = str(rule.get("category") or "").strip()
        rule_use_type_raw = rule.get("use_type")
        rule_use_type = str(rule_use_type_raw).strip() if rule_use_type_raw is not None else None
        if rule_category.lower() == category.lower() and rule_use_type == use_type:
            matched_rule = rule
            break

    if matched_rule is not None:
        keywords = matched_rule.get("keywords") or []
        if not isinstance(keywords, list):
            raise ValueError("Matched keyword rule has invalid keywords list")
        keywords.append(keyword)
        matched_rule["keywords"] = keywords
        action = "appended"
    else:
        rule_entry: dict[str, Any] = {
            "keywords": [keyword],
            "category": category,
            "priority": int(args.priority),
        }
        if use_type is not None:
            rule_entry["use_type"] = use_type
        keyword_rules.append(rule_entry)

    _write_raw_rules_yaml(path, payload)

    use_type_report = use_type or "Any"
    return {
        "data": {
            "keyword": keyword,
            "category": category,
            "use_type": use_type,
            "action": action,
        },
        "summary": {"updated": 1},
        "cli_report": f"{action.capitalize()} keyword '{keyword}' for {category} ({use_type_report})",
    }



def handle_migrate_splits(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    """Retire YAML splits without arming them: every migrated ruling is proposed."""
    from ..categorizer import normalize_description
    from ..ledger_guard import LedgerPlan, LedgerRowChange, commit_plan, preview_plan
    from ..rulings import (
        _candidate_txns,
        _matched_vendors_for_ruling,
        _ruling_matches_txn,
        compute_vendors_ack_hash,
        create_ruling,
        split_cents,
    )

    commit = bool(getattr(args, "commit", False))
    reason = str(getattr(args, "reason", None) or "").strip()
    if commit and not reason:
        raise ValueError("--reason is required with --commit")
    year = getattr(args, "year", None)
    if year is not None and not 1 <= year <= 9999:
        raise ValueError("--year must be between 1 and 9999")
    path = resolve_rules_path(rules_path)
    payload = _read_raw_rules_dict(path)
    raw_rules = payload.get("split_rules") or []
    if not isinstance(raw_rules, list):
        raise ValueError("split_rules must be a list")
    txns = _candidate_txns(conn, year)
    categories = {
        str(row["name"]).lower(): str(row["id"])
        for row in conn.execute("SELECT id, name FROM categories").fetchall()
    }
    changes = []
    proposals = []
    for index, raw_rule in enumerate(raw_rules):
        if not isinstance(raw_rule, dict):
            raise ValueError(f"split_rules[{index}] must be a mapping")
        match = raw_rule.get("match") or {}
        if not isinstance(match, dict):
            raise ValueError(f"split_rules[{index}].match must be a mapping")
        category = str(match.get("category") or raw_rule.get("category") or "").strip()
        keywords = match.get("keywords") or match.get("keyword") or raw_rule.get("keyword") or []
        if isinstance(keywords, str):
            keywords = [keywords]
        if not isinstance(keywords, list):
            raise ValueError(f"split_rules[{index}] keywords must be a list")
        keywords = [str(value).strip() for value in keywords if str(value).strip()]
        if not category and not keywords:
            raise ValueError(f"split_rules[{index}] must match by category or keyword")
        try:
            pct = Decimal(str(raw_rule.get("business_pct")))
            if not pct.is_finite() or not 0 < pct < 100:
                raise ValueError("business_pct must be > 0 and < 100")
            bp = int(round(pct * 100))
        except (InvalidOperation, TypeError):
            raise ValueError(f"split_rules[{index}].business_pct must be numeric") from None
        category_ids = []
        for field in ("business_category", "personal_category"):
            name = str(raw_rule.get(field) or "").strip()
            if name.lower() not in categories:
                raise ValueError(f"split_rules[{index}].{field}: unknown category '{name}'")
            category_ids.append(categories[name.lower()])
        if category and category.lower() not in categories:
            raise ValueError(f"split_rules[{index}]: unknown match category '{category}'")
        selectors = []
        if category:
            selectors.append(("category", {"category": categories[category.lower()]}, category))
        if keywords:
            selectors.append(("vendor", {"description_contains": keywords}, ", ".join(keywords)))
        # Legacy category and keyword selectors were OR branches, not shared
        # filters. Preserve each branch as its own independently confirmable
        # proposed ruling, with impact measured against that ruling alone.
        for scope, spec, label in selectors:
            ruling = {
                "label": f"Migrated YAML split {index + 1}: {label}",
                "source": "migrated_yaml",
                "status": "proposed",
                "match_scope": scope,
                "match_spec": spec,
                "category_id": category_ids[0],
                "personal_category_id": category_ids[1],
                "business_pct_bp": bp,
                "treatment": "ledger",
            }
            matched = [txn for txn in txns if _ruling_matches_txn(ruling, txn, conn)]
            vendors = sorted({normalize_description(str(txn["description"] or "")) for txn in matched})
            impact = {
                "distinct_vendors": len(vendors),
                "vendors": vendors,
                "matched_rows": len(matched),
                "sum_cents": sum(int(txn["amount_cents"]) for txn in matched),
                "business_delta_cents": sum(
                    split_cents(int(txn["amount_cents"]), bp)[0]
                    - (int(txn["amount_cents"]) if txn["use_type"] == "Business" else 0)
                    for txn in matched
                ),
            }
            ruling["evidence"] = {
                "origin": "rules.yaml", "raw_rule": raw_rule, "year": year, **impact,
            }
            preview = create_ruling(
                conn, ruling, year=year,
                ack_vendors=compute_vendors_ack_hash(
                    _matched_vendors_for_ruling(conn, ruling, year)
                ) if scope == "category" else None,
            )
            public = preview["ruling"]
            row = {key: value for key, value in public.items() if key != "ruling_id"}
            row["match_spec"] = json.dumps(row["match_spec"], sort_keys=True)
            row["evidence"] = json.dumps(row["evidence"], sort_keys=True)
            changes.append(LedgerRowChange("rulings", public["id"], old=None, new=row))
            proposals.append({"rule_index": index, **impact, "ruling": public})
    plan = LedgerPlan(
        op="rules.migrate-splits", selector={"year": year, "origin": "rules.yaml"},
        reason=reason or None, rows=changes,
    )
    extra = {"rules": proposals, "split_rule_count": len(raw_rules)}
    if commit:
        data = commit_plan(
            conn, plan, expect_plan=getattr(args, "expect_plan", None),
            actor="user", surface="cli", extra=extra,
        )
        if "split_rules" in payload:
            payload.pop("split_rules")
            _write_raw_rules_yaml(path, payload)
        data["next"] = "finance_cli rulings list --status proposed"
    else:
        next_command = "finance_cli rules migrate-splits"
        if year is not None:
            next_command += f" --year {year}"
        data = preview_plan(
            plan, next_command=f'{next_command} --commit --reason "..." --expect-plan {plan.hash}',
            extra=extra,
        )
    return {
        "data": data,
        "summary": {"would_change": len(changes), "dry_run": not commit},
        "cli_report": (
            f"{'Migrated' if commit else 'Would migrate'} {len(raw_rules)} YAML split rules "
            f"to {len(changes)} proposed rulings; confirm before applying."
        ),
    }



def handle_remove_keyword(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    keyword = str(args.keyword or "").strip()
    dry_run = bool(getattr(args, "dry_run", False))
    if not keyword:
        raise ValueError("--keyword is required")

    path = _ensure_rules_file(rules_path=rules_path)
    payload = _load_raw_rules_yaml(path)
    keyword_rules = payload["keyword_rules"]
    if not isinstance(keyword_rules, list):  # pragma: no cover (guarded by loader)
        raise ValueError("keyword_rules must be a list")

    probe = keyword.lower()
    for rule_index, rule in enumerate(keyword_rules):
        if not isinstance(rule, dict):
            raise ValueError(f"keyword_rules[{rule_index}] must be a mapping")
        keywords = rule.get("keywords") or []
        if not isinstance(keywords, list):
            raise ValueError(f"keyword_rules[{rule_index}].keywords must be a list")
        for keyword_index, existing in enumerate(keywords):
            if str(existing).strip().lower() != probe:
                continue

            removed_keyword = str(existing).strip() or keyword
            del keywords[keyword_index]
            cleaned_keywords = [str(value).strip() for value in keywords if str(value).strip()]
            removed_rule = False
            category = str(rule.get("category") or "").strip() or None
            if cleaned_keywords:
                rule["keywords"] = cleaned_keywords
            else:
                del keyword_rules[rule_index]
                removed_rule = True

            if dry_run:
                return {
                    "data": {
                        "dry_run": True,
                        "keyword": removed_keyword,
                        "category": category,
                        "removed_rule": removed_rule,
                        "remaining_keywords": cleaned_keywords,
                    },
                    "summary": {"dry_run": True, "would_update": 1},
                    "cli_report": f"[DRY RUN] Would remove keyword '{removed_keyword}'",
                }

            _write_raw_rules_yaml(path, payload)
            return {
                "data": {
                    "keyword": removed_keyword,
                    "category": category,
                    "removed_rule": removed_rule,
                },
                "summary": {"updated": 1},
                "cli_report": f"Removed keyword '{removed_keyword}'",
            }

    raise ValueError(f"Keyword '{keyword}' not found")


def handle_list(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    """Return structured keyword_rules list."""
    limit = int(getattr(args, "limit", 200))
    offset = int(getattr(args, "offset", 0))
    if limit < 1:
        raise ValueError("limit must be >= 1")
    if offset < 0:
        raise ValueError("offset must be >= 0")

    rules = load_rules(path=rules_path)
    items = []
    for rule in rules.keyword_rules:
        items.append(
            {
                "rule_index": rule.rule_index,
                "category": rule.category,
                "keywords": rule.keywords,
                "use_type": rule.use_type,
                "priority": rule.priority,
            }
        )
    total_count = len(items)
    items = items[offset:offset + limit]
    cli_lines = []
    for item in items:
        ut = f" [{item['use_type']}]" if item["use_type"] else ""
        pri = f" (priority={item['priority']})" if item["priority"] else ""
        kws = ", ".join(item["keywords"][:5])
        if len(item["keywords"]) > 5:
            kws += f" (+{len(item['keywords']) - 5} more)"
        cli_lines.append(f"  [{item['rule_index']}] {item['category']}{ut}{pri}: {kws}")
    return {
        "data": {
            "rules": items,
            "count": len(items),
            "total_count": total_count,
            "limit": limit,
            "offset": offset,
        },
        "summary": {"count": total_count, "total_rules": total_count},
        "cli_report": f"Keyword rules ({len(items)}):\n" + "\n".join(cli_lines),
    }


def handle_update_priority(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    rule_index = int(args.rule_index)
    priority = int(args.priority)

    path = _ensure_rules_file(rules_path=rules_path)
    payload = _load_raw_rules_yaml(path)
    keyword_rules = payload["keyword_rules"]

    if rule_index < 0 or rule_index >= len(keyword_rules):
        raise ValueError(
            f"rule_index {rule_index} out of range (0..{len(keyword_rules) - 1})"
        )

    rule = keyword_rules[rule_index]
    if not isinstance(rule, dict):
        raise ValueError(f"keyword_rules[{rule_index}] is not a mapping")

    old_priority = int(rule.get("priority", 0))
    rule["priority"] = priority
    _write_raw_rules_yaml(path, payload)

    rule_category = str(rule.get("category") or "").strip()
    rule_use_type_raw = rule.get("use_type")
    rule_use_type = str(rule_use_type_raw).strip() if rule_use_type_raw is not None else None
    return {
        "data": {
            "category": rule_category,
            "use_type": rule_use_type,
            "old_priority": old_priority,
            "new_priority": priority,
            "rule_index": rule_index,
        },
        "summary": {"updated": 1},
        "cli_report": f"Updated priority for {rule_category}: {old_priority} -> {priority}",
    }


def handle_show(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    path = _ensure_rules_file(rules_path=rules_path)
    rules = load_rules(path=path)
    rendered = yaml.safe_dump(rules.raw or {}, sort_keys=False, allow_unicode=False)
    keyword_rules = [
        {
            "keywords": rule.keywords,
            "category": rule.category,
            "use_type": rule.use_type,
        }
        for rule in rules.keyword_rules
    ]
    split_rules = [
        {
            "match": {
                "category": rule.match_category,
                "keywords": rule.match_keywords,
            },
            "business_pct": rule.business_pct,
            "business_category": rule.business_category,
            "personal_category": rule.personal_category,
            "note": rule.note,
        }
        for rule in rules.split_rules
    ]
    counts = {
        "keyword_rules": len(keyword_rules),
        "payment_keywords": len(rules.payment_keywords),
        "category_aliases": len(rules.category_aliases),
        "split_rules": len(split_rules),
    }

    return {
        "data": {
            "path": str(path),
            "raw": rules.raw,
            "rules": rules.raw,
            "keyword_rules": keyword_rules,
            "payment_keywords": list(rules.payment_keywords),
            "category_aliases": dict(rules.category_aliases),
            "split_rules": split_rules,
            "counts": counts,
        },
        "summary": {"total_rules": len(rules.keyword_rules)},
        "cli_report": rendered.strip() or "{}",
    }


def handle_edit(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    path = _ensure_rules_file(rules_path=rules_path)
    editor = os.getenv("EDITOR") or "vi"
    editor_cmd = shlex.split(editor)
    if not editor_cmd:
        raise ValueError("EDITOR is empty")

    subprocess.run([*editor_cmd, str(path)], check=True)

    return {
        "data": {"path": str(path), "editor": editor},
        "summary": {"edited": 1},
        "cli_report": f"Opened {path} in {editor}",
    }


def handle_validate(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    raw = _read_raw_rules_dict(rules_path)
    if "split_rules" in raw:
        message = "Retired split_rules key: run rules migrate-splits (finance_cli rules migrate-splits)"
        return {
            "status": "partial_error",
            "data": {
                "valid": False,
                "errors": [message],
                "next_step": "finance_cli rules migrate-splits",
            },
            "summary": {"error_count": 1},
            "cli_report": message,
        }
    rules = load_rules(path=rules_path)
    unknown_categories = _validate_rules_against_categories(conn, rules_path=rules_path)
    valid = len(unknown_categories) == 0

    if valid:
        cli_report = "rules.yaml is valid"
    else:
        cli_report = "Unknown categories:\n" + "\n".join(f"- {name}" for name in unknown_categories)

    return {
        "data": {
            "valid": valid,
            "errors": unknown_categories,
            "keyword_rule_count": len(rules.keyword_rules),
            "split_rule_count": len(rules.split_rules),
            "override_count": len(rules.category_overrides),
        },
        "summary": {"error_count": len(unknown_categories)},
        "cli_report": cli_report,
    }


def handle_test(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    rules = load_rules(path=rules_path)

    payment_match = match_payment_keyword(args.description, rules)
    keyword = match_keyword_rule(args.description, rules)
    split = get_split_rule(args.description, args.category or "", rules)

    resolved_category = None
    override = None
    if keyword:
        resolved_category = resolve_category_alias(keyword.category, rules)
        if resolved_category is not None:
            override = get_category_override(resolved_category, "keyword_rule", rules)
    elif args.category:
        resolved_category = resolve_category_alias(args.category, rules)
        if resolved_category is not None:
            override = get_category_override(resolved_category, args.source, rules)

    keyword_data = None
    if keyword:
        keyword_data = {
            "category": keyword.category,
            "resolved_category": resolved_category,
            "use_type": keyword.use_type,
            "matched_keyword": keyword.matched_keyword,
            "rule_index": keyword.rule_index,
        }

    split_data = None
    if split:
        split_data = {
            "business_pct": split.business_pct,
            "business_category": split.business_category,
            "personal_category": split.personal_category,
            "note": split.note,
            "rule_index": split.rule_index,
        }

    cli_parts = []
    if payment_match:
        cli_parts.append("payment keyword -> Payments & Transfers (takes priority)")
    if keyword_data:
        if payment_match:
            cli_parts.append(
                f"keyword (informational only) -> {keyword_data['resolved_category'] or keyword_data['category']} "
                f"({keyword_data['matched_keyword']})"
            )
        else:
            cli_parts.append(
                f"keyword -> {keyword_data['resolved_category'] or keyword_data['category']} "
                f"({keyword_data['matched_keyword']})"
            )
    if split_data:
        cli_parts.append(
            f"split -> {split_data['business_pct']}% business "
            f"({split_data['business_category']} / {split_data['personal_category']})"
        )
    if override:
        cli_parts.append(f"override -> {override}")
    if not cli_parts:
        cli_parts.append("No rules matched")

    return {
        "data": {
            "description": args.description,
            "category": args.category,
            "source": args.source,
            "payment_match": payment_match,
            "keyword_match": keyword_data,
            "split_rule": split_data,
            "category_override": override,
        },
        "summary": {
            "matches": int(payment_match) + int(bool(keyword_data)) + int(bool(split_data)) + int(bool(override))
        },
        "cli_report": "\n".join(cli_parts),
    }


def handle_rules_explain(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    """Explain matching without applying rules or updating match counters."""
    from ..categorizer import explain_transaction_matching

    positional = str(getattr(args, "txn_id", None) or "").strip()
    option = str(getattr(args, "txn", None) or "").strip()
    if positional and option and positional != option:
        raise ValueError("transaction ID and --txn must identify the same transaction")
    txn_id = option or positional
    if not txn_id:
        raise ValueError("provide a transaction ID with --txn or as a positional argument")
    data = explain_transaction_matching(conn, txn_id, rules=load_rules(path=rules_path))
    lines = [f"Rule waterfall for {txn_id}:"]
    for entry in data["waterfall"]:
        lines.append(
            f"  {entry['tier']}: {'matched' if entry['matched'] else 'not matched'} — {entry['why']}"
        )
        for candidate in entry.get("candidates", []):
            lines.append(
                f"    {candidate.get('id', candidate.get('ruling_id', 'candidate'))}: "
                f"{candidate.get('why', json.dumps(candidate, sort_keys=True, default=str))}"
            )
        if entry.get("would_set"):
            lines.append(f"    would_set: {json.dumps(entry['would_set'], sort_keys=True)}")
    return {
        "data": data,
        "summary": {
            "matched_tiers": sum(bool(entry["matched"]) for entry in data["waterfall"]),
            "winner": data["winner"],
            "protected": data["protected"],
        },
        "cli_report": "\n".join(lines),
    }


def handle_rules_audit(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    """Report raw rule coverage separately from historical use and arming."""
    from ..categorizer import normalize_description
    from ..rulings import _candidate_txns, _ruling_matches_txn

    year = getattr(args, "year", None)
    if year is not None:
        year = int(year)
        if not 1 <= year <= 9999:
            raise ValueError("year must be between 1 and 9999")
    rules = load_rules(path=rules_path)
    transactions = [
        dict(row) for row in conn.execute(
            "SELECT t.*, c.name AS audit_category_name FROM transactions t "
            "LEFT JOIN categories c ON c.id=t.category_id "
            "WHERE COALESCE(t.is_active,1)=1 ORDER BY t.date,t.id"
        ).fetchall()
    ]
    current = [
        txn for txn in transactions
        if year is None or str(txn["date"])[:4] == f"{year:04d}"
    ]
    ruling_candidates = _candidate_txns(conn, year)
    items: list[dict[str, Any]] = []

    def add(
        kind: str,
        rule_id: str | int,
        pattern: Any,
        matches: list[dict[str, Any]],
        *,
        armed: bool,
        match_count: int,
        last_matched: str | None,
        history_basis: str,
        substring_or_category: bool,
        unconfirmed: bool = False,
    ) -> None:
        vendors = sorted({
            normalize_description(str(txn.get("description") or ""))
            for txn in matches
        } - {""})
        flags = []
        if substring_or_category and len(vendors) >= 3:
            flags.append("broad")
        if match_count == 0 and not matches:
            flags.append("never_matched")
        if match_count > 0 and not matches:
            flags.append("stale")
        if unconfirmed:
            flags.append("unconfirmed_armed")
        items.append({
            "kind": kind, "id": rule_id, "pattern": pattern,
            "last_matched": last_matched, "match_count": match_count,
            "would_match_now": len(matches), "distinct_vendor_families": len(vendors),
            "vendors": vendors, "armed": armed, "flags": flags,
            "history_basis": history_basis,
        })

    for rule in rules.keyword_rules:
        def keyword_matches(txn: dict[str, Any]) -> bool:
            description = str(txn.get("description") or "").lower()
            return any(keyword.lower() in description for keyword in rule.keywords)

        # YAML rules have no durable rule ID in transaction provenance. Avoid
        # presenting raw predicate coverage as a historical application count.
        historical = []
        for txn in transactions:
            winner = match_keyword_rule(str(txn.get("description") or ""), rules)
            if (
                winner is not None and winner.rule_index == rule.rule_index
                and txn.get("category_source") == "keyword_rule"
                and str(txn.get("audit_category_name") or "").lower()
                == str(resolve_category_alias(rule.category, rules) or "").lower()
            ):
                historical.append(txn)
        add(
            "keyword_rule", rule.rule_index, rule.keywords,
            [txn for txn in current if keyword_matches(txn)],
            armed=True, match_count=len(historical),
            last_matched=max((str(txn["date"]) for txn in historical), default=None),
            history_basis="active_transaction_provenance_inferred",
            substring_or_category=True,
        )

    for row in conn.execute("SELECT * FROM vendor_memory ORDER BY id").fetchall():
        rule = dict(row)
        pattern = str(rule["description_pattern"] or "")
        matches = [
            txn for txn in current
            if normalize_description(str(txn.get("description") or "")).startswith(pattern)
            and (
                rule["use_type"] == "Any"
                or txn.get("use_type") in {"Business", "Personal"}
                and rule["use_type"] == txn["use_type"]
            )
        ]
        add(
            "vendor_memory", str(rule["id"]), pattern, matches,
            armed=bool(rule["is_enabled"]), match_count=int(rule["match_count"] or 0),
            last_matched=rule["last_matched"], history_basis="persisted_counters",
            substring_or_category=True, unconfirmed=not bool(rule["is_confirmed"]),
        )

    for rule in rules.category_overrides:
        categories = {category.strip().lower() for category in rule.categories}

        def override_matches(txn: dict[str, Any]) -> bool:
            return (
                str(txn.get("audit_category_name") or "").strip().lower() in categories
                and str(txn.get("category_source") or "").lower() not in {"user", "keyword_rule"}
            )

        historical = [
            txn for txn in transactions
            if override_matches(txn) and txn.get("use_type") == rule.force_use_type
        ]
        add(
            "category_override", rule.rule_index, rule.categories,
            [txn for txn in current if override_matches(txn)],
            armed=True, match_count=len(historical),
            last_matched=max((str(txn["date"]) for txn in historical), default=None),
            history_basis="active_transaction_outcome_inferred",
            substring_or_category=True,
        )

    application_history = {
        str(row["ruling_id"]): dict(row)
        for row in conn.execute(
            "SELECT ruling_id, COUNT(*) AS match_count, MAX(created_at) AS last_matched "
            "FROM ruling_applications GROUP BY ruling_id"
        ).fetchall()
    }
    for row in conn.execute("SELECT * FROM rulings ORDER BY id").fetchall():
        rule = dict(row)
        history = application_history.get(str(rule["id"]), {})
        add(
            "ruling", str(rule["id"]), {
                "scope": rule["match_scope"], "match_spec": json.loads(rule["match_spec"]),
            },
            [txn for txn in ruling_candidates if _ruling_matches_txn(rule, txn, conn)],
            armed=rule["status"] == "active",
            match_count=int(history.get("match_count") or 0),
            last_matched=history.get("last_matched"), history_basis="ruling_applications",
            substring_or_category=rule["match_scope"] in {"vendor", "category"},
        )

    flag_counts = {
        flag: sum(flag in item["flags"] for item in items)
        for flag in ("broad", "never_matched", "stale", "unconfirmed_armed")
    }
    return {
        "data": {
            "year": year, "rules": items, "count": len(items),
            "active_transaction_count": len(current),
            "policy": {
                "broad": "substring/category rule matching at least 3 normalized vendor families",
                "never_matched": "match_count == 0 and would_match_now == 0",
                "stale": "match_count > 0 and would_match_now == 0 in the selected year",
                "would_match_now": "predicate coverage, including disabled and unconfirmed rules; not a change count",
                "vendors": "distinct descriptions normalized by categorizer.normalize_description",
            },
        },
        "summary": {
            "count": len(items), "armed": sum(item["armed"] for item in items),
            **flag_counts,
        },
        "cli_report": f"Rule audit ({len(items)} rules, year={year or 'all'}):\n" + "\n".join(
            f"  {item['kind']} {item['id']}: {item['would_match_now']} current matches, "
            f"{item['distinct_vendor_families']} vendors, armed={item['armed']}"
            + (f" [{', '.join(item['flags'])}]" if item["flags"] else "")
            for item in items
        ),
    }
