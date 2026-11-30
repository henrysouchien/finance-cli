"""Deduplication commands."""

from __future__ import annotations

import json
from pathlib import Path
import logging
import re
import shlex
from collections import Counter
from dataclasses import replace
from itertools import combinations
from typing import Any

from ..db import backup_database
from ..dedup import (
    DedupMatch,
    SameSourceGroup,
    apply_dedup,
    apply_same_source_dedup,
    compute_source_overlay,
    find_cross_format_duplicates,
    find_same_source_duplicates,
    load_dedup_config,
    review_dedup_pairs,
    decide_dedup_pairs,
    set_dedup_config,
)
from ..importers import _INSTITUTION_EQUIVALENTS, backfill_account_aliases, upsert_account_alias
from ..institution_names import canonicalize, is_known, similar_names
from ..ledger_guard import count_key, write_counts

logger = logging.getLogger(__name__)


def register(subparsers, format_parent) -> None:
    parser = subparsers.add_parser("dedup", parents=[format_parent], help="Deduplication commands")
    dedup_sub = parser.add_subparsers(dest="dedup_command", required=True)

    p_cross = dedup_sub.add_parser(
        "cross-format",
        parents=[format_parent],
        help="Find and optionally remove cross-format duplicate transactions",
    )
    p_cross.add_argument("--account-id")
    p_cross.add_argument("--from", dest="date_from")
    p_cross.add_argument("--to", dest="date_to")
    p_cross.add_argument("--commit", action="store_true", help="Apply dedup by deactivating duplicates")
    p_cross.add_argument("--explain", action="store_true", help="Include reasons, tier, protections and tier_counts for each match")
    p_cross.add_argument("--tier", action="append", help="Allowed tiers: auto,likely (repeatable or comma-separated)")
    p_cross.add_argument("--pairs", help="JSON file of selected keep_id/remove_id pairs")
    p_cross.add_argument("--pair", action="append", help="Selected KEEP:REMOVE pair (repeatable)")
    p_cross.add_argument("--expect-pairs", type=int)
    p_cross.add_argument("--expect-plan")
    p_cross.add_argument("--reason")
    p_cross.set_defaults(func=handle_cross_format, command_name="dedup.cross-format")

    p_review = dedup_sub.add_parser("review", parents=[format_parent], help="Review ambiguous duplicate pairs")
    p_review.add_argument("--account-id")
    p_review.add_argument("--year", type=int)
    p_review.set_defaults(func=handle_review, command_name="dedup.review")
    p_decide = dedup_sub.add_parser("decide", parents=[format_parent], help="Preview or record pair decisions")
    p_decide.add_argument("--pairs", required=True, help="JSON decision list")
    p_decide.add_argument("--commit", action="store_true")
    p_decide.add_argument("--reason")
    p_decide.add_argument("--expect-plan")
    p_decide.set_defaults(func=handle_decide, command_name="dedup.decide")

    p_config = dedup_sub.add_parser("config", parents=[format_parent], help="Dedup configuration")
    config_sub = p_config.add_subparsers(dest="dedup_config_command", required=True)
    p_config_show = config_sub.add_parser("show", parents=[format_parent], help="Show dedup config")
    p_config_show.set_defaults(func=handle_config_show, command_name="dedup.config.show")
    p_config_set = config_sub.add_parser("set", parents=[format_parent], help="Set dedup config (preview by default)")
    p_config_set.add_argument("--date-lag-days", type=int, default=None)
    p_config_set.add_argument("--min-desc-chars", type=int, default=None)
    p_config_set.add_argument("--review-amount-only-lag-days", type=int, default=None)
    p_config_set.add_argument("--account-id")
    p_config_set.add_argument("--commit", action="store_true")
    p_config_set.add_argument("--reason")
    p_config_set.add_argument("--expect-plan")
    p_config_set.set_defaults(func=handle_config_set, command_name="dedup.config.set")

    p_overlay = dedup_sub.add_parser("overlay", parents=[format_parent], help="Source overlay coverage report")
    p_overlay.add_argument("--account-id", required=True)
    p_overlay.add_argument("--year", type=int, default=None)
    p_overlay.set_defaults(func=handle_overlay, command_name="dedup.overlay")

    p_same_source = dedup_sub.add_parser(
        "same-source",
        parents=[format_parent],
        help="Find same-source CSV duplicate candidates",
    )
    p_same_source.add_argument("--account-id")
    p_same_source.add_argument("--min-amount", type=int, default=0, help="Min abs(amount_cents) filter")
    p_same_source.add_argument("--commit", action="store_true", help="Deactivate specified IDs")
    p_same_source.add_argument("--reason", default=None, help="Reason for the change")
    p_same_source.add_argument("--ids", help="Comma-separated transaction IDs to deactivate (requires --commit)")
    p_same_source.add_argument("--ids-file", dest="ids_file", help="JSON list or newline-separated file of transaction IDs to deactivate (requires --commit)")
    p_same_source.set_defaults(func=handle_same_source, command_name="dedup.same-source")

    p_backfill = dedup_sub.add_parser(
        "backfill-aliases",
        parents=[format_parent],
        help="Alias import-created accounts into the existing account with the same institution and ending",
    )
    p_backfill.add_argument("--commit", action="store_true", help="Persist alias changes")
    p_backfill.add_argument("--reason", default=None, help="Reason for the change")
    p_backfill.set_defaults(func=handle_backfill_aliases, command_name="dedup.backfill-aliases")

    p_audit_names = dedup_sub.add_parser(
        "audit-names",
        parents=[format_parent],
        help="Audit institution naming and account-linking gaps",
    )
    p_audit_names.set_defaults(func=handle_audit_names, command_name="dedup.audit-names")

    p_create_alias = dedup_sub.add_parser(
        "create-alias",
        parents=[format_parent],
        help="Create or update a manual account alias from hash account to Plaid account",
    )
    p_create_alias.add_argument("--from", dest="from_id", required=True, help="Hash account ID to alias from")
    p_create_alias.add_argument("--to", dest="to_id", required=True, help="Canonical Plaid account ID to alias to")
    p_create_alias.add_argument("--commit", action="store_true", help="Persist alias changes")
    p_create_alias.add_argument("--reason", default=None, help="Reason for the change")
    p_create_alias.set_defaults(func=handle_create_alias, command_name="dedup.create-alias")

    p_suggest_aliases = dedup_sub.add_parser(
        "suggest-aliases",
        parents=[format_parent],
        help="Suggest manual alias candidates for unlinked hash accounts",
    )
    p_suggest_aliases.set_defaults(func=handle_suggest_aliases, command_name="dedup.suggest-aliases")

    p_detect_equiv = dedup_sub.add_parser(
        "detect-equivalences",
        parents=[format_parent],
        help="Detect potential institution equivalence pairs from overlapping transactions",
    )
    p_detect_equiv.add_argument(
        "--min-overlap",
        type=int,
        default=3,
        help="Minimum overlapping (date, amount) matches required to emit a suggestion",
    )
    p_detect_equiv.set_defaults(func=handle_detect_equivalences, command_name="dedup.detect-equivalences")

    p_review_key_only = dedup_sub.add_parser(
        "review-key-only",
        parents=[format_parent],
        help="Review key_only cross-format matches with enriched transaction details",
    )
    p_review_key_only.add_argument("--account-id")
    p_review_key_only.add_argument("--from", dest="date_from")
    p_review_key_only.add_argument("--to", dest="date_to")
    p_review_key_only.set_defaults(func=handle_review_key_only, command_name="dedup.review-key-only")


def _build_cli_report(
    matches: list[dict[str, object]],
    *,
    commit: bool,
    removed: int,
    selected_count: int,
    elapsed_ms: int,
) -> str:
    mode = "commit" if commit else "dry-run"
    if not matches:
        return f"No cross-format duplicates found ({mode}) elapsed={elapsed_ms}ms"

    key_only_count = sum(1 for item in matches if str(item.get("match_type")) == "key_only")
    review_count = sum(1 for item in matches if str(item.get("tier")) == "review")
    removed_word = count_key("removed", saved=commit)
    lines = [f"Cross-format duplicates ({mode}): {len(matches)} match(es), {removed_word}={removed} elapsed={elapsed_ms}ms"]
    if key_only_count and not commit:
        lines.append(f"\u26a0 {key_only_count} key_only match(es) - review before explicit pair selection")
    if review_count:
        lines.append(f"\u26a0 {review_count} review-tier match(es) require explicit selection or dedup decide")
    lines.append(f"Selected pairs: {selected_count}")
    for item in matches[:50]:
        amount = int(item["amount_cents"]) / 100
        protections = item.get("protections") or []
        suffix = f" | protections={','.join(str(p) for p in protections)}" if protections else ""
        lines.append(
            (
                f"{item['date']} | {amount:.2f} | keep={item['keep_source']}:{item['keep_id']} "
                f"remove={item['remove_source']}:{item['remove_id']} | {item['match_type']} | tier={item.get('tier', '')}{suffix}"
            )
        )
    if len(matches) > 50:
        lines.append(f"... {len(matches) - 50} more")
    return "\n".join(lines)


def _build_same_source_cli_report(groups: list[SameSourceGroup]) -> str:
    if not groups:
        return "No same-source CSV duplicate candidates found"

    lines = ["=== Same-Source Duplicate Candidates ===", ""]
    for group in groups[:50]:
        account_label = group.institution_name.strip() or group.account_id
        if group.card_ending:
            account_label = f"{account_label} {group.card_ending}"
        amount = abs(group.amount_cents) / 100
        lines.append(
            f"[{group.suspicion.upper()}] {account_label} | {group.date} | ${amount:.2f} | "
            f"{group.count} rows ({group.excess} excess)"
        )
        if "possible_multi_passenger_travel" in group.review_flags:
            lines.append(
                "  Review note: possible multi-passenger travel; confirm duplicate import before deactivating."
            )
        for row in group.rows:
            label = "KEEP" if row.keep else "DUP "
            created_at = row.created_at or "unknown"
            row_amount = abs(row.amount_cents) / 100
            lines.append(
                f"  {label} {row.transaction_id}  {row.date}  ${row_amount:.2f}  "
                f"{row.description}  (created {created_at})"
            )
        lines.append("")
    if len(groups) > 50:
        lines.append(f"... {len(groups) - 50} more (use --format json for full output)")
    lines.append("To deactivate: dedup same-source --commit --ids <comma-separated-transaction-ids>")
    return "\n".join(lines).rstrip()


def _build_backfill_cli_report(report: dict[str, Any], *, commit: bool) -> str:
    mode = "commit" if commit else "dry-run"
    aliased = count_key("aliased", saved=commit)
    lines = [
        f"Alias backfill ({mode}): scanned={report['scanned']} "
        f"{aliased}={report[aliased]} unchanged={report['unchanged']} ambiguous={len(report['ambiguous'])}"
    ]
    for item in report["ambiguous"]:
        candidates = ", ".join(str(c["account_id"]) for c in item.get("candidates", []))
        lines.append(f"  {item['account_id']}: choose one of {candidates} (dedup create-alias)")
    return "\n".join(lines)


def _scrub_card_ending(card_ending: str | None) -> str | None:
    value = str(card_ending or "").strip()
    if value and re.fullmatch(r"\d{4}", value):
        return value
    return None


def _build_audit_cli_report(issues: list[dict[str, object]]) -> str:
    if not issues:
        return "Institution audit: no issues found"
    counts = Counter(str(item["type"]) for item in issues)
    pieces = [f"{key}={counts[key]}" for key in sorted(counts)]
    return f"Institution audit: {len(issues)} issue(s) ({', '.join(pieces)})"


def _account_description(row) -> dict[str, object]:
    return {
        "id": str(row["id"]),
        "institution_name": str(row["institution_name"] or ""),
        "account_name": str(row["account_name"] or ""),
        "account_type": str(row["account_type"] or ""),
        "card_ending": _scrub_card_ending(str(row["card_ending"] or "")),
        "plaid_account_id": str(row["plaid_account_id"] or "") or None,
        "is_active": int(row["is_active"] or 0),
    }


def _build_create_alias_cli_report(
    *,
    from_id: str,
    to_id: str,
    commit: bool,
    no_op: bool,
    replaced_canonical_id: str | None,
) -> str:
    mode = "commit" if commit else "dry-run"
    action = "noop"
    if not no_op and replaced_canonical_id:
        action = "replace"
    elif not no_op:
        action = "create"
    line = f"Create alias ({mode}): from={from_id} to={to_id} action={action}"
    if replaced_canonical_id:
        line += f" replaced={replaced_canonical_id}"
    return line


_REASON_PRIORITY: dict[str, int] = {
    "equivalent_institution_matching_card_ending": 0,
    "equivalent_institution_same_type": 0,
    "same_institution_and_type_missing_card_ending": 1,
    "similar_name_same_type": 2,
}


def _reason_sort_key(reason: str) -> tuple[int, str]:
    return (_REASON_PRIORITY.get(reason, 99), reason)


def _candidate_sort_key(candidate: dict[str, object]) -> tuple[int, str]:
    reasons = [str(item) for item in candidate.get("reasons", [])]
    best = min((_REASON_PRIORITY.get(reason, 99) for reason in reasons), default=99)
    return (best, str(candidate["plaid_account_id"]))


def _build_suggest_aliases_cli_report(suggestions: list[dict[str, object]]) -> str:
    if not suggestions:
        return "Alias suggestions: 0 unlinked hash account(s) with candidates"

    lines = [f"Alias suggestions: {len(suggestions)} unlinked hash account(s) with candidates", ""]
    for suggestion in suggestions:
        lines.append(
            "  "
            f"{suggestion['hash_account_id']} "
            f"({suggestion['institution_name']} / {suggestion['account_type']}) "
            f"[{suggestion['txn_count']} txns]"
        )
        for candidate in suggestion["candidates"]:
            card = candidate["card_ending"] or "none"
            reasons = ", ".join(candidate["reasons"])
            lines.append(
                "    "
                f"-> {candidate['plaid_account_id']} "
                f"({candidate['institution_name']} / {candidate['account_type']} / card={card}) "
                f"[{candidate['txn_count']} txns] reasons=[{reasons}]"
            )
    return "\n".join(lines)


def _build_detect_equivalences_cli_report(candidates: list[dict[str, object]]) -> str:
    if not candidates:
        return "Detected 0 candidate equivalence(s)"

    lines = [f"Detected {len(candidates)} candidate equivalence(s):"]
    for item in candidates:
        lines.append(
            "  "
            f"{item['institution_a']} <-> {item['institution_b']} "
            f"(card_ending={item['card_ending']}, overlap={item['overlap_count']} txns)"
        )
    lines.append("")
    lines.append("To apply, add entries to _INSTITUTION_EQUIVALENTS in finance_cli/importers/__init__.py")
    return "\n".join(lines)


def _is_existing_equivalence_pair(institution_a: str, institution_b: str) -> bool:
    a = str(institution_a or "").strip()
    b = str(institution_b or "").strip()
    if not a or not b:
        return False

    equivalents_a = {str(value) for value in _INSTITUTION_EQUIVALENTS.get(a, [])}
    equivalents_b = {str(value) for value in _INSTITUTION_EQUIVALENTS.get(b, [])}
    return (b in equivalents_a) or (a in equivalents_b)


def _count_transaction_overlap(
    conn,
    account_ids_a: list[str],
    account_ids_b: list[str],
) -> int:
    if not account_ids_a or not account_ids_b:
        return 0

    placeholders_a = ", ".join("?" for _ in account_ids_a)
    placeholders_b = ", ".join("?" for _ in account_ids_b)
    row = conn.execute(
        f"""
        SELECT COUNT(*) AS overlap_count
          FROM (
                SELECT t1.date, t1.amount_cents
                  FROM transactions t1
                 WHERE t1.is_active = 1
                   AND t1.account_id IN ({placeholders_a})
                   AND EXISTS (
                       SELECT 1
                         FROM transactions t2
                        WHERE t2.is_active = 1
                          AND t2.account_id IN ({placeholders_b})
                          AND t2.date = t1.date
                          AND t2.amount_cents = t1.amount_cents
                   )
                 GROUP BY t1.date, t1.amount_cents
               )
        """,
        (*account_ids_a, *account_ids_b),
    ).fetchone()
    return int(row["overlap_count"] if row else 0)


def _short_id(value: str) -> str:
    return value[:8]


def _enrich_key_only_matches(
    conn,
    key_only_matches: list[DedupMatch],
    *,
    chunk_size: int = 500,
) -> list[dict[str, object]]:
    if not key_only_matches:
        return []

    txn_ids = sorted({match.keep_id for match in key_only_matches} | {match.remove_id for match in key_only_matches})
    lookup: dict[str, dict[str, str]] = {}

    for start in range(0, len(txn_ids), chunk_size):
        chunk = txn_ids[start:start + chunk_size]
        placeholders = ", ".join("?" for _ in chunk)
        rows = conn.execute(
            f"""
            SELECT
                t.id,
                t.description,
                t.source,
                a.institution_name,
                a.account_name,
                a.account_type,
                a.card_ending
              FROM transactions t
              JOIN accounts a ON t.account_id = a.id
             WHERE t.id IN ({placeholders})
            """,
            tuple(chunk),
        ).fetchall()
        for row in rows:
            lookup[str(row["id"])] = {
                "id": str(row["id"]),
                "source": str(row["source"] or ""),
                "description": str(row["description"] or ""),
                "institution": str(row["institution_name"] or ""),
                "account": str(row["account_name"] or ""),
                "account_type": str(row["account_type"] or ""),
            }

    enriched: list[dict[str, object]] = []
    for match in key_only_matches:
        keep = lookup.get(match.keep_id)
        remove = lookup.get(match.remove_id)
        if not keep or not remove:
            logger.warning(
                "Skipping key-only review match due to missing transaction enrichment keep_id=%s remove_id=%s",
                match.keep_id,
                match.remove_id,
            )
            continue
        enriched.append(
            {
                "date": match.date,
                "amount_cents": int(match.amount_cents),
                "amount": f"{int(match.amount_cents) / 100:.2f}",
                "keep": keep,
                "remove": remove,
            }
        )

    return enriched


def _build_review_key_only_cli_report(
    matches: list[dict[str, object]],
    *,
    total_key_only: int,
    skipped: int,
    account_id: str | None,
    date_from: str | None,
    date_to: str | None,
) -> str:
    if total_key_only == 0:
        return "No key-only matches found"

    lines = [f"Key-only matches: {total_key_only} pending review"]
    if skipped:
        lines.append(f"Skipped {skipped} match(es) due to missing enrichment data")

    for idx, item in enumerate(matches[:50], start=1):
        keep = item["keep"]
        remove = item["remove"]
        lines.append("")
        lines.append(f"  #{idx}  {item['date']} | ${item['amount']}")
        lines.append(
            "      "
            f"KEEP   [{keep['source']}] "
            f"{keep['institution']} / {keep['account']}  ({_short_id(str(keep['id']))})"
        )
        lines.append(f"             {keep['description']}")
        lines.append(
            "      "
            f"REMOVE [{remove['source']}] "
            f"{remove['institution']} / {remove['account']}  ({_short_id(str(remove['id']))})"
        )
        lines.append(f"             {remove['description']}")

    if len(matches) > 50:
        lines.append("")
        lines.append(f"... {len(matches) - 50} more (use --format json for full output)")

    lines.append("")
    lines.append("To adjudicate: dedup review")
    lines.append('To apply: dedup decide --pairs decisions.json --commit --reason "reviewed duplicate pairs"')
    return "\n".join(lines)


def handle_same_source(args, conn) -> dict[str, Any]:
    ids_csv = str(getattr(args, "ids", "") or "").strip()
    ids_file = getattr(args, "ids_file", None)
    if args.commit and not (ids_csv or ids_file):
        raise ValueError("--commit requires --ids or --ids-file")
    if (ids_csv or ids_file) and not args.commit:
        selector_flag = "--ids-file" if ids_file else "--ids"
        raise ValueError(f"{selector_flag} requires --commit")

    groups = find_same_source_duplicates(
        conn,
        account_id=args.account_id,
        min_amount_cents=args.min_amount,
    )

    if args.commit:
        raw_tokens = [token.strip() for token in ids_csv.split(",")] if ids_csv else []
        if ids_csv and any(not token for token in raw_tokens):
            raise ValueError("--ids cannot contain empty transaction ids")
        if ids_file:
            from .txn import _read_ids_file

            raw_tokens.extend(_read_ids_file(ids_file))
        requested_ids = list(dict.fromkeys(raw_tokens))
        candidate_ids = {
            row.transaction_id
            for group in groups
            for row in group.rows
        }
        backup_path = str(backup_database(conn=conn))
        deactivated, rejected = apply_same_source_dedup(
            conn,
            requested_ids,
            candidate_ids,
            groups,
        )
        rejected_payload = [
            {"id": txn_id, "reason": reason}
            for txn_id, reason in rejected
        ]
        cli_lines = [f"Deactivated {deactivated} rows. Rejected: {len(rejected)}"]
        for txn_id, reason in rejected[:50]:
            cli_lines.append(f"{txn_id}: {reason}")
        if len(rejected) > 50:
            cli_lines.append(f"... {len(rejected) - 50} more rejected ids")
        return {
            "data": {
                "deactivated": deactivated,
                "rejected": rejected_payload,
                "backup_path": backup_path,
                "dry_run": False,
                "account_id": args.account_id,
                "min_amount": args.min_amount,
            },
            "summary": {
                "deactivated": deactivated,
                "rejected_count": len(rejected),
            },
            "cli_report": "\n".join(cli_lines),
        }

    total_excess = sum(group.excess for group in groups)
    return {
        "data": {
            "groups": [group.as_dict() for group in groups],
            "total_groups": len(groups),
            "total_excess": total_excess,
            "dry_run": True,
            "account_id": args.account_id,
            "min_amount": args.min_amount,
        },
        "summary": {
            "total_groups": len(groups),
            "total_excess_rows": total_excess,
        },
        "cli_report": _build_same_source_cli_report(groups),
    }


def _read_pairs_file(path: str) -> list[dict[str, Any]]:
    try:
        payload = json.loads(Path(path).read_text())
    except (OSError, ValueError) as exc:
        raise ValueError(f"cannot read pairs file: {exc}") from exc
    if not isinstance(payload, list) or any(not isinstance(item, dict) for item in payload):
        raise ValueError("pairs file must contain a JSON list of objects")
    return payload


def handle_cross_format(args, conn) -> dict[str, Any]:
    explain = bool(getattr(args, "explain", False))
    commit = bool(getattr(args, "commit", False))
    tiers = {
        tier.strip() for value in (getattr(args, "tier", None) or ["auto,likely"])
        for tier in value.split(",")
    }
    if not tiers or not tiers <= {"auto", "likely"}:
        raise ValueError("--tier must be auto or likely")
    report = find_cross_format_duplicates(
        conn, account_id=getattr(args, "account_id", None),
        date_from=getattr(args, "date_from", None), date_to=getattr(args, "date_to", None),
    )
    requested = _read_pairs_file(args.pairs) if getattr(args, "pairs", None) else []
    for raw in getattr(args, "pair", None) or []:
        parts = raw.split(":")
        if len(parts) != 2 or not all(part.strip() for part in parts):
            raise ValueError("--pair must be KEEP:REMOVE")
        requested.append({"keep_id": parts[0].strip(), "remove_id": parts[1].strip()})
    explicit = bool(getattr(args, "pairs", None) or getattr(args, "pair", None))
    candidates = {tuple(sorted((match.keep_id, match.remove_id))): match for match in report.matches}
    if explicit:
        selected = []
        for item in requested:
            pair = (str(item.get("keep_id") or ""), str(item.get("remove_id") or ""))
            key = tuple(sorted(pair))
            if key not in candidates:
                raise ValueError(f"selected pair {pair!r} is not a proposed cross-format pair")
            match = candidates[key]
            if pair != (match.keep_id, match.remove_id):
                match = replace(match, keep_id=pair[0], remove_id=pair[1], sources=match.sources[::-1])
            if any(protection in ("split_family", "transfer_link") for protection in match.protections):
                raise ValueError("selected pair has structural protections; cannot deduplicate")
            selected.append(match)
    else:
        selected = [
            match for match in report.matches
            if match.tier in tiers and match.match_type != "key_only" and not match.protections
        ]
    expected = getattr(args, "expect_pairs", None)
    if expected is not None and expected != len(selected):
        raise ValueError(f"expected {expected} pairs, got {len(selected)}; re-run preview")
    result = decide_dedup_pairs(
        conn,
        [{"keep_id": match.keep_id, "remove_id": match.remove_id, "decision": "duplicate"} for match in selected],
        commit=commit, reason=getattr(args, "reason", None), expect_plan=getattr(args, "expect_plan", None),
    )
    key_only_count = sum(match.match_type == "key_only" for match in report.matches)
    tier_counts = dict(Counter(match.tier for match in report.matches))
    data = {**report.as_dict(), **result, "selected_pair_count": len(selected),
            "account_id": getattr(args, "account_id", None), "date_from": getattr(args, "date_from", None),
            "date_to": getattr(args, "date_to", None), "explain": explain, "tier_counts": tier_counts}
    data["selected_pairs"] = [match.as_dict() for match in selected]
    if not commit:
        command = ["finance_cli", "dedup", "cross-format"]
        for flag, value in (("--account-id", getattr(args, "account_id", None)),
                            ("--from", getattr(args, "date_from", None)),
                            ("--to", getattr(args, "date_to", None)),
                            ("--pairs", getattr(args, "pairs", None))):
            if value:
                command.extend((flag, str(value)))
        for pair in getattr(args, "pair", None) or []:
            command.extend(("--pair", pair))
        command.extend(("--tier", ",".join(sorted(tiers)), "--expect-pairs", str(len(selected))))
        if getattr(args, "reason", None):
            command.extend(("--commit", "--reason", args.reason, "--expect-plan", result["plan_hash"]))
        else:
            command.extend(("--reason", "reviewed duplicate pairs"))
        data["next"] = shlex.join(command)
    removed_key = count_key("removed", saved=commit)
    return {
        "data": data,
        "summary": {"total_matches": len(report.matches),
                    count_key("total_removed", saved=commit): result[removed_key],
                    "key_only_count": key_only_count, "tier_counts": tier_counts},
        "cli_report": _build_cli_report(
            data["matches"], commit=commit, removed=result[removed_key],
            selected_count=len(selected), elapsed_ms=int(report.elapsed_ms),
        ),
    }


def handle_review(args, conn) -> dict[str, Any]:
    data = review_dedup_pairs(conn, account_id=getattr(args, "account_id", None), year=getattr(args, "year", None))
    return {"data": data, "summary": {"pair_count": data["pair_count"]}}


def handle_decide(args, conn) -> dict[str, Any]:
    data = decide_dedup_pairs(
        conn, _read_pairs_file(args.pairs), commit=bool(getattr(args, "commit", False)),
        reason=getattr(args, "reason", None), expect_plan=getattr(args, "expect_plan", None),
    )
    if data["dry_run"]:
        command = ["finance_cli", "dedup", "decide", "--pairs", args.pairs,
                   "--reason", getattr(args, "reason", None) or "reviewed duplicate pairs"]
        if getattr(args, "reason", None):
            command.extend(("--commit", "--expect-plan", data["plan_hash"]))
        data["next"] = shlex.join(command)
    removed_key = count_key("removed", saved=not data["dry_run"])
    return {"data": data, "summary": {"pair_count": data["pair_count"], removed_key: data[removed_key]}}


def handle_config_show(args, conn) -> dict[str, Any]:
    _ = args
    config = load_dedup_config(conn)
    return {
        "data": {"config": config, "dry_run": True},
        "summary": {"date_lag_days": config.get("date_lag_days"), "min_desc_chars": config.get("min_desc_chars")},
        "cli_report": f"Dedup config: date_lag_days={config.get('date_lag_days')} min_desc_chars={config.get('min_desc_chars')} review_amount_only_lag_days={config.get('review_amount_only_lag_days')} per_account={config.get('per_account')}",
    }


# Aliases for external callers that use dedup-prefixed names
handle_dedup_config_show = handle_config_show


def handle_config_set(args, conn) -> dict[str, Any]:
    result = set_dedup_config(
        conn,
        date_lag_days=getattr(args, "date_lag_days", None),
        min_desc_chars=getattr(args, "min_desc_chars", None),
        review_amount_only_lag_days=getattr(args, "review_amount_only_lag_days", None),
        account_id=getattr(args, "account_id", None),
        commit=bool(getattr(args, "commit", False)),
        reason=getattr(args, "reason", None),
        expect_plan=getattr(args, "expect_plan", None),
    )
    data = dict(result)
    if "config" not in data:
        data["config"] = load_dedup_config(conn)
    mode = "commit" if not data.get("dry_run") else "dry-run"
    return {
        "data": data,
        "summary": {"would_change": data.get("would_change"), "dry_run": data.get("dry_run")},
        "cli_report": f"Dedup config set ({mode}): would_change={data.get('would_change')} plan_hash={data.get('plan_hash')}",
    }


handle_dedup_config_set = handle_config_set


def handle_overlay(args, conn) -> dict[str, Any]:
    account_id = str(getattr(args, "account_id", "") or "")
    year = getattr(args, "year", None)
    result = compute_source_overlay(conn, account_id=account_id, year=int(year) if year is not None else None)
    lines = [f"Source overlay for {account_id}" + (f" year={year}" if year is not None else "")]
    for src, w in sorted((result.get("sources") or {}).items()):
        lines.append(f"{src}: {w['min_date']}..{w['max_date']} count={w['count']}")
    for pair in result.get("overlaps") or []:
        lines.append(f"{pair['a']} x {pair['b']}: {pair['from']}..{pair['to']} paired={pair['paired']} unpaired_a={len(pair['unpaired_a'])} unpaired_b={len(pair['unpaired_b'])}")
    return {
        "data": result,
        "summary": {"sources": len(result.get("sources") or {}), "overlaps": len(result.get("overlaps") or [])},
        "cli_report": "\n".join(lines),
    }


handle_dedup_overlay = handle_overlay


def handle_review_key_only(args, conn) -> dict[str, Any]:
    report = find_cross_format_duplicates(
        conn,
        account_id=args.account_id,
        date_from=args.date_from,
        date_to=args.date_to,
    )
    key_only_matches = [match for match in report.matches if match.match_type == "key_only"]
    total_key_only = len(key_only_matches)
    matches = _enrich_key_only_matches(conn, key_only_matches)
    skipped = total_key_only - len(matches)

    data = {
        "total_key_only": total_key_only,
        "matches": matches,
        "filters": {
            "account_id": args.account_id,
            "date_from": args.date_from,
            "date_to": args.date_to,
        },
        "skipped": skipped,
    }
    return {
        "data": data,
        "summary": {
            "total_key_only": total_key_only,
            "skipped": skipped,
        },
        "cli_report": _build_review_key_only_cli_report(
            matches,
            total_key_only=total_key_only,
            skipped=skipped,
            account_id=args.account_id,
            date_from=args.date_from,
            date_to=args.date_to,
        ),
    }


def handle_backfill_aliases(args, conn) -> dict[str, Any]:
    raw = backfill_account_aliases(conn, dry_run=not args.commit)
    if args.commit:
        conn.commit()

    aliased = raw.pop("aliased")
    report = {**raw, **write_counts(saved=bool(args.commit), aliased=aliased)}
    data = {
        **report,
        "dry_run": not args.commit,
    }
    return {
        "data": data,
        "summary": {
            "total_scanned": report["scanned"],
            count_key("total_aliased", saved=bool(args.commit)): aliased,
            "total_ambiguous": len(report["ambiguous"]),
        },
        "cli_report": _build_backfill_cli_report(report, commit=args.commit),
    }


def handle_create_alias(args, conn) -> dict[str, Any]:
    from_id = str(args.from_id or "").strip()
    to_id = str(args.to_id or "").strip()
    if from_id == to_id:
        raise ValueError("--from and --to must be different account IDs")

    from_row = conn.execute(
        """
        SELECT id, institution_name, account_name, account_type, card_ending, plaid_account_id, is_active
          FROM accounts
         WHERE id = ?
        """,
        (from_id,),
    ).fetchone()
    if not from_row:
        raise ValueError(f"Source account '{from_id}' not found")

    to_row = conn.execute(
        """
        SELECT id, institution_name, account_name, account_type, card_ending, plaid_account_id, is_active
          FROM accounts
         WHERE id = ?
        """,
        (to_id,),
    ).fetchone()
    if not to_row:
        raise ValueError(f"Target account '{to_id}' not found")

    if from_row["plaid_account_id"]:
        raise ValueError(f"Source account '{from_id}' must be a hash account (plaid_account_id must be NULL)")
    if not to_row["plaid_account_id"]:
        raise ValueError(f"Target account '{to_id}' must be a Plaid account (plaid_account_id is required)")
    if int(to_row["is_active"] or 0) != 1:
        raise ValueError(f"Target account '{to_id}' is inactive")

    existing_alias = conn.execute(
        """
        SELECT canonical_id
          FROM account_aliases
         WHERE hash_account_id = ?
        """,
        (from_id,),
    ).fetchone()
    existing_canonical_id = str(existing_alias["canonical_id"]) if existing_alias else None
    no_op = existing_canonical_id == to_id

    replaced_alias: dict[str, object] | None = None
    if existing_canonical_id and existing_canonical_id != to_id:
        replaced_row = conn.execute(
            """
            SELECT id, institution_name, account_name, account_type, card_ending, plaid_account_id, is_active
              FROM accounts
             WHERE id = ?
            """,
            (existing_canonical_id,),
        ).fetchone()
        replaced_alias = {
            "canonical_id": existing_canonical_id,
            "canonical_account": _account_description(replaced_row) if replaced_row else None,
        }

    if args.commit and not no_op:
        upsert_account_alias(conn, hash_account_id=from_id, canonical_id=to_id)
        conn.commit()

    data = {
        "from_account": _account_description(from_row),
        "to_account": _account_description(to_row),
        "existing_alias_canonical_id": existing_canonical_id,
        "replaced_alias": replaced_alias,
        "no_op": no_op,
        "dry_run": not args.commit,
    }
    return {
        "data": data,
        "summary": {
            **write_counts(saved=bool(args.commit), alias_changed=int(not no_op)),
            "noop": int(no_op),
        },
        "cli_report": _build_create_alias_cli_report(
            from_id=from_id,
            to_id=to_id,
            commit=args.commit,
            no_op=no_op,
            replaced_canonical_id=existing_canonical_id if existing_canonical_id != to_id else None,
        ),
    }


def handle_suggest_aliases(args, conn) -> dict[str, Any]:
    _ = args
    account_rows = conn.execute(
        """
        SELECT id, institution_name, account_name, account_type, card_ending, plaid_account_id, is_active
          FROM accounts
         WHERE is_active = 1
        """
    ).fetchall()
    alias_rows = conn.execute("SELECT hash_account_id, canonical_id FROM account_aliases").fetchall()
    alias_by_hash = {str(row["hash_account_id"]): str(row["canonical_id"]) for row in alias_rows}
    txn_count_rows = conn.execute(
        """
        SELECT account_id, COUNT(*) AS txn_count
          FROM transactions
         WHERE is_active = 1
         GROUP BY account_id
        """
    ).fetchall()
    txn_count_by_account = {str(row["account_id"]): int(row["txn_count"]) for row in txn_count_rows}

    plaid_accounts = [row for row in account_rows if row["plaid_account_id"]]
    hash_accounts = [
        row
        for row in account_rows
        if not row["plaid_account_id"]
        and str(row["id"]) not in alias_by_hash
        and txn_count_by_account.get(str(row["id"]), 0) > 0
    ]

    suggestions: list[dict[str, object]] = []
    for hash_row in hash_accounts:
        hash_id = str(hash_row["id"])
        hash_type = str(hash_row["account_type"] or "")
        hash_card_ending = _scrub_card_ending(str(hash_row["card_ending"] or ""))
        hash_canonical = canonicalize(str(hash_row["institution_name"] or ""))
        equivalent_names = set(_INSTITUTION_EQUIVALENTS.get(hash_canonical, []))
        hash_missing_card_ending = hash_card_ending is None

        candidates: list[dict[str, object]] = []
        for plaid_row in plaid_accounts:
            if hash_type != str(plaid_row["account_type"] or ""):
                continue

            plaid_id = str(plaid_row["id"])
            plaid_card_ending = _scrub_card_ending(str(plaid_row["card_ending"] or ""))
            plaid_canonical = canonicalize(str(plaid_row["institution_name"] or ""))

            reasons: set[str] = set()
            if plaid_canonical in equivalent_names:
                if hash_card_ending and plaid_card_ending and hash_card_ending == plaid_card_ending:
                    reasons.add("equivalent_institution_matching_card_ending")
                elif hash_missing_card_ending:
                    reasons.add("equivalent_institution_same_type")

            if hash_missing_card_ending and hash_canonical == plaid_canonical:
                reasons.add("same_institution_and_type_missing_card_ending")

            if hash_missing_card_ending and hash_canonical != plaid_canonical and similar_names(hash_canonical, plaid_canonical):
                reasons.add("similar_name_same_type")

            if not reasons:
                continue

            candidates.append(
                {
                    "plaid_account_id": plaid_id,
                    "institution_name": plaid_canonical,
                    "account_type": str(plaid_row["account_type"] or ""),
                    "card_ending": plaid_card_ending,
                    "txn_count": txn_count_by_account.get(plaid_id, 0),
                    "reasons": sorted(reasons, key=_reason_sort_key),
                }
            )

        if not candidates:
            continue

        candidates.sort(key=_candidate_sort_key)
        suggestions.append(
            {
                "hash_account_id": hash_id,
                "institution_name": hash_canonical,
                "account_type": hash_type,
                "card_ending": hash_card_ending,
                "txn_count": txn_count_by_account.get(hash_id, 0),
                "candidates": candidates,
            }
        )

    suggestions.sort(
        key=lambda item: (
            str(item["institution_name"]),
            str(item["account_type"]),
            str(item["hash_account_id"]),
        )
    )

    data = {
        "scanned_hash_accounts": len(hash_accounts),
        "suggestions": suggestions,
    }
    return {
        "data": data,
        "summary": {
            "scanned_hash_accounts": len(hash_accounts),
            "suggested_hash_accounts": len(suggestions),
        },
        "cli_report": _build_suggest_aliases_cli_report(suggestions),
    }


def handle_detect_equivalences(args, conn) -> dict[str, Any]:
    min_overlap = int(args.min_overlap)
    if min_overlap < 1:
        raise ValueError("--min-overlap must be >= 1")

    rows = conn.execute(
        """
        SELECT id, institution_name, card_ending
          FROM accounts
         WHERE is_active = 1
           AND card_ending IS NOT NULL
        """
    ).fetchall()

    institutions_by_card_ending: dict[str, dict[str, set[str]]] = {}
    for row in rows:
        card_ending = _scrub_card_ending(str(row["card_ending"] or ""))
        if not card_ending:
            continue

        institution_name = canonicalize(str(row["institution_name"] or ""))
        account_id = str(row["id"])
        per_card = institutions_by_card_ending.setdefault(card_ending, {})
        per_card.setdefault(institution_name, set()).add(account_id)

    candidates: list[dict[str, object]] = []
    for card_ending in sorted(institutions_by_card_ending):
        institutions = institutions_by_card_ending[card_ending]
        if len(institutions) < 2:
            continue

        for institution_a, institution_b in combinations(sorted(institutions), 2):
            if _is_existing_equivalence_pair(institution_a, institution_b):
                continue

            overlap_count = _count_transaction_overlap(
                conn,
                sorted(institutions[institution_a]),
                sorted(institutions[institution_b]),
            )
            if overlap_count < min_overlap:
                continue

            candidates.append(
                {
                    "institution_a": institution_a,
                    "institution_b": institution_b,
                    "card_ending": card_ending,
                    "overlap_count": overlap_count,
                    "account_ids_a": sorted(institutions[institution_a]),
                    "account_ids_b": sorted(institutions[institution_b]),
                }
            )

    candidates.sort(
        key=lambda item: (
            -int(item["overlap_count"]),
            str(item["institution_a"]),
            str(item["institution_b"]),
            str(item["card_ending"]),
        )
    )
    data = {
        "min_overlap": min_overlap,
        "scanned_card_endings": len(institutions_by_card_ending),
        "candidates": candidates,
    }
    return {
        "data": data,
        "summary": {
            "candidate_count": len(candidates),
            "scanned_card_endings": len(institutions_by_card_ending),
        },
        "cli_report": _build_detect_equivalences_cli_report(candidates),
    }


def handle_audit_names(args, conn) -> dict[str, Any]:
    _ = args
    issues: list[dict[str, object]] = []

    account_rows = conn.execute(
        """
        SELECT id, institution_name, account_name, account_type, card_ending, plaid_account_id, is_active
          FROM accounts
         WHERE is_active = 1
        """
    ).fetchall()
    alias_rows = conn.execute("SELECT hash_account_id, canonical_id FROM account_aliases").fetchall()
    alias_by_hash = {str(row["hash_account_id"]): str(row["canonical_id"]) for row in alias_rows}

    for row in account_rows:
        institution_name = str(row["institution_name"] or "").strip()
        if is_known(institution_name):
            continue
        issues.append(
            {
                "type": "unmapped_name",
                "account_id": str(row["id"]),
                "institution_name": institution_name,
                "plaid_linked": bool(row["plaid_account_id"]),
            }
        )

    plaid_item_rows = conn.execute(
        """
        SELECT plaid_item_id, institution_name, status
          FROM plaid_items
        """
    ).fetchall()
    for row in plaid_item_rows:
        institution_name = str(row["institution_name"] or "").strip()
        if is_known(institution_name):
            continue
        issues.append(
            {
                "type": "unmapped_plaid_item",
                "plaid_item_id": str(row["plaid_item_id"]),
                "institution_name": institution_name,
                "status": str(row["status"] or ""),
            }
        )

    hash_accounts = [row for row in account_rows if not row["plaid_account_id"]]
    plaid_accounts = [row for row in account_rows if row["plaid_account_id"]]
    for hash_row in hash_accounts:
        hash_id = str(hash_row["id"])
        hash_canonical = canonicalize(str(hash_row["institution_name"] or ""))
        for plaid_row in plaid_accounts:
            plaid_id = str(plaid_row["id"])
            if alias_by_hash.get(hash_id) == plaid_id:
                continue
            plaid_canonical = canonicalize(str(plaid_row["institution_name"] or ""))
            if hash_canonical == plaid_canonical:
                continue
            if not similar_names(hash_canonical, plaid_canonical):
                continue
            issues.append(
                {
                    "type": "similar_unaliased",
                    "hash_account_id": hash_id,
                    "plaid_account_id": plaid_id,
                    "hash_institution_name": str(hash_row["institution_name"] or ""),
                    "plaid_institution_name": str(plaid_row["institution_name"] or ""),
                    "hash_canonical_name": hash_canonical,
                    "plaid_canonical_name": plaid_canonical,
                }
            )

    for hash_row in hash_accounts:
        hash_id = str(hash_row["id"])
        canonical_name = canonicalize(str(hash_row["institution_name"] or ""))
        equivalent_names = _INSTITUTION_EQUIVALENTS.get(canonical_name, [])
        card_ending = _scrub_card_ending(str(hash_row["card_ending"] or ""))
        if not equivalent_names or not card_ending:
            continue
        for plaid_row in plaid_accounts:
            plaid_id = str(plaid_row["id"])
            if alias_by_hash.get(hash_id) == plaid_id:
                continue
            plaid_canonical = canonicalize(str(plaid_row["institution_name"] or ""))
            plaid_card = _scrub_card_ending(str(plaid_row["card_ending"] or ""))
            if plaid_canonical not in equivalent_names or plaid_card != card_ending:
                continue
            issues.append(
                {
                    "type": "equivalence_gap",
                    "hash_account_id": hash_id,
                    "plaid_account_id": plaid_id,
                    "institution_name": canonical_name,
                    "equivalent_institution_name": plaid_canonical,
                    "card_ending": card_ending,
                }
            )

    orphan_rows = conn.execute(
        """
        SELECT a.id, a.institution_name, a.account_name, a.plaid_account_id
          FROM accounts a
         WHERE a.is_active = 1
           AND NOT EXISTS (
               SELECT 1
                 FROM transactions t
                WHERE t.account_id = a.id
                  AND t.is_active = 1
           )
        """
    ).fetchall()
    for row in orphan_rows:
        issues.append(
            {
                "type": "orphaned_account",
                "account_id": str(row["id"]),
                "institution_name": str(row["institution_name"] or ""),
                "account_name": str(row["account_name"] or ""),
                "plaid_linked": bool(row["plaid_account_id"]),
            }
        )

    by_type = Counter(str(item["type"]) for item in issues)
    summary = {
        "total_issues": len(issues),
        "by_type": {key: by_type[key] for key in sorted(by_type)},
    }
    return {
        "data": {
            "issues": issues,
        },
        "summary": summary,
        "cli_report": _build_audit_cli_report(issues),
    }
