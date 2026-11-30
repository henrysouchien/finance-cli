"""Read-only aggregation of the owning tax and ledger readiness checks."""
from __future__ import annotations

import json
import re
import shlex
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from . import tax_adjustments, tax_bridge, tax_doc_reconcile, tax_intake
from . import tax_payments, tax_prior_year, tax_profile, tax_sources
from .advisory.tax_tables import UnsupportedTaxYear, default_prep_year
from .commands import ledger_cmd
from .commands.common import attach_explain


def _context(conn, year: int) -> dict[str, Any]:
    path = None
    for row in conn.execute("PRAGMA database_list").fetchall():
        if row[1] == "main":
            path = str(Path(row[2]).expanduser().resolve()) if row[2] else ":memory:"
            break
    rows = int(conn.execute(
        "SELECT COUNT(*) FROM transactions WHERE is_active = 1 AND date >= ? AND date < ?",
        (f"{year}-01-01", f"{year + 1}-01-01"),
    ).fetchone()[0])
    return {"db_path": path, "rows": rows, "txn_rows_in_year": rows, "inputs": {}}


def _owned_elsewhere(item: dict[str, Any], emitted: set[str]) -> bool:
    """True when an owner-specific readiness blocker above already reports this export blocker."""
    identifier = item["id"]
    detail = item.get("detail")
    if f"ledger:{identifier}" in emitted or f"payment:{item.get('payment_id')}" in emitted:
        return True
    if identifier.startswith("document_missing_") and isinstance(detail, dict):
        return f"document:{detail['issuer_key']}:{detail['doc_type']}:{detail.get('account_id') or ''}" in emitted
    if identifier.startswith("entry_not_ready_carryforward.") and isinstance(detail, dict):
        key = detail["entry_key"]
        return any(key.endswith("." + re.sub(r"[^A-Za-z0-9._-]", "_", value[len("carryforward:"):]))
                   for value in emitted if value.startswith("carryforward:"))
    if identifier.startswith(("entry_not_ready_election.", "election_unanswered_elections.")):
        suffix = identifier.split(".", 1)[1]
        return any(re.sub(r"[^A-Za-z0-9._-]", "_", value[len("profile:elections."):]) == suffix
                   for value in emitted if value.startswith("profile:elections."))
    return False


def _runnable(command: str, year: int) -> str:
    """Readiness commands are runnable as written: no `<placeholder>` arguments.

    Export blockers carry fill-in templates for the freeze markdown. Readiness
    drops the write flags (the bare command previews) and swaps value-taking
    `profile set` templates for the matching `profile get`.
    """
    if not command.startswith("finance_cli "):
        command = "finance_cli " + command
    command = command.replace(" --commit --reason '<reason>'", "")
    match = re.match(r"finance_cli tax profile set --year (\d+) --fact-key (\S+) --value '<[^']*>'", command)
    if match:
        return f"finance_cli tax profile get --year {match.group(1)} --fact-key {match.group(2)}"
    if "<" in command:
        return f"finance_cli tax readiness --year {year}"
    return command


def aggregate_readiness(conn, year: int, *, explain: bool = False,
                        today: date | None = None) -> dict[str, Any]:
    """Collect domain findings without reimplementing their inclusion/freshness rules.

    Optional, unavailable inputs are explicitly not_evaluable, not a clean bill
    of health. Missing filing snapshots are normal before the first freeze.
    """
    from .commands.tax_cmd import verify_tax_year

    context = _context(conn, year)
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table'"
    ).fetchall()}
    inputs = context["inputs"]
    blockers: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []
    args = SimpleNamespace(year=year)

    def available(domain, required, *functions):
        ok = set(required) <= tables and all(callable(function) for function in functions)
        inputs[domain] = "evaluated" if ok else "not_evaluable"
        return ok

    def add(identifier, kind, detail, command, *, owner="user", row_ids=()):
        blockers.append({
            "id": str(identifier), "kind": kind, "severity": "block", "owner": owner,
            "detail": detail, "next_command": command,
            "row_ids": sorted({str(value) for value in row_ids if value is not None}),
        })

    inputs["tables"] = "evaluated"
    freshness = verify_tax_year(year, today=today)
    for issue in freshness["issues"]:
        add(f"tables:{issue['key']}:{issue['kind']}", f"tables_{issue['kind']}",
            issue["detail"], f"finance_cli tax tables verify --year {year}", owner="agent")

    if available("profile", ("tax_profile",), getattr(tax_intake, "next_questions", None),
                 getattr(tax_profile, "list_facts", None)):
        pending = tax_intake.next_questions(conn, year)
        facts = tax_profile.list_facts(conn, year)
        for item in pending["pending"]:
            if item.get("status") == "needs_reconfirm":
                continue
            key = item["fact_key"]
            add(f"profile:{key}", "profile_unanswered", f"Required intake fact {key} is unanswered.",
                f"finance_cli tax intake next --year {year} --section {shlex.quote(item['section'])}")
        for fact in facts:
            if fact["status"] == "needs_reconfirm":
                key = fact["fact_key"]
                add(f"profile:{key}", "profile_needs_reconfirm", f"Profile fact {key} needs reconfirmation.",
                    f"finance_cli tax profile get --year {year} --fact-key {shlex.quote(key)}",
                    row_ids=(fact["id"],))
        additional = pending["remaining"] - len(pending["pending"])
        if additional > 0:
            add("profile:remaining", "profile_unanswered",
                f"{additional} more applicable intake facts need answers or reconfirmation.",
                f"finance_cli tax intake next --year {year}")

    if available("sources", ("tax_sources", "tax_source_accounts", "tax_source_evidence", "tax_source_candidates"),
                 getattr(tax_sources, "handle_sources_status", None)):
        sources = tax_sources.handle_sources_status(args, conn)["data"]
        for source in sources["sources"]:
            if source.get("rollup") == "not_applicable":
                continue
            for family, cells in (("month", source["matrix"]), ("form", source["expected_forms"])):
                for period, state in cells.items():
                    state_kind = "blocked" if state.startswith("blocked") else state
                    if state_kind in {"unknown", "requested", "blocked"}:
                        add(f"source:{source['id']}:{family}:{period}", f"source_cell_{state_kind}",
                            f"{source['institution']} {period}: {state}.",
                            f"finance_cli tax sources status --year {year}", owner="agent",
                            row_ids=(source["id"],))
        for candidate in sources["forgotten_candidates"]:
            evidence = candidate.get("evidence", {})
            add(f"candidate:{candidate['id']}", "source_candidate",
                f"Open source candidate: {candidate['institution_hint']}.",
                f"finance_cli tax sources candidates --year {year}", owner="agent",
                row_ids=(candidate["id"], *evidence.get("txn_ids", ()), *evidence.get("account_ids", ())))
        for index, item in enumerate(sources["connection_health"]):
            if not item.get("plaid_item") or not (
                item.get("status") != "active" or "consent_expired" in item.get("reasons", ())
            ):
                continue
            identity = item.get("plaid_item") or ",".join(item.get("account_ids", ())) or str(index)
            add(f"connection:{identity}", "dead_plaid_item",
                f"{item['institution']}: {', '.join(item.get('reasons', ())) or item['status']}.",
                f"finance_cli tax sources status --year {year}",
                row_ids=(item.get("plaid_item"), *item.get("account_ids", ())))
        for warning in sources.get("warnings", ()):
            if warning == "artifact_unresolved":
                warnings.append({"kind": "artifact_unresolved", "detail":
                    "Source evidence references an artifact hash not present in the artifact index."})

    if available("ledger", ("transactions", "accounts", "transfer_links", "vendor_memory", "rulings",
                            "contractors", "mileage_log", "tax_profile", "tax_sources",
                            "tax_source_accounts", "tax_source_evidence"),
                 getattr(ledger_cmd, "compute_ledger_health", None)):
        health = ledger_cmd.compute_ledger_health(conn, year)
        for item in health["blockers"]:
            add(f"ledger:{item['id']}", f"ledger_{item['id']}",
                f"Ledger health {item['id']}: {item['count']} unresolved item(s).",
                item["next"], owner="agent", row_ids=item.get("sample_ids", ()))
        for item in health.get("warnings", ()):
            warnings.append({"kind": f"ledger_{item['id']}",
                             "detail": f"Ledger health {item['id']}: {item['count']} item(s)."})

    if available("payments", ("tax_payments",), getattr(tax_payments, "list_live_payments", None),
                 getattr(tax_payments, "compute_included_in_filing", None),
                 getattr(tax_payments, "payment_readiness_blockers", None)):
        prefills = {item["payment_id"]: item
                    for item in tax_payments.payment_readiness_blockers(conn, year)}
        for payment in tax_payments.list_live_payments(conn, year):
            if payment["excluded"] or tax_payments.compute_included_in_filing(payment):
                continue
            finding = prefills.get(payment["id"], {})
            add(f"payment:{payment['id']}", finding.get("kind", "unverified_payment"),
                finding.get("detail", f"{payment['jurisdiction']} payment is not included in filing: verification or designation is incomplete."),
                f"finance_cli tax payments list --year {year}",
                row_ids=(payment["id"], payment.get("txn_id")))

    if available("documents", ("tax_documents", "tax_sources", "tax_source_accounts", "tax_profile", "settings"),
                 getattr(tax_doc_reconcile, "expected", None)):
        for item in tax_doc_reconcile.expected(args, conn)["data"]["expectations"]:
            if item["status"] != "missing":
                continue
            identity = f"{item['issuer_key']}:{item['doc_type']}:{item.get('account_id') or ''}"
            add(f"document:{identity}", "missing_expected_document",
                f"Expected {item['doc_type']} from {item['issuer_key']} is missing.",
                f"finance_cli tax doc expected --year {year}", owner="agent",
                row_ids=(item.get("source_id"), item.get("account_id"), *item.get("document_ids", ())))

    if available("carryforwards", ("carryforwards",), getattr(tax_prior_year, "list_live_carryforwards", None),
                 getattr(tax_prior_year, "compute_included_in_filing", None)):
        for item in tax_prior_year.list_live_carryforwards(conn, year):
            if tax_prior_year.compute_included_in_filing(item):
                continue
            add(f"carryforward:{item['id']}", "carryforward_not_ready",
                f"{item['item']} carryforward has evidence_class={item['evidence_class']} and confirmed={bool(item['confirmed'])}.",
                f"finance_cli tax carryforwards list --year {year}", row_ids=(item["id"],))

    if available("adjustments", ("tax_adjustments",), getattr(tax_adjustments, "adjustment_warnings", None)):
        for item in tax_adjustments.adjustment_warnings(conn, year):
            add(f"adjustment:{item['adjustment_id']}", item["kind"], item["detail"],
                f"finance_cli tax adjustments list --year {year}", row_ids=(item["adjustment_id"],))

    exporter = getattr(tax_bridge, "build_filing_export", None)
    exported = None
    if available("filing_export", (), exporter) and all(
        inputs[domain] == "evaluated"
        for domain in ("profile", "sources", "ledger", "payments", "documents", "carryforwards", "adjustments")
    ):
        try:
            exported = exporter(conn, year)["blockers"]
        except UnsupportedTaxYear:
            # The tables check above already reports the unshipped year as a blocker.
            exported = None
    if exported is None:
        inputs["filing_export"] = "not_evaluable"
    else:
        emitted = {item["id"] for item in blockers}
        for item in exported:
            if _owned_elsewhere(item, emitted):
                continue
            detail = item["detail"] if isinstance(item["detail"], str) else json.dumps(
                item["detail"], sort_keys=True, separators=(",", ":"), default=str)
            identifier = f"export:{item['id']}"
            if isinstance(item["detail"], dict) and item["detail"].get("ruling_id"):
                identifier += f":{item['detail']['ruling_id']}"
            while identifier in emitted:
                identifier += "+"
            emitted.add(identifier)
            add(identifier, item["kind"], detail, _runnable(str(item["next_command"]), year),
                owner=item.get("owner", "user"))

    snapshot = None
    snapshot_check = getattr(tax_bridge, "snapshot_staleness", None)
    if available("snapshot", ("tax_filing_snapshots",), snapshot_check):
        state = snapshot_check(conn, year)
        if state.get("status") != "missing":
            snapshot = {"id": state.get("id") or state.get("snapshot_id"),
                        "sha256": state.get("sha256"), "stale": bool(state["stale"])}

    blockers.sort(key=lambda item: item["id"])
    result = {"year": year, "blockers": [{key: value for key, value in item.items() if key != "row_ids"}
                                          for item in blockers],
              "warnings": warnings, "context": context, "snapshot": snapshot}
    if explain:
        attach_explain(result, blockers, "blockers")
    return result


def handle_readiness(args, conn) -> dict[str, Any]:
    year = default_prep_year() if getattr(args, "year", None) is None else args.year
    data = aggregate_readiness(conn, year, explain=bool(getattr(args, "explain", False)))
    stale = bool(data["snapshot"] and data["snapshot"]["stale"])
    unevaluated = sum(status == "not_evaluable" for status in data["context"]["inputs"].values())
    summary = {"ok": not data["blockers"] and not stale and not unevaluated,
               "blockers": len(data["blockers"]), "warnings": len(data["warnings"]),
               "not_evaluable": unevaluated, "snapshot_stale": stale}
    report = [f"Tax readiness TY{year}", f"DB: {data['context']['db_path']}",
              f"txn_rows_in_year: {data['context']['txn_rows_in_year']}",
              f"Blockers: {summary['blockers']}; warnings: {summary['warnings']}; not_evaluable: {unevaluated}"]
    report.extend(f"[{item['kind']}] {item['detail']} Next: {item['next_command']}" for item in data["blockers"])
    if data["snapshot"]:
        report.append(f"Snapshot {data['snapshot']['id']}: {'stale' if stale else 'current'}")
    return {"data": data, "summary": summary, "cli_report": "\n".join(report)}
