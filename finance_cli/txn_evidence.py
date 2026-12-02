"""Receipts and other files linked to the transaction they support (``transaction_evidence``).

The file is an ``agent_artifacts`` entry (``agent artifact put``); a link names the transaction, the
artifact and its kind. ``txn evidence add`` previews by default and commits one ledger batch, so
``ledger undo`` removes the link. A transaction with no link may still have a receipt outside the product.
"""
from __future__ import annotations

import hashlib
import shlex
import sqlite3
from typing import Any, Mapping

from .exceptions import NotFoundError, ValidationError
from .ledger_guard import LedgerPlan, LedgerRowChange, canonical_mutation_envelope, commit_plan
from .models import cents_to_dollars

KINDS: tuple[str, ...] = ("receipt", "invoice", "other")
NONE_LINKED = "no receipt linked in the product (a receipt may still exist)"


def _arg(args, name, default=None):
    return args.get(name, default) if isinstance(args, Mapping) else getattr(args, name, default)


def linked_evidence(conn: sqlite3.Connection, transaction_id: str) -> list[dict[str, Any]]:
    """Every file linked to ``transaction_id``, oldest link first, with the artifact's name and SHA-256."""
    rows = conn.execute(
        """
        SELECT e.id, e.kind, e.artifact_id, e.created_at, a.name, a.sha256
          FROM transaction_evidence e JOIN agent_artifacts a ON a.id = e.artifact_id
         WHERE e.transaction_id = ?
         ORDER BY e.created_at, e.id
        """,
        (transaction_id,),
    ).fetchall()
    return [dict(row) for row in rows]


def evidence_lines(transaction_id: str, evidence: list[Mapping[str, Any]]) -> list[str]:
    """Readable lines for the files linked to one transaction (``txn show``, ``txn evidence list``)."""
    if not evidence:
        return [
            f"Evidence: {NONE_LINKED}.",
            "Stored files and their artifact ids: finance_cli agent artifact list",
            f"Link one: finance_cli txn evidence add --txn {transaction_id} --artifact <artifact_id>",
        ]
    return [
        f"Evidence: {len(evidence)} file(s) linked",
        *(
            f"  {item['kind']:<8} {item['artifact_id']}  {item['name']}  sha256 {item['sha256']}  linked {item['created_at']}"
            for item in evidence
        ),
    ]


def _transaction(conn: sqlite3.Connection, transaction_id: str) -> dict[str, Any]:
    row = conn.execute(
        "SELECT id, date, description, amount_cents FROM transactions WHERE id = ?", (transaction_id,)
    ).fetchone()
    if row is None:
        raise NotFoundError(
            f"Transaction {transaction_id} not found",
            next_steps=["finance_cli txn list --limit 20"],
        )
    return dict(row)


def _txn_label(txn: Mapping[str, Any]) -> str:
    return f"{txn['id']} {txn['date']} {txn['description']!r} {cents_to_dollars(int(txn['amount_cents'])):.2f}"


def handle_list(args, conn: sqlite3.Connection) -> dict[str, Any]:
    txn = _transaction(conn, str(_arg(args, "txn_id")))
    evidence = linked_evidence(conn, txn["id"])
    return {
        "data": {"transaction_id": txn["id"], "evidence": evidence},
        "summary": {"count": len(evidence)},
        "cli_report": "\n".join([f"txn evidence list: {_txn_label(txn)}", *evidence_lines(txn["id"], evidence)]),
    }


def handle_add(args, conn: sqlite3.Connection) -> dict[str, Any]:
    txn = _transaction(conn, str(_arg(args, "txn_id")))
    artifact_id = str(_arg(args, "artifact_id"))
    kind = str(_arg(args, "kind") or "receipt")
    if kind not in KINDS:
        raise ValidationError(f"kind must be one of {', '.join(KINDS)} (got {kind!r})")
    artifact = conn.execute("SELECT id, name, sha256 FROM agent_artifacts WHERE id = ?", (artifact_id,)).fetchone()
    if artifact is None:
        raise NotFoundError(
            f"Artifact {artifact_id} not found",
            next_steps=[
                "finance_cli agent artifact list",
                "finance_cli agent artifact put --file <path> --commit --reason '<reason>'",
            ],
        )
    commit = bool(_arg(args, "commit", False))
    reason = str(_arg(args, "reason") or "").strip()
    if commit and not reason:
        raise ValidationError("--reason is required with --commit")
    link_id = "txev_" + hashlib.sha256(f"{txn['id']}\x00{artifact_id}".encode()).hexdigest()[:24]
    existing = conn.execute("SELECT kind FROM transaction_evidence WHERE id = ?", (link_id,)).fetchone()
    record = {"id": link_id, "transaction_id": txn["id"], "artifact_id": artifact_id, "kind": kind}
    plan = LedgerPlan(
        "txn.evidence.add",
        selector={"transaction_id": txn["id"], "artifact_id": artifact_id},
        reason=reason or None,
        rows=[] if existing else [LedgerRowChange("transaction_evidence", link_id, new=record)],
    )
    link = {**record, "name": artifact["name"], "sha256": artifact["sha256"]}
    extra = {"link": link, "already_linked": existing is not None}
    what = f"{kind} {artifact_id} ({artifact['name']}) to {_txn_label(txn)}"
    if existing is not None:
        payload = canonical_mutation_envelope(
            dry_run=not commit, would_change=0, plan_hash=plan.hash, extra={**extra, "link": {**link, "kind": existing["kind"]}}
        )
        report = f"txn evidence add: {artifact_id} is already linked to {txn['id']} as {existing['kind']}; nothing to save."
    elif not commit:
        next_command = shlex.join(
            [
                "finance_cli", "txn", "evidence", "add", "--txn", txn["id"], "--artifact", artifact_id,
                "--kind", kind, "--expect-plan", plan.hash, "--commit", "--reason",
            ]
        ) + " '<reason>'"
        payload = canonical_mutation_envelope(
            dry_run=True, would_change=1, plan_hash=plan.hash, next_command=next_command, extra=extra
        )
        report = f"[PREVIEW] txn evidence add: would link {what}. Nothing saved.\nNext: {next_command}"
    else:
        payload = commit_plan(
            conn,
            plan,
            expect_plan=_arg(args, "expect_plan"),
            surface=str(_arg(args, "surface", "cli") or "cli"),
            extra=extra,
        )
        report = f"txn evidence add: linked {what} as {payload['batch_id']}.\nUndo: {payload['next']}"
    return {
        "data": payload,
        "summary": {"dry_run": payload["dry_run"], "would_change": payload["would_change"]},
        "cli_report": report,
    }


def register(txn_sub, format_parent) -> None:
    """``txn evidence add|list`` beneath the ``txn`` parser (MCP: ``txn_evidence_add``, ``txn_evidence_list``)."""
    parser = txn_sub.add_parser(
        "evidence", parents=[format_parent], help="Link receipts and other stored files to a transaction"
    )
    sub = parser.add_subparsers(dest="txn_evidence_command", required=True)
    add = sub.add_parser(
        "add", parents=[format_parent], help="Preview or link a stored artifact (agent artifact put) to a transaction"
    )
    add.add_argument("--txn", dest="txn_id", required=True, help="Transaction id")
    add.add_argument("--artifact", dest="artifact_id", required=True, help="Artifact id (agent artifact list)")
    add.add_argument("--kind", choices=KINDS, default="receipt")
    add.add_argument("--reason", help="Reason for the link (required with --commit)")
    add.add_argument("--expect-plan", dest="expect_plan", help="Expected plan hash from preview")
    add.add_argument("--commit", action="store_true", help="Write (default is dry-run preview)")
    add.set_defaults(func=handle_add, command_name="txn.evidence.add")
    listing = sub.add_parser("list", parents=[format_parent], help="List files linked to a transaction")
    listing.add_argument("--txn", dest="txn_id", required=True, help="Transaction id")
    listing.set_defaults(func=handle_list, command_name="txn.evidence.list")
