"""Tax review-gate, policy, entry, connect and fetch leaves (04 W3-W16, X3-X4).

``register(tax_sub, format_parent)`` is the provider behind ``tax_cmd._register_review_hooks``. Review,
gate, handoff, deadline, entry and presend handlers live in ``finance_cli.tax_review``; gates/hostility
policy, driver briefs, the connect board and fetch payloads live in ``finance_cli.tax_policy``. Every
mutating leaf here previews by default and offers ``--commit`` + ``--reason`` only (no ``--dry-run``).
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any, Callable

from .. import tax_policy
from ..exceptions import ValidationError
from ..ledger_guard import LedgerPlan, canonical_mutation_envelope


def _clean(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _delegate(handler_name: str) -> Callable[..., dict[str, Any]]:
    """Late-bound handler into ``finance_cli.tax_review`` (keeps ``tax_cmd`` import cheap and cycle-free)."""

    def handler(args: Any, conn: Any) -> dict[str, Any]:
        from .. import tax_review

        return getattr(tax_review, handler_name)(args, conn)

    handler.__name__ = handler_name
    handler.__qualname__ = handler_name
    return handler


# ---------------------------------------------------------------------------
# tax driver-brief / tax connect / tax fetch
# ---------------------------------------------------------------------------


def handle_driver_brief(args: Any, conn: Any) -> dict[str, Any]:
    """Read-only driver brief for one ``tax_sources`` row."""
    source = _clean(getattr(args, "source", None))
    if source is None:
        raise ValidationError(
            "tax driver-brief requires --source <tax_sources.id>",
            error_code="missing_argument",
            next_steps=["finance_cli tax sources list", "finance_cli tax driver-brief --source <id> --tab <name>"],
        )
    result = tax_policy.build_driver_brief(
        conn, source_id=source, tab=getattr(args, "tab", None) or "", year=getattr(args, "year", None)
    )
    return {
        "data": result,
        "summary": {
            "source_id": result["source_id"],
            "tax_year": result["tax_year"],
            "access_mode": result["access_mode"],
            "missing_months": len(result["missing_months"]),
        },
        "cli_report": result["brief"],
    }


def handle_connect(
    args: Any,
    conn: Any,
    *,
    data_dir: Path | None = None,
    registry: Any = None,
) -> dict[str, Any]:
    """Read-only pre-flight board: sources ordered by access mode with login state and awaiting-human jobs."""
    board = tax_policy.build_connect_board(
        conn, year=getattr(args, "year", None), data_dir=data_dir, registry=registry
    )
    rows = [*board["queue"], *board["manual_upload"]]
    awaiting = sum(1 for row in rows if row["awaiting_login"])
    summary = {
        "year": board["year"],
        "queue": len(board["queue"]),
        "manual_upload": len(board["manual_upload"]),
        "awaiting_login": awaiting,
        "pending_login_batch": board["pending_login_batch"],
    }
    lines = [f"TY{board['year']} connect board: {len(board['queue'])} queued, {len(board['manual_upload'])} manual upload"]
    for index, row in enumerate(board["queue"], start=1):
        flag = " [awaiting login]" if row["awaiting_login"] else ""
        lines.append(
            f"{index}. {row['institution']} ({row['profile_label'] or 'no profile'}) "
            f"{row['browser_mode']} login={row['login_state']}{flag}"
        )
    for row in board["manual_upload"]:
        lines.append(f"- {row['institution']} ({row['profile_label'] or 'no profile'}) manual_upload")
    return {"data": board, "summary": summary, "cli_report": "\n".join(lines)}


def _fetch_command(source: str | None, year: Any, *, with_reason: bool) -> str:
    parts = ["finance_cli", "tax", "fetch"]
    if source is not None:
        parts.extend(["--source", source])
    if year is not None:
        parts.extend(["--year", str(year)])
    parts.append("--commit")
    if with_reason:
        parts.extend(["--reason", '"<why>"'])
    return " ".join(parts)


def _attach_payload(journal_path: Path, job_id: str, payload: dict[str, Any]) -> None:
    """Store the ``browser_task`` payload on the journal job row (the shared projection drops it)."""
    raw = json.loads(journal_path.read_text(encoding="utf-8"))
    job = raw["jobs"][job_id]
    job["payload"] = payload
    serialized = json.dumps(raw, indent=2, sort_keys=True) + "\n"
    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        dir=journal_path.parent,
        prefix=".task_registry_journal_",
        suffix=".tmp",
        delete=False,
    ) as handle:
        handle.write(serialized)
        handle.flush()
        os.fsync(handle.fileno())
        temp_name = handle.name
    os.replace(temp_name, journal_path)


def handle_fetch(
    args: Any,
    conn: Any,
    *,
    data_dir: Path | None = None,
    registry: Any = None,
) -> dict[str, Any]:
    """Preview the ``browser_task`` payload; ``--commit --reason`` parks it as a ``browser_task`` journal job."""
    source = _clean(getattr(args, "source", None))
    year = getattr(args, "year", None)
    commit = bool(getattr(args, "commit", False))
    reason = _clean(getattr(args, "reason", None))

    if source is None:
        if commit:
            raise ValidationError(
                "tax fetch requires --source <tax_sources.id>",
                error_code="missing_argument",
                next_steps=["finance_cli tax connect"],
            )
        data = canonical_mutation_envelope(
            dry_run=True,
            would_change=0,
            plan_hash=LedgerPlan(op="tax.fetch").hash,
            batch_id=None,
            backup_path=None,
            next_command=_fetch_command(None, year, with_reason=False),
            extra={"op": "tax.fetch", "missing_arguments": ["source"], "payload": None, "side_effects": []},
        )
        return {
            "data": data,
            "summary": {"dry_run": True, "would_change": 0},
            "cli_report": "tax fetch: --source is required; nothing parked",
        }

    payload = tax_policy.build_browser_task_payload(conn, source_id=source, year=year)
    payload_sha = hashlib.sha256(json.dumps(payload, sort_keys=True).encode("utf-8")).hexdigest()
    plan = LedgerPlan(
        op="tax.fetch",
        selector={"source_id": payload["institution_id"], "tax_year": payload["tax_year"]},
        reason=reason,
        rows=[
            {
                "table": "task_registry_journal",
                "pk": f"{payload['institution_id']}:{payload['tax_year']}",
                "old": None,
                "new": {"task_type": "browser_task", "payload_sha256": payload_sha},
            }
        ],
    )
    extra = {
        "op": "tax.fetch",
        "source_id": payload["institution_id"],
        "tax_year": payload["tax_year"],
        "payload": payload,
    }

    if not commit:
        data = canonical_mutation_envelope(
            dry_run=True,
            would_change=1,
            plan_hash=plan.hash,
            batch_id=None,
            backup_path=None,
            next_command=_fetch_command(source, year, with_reason=True),
            extra={**extra, "side_effects": []},
        )
        return {
            "data": data,
            "summary": {"dry_run": True, "would_change": 1},
            "cli_report": (
                f"tax fetch {payload['institution']} TY{payload['tax_year']}: would park a browser_task job "
                f"in mode {payload['browser_mode']}; nothing written"
            ),
        }

    if reason is None:
        raise ValidationError(
            "--reason is required with --commit",
            error_code="missing_reason",
            next_steps=[_fetch_command(source, year, with_reason=True)],
        )

    from . import agent_cmd

    active = registry if registry is not None else agent_cmd._hydrate_registry_from_journal(data_dir=data_dir)  # noqa: SLF001
    job_id = tax_policy.new_job_id()
    active.register(
        "browser_task",
        agent_name="tax_driver",
        task_id=job_id,
        workflow="tax_fetch",
        current_stage="awaiting_login",
        institution_id=payload["institution_id"],
        tax_year=payload["tax_year"],
        payload=payload,
        open_human_gates=[
            {
                "gate_id": f"login:{payload['institution_slug']}",
                "job_id": job_id,
                "tool": None,
                "plan_hash": None,
            }
        ],
    )
    active.park(job_id, result={"reason": "awaiting_human_login", "job_id": job_id})
    journal_path = agent_cmd.save_registry_journal(active, data_dir=data_dir, only_task_ids={job_id})
    _attach_payload(journal_path, job_id, payload)

    data = canonical_mutation_envelope(
        dry_run=False,
        would_change=1,
        plan_hash=plan.hash,
        batch_id=None,
        backup_path=None,
        next_command=f"finance_cli agent job show --job-id {job_id}",
        extra={**extra, "job_id": job_id, "reason": reason, "side_effects": ["task_registry_journal"]},
    )
    return {
        "data": data,
        "summary": {"dry_run": False, "would_change": 1, "job_id": job_id},
        "cli_report": (
            f"tax fetch {payload['institution']} TY{payload['tax_year']}: parked browser_task job {job_id} "
            "awaiting the human login gate"
        ),
    }


# ---------------------------------------------------------------------------
# Registration
# ---------------------------------------------------------------------------


def register(tax_sub: Any, format_parent: Any) -> None:
    """Register the 04 review/gate/policy/entry/connect/fetch leaves under ``tax``."""
    from . import tax_cmd

    leaf = tax_cmd._leaf  # noqa: SLF001 - shared leaf builder: --commit/--reason on mutators, no --dry-run
    group = tax_cmd._group  # noqa: SLF001
    add_year = tax_cmd._add_year  # noqa: SLF001

    # tax review plan|submit|item|item-add|disposition
    _, review_sub = group(tax_sub, "review", format_parent, "tax_review_command", "Return review gate")

    def review_plan(p):
        add_year(p)
        p.add_argument("--snapshot", default=None, help="Frozen snapshot id (default: latest)")
        p.add_argument("--author-run", dest="author_run", default=None, help="Preparer's run or session id")
        p.add_argument("--author-provider", dest="author_provider", default=None, help="Preparer's model provider")
        p.add_argument("--author-model", dest="author_model", default=None, help="Preparer's model id")

    def review_submit(p):
        add_year(p)
        p.add_argument("--file", default=None, help="Verdict JSON file (verdict.schema.json)")

    def review_item(p):
        add_year(p)
        p.add_argument("--source", default=None, help="advisor|orchestrator|user|reviewer")
        p.add_argument("--kind", default=None, help="finding|advisor_blocker|user_question")
        p.add_argument("--severity", default=None, help="blocker|major|minor|info")
        p.add_argument("--check-id", dest="check_id", default=None)
        p.add_argument("--summary", default=None)
        p.add_argument("--evidence", default=None, help="Evidence path or text")
        p.add_argument("--review-id", dest="review_id", default=None)

    def review_disposition(p):
        add_year(p)
        p.add_argument("--item", dest="item_id", default=None)
        p.add_argument("--action", default=None, help="fix|waive|defer_post_filing|answered")
        p.add_argument("--rationale", default=None)
        p.add_argument("--by", default=None, help="agent|user")
        p.add_argument("--user-ack", dest="user_ack", default=None, help="Verbatim user quote (waive of a blocker)")
        p.add_argument("--amendment-plan", dest="amendment_plan", default=None, help="JSON: if_wrong, owner, evidence_needed")
        p.add_argument("--evidence-ref", dest="evidence_ref", default=None, help="Turn/message id (answered)")

    leaf(review_sub, "plan", format_parent, "tax.review.plan", "mut", "Plan a return review", review_plan).set_defaults(
        func=_delegate("handle_review_plan")
    )
    leaf(review_sub, "submit", format_parent, "tax.review.submit", "mut", "Submit a review verdict", review_submit).set_defaults(
        func=_delegate("handle_review_submit")
    )
    leaf(review_sub, "item", format_parent, "tax.review.item", "mut", "Add a review item", review_item).set_defaults(
        func=_delegate("handle_review_item_add")
    )
    leaf(review_sub, "item-add", format_parent, "tax.review.item-add", "mut", "Add a review item", review_item).set_defaults(
        func=_delegate("handle_review_item_add")
    )
    leaf(
        review_sub, "disposition", format_parent, "tax.review.disposition", "mut", "Disposition a review item",
        review_disposition,
    ).set_defaults(func=_delegate("handle_review_disposition"))

    # tax handoff / deadline
    def handoff(p):
        add_year(p)
        p.add_argument("--gate", default=None, help="Gate to hand off through (send)")
        p.add_argument("--ack-deadline", dest="ack_deadline", action="store_true", default=False)

    leaf(tax_sub, "handoff", format_parent, "tax.handoff", "mut", "Issue handoff token", handoff).set_defaults(
        func=_delegate("handle_handoff")
    )

    def deadline(p):
        add_year(p)
        p.add_argument("--jurisdiction", default=None, help="federal|NY")

    leaf(tax_sub, "deadline", format_parent, "tax.deadline", "read", "Filing deadline", deadline).set_defaults(
        func=_delegate("handle_deadline")
    )

    # tax gates show|set
    _, gates_sub = group(tax_sub, "gates", format_parent, "tax_gates_command", "Human gates")

    def gates_show(p):
        p.add_argument("--phase", default=None, help=f"One of {', '.join(tax_policy.GATE_PHASES)}")
        p.add_argument("--id", dest="gate_id", default=None)

    def gates_set(p):
        p.add_argument("--id", dest="gate_id", default=None)
        p.add_argument("--field", default=None)
        p.add_argument("--value", default=None, help="JSON, or plain text / comma list")

    leaf(gates_sub, "show", format_parent, "tax.gates.show", "read", "Show human gates", gates_show).set_defaults(
        func=tax_policy.handle_gates_show
    )
    leaf(gates_sub, "set", format_parent, "tax.gates.set", "mut", "Override a human-gate field", gates_set).set_defaults(
        func=tax_policy.handle_gates_set
    )

    # tax gate / tax gate-event record
    def gate(p):
        add_year(p)
        p.add_argument("--ack-deadline", dest="ack_deadline", action="store_true", default=False)

    leaf(tax_sub, "gate", format_parent, "tax.gate", "read", "Evaluate the review gate", gate).set_defaults(
        func=_delegate("handle_gate")
    )

    _, gate_event_sub = group(tax_sub, "gate-event", format_parent, "tax_gate_event_command", "Gate events")

    def gate_event_record(p):
        add_year(p)
        p.add_argument("--type", dest="event_type", default=None, help="submitted|accepted|rejected|login_state|browser_mode")
        p.add_argument("--jurisdiction", default=None)
        p.add_argument("--at", default=None, help="ISO timestamp (default: now)")
        p.add_argument("--tz", default=None, help="IANA timezone (default: profile identity.timezone)")
        p.add_argument("--evidence", default=None, help="Evidence file path")

    leaf(
        gate_event_sub, "record", format_parent, "tax.gate-event.record", "mut", "Record a gate event",
        gate_event_record,
    ).set_defaults(func=_delegate("handle_gate_event_record"))

    # tax hostility list|show|set
    _, hostility_sub = group(tax_sub, "hostility", format_parent, "tax_hostility_command", "Automation-hostility register")

    def hostility_list(p):
        p.add_argument("--mode", default=None, help="Filter by access mode")

    def hostility_show(p):
        p.add_argument("--site", default=None, help="Site slug, alias, or institution name")

    def hostility_set(p):
        p.add_argument("--site", default=None)
        p.add_argument("--field", default=None)
        p.add_argument("--value", default=None, help="JSON, or plain text / comma list")

    leaf(hostility_sub, "list", format_parent, "tax.hostility.list", "read", "List hostility rules", hostility_list).set_defaults(
        func=tax_policy.handle_hostility_list
    )
    leaf(hostility_sub, "show", format_parent, "tax.hostility.show", "read", "Show a hostility rule", hostility_show).set_defaults(
        func=tax_policy.handle_hostility_show
    )
    leaf(hostility_sub, "set", format_parent, "tax.hostility.set", "mut", "Override a hostility rule field", hostility_set).set_defaults(
        func=tax_policy.handle_hostility_set
    )

    # tax driver-brief
    def driver_brief(p):
        p.add_argument("--source", default=None, help="tax_sources.id")
        p.add_argument("--tab", default=None, help="Named browser tab for the driver")
        add_year(p)

    leaf(tax_sub, "driver-brief", format_parent, "tax.driver-brief", "read", "Render a driver brief", driver_brief).set_defaults(
        func=handle_driver_brief
    )

    # tax entry verify / presend-packet
    _, entry_sub = group(tax_sub, "entry", format_parent, "tax_entry_command", "Return entry")

    def entry_verify(p):
        add_year(p)
        p.add_argument("--readback", default=None, help="entry_readback JSON file")
        p.add_argument("--payload", default=None, help="Frozen entry payload JSON (default: frozen snapshot)")

    leaf(entry_sub, "verify", format_parent, "tax.entry.verify", "mut", "Verify entered return", entry_verify).set_defaults(
        func=_delegate("handle_entry_verify")
    )

    def presend_packet(p):
        add_year(p)
        p.add_argument("--output-dir", dest="output_dir", default=None)

    leaf(
        tax_sub, "presend-packet", format_parent, "tax.presend-packet", "mut", "Build presend packet", presend_packet
    ).set_defaults(func=_delegate("handle_presend_packet"))

    # tax connect / tax fetch
    leaf(tax_sub, "connect", format_parent, "tax.connect", "read", "Pre-flight connection board", add_year).set_defaults(
        func=handle_connect
    )

    def fetch(p):
        p.add_argument("--source", default=None, help="tax_sources.id")
        add_year(p)

    leaf(tax_sub, "fetch", format_parent, "tax.fetch", "mut", "Park a browser_task fetch job", fetch).set_defaults(
        func=handle_fetch
    )
