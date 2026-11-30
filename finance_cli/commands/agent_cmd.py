"""Read-only `agent job show|resume|list|inbox` projections, `agent job continue` mutator over the `TaskRegistry` journal (H19/U8), and `agent role show|set` / `agent cost-report` role budgets and cost attribution (H5)."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
from typing import Any, Mapping, Sequence

from agent_gateway.admission import ContinuationOwners, Refusal, root_context_from_identity
from agent_gateway.approval_route import NO_APPROVAL_ROUTE
from agent_gateway.execution_snapshot import (
    build_agent_execution_snapshot,
    provider_tool_definitions_for_grant,
    render_result_instructions,
)
from agent_gateway.operation_snapshot import build_agent_operation_snapshot
from agent_gateway.sub_agent import ordinary_admitted_task_factory
from agent_gateway.task_registry import (
    TaskEntry,
    TaskRegistry,
    TaskState,
    task_state_for_result,
)
from agent_workflow_contracts import (
    AdmittedTask,
    AdmittedToolRoute,
    OutcomeRequirement,
    ResultRequirement,
    ToolGrant,
    ToolGrantEntry,
    sha256_digest,
)
from agent_workflow_contracts.models import AdmittedResearchBinding, AdmittedTenant
from model_authority.bind import CapabilityBind

from ..user_context import get_user_context
from finance_cli.config import ensure_data_dir
from finance_cli import cost_tracking
from finance_cli.exceptions import ValidationError
from finance_cli.ledger_guard import (
    LedgerPlan,
    LedgerRowChange,
    canonical_mutation_envelope,
    commit_plan,
    preview_plan,
)

JOURNAL_REL_PATH = Path(".gateway_jobs") / "task_registry_journal.json"


def journal_path_for(data_dir: Path | None = None) -> Path:
    return (Path(data_dir) if data_dir is not None else ensure_data_dir()) / JOURNAL_REL_PATH


def _derive_child_outcome_from_entry(child: Mapping[str, Any]) -> tuple[str, str]:
    """Derive `(state, outcome_type)` from settlement/tool transcript facts, never worker prose."""
    raw_state = str(child.get("state") or "completed").strip().lower()
    task_result = child.get("task_result")
    exec_status = ""
    if isinstance(task_result, Mapping):
        exec_block = task_result.get("execution")
        if isinstance(exec_block, Mapping):
            exec_status = str(exec_block.get("status") or "").strip().lower()
    tool_failed = bool(child.get("tool_failed") or child.get("error"))
    if exec_status == "failed" or raw_state == "failed" or tool_failed:
        return "failed", "failed"
    if raw_state in {"parked", "awaiting_approval", "running", "pending"}:
        return raw_state, raw_state
    return "completed", str(child.get("outcome_type") or exec_status or "succeeded")


def _project_task_entry(entry: TaskEntry) -> dict[str, Any]:
    meta = dict(entry.metadata or {})
    state_str = entry.state.value if isinstance(entry.state, TaskState) else str(entry.state)
    raw_children = list(meta.get("children") or ())
    projected_children: list[dict[str, Any]] = []
    failed_spawns: list[dict[str, Any]] = []
    open_gates: list[dict[str, Any]] = list(meta.get("open_human_gates") or ())

    for raw_child in raw_children:
        if not isinstance(raw_child, Mapping):
            continue
        c_state, c_outcome = _derive_child_outcome_from_entry(raw_child)
        c_rec = {
            "job_id": str(raw_child.get("job_id") or raw_child.get("task_id") or ""),
            "role": str(raw_child.get("role") or raw_child.get("agent_name") or "driver"),
            "state": c_state,
            "outcome_type": c_outcome,
            "worker_prose": raw_child.get("worker_prose"),
        }
        projected_children.append(c_rec)
        if c_state == "failed" or c_outcome == "failed":
            failed_spawns.append(c_rec)
        if c_state == "awaiting_approval" and not any(
            g.get("job_id") == c_rec["job_id"] for g in open_gates
        ):
            open_gates.append(
                {
                    "gate_id": str(raw_child.get("gate_id") or f"gate:{c_rec['job_id']}"),
                    "job_id": c_rec["job_id"],
                    "tool": raw_child.get("tool"),
                    "plan_hash": raw_child.get("plan_hash"),
                }
            )

    if state_str == "awaiting_approval" and not open_gates:
        open_gates.append(
            {
                "gate_id": str(meta.get("gate_id") or f"gate:{entry.task_id}"),
                "job_id": entry.task_id,
                "tool": meta.get("tool"),
                "plan_hash": meta.get("plan_hash"),
            }
        )

    admitted_task_json: dict[str, Any] | None = None
    if isinstance(entry.admitted_task, AdmittedTask):
        admitted_task_json = entry.admitted_task.model_dump(mode="json")
    elif isinstance(meta.get("admitted_task"), Mapping):
        admitted_task_json = dict(meta["admitted_task"])

    frozen_ref = str(meta.get("frozen_generation_ref") or "")
    if not frozen_ref and isinstance(admitted_task_json, Mapping):
        mb = admitted_task_json.get("model_bind")
        if isinstance(mb, Mapping) and mb.get("credential_ref"):
            frozen_ref = str(mb["credential_ref"])
    if not frozen_ref:
        frozen_ref = f"gen:{entry.task_id}:1"

    raw_hist = [str(s).strip().lower() for s in (meta.get("state_history") or ()) if str(s).strip()]
    if not raw_hist or raw_hist[-1] != state_str:
        raw_hist.append(state_str)

    return {
        "job_id": entry.task_id,
        "task_type": entry.task_type,
        "agent_name": entry.agent_name,
        "state": state_str,
        "state_history": raw_hist,
        "workflow": str(meta.get("workflow") or "tax_prep"),
        "completed_stages": list(meta.get("completed_stages") or ()),
        "current_stage": meta.get("current_stage"),
        "open_human_gates": open_gates,
        "children": projected_children,
        "failed_spawns": failed_spawns,
        "artifact_refs": list(meta.get("artifact_refs") or ()),
        "cost_so_far_usd": float(meta.get("cost_so_far_usd") or 0.0),
        "resume_after": (entry.result or {}).get("resume_after") or meta.get("resume_after"),
        "frozen_generation_ref": frozen_ref,
        "admitted_task": admitted_task_json,
        "transcript_messages": list(meta.get("transcript_messages") or ()),
        "last_steer_message": meta.get("last_steer_message"),
        "pending_steer_message": meta.get("pending_steer_message"),
        "continue_reason": meta.get("continue_reason"),
    }


def _merge_state_history(prev: Sequence[str], cur: Sequence[str]) -> list[str]:
    """Append `cur` to `prev`, collapsing the longest `prev` suffix that is also a `cur` prefix."""
    prev_list = list(prev)
    cur_list = list(cur)
    for overlap in range(min(len(prev_list), len(cur_list)), 0, -1):
        if prev_list[-overlap:] == cur_list[:overlap]:
            return prev_list + cur_list[overlap:]
    merged = prev_list + cur_list
    return [s for i, s in enumerate(merged) if i == 0 or s != merged[i - 1]]


def save_registry_journal(
    registry: TaskRegistry,
    *,
    data_dir: Path | None = None,
    only_task_ids: set[str] | None = None,
) -> Path:
    """Persist a `TaskRegistry` snapshot to `.gateway_jobs/task_registry_journal.json`, merging atomically."""
    path = journal_path_for(data_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    existing_jobs: dict[str, Any] = {}
    if path.is_file():
        try:
            raw_existing = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(raw_existing, Mapping) and isinstance(raw_existing.get("jobs"), Mapping):
                existing_jobs = dict(raw_existing["jobs"])
        except Exception:
            existing_jobs = {}
    for task_id, entry in registry._tasks.items():
        if only_task_ids is not None and task_id not in only_task_ids:
            continue
        projected = _project_task_entry(entry)
        prev_hist = [
            str(s) for s in ((existing_jobs.get(task_id) or {}).get("state_history") or ())
        ]
        merged_hist = _merge_state_history(prev_hist, list(projected.get("state_history") or ()))
        if not merged_hist or merged_hist[-1] != projected["state"]:
            merged_hist.append(projected["state"])
        projected["state_history"] = merged_hist
        entry.metadata["state_history"] = list(merged_hist)
        existing_jobs[task_id] = projected
    payload = {"schema_version": 1, "jobs": existing_jobs}
    serialized = json.dumps(payload, indent=2, sort_keys=True) + "\n"
    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        dir=path.parent,
        prefix=".task_registry_journal_",
        suffix=".tmp",
        delete=False,
    ) as tf:
        tf.write(serialized)
        tf.flush()
        os.fsync(tf.fileno())
        tmp_name = tf.name
    os.replace(tmp_name, path)
    return path


def _hydrate_registry_from_journal(
    *,
    data_dir: Path | None = None,
    registry: TaskRegistry | None = None,
) -> TaskRegistry:
    if registry is not None:
        return registry
    reg = TaskRegistry()
    path = journal_path_for(data_dir)
    if not path.is_file():
        return reg
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return reg
    jobs_raw = raw.get("jobs") if isinstance(raw, Mapping) else {}
    if not isinstance(jobs_raw, Mapping):
        return reg
    for jid, job_obj in jobs_raw.items():
        if not isinstance(job_obj, Mapping):
            continue
        admitted_raw = job_obj.get("admitted_task")
        admitted_task = None
        if isinstance(admitted_raw, Mapping):
            try:
                admitted_task = AdmittedTask.model_validate(admitted_raw)
            except Exception:
                admitted_task = None
        try:
            state_val = TaskState(str(job_obj.get("state") or "pending").lower())
        except Exception:
            state_val = TaskState.PARKED
        entry = TaskEntry(
            task_id=str(jid),
            task_type=str(job_obj.get("task_type") or "workflow"),
            agent_name=job_obj.get("agent_name"),
            state=state_val,
            result={"resume_after": job_obj.get("resume_after")} if job_obj.get("resume_after") else None,
            admitted_task=admitted_task,
            metadata=dict(job_obj),
        )
        reg._tasks[str(jid)] = entry
    return reg

def _load_projected_jobs(
    *,
    data_dir: Path | None = None,
    registry: TaskRegistry | None = None,
) -> dict[str, dict[str, Any]]:
    reg = _hydrate_registry_from_journal(data_dir=data_dir, registry=registry)
    return {
        task_id: _project_task_entry(entry)
        for task_id, entry in reg._tasks.items()
    }


def build_admitted_task_for_job(
    job_id: str,
    *,
    agent_name: str = "tax_prep_orchestrator",
    objective: str = "Execute tax prep workflow",
    model_bind: CapabilityBind,
    tool_definitions: Sequence[Mapping[str, Any]] = (),
) -> AdmittedTask:
    """Construct a canonical `AdmittedTask` at initial job admission (before parking)."""
    op_snapshot = build_agent_operation_snapshot(
        name=agent_name or "tax_prep_orchestrator",
        version="1.0",
        methodology_instructions="Execute the tax preparation workflow stage.",
        resolved_instructions="Execute the tax preparation workflow stage.",
        description="Tax preparation workflow stage operation.",
        execution_class=model_bind.capability_id,
        resumable=True,
    )
    req = ResultRequirement(
        terminal_narrative="optional",
        outcome=OutcomeRequirement(required=False),
    )
    grant_entries = tuple(
        ToolGrantEntry(
            tool_id=str(td["name"]),
            route_id=f"mcp:finance-cli:{td['name']}",
            effect="read",
        )
        for td in tool_definitions
        if td.get("name")
    )
    grant_payload = {
        "grant_id": f"grant:{job_id}",
        "tools": [e.model_dump(mode="json") for e in grant_entries],
    }
    tool_grant = ToolGrant(
        grant_id=f"grant:{job_id}",
        tools=grant_entries,
        digest=sha256_digest(grant_payload),
    )
    tool_routes = tuple(
        AdmittedToolRoute(
            tool_id=e.tool_id,
            origin="mcp",
            server_id="finance-cli",
        )
        for e in grant_entries
    )
    prov_defs = provider_tool_definitions_for_grant(
        tool_definitions,
        grant=tool_grant,
    )
    exec_snapshot = build_agent_execution_snapshot(
        operation=op_snapshot,
        result_instructions=render_result_instructions(req),
        max_tokens=16000,
        cost_observation_threshold_usd=None,
        provider_tool_definitions=prov_defs,
    )
    factory = ordinary_admitted_task_factory(
        operation=op_snapshot,
        execution_snapshot=exec_snapshot,
        capability_bindings=(),
        tool_grant=tool_grant,
        tool_routes=tool_routes,
        model_bind=model_bind,
        result_requirement=req,
        objective=objective,
        parent_session=SimpleNamespace(session_id=job_id),
    )
    return factory(SimpleNamespace(task_id=job_id))


def handle_job_show(
    args: Any,
    conn: Any = None,
    *,
    data_dir: Path | None = None,
    registry: TaskRegistry | None = None,
) -> dict[str, Any]:
    """Read-only projection of a single job packet from the `TaskRegistry` journal."""
    del conn
    job_id = str(getattr(args, "job_id", "") or "").strip()
    jobs = _load_projected_jobs(data_dir=data_dir, registry=registry)
    if not job_id or job_id not in jobs:
        raise ValueError(f"Job not found in TaskRegistry journal: {job_id!r}")
    packet = jobs[job_id]
    return {
        "data": packet,
        "summary": {
            "job_id": job_id,
            "state": packet["state"],
            "completed_stages_count": len(packet["completed_stages"]),
            "open_human_gates_count": len(packet["open_human_gates"]),
            "failed_spawns_count": len(packet["failed_spawns"]),
        },
    }


def handle_job_resume(
    args: Any,
    conn: Any = None,
    *,
    data_dir: Path | None = None,
    registry: TaskRegistry | None = None,
) -> dict[str, Any]:
    """Read-only resume packet projection with zero side effects (H19)."""
    res = handle_job_show(args, conn, data_dir=data_dir, registry=registry)
    packet = dict(res["data"])
    packet["read_only_projection"] = True
    return {
        "data": packet,
        "summary": {
            **res["summary"],
            "read_only_projection": True,
        },
    }


def handle_job_list(
    args: Any,
    conn: Any = None,
    *,
    data_dir: Path | None = None,
    registry: TaskRegistry | None = None,
) -> dict[str, Any]:
    """Read-only list of all jobs in the `TaskRegistry` journal."""
    del conn
    state_filter = getattr(args, "state", None)
    jobs = _load_projected_jobs(data_dir=data_dir, registry=registry)
    items = list(jobs.values())
    if state_filter:
        items = [j for j in items if j["state"] == str(state_filter).strip().lower()]
    return {
        "data": {"jobs": items, "count": len(items)},
        "summary": {"count": len(items)},
    }


def handle_job_inbox(
    args: Any,
    conn: Any = None,
    *,
    data_dir: Path | None = None,
    registry: TaskRegistry | None = None,
) -> dict[str, Any]:
    """Read-only inbox projection of parked jobs, open human gates, and failed child spawns."""
    del conn
    jobs = _load_projected_jobs(data_dir=data_dir, registry=registry)
    parked_jobs = [j for j in jobs.values() if j["state"] in {"parked", "awaiting_approval"}]
    open_gates = [gate for j in jobs.values() for gate in j["open_human_gates"]]
    failed_spawns = [child for j in jobs.values() for child in j["failed_spawns"]]
    return {
        "data": {
            "parked_jobs": parked_jobs,
            "open_human_gates": open_gates,
            "failed_spawns": failed_spawns,
        },
        "summary": {
            "parked_jobs_count": len(parked_jobs),
            "open_human_gates_count": len(open_gates),
            "failed_spawns_count": len(failed_spawns),
        },
    }


def handle_job_continue(
    args: Any,
    conn: Any = None,
    *,
    data_dir: Path | None = None,
    registry: TaskRegistry | None = None,
) -> dict[str, Any]:
    """Preview-by-default continuation of a parked job on its frozen generation (`--commit` executes)."""
    del conn
    from finance_cli.gateway.server import (
        continuation_operator_auth_config,
        execute_admitted_job_continuation,
    )

    job_id = str(getattr(args, "job_id", "") or "").strip()
    commit = bool(getattr(args, "commit", False))
    reason = str(getattr(args, "reason", "") or "").strip()
    raw_message = getattr(args, "message", None)
    user_id = getattr(args, "user_id", None)

    effective_data_dir = (Path(data_dir) if data_dir is not None else ensure_data_dir()).expanduser().resolve()
    active_registry = _hydrate_registry_from_journal(data_dir=effective_data_dir, registry=registry)
    if not job_id or job_id not in active_registry._tasks:
        raise ValueError(f"Job not found in TaskRegistry journal: {job_id!r}")
    entry = active_registry._tasks[job_id]
    explicit_steer = (
        str(raw_message).strip()
        if (raw_message is not None and str(raw_message).strip())
        else None
    )
    pending_steer = str(entry.metadata.get("pending_steer_message") or "").strip() or None
    steer_message = explicit_steer or pending_steer
    target = _project_task_entry(entry)
    plan_payload = {
        "action": "agent.job.continue",
        "job_id": job_id,
        "from_state": target["state"],
        "to_state": "running",
        "frozen_generation_ref": target["frozen_generation_ref"],
        "message": steer_message,
    }
    plan_hash = "sha256:" + hashlib.sha256(
        json.dumps(plan_payload, sort_keys=True).encode("utf-8")
    ).hexdigest()

    if not commit:
        return {
            "data": {
                "dry_run": True,
                "would_change": [plan_payload],
                "plan_hash": plan_hash,
                "batch_id": None,
                "backup_path": None,
                "next": f"Run `agent job continue --job-id {job_id} --commit --reason '...'` to resume.",
            },
            "summary": {
                "dry_run": True,
                "job_id": job_id,
                "plan_hash": plan_hash,
            },
        }

    active_ctx = get_user_context()
    resolved_user_id: str | None = (
        str(user_id).strip()
        if (user_id is not None and str(user_id).strip())
        else (active_ctx.expected_user_id if active_ctx is not None else None)
    )

    admitted_task = entry.admitted_task
    if not isinstance(admitted_task, AdmittedTask):
        raise ValueError(
            f"Parked job {job_id!r} has no preserved AdmittedTask; cannot continue without frozen admission."
        )
    # The credential gate runs before the job is revived: a refused continuation
    # leaves the job parked, with nothing to re-park.
    continuation_auth_config = continuation_operator_auth_config(
        admitted_task.model_bind.provider,
        data_dir=effective_data_dir,
        expected_user_id=resolved_user_id,
    )

    parent_ctx = root_context_from_identity(
        tenant=AdmittedTenant(
            tenant_id="finance-cli",
            storage_id=str(resolved_user_id or "1"),
            role="owner",
        ),
        job_id=job_id,
        tool_ids=None,
        withheld_tools=frozenset(),
        research_binding=AdmittedResearchBinding(research_file_id=None, ticker=None),
        approval_route=NO_APPROVAL_ROUTE,
        # A CLI continuation carries no model-selection provenance.
        selection_provenance=None,
    )
    admitted_continuation = active_registry.continue_task(
        job_id,
        "continuation",
        parent=parent_ctx,
        owners=ContinuationOwners(
            task=admitted_task,
            research_binding=AdmittedResearchBinding(research_file_id=None, ticker=None),
        ),
        message=str(steer_message) if steer_message else None,
    )
    if isinstance(admitted_continuation, Refusal):
        raise PermissionError(
            f"TaskRegistry.continue_task refused ({admitted_continuation.reason}): {admitted_continuation.detail}"
        )

    entry = active_registry.revive_to_running(job_id)
    running_hist = list(entry.metadata.get("state_history") or ())
    if not running_hist or running_hist[-1] != "running":
        running_hist.append("running")
    entry.metadata["state_history"] = running_hist
    consumed_pending_steer = entry.metadata.pop("pending_steer_message", None)
    if steer_message:
        entry.metadata["last_steer_message"] = str(steer_message)
    if reason:
        entry.metadata["continue_reason"] = reason
    save_registry_journal(
        active_registry,
        data_dir=effective_data_dir,
        only_task_ids={job_id},
    )
    coro = execute_admitted_job_continuation(
        job_id,
        admitted_continuation.tool_authority,
        steer_message=str(steer_message) if steer_message else None,
        prior_messages=list(entry.metadata.get("transcript_messages") or ()),
        data_dir=effective_data_dir,
        expected_user_id=resolved_user_id,
        auth_config=continuation_auth_config,
    )
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    if loop is not None and loop.is_running():
        import concurrent.futures

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            task_result, exec_err = pool.submit(asyncio.run, coro).result()
    else:
        task_result, exec_err = asyncio.run(coro)

    if exec_err is not None:
        raise RuntimeError(f"Resumed job execution failed: {exec_err}")
    if task_result is not None:
        settled_state = task_state_for_result(task_result)
        current_stage = entry.metadata.get("current_stage")
        if settled_state == TaskState.COMPLETED and current_stage:
            stages = list(entry.metadata.get("completed_stages") or ())
            if str(current_stage) not in stages:
                stages.append(str(current_stage))
            entry.metadata["completed_stages"] = stages
        if settled_state == TaskState.AWAITING_APPROVAL:
            term_reason = str(task_result.execution.terminal_reason or "")
            gates: list[dict[str, Any]] = list(entry.metadata.get("open_human_gates") or ())
            gates.append(
                {
                    "gate_id": term_reason.split()[0] if term_reason else f"gate:{job_id}",
                    "job_id": job_id,
                    "reason": term_reason,
                }
            )
            entry.metadata["open_human_gates"] = gates
        entry.task_result = task_result
        entry = active_registry.transition(
            job_id,
            settled_state,
            result=task_result.model_dump(mode="json"),
        )

    final_state = entry.state.value if isinstance(entry.state, TaskState) else str(entry.state)
    db_file = effective_data_dir / "finance.db"
    if db_file.is_file():
        from finance_cli.db import connect
        from finance_cli.exceptions import TenantMismatchError

        def _job_cost_report(**connect_kwargs: Any) -> dict[str, Any]:
            cost_conn = connect(db_file, **connect_kwargs)
            try:
                return cost_tracking.cost_report_by_role(cost_conn, job_id=job_id)
            finally:
                cost_conn.close()

        try:
            cost_rep = _job_cost_report(expected_user_id=resolved_user_id)
        except TenantMismatchError:
            cost_rep = _job_cost_report()
        if float(cost_rep["total_cost_usd"]) > 0:
            entry.metadata["cost_so_far_usd"] = round(
                max(
                    float(entry.metadata.get("cost_so_far_usd") or 0.0),
                    float(cost_rep["total_cost_usd"]),
                ),
                6,
            )
    fresh_journal = _hydrate_registry_from_journal(data_dir=effective_data_dir)
    if job_id in fresh_journal._tasks:
        fresh_meta = fresh_journal._tasks[job_id].metadata
        fresh_pending = fresh_meta.get("pending_steer_message")
        if fresh_pending and fresh_pending != consumed_pending_steer:
            entry.metadata["pending_steer_message"] = fresh_pending
            entry.metadata["last_steer_message"] = fresh_pending
            if fresh_meta.get("continue_reason") == "web_chat_steer":
                entry.metadata["continue_reason"] = "web_chat_steer"
    save_registry_journal(
        active_registry,
        data_dir=effective_data_dir,
        only_task_ids={job_id},
    )
    return {
        "data": {
            "dry_run": False,
            "would_change": [plan_payload],
            "plan_hash": plan_hash,
            "batch_id": f"batch-continue-{job_id}",
            "backup_path": None,
            "job_id": job_id,
            "state": final_state,
            "state_history": entry.metadata.get("state_history"),
            "cost_so_far_usd": entry.metadata.get("cost_so_far_usd"),
            "frozen_generation_ref": str(admitted_continuation.wire.capability_bind.credential_ref),
            "admitted_capability_bind": admitted_continuation.wire.capability_bind.to_json(),
            "granted_tools": list(admitted_continuation.wire.tool_grant),
            "task_result": task_result.model_dump(mode="json") if task_result is not None else None,
            "next": f"Use `agent job show --job-id {job_id}` to inspect progress.",
        },
        "summary": {
            "dry_run": False,
            "job_id": job_id,
            "state": final_state,
            "plan_hash": plan_hash,
        },
    }


@contextmanager
def _connection_for(conn: Any):
    """Yield ``conn`` when supplied, else a default `db.connect()` connection closed on exit."""
    if conn is not None:
        yield conn
        return
    from finance_cli.db import connect

    owned = connect()
    try:
        yield owned
    finally:
        owned.close()


def _packaged_role_routes() -> tuple[dict[str, Any], tuple[str, ...]]:
    routes = cost_tracking.load_packaged_gateway_routes()
    roles = routes.get("roles")
    if not isinstance(roles, Mapping) or not roles:
        raise ValidationError("gateway_routes.yaml defines no roles")
    egress = routes.get("egress") or {}
    allowed = tuple(
        str(p).strip().lower() for p in (egress.get("allowed_providers") or ()) if str(p).strip()
    )
    return dict(roles), allowed


def _project_role(role: str, entry: Mapping[str, Any], overrides: Mapping[str, Any]) -> dict[str, Any]:
    first_route = (entry.get("routes") or [{}])[0]
    default = {
        "max_budget_usd": entry.get("max_budget_usd"),
        "provider": str(first_route.get("provider") or "").strip().lower() or None,
        "model": str(first_route.get("model") or "").strip() or None,
    }
    effective = dict(default)
    for field in ("max_budget_usd", "provider", "model"):
        if overrides.get(field) not in (None, ""):
            effective[field] = overrides[field]
    if effective["max_budget_usd"] is not None:
        effective["max_budget_usd"] = float(effective["max_budget_usd"])
    if effective["provider"] is not None:
        effective["provider"] = str(effective["provider"]).strip().lower()
    return {
        "role": role,
        "default": default,
        "override": {k: overrides[k] for k in ("max_budget_usd", "provider", "model") if k in overrides},
        "effective": effective,
    }


def handle_role_show(args: Any, conn: Any = None) -> dict[str, Any]:
    """Read-only effective role budgets/routes: ``gateway_routes.yaml`` defaults overlaid by ``settings``."""
    roles, allowed = _packaged_role_routes()
    wanted = str(getattr(args, "role", "") or "").strip().lower()
    if wanted and wanted not in roles:
        raise ValidationError(f"unknown role {wanted!r}; known roles: {', '.join(sorted(roles))}")
    names = [wanted] if wanted else sorted(roles)
    with _connection_for(conn) as active:
        projected = {
            name: _project_role(name, roles[name], cost_tracking.load_role_overrides(active, name))
            for name in names
        }
    return {
        "data": {"roles": projected, "egress": {"allowed_providers": list(allowed)}},
        "summary": {"roles": len(projected)},
    }


def handle_role_set(args: Any, conn: Any = None) -> dict[str, Any]:
    """Preview-by-default role override; ``--commit --reason`` writes ``settings`` plus a ``ledger_batches`` audit row."""
    roles, allowed = _packaged_role_routes()
    role = str(getattr(args, "role", "") or "").strip().lower()
    if role not in roles:
        raise ValidationError(f"unknown role {role!r}; known roles: {', '.join(sorted(roles))}")
    updates: dict[str, str] = {}
    max_usd = getattr(args, "max_usd", None)
    if max_usd is not None:
        try:
            budget = float(max_usd)
        except (TypeError, ValueError):
            raise ValidationError(f"--max-usd must be a number, got {max_usd!r}") from None
        if not math.isfinite(budget) or budget <= 0:
            raise ValidationError("--max-usd must be a finite number greater than 0")
        updates["max_budget_usd"] = repr(budget)
    provider = str(getattr(args, "provider", "") or "").strip().lower()
    if provider:
        updates["provider"] = provider
    model = str(getattr(args, "model", "") or "").strip()
    if model:
        updates["model"] = model
    if not updates:
        raise ValidationError("agent role set requires at least one of --max-usd, --provider, --model")

    with _connection_for(conn) as active:
        existing = cost_tracking.load_role_overrides(active, role)
        effective_provider = str(
            updates.get("provider")
            or existing.get("provider")
            or _project_role(role, roles[role], {})["default"]["provider"]
            or ""
        ).strip().lower()
        if effective_provider not in allowed:
            raise PermissionError(
                f"provider {effective_provider!r} for role {role!r} is not in egress.allowed_providers "
                f"{list(allowed)!r}"
            )
        rows: list[LedgerRowChange] = []
        for field, value in updates.items():
            key = cost_tracking.role_setting_key(role, field)
            row = active.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
            old_row = None if row is None else {"key": key, "value": row[0]}
            if old_row is not None and str(old_row["value"]) == value:
                continue
            rows.append(
                LedgerRowChange(table_name="settings", row_pk=key, old=old_row, new={"key": key, "value": value})
            )
        plan = LedgerPlan(
            op="agent.role.set",
            selector={"role": role, **updates},
            reason=getattr(args, "reason", None),
            rows=rows,
        )
        extra = {"role": role, "settings": updates}
        commit_flags = " ".join(
            part
            for part in (
                f"--max-usd {max_usd}" if max_usd is not None else "",
                f"--provider {provider}" if provider else "",
                f"--model {model}" if model else "",
            )
            if part
        )
        next_command = (
            f"finance_cli agent role set --role {role} {commit_flags} "
            f"--expect-plan {plan.hash} --commit --reason \"...\""
        )
        if not getattr(args, "commit", False):
            return {"data": preview_plan(plan, next_command=next_command, extra=extra)}
        if not str(getattr(args, "reason", "") or "").strip():
            raise ValidationError("--reason is required for --commit")
        if not rows:
            return {
                "data": canonical_mutation_envelope(
                    dry_run=False,
                    would_change=0,
                    plan_hash=plan.hash,
                    next_command=f"finance_cli agent role show --role {role}",
                    extra=extra,
                )
            }
        return {
            "data": commit_plan(
                active,
                plan,
                expect_plan=getattr(args, "expect_plan", None),
                next_command=f"finance_cli agent role show --role {role}",
                extra=extra,
            )
        }


def handle_cost_report(args: Any, conn: Any = None) -> dict[str, Any]:
    """Read-only ``cost_ledger`` aggregation by role or provider (optionally one ``--job``); unpriced rows reported separately."""
    by = str(getattr(args, "by", "role") or "role").strip().lower()
    if by not in {"role", "provider"}:
        raise ValidationError(f"unsupported --by {by!r}; expected 'role' or 'provider'")
    calls = bool(getattr(args, "calls", False))
    job_id = str(getattr(args, "job", "") or "").strip() or None
    if by == "provider":
        with _connection_for(conn) as active:
            provider_report = cost_tracking.cost_report_by_provider(active, job_id=job_id, calls=calls)
        provider_lines: list[str] = []
        for name, entry in provider_report["providers"].items():
            provider_lines.append(
                f"{name}: ${entry['cost_usd']:.6f} over {entry['calls']} calls "
                f"({entry['unpriced_rows']} unpriced)"
            )
            for op_name, op_entry in entry["operations"].items():
                provider_lines.append(
                    f"  {op_name}: ${op_entry['cost_usd']:.6f} over {op_entry['calls']} calls "
                    f"({op_entry['unpriced_rows']} unpriced)"
                )
        return {
            "data": provider_report,
            "summary": {
                "by": "provider",
                "calls": calls,
                "job_id": job_id,
                "total_cost_usd6": provider_report["total_cost_usd6"],
                "rows": provider_report["rows"],
                "unpriced_rows": provider_report["unpriced_rows"],
            },
            "cli_report": "\n".join(provider_lines) if provider_lines else "No cost_ledger rows.",
        }
    with _connection_for(conn) as active:
        report = cost_tracking.cost_report_by_role(active, job_id=job_id)
    lines = [
        f"{name}: ${entry['cost_usd']:.6f} over {entry['rows']} rows "
        f"({entry['unpriced_rows']} unpriced)"
        for name, entry in report["roles"].items()
    ]
    return {
        "data": report,
        "summary": {
            "by": by,
            "job_id": job_id,
            "total_cost_usd6": report["total_cost_usd6"],
            "unpriced_rows": report["unpriced_rows"],
        },
        "cli_report": "\n".join(lines) if lines else "No cost_ledger rows.",
    }


def register(subparsers: Any, format_parent: Any) -> None:
    """Register agent job controls and the persistent artifact byte index."""
    agent_parser = subparsers.add_parser(
        "agent",
        parents=[format_parent],
        help="Agent jobs, continuation controls, and persistent artifacts",
    )
    agent_sub = agent_parser.add_subparsers(dest="agent_group", required=True)
    from ..agent_artifacts import register as register_artifacts

    register_artifacts(agent_sub, format_parent)
    job_parser = agent_sub.add_parser(
        "job",
        parents=[format_parent],
        help="Inspect or continue TaskRegistry jobs (read `agent job show`; never sleep)",
    )
    job_sub = job_parser.add_subparsers(dest="job_action", required=True)

    p_show = job_sub.add_parser("show", parents=[format_parent], help="Read-only job packet projection")
    p_show.add_argument("--job-id", required=True)
    p_show.set_defaults(func=handle_job_show, command_name="agent.job.show")

    p_resume = job_sub.add_parser(
        "resume",
        parents=[format_parent],
        help="Read-only resume packet projection (zero side effects)",
    )
    p_resume.add_argument("--job-id", required=True)
    p_resume.set_defaults(func=handle_job_resume, command_name="agent.job.resume")

    p_list = job_sub.add_parser("list", parents=[format_parent], help="Read-only job list")
    p_list.add_argument("--state", default=None)
    p_list.set_defaults(func=handle_job_list, command_name="agent.job.list")

    p_inbox = job_sub.add_parser(
        "inbox",
        parents=[format_parent],
        help="Read-only inbox of parked jobs, open human gates, and failed child spawns",
    )
    p_inbox.set_defaults(func=handle_job_inbox, command_name="agent.job.inbox")

    p_cont = job_sub.add_parser(
        "continue",
        parents=[format_parent],
        help="Continue a parked job on its frozen generation (preview by default; --commit executes)",
    )
    p_cont.add_argument("--job-id", required=True)
    p_cont.add_argument("--commit", action="store_true")
    p_cont.add_argument("--reason", default="")
    p_cont.add_argument("--message", default=None)
    p_cont.set_defaults(func=handle_job_continue, command_name="agent.job.continue")

    role_parser = agent_sub.add_parser(
        "role",
        parents=[format_parent],
        help="Show or override per-role budget and route (DB-resident settings over gateway_routes.yaml)",
    )
    role_sub = role_parser.add_subparsers(dest="role_action", required=True)

    p_role_show = role_sub.add_parser(
        "show", parents=[format_parent], help="Read-only effective role budgets and routes"
    )
    p_role_show.add_argument("--role", default=None)
    p_role_show.set_defaults(func=handle_role_show, command_name="agent.role.show")

    p_role_set = role_sub.add_parser(
        "set",
        parents=[format_parent],
        help="Override a role's budget/provider/model (preview by default; --commit --reason writes settings)",
    )
    p_role_set.add_argument("--role", required=True)
    p_role_set.add_argument("--max-usd", type=float, default=None, dest="max_usd")
    p_role_set.add_argument("--provider", default=None)
    p_role_set.add_argument("--model", default=None)
    p_role_set.add_argument("--commit", action="store_true")
    p_role_set.add_argument("--reason", default=None)
    p_role_set.add_argument("--expect-plan", default=None, dest="expect_plan")
    p_role_set.set_defaults(func=handle_role_set, command_name="agent.role.set")

    p_cost = agent_sub.add_parser(
        "cost-report",
        parents=[format_parent],
        help="Read-only cost_ledger aggregation by role or provider (optionally one job)",
    )
    p_cost.add_argument("--by", choices=["role", "provider"], default="role")
    p_cost.add_argument("--job", default=None)
    p_cost.add_argument("--calls", action="store_true", default=False)
    p_cost.set_defaults(func=handle_cost_report, command_name="agent.cost-report")

    cost_parser = agent_sub.add_parser(
        "cost",
        parents=[format_parent],
        help="Cost attribution reports for delegated and role-scoped AI runs",
    )
    cost_sub = cost_parser.add_subparsers(dest="cost_action", required=True)
    p_cost_report = cost_sub.add_parser(
        "report",
        parents=[format_parent],
        help="Read-only cost_ledger aggregation by role or provider (optionally one job)",
    )
    p_cost_report.add_argument("--by", choices=["role", "provider"], default="role")
    p_cost_report.add_argument("--job", default=None)
    p_cost_report.add_argument("--calls", action="store_true", default=False)
    p_cost_report.set_defaults(func=handle_cost_report, command_name="agent.cost.report")
