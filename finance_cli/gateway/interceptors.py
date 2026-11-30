"""Gateway tool interceptors and tax-review gateway helpers (H6 judge/gate, H15 question hook)."""
from __future__ import annotations

import inspect
import json
import logging
import math
import re
import time
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import date
from typing import Any, DefaultDict

from agent_gateway.tool_dispatcher import InterceptContext, InterceptDecision, ToolInterceptor
from hank_model_transport.capability_execution import (
    ModelCallOperation,
    lookup_model_call_operation,
    register_model_call_operation,
)

log = logging.getLogger(__name__)

_RATE_LIMIT_WINDOW_SECONDS = 60.0
_monotonic = time.monotonic


def make_rate_limit_interceptor(max_rpm: int) -> ToolInterceptor:
    """Return a per-session sliding-window tool rate limiter."""
    calls_by_session: DefaultDict[str, list[float]] = defaultdict(list)

    async def _interceptor(ctx: InterceptContext) -> InterceptDecision:
        now = _monotonic()
        window_start = now - _RATE_LIMIT_WINDOW_SECONDS
        recent_calls = [ts for ts in calls_by_session[ctx.session_id] if ts > window_start]
        calls_by_session[ctx.session_id] = recent_calls

        if len(recent_calls) >= max_rpm:
            return InterceptDecision(
                action="deny",
                code="rate_limit_exceeded",
                message=(
                    f"tool rate limit exceeded: more than {max_rpm} tool calls per minute "
                    "are not allowed for this session"
                ),
            )

        recent_calls.append(now)
        return InterceptDecision(action="allow")

    _interceptor.__intercept_critical__ = False  # type: ignore[attr-defined]
    return _interceptor


def make_input_size_interceptor(max_bytes: int) -> ToolInterceptor:
    """Return a tool input size guard that measures serialized UTF-8 bytes."""

    async def _interceptor(ctx: InterceptContext) -> InterceptDecision:
        try:
            payload = json.dumps(
                ctx.tool_input,
                separators=(",", ":"),
                ensure_ascii=False,
            ).encode("utf-8")
        except (TypeError, ValueError, OverflowError):
            return InterceptDecision(
                action="deny",
                code="tool_input_not_serializable",
                message="tool input not serializable",
            )

        payload_size = len(payload)
        if payload_size > max_bytes:
            return InterceptDecision(
                action="deny",
                code="tool_input_too_large",
                message=(
                    f"tool input too large: {payload_size} bytes exceeds limit of "
                    f"{max_bytes} bytes"
                ),
            )

        return InterceptDecision(action="allow")

    _interceptor.__intercept_critical__ = False  # type: ignore[attr-defined]
    return _interceptor


# ---------------------------------------------------------------------------
# H6: ``tax_review_judge`` leaf operation, reviewer distinctness, gate interceptor
# ---------------------------------------------------------------------------

TAX_REVIEW_JUDGE_OPERATION = "tax_review_judge"
TAX_REVIEW_JUDGE_ROLE = "reviewer"
TAX_REVIEW_GATE_TOOL_NAMES = frozenset({"tax_handoff", "send_handoff", "mark_ready"})
TAX_REVIEW_GATE_ACTIONS = frozenset({"send_handoff", "mark_ready"})


def _resolve_default_tax_year(today: date | None = None) -> int:
    """The prep year the gate checks when a call names none; without shipped tables, the same year rule."""
    from finance_cli.advisory.tax_tables import UnsupportedTaxYear, default_prep_year, last_completed_year

    try:
        return int(default_prep_year(today))
    except UnsupportedTaxYear:
        return last_completed_year(today)


# Gateway-executed judgment capability slot; the operation owns this, callers pass the name.
_TAX_REVIEW_JUDGE_EXECUTION_CLASS = "node.verify"
_TAX_REVIEW_JUDGE_SYSTEM_PROMPT = (
    "You are an independent tax-return reviewer. You have no tools and cannot see the author's "
    "reasoning. Evaluate the supplied return state against the review checklist and return a "
    "structured verdict: GO, NO_GO or CONDITIONAL, with one finding per issue (id, title, "
    "severity blocker|major|minor|info, category, description, evidence_refs). A GO verdict "
    "must have no blocker findings; a NO_GO verdict must have at least one."
)
_FINDING_SEVERITIES = ["blocker", "major", "minor", "info"]

TAX_REVIEW_VERDICT_RUBRIC_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "verdict": {
            "type": "string",
            # GO_WITH_CONDITIONS is the spelling 04's verdict artifact and migration 113 use.
            "enum": ["GO", "NO_GO", "CONDITIONAL", "GO_WITH_CONDITIONS"],
        },
        "summary_plain": {"type": "string"},
        "findings": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "id": {"type": "string", "minLength": 1},
                    "title": {"type": "string", "minLength": 1},
                    "severity": {"type": "string", "enum": _FINDING_SEVERITIES},
                    "category": {"type": "string"},
                    "description": {"type": "string"},
                    "evidence_refs": {"type": "array", "items": {"type": "string"}},
                },
                "required": ["id", "title", "severity", "description"],
            },
        },
    },
    "required": ["verdict", "findings"],
}


class TaxReviewJudgeError(ValueError):
    """Typed refusal from :func:`dispatch_tax_review_judge`; message is ``"<code>: <detail>"``."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail


def ensure_tax_review_judge_registered(
    *, provider_constraints: Iterable[str] | None = None
) -> ModelCallOperation:
    """Register ``tax_review_judge`` once (idempotent) and return the registered operation.

    An existing registration under the same name that differs from the finance_cli definition
    is refused rather than silently used.
    """
    constraints = (
        frozenset(str(p).strip() for p in provider_constraints if str(p).strip())
        if provider_constraints is not None
        else None
    )
    operation = ModelCallOperation(
        name=TAX_REVIEW_JUDGE_OPERATION,
        execution_class=_TAX_REVIEW_JUDGE_EXECUTION_CLASS,
        kind="judgment",
        description="Independent second-model tax return review (tool-less hank.judge leaf).",
        rubric_schema=TAX_REVIEW_VERDICT_RUBRIC_SCHEMA,
        system_prompt=_TAX_REVIEW_JUDGE_SYSTEM_PROMPT,
        default_role=TAX_REVIEW_JUDGE_ROLE,
        allowed_roles=frozenset({TAX_REVIEW_JUDGE_ROLE}),
        provider_constraints=constraints or None,
    )
    existing = lookup_model_call_operation(TAX_REVIEW_JUDGE_OPERATION)
    if existing is not None:
        if existing == operation:
            return existing
        if provider_constraints is None and (
            existing.name == operation.name
            and existing.execution_class == operation.execution_class
            and existing.kind == operation.kind
            and existing.description == operation.description
            and existing.rubric_schema == operation.rubric_schema
            and existing.system_prompt == operation.system_prompt
            and existing.default_role == operation.default_role
            and existing.allowed_roles == operation.allowed_roles
        ):
            return existing
        raise ValueError(
            f"model-call operation {TAX_REVIEW_JUDGE_OPERATION!r} is already registered "
            "with a different definition"
        )
    register_model_call_operation(operation)
    return operation


def validate_tax_review_verdict(verdict: Any) -> list[str]:
    """Return rubric violations for a judge verdict (empty list = valid)."""
    import jsonschema

    validator = jsonschema.Draft202012Validator(TAX_REVIEW_VERDICT_RUBRIC_SCHEMA)
    errors = sorted(
        f"{'/'.join(str(p) for p in err.absolute_path) or '<root>'}: {err.message}"
        for err in validator.iter_errors(verdict)
    )
    if errors:
        return errors
    blockers = sum(1 for f in verdict["findings"] if f["severity"] == "blocker")
    if verdict["verdict"] == "GO" and blockers:
        errors.append("verdict GO requires zero blocker findings")
    if verdict["verdict"] == "NO_GO" and not blockers:
        errors.append("verdict NO_GO requires at least one blocker finding")
    return errors


def _extract_judgment(raw: Any) -> Any:
    """Unwrap the verdict from a raw judge result (JSON text, ``judgment``/``result`` envelopes)."""
    value = raw
    for _ in range(4):
        if isinstance(value, (str, bytes)):
            try:
                value = json.loads(value)
            except ValueError:
                return value
            continue
        if isinstance(value, Mapping):
            if "verdict" in value:
                return dict(value)
            for key in ("judgment", "result", "content"):
                if key in value:
                    value = value[key]
                    break
            else:
                return dict(value)
            continue
        return value
    return value


def _judge_findings_to_items(findings: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for finding in findings:
        severity = str(finding["severity"])
        title = str(finding["title"])
        description = str(finding.get("description") or title)
        category = str(finding.get("category") or "").strip()
        items.append(
            {
                "kind": "advisor_blocker" if severity == "blocker" else "finding",
                "severity": severity,
                "check_id": category or str(finding["id"]),
                "summary": title,
                "title": title,
                "description": description,
                "evidence": [str(ref) for ref in finding.get("evidence_refs") or []],
                "finding_id": str(finding["id"]),
            }
        )
    return items


def _resolve_open_items_fn(open_items_fn: Callable[..., Any] | None) -> Callable[..., Any]:
    """Injected writer, else W3's single-store ``tax_review.open_items`` (no second store)."""
    if open_items_fn is not None:
        return open_items_fn
    import sys

    if "finance_cli.tax_review" in sys.modules:
        mod = sys.modules["finance_cli.tax_review"]
        if mod is None or not hasattr(mod, "open_items"):
            raise RuntimeError("tax_review.open_items is unavailable")
        return mod.open_items
    try:
        from finance_cli import tax_review

        return tax_review.open_items
    except (ImportError, AttributeError) as exc:
        raise RuntimeError("tax_review.open_items is unavailable") from exc


def _bare_model_id(provider: str | None, model: str | None) -> str:
    prov = str(provider or "").strip()
    mod = str(model or "").strip()
    if prov and mod.casefold().startswith(prov.casefold() + "."):
        return mod[len(prov) + 1 :].strip()
    return mod


def _identity(provider: str | None, model: str | None) -> tuple[str, str]:
    prov = str(provider or "").strip()
    return (prov, _bare_model_id(prov, model))

async def dispatch_tax_review_judge(
    conn: Any,
    *,
    year: int,
    author_provider: str,
    author_model: str,
    reviewer_provider: str,
    reviewer_model: str,
    judge_callable: Callable[..., Any],
    payload: Mapping[str, Any],
    waiver_quote: str | None = None,
    open_items_fn: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """Dispatch the ``tax_review_judge`` operation under server-side distinctness enforcement.

    ``judge_callable`` (sync or async) is invoked as
    ``judge_callable("tax_review_judge", role="reviewer", state=payload, questions=rubric)``,
    matching ``agent_gateway.capability_execution.execute_leaf_model_call``.  Raises
    :class:`TaxReviewJudgeError` (a ``ValueError``) with code ``waiver_required``,
    ``reviewer_identity_required`` or ``rubric_invalid``; nothing is persisted on any raise.
    """
    author = _identity(author_provider, author_model)
    reviewer = _identity(reviewer_provider, reviewer_model)
    if not all(author) or not all(reviewer):
        raise TaxReviewJudgeError(
            "reviewer_identity_required",
            "author and reviewer (provider, model_id) must both be known to enforce distinctness",
        )
    author_key = tuple(part.casefold() for part in author)
    reviewer_key = tuple(part.casefold() for part in reviewer)
    waiver = str(waiver_quote or "").strip() or None
    same_model = author_key == reviewer_key
    if same_model and waiver is None:
        raise TaxReviewJudgeError(
            "waiver_required",
            f"reviewer (provider, model_id) matches author {author}; a distinct model or the "
            "user's verbatim waiver quote is required",
        )
    was_waived = bool(same_model and waiver is not None)
    same_provider_disclosure = author_key[0] == reviewer_key[0] and not same_model
    ensure_tax_review_judge_registered()
    write_items = _resolve_open_items_fn(open_items_fn)

    raw = judge_callable(
        TAX_REVIEW_JUDGE_OPERATION,
        role=TAX_REVIEW_JUDGE_ROLE,
        state=dict(payload),
        questions=TAX_REVIEW_VERDICT_RUBRIC_SCHEMA,
    )
    if inspect.isawaitable(raw):
        raw = await raw
    if isinstance(raw, Mapping):
        meta_src: Mapping[str, Any] = (
            raw["result"]
            if isinstance(raw.get("result"), Mapping)
            and not raw.get("provider")
            and not raw.get("model")
            and not raw.get("model_id")
            else raw
        )
        resolved_prov = str(meta_src.get("provider") or "").strip()
        resolved_mod = str(meta_src.get("model") or meta_src.get("model_id") or "").strip()
        if resolved_prov or resolved_mod:
            eff_prov = resolved_prov or reviewer[0]
            eff_mod = _bare_model_id(eff_prov, resolved_mod) if resolved_mod else reviewer[1]
            reviewer = (eff_prov, eff_mod)
            reviewer_key = tuple(part.casefold() for part in reviewer)
            same_model = author_key == reviewer_key
            if same_model and waiver is None:
                raise TaxReviewJudgeError(
                    "waiver_required",
                    f"resolved reviewer (provider, model_id) matches author {author}; "
                    "a distinct model or the user's verbatim waiver quote is required",
                )
            same_provider_disclosure = author_key[0] == reviewer_key[0] and not same_model
    verdict = _extract_judgment(raw)
    errors = validate_tax_review_verdict(verdict)
    if errors:
        raise TaxReviewJudgeError("rubric_invalid", "; ".join(errors))

    items = _judge_findings_to_items(verdict["findings"])
    opened: Any = []
    if items:
        opened = write_items(conn, year=year, source="advisor", items=items)
        if inspect.isawaitable(opened):
            opened = await opened
    return {
        "status": "ok",
        "operation": TAX_REVIEW_JUDGE_OPERATION,
        "year": year,
        "verdict": verdict["verdict"],
        "finding_count": len(items),
        "items_opened": opened,
        "distinctness": "waived" if (same_model or was_waived) else "enforced",
        "same_provider_disclosure": same_provider_disclosure,
        "waiver_quote": waiver,
        "author": {"provider": author[0], "model_id": author[1]},
        "reviewer": {"provider": reviewer[0], "model_id": reviewer[1]},
    }


def _default_gate_status(year: int) -> Mapping[str, Any]:
    import sys
    from finance_cli import db as finance_db

    if "finance_cli.tax_review" in sys.modules:
        mod = sys.modules["finance_cli.tax_review"]
        if mod is None or not hasattr(mod, "gate_status"):
            raise RuntimeError("tax_review.gate_status is unavailable")
        with finance_db.connect() as conn:
            return mod.gate_status(conn, year=year)
    from finance_cli import tax_review

    with finance_db.connect() as conn:
        return tax_review.gate_status(conn, year=year)

def _gate_item_ids(status: Mapping[str, Any]) -> list[str]:
    ids: list[str] = []
    for key in ("blockers", "open_items"):
        entries = status.get(key)
        if not isinstance(entries, (list, tuple)):
            continue
        for entry in entries:
            if isinstance(entry, Mapping):
                entry = entry.get("id", entry.get("item_id"))
            text = str(entry).strip() if entry is not None else ""
            if text and text not in ids:
                ids.append(text)
    return ids


def make_tax_review_gate_interceptor(
    get_gate_status_fn: Callable[[int], Mapping[str, Any]] | None = None,
    *,
    default_year: int | None = None,
) -> ToolInterceptor:
    """Fail-closed gate on ``tax_handoff`` / ``send_handoff`` / ``mark_ready`` tool calls.

    Allows only when the gate status reports ``can_hand_off is True`` and
    ``reviewed_snapshot_matches is True``.  Read-only previews (``commit=False`` or
    ``dry_run=True``) are allowed without gating.  Lookup errors, unknown status shapes
    and an invalid year are all denials.
    """
    lookup = get_gate_status_fn or _default_gate_status
    resolved_default_year = _resolve_default_tax_year() if default_year is None else int(default_year)

    async def _interceptor(ctx: InterceptContext) -> InterceptDecision:
        tool_name = str(ctx.tool_name or "").strip().lower()
        tool_input = ctx.tool_input if isinstance(ctx.tool_input, Mapping) else {}
        action = str(tool_input.get("action") or "").strip().lower()
        if tool_name not in TAX_REVIEW_GATE_TOOL_NAMES and action not in TAX_REVIEW_GATE_ACTIONS:
            return InterceptDecision(action="allow")
        commit_val = tool_input.get("commit")
        if commit_val is False or (
            isinstance(commit_val, str) and commit_val.strip().lower() in {"false", "0", "no"}
        ) or tool_input.get("dry_run") is True:
            return InterceptDecision(action="allow")

        label = tool_name or action
        year = resolved_default_year
        raw_year = tool_input.get("year")
        reasons: list[str] = []
        item_ids: list[str] = []
        if raw_year is not None and str(raw_year).strip() != "":
            try:
                if isinstance(raw_year, bool):
                    raise ValueError("bool year")
                if isinstance(raw_year, float) and not raw_year.is_integer():
                    raise ValueError("non-integer float year")
                year = int(raw_year)
            except (TypeError, ValueError):
                reasons.append(f"invalid tax year {raw_year!r}")
        if not reasons:
            try:
                status = lookup(year)
                if inspect.isawaitable(status):
                    status = await status
            except Exception as exc:  # noqa: BLE001 - fail closed on any lookup failure
                log.warning("tax review gate lookup failed: %s", type(exc).__name__)
                reasons.append(f"gate status lookup failed ({type(exc).__name__})")
            else:
                if not isinstance(status, Mapping):
                    reasons.append("gate status unknown")
                else:
                    item_ids = _gate_item_ids(status)
                    if status.get("can_hand_off") is not True:
                        reasons.append("can_hand_off is not true")
                    if status.get("reviewed_snapshot_matches") is not True:
                        reasons.append("reviewed snapshot does not match")
        if not reasons:
            return InterceptDecision(action="allow")

        next_command = f"finance_cli tax gate --year {year}"
        message = (
            f"{label} blocked by the tax review gate for {year}: {'; '.join(reasons)}. "
            f"Blocking item ids: {', '.join(item_ids) if item_ids else 'none reported'}. "
            f"Next: {next_command}"
        )
        return InterceptDecision(action="deny", code="gate_blocked", message=message)

    _interceptor.__intercept_critical__ = True  # type: ignore[attr-defined]
    return _interceptor


# ---------------------------------------------------------------------------
# H15: best-effort unanswered-question detection + post-turn hook
# ---------------------------------------------------------------------------

_CODE_FENCE_RE = re.compile(r"```.*?```", re.DOTALL)
# Characters that may follow a question mark that ends a question (else end of line).
_QUESTION_END_FOLLOWERS = frozenset(" \t\r\f\v\"')]")
_LIST_MARKER_RE = re.compile(r"^\s*(?:\(?\d{1,3}[.)]|[-*\u2022]|[A-Za-z][.)])\s+")
_SENTENCE_BREAK_RE = re.compile(r"(?<=[.!:;])\s+")
_PREAMBLE_RE = re.compile(
    r"^\s*(?:let me|let's|i'll|i will|i'm going to|i am going to|checking|looking|one moment|"
    r"working on|give me a moment)\b",
    re.IGNORECASE,
)
_TOKEN_RE = re.compile(r"[a-z0-9]+")
_MAX_QUESTIONS = 20
_STOPWORDS = frozenset(
    "a about all am an and any are as at be been being but by can could did do does doing for "
    "from had has have how i if in into is it its me my of on or our should so than that the "
    "their them then there these they this to up us was we were what when where which who why "
    "will with would you your".split()
)


def _question_segments(line: str) -> Iterator[str]:
    """Each run of text that ends with a "?" followed by whitespace, a quote, a bracket or
    the end of the line, starting after the previous "?".

    One pass over the line. The regex this replaces (``[^?\\n]*\\?(?=...)`` with
    ``finditer``) rescanned to the next "?" from every start position, so a long line
    without a qualifying "?" took quadratic time: 5 s at 50,000 characters, and a
    891,022-character message held the gateway's event loop for over fourteen minutes.
    """
    start = 0
    index = line.find("?")
    while index != -1:
        after = index + 1
        if after == len(line) or line[after] in _QUESTION_END_FOLLOWERS or line[after].isspace():
            yield line[start:after]
        start = after
        index = line.find("?", after)


def _extract_user_questions(user_text: str) -> list[str]:
    questions: list[str] = []
    text = _CODE_FENCE_RE.sub(" ", user_text or "")
    for line in text.splitlines():
        for raw_segment in _question_segments(line):
            segment = _LIST_MARKER_RE.sub("", raw_segment).strip()
            segment = _SENTENCE_BREAK_RE.split(segment)[-1].strip()
            if len(segment) >= 3 and segment not in questions:
                questions.append(segment)
            if len(questions) >= _MAX_QUESTIONS:
                return questions
    return questions


def _stems(text: str) -> set[str]:
    return {
        token[:4]  # crude stem: file/filed, payment/payments share a 4-char prefix
        for token in _TOKEN_RE.findall(text.lower())
        if token not in _STOPWORDS and (len(token) >= 3 or (len(token) >= 2 and token.isdigit()))
    }


def _has_visible_answer(assistant_text: str, had_tool_calls: bool) -> bool:
    text = (assistant_text or "").strip()
    if not text:
        return False
    if had_tool_calls and len(text) <= 160 and "\n" not in text:
        if _PREAMBLE_RE.match(text) or text.endswith((":", "...", "\u2026")):
            return False
    return True


def detect_unanswered_user_questions(
    user_text: str, assistant_text: str, *, had_tool_calls: bool = False
) -> list[str]:
    """Best-effort: user question sentences the assistant turn did not visibly answer.

    A turn with no visible assistant text (tool-only) leaves every question unanswered.
    Otherwise a question counts as answered when the reply shares at least half of the
    question's content-word stems; a reply that skips a question leaves it unanswered.
    Heuristic only; the deterministic block is the review gate (04 G2/D11).
    """
    questions = _extract_user_questions(user_text)
    if not questions:
        return []
    if not _has_visible_answer(assistant_text, had_tool_calls):
        return questions
    reply_stems = _stems(assistant_text)
    unanswered: list[str] = []
    for question in questions:
        wanted = _stems(question)
        if wanted and len(wanted & reply_stems) < max(1, math.ceil(len(wanted) / 2)):
            unanswered.append(question)
    return unanswered


def run_post_turn_question_hook(
    *,
    user_text: str,
    assistant_text: str,
    had_tool_calls: bool = False,
    request_id: str | None = None,
    job_id: str | None = None,
    year: int | None = None,
    conn: Any | None = None,
    event_sink: list[dict[str, Any]] | None = None,
    open_items_fn: Callable[..., Any] | None = None,
) -> list[dict[str, Any]]:
    """Emit an advisory ``unanswered_question`` event and open ``user_question`` review items.

    Never raises: detection is advisory and must not fail the chat turn.  Items are opened
    through ``open_items_fn`` when given, else ``tax_review.open_items`` when ``conn`` is set.
    Returns the emitted events (also appended to ``event_sink``).
    """
    resolved_year = _resolve_default_tax_year() if year is None else int(year)
    events: list[dict[str, Any]] = []
    try:
        unanswered = detect_unanswered_user_questions(
            user_text, assistant_text, had_tool_calls=had_tool_calls
        )
        if not unanswered:
            return events
        event = {
            "type": "unanswered_question",
            "request_id": request_id,
            "job_id": job_id,
            "questions": unanswered,
        }
        events.append(event)
        if event_sink is not None:
            event_sink.append(event)
        if open_items_fn is None and conn is None:
            return events
        items = [
            {
                "kind": "user_question",
                "severity": "blocker",
                "summary": question,
                "title": question,
                "description": question,
                "request_id": request_id,
            }
            for question in unanswered
        ]
        write_items = _resolve_open_items_fn(open_items_fn)
        write_items(conn, year=resolved_year, source="orchestrator", items=items)
    except Exception as exc:  # noqa: BLE001 - hook must never crash the chat turn
        log.warning("post-turn question hook failed: %s", type(exc).__name__, exc_info=True)
    return events


def make_post_run_question_hook(
    *,
    year: int | None = None,
    conn_factory: Callable[[], Any] | None = None,
    event_sink: list[dict[str, Any]] | None = None,
    open_items_fn: Callable[..., Any] | None = None,
) -> Callable[..., list[dict[str, Any]]]:
    """Bind :func:`run_post_turn_question_hook` for the runner post-turn wrapper.

    ``conn_factory`` returns a context-managed DB connection (opened only when questions are
    found).  The returned hook takes ``user_text``/``assistant_text`` keywords plus optional
    ``had_tool_calls``, ``request_id``, ``job_id``, ``year``, ``conn`` and never raises.
    """
    default_year = _resolve_default_tax_year() if year is None else int(year)
    base_writer = open_items_fn

    def _write_with_factory(_conn: Any, **kwargs: Any) -> Any:
        write_items = _resolve_open_items_fn(base_writer)
        with conn_factory() as opened:  # type: ignore[misc]
            return write_items(opened, **kwargs)

    def _hook(
        *,
        user_text: str,
        assistant_text: str,
        had_tool_calls: bool = False,
        request_id: str | None = None,
        job_id: str | None = None,
        year: int | None = None,
        conn: Any | None = None,
    ) -> list[dict[str, Any]]:
        use_factory = conn is None and conn_factory is not None
        return run_post_turn_question_hook(
            user_text=user_text,
            assistant_text=assistant_text,
            had_tool_calls=had_tool_calls,
            request_id=request_id,
            job_id=job_id,
            year=default_year if year is None else year,
            conn=conn,
            event_sink=event_sink,
            open_items_fn=_write_with_factory if use_factory else base_writer,
        )

    return _hook
