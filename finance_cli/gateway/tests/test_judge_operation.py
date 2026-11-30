"""H6: ``tax_review_judge`` registration, server-side distinctness, rubric validation, ingestion."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import sys
from typing import Any

import pytest
from hank_model_transport.capability_execution import (
    ModelCallOperation,
    list_model_call_operations,
    lookup_model_call_operation,
    register_model_call_operation,
    reset_model_call_operations_for_tests,
)

from finance_cli.gateway.interceptors import (
    TAX_REVIEW_JUDGE_OPERATION,
    TAX_REVIEW_VERDICT_RUBRIC_SCHEMA,
    TaxReviewJudgeError,
    dispatch_tax_review_judge,
    ensure_tax_review_judge_registered,
    validate_tax_review_verdict,
)

AUTHOR = ("anthropic", "claude-sonnet-4-6")


@pytest.fixture(autouse=True)
def _clean_registry():
    reset_model_call_operations_for_tests()
    yield
    reset_model_call_operations_for_tests()


def _finding(fid: str = "F-1", severity: str = "blocker", **extra: Any) -> dict[str, Any]:
    return {
        "id": fid,
        "title": f"Finding {fid}",
        "severity": severity,
        "category": "A3",
        "description": f"Description for {fid}",
        "evidence_refs": ["db_row:tax_payments:1"],
        **extra,
    }


def _verdict(verdict: str = "NO_GO", findings: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    return {"verdict": verdict, "findings": [_finding()] if findings is None else findings}


class _Store:
    """In-memory stand-in for W3's single ``tax_review_items`` store (``source`` column)."""

    def __init__(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.execute(
            "CREATE TABLE tax_review_items (id INTEGER PRIMARY KEY, year INTEGER, source TEXT, "
            "kind TEXT, severity TEXT, check_id TEXT, summary TEXT, evidence_json TEXT)"
        )

    def open_items(self, conn: sqlite3.Connection, *, year: int, source: str, items: list[dict]) -> list[int]:
        ids = []
        for item in items:
            cur = conn.execute(
                "INSERT INTO tax_review_items(year, source, kind, severity, check_id, summary, "
                "evidence_json) VALUES (?,?,?,?,?,?,?)",
                (
                    year,
                    source,
                    item["kind"],
                    item["severity"],
                    item.get("check_id"),
                    item["summary"],
                    json.dumps(item.get("evidence", [])),
                ),
            )
            ids.append(cur.lastrowid)
        return ids

    def rows(self) -> list[tuple]:
        return self.conn.execute(
            "SELECT year, source, kind, severity, check_id, summary FROM tax_review_items ORDER BY id"
        ).fetchall()


@pytest.fixture
def store() -> _Store:
    return _Store()


def _dispatch(store: _Store, judge: Any, *, reviewer=("anthropic", "claude-opus-5-5"), **kwargs: Any):
    return asyncio.run(
        dispatch_tax_review_judge(
            store.conn,
            year=2025,
            author_provider=AUTHOR[0],
            author_model=AUTHOR[1],
            reviewer_provider=reviewer[0],
            reviewer_model=reviewer[1],
            judge_callable=judge,
            payload={"snapshot_sha256": "abc"},
            open_items_fn=store.open_items,
            **kwargs,
        )
    )


class _Judge:
    def __init__(self, result: Any) -> None:
        self.result = result
        self.calls: list[tuple[tuple, dict]] = []

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        self.calls.append((args, kwargs))
        return self.result


# --- registration ---------------------------------------------------------------------------


def test_registered_once_as_tool_less_reviewer_judgment() -> None:
    op = ensure_tax_review_judge_registered()
    assert ensure_tax_review_judge_registered() is op
    judgments = [o for o in list_model_call_operations(kind="judgment") if o.name == "tax_review_judge"]
    assert judgments == [op]
    assert op.kind == "judgment"
    assert op.allowed_roles == frozenset({"reviewer"})
    assert op.rubric_schema is TAX_REVIEW_VERDICT_RUBRIC_SCHEMA
    assert not hasattr(op, "tools")  # leaf judgment: no tool surface


def test_provider_constraints_come_from_caller() -> None:
    op = ensure_tax_review_judge_registered(provider_constraints=["anthropic"])
    assert op.provider_constraints == frozenset({"anthropic"})


def test_conflicting_existing_registration_is_refused() -> None:
    register_model_call_operation(
        ModelCallOperation(
            name=TAX_REVIEW_JUDGE_OPERATION,
            execution_class="node.verify",
            kind="judgment",
            description="other",
        )
    )
    with pytest.raises(ValueError, match="different definition"):
        ensure_tax_review_judge_registered()
    assert lookup_model_call_operation(TAX_REVIEW_JUDGE_OPERATION).description == "other"


# --- rubric ---------------------------------------------------------------------------------


@pytest.mark.parametrize("verdict", ["GO", "NO_GO", "CONDITIONAL"])
def test_rubric_accepts_verdicts(verdict: str) -> None:
    findings = [_finding(severity="blocker")] if verdict == "NO_GO" else [_finding(severity="minor")]
    assert validate_tax_review_verdict({"verdict": verdict, "findings": findings}) == []


@pytest.mark.parametrize(
    "bad",
    [
        "not json",
        {"findings": []},
        {"verdict": "MAYBE", "findings": []},
        {"verdict": "GO"},
        {"verdict": "GO", "findings": [{"id": "1", "title": "t", "severity": "huge", "description": "d"}]},
        {"verdict": "GO", "findings": [{"id": "1", "severity": "info", "description": "d"}]},
        {"verdict": "GO", "findings": [_finding(severity="info", evidence_refs="x")]},
        {"verdict": "GO", "findings": [_finding(severity="blocker")]},
        {"verdict": "NO_GO", "findings": [_finding(severity="minor")]},
    ],
)
def test_rubric_rejects_invalid(bad: Any) -> None:
    assert validate_tax_review_verdict(bad)


# --- distinctness ---------------------------------------------------------------------------


def test_same_provider_and_model_refused_waiver_required(store: _Store) -> None:
    judge = _Judge(_verdict())
    with pytest.raises(ValueError, match="waiver_required") as exc:
        _dispatch(store, judge, reviewer=AUTHOR)
    assert isinstance(exc.value, TaxReviewJudgeError) and exc.value.code == "waiver_required"
    assert judge.calls == []
    assert store.rows() == []


def test_blank_waiver_quote_does_not_waive(store: _Store) -> None:
    with pytest.raises(TaxReviewJudgeError) as exc:
        _dispatch(store, _Judge(_verdict()), reviewer=AUTHOR, waiver_quote="   ")
    assert exc.value.code == "waiver_required"


def test_identity_comparison_ignores_case_and_whitespace(store: _Store) -> None:
    with pytest.raises(TaxReviewJudgeError) as exc:
        _dispatch(store, _Judge(_verdict()), reviewer=(" Anthropic ", "CLAUDE-SONNET-4-6"))
    assert exc.value.code == "waiver_required"


def test_unknown_reviewer_identity_fails_closed(store: _Store) -> None:
    judge = _Judge(_verdict())
    with pytest.raises(TaxReviewJudgeError) as exc:
        _dispatch(store, judge, reviewer=("anthropic", ""))
    assert exc.value.code == "reviewer_identity_required"
    assert judge.calls == []


def test_waived_same_model_dispatches_and_records_quote(store: _Store) -> None:
    out = _dispatch(store, _Judge(_verdict()), reviewer=AUTHOR, waiver_quote='"go ahead, same model"')
    assert out["status"] == "ok"
    assert out["distinctness"] == "waived"
    assert out["waiver_quote"] == '"go ahead, same model"'
    assert out["same_provider_disclosure"] is False


def test_same_provider_different_model_dispatches_with_disclosure(store: _Store) -> None:
    out = _dispatch(store, _Judge(_verdict()), reviewer=("anthropic", "claude-opus-5-5"))
    assert out["distinctness"] == "enforced"
    assert out["same_provider_disclosure"] is True
    assert out["author"] == {"provider": "anthropic", "model_id": "claude-sonnet-4-6"}
    assert out["reviewer"] == {"provider": "anthropic", "model_id": "claude-opus-5-5"}
    assert out["waiver_quote"] is None


def test_different_provider_has_no_same_provider_disclosure(store: _Store) -> None:
    out = _dispatch(store, _Judge(_verdict()), reviewer=("openai", "gpt-5"))
    assert out["distinctness"] == "enforced"
    assert out["same_provider_disclosure"] is False


# --- dispatch + ingestion -------------------------------------------------------------------


def test_judge_called_as_reviewer_leaf_operation_and_registered(store: _Store) -> None:
    judge = _Judge(_verdict())
    _dispatch(store, judge)
    (args, kwargs), = judge.calls
    assert args == ("tax_review_judge",)
    assert kwargs["role"] == "reviewer"
    assert kwargs["state"] == {"snapshot_sha256": "abc"}
    assert kwargs["questions"] is TAX_REVIEW_VERDICT_RUBRIC_SCHEMA
    assert lookup_model_call_operation("tax_review_judge") is not None


def test_valid_findings_land_as_advisor_items(store: _Store) -> None:
    verdict = _verdict(
        "NO_GO",
        [
            _finding("F-1", "blocker", category="A2"),
            _finding("F-2", "minor", category=""),
        ],
    )
    out = _dispatch(store, _Judge(verdict))
    assert out["verdict"] == "NO_GO"
    assert out["finding_count"] == 2
    assert out["items_opened"] == [1, 2]
    assert store.rows() == [
        (2025, "advisor", "advisor_blocker", "blocker", "A2", "Finding F-1"),
        (2025, "advisor", "finding", "minor", "F-2", "Finding F-2"),
    ]


def test_go_with_no_findings_writes_nothing(store: _Store) -> None:
    out = _dispatch(store, _Judge(_verdict("GO", [])))
    assert out["finding_count"] == 0
    assert store.rows() == []


@pytest.mark.parametrize(
    "raw",
    [
        "free-text review, no JSON",
        {"verdict": "GO"},
        {"verdict": "NO_GO", "findings": [{"id": "x", "title": "t", "severity": "bogus", "description": "d"}]},
        {"verdict": "GO", "findings": [_finding(severity="blocker")]},
        None,
    ],
)
def test_rubric_invalid_output_rejected_and_not_persisted(store: _Store, raw: Any) -> None:
    with pytest.raises(TaxReviewJudgeError) as exc:
        _dispatch(store, _Judge(raw))
    assert exc.value.code == "rubric_invalid"
    assert str(exc.value).startswith("rubric_invalid:")
    assert store.rows() == []


def test_accepts_json_text_and_judgment_envelopes(store: _Store) -> None:
    verdict = _verdict("NO_GO", [_finding("F-9")])
    for raw in (
        json.dumps(verdict),
        {"judgment": verdict, "operation": "tax_review_judge"},
        {"result": {"judgment": json.dumps(verdict)}},
    ):
        store.conn.execute("DELETE FROM tax_review_items")
        out = _dispatch(store, _Judge(raw))
        assert out["finding_count"] == 1
        assert len(store.rows()) == 1


def test_async_judge_callable_supported(store: _Store) -> None:
    async def judge(*_a: Any, **_k: Any) -> dict[str, Any]:
        return _verdict()

    assert _dispatch(store, judge)["status"] == "ok"
    assert len(store.rows()) == 1


def test_judge_exception_propagates_without_persisting(store: _Store) -> None:
    def judge(*_a: Any, **_k: Any) -> Any:
        raise RuntimeError("provider down")

    with pytest.raises(RuntimeError, match="provider down"):
        _dispatch(store, judge)
    assert store.rows() == []


def test_default_writer_is_tax_review_open_items(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict[str, Any]] = []

    class _FakeTaxReview:
        @staticmethod
        def open_items(conn: Any, *, year: int, source: str, items: list[dict]) -> str:
            calls.append({"conn": conn, "year": year, "source": source, "items": items})
            return "opened"

    monkeypatch.setitem(sys.modules, "finance_cli.tax_review", _FakeTaxReview)
    sentinel = object()
    out = asyncio.run(
        dispatch_tax_review_judge(
            sentinel,
            year=2024,
            author_provider="a",
            author_model="m1",
            reviewer_provider="b",
            reviewer_model="m2",
            judge_callable=_Judge(_verdict()),
            payload={},
        )
    )
    assert out["items_opened"] == "opened"
    assert calls[0]["conn"] is sentinel and calls[0]["year"] == 2024 and calls[0]["source"] == "advisor"
    assert calls[0]["items"][0]["kind"] == "advisor_blocker"


def test_missing_review_store_fails_before_paid_judge_call(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "finance_cli.tax_review", None)  # forces ImportError
    judge = _Judge(_verdict())
    with pytest.raises(RuntimeError, match="open_items is unavailable"):
        asyncio.run(
            dispatch_tax_review_judge(
                object(),
                year=2025,
                author_provider="a",
                author_model="m1",
                reviewer_provider="b",
                reviewer_model="m2",
                judge_callable=judge,
                payload={},
            )
        )
    assert judge.calls == []


def test_dispatch_after_startup_registration_with_provider_constraints_succeeds(store: _Store) -> None:
    ensure_tax_review_judge_registered(provider_constraints=["anthropic", "openai"])
    out = _dispatch(store, _Judge(_verdict("GO", [])))
    assert out["status"] == "ok"


def test_resolved_leaf_result_matching_author_model_is_refused_with_waiver_required(store: _Store) -> None:
    for raw_with_author_identity in (
        {"provider": AUTHOR[0], "model": f"{AUTHOR[0]}.{AUTHOR[1]}", "judgment": _verdict("GO", [])},
        {"result": {"provider": AUTHOR[0], "model": f"{AUTHOR[0]}.{AUTHOR[1]}", "judgment": _verdict("GO", [])}},
    ):
        with pytest.raises(TaxReviewJudgeError) as exc:
            _dispatch(store, _Judge(raw_with_author_identity))
        assert exc.value.code == "waiver_required"
        assert store.rows() == []

    # When a waiver quote is provided, distinctness stays "waived" even if the leaf result carries a model key
    waived_out = _dispatch(
        store,
        _Judge({"result": {"provider": AUTHOR[0], "model": f"{AUTHOR[0]}.{AUTHOR[1]}", "judgment": _verdict("GO", [])}}),
        reviewer=AUTHOR,
        waiver_quote="User explicitly waived distinctness",
    )
    assert waived_out["distinctness"] == "waived"
    assert waived_out["reviewer"] == {"provider": AUTHOR[0], "model_id": AUTHOR[1]}
