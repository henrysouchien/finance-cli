"""H15: best-effort unanswered-question detection and post-turn hook."""

from __future__ import annotations

import sqlite3
import sys
from typing import Any

import pytest

from finance_cli.gateway.interceptors import (
    detect_unanswered_user_questions,
    make_post_run_question_hook,
    run_post_turn_question_hook,
)

TWO_QUESTIONS = "Please review my return.\n1. What is my AGI?\n2. Did the estimated payment go through?"


# --- detection ------------------------------------------------------------------------------


def test_no_question_no_detection() -> None:
    assert detect_unanswered_user_questions("Please file my return.", "") == []
    assert detect_unanswered_user_questions("", "") == []


def test_tool_only_reply_leaves_every_question_unanswered() -> None:
    assert detect_unanswered_user_questions(TWO_QUESTIONS, "", had_tool_calls=True) == [
        "What is my AGI?",
        "Did the estimated payment go through?",
    ]
    assert detect_unanswered_user_questions(TWO_QUESTIONS, "   \n", had_tool_calls=True) == [
        "What is my AGI?",
        "Did the estimated payment go through?",
    ]


def test_numbered_answers_open_nothing() -> None:
    reply = "1. Your AGI is $52,000.\n2. Yes, the estimated payment went through on Apr 15."
    assert detect_unanswered_user_questions(TWO_QUESTIONS, reply, had_tool_calls=True) == []


def test_reply_skipping_one_question_flags_only_that_one() -> None:
    reply = "1. Your AGI is $52,000."
    assert detect_unanswered_user_questions(TWO_QUESTIONS, reply) == [
        "Did the estimated payment go through?"
    ]


def test_unrelated_reply_leaves_question_unanswered() -> None:
    assert detect_unanswered_user_questions(
        "Why is my refund smaller this year?", "Sure, I imported the new statements."
    ) == ["Why is my refund smaller this year?"]


def test_preamble_before_tools_is_not_an_answer() -> None:
    user = "Is the home office deduction allowed?"
    assert detect_unanswered_user_questions(
        user, "Let me check the home office deduction rules...", had_tool_calls=True
    ) == [user]
    # Same text without tool calls is a visible reply that addresses the question.
    assert detect_unanswered_user_questions(user, "Yes, the home office deduction is allowed.") == []


def test_sentences_markers_dedup_and_urls() -> None:
    user = (
        "Thanks. What forms do I need? What forms do I need?\n"
        "- see https://irs.gov/forms?id=1 for context\n"
        "```\nselect 1 where x = ?\n```"
    )
    assert detect_unanswered_user_questions(user, "") == ["What forms do I need?"]


def test_keywordless_question_answered_by_any_visible_reply() -> None:
    assert detect_unanswered_user_questions("Why?", "Because the form requires it.") == []
    assert detect_unanswered_user_questions("Why?", "") == ["Why?"]


# --- hook -----------------------------------------------------------------------------------


def test_hook_emits_event_and_opens_user_question_items() -> None:
    sink: list[dict[str, Any]] = []
    calls: list[dict[str, Any]] = []

    def open_items(conn: Any, *, year: int, source: str, items: list[dict]) -> None:
        calls.append({"conn": conn, "year": year, "source": source, "items": items})

    conn = object()
    events = run_post_turn_question_hook(
        user_text=TWO_QUESTIONS,
        assistant_text="",
        had_tool_calls=True,
        request_id="req-1",
        job_id="job-9",
        year=2024,
        conn=conn,
        event_sink=sink,
        open_items_fn=open_items,
    )
    expected = {
        "type": "unanswered_question",
        "request_id": "req-1",
        "job_id": "job-9",
        "questions": ["What is my AGI?", "Did the estimated payment go through?"],
    }
    assert events == [expected]
    assert sink == [expected]
    (call,) = calls
    assert call["conn"] is conn and call["year"] == 2024 and call["source"] == "orchestrator"
    assert [i["title"] for i in call["items"]] == expected["questions"]
    for item in call["items"]:
        assert item["kind"] == "user_question"
        assert item["severity"] == "blocker"
        assert item["request_id"] == "req-1"
        assert item["description"] == item["title"] == item["summary"]


def test_hook_answered_turn_opens_nothing() -> None:
    sink: list[dict[str, Any]] = []
    calls: list[Any] = []
    events = run_post_turn_question_hook(
        user_text=TWO_QUESTIONS,
        assistant_text="1. Your AGI is $52,000.\n2. Yes, the estimated payment went through.",
        event_sink=sink,
        open_items_fn=lambda *a, **k: calls.append((a, k)),
    )
    assert events == [] and sink == [] and calls == []


def test_hook_uses_tax_review_open_items_when_conn_given(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict[str, Any]] = []

    class _FakeTaxReview:
        @staticmethod
        def open_items(conn: Any, *, year: int, source: str, items: list[dict]) -> None:
            calls.append({"conn": conn, "year": year, "source": source, "items": items})

    monkeypatch.setitem(sys.modules, "finance_cli.tax_review", _FakeTaxReview)
    conn = sqlite3.connect(":memory:")
    events = run_post_turn_question_hook(user_text="Did you file it?", assistant_text="", conn=conn)
    assert len(events) == 1
    from finance_cli.advisory.tax_tables import default_prep_year

    # Questions a turn leaves open belong to the return being prepared: the last completed year.
    assert calls[0]["conn"] is conn and calls[0]["source"] == "orchestrator" and calls[0]["year"] == default_prep_year()


def test_hook_without_conn_or_writer_still_emits_event() -> None:
    events = run_post_turn_question_hook(user_text="Did you file it?", assistant_text="", request_id="r")
    assert events and events[0]["request_id"] == "r" and events[0]["job_id"] is None


def test_hook_swallows_open_items_failure_but_keeps_event() -> None:
    sink: list[dict[str, Any]] = []

    def boom(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("db locked")

    events = run_post_turn_question_hook(
        user_text="Did you file it?", assistant_text="", event_sink=sink, open_items_fn=boom
    )
    assert len(events) == 1 and sink == events


def test_hook_swallows_missing_review_store(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "finance_cli.tax_review", None)
    events = run_post_turn_question_hook(
        user_text="Did you file it?", assistant_text="", conn=object()
    )
    assert len(events) == 1


@pytest.mark.parametrize(
    "kwargs",
    [
        {"user_text": None, "assistant_text": None},
        {"user_text": 123, "assistant_text": object()},
        {"user_text": "Q?", "assistant_text": "", "event_sink": "not-a-list"},
    ],
)
def test_hook_never_raises(kwargs: dict[str, Any]) -> None:
    result = run_post_turn_question_hook(**kwargs)
    assert isinstance(result, list)


def test_make_post_run_question_hook_binds_defaults_and_factory() -> None:
    sink: list[dict[str, Any]] = []
    opened: list[Any] = []
    log: list[str] = []

    class _Conn:
        def __enter__(self) -> "_Conn":
            log.append("enter")
            return self

        def __exit__(self, *exc: Any) -> None:
            log.append("exit")

    def open_items(conn: Any, *, year: int, source: str, items: list[dict]) -> None:
        opened.append((conn, year, source, [i["title"] for i in items]))

    hook = make_post_run_question_hook(
        year=2023, conn_factory=_Conn, event_sink=sink, open_items_fn=open_items
    )
    assert hook(user_text="Did you file it?", assistant_text="I imported statements.", request_id="r1")
    assert sink[0]["request_id"] == "r1"
    assert log == ["enter", "exit"]
    conn, year, source, titles = opened[0]
    assert isinstance(conn, _Conn) and year == 2023 and source == "orchestrator"
    assert titles == ["Did you file it?"]

    # answered turn: no event, factory never opened
    assert hook(user_text="Did you file it?", assistant_text="Yes, I filed it.") == []
    assert log == ["enter", "exit"]

    # explicit year override
    hook(user_text="Did you file it?", assistant_text="", year=2020)
    assert opened[-1][1] == 2020


def test_make_hook_factory_failure_never_raises() -> None:
    def bad_factory() -> Any:
        raise RuntimeError("no db")

    sink: list[dict[str, Any]] = []
    hook = make_post_run_question_hook(conn_factory=bad_factory, event_sink=sink, open_items_fn=lambda *a, **k: None)
    assert len(hook(user_text="Did you file it?", assistant_text="")) == 1
    assert len(sink) == 1


# --- bounded scan ---------------------------------------------------------------------------


def test_question_scan_matches_the_replaced_regex_on_mixed_lines() -> None:
    import random
    import re

    from finance_cli.gateway.interceptors import _question_segments

    replaced = re.compile(r"[^?\n]*\?(?=[\s\"')\]]|$)")
    rng = random.Random(7)
    alphabet = "ab ?\"')]x.\t"
    for _ in range(2000):
        line = "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 30)))
        assert list(_question_segments(line)) == [m.group(0) for m in replaced.finditer(line)], line


@pytest.mark.parametrize(
    "shape",
    [
        "x" * 900_000,  # one huge line with no "?" (the shape that held the gateway's loop)
        "QUJDREVGR0hJSktMTU5PUFFS" * 37_500,  # base64-like run
        "." * 900_000,
        "1" * 900_000,
        " " * 900_000,
        "a?b" * 300_000,  # many "?" that do not end a question
        ("lorem ipsum dolor " * 50 + "\n") * 1_000,  # many long lines
    ],
)
def test_question_hook_is_linear_on_adversarial_text(shape: str) -> None:
    import time

    started = time.perf_counter()
    detect_unanswered_user_questions(shape, "Here is the answer.", had_tool_calls=False)
    # Linear: well under a second for ~900k characters (the regex took ~25 minutes on the first shape).
    assert time.perf_counter() - started < 2.0
