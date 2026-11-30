from __future__ import annotations

import json
from pathlib import Path

import pytest

from finance_cli.redaction import redact_text


def _load_corpus() -> list[dict[str, str]]:
    path = Path(__file__).parent / "fixtures" / "redaction_corpus.json"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.mark.parametrize("case", _load_corpus(), ids=lambda case: case["id"])
def test_redaction_corpus(case: dict[str, str]) -> None:
    assert redact_text(case["input"]) == case["expected"]


def test_email_redaction_matches_the_replaced_regex() -> None:
    import random
    import re

    from finance_cli.redaction import _redact_emails

    replaced = re.compile(r"(?<![A-Za-z0-9._+-])[^@/\s]+@[A-Za-z0-9.-]+\.[A-Za-z0-9]+(?![A-Za-z0-9])")
    rng = random.Random(11)
    alphabet = "ab1.-_+=@/ !x"
    for _ in range(5000):
        text = "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 40)))
        assert _redact_emails(text) == replaced.sub("[EMAIL]", text), text


@pytest.mark.parametrize(
    "text",
    ["=" * 400_000, "a" * 400_000, "a@" * 200_000, "a@" + "a." * 200_000 + " ", "x" * 200_000 + "@" + "-" * 200_000],
)
def test_redaction_is_linear_on_long_browser_text(text: str) -> None:
    # The frontend-log endpoint redacts browser-sent text; the email pattern this replaced took 0.33 s for 12,500 "=".
    import time

    started = time.perf_counter()
    redact_text(text)
    assert time.perf_counter() - started < 2.0
