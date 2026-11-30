from __future__ import annotations

import hashlib

import pytest

from finance_cli.telegram_bot import compaction as compaction_module
from finance_cli.telegram_bot.compaction import TELEGRAM_COMPACTION, WEB_COMPACTION


def _message(role: str, content: str) -> dict[str, str]:
    return {"role": role, "content": content}


def test_estimate_tokens_uses_chars_divided_by_four() -> None:
    messages = [
        _message("user", "abcd"),
        _message("assistant", "abcde"),
        _message("user", ""),
    ]

    assert compaction_module.estimate_tokens(messages, TELEGRAM_COMPACTION) == 3


def test_needs_compaction_is_false_below_thresholds() -> None:
    messages = [_message("user" if index % 2 == 0 else "assistant", f"m{index}") for index in range(10)]

    assert compaction_module.needs_compaction(messages, TELEGRAM_COMPACTION) is False


def test_needs_compaction_triggers_on_token_threshold() -> None:
    messages = [_message("user", "x" * 240001)] + [_message("assistant", "") for _ in range(8)]

    assert compaction_module.needs_compaction(messages, TELEGRAM_COMPACTION) is True


def test_needs_compaction_triggers_on_message_threshold() -> None:
    messages = [_message("user" if index % 2 == 0 else "assistant", "x") for index in range(31)]

    assert compaction_module.needs_compaction(messages, TELEGRAM_COMPACTION) is True


def test_build_summary_messages_uses_only_older_messages() -> None:
    messages = [
        _message("user", "old-1"),
        _message("assistant", "old-2"),
        _message("user", "recent-1"),
        _message("assistant", "recent-2"),
        _message("user", "recent-3"),
        _message("assistant", "recent-4"),
        _message("user", "recent-5"),
        _message("assistant", "recent-6"),
    ]

    prompt = compaction_module.build_summary_messages(messages, TELEGRAM_COMPACTION)

    assert prompt == [
        {
            "role": "user",
            "content": (
                "USER: old-1\n\nASSISTANT: old-2\n\n"
                f"{compaction_module.SUMMARY_PROMPT}"
            ),
        }
    ]


def test_apply_compaction_replaces_old_messages_and_keeps_recent() -> None:
    messages = [
        _message("user", "old-1"),
        _message("assistant", "old-2"),
        _message("user", "recent-1"),
        _message("assistant", "recent-2"),
        _message("user", "recent-3"),
        _message("assistant", "recent-4"),
        _message("user", "recent-5"),
        _message("assistant", "recent-6"),
    ]

    compacted = compaction_module.apply_compaction(messages, "Summary text.", TELEGRAM_COMPACTION)

    assert compacted == [
        {"role": "user", "content": "[Previous conversation summary]\nSummary text."},
        {
            "role": "assistant",
            "content": "Understood. I have the context from our previous conversation.",
        },
        _message("user", "recent-1"),
        _message("assistant", "recent-2"),
        _message("user", "recent-3"),
        _message("assistant", "recent-4"),
        _message("user", "recent-5"),
        _message("assistant", "recent-6"),
    ]


def test_build_transcript_truncates_long_content() -> None:
    transcript = compaction_module._build_transcript([_message("user", "x" * 2100)])

    assert transcript == f"USER: {'x' * 2000}..."


_DOTS = "." * 279_000
_B64 = ("QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVo0NTY3ODkwYWJjZGVm" * 5400)[:279_000]
_PROSE = ("lorem ipsum dolor sit amet " * 30 + "\n") * 340


def _alternating(count: int, content) -> list[dict[str, str]]:
    return [_message("user" if i % 2 == 0 else "assistant", content(i)) for i in range(count)]


_TELEGRAM_CASES = {
    "two_dense": [_message("user", "Q" * 70_000), _message("assistant", "ok")] * 2,
    "dots_b64_prose_9": [
        _message("user", _DOTS), _message("assistant", "ok"), _message("user", _B64), _message("assistant", "ok"),
        _message("user", _PROSE), _message("assistant", "ok"), _message("user", "hi"), _message("assistant", "hello"),
        _message("user", "x"),
    ],
    "prose_12": _alternating(12, lambda i: f"message {i} " + "word " * 40),
    "light_31": _alternating(31, lambda i: f"m{i}"),
    "light_8": _alternating(8, lambda _i: "z" * 40_000),
    "heavy_10": _alternating(10, lambda _i: "y" * 30_000),
}

# Decisions of the committed module before the web policy existed, for the histories above: needs_compaction,
# estimate_tokens, messages kept after the summary pair, and the first 16 hex of sha256 of the summary prompt (which
# messages are summarised).
_HEAD_TELEGRAM_DECISIONS = {
    "two_dense": (False, 35002, 0, "af1eecfaa0ca3bee"),
    "dots_b64_prose_9": (True, 208442, 6, "019e02fe3699c9da"),
    "prose_12": (False, 636, 6, "36360166ee76f1c7"),
    "light_31": (True, 31, 6, "c4027548aa53eb85"),
    "light_8": (False, 80000, 6, "b43022d317ab5ca5"),
    "heavy_10": (True, 75000, 6, "da8bc8101e0a3aac"),
}


@pytest.mark.parametrize("case", sorted(_TELEGRAM_CASES))
def test_telegram_policy_decides_exactly_as_the_committed_module(case: str) -> None:
    # Summary-only compaction (w-feb3e2) changed Telegram's compaction turn, not when it compacts or what it keeps;
    # its call sites still pass KEEP_RECENT_MESSAGES to save_compaction.
    history = _TELEGRAM_CASES[case]
    summary = compaction_module.build_summary_messages(history, TELEGRAM_COMPACTION)[0]["content"]
    decided = (
        compaction_module.needs_compaction(history, TELEGRAM_COMPACTION),
        compaction_module.estimate_tokens(history, TELEGRAM_COMPACTION),
        len(compaction_module.apply_compaction(history, "S", TELEGRAM_COMPACTION)) - 2,
        hashlib.sha256(summary.encode()).hexdigest()[:16],
    )
    assert decided == _HEAD_TELEGRAM_DECISIONS[case]


def test_web_counts_dense_text_about_one_token_per_character() -> None:
    # Measured on the model path: 279,000 characters of dots were 271,034 input tokens, of base64-like text 260,765.
    assert compaction_module.estimate_tokens([_message("user", _DOTS)], WEB_COMPACTION) >= 271_034
    assert compaction_module.estimate_tokens([_message("user", _B64)], WEB_COMPACTION) >= 260_765
    assert compaction_module.estimate_tokens([_message("user", _PROSE)], WEB_COMPACTION) < len(_PROSE) / 3


def test_web_summarises_two_dense_messages_instead_of_keeping_them() -> None:
    history = _TELEGRAM_CASES["two_dense"]

    assert compaction_module.needs_compaction(history, WEB_COMPACTION)
    assert WEB_COMPACTION.kept_count(history) == 0
    assert compaction_module.apply_compaction(history, "summary", WEB_COMPACTION)[2:] == []


def test_web_summarises_a_single_dense_turn() -> None:
    history = [_message("user", "Q" * 70_000), _message("assistant", "ok")]

    assert compaction_module.needs_compaction(history, WEB_COMPACTION)
    assert not compaction_module.needs_compaction([_message("user", "hello"), _message("assistant", "hi")], WEB_COMPACTION)


def test_web_summary_makes_progress_and_short_turns_after_it_do_not_summarise_again() -> None:
    # 629b5f39: the kept tail could sit at the trigger, so each of the next short turns summarised again.
    tail = " ".join(["QUJDREVGR0hJSktMTU5P"] * 2_700)  # ~56,000 tokens of base64-like words, under the trigger alone
    history = [_message("user", _B64[:70_000]), _message("assistant", "ok"), _message("user", tail), _message("assistant", "ok")]
    assert compaction_module.needs_compaction(history, WEB_COMPACTION)  # turn N summarises

    history = compaction_module.apply_compaction(history, "summary " * 100, WEB_COMPACTION)
    assert compaction_module.estimate_tokens(history, WEB_COMPACTION) <= compaction_module.COMPACT_TOKEN_THRESHOLD // 2
    for turn in range(3):  # turns N+1..N+3 with short messages
        history += [_message("user", f"Short question {turn}?"), _message("assistant", "A short answer.")]
        assert not compaction_module.needs_compaction(history, WEB_COMPACTION)
