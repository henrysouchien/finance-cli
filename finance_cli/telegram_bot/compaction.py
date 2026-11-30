"""Conversation compaction for the web chat and Telegram.

What counts as too long and what is kept word for word is the caller's channel's `CompactionPolicy`:
`TELEGRAM_COMPACTION` (the original rules) or `WEB_COMPACTION`. On every channel compaction is summarisation only:
one gateway turn offered no tool (`gateway.server`'s compaction branch) whose reply replaces the older messages.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:
    from .gateway_client import GatewayClient

COMPACT_TOKEN_THRESHOLD = 60_000
COMPACT_AFTER_MESSAGES = 30
KEEP_RECENT_MESSAGES = 6

SUMMARY_PROMPT = (
    "Summarize this conversation in 2-3 concise paragraphs. Focus on: what was being "
    "worked on, open threads, key decisions or numbers, and any personal facts the user "
    "asked you to remember. Write in third person. Preserve specific amounts, category "
    "names, and action items. Reply with the summary text itself; do not call any tools "
    "(this reply becomes the conversation's memory)."
)

_SUMMARY_PREFIX = "[Previous conversation summary]\n"
_SUMMARY_ACK = "Understood. I have the context from our previous conversation."


# An unbroken run of characters longer than this is counted at one token per character, not four (web).
_DENSE_RUN_CHARS = 16


def _flat_text_tokens(text: str) -> int:
    """Four characters per token."""
    return math.ceil(len(text) / 4)


def _dense_aware_text_tokens(text: str) -> int:
    """Tokens a text may take, erring high: each whitespace-separated word of up to 16 characters at four
    characters per token (prose), each longer unbroken run (base64, hashes, pasted digits or punctuation) at one
    token per character. Measured on the model path (2026-11-29): 279,000 characters of dots were 271,034 input
    tokens and of base64-like text 260,765, where a flat four characters per token said 69,750."""
    return sum(len(word) if len(word) > _DENSE_RUN_CHARS else math.ceil(len(word) / 4) for word in text.split())


def _fixed_keep(messages: list[dict[str, str]], _policy: "CompactionPolicy") -> int:
    """The newest KEEP_RECENT_MESSAGES, whatever their size (none when the history is no longer)."""
    return KEEP_RECENT_MESSAGES if len(messages) > KEEP_RECENT_MESSAGES else 0


# The most the web keeps word for word after a summary. Half the trigger: a summary must buy at least as much new
# conversation as it keeps, so the turns after it do not summarise again until as much new text as the kept tail
# has arrived (the 629b5f39 run kept up to the whole trigger and summarised on each of the next three short turns).
_WEB_KEPT_TOKENS = COMPACT_TOKEN_THRESHOLD // 2


def _token_bounded_keep(messages: list[dict[str, str]], policy: "CompactionPolicy") -> int:
    """The newest whole user/assistant pairs, at most KEEP_RECENT_MESSAGES, holding at most `_WEB_KEPT_TOKENS`
    tokens between them: dense text in the last turns is summarised too."""
    kept = 0
    tokens = 0
    while kept + 2 <= min(KEEP_RECENT_MESSAGES, len(messages)):
        tokens += estimate_tokens(messages[len(messages) - kept - 2 : len(messages) - kept], policy)
        if tokens > _WEB_KEPT_TOKENS:
            break
        kept += 2
    return kept


def _enough_to_shrink_count(messages: list[dict[str, str]], _kept: int) -> bool:
    """At least one message beyond the summary pair and KEEP_RECENT_MESSAGES gets summarised."""
    return len(messages) >= KEEP_RECENT_MESSAGES + 2 + 1


def _anything_to_summarise(messages: list[dict[str, str]], kept: int) -> bool:
    """One message not kept is enough: a single dense turn is worth summarising."""
    return len(messages) > kept


@dataclass(frozen=True)
class CompactionPolicy:
    """How a channel estimates one message's tokens, how many newest messages compaction keeps word for word,
    and when there is enough to summarise."""

    text_tokens: Callable[[str], int]
    keep: Callable[[list[dict[str, str]], "CompactionPolicy"], int]
    enough_to_compact: Callable[[list[dict[str, str]], int], bool]

    def kept_count(self, messages: list[dict[str, str]]) -> int:
        return self.keep(messages, self)


# Telegram (polling bot and webhook): the original rules, byte for byte.
TELEGRAM_COMPACTION = CompactionPolicy(
    text_tokens=_flat_text_tokens, keep=_fixed_keep, enough_to_compact=_enough_to_shrink_count
)
# Web chat: dense pasted text counted near one token per character and kept turns bounded by tokens, so the
# history after compaction stays inside the budget the chat message limit assumes
# (`gateway.config.MAX_CHAT_MESSAGE_CHARS`).
WEB_COMPACTION = CompactionPolicy(
    text_tokens=_dense_aware_text_tokens, keep=_token_bounded_keep, enough_to_compact=_anything_to_summarise
)


def estimate_tokens(messages: list[dict[str, str]], policy: CompactionPolicy) -> int:
    """Estimate the history's tokens with the channel's estimate."""
    return sum(policy.text_tokens(str(m.get("content", ""))) for m in messages)


def needs_compaction(messages: list[dict[str, str]], policy: CompactionPolicy) -> bool:
    """Check if history exceeds compaction thresholds, when the policy finds enough to summarise."""
    if not policy.enough_to_compact(messages, policy.kept_count(messages)):
        return False
    return estimate_tokens(messages, policy) > COMPACT_TOKEN_THRESHOLD or len(messages) > COMPACT_AFTER_MESSAGES


def _older(messages: list[dict[str, str]], policy: CompactionPolicy) -> list[dict[str, str]]:
    return messages[: len(messages) - policy.kept_count(messages)]


def build_summary_messages(messages: list[dict[str, str]], policy: CompactionPolicy) -> list[dict[str, str]]:
    """Build the summary prompt with transcript of older messages."""
    transcript = _build_transcript(_older(messages, policy))
    return [{"role": "user", "content": f"{transcript}\n\n{SUMMARY_PROMPT}"}]


def apply_compaction(messages: list[dict[str, str]], summary: str, policy: CompactionPolicy) -> list[dict[str, str]]:
    """Replace older messages with summary, keeping the policy's recent messages."""
    recent = messages[len(messages) - policy.kept_count(messages) :]
    return [
        {"role": "user", "content": f"{_SUMMARY_PREFIX}{summary}"},
        {"role": "assistant", "content": _SUMMARY_ACK},
        *recent,
    ]


async def request_summary(client: "GatewayClient", messages: list[dict[str, str]], *, user_id: str) -> str:
    """Telegram's compaction turn (polling bot and webhook): the text of one gateway turn that is offered no tool.

    An approval request means the turn was not served as compaction; it is abandoned unanswered, since an approval is
    the user's alone. An error, or a turn that did not complete, raises: half a summary must not retire the history it
    stands for. A reply without text comes back empty for the caller to judge.
    """
    parts: list[str] = []
    completed = False
    async for event in client.stream_chat(
        messages,
        context={"channel": "telegram", "user_id": user_id, "compaction": True},
        user_id=user_id,
    ):
        event_type = str(event.get("type", "") or "")
        if event_type == "text_delta":
            parts.append(str(event.get("text", "") or ""))
        elif event_type == "tool_approval_request":
            raise RuntimeError(f"Compaction asked to run a tool ({event.get('tool_name') or 'unknown'})")
        elif event_type in {"error", "stream_error"}:
            raise RuntimeError(f"Compaction error: {event.get('error', 'unknown')}")
        elif event_type == "stream_complete":
            if event.get("terminal_disposition") != "completed":
                raise RuntimeError(f"Compaction ended {event.get('terminal_disposition') or 'unfinished'}")
            completed = True
    if not completed:
        raise RuntimeError("Compaction stream ended before it completed")
    return "".join(parts).strip()


def _build_transcript(messages: list[dict[str, str]]) -> str:
    """Build a readable transcript from messages, truncating long content."""
    lines = []
    for m in messages:
        role = str(m.get("role", "unknown")).upper()
        content = str(m.get("content", ""))
        if len(content) > 2000:
            content = content[:2000] + "..."
        lines.append(f"{role}: {content}")
    return "\n\n".join(lines)
