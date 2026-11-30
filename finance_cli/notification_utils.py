import asyncio
import json
import logging
import sqlite3
from typing import Any

try:
    import alerts

    _HAS_ALERTS = True
except ImportError:
    alerts = None  # type: ignore[assignment]
    _HAS_ALERTS = False

from .secrets_store import egress_handle
from .telegram_bot.telegram_api import TelegramAPI, split_message

log = logging.getLogger(__name__)

_ALLOWED_KEYS: dict[str, set[str]] = {
    "telegram": {"chat_id"},
    "imessage": {"target", "service"},
}

_REQUIRED_KEYS: dict[str, str] = {
    "telegram": "chat_id",
    "imessage": "target",
}


def resolve_notification_creds(
    conn: sqlite3.Connection | None,
    channel: str,
    *,
    require: bool = False,
) -> dict[str, str]:
    """Resolve per-user notification creds from DB."""
    if conn is None:
        return {}

    allowed = _ALLOWED_KEYS.get(channel, set())
    required_key = _REQUIRED_KEYS.get(channel)

    try:
        row = conn.execute(
            "SELECT config FROM notification_channels WHERE channel = ?",
            (channel,),
        ).fetchone()
        if row:
            parsed = json.loads(row[0])
            filtered = {k: str(v) for k, v in parsed.items() if k in allowed}
            if required_key and required_key in filtered:
                return filtered
    except sqlite3.OperationalError:
        pass

    if channel == "telegram":
        try:
            tg_row = conn.execute(
                "SELECT chat_id FROM telegram_config WHERE id = 1 AND chat_id IS NOT NULL"
            ).fetchone()
            if tg_row and tg_row[0]:
                return {"chat_id": str(tg_row[0])}
        except sqlite3.OperationalError:
            pass

    if require:
        raise ValueError(
            f"No notification channel configured for '{channel}'. "
            "Use notify_channel_set to add one."
        )
    return {}


def send_notification(
    conn: sqlite3.Connection,
    *,
    channel: str,
    message: str,
    dry_run: bool,
) -> Any:
    """Deliver one notification, or preview it when `dry_run`.

    In a hosted private runtime `TELEGRAM_BOT_TOKEN` is an egress handle, so Telegram goes through
    `TelegramAPI`, which honours `TELEGRAM_API_BASE_URL` (the egress relay) per request. `alerts.send`
    hardcodes api.telegram.org and wants `TELEGRAM_CHAT_ID` in the environment, so it cannot be used there.
    """
    creds = resolve_notification_creds(conn, channel, require=not dry_run)
    if dry_run:
        return {"ok": True, "channel": channel, "dry_run": True, "resolved_creds": creds}

    handle = egress_handle("TELEGRAM_BOT_TOKEN") if channel == "telegram" else None
    if handle:
        return _send_telegram_via_egress(handle, creds["chat_id"], message)

    if not _HAS_ALERTS:
        raise ValueError(
            "alerts module not installed. From the finance_cli checkout, run: "
            'pip install -e "${ALERTS_ROOT:-../alerts}"'
        )
    return alerts.send(message, channel=channel, **creds)


def _send_telegram_via_egress(handle: str, chat_id: str, message: str) -> dict[str, Any]:
    async def _send() -> list[dict[str, Any]]:
        api = TelegramAPI(handle)
        return [await api.send_message(chat_id, chunk) for chunk in split_message(message)]

    # Callers are synchronous (CLI, MCP tool worker threads, the due-work subprocess) and own no event loop,
    # so asyncio.run gives each delivery its own loop. If one is ever called from a running loop, asyncio.run
    # raises, which is the right failure: that caller must hop to a thread, not have us nest a loop.
    results = asyncio.run(_send())
    last = results[-1] if results else {}
    message_id = last.get("message_id")
    return {
        "ok": True,
        "message_id": int(message_id) if isinstance(message_id, int) else None,
        "response": {"ok": True, "result": last},
    }
