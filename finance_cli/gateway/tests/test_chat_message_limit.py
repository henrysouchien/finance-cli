"""The gateway refuses a chat message over `MAX_CHAT_MESSAGE_CHARS` for every caller (Telegram, remote MCP)."""

from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from finance_cli.gateway.config import MAX_CHAT_MESSAGE_CHARS
from finance_cli.gateway.server import ChatMessageLengthMiddleware


def _app(seen: list[dict]) -> FastAPI:
    app = FastAPI()

    @app.post("/api/chat")
    async def chat(request: Request) -> dict:
        seen.append(await request.json())
        return {"ok": True}

    app.add_middleware(ChatMessageLengthMiddleware)
    return app


def _body(text: str) -> dict:
    return {"messages": [{"role": "user", "content": "earlier"}, {"role": "assistant", "content": "ok"}, {"role": "user", "content": text}]}


def test_a_message_over_the_limit_never_reaches_the_chat_route() -> None:
    seen: list[dict] = []
    with TestClient(_app(seen)) as client:
        response = client.post("/api/chat", json=_body("x" * (MAX_CHAT_MESSAGE_CHARS + 1)))

    assert response.status_code == 413
    assert response.json() == {
        "error": "message_too_long",
        "message": (
            f"This message is too long ({MAX_CHAT_MESSAGE_CHARS + 1:,} characters; the limit is "
            f"{MAX_CHAT_MESSAGE_CHARS:,}). Shorten it and send again."
        ),
        "length": MAX_CHAT_MESSAGE_CHARS + 1,
        "limit": MAX_CHAT_MESSAGE_CHARS,
    }
    assert seen == []


def test_a_message_at_the_limit_reaches_the_chat_route_unchanged() -> None:
    seen: list[dict] = []
    body = _body("x" * MAX_CHAT_MESSAGE_CHARS)
    with TestClient(_app(seen)) as client:
        response = client.post("/api/chat", json=body)

    assert response.status_code == 200
    assert seen == [body]


def test_text_blocks_count_toward_the_limit() -> None:
    seen: list[dict] = []
    half = MAX_CHAT_MESSAGE_CHARS // 2 + 1
    body = {"messages": [{"role": "user", "content": [{"type": "text", "text": "x" * half}, {"type": "text", "text": "y" * half}]}]}
    with TestClient(_app(seen)) as client:
        assert client.post("/api/chat", json=body).status_code == 413
    assert seen == []
