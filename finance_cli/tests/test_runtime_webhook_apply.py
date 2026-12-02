from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
import json
from pathlib import Path
import sqlite3
from threading import Event
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient

import pytest

from finance_cli.runtime_webhook_apply import PROCESS_BOOT_ID, apply_idempotent, key_applied

OPERATION_LOG_SQL = (Path(__file__).resolve().parents[1] / "migrations" / "067_operation_log.sql").read_text(
    encoding="utf-8"
)


@pytest.fixture()
def conn(tmp_path):
    connection = sqlite3.connect(tmp_path / "ledger.sqlite3", check_same_thread=False)
    connection.row_factory = sqlite3.Row
    connection.executescript(OPERATION_LOG_SQL)
    connection.execute("CREATE TABLE applied (n INTEGER)")
    connection.commit()
    yield connection
    connection.close()


def _log_rows(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT op_type, surface, idempotency_key, request_json, result_json FROM _operation_log ORDER BY id"
    ).fetchall()


def _record_replay_result(conn: sqlite3.Connection, key: str, result: dict) -> None:
    conn.execute(
        """INSERT INTO _operation_log
           (op_type, surface, status, started_at, finished_at, idempotency_key, result_json)
           VALUES ('webhook_replay', 'webhook', 'success', datetime('now'), datetime('now'), ?, ?)""",
        (key, json.dumps(result)),
    )
    conn.commit()


@pytest.mark.parametrize(
    ("result", "applied"),
    [
        ({"status": "started", "boot_id": PROCESS_BOOT_ID}, False),
        ({"status": "started", "boot_id": "previous-boot"}, False),
        ({"status": "started"}, False),
        ({"status": "applied"}, True),
        ({}, True),
        ({"status": "failed"}, False),
        ({"unrecognized": True}, False),
    ],
)
def test_key_applied_requires_completed_result(conn, result, applied) -> None:
    _record_replay_result(conn, "predicate", result)

    assert key_applied(conn, "predicate") is applied
    assert key_applied(conn, "absent") is False
    assert key_applied(conn, "") is False


def test_key_applied_propagates_non_sqlite_connection_error() -> None:
    class BrokenConnection:
        def execute(self, *args):
            raise RuntimeError("storage unavailable")

    with pytest.raises(RuntimeError, match="storage unavailable"):
        key_applied(BrokenConnection(), "predicate")


@pytest.mark.parametrize("applied_first", [False, True])
@pytest.mark.parametrize("completed_result", [{}, {"status": "applied"}])
def test_applied_row_wins_over_stale_claim(conn, applied_first, completed_result) -> None:
    results = [{"status": "started", "boot_id": "previous-boot"}, completed_result]
    if applied_first:
        results.reverse()
    for result in results:
        _record_replay_result(conn, "finished", result)

    assert key_applied(conn, "finished") is True
    result = apply_idempotent(
        conn, idempotency_key="finished", source="telegram", queue_id=6,
        apply=lambda c: pytest.fail("an applied row must prevent reapplication"),
    )

    assert result == {"status": "duplicate", "idempotency_key": "finished"}
    assert conn.in_transaction is False
    assert conn.execute("SELECT COUNT(*) FROM applied").fetchone()[0] == 0
    assert [json.loads(row["result_json"]) for row in _log_rows(conn)] == [completed_result]
    assert key_applied(conn, "finished") is True


@pytest.mark.parametrize("applied_first", [False, True])
def test_applied_row_wins_over_same_boot_claim(conn, applied_first) -> None:
    claim = {"status": "started", "boot_id": PROCESS_BOOT_ID}
    results = [claim, {}]
    if applied_first:
        results.reverse()
    for result in results:
        _record_replay_result(conn, "finished", result)
    _record_replay_result(conn, "finished", {"status": "started", "boot_id": "old-boot"})

    assert key_applied(conn, "finished") is True
    result = apply_idempotent(
        conn, idempotency_key="finished", source="telegram", queue_id=6,
        apply=lambda c: pytest.fail("an applied row must beat a same-boot claim"),
    )

    assert result == {"status": "duplicate", "idempotency_key": "finished"}
    assert conn.in_transaction is False
    assert [json.loads(row["result_json"]) for row in _log_rows(conn)] == results


def test_all_stale_claims_are_replaced_before_applying(conn) -> None:
    for boot_id in ["old-boot", "older-boot", None]:
        _record_replay_result(conn, "stale", {"status": "started", "boot_id": boot_id})
    unrelated_claim = {"status": "started", "boot_id": "unrelated-boot"}
    _record_replay_result(conn, "other-key", unrelated_claim)

    def apply(c: sqlite3.Connection) -> dict:
        claims = c.execute(
            "SELECT result_json FROM _operation_log WHERE idempotency_key = 'stale'"
        ).fetchall()
        assert [json.loads(row[0]) for row in claims] == [
            {"status": "started", "boot_id": PROCESS_BOOT_ID}
        ]
        return {}

    result = apply_idempotent(
        conn, idempotency_key="stale", source="telegram", queue_id=6, apply=apply,
    )

    assert result == {"status": "applied", "idempotency_key": "stale"}
    assert conn.in_transaction is False
    assert [json.loads(row["result_json"]) for row in _log_rows(conn)] == [
        unrelated_claim, {"status": "applied"}
    ]


@pytest.mark.parametrize("current_first", [False, True])
def test_same_boot_claim_wins_over_stale_claim(conn, current_first) -> None:
    claims = [
        {"status": "started", "boot_id": "old-boot"},
        {"status": "started", "boot_id": PROCESS_BOOT_ID},
    ]
    if current_first:
        claims.reverse()
    for claim in claims:
        _record_replay_result(conn, "current", claim)

    result = apply_idempotent(
        conn, idempotency_key="current", source="telegram", queue_id=6,
        apply=lambda c: pytest.fail("a same-boot claim must prevent reapplication"),
    )

    assert result == {"status": "in_progress", "idempotency_key": "current"}
    assert conn.in_transaction is False
    assert [json.loads(row["result_json"]) for row in _log_rows(conn)] == claims
    assert key_applied(conn, "current") is False


# The value is this process's boot id, so its test id is fixed: workers collecting in parallel must agree on names.
@pytest.mark.parametrize("boot_id", [None, f"previous-{PROCESS_BOOT_ID}"], ids=["no_boot_id", "previous_boot"])
def test_stale_started_claim_is_reapplied(conn, boot_id) -> None:
    previous = {"status": "started"}
    if boot_id is not None:
        previous["boot_id"] = boot_id
    _record_replay_result(conn, "stale", previous)
    stale_id = conn.execute("SELECT id FROM _operation_log").fetchone()[0]

    def apply(c: sqlite3.Connection) -> dict:
        claim = c.execute("SELECT id, result_json FROM _operation_log").fetchone()
        assert claim["id"] != stale_id
        assert json.loads(claim["result_json"]) == {"status": "started", "boot_id": PROCESS_BOOT_ID}
        assert key_applied(c, "stale") is False
        c.execute("INSERT INTO applied (n) VALUES (1)")
        return {"retried": True}

    result = apply_idempotent(
        conn, idempotency_key="stale", source="telegram", queue_id=6, apply=apply,
    )

    assert result == {"status": "applied", "idempotency_key": "stale", "retried": True}
    assert conn.in_transaction is False
    assert conn.execute("SELECT COUNT(*) FROM applied").fetchone()[0] == 1
    assert len(_log_rows(conn)) == 1
    assert key_applied(conn, "stale") is True


def test_same_boot_started_claim_stays_in_progress(conn) -> None:
    claim = {"status": "started", "boot_id": PROCESS_BOOT_ID}
    _record_replay_result(conn, "current", claim)

    result = apply_idempotent(
        conn, idempotency_key="current", source="telegram", queue_id=6,
        apply=lambda c: pytest.fail("same-boot claim must not be reapplied"),
    )

    assert result == {"status": "in_progress", "idempotency_key": "current"}
    assert conn.in_transaction is False
    assert conn.execute("SELECT COUNT(*) FROM applied").fetchone()[0] == 0
    assert json.loads(_log_rows(conn)[0]["result_json"]) == claim
    assert key_applied(conn, "current") is False


@pytest.mark.parametrize("result", [{}, {"status": "applied"}])
def test_key_applied_rejects_error_operation(conn, result) -> None:
    _record_replay_result(conn, "failed-operation", result)
    conn.execute("UPDATE _operation_log SET status = 'error' WHERE idempotency_key = 'failed-operation'")
    conn.commit()

    assert key_applied(conn, "failed-operation") is False


def test_apply_once_records_operation_log_row(conn) -> None:
    def apply(c: sqlite3.Connection) -> dict:
        c.execute("INSERT INTO applied (n) VALUES (1)")
        return {"rows": 1}

    result = apply_idempotent(conn, idempotency_key="plaid:abc", source="plaid", queue_id=7, apply=apply)

    assert result["status"] == "applied"
    assert result["rows"] == 1
    assert conn.in_transaction is False
    assert conn.execute("SELECT COUNT(*) FROM applied").fetchone()[0] == 1
    rows = _log_rows(conn)
    assert len(rows) == 1
    assert rows[0]["op_type"] == "webhook_replay"
    assert rows[0]["surface"] == "webhook"
    assert rows[0]["idempotency_key"] == "plaid:abc"
    assert '"queue_id": 7' in rows[0]["request_json"]
    assert '"source": "plaid"' in rows[0]["request_json"]
    assert json.loads(rows[0]["result_json"]) == {"status": "applied"}


def test_duplicate_second_call_does_not_apply(conn) -> None:
    calls: list[int] = []

    def apply(c: sqlite3.Connection) -> dict:
        calls.append(1)
        c.execute("INSERT INTO applied (n) VALUES (1)")
        return {}

    first = apply_idempotent(conn, idempotency_key="telegram:9", source="telegram", queue_id=1, apply=apply)
    second = apply_idempotent(conn, idempotency_key="telegram:9", source="telegram", queue_id=1, apply=apply)

    assert first["status"] == "applied"
    assert second == {"status": "duplicate", "idempotency_key": "telegram:9"}
    assert calls == [1]
    assert conn.execute("SELECT COUNT(*) FROM applied").fetchone()[0] == 1
    assert len(_log_rows(conn)) == 1
    assert conn.in_transaction is False


def test_apply_exception_rolls_back_and_records_nothing(conn) -> None:
    def apply(c: sqlite3.Connection) -> dict:
        c.execute("INSERT INTO applied (n) VALUES (1)")
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        apply_idempotent(conn, idempotency_key="plaid:fail", source="plaid", queue_id=3, apply=apply)

    assert conn.in_transaction is False
    assert conn.execute("SELECT COUNT(*) FROM applied").fetchone()[0] == 0
    assert _log_rows(conn) == []

    # The key is free again: a retry applies for real.
    retry = apply_idempotent(
        conn, idempotency_key="plaid:fail", source="plaid", queue_id=3, apply=lambda c: {"ok": True}
    )
    assert retry["status"] == "applied"
    assert len(_log_rows(conn)) == 1


def test_open_transaction_is_refused(conn) -> None:
    conn.execute("INSERT INTO applied (n) VALUES (5)")
    assert conn.in_transaction is True
    with pytest.raises(RuntimeError, match="no open transaction"):
        apply_idempotent(conn, idempotency_key="k", source="plaid", queue_id=None, apply=lambda c: {})


def test_handler_commit_then_exception_releases_claim_for_retry(conn) -> None:
    def apply(c: sqlite3.Connection) -> dict:
        c.execute("INSERT INTO applied (n) VALUES (1)")
        c.commit()
        assert json.loads(_log_rows(c)[0]["result_json"]) == {
            "status": "started", "boot_id": PROCESS_BOOT_ID,
        }
        raise RuntimeError("failed after committing")

    with pytest.raises(RuntimeError, match="failed after committing"):
        apply_idempotent(conn, idempotency_key="telegram:mid-commit", source="telegram", queue_id=3, apply=apply)

    assert conn.in_transaction is False
    assert conn.execute("SELECT COUNT(*) FROM applied").fetchone()[0] == 1
    assert _log_rows(conn) == []

    def retry(c: sqlite3.Connection) -> dict:
        c.execute("INSERT INTO applied (n) VALUES (2)")
        return {"retried": True}

    result = apply_idempotent(
        conn, idempotency_key="telegram:mid-commit", source="telegram", queue_id=3, apply=retry
    )
    assert result["status"] == "applied" and result["retried"] is True
    assert conn.execute("SELECT COUNT(*) FROM applied").fetchone()[0] == 2
    assert json.loads(_log_rows(conn)[0]["result_json"]) == {"status": "applied"}


def test_concurrent_apply_claim_survives_handler_commit(conn) -> None:
    entered = Event()
    finish = Event()
    path = conn.execute("PRAGMA database_list").fetchone()[2]

    def first_request() -> dict:
        with sqlite3.connect(path) as other:
            def apply(c: sqlite3.Connection) -> dict:
                c.execute("INSERT INTO applied (n) VALUES (1)")
                c.commit()
                entered.set()
                assert finish.wait(10), "concurrent request never finished"
                return {}

            return apply_idempotent(
                other, idempotency_key="telegram:concurrent", source="telegram", queue_id=4, apply=apply
            )

    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(first_request)
        try:
            assert entered.wait(10), "handler never entered"

            def unexpected_apply(c: sqlite3.Connection) -> dict:
                pytest.fail("a concurrent request entered the already-claimed handler")

            second = apply_idempotent(
                conn, idempotency_key="telegram:concurrent", source="telegram", queue_id=4, apply=unexpected_apply
            )
            assert second == {"status": "in_progress", "idempotency_key": "telegram:concurrent"}
        finally:
            finish.set()
        assert first.result(timeout=10)["status"] == "applied"

    assert conn.execute("SELECT COUNT(*) FROM applied").fetchone()[0] == 1
    assert len(_log_rows(conn)) == 1
    assert json.loads(_log_rows(conn)[0]["result_json"]) == {"status": "applied"}
    again = apply_idempotent(
        conn, idempotency_key="telegram:concurrent", source="telegram", queue_id=4, apply=unexpected_apply
    )
    assert again["status"] == "duplicate"


def test_legacy_success_record_is_duplicate(conn) -> None:
    conn.execute(
        """INSERT INTO _operation_log
           (op_type, surface, status, started_at, finished_at, idempotency_key)
           VALUES ('webhook_replay', 'webhook', 'success', datetime('now'), datetime('now'), 'legacy')"""
    )
    conn.commit()
    result = apply_idempotent(
        conn, idempotency_key="legacy", source="plaid", queue_id=5,
        apply=lambda c: pytest.fail("legacy applied key must not run again"),
    )
    assert result == {"status": "duplicate", "idempotency_key": "legacy"}


@pytest.fixture()
def runtime_client(conn):
    from server.dependencies import get_settings
    from server.routers import runtime_internal_router

    app = FastAPI()
    app.include_router(runtime_internal_router.router)
    path = Path(conn.execute("PRAGMA database_list").fetchone()[2])
    settings = SimpleNamespace(data_root=path.parent, local_user_id="9001")
    app.dependency_overrides[get_settings] = lambda: settings

    def ledger():
        yield conn

    app.dependency_overrides[runtime_internal_router._local_ledger_conn] = ledger
    with TestClient(app, client=("10.1.2.3", 50000)) as client:
        yield client


def test_webhook_route_applies_and_duplicates_with_durable_header(runtime_client, conn, monkeypatch) -> None:
    from server.routers import runtime_internal_router

    monkeypatch.setattr(runtime_internal_router, "barrier_mode", lambda **kwargs: "runtime")
    monkeypatch.setattr(runtime_internal_router, "commit_barrier", lambda **kwargs: {"durable": True})

    def apply_event(source, payload, *, conn, **kwargs):
        conn.execute("INSERT INTO applied (n) VALUES (1)")
        conn.commit()

    monkeypatch.setattr(runtime_internal_router, "apply_webhook_event", apply_event)
    body = {"source": "plaid", "payload": {}, "idempotency_key": "plaid:sha:queue:7", "queue_id": 7}
    for expected in ("applied", "duplicate"):
        response = runtime_client.post("/api/internal/webhook-apply", json=body)
        assert response.status_code == 200, response.text
        assert response.json()["status"] == expected
        assert response.headers["X-CashNerd-Durable"] == "true"
    assert conn.execute("SELECT COUNT(*) FROM applied").fetchone()[0] == 1


@pytest.mark.parametrize("first_status", ["applied", "duplicate"])
def test_webhook_route_flush_timeout_retries_barrier_without_reapplying(
    runtime_client, conn, monkeypatch, first_status
) -> None:
    from finance_cli import durability
    from server.routers import runtime_internal_router

    url = "http://127.0.0.1:8090/internal/flush"
    monkeypatch.setenv("CASHNERD_RUNTIME_FLUSH_URL", url)
    requests = []
    calls = []
    body = {
        "source": "telegram",
        "payload": {"update_id": 42, "message": {"text": "record expense"}},
        "idempotency_key": "telegram:42:queue:9",
        "queue_id": 9,
    }

    def urlopen(request, *, timeout):
        requests.append((request.full_url, request.method, timeout))
        if len(requests) == 1:
            raise TimeoutError("flush timed out")
        return BytesIO(json.dumps({"durable": True}).encode())

    def apply_event(source, payload, *, conn, **kwargs):
        calls.append((source, payload))
        conn.execute("INSERT INTO applied (n) VALUES (1)")
        conn.commit()

    monkeypatch.setattr(durability.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(runtime_internal_router, "apply_webhook_event", apply_event)
    if first_status == "duplicate":
        apply_idempotent(
            conn,
            idempotency_key=body["idempotency_key"],
            source=body["source"],
            queue_id=body["queue_id"],
            apply=lambda c: apply_event(body["source"], body["payload"], conn=c),
        )

    first = runtime_client.post("/api/internal/webhook-apply", json=body)
    assert first.status_code == 503, first.text
    assert first.headers["X-CashNerd-Durable"] == "computed_but_not_durable"
    assert first.json() == {
        "status": first_status,
        "idempotency_key": body["idempotency_key"],
        "durable": False,
        "durability": {
            "durable": False,
            "status": "computed_but_not_durable",
            "reason": "flush_unreachable",
        },
    }
    rows = _log_rows(conn)
    assert len(rows) == 1
    assert rows[0]["idempotency_key"] == body["idempotency_key"]
    assert json.loads(rows[0]["result_json"]) == {"status": "applied"}
    assert calls == [(body["source"], body["payload"])]
    assert conn.execute("SELECT COUNT(*) FROM applied").fetchone()[0] == 1
    assert requests == [(url, "POST", durability.RUNTIME_FLUSH_TIMEOUT_SECONDS)]

    second = runtime_client.post("/api/internal/webhook-apply", json=body)
    assert second.status_code == 200, second.text
    assert second.headers["X-CashNerd-Durable"] == "true"
    assert second.json() == {
        "status": "duplicate",
        "idempotency_key": body["idempotency_key"],
        "durable": True,
    }
    assert requests == [(url, "POST", durability.RUNTIME_FLUSH_TIMEOUT_SECONDS)] * 2
    assert calls == [(body["source"], body["payload"])]
    assert conn.execute("SELECT COUNT(*) FROM applied").fetchone()[0] == 1
    rows = _log_rows(conn)
    assert len(rows) == 1
    assert json.loads(rows[0]["result_json"]) == {"status": "applied"}


def test_webhook_route_in_progress_is_409_without_flush(runtime_client, conn, monkeypatch) -> None:
    from server.routers import runtime_internal_router

    _record_replay_result(conn, "claimed", {"status": "started", "boot_id": PROCESS_BOOT_ID})
    monkeypatch.setattr(runtime_internal_router, "apply_webhook_event", lambda *a, **kw: pytest.fail("claim held"))
    monkeypatch.setattr(runtime_internal_router, "commit_barrier", lambda **kw: pytest.fail("must not flush"))
    response = runtime_client.post(
        "/api/internal/webhook-apply",
        json={"source": "telegram", "payload": {}, "idempotency_key": "claimed", "queue_id": 8},
    )
    assert response.status_code == 409, response.text
    assert response.json() == {"status": "in_progress", "idempotency_key": "claimed"}
    assert "X-CashNerd-Durable" not in response.headers


@pytest.mark.parametrize("durable", [True, False])
def test_flush_route_returns_runtime_adapter_barrier_json(runtime_client, monkeypatch, durable) -> None:
    from finance_cli import durability

    url = "http://127.0.0.1:8090/internal/flush"
    monkeypatch.setenv("CASHNERD_RUNTIME_FLUSH_URL", url)
    outcome = {"durable": durable, "generation": 9, "revision": 12}
    if not durable:
        outcome["status"] = "computed_but_not_durable"
    requests = []

    def urlopen(request, *, timeout):
        requests.append((request.full_url, request.method, timeout))
        return BytesIO(json.dumps(outcome).encode())

    monkeypatch.setattr(durability.urllib.request, "urlopen", urlopen)
    response = runtime_client.post("/api/internal/flush")
    assert response.status_code == 200, response.text
    assert response.json() == outcome
    assert requests == [(url, "POST", durability.RUNTIME_FLUSH_TIMEOUT_SECONDS)]


def test_flush_route_without_configured_barrier_is_not_durable(runtime_client, monkeypatch) -> None:
    from server.routers import runtime_internal_router

    monkeypatch.delenv("CASHNERD_LOCAL_READONLY", raising=False)
    monkeypatch.delenv("CASHNERD_RUNTIME_FLUSH_URL", raising=False)
    monkeypatch.setattr(runtime_internal_router, "commit_barrier", lambda **kwargs: None)
    response = runtime_client.post("/api/internal/flush")
    assert response.status_code == 200, response.text
    assert response.json() == {"durable": False}


def test_flush_route_refuses_shadow_without_calling_barrier(runtime_client, monkeypatch) -> None:
    from server.routers import runtime_internal_router

    monkeypatch.setenv("CASHNERD_LOCAL_READONLY", "1")
    monkeypatch.delenv("CASHNERD_RUNTIME_FLUSH_URL", raising=False)
    monkeypatch.setattr(runtime_internal_router, "commit_barrier", lambda **kw: pytest.fail("shadow must not flush"))
    response = runtime_client.post("/api/internal/flush")
    assert response.status_code == 409
    assert response.json() == {"detail": "shadow_mode"}
