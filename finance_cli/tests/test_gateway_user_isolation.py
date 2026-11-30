"""Two users on one gateway: every finance tool call lands in its own user's ledger and uploads, whichever path
dispatched it, and no path argument reaches outside the caller's own uploads or backups.

Drives the real `UserScopedDispatcher` on the gateway's default MCP client (`_LazyInProcessMcpManager`, the finance
tools in process) the way the runner does: `prepare_tool_call_async` then `dispatch_prepared`. Until this fix the
runner path sent no user context, so a web chat call ran on the process's default ledger and a `_user_db_path` the
model wrote reached another user's ledger.
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from agent_gateway.tool_dispatcher import ToolDispatcher
from agent_gateway.tool_policy_registry import PreparedToolCall

from finance_cli import approval_context
from finance_cli.db import connect, initialize_database
from finance_cli.gateway import server as gateway_server
from finance_cli.user_provisioning import provision_user, user_db_path, user_rules_path


@pytest.fixture()
def users(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, dict[str, str]]:
    default_db = tmp_path / "process-default" / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(default_db))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    monkeypatch.setenv("FINANCE_CLI_HOME", str(tmp_path / "home"))
    initialize_database(default_db)
    rules = tmp_path / "rules.yaml"
    rules.write_text("keyword_rules: []\n", encoding="utf-8")
    out: dict[str, dict[str, str]] = {"default": {"_user_db_path": str(default_db)}}
    for uid in ("101", "202"):
        provision_user(data_root=tmp_path / "users", user_id=uid, template_rules_path=rules)
        db = user_db_path(tmp_path / "users", uid)
        (db.parent / "uploads").mkdir(exist_ok=True)
        (db.parent / "backups").mkdir(exist_ok=True)
        out[uid] = {
            "_user_id": uid,
            "_user_db_path": str(db),
            "_user_rules_path": str(user_rules_path(tmp_path / "users", uid)),
            "_user_uploads_dir": str(db.parent / "uploads"),
            "_user_role": "owner",
            "_storage_mode": "local",
        }
    return out


def _dispatcher(users, uid: str, *, ask=None) -> gateway_server.UserScopedDispatcher:
    async def approve(_request):
        return SimpleNamespace(approved=True, reason=None, allow_tool_type=False)

    return gateway_server.UserScopedDispatcher(
        mcp_client=gateway_server._LazyInProcessMcpManager(SimpleNamespace(data_root=None)),
        needs_approval=(lambda *_a, **_k: True) if ask is not False else (lambda *_a, **_k: False),
        request_approval=approve,
        run_context=gateway_server._finance_run_context(
            user_id=uid, request_id=f"r-{uid}", session_id=f"s-{uid}", channel="web", role="owner"
        ),
        user_paths=users[uid],
    )


def _as_runner(dispatcher, call_id: str, name: str, args: dict):
    async def run():
        prepared = await dispatcher.prepare_tool_call_async(name, args)
        return await dispatcher.dispatch_prepared(call_id, name, prepared)

    return asyncio.run(run())


def _goals(users, who: str) -> list[str]:
    with connect(Path(users[who]["_user_db_path"])) as conn:
        return [row[0] for row in conn.execute("SELECT name FROM goals ORDER BY name")]


def test_each_users_web_call_with_its_approval_card_lands_in_its_own_ledger(users) -> None:
    for uid in ("101", "202"):
        result, error = _as_runner(_dispatcher(users, uid), f"c-{uid}", "goal_set", {"name": f"Goal of {uid}", "target": 100})
        assert error is None, error

    assert _goals(users, "101") == ["Goal of 101"]
    assert _goals(users, "202") == ["Goal of 202"]
    assert _goals(users, "default") == []


def test_a_user_context_the_model_writes_never_reaches_another_users_ledger(users) -> None:
    forged = {key: value for key, value in users["202"].items() if key.startswith("_user_")}
    _result, error = _as_runner(
        _dispatcher(users, "101"), "c-forged", "goal_set", {"name": "Planted by 101", "target": 1, **forged}
    )

    assert error is None, error
    assert _goals(users, "101") == ["Planted by 101"]
    assert _goals(users, "202") == []


def test_an_attached_file_is_read_by_its_stored_name_from_the_callers_own_uploads(users) -> None:
    for uid in ("101", "202"):
        Path(users[uid]["_user_uploads_dir"], "9f2c.csv").write_text(f"Date,Description,Amount\nowner,{uid},1\n")

    for uid in ("101", "202"):
        result, error = _as_runner(
            _dispatcher(users, uid, ask=False), f"s-{uid}", "statement_normalizer_sample_csv", {"file": "9f2c.csv"}
        )
        assert error is None, error
        assert f"owner,{uid},1" in result["data"]["text"]


def _escapes(users, tmp_path: Path) -> dict[str, str]:
    uploads = Path(users["101"]["_user_uploads_dir"])
    outside = tmp_path / "outside.csv"
    outside.write_text("Date,Description,Amount\nsecret,row,1\n")
    for area in (uploads, uploads.parent / "backups"):
        (area / "link.csv").symlink_to(outside)
    other = Path(users["202"]["_user_uploads_dir"]) / "theirs.csv"
    other.write_text("Date,Description,Amount\ntheirs,row,1\n")
    return {
        "absolute path outside": str(outside),
        "system file": "/etc/hosts",
        "symlink in uploads pointing out": "link.csv",
        "dot-dot traversal": f"{uploads}/../../../outside.csv",
        "another user's upload": str(other),
        "the ledger itself": users["101"]["_user_db_path"],
    }


# Every gateway tool that takes a path, with the arguments it needs besides the path.
_PATH_TOOLS = [
    ("ingest_csv", "file", {"institution": "auto"}),
    ("ingest_statement", "file", {}),
    ("normalizer_detect", "file", {}),
    ("normalizer_validate", "file", {"institution": "chase"}),
    ("statement_normalizer_sample_csv", "file", {}),
    ("statement_normalizer_status", "file", {}),
    ("statement_normalizer_test", "file", {"institution": "chase"}),
    ("ledger_replay_delta", "delta_file", {}),
    ("db_backup_verify", "bundle_path", {}),
    ("db_import_preferences", "bundle_path", {}),
]


@pytest.mark.parametrize(("tool", "arg", "extra"), _PATH_TOOLS, ids=[tool for tool, _, _ in _PATH_TOOLS])
def test_no_path_argument_leaves_the_callers_own_area(users, tmp_path: Path, tool: str, arg: str, extra: dict) -> None:
    for label, path in _escapes(users, tmp_path).items():
        result, error = _as_runner(_dispatcher(users, "101", ask=False), f"e-{tool}", tool, {arg: path, **extra})
        message = str((error or {}).get("message") or (result or {}).get("message") or "")
        assert "must be within the user" in message, (label, result, error)
        assert "secret" not in str(result) and "theirs" not in str(result), label


def test_the_approval_hash_covers_the_models_arguments_only_and_is_the_same_for_every_user(users) -> None:
    args = {"name": "Emergency fund", "target": 5000, "_approval_reason": "Saving for emergencies"}
    hashes = set()
    for uid in ("101", "202"):
        dispatcher = _dispatcher(users, uid)
        prepared = asyncio.run(dispatcher.prepare_tool_call_async("goal_set", args))
        # The approval lifecycle hashes the prepared call: the model's arguments, with no user context in them.
        assert prepared.prepared_input == args
        hashes.add(dispatcher._redact_for_approval_request("goal_set", dict(prepared.prepared_input))[1])
    assert len(hashes) == 1
    assert hashes == {ToolDispatcher._redact_for_approval_request(_dispatcher(users, "101"), "goal_set", dict(args))[1]}


@pytest.mark.parametrize(
    "parked_input",
    [
        {"name": "Parked goal", "target": 300},  # parked by the runner path: the model's arguments
        {"name": "Parked goal", "target": 300, "_user_id": "101", "_user_db_path": "stale"},  # parked via `dispatch`
    ],
    ids=["runner-parked", "dispatch-parked"],
)
def test_a_call_parked_before_the_change_resumes_in_its_users_ledger_with_the_persons_approval(
    users, monkeypatch: pytest.MonkeyPatch, parked_input: dict
) -> None:
    sent: list = []
    dispatcher = _dispatcher(users, "101")
    real_call = dispatcher._mcp._inner.call_tool

    async def record_then_call(name, tool_input, *a, **k):
        sent.append(tool_input)
        return await real_call(name, tool_input, *a, **k)

    async def resumed(self, tool_call_id, tool_name, prepared_call, **kwargs):
        # The upstream resume, after it verified the vote against the parked call's hash, runs the parked call.
        return await self._mcp.call_tool(tool_name, prepared_call)

    monkeypatch.setattr(ToolDispatcher, "_dispatch_prepared_with_approval", resumed)
    monkeypatch.setattr(dispatcher._mcp._inner, "call_tool", record_then_call, raising=False)
    from datetime import datetime, timezone

    vote = SimpleNamespace(
        decision="approved", decided_at=datetime(2026, 11, 29, 9, tzinfo=timezone.utc), channel="web",
        approval_id="appr-1", decider_id="101", decision_reason=None,
    )
    result, error = asyncio.run(
        dispatcher._dispatch_prepared_with_approval(
            "c-parked", "goal_set", PreparedToolCall(dict(parked_input), "mcp"),
            executable_approval=SimpleNamespace(decision=vote),
        )
    )

    assert error is None, error
    assert _goals(users, "101") == ["Parked goal"]
    assert sent[0].prepared_input["_user_db_path"] == users["101"]["_user_db_path"]
    assert sent[0].prepared_input[approval_context.APPROVAL_ARG]["surface"] == "web_card"
