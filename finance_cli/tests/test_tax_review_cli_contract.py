"""CLI contract for the 04 review/gate/policy/entry/connect/fetch leaves registered by ``tax_review_cmd``."""

from __future__ import annotations

import argparse
import json
from argparse import Namespace
from pathlib import Path

import pytest

from finance_cli import __main__ as cli_main
from finance_cli import tax_policy
from finance_cli import tax_sources
from finance_cli.commands import agent_cmd, tax_cmd, tax_review_cmd
from finance_cli.db import connect, initialize_database

MUTATING_LEAVES = {
    ("tax", "review", "plan"): "tax.review.plan",
    ("tax", "review", "submit"): "tax.review.submit",
    ("tax", "review", "item"): "tax.review.item",
    ("tax", "review", "item-add"): "tax.review.item-add",
    ("tax", "review", "disposition"): "tax.review.disposition",
    ("tax", "handoff"): "tax.handoff",
    ("tax", "gates", "set"): "tax.gates.set",
    ("tax", "gate-event", "record"): "tax.gate-event.record",
    ("tax", "hostility", "set"): "tax.hostility.set",
    ("tax", "entry", "verify"): "tax.entry.verify",
    ("tax", "presend-packet"): "tax.presend-packet",
    ("tax", "fetch"): "tax.fetch",
}
READ_LEAVES = {
    ("tax", "deadline"): "tax.deadline",
    ("tax", "gates", "show"): "tax.gates.show",
    ("tax", "gate"): "tax.gate",
    ("tax", "hostility", "list"): "tax.hostility.list",
    ("tax", "hostility", "show"): "tax.hostility.show",
    ("tax", "driver-brief"): "tax.driver-brief",
    ("tax", "connect"): "tax.connect",
}
ENVELOPE_KEYS = {"dry_run", "would_change", "plan_hash", "batch_id", "backup_path", "next"}


def _subparsers_action(parser: argparse.ArgumentParser):
    for action in parser._actions:  # noqa: SLF001 - argparse has no public tree API
        if isinstance(action, argparse._SubParsersAction):  # noqa: SLF001
            return action
    return None


def _walk(parser: argparse.ArgumentParser, tokens: tuple[str, ...] = ()):
    action = _subparsers_action(parser)
    if action is None:
        yield tokens, parser
        return
    for name, child in action.choices.items():
        yield from _walk(child, (*tokens, name))


def _flags(parser: argparse.ArgumentParser) -> set[str]:
    return {flag for action in parser._actions for flag in action.option_strings}  # noqa: SLF001


@pytest.fixture(scope="module")
def leaves() -> dict[tuple[str, ...], argparse.ArgumentParser]:
    return {tokens: leaf for tokens, leaf in _walk(cli_main.build_parser()) if tokens[0] == "tax"}


@pytest.fixture()
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    monkeypatch.setenv("FINANCE_CLI_REQUIRE_DB_ENCRYPTION", "off")
    initialize_database(db_path)
    return db_path


def _run(capsys, argv: list[str]) -> tuple[int, dict]:
    code = cli_main.main(argv)
    return code, json.loads(capsys.readouterr().out)


def _row_counts(db_path: Path) -> dict[str, int]:
    with connect(db_path) as conn:
        names = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()]
        return {name: conn.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0] for name in names}


# ---------------------------------------------------------------------------
# Parser contract
# ---------------------------------------------------------------------------


def test_every_04_leaf_is_registered_with_its_command_name(leaves) -> None:
    for tokens, command_name in {**MUTATING_LEAVES, **READ_LEAVES}.items():
        assert tokens in leaves, f"missing leaf {' '.join(tokens)}"
        assert leaves[tokens].get_default("command_name") == command_name


@pytest.mark.parametrize("tokens", sorted(MUTATING_LEAVES))
def test_mutating_leaves_have_commit_and_reason_and_no_dry_run(leaves, tokens) -> None:
    leaf = leaves[tokens]
    assert {"--commit", "--reason"} <= _flags(leaf)
    assert "--dry-run" not in _flags(leaf)
    assert leaf.get_default("commit") is False
    assert leaf.get_default("_dual_path_leaf") is False


@pytest.mark.parametrize("tokens", sorted(READ_LEAVES))
def test_read_leaves_have_no_mutation_flags(leaves, tokens) -> None:
    assert not ({"--commit", "--reason", "--dry-run"} & _flags(leaves[tokens]))


def test_review_gate_and_entry_leaves_are_prep_gated_when_declared(leaves) -> None:
    gated = [tokens for tokens, name in {**MUTATING_LEAVES, **READ_LEAVES}.items() if name in tax_cmd.GATED_TAX_LEAVES]
    assert gated, "expected review/handoff/entry/presend leaves in GATED_TAX_LEAVES"
    for tokens in gated:
        assert getattr(leaves[tokens].get_default("func"), "_prep_gated", False), tokens


def test_policy_and_discovery_leaves_are_ungated_and_route_to_their_handlers(leaves) -> None:
    ungated = {
        ("tax", "gates", "show"): tax_policy.handle_gates_show,
        ("tax", "gates", "set"): tax_policy.handle_gates_set,
        ("tax", "hostility", "list"): tax_policy.handle_hostility_list,
        ("tax", "hostility", "show"): tax_policy.handle_hostility_show,
        ("tax", "hostility", "set"): tax_policy.handle_hostility_set,
        ("tax", "driver-brief"): tax_review_cmd.handle_driver_brief,
        ("tax", "connect"): tax_review_cmd.handle_connect,
        ("tax", "fetch"): tax_review_cmd.handle_fetch,
    }
    for tokens, handler in ungated.items():
        assert leaves[tokens].get_default("func") is handler, tokens


def test_review_leaves_delegate_to_tax_review_handler_names(leaves) -> None:
    expected = {
        ("tax", "review", "plan"): "handle_review_plan",
        ("tax", "review", "submit"): "handle_review_submit",
        ("tax", "review", "item"): "handle_review_item_add",
        ("tax", "review", "item-add"): "handle_review_item_add",
        ("tax", "review", "disposition"): "handle_review_disposition",
        ("tax", "handoff"): "handle_handoff",
        ("tax", "deadline"): "handle_deadline",
        ("tax", "gate"): "handle_gate",
        ("tax", "gate-event", "record"): "handle_gate_event_record",
        ("tax", "entry", "verify"): "handle_entry_verify",
        ("tax", "presend-packet"): "handle_presend_packet",
    }
    for tokens, name in expected.items():
        assert leaves[tokens].get_default("func").__name__ == name, tokens


def test_argparse_dests_match_the_tax_review_handler_contract() -> None:
    parser = cli_main.build_parser()
    ns = parser.parse_args(
        [
            "tax", "review", "disposition", "--year", "2025", "--item", "item_1", "--action", "waive",
            "--rationale", "r", "--by", "user", "--user-ack", "quote", "--amendment-plan", "{}",
            "--evidence-ref", "msg-1", "--commit", "--reason", "why",
        ]
    )
    assert (ns.year, ns.item_id, ns.action, ns.rationale, ns.by) == (2025, "item_1", "waive", "r", "user")
    assert (ns.user_ack, ns.amendment_plan, ns.evidence_ref, ns.commit, ns.reason) == ("quote", "{}", "msg-1", True, "why")

    ns = parser.parse_args(
        [
            "tax", "review", "item-add", "--source", "advisor", "--kind", "advisor_blocker", "--severity", "blocker",
            "--check-id", "A3", "--summary", "s", "--evidence", "e.txt", "--review-id", "rev_1",
        ]
    )
    assert (ns.source, ns.kind, ns.severity, ns.check_id, ns.summary, ns.evidence, ns.review_id) == (
        "advisor", "advisor_blocker", "blocker", "A3", "s", "e.txt", "rev_1",
    )

    ns = parser.parse_args(["tax", "handoff", "--gate", "send", "--ack-deadline"])
    assert ns.gate == "send" and ns.ack_deadline is True

    ns = parser.parse_args(["tax", "gate", "--year", "2025", "--ack-deadline"])
    assert ns.year == 2025 and ns.ack_deadline is True
    assert parser.parse_args(["tax", "gate"]).ack_deadline is False

    ns = parser.parse_args(
        ["tax", "gate-event", "record", "--type", "submitted", "--jurisdiction", "federal", "--at", "2026-04-15T10:00:00",
         "--tz", "America/New_York", "--evidence", "e.png"]
    )
    assert (ns.event_type, ns.jurisdiction, ns.at, ns.tz, ns.evidence) == (
        "submitted", "federal", "2026-04-15T10:00:00", "America/New_York", "e.png",
    )

    ns = parser.parse_args(["tax", "entry", "verify", "--readback", "r.json", "--payload", "p.json"])
    assert (ns.readback, ns.payload) == ("r.json", "p.json")

    ns = parser.parse_args(
        ["tax", "review", "plan", "--snapshot", "snap_1", "--author-run", "run-1", "--author-provider", "anthropic",
         "--author-model", "claude-opus"]
    )
    assert (ns.snapshot, ns.author_run, ns.author_provider, ns.author_model) == ("snap_1", "run-1", "anthropic", "claude-opus")
    assert parser.parse_args(["tax", "review", "submit", "--file", "v.json"]).file == "v.json"
    assert parser.parse_args(["tax", "presend-packet", "--output-dir", "out"]).output_dir == "out"
    assert parser.parse_args(["tax", "deadline", "--jurisdiction", "NY"]).jurisdiction == "NY"


def test_argparse_dests_match_the_policy_and_connect_handler_contract() -> None:
    parser = cli_main.build_parser()
    ns = parser.parse_args(["tax", "gates", "set", "--id", "elections", "--field", "needs_proof", "--value", "true"])
    assert (ns.gate_id, ns.field, ns.value, ns.commit, ns.reason) == ("elections", "needs_proof", "true", False, None)
    assert parser.parse_args(["tax", "gates", "show", "--phase", "send", "--id", "send_click"]).gate_id == "send_click"
    ns = parser.parse_args(["tax", "hostility", "set", "--site", "chase", "--field", "mode", "--value", "relay"])
    assert (ns.site, ns.field, ns.value) == ("chase", "mode", "relay")
    assert parser.parse_args(["tax", "hostility", "list", "--mode", "relay"]).mode == "relay"
    ns = parser.parse_args(["tax", "driver-brief", "--source", "tsrc_1", "--tab", "t", "--year", "2025"])
    assert (ns.source, ns.tab, ns.year) == ("tsrc_1", "t", 2025)
    ns = parser.parse_args(["tax", "fetch", "--source", "tsrc_1", "--year", "2025", "--commit", "--reason", "why"])
    assert (ns.source, ns.year, ns.commit, ns.reason) == ("tsrc_1", 2025, True, "why")
    assert parser.parse_args(["tax", "connect", "--year", "2025"]).year == 2025


# ---------------------------------------------------------------------------
# End-to-end through the CLI entry point
# ---------------------------------------------------------------------------


def test_cli_gates_show_phase_send_lists_the_three_send_gates(env, capsys) -> None:
    code, payload = _run(capsys, ["tax", "gates", "show", "--phase", "send"])
    assert code == 0 and payload["status"] == "success"
    assert [g["id"] for g in payload["data"]["gates"]] == [
        "payment_and_upsells", "consent_prior_year_agi_signature", "send_click",
    ]


def test_cli_gates_set_locked_field_is_refused_with_gate_locked(env, capsys) -> None:
    before = _row_counts(env)
    for extra in ([], ["--commit", "--reason", "weaken it"]):
        code, payload = _run(
            capsys, ["tax", "gates", "set", "--id", "send_click", "--field", "actor", "--value", "agent", *extra]
        )
        assert code != 0
        assert payload["status"] == "error" and payload["error_code"] == "gate_locked"
    assert _row_counts(env) == before


def test_cli_gates_set_preview_then_commit_round_trip(env, capsys) -> None:
    argv = ["tax", "gates", "set", "--id", "elections", "--field", "needs_proof", "--value", "true"]
    before = _row_counts(env)
    code, preview = _run(capsys, argv)
    assert code == 0 and ENVELOPE_KEYS <= set(preview["data"])
    assert preview["data"]["dry_run"] is True and preview["data"]["side_effects"] == []
    assert _row_counts(env) == before

    code, missing = _run(capsys, [*argv, "--commit"])
    assert code != 0 and missing["error_code"] == "missing_reason"
    assert _row_counts(env) == before

    code, committed = _run(capsys, [*argv, "--commit", "--reason", "evidence for elections"])
    assert code == 0 and committed["data"]["dry_run"] is False and committed["data"]["batch_id"]
    assert committed["data"]["plan_hash"] == preview["data"]["plan_hash"]
    code, shown = _run(capsys, ["tax", "gates", "show", "--id", "elections"])
    assert shown["data"]["gates"][0]["needs_proof"] is True


def test_cli_bare_mutating_policy_and_fetch_leaves_preview_with_exact_next(env, capsys) -> None:
    before = _row_counts(env)
    for tokens in (["tax", "gates", "set"], ["tax", "hostility", "set"], ["tax", "fetch"]):
        code, payload = _run(capsys, tokens)
        assert code == 0 and payload["status"] == "success", tokens
        data = payload["data"]
        assert ENVELOPE_KEYS <= set(data) and data["dry_run"] is True and data["would_change"] == 0
        assert data["side_effects"] == []
        assert data["next"] == f"finance_cli {' '.join(tokens)} --commit"
    assert _row_counts(env) == before


def test_cli_hostility_show_and_driver_brief_errors(env, capsys) -> None:
    code, payload = _run(capsys, ["tax", "hostility", "show", "--site", "paypal"])
    assert code == 0 and payload["data"]["site"]["mode"] == "relay"
    code, payload = _run(capsys, ["tax", "hostility", "show", "--site", "unknown institution"])
    assert code != 0 and payload["error_code"] == "unknown_site"
    code, payload = _run(capsys, ["tax", "driver-brief"])
    assert code != 0 and payload["error_code"] == "missing_argument"


def test_cli_connect_on_an_empty_ledger_returns_an_empty_board(env, capsys) -> None:
    code, payload = _run(capsys, ["tax", "connect", "--year", "2025"])
    assert code == 0
    assert payload["data"]["queue"] == [] and payload["data"]["manual_upload"] == []
    assert payload["data"]["pending_login_batch"] is False


# ---------------------------------------------------------------------------
# fetch -> connect integration
# ---------------------------------------------------------------------------


def _add_source(conn, institution: str, access_mode: str | None) -> str:
    return tax_sources.handle_sources_add(
        Namespace(
            year=2025, kind="bank", institution=institution, profile_label="biz", role=None,
            access_mode=access_mode, expect=None, opened_on=None, closed_on=None, notes=None, dry_run=False,
        ),
        conn,
    )["data"]["source_id"]


def test_fetch_commit_parks_a_job_that_the_connect_board_reports_as_awaiting_login(env, tmp_path: Path) -> None:
    data_dir = tmp_path / "jobs"
    data_dir.mkdir()
    with connect(env) as conn:
        source_id = _add_source(conn, "Chase", "managed")
        result = tax_review_cmd.handle_fetch(
            Namespace(source=source_id, year=2025, commit=True, reason="TY2025 acquisition"), conn, data_dir=data_dir
        )
        job_id = result["data"]["job_id"]
        board = tax_policy.build_connect_board(conn, year=2025, data_dir=data_dir)
        shown = agent_cmd.handle_job_show(Namespace(job_id=job_id, user_id=None), data_dir=data_dir)["data"]

    assert [job["job_id"] for job in board["awaiting_human_jobs"]] == [job_id]
    assert board["awaiting_human_jobs"][0]["institution_id"] == source_id
    assert board["pending_login_batch"] is True
    assert [row["awaiting_login"] for row in board["queue"]] == [True]
    assert shown["state"] == "parked" and shown["task_type"] == "browser_task"
    assert shown["open_human_gates"][0]["gate_id"] == "login:chase"
    journal = json.loads(agent_cmd.journal_path_for(data_dir).read_text(encoding="utf-8"))
    assert journal["jobs"][job_id]["payload"]["institution_id"] == source_id


def test_fetch_commit_merges_with_existing_journal_jobs(env, tmp_path: Path) -> None:
    data_dir = tmp_path / "jobs"
    with connect(env) as conn:
        first = _add_source(conn, "Chase", "managed")
        second = _add_source(conn, "Citi", "managed")
        ids = [
            tax_review_cmd.handle_fetch(
                Namespace(source=source, year=2025, commit=True, reason="batch"), conn, data_dir=data_dir
            )["data"]["job_id"]
            for source in (first, second)
        ]
    journal = json.loads(agent_cmd.journal_path_for(data_dir).read_text(encoding="utf-8"))
    assert set(journal["jobs"]) == set(ids) and len(ids) == 2
