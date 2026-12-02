from __future__ import annotations

import argparse
import hashlib
import json
from argparse import Namespace
from pathlib import Path

import pytest

from finance_cli import __main__ as cli_main
from finance_cli import tax_profile
from finance_cli.commands import tax_cmd
from finance_cli.db import connect, initialize_database
from finance_cli.exceptions import ValidationError

YEAR = 2025
_ENABLE_REASON = "--reason 'user read and accepts the self-prep acknowledgement'"
ENABLE_COMMAND = f"finance_cli tax prep enable --year {YEAR} --ack-version v1 --commit {_ENABLE_REASON}"


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    initialize_database(path)
    return path


def _run(capsys, argv: list[str]) -> tuple[int, dict]:
    code = cli_main.main(argv)
    out = capsys.readouterr().out
    return code, json.loads(out)


def _enable(capsys, *, year: int = YEAR) -> dict:
    code, payload = _run(
        capsys,
        ["tax", "prep", "enable", "--year", str(year), "--ack-version", "v1", "--commit", "--reason", "self-filing"],
    )
    assert code == 0, payload
    return payload


def _tax_leaves() -> list[tuple[tuple[str, ...], str]]:
    """``(argv tokens, command_name)`` for every tax leaf."""
    leaves: list[tuple[tuple[str, ...], str]] = []

    def walk(parser: argparse.ArgumentParser, tokens: tuple[str, ...]) -> None:
        action = next((a for a in parser._actions if isinstance(a, argparse._SubParsersAction)), None)  # noqa: SLF001
        if action is None:
            command_name = parser.get_default("command_name")
            if command_name:
                leaves.append((tokens, str(command_name)))
            return
        seen: set[int] = set()
        for name, child in action.choices.items():
            if id(child) in seen:
                continue
            seen.add(id(child))
            walk(child, (*tokens, name))

    root = cli_main.build_parser()
    root_action = next(a for a in root._actions if isinstance(a, argparse._SubParsersAction))  # noqa: SLF001
    walk(root_action.choices["tax"], ("tax",))
    return leaves


def _is_prep_mode_required(code: int, payload: dict) -> bool:
    return code != 0 and payload.get("error_code") == "prep_mode_required"


def test_require_prep_mode_raises_with_enable_command(db_path: Path) -> None:
    with connect() as conn:
        assert tax_profile.prep_mode_enabled(conn, YEAR) is False
        with pytest.raises(ValidationError) as excinfo:
            tax_profile.require_prep_mode(conn, YEAR)
    exc = excinfo.value
    assert exc.error_code == "prep_mode_required"
    assert exc.next_command == ENABLE_COMMAND  # type: ignore[attr-defined]
    assert exc.next_steps == [ENABLE_COMMAND, f"finance_cli tax prep status --year {YEAR}"]


def test_filing_export_blocked_until_prep_enabled(db_path: Path, capsys) -> None:
    code, payload = _run(capsys, ["tax", "filing-export", "--year", str(YEAR)])
    assert _is_prep_mode_required(code, payload), payload
    assert payload["next_steps"][0] == ENABLE_COMMAND

    _enable(capsys)

    code, payload = _run(capsys, ["tax", "filing-export", "--year", str(YEAR)])
    assert code == 0, payload
    assert payload["status"] == "success"


def test_prep_enable_is_per_year(db_path: Path, capsys) -> None:
    _enable(capsys, year=YEAR)
    code, payload = _run(capsys, ["tax", "filing-export", "--year", str(YEAR - 1)])
    assert _is_prep_mode_required(code, payload), payload
    assert payload["next_steps"][0] == (
        f"finance_cli tax prep enable --year {YEAR - 1} --ack-version v1 --commit {_ENABLE_REASON}"
    )


def test_prep_enable_preview_prints_exact_ack_text_and_writes_nothing(db_path: Path, capsys) -> None:
    code, payload = _run(capsys, ["tax", "prep", "enable", "--year", str(YEAR)])
    assert code == 0, payload
    data = payload["data"]
    assert data["dry_run"] is True
    assert data["ack_text"] == tax_profile.prep_ack_text()
    assert data["ack_version"] == "v1"
    assert data["next"] == ENABLE_COMMAND
    assert data["prep_mode"] is False
    with connect() as conn:
        assert tax_profile.list_facts(conn, YEAR, prefix="prep.") == []


def test_prep_ack_text_is_exact() -> None:
    assert tax_profile.prep_ack_text() == (
        "I acknowledge that I am preparing and filing my own tax return using CashNerd's worksheets and tools. "
        "CashNerd is not a tax preparer, does not provide tax advice, and does not sign or submit my return. "
        "I understand that every output is an informational estimate or worksheet, not a filed return or legal "
        "document, and that I am responsible for the accuracy and filing of my return."
    )


@pytest.mark.parametrize("ack_version", [None, "v2", "V1"])
def test_prep_enable_commit_rejects_other_ack_versions(db_path: Path, capsys, ack_version: str | None) -> None:
    argv = ["tax", "prep", "enable", "--year", str(YEAR), "--commit", "--reason", "self-filing"]
    if ack_version is not None:
        argv += ["--ack-version", ack_version]
    code, payload = _run(capsys, argv)
    assert code != 0
    assert payload["error_code"] == "invalid_ack_version", payload
    with connect() as conn:
        assert tax_profile.list_facts(conn, YEAR, prefix="prep.") == []


def test_prep_enable_commit_requires_reason(db_path: Path, capsys) -> None:
    code, payload = _run(
        capsys, ["tax", "prep", "enable", "--year", str(YEAR), "--ack-version", "v1", "--commit"]
    )
    assert code != 0
    assert payload["error_code"] == "missing_reason", payload
    with connect() as conn:
        assert tax_profile.list_facts(conn, YEAR, prefix="prep.") == []


def test_prep_enable_commit_writes_mode_and_ack_facts(db_path: Path, capsys) -> None:
    payload = _enable(capsys)
    data = payload["data"]
    assert data["dry_run"] is False
    assert data["prep_mode"] is True

    with connect() as conn:
        mode = tax_profile.get_fact(conn, YEAR, "prep.mode")
        ack = tax_profile.get_fact(conn, YEAR, "prep.ack")
        assert tax_profile.prep_mode_enabled(conn, YEAR) is True

    assert mode is not None and ack is not None
    assert mode["value"] == "self_prep"
    assert (mode["status"], mode["source"]) == ("attested", "user")
    assert (ack["status"], ack["source"]) == ("attested", "user")
    assert ack["value"]["version"] == "v1"
    assert ack["value"]["acknowledged_at"]
    assert ack["value"]["statement_sha256"] == hashlib.sha256(tax_profile.prep_ack_text().encode("utf-8")).hexdigest()


def test_prep_status_reports_mode_and_facts(db_path: Path, capsys) -> None:
    code, payload = _run(capsys, ["tax", "prep", "status", "--year", str(YEAR)])
    assert code == 0, payload
    data = payload["data"]
    assert data["tax_year"] == YEAR
    assert data["prep_mode"] is False
    assert data["prep_mode_fact"] is None
    assert data["prep_ack_fact"] is None
    assert data["next"] == ENABLE_COMMAND
    assert payload["cli_report"].endswith(f"prep mode is off.\nNext: {ENABLE_COMMAND}")

    _enable(capsys)

    code, payload = _run(capsys, ["tax", "prep", "status", "--year", str(YEAR)])
    assert code == 0, payload
    data = payload["data"]
    assert data["prep_mode"] is True
    assert data["prep_mode_fact"]["value"] == "self_prep"
    assert data["prep_ack_fact"]["value"]["version"] == "v1"
    assert data["next"] == f"finance_cli tax intake next --year {YEAR}"
    assert payload["cli_report"].endswith(f"Next: {data['next']}")


@pytest.mark.parametrize("status", ["unknown", "declined"])
def test_valueless_prep_mode_fact_does_not_enable(db_path: Path, status: str) -> None:
    with connect() as conn:
        tax_profile.set_fact(conn, YEAR, "prep.mode", None, status=status, source="user")
        assert tax_profile.prep_mode_enabled(conn, YEAR) is False
        with pytest.raises(ValidationError) as excinfo:
            tax_profile.require_prep_mode(conn, YEAR)
    assert excinfo.value.error_code == "prep_mode_required"


def test_every_gated_leaf_is_wrapped_and_enumerated() -> None:
    leaves = dict((name, tokens) for tokens, name in _tax_leaves())
    assert set(tax_cmd.GATED_TAX_LEAVES) <= set(leaves), sorted(set(tax_cmd.GATED_TAX_LEAVES) - set(leaves))

    root = cli_main.build_parser()
    for name in tax_cmd.GATED_TAX_LEAVES:
        args = root.parse_args(list(leaves[name]))
        assert getattr(args.func, "_prep_gated", False), f"{name} handler is not prep-gated"


def test_every_gated_leaf_raises_prep_mode_required_when_unset(db_path: Path, capsys) -> None:
    leaves = dict((name, tokens) for tokens, name in _tax_leaves())
    for name in sorted(tax_cmd.GATED_TAX_LEAVES):
        write_flag = "--freeze" if name == "tax.filing-export" else "--commit"
        for extra in ([], [write_flag, "--reason", "x"]):
            code, payload = _run(capsys, [*leaves[name], *extra])
            assert _is_prep_mode_required(code, payload), f"{name} {extra}: {payload}"
            assert payload["next_steps"][0].startswith("finance_cli tax prep enable --year ")
            assert payload["next_steps"][0].endswith(f" --ack-version v1 --commit {_ENABLE_REASON}")


def test_every_gated_leaf_passes_gate_once_enabled(db_path: Path, capsys) -> None:
    leaves = dict((name, tokens) for tokens, name in _tax_leaves())
    year = tax_cmd.default_prep_year()
    _enable(capsys, year=year)
    for name in sorted(tax_cmd.GATED_TAX_LEAVES):
        code, payload = _run(capsys, list(leaves[name]))
        assert not _is_prep_mode_required(code, payload), f"{name}: {payload}"


def test_ungated_leaves_do_not_raise_prep_mode_required(db_path: Path, capsys) -> None:
    ungated = [(tokens, name) for tokens, name in _tax_leaves() if name not in tax_cmd.GATED_TAX_LEAVES]
    assert {"tax.prep.enable", "tax.prep.status", "tax.intake.next", "tax.profile.get", "tax.readiness"} <= {
        name for _tokens, name in ungated
    }
    for tokens, name in ungated:
        try:
            code = cli_main.main(list(tokens))
        except SystemExit:
            capsys.readouterr()
            continue  # argparse rejected missing required input before any handler ran
        out = capsys.readouterr().out
        try:
            payload = json.loads(out)
        except json.JSONDecodeError:
            continue
        assert not _is_prep_mode_required(code, payload), f"{name} must stay ungated: {payload}"


def test_gated_leaf_handler_helper_gates_before_work(db_path: Path) -> None:
    handler = tax_cmd.gated_leaf_handler("tax.filing-export")
    args = Namespace(year=YEAR, commit=False, reason=None)
    with connect() as conn:
        with pytest.raises(ValidationError) as excinfo:
            handler(args, conn)
        assert excinfo.value.error_code == "prep_mode_required"

        tax_profile.set_fact(conn, YEAR, "prep.mode", "self_prep", status="attested", source="user")
        tax_profile.set_fact(
            conn,
            YEAR,
            "prep.ack",
            {
                "version": "v1",
                "acknowledged_at": "2026-10-22T00:00:00+00:00",
                "statement_sha256": hashlib.sha256(tax_profile.prep_ack_text().encode("utf-8")).hexdigest(),
            },
            status="attested",
            source="user",
        )
        result = handler(args, conn)
    assert result["data"]["dry_run"] is True

    with pytest.raises(ValueError):
        tax_cmd.gated_leaf_handler("tax.readiness")


def test_prep_gated_is_idempotent() -> None:
    def handler(args, conn):
        return {}

    once = tax_cmd.prep_gated(handler)
    assert tax_cmd.prep_gated(once) is once


def test_prep_enable_commit_writes_real_ledger_batch(db_path: Path, capsys) -> None:
    payload = _enable(capsys)
    batch_id = payload["data"]["batch_id"]
    assert batch_id
    with connect() as conn:
        batch = conn.execute("SELECT * FROM ledger_batches WHERE id = ?", (batch_id,)).fetchone()
        assert batch is not None
        assert batch["op"] == "tax.prep.enable"
        row_count = conn.execute(
            "SELECT COUNT(*) FROM ledger_batch_rows WHERE batch_id = ?", (batch_id,)
        ).fetchone()[0]
        assert int(batch["rows_changed"]) == int(row_count) > 0


def test_prep_mode_fact_without_ack_does_not_enable(db_path: Path) -> None:
    with connect() as conn:
        tax_profile.set_fact(conn, YEAR, "prep.mode", "self_prep", status="attested", source="user")
        assert tax_profile.prep_mode_enabled(conn, YEAR) is False
        with pytest.raises(ValidationError) as excinfo:
            tax_profile.require_prep_mode(conn, YEAR)
    assert excinfo.value.error_code == "prep_mode_required"


def _seed_2025_payment(capsys) -> str:
    code, payload = _run(
        capsys,
        [
            "tax", "payments", "add", "--year", "2025", "--amount-cents", "10000",
            "--paid-on", "2025-06-16", "--commit", "--reason", "seed payment",
        ],
    )
    assert code == 0, payload
    return payload["data"]["payment"]["id"]


def test_payments_verify_refused_when_only_other_year_prep_enabled(db_path: Path, capsys) -> None:
    payment_id = _seed_2025_payment(capsys)
    _enable(capsys, year=2026)
    code, payload = _run(
        capsys,
        ["tax", "payments", "verify", "--id", payment_id, "--verification", "agency_record", "--designated-year", "2025"],
    )
    assert _is_prep_mode_required(code, payload), payload
    assert payload["next_steps"][0].startswith("finance_cli tax prep enable --year 2025")


def test_payments_verify_allowed_when_payment_year_prep_enabled_without_year_flag(db_path: Path, capsys) -> None:
    payment_id = _seed_2025_payment(capsys)
    _enable(capsys, year=2025)
    code, payload = _run(
        capsys,
        ["tax", "payments", "verify", "--id", payment_id, "--verification", "agency_record", "--designated-year", "2025"],
    )
    assert code == 0, payload
    assert not _is_prep_mode_required(code, payload), payload


def test_prior_year_import_is_gated_on_the_year_being_prepared(db_path: Path, capsys) -> None:
    """``--year`` is the prior return's own year; the import belongs to preparing the year after it."""
    command = ["tax", "prior-year", "import", "--year", str(YEAR - 1)]
    code, payload = _run(capsys, command)
    assert _is_prep_mode_required(code, payload), payload
    assert payload["next_steps"][0] == ENABLE_COMMAND  # the prepared year, not the prior return's year

    _enable(capsys, year=YEAR - 1)  # acknowledging the prior year itself does not open it
    code, payload = _run(capsys, command)
    assert _is_prep_mode_required(code, payload), payload

    _enable(capsys, year=YEAR)
    code, payload = _run(capsys, command)
    assert code == 0 and payload["data"]["dry_run"] is True, payload
    assert payload["data"]["tax_year"] == YEAR - 1

    # MCP reaches the same gate through gated_leaf_handler.
    with connect() as conn:
        result = tax_cmd.gated_leaf_handler("tax.prior-year.import")(Namespace(year=YEAR - 1, commit=False, reason=None), conn)
        assert result["data"]["dry_run"] is True
        tax_profile.set_fact(conn, YEAR, "prep.mode", "readiness", status="asserted", source="user")
        with pytest.raises(ValidationError) as excinfo:
            tax_cmd.gated_leaf_handler("tax.prior-year.import")(Namespace(year=YEAR - 1, commit=False, reason=None), conn)
    assert excinfo.value.error_code == "prep_mode_required"


def test_prior_year_and_carryforward_reads_stay_ungated_and_name_their_year(db_path: Path, capsys) -> None:
    for argv, expected_year in ((["tax", "prior-year", "show", "--year", str(YEAR - 1)], YEAR - 1),
                                (["tax", "carryforwards", "list", "--year", str(YEAR)], YEAR)):
        code, payload = _run(capsys, argv)
        assert code == 0 and not _is_prep_mode_required(code, payload), payload
        assert payload["data"]["tax_year"] == expected_year
    with pytest.raises(SystemExit):
        cli_main.main(["tax", "prior-year", "import", "--help"])
    assert "prior return's own tax year" in " ".join(capsys.readouterr().out.split())


def test_default_prep_year_is_the_last_completed_year_of_the_local_date(monkeypatch) -> None:
    from datetime import date

    from finance_cli.advisory.tax_tables import UnsupportedTaxYear
    from finance_cli.commands import common

    for today, year in ((date(2026, 11, 29), 2025), (date(2027, 1, 2), 2026)):
        monkeypatch.setattr(common, "local_today", lambda today=today: today)
        assert common.default_prep_year() == year
    monkeypatch.setattr(common, "local_today", lambda: date(2029, 3, 1))
    with pytest.raises(UnsupportedTaxYear):
        common.default_prep_year()


def test_prep_status_without_year_reports_the_last_completed_year(db_path: Path, capsys, monkeypatch) -> None:
    from datetime import date

    from finance_cli.commands import common

    # The current year (2026) is unfinished: the return being prepared is 2025's.
    monkeypatch.setattr(common, "local_today", lambda: date(2026, 11, 29))
    _enable(capsys, year=2025)
    code, payload = _run(capsys, ["tax", "prep", "status"])
    assert code == 0, payload
    assert payload["data"]["tax_year"] == 2025
    assert payload["data"]["prep_mode"] is True
