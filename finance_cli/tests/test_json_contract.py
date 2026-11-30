from __future__ import annotations

import json
import sys
from pathlib import Path

from finance_cli.__main__ import main


def test_json_envelope_contract(tmp_path: Path, capsys, monkeypatch) -> None:
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))

    code = main(["cat", "list"])
    assert code == 0

    captured = capsys.readouterr()
    payload = json.loads(captured.out)

    assert payload["status"] == "success"
    assert payload["command"] == "cat.list"
    from finance_cli import __version__
    assert payload["version"] == __version__
    assert "data" in payload
    assert "summary" in payload


def _run(argv, capsys) -> tuple[int, dict]:
    code = main(argv)
    return code, json.loads(capsys.readouterr().out)


def _assert_error_envelope_keys(payload: dict) -> None:
    from finance_cli import __version__

    assert payload["status"] == "error"
    assert payload["version"] == __version__
    assert payload["error"]
    assert payload["cli_report"]
    assert isinstance(payload["error_code"], str) and payload["error_code"]
    assert isinstance(payload["next_steps"], list) and payload["next_steps"]
    assert isinstance(payload["context"], dict)
    assert payload["context"]["command"] == payload["command"]


def test_error_envelope_helper_defaults_and_overrides() -> None:
    from finance_cli.commands.common import error_envelope

    default = error_envelope("txn.list", "boom")
    _assert_error_envelope_keys(default)
    assert default["error_code"] == "cli_error"
    assert default["next_steps"] == ["finance_cli txn list --help"]
    assert default["context"] == {"command": "txn.list"}

    unknown = error_envelope("unknown", "boom")
    assert unknown["next_steps"] == ["finance_cli --help"]

    explicit = error_envelope(
        "txn.list",
        "boom",
        "custom report",
        error_code="x_code",
        next_steps=["run this", "  "],
        context={"ids": ["t1"]},
    )
    assert explicit["error_code"] == "x_code"
    assert explicit["next_steps"] == ["run this"]
    assert explicit["context"] == {"ids": ["t1"], "command": "txn.list"}
    assert explicit["cli_report"] == "custom report"


def test_unknown_subcommand_returns_error_envelope_with_next_steps(tmp_path: Path, capsys, monkeypatch) -> None:
    monkeypatch.setenv("FINANCE_CLI_DB", str(tmp_path / "finance.db"))

    for invoke in ("argv", "sys.argv"):
        if invoke == "argv":
            code, payload = _run(["txn", "bogus"], capsys)
        else:
            monkeypatch.setattr(sys, "argv", ["finance_cli", "txn", "bogus"])
            code, payload = _run(None, capsys)

        assert code == 2
        _assert_error_envelope_keys(payload)
        assert payload["error_code"] == "unknown_subcommand"
        assert payload["next_steps"] == ["finance_cli txn --help"]
        assert payload["command"] == "txn"
        assert payload["context"]["command_path"] == "finance_cli txn bogus"
        assert payload["context"]["argv"] == ["txn", "bogus"]


def test_unknown_top_level_command_points_to_root_help(tmp_path: Path, capsys, monkeypatch) -> None:
    monkeypatch.setenv("FINANCE_CLI_DB", str(tmp_path / "finance.db"))

    code, payload = _run(["bogus"], capsys)

    assert code == 2
    _assert_error_envelope_keys(payload)
    assert payload["error_code"] == "unknown_subcommand"
    assert payload["next_steps"] == ["finance_cli --help"]
    assert payload["context"]["command_path"] == "finance_cli bogus"


def test_unknown_flag_on_subcommand_points_to_subcommand_help(tmp_path: Path, capsys, monkeypatch) -> None:
    monkeypatch.setenv("FINANCE_CLI_DB", str(tmp_path / "finance.db"))

    code, payload = _run(["txn", "list", "--not-a-real-flag"], capsys)

    assert code == 2
    _assert_error_envelope_keys(payload)
    assert payload["error_code"] == "parse_error"
    assert payload["next_steps"] == ["finance_cli txn list --help"]
    assert payload["context"]["command_path"] == "finance_cli txn list"


def test_exception_propagates_error_code_next_steps_and_context(tmp_path: Path, capsys, monkeypatch) -> None:
    from finance_cli.commands import cat
    from finance_cli.exceptions import ValidationError

    monkeypatch.setenv("FINANCE_CLI_DB", str(tmp_path / "finance.db"))

    def _raise(_args, _conn):
        raise ValidationError(
            "bad input",
            error_code="invalid_selector",
            next_steps=["finance_cli txn list --help"],
            context={"ids": ["t1"]},
        )

    monkeypatch.setattr(cat, "handle_list", _raise)

    code, payload = _run(["cat", "list"], capsys)

    assert code == 1
    _assert_error_envelope_keys(payload)
    assert payload["command"] == "cat.list"
    assert payload["error_code"] == "invalid_selector"
    assert payload["next_steps"] == ["finance_cli txn list --help"]
    assert payload["context"]["ids"] == ["t1"]
    assert payload["context"]["command_path"] == "finance_cli cat list"


def test_uncoded_exceptions_get_default_code_and_command_help(tmp_path: Path, capsys, monkeypatch) -> None:
    from finance_cli.commands import cat

    monkeypatch.setenv("FINANCE_CLI_DB", str(tmp_path / "finance.db"))

    monkeypatch.setattr(cat, "handle_list", lambda _a, _c: (_ for _ in ()).throw(ValueError("nope")))
    code, payload = _run(["cat", "list"], capsys)
    assert code == 1
    _assert_error_envelope_keys(payload)
    assert payload["error_code"] == "validation_error"
    assert payload["next_steps"] == ["finance_cli cat list --help"]
    assert payload["context"]["command_path"] == "finance_cli cat list"

    monkeypatch.setattr(cat, "handle_list", lambda _a, _c: (_ for _ in ()).throw(RuntimeError("kaput")))
    code, payload = _run(["cat", "list"], capsys)
    assert code == 1
    assert payload["error_code"] == "cli_error"


def test_finance_cli_error_defaults_are_backward_compatible() -> None:
    from finance_cli.exceptions import NotFoundError, TenantMismatchError, ValidationError

    plain = ValidationError("bad")
    assert str(plain) == "[validation_error] bad"
    assert plain.error_code == "validation_error"
    assert plain.next_steps == []
    assert plain.context == {}

    coded = NotFoundError("gone", error_code="txn_not_found")
    assert coded.error_code == "txn_not_found"
    assert str(coded) == "[txn_not_found] gone"
    assert NotFoundError.error_code == "not_found"

    tenant = TenantMismatchError("x", expected_user_id="1")
    assert tenant.next_steps == []
    assert tenant.context == {}


def test_exception_with_non_mapping_context_attribute_returns_json_envelope(tmp_path: Path, capsys, monkeypatch) -> None:
    from finance_cli.commands import cat

    monkeypatch.setenv("FINANCE_CLI_DB", str(tmp_path / "finance.db"))

    try:
        from yaml.scanner import ScannerError

        exc_to_raise: Exception = ScannerError("while scanning a quoted scalar", None, "unterminated quote", None)
    except ImportError:

        class _NonMappingContextError(Exception):
            context = "while scanning a quoted scalar"

        exc_to_raise = _NonMappingContextError("unterminated quote")

    def _raise(_args, _conn):
        raise exc_to_raise

    monkeypatch.setattr(cat, "handle_list", _raise)

    code, payload = _run(["cat", "list"], capsys)

    assert code == 1
    _assert_error_envelope_keys(payload)
    assert payload["status"] == "error"
    assert payload["command"] == "cat.list"
    assert payload["context"]["command"] == "cat.list"
    assert payload["context"]["command_path"] == "finance_cli cat list"


def test_group_option_value_before_subcommand_preserves_subcommand_path(tmp_path: Path, capsys, monkeypatch) -> None:
    monkeypatch.setenv("FINANCE_CLI_DB", str(tmp_path / "finance.db"))

    code, payload = _run(["account", "--format", "cli", "list", "--not-a-flag"], capsys)

    assert code == 2
    _assert_error_envelope_keys(payload)
    assert payload["error_code"] == "parse_error"
    assert payload["context"]["command_path"] == "finance_cli account list"
    assert payload["next_steps"] == ["finance_cli account list --help"]
