"""Teaching a format through the gateway: the card is the call's own preview, the server's tested lines (and, for
teach-and-import, the import preview), and the approved call saves exactly what the card showed or nothing.

The live fault (20261129T192707Z-fim-import-minor): the card showed the model's `reads_as` argument (lines it had
invented) and activation refused the model's retyped lines unless they matched the test's byte for byte. Drives the
real `UserScopedDispatcher` with the real in-process finance client, so the card, the vote and the commit are the ones
the chat uses.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from finance_cli.db import connect, initialize_database
from finance_cli.gateway import server as gateway_server
from finance_cli.gateway.server import UserScopedDispatcher, _finance_run_context
from finance_cli.importers.normalizers import reset_normalizer_loader_cache
from finance_cli.institution_names import is_known
from finance_cli.tests.test_mcp_normalizer_tools import KESTREL_CSV, _kestrel_source

_TOOLS = (
    "statement_normalizer_stage",
    "statement_normalizer_test",
    "statement_normalizer_activate",
    "statement_normalizer_import",
    "statement_normalizer_status",
    "normalizer_update",
)


@pytest.fixture()
def workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("FINANCE_CLI_DB", str(tmp_path / "finance.db"))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    monkeypatch.setenv("FINANCE_CLI_HOME", str(tmp_path / ".finance_cli"))
    monkeypatch.delenv("FINANCE_CLI_NORMALIZER_DIR", raising=False)
    monkeypatch.delenv("FINANCE_CLI_INSTITUTION_NAMES_PATH", raising=False)
    initialize_database(tmp_path / "finance.db")
    (tmp_path / "uploads").mkdir()
    (tmp_path / "uploads" / "kestrel_2026_10.csv").write_text(KESTREL_CSV, encoding="utf-8")
    reset_normalizer_loader_cache()
    yield tmp_path
    reset_normalizer_loader_cache()


def _client(workspace: Path):
    return gateway_server._InProcessFinanceMcpClient(workspace, [{"name": name, "description": name} for name in _TOOLS])


def _run(client, name: str, args: dict) -> dict:
    result, error = asyncio.run(client.call_tool(name, args))
    assert error is None, error
    return result


def _staged_and_tested(workspace: Path, client, sign: str = "") -> dict:
    """A Kestrel reader staged and tested on the upload; its bank is not registered (approving the reader registers it)."""
    _run(client, "statement_normalizer_stage", {"key": "kestrel", "source": _kestrel_source(sign)})
    return _run(
        client, "statement_normalizer_test", {"file": str(workspace / "uploads" / "kestrel_2026_10.csv"), "institution": "kestrel"}
    )


def _dispatcher(client, ask) -> UserScopedDispatcher:
    return UserScopedDispatcher(
        mcp_client=client,
        needs_approval=lambda name, tool_input, *rest: bool(tool_input.get("commit")),
        request_approval=ask,
        run_context=_finance_run_context(user_id="u1", request_id="r1", session_id="s1", channel="web", role="owner"),
    )


def _activate(dispatcher: UserScopedDispatcher, tool_input: dict):
    result, error = asyncio.run(dispatcher.dispatch("call-activate", "statement_normalizer_activate", tool_input))
    message = (error or {}).get("message") or (result or {}).get("message") or ""
    return result, error, message


def _active(client) -> list[str]:
    return _run(client, "statement_normalizer_status", {})["data"]["active_user_readers"]


def test_the_card_shows_the_tested_lines_and_the_approved_call_activates_without_echoing_them(workspace) -> None:
    client = _client(workspace)
    tested = _staged_and_tested(workspace, client)
    assert tested["summary"]["valid"] is True
    asked: list = []

    async def ask(request):
        asked.append(request)
        return SimpleNamespace(approved=True, reason=None)

    result, error, _message = _activate(_dispatcher(client, ask), {"key": "kestrel", "commit": True})

    assert error is None, error
    assert len(asked) == 1
    assert asked[0].tool_input["reads_as"] == tested["data"]["reads_as"]["lines"]
    assert result["summary"]["activated"] is True
    assert result["data"]["reads_as"] == tested["data"]["reads_as"]["lines"]
    assert _active(client) == ["kestrel"]


def test_lines_the_model_writes_are_refused_before_any_card(workspace) -> None:
    """The activation takes no meaning lines from the model: lines it sends anyway are refused before the person is asked,
    and the card it gets once it sends the key alone carries the server's lines."""
    client = _client(workspace)
    tested = _staged_and_tested(workspace, client)
    asked: list = []

    async def ask(request):
        asked.append(request)
        return SimpleNamespace(approved=False, reason=None)

    dispatcher = _dispatcher(client, ask)
    _result, error, message = _activate(
        dispatcher, {"key": "kestrel", "commit": True, "reads_as": ["you paid KESTREL BANK $8.40"]}
    )
    assert error is not None and "reads_as" in message
    assert asked == []

    _result, error, _message = _activate(dispatcher, {"key": "kestrel", "commit": True})
    assert error["code"] == "user_denied"
    assert asked[0].tool_input["reads_as"] == tested["data"]["reads_as"]["lines"]
    assert _active(client) == []


@pytest.mark.parametrize("change", ["tested_on_another_file", "staged_again", "staged_again_and_tested"])
def test_a_reader_changed_while_the_card_waits_is_not_activated_and_says_why(workspace, change) -> None:
    client = _client(workspace)
    _staged_and_tested(workspace, client)
    other = workspace / "uploads" / "kestrel_2026_11.csv"
    other.write_text(KESTREL_CSV + "2026-11-02;LIBRERIA LUNA;-5,00;2464,60;Books\n", encoding="utf-8")

    async def ask(request):
        if change in ("staged_again", "staged_again_and_tested"):
            await client.call_tool("normalizer_update", {"key": "kestrel", "source": _kestrel_source("") + "# again\n"})
        if change in ("tested_on_another_file", "staged_again_and_tested"):
            await client.call_tool("statement_normalizer_test", {"file": str(other), "institution": "kestrel"})
        return SimpleNamespace(approved=True, reason=None)

    result, error, message = _activate(_dispatcher(client, ask), {"key": "kestrel", "commit": True})

    assert error is not None
    assert message == (
        "Nothing was saved: the way CashNerd reads this bank's files was changed after the card was shown, so the card "
        "no longer shows what approving would do. Ask again for a new card."
    )
    assert _active(client) == []


def test_a_reader_that_fails_its_test_gets_no_card(workspace) -> None:
    client = _client(workspace)
    failed = _staged_and_tested(workspace, client, sign="-")
    assert failed["summary"]["valid"] is False
    asked: list = []

    async def ask(request):
        asked.append(request)
        return SimpleNamespace(approved=True, reason=None)

    _result, error, message = _activate(_dispatcher(client, ask), {"key": "kestrel", "commit": True})

    assert error is not None and "must pass statement_normalizer_test" in message
    assert asked == []
    assert _active(client) == []


def _teach_import(dispatcher: UserScopedDispatcher, tool_input: dict):
    result, error = asyncio.run(dispatcher.dispatch("call-teach", "statement_normalizer_import", tool_input))
    message = (error or {}).get("message") or (result or {}).get("message") or ""
    return result, error, message


def _ledger(workspace: Path) -> list[tuple[str, int]]:
    with connect(workspace / "finance.db") as conn:
        return sorted((row["description"], row["amount_cents"]) for row in conn.execute("SELECT * FROM transactions"))


_KESTREL_ROWS = [("LIBRERIA LUNA", -2200), ("NOMINA KESTREL", 150000), ("PANADERIA SOL", -840)]


def test_one_card_shows_the_reader_and_the_rows_and_approving_teaches_and_imports_them(workspace) -> None:
    client = _client(workspace)
    tested = _staged_and_tested(workspace, client)
    asked: list = []

    async def ask(request):
        asked.append(request)
        return SimpleNamespace(approved=True, reason=None)

    upload = str(workspace / "uploads" / "kestrel_2026_10.csv")
    result, error, _message = _teach_import(_dispatcher(client, ask), {"key": "kestrel", "file": upload, "commit": True})

    assert error is None, error
    assert len(asked) == 1
    card = asked[0].tool_input
    assert card["reads_as"] == tested["data"]["reads_as"]["lines"]
    assert card["adds_bank"] == "Kestrel Bank"
    assert card["bank"] == "Kestrel Bank"
    assert card["new_transactions"] == 3
    assert card["rows_to_save"] == [
        "Oct 6, 2026 · PANADERIA SOL · -$8.40",
        "Oct 13, 2026 · LIBRERIA LUNA · -$22.00",
        "Oct 25, 2026 · NOMINA KESTREL · +$1,500.00",
    ]
    # The totals the user checks against their statement are what approving saved.
    assert (card["money_in"], card["money_out"], card["dates"]) == ("+$1,500.00", "-$30.40", "Oct 6 – Oct 25, 2026")
    assert (result["data"]["saved"], result["data"]["activated"], result["data"]["inserted"]) == (True, 1, 3)
    assert _active(client) == ["kestrel"]
    assert is_known("Kestrel Bank")
    assert _ledger(workspace) == _KESTREL_ROWS
    saved = [cents for _, cents in _ledger(workspace)]
    assert (sum(c for c in saved if c > 0), sum(c for c in saved if c < 0)) == (150000, -3040)


@pytest.mark.parametrize(
    "change",
    ["reader_staged_again", "rows_imported_meanwhile", "rule_turned_on_meanwhile", "keyword_rule_added_meanwhile",
     "file_changed_meanwhile"],
)
def test_a_teach_import_card_whose_reader_rows_or_rules_changed_saves_nothing_and_says_why(workspace, change) -> None:
    client = _client(workspace)
    _staged_and_tested(workspace, client)
    upload = workspace / "uploads" / "kestrel_2026_10.csv"

    async def ask(request):
        if change == "reader_staged_again":
            await client.call_tool("statement_normalizer_stage", {"key": "kestrel", "source": _kestrel_source("") + "# again\n"})
        elif change == "rule_turned_on_meanwhile":
            # A rule the user approves while the card waits would split one of the card's rows the card did not show.
            from finance_cli import approval_context
            from finance_cli.mcp_server import rulings_add

            approval = {"surface": "web_card", "approved_at": "2026-11-30T09:00:00+00:00", "approval_id": "a1",
                        "approved_by": "u1"}
            token = approval_context.bind({approval_context.APPROVAL_ARG: approval}, trusted=True)
            try:
                rulings_add(label="books", description_contains=["LIBRERIA"], business_pct=50, commit=True)
            finally:
                approval_context.reset(token)
        elif change == "keyword_rule_added_meanwhile":
            # A keyword rule now gives one of the card's rows a category: a rule changed, not the ledger.
            with connect(workspace / "finance.db") as conn:
                conn.execute("INSERT INTO categories (id, name, is_system) VALUES ('cat_books', 'Books', 1)")
                conn.commit()
            (workspace / "rules.yaml").write_text(
                "keyword_rules:\n- keywords:\n  - LIBRERIA\n  category: Books\n  priority: 0\n", encoding="utf-8"
            )
        elif change == "file_changed_meanwhile":
            upload.write_text(KESTREL_CSV.replace("-22,00", "-23,00"), encoding="utf-8")
        else:
            # The same rows reach the ledger another way while the card waits: the card's rows are no longer new.
            from finance_cli.commands import ingest
            from finance_cli.importers.normalizers import run_user_normalizer_normalize_with_validation
            from finance_cli.mcp_server import _staged_user_normalizer_path

            rows, _ = run_user_normalizer_normalize_with_validation(
                _staged_user_normalizer_path("kestrel"), upload, expected_source_name="Kestrel Bank"
            )
            with connect(workspace / "finance.db") as conn:
                ingest.handle_ingest_csv(
                    SimpleNamespace(file=str(upload), institution="kestrel", commit=True), conn, reader=rows
                )
        return SimpleNamespace(approved=True, reason=None)

    _result, error, message = _teach_import(_dispatcher(client, ask), {"key": "kestrel", "file": str(upload), "commit": True})

    assert error is not None
    rules_changed = (
        "your rules would now change this file's new transactions differently from what the card showed (a rule "
        "changed after the card was shown)"
    )
    why = {
        "reader_staged_again": "the way CashNerd reads this bank's files was changed after the card was shown, so the "
        "card no longer shows what approving would do",
        "rows_imported_meanwhile": "your ledger changed after the card was shown, so the rows this import would save "
        "are no longer the ones the card listed",
        "rule_turned_on_meanwhile": rules_changed,
        "keyword_rule_added_meanwhile": rules_changed,
        "file_changed_meanwhile": "the file was changed after the card was shown, so the card no longer shows what is "
        "in it",
    }[change]
    # The user reads this on the card: what happened and what to do, never a tool, a reader key or a file name.
    assert message == f"Nothing was saved: {why}. Ask again for a new card."
    assert _active(client) == []
    if change == "rows_imported_meanwhile":
        assert _ledger(workspace) == _KESTREL_ROWS
    else:
        assert not is_known("Kestrel Bank") and _ledger(workspace) == []


def test_after_a_file_changed_the_next_call_tells_the_model_to_test_the_file_again(workspace) -> None:
    client = _client(workspace)
    _staged_and_tested(workspace, client)
    upload = workspace / "uploads" / "kestrel_2026_10.csv"
    upload.write_text(KESTREL_CSV.replace("-22,00", "-23,00"), encoding="utf-8")

    async def ask(request):
        raise AssertionError("no card for a file the reader was not tested on")

    _result, error, message = _teach_import(_dispatcher(client, ask), {"key": "kestrel", "file": str(upload), "commit": True})

    assert error is not None and f"run statement_normalizer_test on {upload}" in message


def test_a_reader_that_fails_its_test_gets_no_teach_import_card(workspace) -> None:
    client = _client(workspace)
    assert _staged_and_tested(workspace, client, sign="-")["summary"]["valid"] is False
    asked: list = []

    async def ask(request):
        asked.append(request)
        return SimpleNamespace(approved=True, reason=None)

    upload = str(workspace / "uploads" / "kestrel_2026_10.csv")
    _result, error, message = _teach_import(_dispatcher(client, ask), {"key": "kestrel", "file": upload, "commit": True})

    assert error is not None and "must pass statement_normalizer_test" in message
    assert asked == []
    assert _active(client) == [] and _ledger(workspace) == []


def test_a_staged_reader_for_a_new_bank_makes_the_bank_visible_nowhere_until_approved(workspace) -> None:
    """Staging and testing a reader asks nothing, so neither may register its bank or let the bank's name reach an
    import: an active reader's bank is always registered, and only an approved card makes a reader active."""
    from finance_cli.importers.normalizers import get_normalizer_loader, resolve_user_normalizers_dir
    from finance_cli.institution_names import user_registry_path

    client = _client(workspace)
    assert _staged_and_tested(workspace, client)["summary"]["valid"] is True

    assert not is_known("Kestrel Bank")
    assert not user_registry_path().exists() or "Kestrel" not in user_registry_path().read_text(encoding="utf-8")
    assert get_normalizer_loader().get_entry("kestrel") is None
    # A reader file that reached the active directory without its bank registered is not loaded at all.
    active_dir = resolve_user_normalizers_dir()
    active_dir.mkdir(parents=True, exist_ok=True)
    (active_dir / "kestrel.py").write_text(_kestrel_source(""), encoding="utf-8")
    reset_normalizer_loader_cache()
    assert get_normalizer_loader().get_entry("kestrel") is None
    assert _ledger(workspace) == []


def test_an_import_that_fails_after_the_reader_is_turned_on_says_the_rows_were_not_imported(workspace, monkeypatch) -> None:
    from finance_cli.commands import ingest

    real_import = ingest.handle_ingest_csv

    def import_that_fails_on_commit(args, conn, **kwargs):
        if args.commit:
            raise ValueError("the ledger is open read-only on this machine")
        return real_import(args, conn, **kwargs)

    monkeypatch.setattr(ingest, "handle_ingest_csv", import_that_fails_on_commit)
    client = _client(workspace)
    _staged_and_tested(workspace, client)

    async def ask(request):
        return SimpleNamespace(approved=True, reason=None)

    upload = str(workspace / "uploads" / "kestrel_2026_10.csv")
    result, error, _message = _teach_import(_dispatcher(client, ask), {"key": "kestrel", "file": upload, "commit": True})

    assert error is None, error
    data = result["data"]
    assert (data["activated"], data["inserted"]) == (1, 0)
    assert data["not_done"] == (
        "The Kestrel Bank format was saved and turned on, but the rows were NOT imported: the ledger is open "
        "read-only on this machine. No transaction was added. To import them, ask CashNerd to import this file "
        "again; it now reads Kestrel Bank files this way."
    )
    assert data["next"].startswith(f"Tell the user: {data['not_done']}")
    assert _active(client) == ["kestrel"] and is_known("Kestrel Bank")
    assert _ledger(workspace) == []
