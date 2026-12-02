"""Two accounts at one bank (a checking and a savings at Larkmoor): statement import, account list, manifest."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from finance_cli.__main__ import main
from finance_cli.db import connect, initialize_database
from finance_cli.extractors import ExtractorMeta, ExtractorOutput, apply_pdf_text_tieout
from finance_cli.importers.pdf import ExtractResult

BANK = "Larkmoor Community Bank"


@pytest.fixture()
def db_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(path))
    monkeypatch.setenv("FINANCE_CLI_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    (tmp_path / "rules.yaml").write_text("{}\n", encoding="utf-8")
    initialize_database(path)
    return path


def _statement(ending: str, period: str, header: str, opening: str, closing: str, rows: list[tuple[str, str, str]]) -> str:
    """The text of a statement as the bank prints it: a header, the balances, then its rows."""
    lines = [
        f"Institution: {BANK}",
        f"Account Ending: {ending}",
        f"Statement Period: {period}-01 to {period}-28",
        *([header] if header else []),
        f"Opening Balance: {opening}",
        f"Closing Balance: {closing}",
        "Transactions:",
    ]
    lines.extend(f"{day} {description} {amount}" for day, description, amount in rows)
    return "\n".join(lines)


class _StatementReader:
    """The statement-reading service: it returns the rows; the product ties them out against the statement text."""

    name = "bsc"

    def __init__(self, texts: dict[str, str]) -> None:
        self.texts = texts

    def extract(self, pdf_path: Path, options) -> ExtractorOutput:
        text = self.texts[Path(pdf_path).name]
        ending = next(line.split(": ")[1] for line in text.splitlines() if line.startswith("Account Ending"))
        rows = [line.split(" ", 1) for line in text.splitlines() if line[:2] == "20"]
        transactions = [
            {
                "date": day,
                "description": rest.rsplit(" ", 1)[0],
                "amount_cents": round(float(rest.rsplit(" ", 1)[1]) * 100),
                "card_ending": ending,
                "source": BANK,
            }
            for day, rest in rows
        ]
        extracted = ExtractResult(
            transactions=transactions,
            extracted_total_cents=sum(int(txn["amount_cents"]) for txn in transactions),
            reconciled=False,
            warnings=[],
            statement_card_ending=ending,
        )
        apply_pdf_text_tieout(extracted, text, kind=options.account_type_hint, tolerance_cents=0)
        return ExtractorOutput(
            result=extracted,
            meta=ExtractorMeta(
                backend="bsc", bank_parser_label="bsc:api", provider="bsc", model_version="api-v1",
                reconcile_status=extracted.reconcile_status or "no_totals",
            ),
        )


def _reader(monkeypatch, texts: dict[str, str]) -> None:
    monkeypatch.setattr("finance_cli.commands.ingest.get_extractor", lambda *_a, **_k: _StatementReader(texts))


def _cli(args: list[str], capsys) -> tuple[int, dict[str, Any]]:
    code = main(args)
    return code, json.loads(capsys.readouterr().out)


def _import(path: Path, capsys) -> dict[str, Any]:
    """Preview the statement, then commit that preview, as its Next line says."""
    code, preview = _cli(["ingest", "statement", "--file", str(path), "--backend", "bsc", "--institution", BANK], capsys)
    assert code == 0, preview
    code, committed = _cli(
        [
            "ingest", "statement", "--file", str(path), "--backend", "bsc", "--institution", BANK, "--commit",
            "--expect-plan", preview["data"]["plan_hash"], "--reason", f"Import {path.name}",
        ],
        capsys,
    )
    assert code == 0, committed
    return committed["data"]


def _accounts(db_path: Path) -> list[dict[str, Any]]:
    with connect(db_path) as conn:
        return [dict(row) for row in conn.execute(
            "SELECT id, account_name, account_type, card_ending, is_active FROM accounts ORDER BY card_ending"
        )]


SAVINGS_JUNE = _statement(
    "9920", "2025-06", "Tax set-aside savings. This account does not pay interest.", "900.00", "100.00",
    [("2025-06-05", "TRANSFER FROM CHECKING X6614", "+900.00"), ("2025-06-13", "TRANSFER TO CHECKING X6614", "-1700.00")],
)
CHECKING_JUNE = _statement(
    "6614", "2025-06", "", "1000.00", "975.00", [("2025-06-02", "HALCYON STUDIO COOP RENT", "-25.00")],
)


def test_a_savings_statement_opens_a_savings_account_beside_the_checking_and_both_list_in_full(
    tmp_path: Path, db_path: Path, monkeypatch, capsys
) -> None:
    _reader(monkeypatch, {"savings.pdf": SAVINGS_JUNE, "checking.pdf": CHECKING_JUNE})
    for name in ("savings.pdf", "checking.pdf"):
        (tmp_path / name).write_bytes(name.encode())
        _import(tmp_path / name, capsys)

    accounts = _accounts(db_path)
    assert [(row["account_name"], row["account_type"]) for row in accounts] == [
        (f"{BANK} 6614", "checking"), (f"{BANK} 9920", "savings"),
    ]
    assert main(["account", "list", "--format", "cli"]) == 0
    listing = capsys.readouterr().out
    for row in accounts:
        line = next(line for line in listing.splitlines() if row["id"] in line)
        assert f"{BANK}  {row['account_name']}  {row['account_type']}" in line


def test_a_bank_account_the_user_set_to_savings_keeps_its_next_statements(
    tmp_path: Path, db_path: Path, monkeypatch, capsys
) -> None:
    # Statements whose text says neither checking nor savings: the import reads them as checking.
    plain = {
        f"{month}.pdf": _statement("9920", f"2025-{month}", "", opening, closing, [(f"2025-{month}-05", "DEPOSIT", amount)])
        for month, opening, closing, amount in (("05", "0.00", "900.00", "+900.00"), ("06", "900.00", "1000.00", "+100.00"))
    }
    _reader(monkeypatch, plain)
    (tmp_path / "05.pdf").write_bytes(b"may")
    _import(tmp_path / "05.pdf", capsys)
    [account] = _accounts(db_path)
    assert account["account_type"] == "checking"

    code, _ = _cli(["account", "set-type", account["id"], "--type", "savings"], capsys)
    assert code == 0
    (tmp_path / "06.pdf").write_bytes(b"june")
    june = _import(tmp_path / "06.pdf", capsys)

    assert june["account_id"] == account["id"]
    assert [(row["id"], row["account_type"]) for row in _accounts(db_path)] == [(account["id"], "savings")]


def test_re_importing_a_statement_from_processed_leaves_it_there(
    tmp_path: Path, db_path: Path, monkeypatch, capsys
) -> None:
    _reader(monkeypatch, {"larkmoor_community_bank_9920_stmt_2025_06.pdf": SAVINGS_JUNE})
    folder = tmp_path / "docs"
    folder.mkdir()
    statement = folder / "larkmoor_community_bank_9920_stmt_2025_06.pdf"
    statement.write_bytes(b"%PDF-1.7\njune\n%%EOF\n")
    first = _import(statement, capsys)
    processed = folder / "processed" / statement.name
    assert processed.is_file() and not statement.exists()

    code, _ = _cli(["ledger", "undo", first["batch_ids"][0], "--commit", "--reason", "import it again"], capsys)
    assert code == 0
    again = _import(processed, capsys)

    assert again["inserted"] == 2
    assert sorted(path.relative_to(folder).as_posix() for path in folder.rglob("*.pdf")) == [
        f"processed/{statement.name}"
    ]


def test_manifest_months_follow_the_savings_source_once_its_account_is_linked(
    tmp_path: Path, db_path: Path, monkeypatch, capsys
) -> None:
    monkeypatch.setattr("finance_cli.ingest_manifest.detect_sections", lambda path, *, conn=None: [])
    folder = tmp_path / "docs"
    folder.mkdir()
    for month in range(5, 13):
        (folder / f"larkmoor_community_bank_9920_stmt_2025_{month:02d}.pdf").write_bytes(
            b"%PDF-1.7\n" + f"savings {month}".encode() + b"\n" + b" " * 6000 + b"\n%%EOF\n"
        )
    sources = {}
    for label, extra in (("", ["--role", "mixed"]), ("savings 9920", ["--role", "personal", "--opened-on", "2025-05-01"])):
        code, added = _cli(
            ["tax", "sources", "add", "--year", "2025", "--kind", "bank", "--institution", BANK,
             *(["--profile-label", label] if label else []), *extra, "--reason", label or "checking"],
            capsys,
        )
        assert code == 0, added
        sources[label] = added["data"]["source_id"]
    with connect(db_path) as conn:
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending) "
            "VALUES ('sav', ?, ?, 'savings', '9920')",
            (BANK, f"{BANK} 9920"),
        )
        # A duplicate the user deactivated is not an account the files can be linked to.
        conn.execute(
            "INSERT INTO accounts (id, institution_name, account_name, account_type, card_ending, is_active) "
            "VALUES ('dup', ?, ?, 'checking', '9920', 0)",
            (BANK, f"{BANK} 9920"),
        )
        conn.commit()
    code, _ = _cli(["ingest", "manifest", "scan", "--dir", str(folder), "--year", "2025", "--method", "manual_upload"], capsys)
    assert code == 0

    code, unlinked = _cli(["ingest", "manifest", "verify", "--dir", str(folder), "--year", "2025"], capsys)
    assert code == 0, unlinked
    assert unlinked["data"]["missing_periods"] == {}
    [(key, unknown)] = unlinked["data"]["coverage_unknown"].items()
    assert key.lower() == f"{BANK}:9920".lower()
    assert "no account ending 9920 is linked" in unknown["reason"]
    assert unknown["next"] == [f"finance_cli tax sources link --year 2025 --source '<source-id>' --account sav"]
    assert main(["ingest", "manifest", "verify", "--dir", str(folder), "--year", "2025", "--format", "cli"]) == 0
    assert f"- months not known yet for {key}: no account ending 9920 is linked" in capsys.readouterr().out

    code, _ = _cli(
        ["tax", "sources", "link", "--year", "2025", "--source", sources["savings 9920"], "--account", "sav",
         "--reason", "savings 9920"],
        capsys,
    )
    assert code == 0
    code, linked = _cli(["ingest", "manifest", "verify", "--dir", str(folder), "--year", "2025"], capsys)
    assert code == 0, linked
    assert (linked["data"]["missing_periods"], linked["data"]["coverage_unknown"]) == ({}, {})
