from __future__ import annotations

import importlib
from pathlib import Path
from textwrap import dedent

import pytest

from finance_cli.db import initialize_database
from finance_cli.importers import normalize_csv
from finance_cli.importers.normalizers import reset_normalizer_loader_cache
from finance_cli.user_context import UserContext, reset_user_context, set_user_context


@pytest.fixture()
def mcp_module(tmp_path: Path, monkeypatch):
    db_path = tmp_path / "finance.db"
    monkeypatch.setenv("FINANCE_CLI_DB", str(db_path))
    monkeypatch.setenv("FINANCE_CLI_DISABLE_DOTENV", "1")
    monkeypatch.setenv("FINANCE_CLI_HOME", str(tmp_path / ".finance_cli"))
    monkeypatch.delenv("FINANCE_CLI_NORMALIZER_DIR", raising=False)
    monkeypatch.delenv("FINANCE_CLI_INSTITUTION_NAMES_PATH", raising=False)
    initialize_database(db_path)
    reset_normalizer_loader_cache()
    import finance_cli.mcp_server as mcp_server

    module = importlib.reload(mcp_server)
    reset_normalizer_loader_cache()
    yield module
    reset_normalizer_loader_cache()


def _write_csv(path: Path) -> Path:
    path.write_text(
        "Demo Header\nDate,Description,Amount\n2026-03-01,Coffee,-4.50\n",
        encoding="utf-8-sig",
    )
    return path


def _normalizer_source(
    amount: str,
    *,
    primary_key: str = "demo_bank",
    aliases: tuple[str, ...] = ("demo",),
    source_name: str = "Demo Bank",
) -> str:
    return (
        dedent(
            f"""
            PRIMARY_KEY = {primary_key!r}
            ALIASES = {list(aliases)!r}
            SOURCE_NAME = {source_name!r}

            import csv
            import io


            def detect(lines):
                return any("Demo Header" in line for line in lines)


            def normalize(lines, file_name):
                reader = csv.DictReader(io.StringIO("".join(lines[1:])))
                rows = []
                for row in reader:
                    rows.append(
                        {{
                            "Date": row["Date"],
                            "Description": row["Description"],
                            "Amount": "{amount}",
                            "Account Type": "checking",
                            "Source": "Wrong Source",
                        }}
                    )
                return NormalizeResult(
                    rows=rows,
                    source_name="Wrong Source",
                    warnings=[],
                    raw_row_count=len(rows),
                    skipped_row_count=0,
                )
            """
        ).strip()
        + "\n"
    )


def _register_demo_bank(mcp_module) -> dict:
    return mcp_module.normalizer_register_institution(
        canonical_name="Demo Bank", aliases=["demo"]
    )


def _assert_tool_error(response: dict, error_class: str, message: str) -> None:
    assert response["status"] == "error"
    assert response["error_class"] == error_class
    assert message in response["message"]
    assert response["error"] == response["message"]
    assert response["names_correction"]["tool"]
    assert response["suggested_tool_calls"]


def test_mcp_normalizer_stage_test_activate_update_workflow(
    mcp_module, tmp_path: Path
) -> None:
    from finance_cli.institution_names import is_known

    csv_path = _write_csv(tmp_path / "demo.csv")

    sample = mcp_module.statement_normalizer_sample_csv(file=str(csv_path), lines=2)
    assert sample["data"]["line_count"] == 2
    assert "Demo Header" in sample["data"]["text"]
    # The teach flow reads the file from this result, never from code: preamble, header and the amounts' signs.
    assert sample["data"]["byte_order_mark"] is True
    assert (sample["data"]["delimiter"], sample["data"]["header"]) == (",", ["Date", "Description", "Amount"])
    assert sample["data"]["rows_before_header"] == 1
    assert sample["data"]["columns"][2]["numbers"] == {"negative": 1, "positive": 0, "zero": 0, "decimal_comma": False}

    # A reader for a bank the user has not registered stages: approving it registers the bank.
    stage_result = mcp_module.statement_normalizer_stage(
        key="demo_bank", source=_normalizer_source("-1.00")
    )
    assert stage_result["summary"]["staged"] is True
    assert stage_result["data"]["primary_key"] == "demo_bank"

    listed_before = mcp_module.statement_normalizer_list()
    assert all(
        item["primary_key"] != "demo_bank"
        for item in listed_before["data"]["normalizers"]
    )

    test_result = mcp_module.statement_normalizer_test(
        file=str(csv_path), institution="demo_bank"
    )
    assert test_result["data"]["tier"] == "staged_user"
    assert test_result["data"]["validation"]["valid"] is True
    assert test_result["data"]["sample_rows"][0]["Source"] == "Demo Bank"

    validate_result = mcp_module.normalizer_validate(
        file=str(csv_path), institution="demo_bank"
    )
    assert validate_result["data"]["validation"]["valid"] is True

    # The demo file says nothing about money in or out, so the lines the user confirms say the sign is unverified.
    assert test_result["data"]["reads_as"]["lines"] == [
        "you spent $1.00 at Coffee on Mar 1, 2026",
        "CashNerd could not verify from the file which way any of its money moved: besides the amounts, the file "
        "says nothing about money in or out, so the signs are this format's reading alone. If the $1.00 for Coffee "
        "on Mar 1, 2026 was really money in, this format reads the signs backwards and would record money you "
        "received as money you spent, and the reverse",
    ]
    activate_result = mcp_module.statement_normalizer_activate(key="demo_bank", commit=True)
    assert activate_result["summary"]["activated"] is True
    assert activate_result["data"]["adds_bank"] == "Demo Bank"
    assert is_known("Demo Bank")

    detect_result = mcp_module.normalizer_detect(file=str(csv_path))
    assert detect_result["data"]["institution"] == "demo_bank"
    assert detect_result["data"]["tier"] == "user"

    listed_after = mcp_module.statement_normalizer_list()
    assert any(
        item["primary_key"] == "demo_bank" and item["tier"] == "user"
        for item in listed_after["data"]["normalizers"]
    )
    assert normalize_csv(csv_path, "demo_bank").rows[0]["Amount"] == "-1.00"

    update_result = mcp_module.normalizer_update(
        key="demo_bank", source=_normalizer_source("-2.00")
    )
    assert update_result["summary"]["updated"] is True

    response = mcp_module.statement_normalizer_activate(key="demo_bank", commit=True)
    _assert_tool_error(response, "ValueError", "must pass statement_normalizer_test")

    mcp_module.statement_normalizer_test(file=str(csv_path), institution="demo_bank")
    mcp_module.statement_normalizer_activate(key="demo_bank", commit=True)
    assert normalize_csv(csv_path, "demo_bank").rows[0]["Amount"] == "-2.00"


def test_a_reader_that_reads_no_transaction_from_the_file_does_not_pass(mcp_module, tmp_path: Path) -> None:
    hosts = tmp_path / "hosts"
    hosts.write_text("127.0.0.1 localhost\n255.255.255.255 broadcasthost\n::1 localhost\n", encoding="utf-8")

    result = mcp_module.statement_normalizer_test(file=str(hosts), institution="apple_card")

    assert result["summary"]["valid"] is False
    assert "no transactions read: the reader found no row it could import in this file, so nothing was tested" in (
        result["data"]["validation"]["issues"]
    )


def test_normalizer_test_names_the_category_labels_that_map_and_those_that_do_not(
    mcp_module, tmp_path: Path
) -> None:
    from finance_cli.db import connect

    with connect(tmp_path / "finance.db") as conn:
        conn.execute("INSERT INTO categories (id, name, is_system) VALUES ('cat-groceries', 'Groceries', 0)")
        conn.commit()
    csv_path = tmp_path / "labels.csv"
    csv_path.write_text(
        "Demo Header\nDate,Description,Amount,Category\n"
        "2026-03-01,MERCADO VERDE,-30.00,groceries\n2026-03-02,PANADERIA SOL,-8.40,Bakery Treats\n"
        "2026-03-03,PANADERIA SOL,-6.10,Bakery Treats\n2026-03-04,TRANSFER,-5.00,\n",
        encoding="utf-8-sig",
    )
    source = _normalizer_source("-1.00", source_name="Demo Bank").replace(
        '"Source": "Wrong Source",', '"Source": "Demo Bank", "Category": row["Category"],'
    ).replace('source_name="Wrong Source"', 'source_name="Demo Bank"')
    _register_demo_bank(mcp_module)
    mcp_module.statement_normalizer_stage(key="demo_bank", source=source)

    result = mcp_module.statement_normalizer_test(file=str(csv_path), institution="demo_bank")

    assert result["data"]["category_labels"] == {"matched": {"groceries": "Groceries"}, "unmatched": ["Bakery Treats"]}


def test_mcp_normalizer_paths_are_scoped_to_request_user(
    mcp_module, tmp_path: Path
) -> None:
    alice_root = tmp_path / "users" / "alice"
    bob_root = tmp_path / "users" / "bob"
    uploads_dir = alice_root / "uploads"
    uploads_dir.mkdir(parents=True)
    csv_path = _write_csv(uploads_dir / "demo.csv")

    alice_token = set_user_context(
        UserContext.from_paths(
            db_path=alice_root / "finance.db",
            expected_user_id="alice",
            uploads_dir=uploads_dir,
        )
    )
    try:
        _register_demo_bank(mcp_module)
        stage_result = mcp_module.statement_normalizer_stage(
            key="demo_bank",
            source=_normalizer_source("-1.00"),
        )
        staged_path = Path(stage_result["data"]["staged_path"])
        assert staged_path.parent == (alice_root / "normalizers" / ".staging").resolve()

        mcp_module.statement_normalizer_test(file=str(csv_path), institution="demo_bank")
        activate_result = mcp_module.statement_normalizer_activate(key="demo_bank", commit=True)
        active_path = Path(activate_result["data"]["active_path"])
        assert active_path.parent == (alice_root / "normalizers").resolve()
    finally:
        reset_user_context(alice_token)

    bob_token = set_user_context(
        UserContext.from_paths(db_path=bob_root / "finance.db", expected_user_id="bob")
    )
    try:
        listed = mcp_module.statement_normalizer_list()
        assert all(
            item["primary_key"] != "demo_bank" for item in listed["data"]["normalizers"]
        )
    finally:
        reset_user_context(bob_token)


KESTREL_CSV = (
    "Fecha;Concepto;Importe;Saldo;Categoria\n"
    "2026-10-06;PANADERIA SOL;-8,40;991,60;Bakery Treats\n"
    "2026-10-13;LIBRERIA LUNA;-22,00;969,60;Books\n"
    "2026-10-25;NOMINA KESTREL;1500,00;2469,60;Paycheck\n"
)


def _kestrel_source(sign: str) -> str:
    """A Kestrel reader; `sign="-"` writes the chat's inverted reader ("positive = debit/expense")."""
    return dedent(
        f"""
        PRIMARY_KEY = "kestrel"
        ALIASES = []
        SOURCE_NAME = "Kestrel Bank"

        import csv
        import io
        from decimal import Decimal


        def detect(lines):
            return bool(lines) and lines[0].startswith("Fecha;Concepto;Importe")


        def normalize(lines, file_name):
            rows = []
            for row in csv.DictReader(io.StringIO("".join(lines)), delimiter=";"):
                amount = {sign}Decimal("".join("." if char == "," else char for char in row["Importe"]))
                rows.append({{
                    "Date": row["Fecha"],
                    "Description": row["Concepto"],
                    "Amount": f"{{amount:.2f}}",
                    "Account Type": "checking",
                    "Source": SOURCE_NAME,
                }})
            return {{"source_name": SOURCE_NAME, "rows": rows, "warnings": [], "raw_row_count": len(rows),
                    "skipped_row_count": 0}}
        """
    ).strip() + "\n"


def test_normalizer_test_fails_a_reader_whose_signs_the_file_contradicts(mcp_module, tmp_path: Path) -> None:
    csv_path = tmp_path / "kestrel_export_2026_10.csv"
    csv_path.write_text(KESTREL_CSV, encoding="utf-8")
    mcp_module.normalizer_register_institution(canonical_name="Kestrel Bank")
    mcp_module.statement_normalizer_stage(key="kestrel", source=_kestrel_source("-"))

    inverted = mcp_module.statement_normalizer_test(file=str(csv_path), institution="kestrel")

    assert inverted["summary"]["valid"] is False
    assert inverted["data"]["reads_as"]["lines"][0] == "you spent $1,500.00 at Nomina Kestrel on Oct 25, 2026"
    assert inverted["data"]["validation"]["direction_contradictions"] == [
        'row 2 (2026-10-13 LIBRERIA LUNA): the reader records money in of 22.00, but the file\'s "Saldo" falls by '
        "22.00 on that row, which means money out",
        'row 3 (2026-10-25 NOMINA KESTREL): the reader records money out of 1500.00, but it is labelled "nomina"; '
        'the file\'s "Saldo" rises by 1500.00 on that row, which means money in',
    ]
    response = mcp_module.statement_normalizer_activate(key="kestrel")
    _assert_tool_error(response, "ValueError", "must pass statement_normalizer_test")

    mcp_module.normalizer_update(key="kestrel", source=_kestrel_source(""))
    correct = mcp_module.statement_normalizer_test(file=str(csv_path), institution="kestrel")

    assert correct["summary"]["valid"] is True
    assert correct["data"]["validation"]["direction_contradictions"] == []
    assert correct["data"]["reads_as"] == {
        "lines": [
            "you spent $8.40 at Panaderia Sol on Oct 6, 2026",
            "you spent $22.00 at Libreria Luna on Oct 13, 2026",
            "you received $1,500.00 from Nomina Kestrel on Oct 25, 2026",
        ],
        "money_in": "1500.00",
        "money_out": "30.40",
        "rows_in": 1,
        "rows_out": 2,
    }
    # The preview (the chat's approval card) carries the lines the passing test produced, bound to that reader and file.
    preview = mcp_module.statement_normalizer_activate(key="kestrel")
    assert preview["data"]["approval_card"] == {"reads_as": correct["data"]["reads_as"]["lines"]}
    assert preview["data"]["saved"] is False and preview["data"]["tested_on"] == "kestrel_export_2026_10.csv"
    activated = mcp_module.statement_normalizer_activate(
        key="kestrel", commit=True, expect_plan=preview["data"]["plan_hash"]
    )
    assert activated["summary"]["activated"] is True
    assert [row["Amount"] for row in normalize_csv(csv_path, "kestrel").rows] == ["-8.40", "-22.00", "1500.00"]


HERON_CSV = (
    "Posted On|Details|Debit|Credit|Ref\n"
    "2026-10-04|HERON GROCERY 12|45.10||A1\n"
    "2026-10-11|HERON SALARY OCT||2100.00|A2\n"
    "2026-10-19|HERON PHARMACY 3|12.75||A3\n"
    "2026-10-27|HERON REFUND SHOE||30.00|A4\n"
)
OSPREY_CSV = (
    "When,What,Change,Running Balance\n"
    "03.10.2026,OSPREY CAFE,-4.20,995.80\n"
    "09.10.2026,OSPREY WAGES,1800.00,2795.80\n"
    "16.10.2026,OSPREY RENT,-950.00,1845.80\n"
    "24.10.2026,OSPREY BOOKSHOP,-21.30,1824.50\n"
)


def _heron_source(flag_credits: bool) -> str:
    """A Heron reader (separate Debit and Credit columns); `flag_credits` writes the taught fault (2492334b)."""
    return dedent(
        f"""
        PRIMARY_KEY = "heron_bank"
        ALIASES = []
        SOURCE_NAME = "Heron Bank"

        import csv
        import io
        from decimal import Decimal


        def detect(lines):
            return bool(lines) and lines[0].startswith("Posted On|Details|Debit|Credit")


        def normalize(lines, file_name):
            rows = []
            for row in csv.DictReader(io.StringIO("".join(lines)), delimiter="|"):
                debit = row["Debit"].strip()
                credit = row["Credit"].strip()
                amount = -Decimal(debit) if debit else Decimal(credit)
                out = {{"Date": row["Posted On"], "Description": row["Details"], "Amount": f"{{amount:.2f}}",
                        "Account Type": "checking", "Source": SOURCE_NAME, "Transaction ID": row["Ref"]}}
                if {flag_credits!r} and credit:
                    out["Is Payment"] = "1"
                rows.append(out)
            return {{"source_name": SOURCE_NAME, "rows": rows, "warnings": [], "raw_row_count": len(rows),
                    "skipped_row_count": 0}}
        """
    ).strip() + "\n"


def _osprey_source(flag_credits: bool) -> str:
    """An Osprey reader (a signed Change and a running balance); `flag_credits` writes `is_payment = amount > 0`."""
    return dedent(
        f"""
        PRIMARY_KEY = "osprey_savings"
        ALIASES = []
        SOURCE_NAME = "Osprey Savings"

        import csv
        import io
        from decimal import Decimal


        def detect(lines):
            return bool(lines) and lines[0].startswith("When,What,Change,Running Balance")


        def normalize(lines, file_name):
            rows = []
            for row in csv.DictReader(io.StringIO("".join(lines))):
                day, month, year = row["When"].split(".")
                amount = Decimal(row["Change"])
                rows.append({{
                    "Date": f"{{year}}-{{month}}-{{day}}",
                    "Description": row["What"],
                    "Amount": f"{{amount:.2f}}",
                    "Account Type": "checking",
                    "Source": SOURCE_NAME,
                    "Running Balance": row["Running Balance"],
                    "Is Payment": "1" if {flag_credits!r} and amount > 0 else "",
                }})
            return {{"source_name": SOURCE_NAME, "rows": rows, "warnings": [], "raw_row_count": len(rows),
                    "skipped_row_count": 0}}
        """
    ).strip() + "\n"


@pytest.mark.parametrize(
    ("bank", "key", "file_name", "text", "source", "income", "flagged_reasons"),
    [
        (
            "Heron Bank",
            "heron_bank",
            "heron_export_2026_10.csv",
            HERON_CSV,
            _heron_source,
            {"HERON SALARY OCT": 210000, "HERON REFUND SHOE": 3000},
            ['labelled "salary", which is income', 'labelled "refund", which is income'],
        ),
        (
            "Osprey Savings",
            "osprey_savings",
            "osprey_activity_2026_10.csv",
            OSPREY_CSV,
            _osprey_source,
            {"OSPREY WAGES": 180000},
            ['labelled "wages", which is income'],
        ),
    ],
)
def test_a_reader_flagging_every_credit_as_a_payment_fails_and_a_correct_one_imports_pay_as_income(
    mcp_module, tmp_path: Path, bank, key, file_name, text, source, income, flagged_reasons
) -> None:
    csv_path = tmp_path / file_name
    csv_path.write_text(text, encoding="utf-8")
    mcp_module.normalizer_register_institution(canonical_name=bank)
    mcp_module.statement_normalizer_stage(key=key, source=source(True))

    flagged = mcp_module.statement_normalizer_test(file=str(csv_path), institution=key)

    assert flagged["summary"]["valid"] is False
    assert flagged["data"]["validation"]["direction_contradictions"] == []
    reasons = flagged["data"]["validation"]["payment_contradictions"]
    assert len(reasons) == len(flagged_reasons)
    for reason, expected in zip(reasons, flagged_reasons):
        assert expected in reason and "the sign decided, not the row" in reason
    assert set(reasons) <= set(flagged["data"]["validation"]["issues"])
    assert flagged["data"]["checked"]["verified"][-1] == (
        f"payment flags: {len(flagged_reasons)} of {len(flagged_reasons)} flagged rows contradicted"
    )
    response = mcp_module.statement_normalizer_activate(key=key, commit=True)
    _assert_tool_error(response, "ValueError", "must pass statement_normalizer_test")

    mcp_module.normalizer_update(key=key, source=source(False))
    correct = mcp_module.statement_normalizer_test(file=str(csv_path), institution=key)

    assert correct["summary"]["valid"] is True
    assert correct["data"]["validation"]["payment_contradictions"] == []
    verified = correct["data"]["checked"]["verified"]
    assert verified[0] == "parsed: 4 of 4 rows read, 0 skipped, 0 warnings, 0 row-contract issues"
    assert verified[2] == "payment flags: none set; the categoriser decides which rows are transfers"
    assert "cannot tell income from a transfer" in correct["data"]["checked"]["user_confirms"]
    mcp_module.statement_normalizer_activate(key=key, commit=True)

    imported = mcp_module.ingest_csv(file=str(csv_path), institution=key, commit=True)

    assert imported["data"]["saved"] is True
    from finance_cli.db import connect

    with connect(tmp_path / "finance.db") as conn:
        stored = {
            row["description"]: (row["amount_cents"], row["is_payment"], row["category"])
            for row in conn.execute(
                "SELECT t.description, t.amount_cents, t.is_payment, c.name AS category "
                "FROM transactions t LEFT JOIN categories c ON c.id = t.category_id"
            )
        }
    for description, cents in income.items():
        amount, is_payment, category = stored[description]
        assert (amount, is_payment) == (cents, 0)
        assert category != "Payments & Transfers"


def test_mcp_normalizer_stage_rejects_built_in_key_conflict(mcp_module) -> None:
    response = mcp_module.statement_normalizer_stage(
        key="amex",
        source=_normalizer_source(
            "-1.00",
            primary_key="amex",
            aliases=("american_express",),
            source_name="American Express",
        ),
    )
    _assert_tool_error(response, "ValueError", "built-in and cannot be staged")


def test_mcp_normalizer_activate_requires_prior_test(mcp_module) -> None:
    _register_demo_bank(mcp_module)
    mcp_module.statement_normalizer_stage(
        key="demo_bank", source=_normalizer_source("-1.00")
    )

    response = mcp_module.statement_normalizer_activate(key="demo_bank", commit=True)
    _assert_tool_error(response, "ValueError", "must pass statement_normalizer_test")


def test_mcp_normalizer_activate_rejects_stale_content_hash(
    mcp_module, tmp_path: Path
) -> None:
    csv_path = _write_csv(tmp_path / "demo.csv")
    _register_demo_bank(mcp_module)
    stage_result = mcp_module.statement_normalizer_stage(
        key="demo_bank", source=_normalizer_source("-1.00")
    )

    mcp_module.statement_normalizer_test(file=str(csv_path), institution="demo_bank")
    Path(stage_result["data"]["staged_path"]).write_text(
        _normalizer_source("-2.00"), encoding="utf-8"
    )

    response = mcp_module.statement_normalizer_activate(key="demo_bank", commit=True)
    _assert_tool_error(response, "ValueError", "must pass statement_normalizer_test")


def test_mcp_normalizer_register_institution_rejects_builtin_override(
    mcp_module,
) -> None:
    response = mcp_module.normalizer_register_institution(canonical_name="Chase")
    _assert_tool_error(
        response, "ValueError", "already exists in the built-in registry"
    )


def test_mcp_normalizer_update_rejects_missing_normalizer(mcp_module) -> None:
    response = mcp_module.normalizer_update(
        key="demo_bank", source=_normalizer_source("-1.00")
    )
    _assert_tool_error(response, "ValueError", "does not exist")


def test_mcp_normalizer_sample_csv_rejects_missing_file(
    mcp_module, tmp_path: Path
) -> None:
    response = mcp_module.statement_normalizer_sample_csv(
        file=str(tmp_path / "missing.csv")
    )
    _assert_tool_error(response, "FileNotFoundError", "missing.csv")
