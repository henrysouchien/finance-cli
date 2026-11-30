from __future__ import annotations

from finance_cli.importers.row_meaning import meaning_check, reads_as


def direction_contradictions(lines: list[str], rows: list[dict[str, str]]) -> list[str]:
    return meaning_check(lines, rows)["direction_contradictions"]


def payment_contradictions(lines: list[str], rows: list[dict[str, str]]) -> list[str]:
    return meaning_check(lines, rows)["payment_contradictions"]


def _row(date: str, description: str, amount: str, account_type: str = "checking", **extra: str) -> dict[str, str]:
    return {"Date": date, "Description": description, "Amount": amount, "Account Type": account_type, **extra}


def _flip(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    return [{**row, "Amount": row["Amount"][1:] if row["Amount"].startswith("-") else f"-{row['Amount']}"} for row in rows]


def test_reads_as_says_each_direction_in_words_with_totals() -> None:
    rows = [
        _row("2026-10-06", "PANADERIA SOL", "-8.40"),
        _row("2026-10-20", "Online Transfer", "-50.00", **{"Is Payment": "true"}),
        _row("2026-10-25", "NOMINA KESTREL", "1500.00"),
        _row("2026-10-26", "Zero row", "0.00"),
    ]

    assert reads_as(rows) == {
        "lines": [
            "you spent $8.40 at Panaderia Sol on Oct 6, 2026",
            "you moved $50.00 out as a payment or transfer (Online Transfer) on Oct 20, 2026",
            "you received $1,500.00 from Nomina Kestrel on Oct 25, 2026",
        ],
        "money_in": "1500.00",
        "money_out": "58.40",
        "rows_in": 1,
        "rows_out": 2,
    }


def test_a_newest_first_running_balance_gives_each_row_its_direction() -> None:
    lines = [
        "Posted,Payee,Amount,Balance\n",
        "10/25/2026,ACME PAY,\"1,500.00\",\"2,469.60\"\n",
        "10/13/2026,BOOK SHOP,22.00,969.60\n",
        "10/06/2026,CAFE,8.40,991.60\n",
        "10/01/2026,CAFE,1.00,1000.00\n",
    ]
    correct = [
        _row("10/25/2026", "ACME PAY", "1500.00"),
        _row("10/13/2026", "BOOK SHOP", "-22.00"),
        _row("10/06/2026", "CAFE", "-8.40"),
    ]

    assert direction_contradictions(lines, correct) == []
    assert direction_contradictions(lines, _flip(correct)) == [
        'row 1 (10/25/2026 ACME PAY): the reader records money out of 1500.00, but the file\'s "Balance" rises by '
        "1500.00 on that row, which means money in",
        'row 2 (10/13/2026 BOOK SHOP): the reader records money in of 22.00, but the file\'s "Balance" falls by '
        "22.00 on that row, which means money out",
        'row 3 (10/06/2026 CAFE): the reader records money in of 8.40, but the file\'s "Balance" falls by 8.40 on '
        "that row, which means money out",
    ]


def test_a_card_balance_is_what_is_owed_so_a_charge_raises_it() -> None:
    lines = ["Date,Description,Amount,Balance\n", "2026-10-01,START,0.00,100.00\n", "2026-10-02,STORE,25.00,125.00\n"]

    assert direction_contradictions(lines, [_row("2026-10-02", "STORE", "-25.00", "credit_card")]) == []
    assert len(direction_contradictions(lines, [_row("2026-10-02", "STORE", "25.00", "credit_card")])) == 1


def test_type_and_split_columns_give_the_direction() -> None:
    typed = ["Date,Description,Amount,Type\n", "2026-10-02,STORE,25.00,DEBIT\n", "2026-10-03,EMPLOYER,900.00,CREDIT\n"]
    split = ["Date,Description,Debit,Credit\n", "2026-10-02,STORE,25.00,\n", "2026-10-03,EMPLOYER,,900.00\n"]
    correct = [_row("2026-10-02", "STORE", "-25.00"), _row("2026-10-03", "EMPLOYER", "900.00")]

    for lines in (typed, split):
        assert direction_contradictions(lines, correct) == []
        reasons = direction_contradictions(lines, _flip(correct))
        assert len(reasons) == 2
    assert 'the file\'s "Type" column says "DEBIT"' in direction_contradictions(typed, _flip(correct))[0]
    assert 'the file puts its amount in the "Credit" column' in direction_contradictions(split, _flip(correct))[1]


def test_pay_and_refund_words_contradict_money_out_only() -> None:
    rows = [_row("2026-10-03", "ACME PAYROLL", "-900.00"), _row("2026-10-04", "STORE REFUND", "12.00")]

    assert direction_contradictions([], rows) == [
        'row 1 (2026-10-03 ACME PAYROLL): the reader records money out of 900.00, but it is labelled "payroll", '
        "which means money in"
    ]


def test_a_file_without_evidence_contradicts_nothing() -> None:
    lines = ["Demo Header\n", "Date,Description,Amount\n", "2026-03-01,Coffee,-4.50\n"]

    assert direction_contradictions(lines, [_row("2026-03-01", "Coffee", "4.50")]) == []


HERON_LINES = [
    "Posted On|Details|Debit|Credit|Ref\n",
    "2026-10-04|HERON GROCERY 12|45.10||A1\n",
    "2026-10-11|HERON SALARY OCT||2100.00|A2\n",
    "2026-10-19|HERON PHARMACY 3|12.75||A3\n",
    "2026-10-27|HERON REFUND SHOE||30.00|A4\n",
]
HERON_ROWS = [
    _row("2026-10-04", "HERON GROCERY 12", "-45.10"),
    _row("2026-10-11", "HERON SALARY OCT", "2100.00"),
    _row("2026-10-19", "HERON PHARMACY 3", "-12.75"),
    _row("2026-10-27", "HERON REFUND SHOE", "30.00"),
]
OSPREY_LINES = [
    "When,What,Change,Running Balance\n",
    "03.10.2026,OSPREY CAFE,-4.20,995.80\n",
    "09.10.2026,OSPREY WAGES,1800.00,2795.80\n",
    "16.10.2026,OSPREY RENT,-950.00,1845.80\n",
    "24.10.2026,OSPREY BOOKSHOP,-21.30,1824.50\n",
]
OSPREY_ROWS = [
    _row("2026-10-03", "OSPREY CAFE", "-4.20"),
    _row("2026-10-09", "OSPREY WAGES", "1800.00"),
    _row("2026-10-16", "OSPREY RENT", "-950.00"),
    _row("2026-10-24", "OSPREY BOOKSHOP", "-21.30"),
]


def _flag_money_in(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    """The taught readers' fault (2492334b): every credit flagged as a payment."""
    return [{**row, "Is Payment": "1"} if not row["Amount"].startswith("-") else row for row in rows]


def test_a_reader_that_flags_every_credit_as_a_payment_is_contradicted_by_the_rows_and_the_sign() -> None:
    assert payment_contradictions(HERON_LINES, _flag_money_in(HERON_ROWS)) == [
        'row 2 (2026-10-11 HERON SALARY OCT): the reader flags money in of 2100.00 as a payment or transfer, but it '
        'is labelled "salary", which is income; the reader flags every money-in row (2 of 2) and nothing on this row '
        "names a transfer or payment, so the sign decided, not the row; leave Is Payment unset unless the row moves "
        "money between the user's own accounts or pays off a card or loan",
        'row 4 (2026-10-27 HERON REFUND SHOE): the reader flags money in of 30.00 as a payment or transfer, but it '
        'is labelled "refund", which is income; the reader flags every money-in row (2 of 2) and nothing on this row '
        "names a transfer or payment, so the sign decided, not the row; leave Is Payment unset unless the row moves "
        "money between the user's own accounts or pays off a card or loan",
    ]
    osprey = payment_contradictions(OSPREY_LINES, _flag_money_in(OSPREY_ROWS))
    assert len(osprey) == 1 and 'labelled "wages", which is income' in osprey[0]
    # Without income words, a flag on every credit is still the sign deciding.
    unnamed = [{**row, "Description": f"DEPOSIT {index}"} for index, row in enumerate(_flag_money_in(HERON_ROWS))]
    assert [reason.split(": ")[0] for reason in payment_contradictions(HERON_LINES, unnamed)] == [
        "row 2 (2026-10-11 DEPOSIT 1)",
        "row 4 (2026-10-27 DEPOSIT 3)",
    ]
    for lines, rows in ((HERON_LINES, HERON_ROWS), (OSPREY_LINES, OSPREY_ROWS)):
        assert meaning_check(lines, rows)["payment_contradictions"] == []


def test_flags_the_row_names_as_a_payment_or_transfer_pass() -> None:
    card = [
        "Date,Description,Amount\n",
        "2026-10-02,COFFEE,-4.50\n",
        "2026-10-05,GROCER,-60.00\n",
        "2026-10-20,PAYMENT THANK YOU,500.00\n",
        "2026-10-28,AUTOPAY PAYMENT RECEIVED,200.00\n",
    ]
    rows = [
        _row("2026-10-02", "COFFEE", "-4.50", "credit_card"),
        _row("2026-10-05", "GROCER", "-60.00", "credit_card"),
        _row("2026-10-20", "PAYMENT THANK YOU", "500.00", "credit_card", **{"Is Payment": "1"}),
        _row("2026-10-28", "AUTOPAY PAYMENT RECEIVED", "200.00", "credit_card", **{"Is Payment": "1"}),
    ]
    checked = meaning_check(card, rows)

    assert checked["payment_contradictions"] == []
    assert checked["verified"] == [
        "direction: not checked; the file gives no evidence of money in or out beyond the amounts",
        "payment flags: 2 rows flagged as a payment or transfer; none is labelled as income, none contradicts the "
        "file's type or category column, and no flag covers a whole direction without a transfer or payment word on "
        "the row",
    ]


def test_a_type_or_category_column_naming_something_else_contradicts_a_flag() -> None:
    lines = [
        "Date,Description,Amount,Type\n",
        "2026-10-02,STORE,-25.00,Sale\n",
        "2026-10-03,STORE,25.00,Return\n",
        "2026-10-04,ONLINE PYMT,300.00,Payment\n",
        "2026-10-05,STORE,-40.00,Sale\n",
    ]
    rows = [
        _row("2026-10-02", "STORE", "-25.00", "credit_card"),
        _row("2026-10-03", "STORE", "25.00", "credit_card", **{"Is Payment": "1"}),
        _row("2026-10-04", "ONLINE PYMT", "300.00", "credit_card", **{"Is Payment": "1"}),
        _row("2026-10-05", "STORE", "-40.00", "credit_card"),
    ]

    reasons = payment_contradictions(lines, rows)

    assert len(reasons) == 1
    assert reasons[0].startswith("row 2 (2026-10-03 STORE): the reader flags money in of 25.00")
    assert 'the file\'s "Type" column says "Return"' in reasons[0]
    assert "the reader flags every money-in row (2 of 2)" in reasons[0]


def test_verified_says_how_far_the_direction_check_reached() -> None:
    assert meaning_check(HERON_LINES, HERON_ROWS)["verified"] == [
        "direction: all 4 rows agree with the file's own evidence of money in or out",
        "payment flags: none set; the categoriser decides which rows are transfers",
    ]
    # The first row of a running balance has no step before it.
    assert meaning_check(OSPREY_LINES, OSPREY_ROWS)["verified"][0] == (
        "direction: 3 of 4 rows agree with the file's own evidence; the file says nothing about the other 1, so "
        "their direction is not checked"
    )


def test_reads_as_counts_the_rows_it_does_not_name() -> None:
    rows = [_row(f"2026-10-0{day}", f"SHOP {day}", "-5.00") for day in range(1, 6)] + [_row("2026-10-09", "PAY", "9.00")]

    lines = reads_as(rows)["lines"]

    assert lines[3] == "and 2 more rows of money out"
    assert lines[4:] == ["you received $9.00 from Pay on Oct 9, 2026"]


def test_a_file_with_no_evidence_of_direction_says_so_in_the_lines_the_user_confirms() -> None:
    # Kite's export: an amount column and a payment flag, nothing that says money in or out.
    lines = [
        "Date,Memo,Amount,Payment Flag\n",
        "2026-10-02,KITE COFFEE,-4.50,N\n",
        "2026-10-05,ACME CORP 7731,2400.00,N\n",
        "2026-10-21,KITE GROCER,-62.30,N\n",
    ]
    backwards = [
        _row("2026-10-02", "KITE COFFEE", "4.50"),
        _row("2026-10-05", "ACME CORP 7731", "-2400.00"),
        _row("2026-10-21", "KITE GROCER", "62.30"),
    ]

    checked = meaning_check(lines, backwards)

    assert checked["direction_contradictions"] == []
    assert checked["unverified"] == (
        "CashNerd could not verify from the file which way any of its money moved: besides the amounts, the file "
        "says nothing about money in or out, so the signs are this format's reading alone. If the $2,400.00 for "
        "Acme Corp 7731 on Oct 5, 2026 was really money in, this format reads the signs backwards and would record "
        "money you received as money you spent, and the reverse"
    )
    assert reads_as(backwards, unverified=checked["unverified"])["lines"][-1] == checked["unverified"]
    # Rows the file does show settle the sign: a running balance agreeing on 3 of 4 rows needs no such line, and nor
    # does a salary recorded as money in (a backwards reader would be contradicted on it).
    assert meaning_check(OSPREY_LINES, OSPREY_ROWS)["unverified"] is None
    wren = ["Date,Payee,Signed Amount\n", "2026-10-03,WREN BAKERY,-6.25\n", "2026-10-10,WREN SALARY,1950.00\n"]
    wren_rows = [_row("2026-10-03", "WREN BAKERY", "-6.25"), _row("2026-10-10", "WREN SALARY", "1950.00")]
    assert meaning_check(wren, wren_rows)["unverified"] is None
