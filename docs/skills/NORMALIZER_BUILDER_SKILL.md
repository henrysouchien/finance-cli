---
name: normalizer_builder
tool_packs:
  - normalizer
---

# Normalizer Builder Skill

Use this playbook when the agent enters dev mode to build or update a CSV normalizer for an unsupported institution.

## Goal

Produce a working normalizer module, validate it against the user's sample CSV, and then teach CashNerd the format and import the file on one approval card.

## CLI and MCP Entry Points

Use `finance_cli ingest adapters list --format json` to inspect all active
built-in and user adapters (keys, aliases, source names, account types, and
detection markers). The generated built-in table lives in
`docs/ingest/INGEST_WORKFLOW.md`; refresh it with
`python scripts/gen_ingest_adapter_docs.py` after changing a built-in.

The CLI builder delegates to the same MCP functions and real subprocess harness:

| CLI | MCP function |
|---|---|
| `ingest normalizer sample --file export.csv --lines 20` | `statement_normalizer_sample_csv(file, lines=20)` |
| `ingest normalizer stage --key my_bank --source-file my_bank.py` | `statement_normalizer_stage(key, source)` |
| `ingest normalizer test --file export.csv --institution my_bank` | `statement_normalizer_test(file, institution)` |
| `ingest normalizer import --key my_bank --file export.csv [--commit --expect-plan <plan>]` | `statement_normalizer_import(key, file, commit, expect_plan)` (the preview prints what the tested reader reads the file as, the bank it adds and the import preview, and their plan; `--commit` with that plan registers the bank if new, activates exactly that reader and imports exactly those rows) |
| `ingest normalizer register --name "My Bank" --alias mybank [--commit]` | `normalizer_register_institution(canonical_name, aliases)` |
| `ingest normalizer activate --key my_bank [--commit --expect-plan <plan>]` | `statement_normalizer_activate(key, commit, expect_plan)` (activates without importing: the preview prints the meaning lines its last passing test produced and their plan; `--commit` with that plan activates exactly that tested reader) |

Stage reads UTF-8 source from `--source-file`; do not pass the filename as source
code. Staging and testing take effect on nothing the user relies on: a staged
reader runs only in the normalizer sandbox, and neither asks for approval.
Import, register and activate preview by default and write with `--commit`.
Test records the passing staged content hash, the hash of the file it read and
the meaning lines; a test that reads no transaction does not pass. Import and
activation reject untested or changed source and a reader staged or tested again
since the preview its plan came from; import also rejects a file other than the
one the reader was tested on, and rows the ledger would no longer save as
previewed. A reader's SOURCE_NAME is the bank's name; a bank not registered yet
is registered when the user approves the reader. Updates to already-active user
modules remain available through `normalizer_update` in MCP.

## Workflow

0. Where it stands
   - At the start of every turn of this skill, call `statement_normalizer_status` (with `file` set to the `upload_path` when there is one) before anything else. It returns the banks already registered, the readers already staged with whether each passed the test, and the active readers. Continue from there: never stage a reader under a new key when one is staged for this file, and never assume an earlier turn's steps were lost. A turn can stop part-way; its steps still took effect.
   - Use the bank name the user gave. Keys come from `statement_normalizer_status` and from the tools' results; never ask the user for a key, an institution key or any internal name.
1. Sample
   - The file is the `upload_path` in the `<context>` block below, or, for a file attached earlier in this conversation, the `upload_path` in the app record of the turn it was attached in (`- file <name the user gave>: upload_path=<path>`). Pass it exactly as given to `statement_normalizer_sample_csv`, `statement_normalizer_test` and `statement_normalizer_import`. Never ask the user for a file path, or to attach a file again, while either gives its `upload_path`; ask only when neither does, or a tool says the file is no longer there.
   - Read the file with `statement_normalizer_sample_csv`: its raw first lines (quotes, tabs, trailing spaces and line endings visible), the line count, the delimiter, the header row after any preamble, and per column every distinct value of a flag column and the count of negative and positive amounts. Never use `code_execute` to look at the file: everything the analysis needs is in that result.
2. Analyze
   - Identify header row and any preamble/header junk before it.
   - Identify the columns that map to `Date`, `Description`, and `Amount`.
   - Identify the date format.
   - Identify how the export writes money out and money in (see Amount Direction).
   - Identify whether any rows are payments or transfers, and the evidence for each (see Payment Flag).
   - Identify the account type.
   - Identify where card ending or account ID comes from, if any.
3. Confirm
   - Present the analysis to the user and ask them to confirm or correct it before generating code.
4. Bank name
   - Set `SOURCE_NAME` to the bank's name as the user gave it. Do not register the bank first: approving the reader (step 9) registers a bank that is not registered yet.
5. Generate
   - Write the normalizer module with `PRIMARY_KEY`, `ALIASES`, `SOURCE_NAME`, `detect()`, and `normalize()`.
6. Stage
   - Call `statement_normalizer_stage` to write the module to staging. It asks no approval.
7. Test
   - Call `statement_normalizer_test` against the sample CSV.
   - Report the test in the words of its `checked` result: `verified` says what the test checked (the rows parsed, their direction against the file's own evidence and how many rows that covered, the payment flags) and nothing more. Never say rows, amounts or dates are "correct" or "all correct" beyond it. Ask the user to confirm what `user_confirms` names.
   - Tell the user what `reads_as` says, in its words: its `lines` ("you spent $8.40 at Panaderia Sol on Oct 6, 2026") and the money in and out. Never report signs as correct yourself; the test checks them against the file. When the last line says CashNerd could not verify which way the money moved, say so plainly and ask the user whether the named row really was money out (or in): the file cannot settle it, and a backwards reader records income as spending.
   - If `validation.direction_contradictions` is not empty, the reader has the direction backwards on those rows: fix the code. Do not argue with the file.
   - If `validation.payment_contradictions` is not empty, the reader flags rows as payments or transfers that are not (income, refunds, or a flag decided by the sign): fix the code (see Payment Flag). Do not argue with the file.
   - If the file has a category column, tell the user what `category_labels` says: the labels in `matched` will set those rows' categories (to the category named), the labels in `unmatched` will not (those rows import uncategorized, showing the bank's label as a hint, for the user to categorize). Never say the categories will fill in without naming which.
8. Fix
   - If the test fails or the output is wrong, call `normalizer_update` and re-run `statement_normalizer_test`.
9. Teach and import
   - Once the test passes on the user's file, call `statement_normalizer_import(key=<the key>, file=<its upload_path>, commit=True)` once, with the `upload_path` found as in step 1. The user sees one approval card: what the reader reads the file as (the meaning lines of its passing test, as the test produced them), the bank it adds when the bank is new, and the import preview (where the rows go, the rows it saves, rule matches). Approving registers the bank, activates exactly the tested reader and imports exactly those rows. Do not preview first, ask for confirmation in chat, or call `statement_normalizer_activate` and `ingest_csv` separately. Nothing is saved until the result says `saved=true`.
   - If the result says the reader must pass the test, or was tested on another file, test it on this file and call once more. If it says nothing was saved because something changed after the card was shown, tell the user that reason in its words and call once more for a new card.
   - If a saved result has `import_error`, the format is active but no row was imported: tell the user, and import the file with `ingest_csv(file=<its upload_path>, institution=<the key>, commit=True)`.

## Analysis Checklist

Answer these before writing code:

1. What unique header pattern should `detect(lines)` look for?
2. Which raw columns map to canonical fields?
3. How does the export write money out and money in, and what must `Amount` be for each (see Amount Direction)?
4. Which rows, if any, are payments or transfers, and what in the file says so (see Payment Flag)?
5. What account type should every normalized row emit?
6. Is there header junk to skip before `csv.DictReader`?
7. Is there card ending, account number, or filename metadata worth extracting?

## Normalized Row Contract

Required fields on every normalized row:

- `Date`
- `Description`
- `Amount`
- `Account Type`

Optional fields:

- `Card Ending`
- `Category`
- `Is Payment`
- `Source`
- `Transaction ID`
- `Reference ID`
- `Running Balance`
- `Stripe Txn ID`
- `Use Type`

Allowed `Account Type` values:

- `checking`
- `savings`
- `credit_card`
- `investment`
- `loan`

Use a stable `SOURCE_NAME` and set row `Source` to that same value when emitting it.

## Amount Direction

`Amount` is from the account holder's side: **negative = money out, positive = money in.** This is the one
convention; it holds for every account type and does not depend on how the bank writes its file.

- Money out (a purchase, a bill, a withdrawal, a card charge): `{"Date": "2026-10-06", "Description": "PANADERIA SOL", "Amount": "-8.40"}`
- Money in (pay, a deposit, a refund, a payment onto a card): `{"Date": "2026-10-25", "Description": "NOMINA KESTREL", "Amount": "1500.00"}`

This is not the Plaid convention (Plaid writes money out as positive) and not the debit-is-positive accounting
convention; do not carry either over. If the file already writes money out as negative, keep its signs. If it writes
money out as positive (or splits debits and credits into two columns, or marks them in a type column), emit money out
as negative.

## Payment Flag

`Is Payment` marks a row as money moving between the user's own accounts, or paying off a card or loan. A
flagged row counts as a transfer: it is left out of income and spending.

- Flag (the file says so on the row): a card payment (`PAYMENT THANK YOU`, `AUTOPAY PAYMENT RECEIVED` on a card;
  `CHASE CREDIT CRD AUTOPAY` out of checking), a transfer to or from the user's other account (`ONLINE TRANSFER TO
  SAVINGS`, `TRANSFER FROM CHK 1234`), a loan payment (`LOAN PMT`), a type or category column saying `Payment` or
  `Transfer`.
- Never flag income: salary, wages, payroll, direct deposits, deposits from other people, interest, dividends,
  refunds, returns, cashback (`HERON SALARY OCT`, `OSPREY WAGES`, `NOMINA KESTREL`, `HERON REFUND SHOE`, `INTEREST
  PAID`). They are money in that the user earned or got back, and must count as income.
- Never flag ordinary spending: purchases, bills, rent, fees, ATM withdrawals.

Never derive the flag from the sign or the column alone: money in is not a payment because it is money in, and a
`Credit` column holds pay and refunds as well as transfers. When the file gives no evidence on the row, leave
`Is Payment` unset (omit it or emit `""`); the categoriser then decides from the description, and the user can
correct a category later. The test fails a reader that flags income, flags every money-in or every money-out row
without a transfer or payment word on the row, or flags a row the file's type or category column names as something
else.

## Built-In Module Interface

Developer-owned modules under `finance_cli/importers/normalizers/` use a
path-based interface. They are trusted application code, not sandboxed builder
source:

```python
from pathlib import Path
from finance_cli.importers.csv_normalizers import NormalizeResult

PRIMARY_KEY = "my_bank"
ALIASES = ["my_bank_csv"]
SOURCE_NAME = "Registered Institution"

def detect(lines: list[str]) -> bool:
    """Inspect the sampled preamble/header lines."""

def normalize(file_path: Path) -> NormalizeResult:
    """Read the CSV path and return the canonical NormalizeResult dataclass."""
```

Built-ins open the path themselves (usually with `encoding="utf-8-sig"` and
`newline=""`) and may reuse application parsing helpers. The builder cannot
stage or overwrite these modules. Add built-ins using
`docs/developer/ADD_INSTITUTION_RUNBOOK.md`.

## User-Generated Module Interface

```python
PRIMARY_KEY = "wells_fargo"
ALIASES = ["wf"]
SOURCE_NAME = "Wells Fargo"

def detect(lines: list[str]) -> bool:
    """Return True when the raw file lines match this institution."""

def normalize(lines: list[str], file_name: str) -> dict:
    """Return:
    {
        "source_name": SOURCE_NAME,
        "rows": [...],
        "warnings": [...],
        "raw_row_count": int,
        "skipped_row_count": int,
    }
    """
```

Rules:

- `detect(lines: list[str]) -> bool` receives raw file lines and should check for unique header patterns.
- `normalize(lines: list[str], file_name: str) -> dict` receives raw file lines plus the basename of the original file.
- This signature is intentionally different from built-in `normalize(file_path)`: do not accept a path, import `pathlib`, or return the application dataclass from sandboxed user source. Return the dictionary payload shown above.
- Do not call `open()` or use `Path` for file I/O. The harness already read the file.
- Keep imports limited to the allowed stdlib modules provided by the sandbox.

## Common Patterns From Existing Normalizers

- Use `io.StringIO("".join(lines[header_idx:]))` plus `csv.DictReader` after finding the real header row.
- Skip preamble lines before the header row instead of assuming the CSV starts at line 1.
- Negate the file's amounts only when the file writes money out as positive (see Amount Direction); a file that already writes money out as negative keeps its signs.
- Set `Is Payment` only from a `Type`/category column that says payment or transfer, or from description phrases such as `payment`, `payment received`, `autopay`, `transfer to savings`, or similar institution-specific markers; never from the sign or the debit/credit column (see Payment Flag).
- Extract card ending from header junk or filename when available; leave it blank when it does not exist.
- Built-ins can reuse `_row_value(...)`, `_parse_amount(...)`, and `_format_amount(...)` from the application. User modules must define their own helpers with allowlisted stdlib modules (for example `decimal`); importing application helpers is not allowed by the sandbox.

## Error Handling

- Skip bad rows and add warnings such as `row 7: missing required fields` or `row 12: invalid amount 'abc'`.
- Do not crash because of one malformed row.
- Fail the test only when the file shape is incompatible or the output contract is invalid.
- If `statement_normalizer_test` shows validation errors, revise the code and re-test before activation.

## Activation Rules

- Never import with an untested staged normalizer.
- Never skip the stage -> test -> fix -> teach-and-import order.
- Built-in normalizers under `finance_cli/importers/normalizers/` are developer-owned; MCP tools are for user-generated modules in the user normalizer directory.
