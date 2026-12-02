# Ingest Workflow

Operational playbook for importing transactions from Plaid, PDF statements, and institution CSV exports.

## Current Import Surface

| Path | Command | Best Use |
|---|---|---|
| Plaid sync | `finance_cli plaid sync` | Ongoing automatic updates for linked institutions |
| PDF ingest | `finance_cli ingest statement` | Any PDF statement via AI (default), Azure, or BSC backends |
| Normalized CSV ingest | `finance_cli ingest csv` | Deterministic import when a supported CSV export exists |
| Mixed folder ingest | `finance_cli ingest batch` | Monthly dump-and-go for mixed `.pdf` + `.csv` folders |

Notes:
- Transaction imports (`ingest statement|csv|batch`) preview by default; add `--commit` to import. Acquisition and builder commands have their own file-writing behavior, described below.
- Legacy `txn import` still exists, but `ingest statement|csv|batch` is the primary workflow.

## Provider setup

AI provider/model selection has no environment-variable override. For both
`ingest statement` and `ingest batch`, precedence is:

1. Explicit `--provider` / `--model` flags.
2. `rules.yaml` under `ai_parser` (`provider`, `model`, and `profile`).
3. The model catalog's defaults for the selected profile (normally
   `transcription`).

A provider-only flag selects that provider's catalog model; a model-only flag
uses the catalog's provider match, falling back to a non-auto rules provider.
With `provider: auto`, selection follows catalog order (or
`ai_parser.provider_order`), restricted to keyed providers permitted by
`egress.allowed_providers`. Auto selection is not a retry/failover policy after
a provider request fails. Raw-statement egress policy still applies.

Credentials are separate from model selection:

| Backend/provider | Environment variables |
|---|---|
| AI / `openai` | `OPENAI_API_KEY` |
| AI / `claude` | `ANTHROPIC_API_KEY` |
| Azure | `AZURE_DI_ENDPOINT` and `AZURE_DI_API_KEY` |
| BSC | `BSC_API_KEY` |

For an Anthropic workspace-scoped key that requires it, set
`ANTHROPIC_WORKSPACE_ID`; transport sends it as the `anthropic-workspace-id`
header. Ordinary Anthropic keys do not require that header. Do not paste keys
into commands or reports. Use `ingest doctor --no-probe` before extraction to
inspect the effective provider/model and `config_source` without a network call.

## Choosing a Path

- **Supported CSV export:** use `ingest csv --institution KEY` for one file,
  or `ingest batch` to auto-detect a mixed folder. The generated adapter table
  below lists built-ins and aliases; `ingest adapters list` also shows the
  current user's active adapters.
- **Single-account PDF:** use `ingest statement --file`. `--account-id` tags
  extracted rows with an existing account; it does **not** filter PDF pages or
  select an account's section.
- **Combined / multi-account PDF:** inspect sections first, then explicitly
  select and route ledger sections. Summary pages accompany extraction;
  non-ledger sections are not imported as transactions.
- **Many PDFs/CSVs:** use `ingest batch --dir` with `--account-map` for
  file/last-four routing, or `--manifest` for acquisition routing hints.
  `--route N=...` applies section indices within each PDF, so prefer a matching
  account map when files have different layouts.

```bash
# Inspect detected section indices, page lists, kinds, last-four hints, and routes
finance_cli ingest sections --file combined.pdf --format json

# Optional: write verified section PDFs (explicit filesystem write, not an import)
finance_cli ingest sections --file combined.pdf --split-to ./split/ --format json

# Substitute indices and existing account IDs from your inspection; preview first
finance_cli ingest statement --file combined.pdf --sections 1,2 \
  --route 1=ACCOUNT_CHECKING --route 2=ACCOUNT_SAVINGS --require-reconciled --format json

# Mixed folder with per-file/per-section routing and strict PDF reconciliation
finance_cli ingest batch --dir ./inbox/ --account-map accounts.json \
  --sections auto --require-reconciled --recursive --format json
```

An `accounts.json` account map is a JSON array, for example:

```json
[
  {"match": {"filename_glob": "chase_*.pdf", "last4": "1234"}, "account_id": "ACCOUNT_CHECKING"},
  {"match": {"filename_glob": "chase_*.pdf", "last4": "5678"}, "account_id": "ACCOUNT_SAVINGS"}
]
```

PDF routing precedence is explicit `--route N=ACCOUNT` (or `N=skip`), then
the supplied account map, then saved `ingest_routes` rules, then a unique
last-four/account-kind/institution match with aliases resolved. Unresolved or
ambiguous sections are reported as unrouted, not guessed; inspect partial
results before committing. `--sections auto` / `all` considers detected ledger
sections; a comma-list selects specific indices. Routing, not `--account-id`,
determines which account receives each selected section.

To reuse an account map, preview `finance_cli ingest routes add --account-map
accounts.json`, then repeat with `--commit --reason "Reviewed account routing"
--expect-plan <hash>` from that preview. This saves DB-resident routing rules;
it does not rewrite `rules.yaml`. Add `--commit` to an import only after its
preview has the intended sections, routes, and reconciliation.

## Recommended Monthly Runbook

```bash
# 1) Drop statement PDFs + CSV exports into one folder
mkdir -p inbox
cp ~/Downloads/*.pdf ~/Downloads/*.csv inbox/

# 2) Dry-run (preview inserts/skips/errors)
finance_cli ingest batch --dir ./inbox/ --format cli

# 3) Commit write
finance_cli ingest batch --dir ./inbox/ --commit --format cli

# 4) Link accounts and deduplicate
finance_cli dedup backfill-aliases --commit
finance_cli dedup cross-format --explain        # inspect tiers and reasons first
finance_cli dedup cross-format --tier auto --commit --reason "Reviewed auto-tier duplicates"
```

Commit behavior:
- successful files are moved to `inbox/processed/`
- failed files remain in `inbox/`
- per-file failures are isolated; other files continue
- check `data.errors` in output; batch can return success with file-level failures
- previews do not import transactions or persist accounts, balances, import batches, aliases, or statement content
- preview `data.side_effects` reports allowed DB writes as `{table, rows, reason}` entries: real AI spend in `cost_ledger` and enabled dry-run outcome logging in `agent_command_outcomes`; analytics/error tables are suppressed
- AI previews can therefore incur charges; `side_effects: []` means no reported allow-listed DB writes, not that no provider request ran
- batch commit writes `ingest_run.json` with file/section outcomes and move destinations; `--run-record-out PATH` explicitly writes that record even in preview (the default preview does not create it)

### Acquisition manifest

Acquire the original PDF/CSV bytes where the files are accessible to the CLI.
Use institution-specific acquisition recipes for portal navigation; selectors
and download workarounds are not part of the ingest parser. For hostile portals,
record the failing technique, authentication requirement, and chosen alternative
in the institution recipe/hostile-site register rather than treating repeated
failed clicks or an empty document list as evidence of no issuance.

Use canonical institution names in filename-key form:
`{institution_key}_{last4|none}_{kind}_{YYYY}[_{MM}].{pdf|csv}`.
Kinds are `stmt`, `activity`, `tax`, or `annual`; months are two digits `01`–`12`,
not `jan` or `january`. For example, `chase_1234_stmt_2025_01.pdf`.
`none` means an unknown account ending, **not** proof that no document exists.
The filename is the only source of an entry's institution, account, kind and
period, and the bytes must be a receipt (PDF `%PDF-` magic and at least 5120
bytes; CSV nonempty UTF-8). `manifest scan` and `manifest verify` apply this one
rule: scan records only files that pass it, and every other PDF/CSV in the folder
is listed under `not_included` (with the rule it breaks and the fix: rename, or
download/export again) and counted in the summary; `--format cli` prints
`NOT INCLUDED: N file(s)`, one line per file and the scan command to rerun. Scan
still succeeds, with an empty manifest when no file passes. Fix the listed files
and scan again to include them.

```bash
# Scan writes/updates manifest.json; it is not a transaction-import preview
finance_cli ingest manifest scan --dir ./inbox/ --year 2025 --method manual_upload --format json
finance_cli ingest manifest verify --dir ./inbox/ --year 2025 --format json

# Preview and record acquisition evidence (before or after batch moves the files)
finance_cli ingest manifest sync-evidence --dir ./inbox/ --year 2025 --format json
finance_cli ingest manifest sync-evidence --dir ./inbox/ --year 2025 --commit \
  --reason "Reviewed acquired source files" --format json

# Preview routed imports; repeat with --commit only after reviewing the result
finance_cli ingest batch --dir ./inbox/ --manifest ./inbox/manifest.json \
  --require-reconciled --format json

# After committing imports, recompute printed rolls and account continuity
finance_cli ingest tieout --year 2025 --format json
```

`manifest.json` has `version: 1`, `year`, and an `entries` array. Acquired
entries record relative `path`, `sha256`, `size`, `magic_ok`, `institution_key`,
`account_last4`, `kind`, `period`, `method`, `native`, `verdict`, and `note`.
The access-mode `method` is one of `managed`, `relay`, `phone_mirror`, `api`,
`manual_upload`, or `plaid_statements`; optional `technique` is
`click_download`, `inpage_fetch`, `url_replay`, or `dom_scrape`.

Verification rechecks the manifest's names, file/manifest metadata, hashes, duplicate bytes,
and the same byte rule scan applies. A refusal lists each failing file with the
rule it breaks and its fix, then `Next:` the scan command that rebuilds the manifest.
It reports missing statement months per institution/account; missing periods
are warnings, so `ok: true` alone does not establish complete yearly coverage.
Matching source opened/closed dates bound expected statement months.
A committed `ingest statement` or `ingest batch` moves each imported file to
`processed/<path>` beside it; `verify`, `scan` and `sync-evidence` find an
acquired file there, still checking its hash and size. `verify` and
`sync-evidence` repeat the `not_included` list for folder files the manifest
does not hold; that list is a Finding, not a failure.

Record unsuccessful acquisition verdicts explicitly, with a note:
`portal_none` means the portal showed nothing and leaves coverage unfulfilled;
only issuer-confirmed `none_issued` attests that nothing was issued.
`unavailable` and `auth_blocked` remain blocked work, not completed evidence.
`sync-evidence` skips `portal_none`, maps `none_issued` to `attested`, and maps
blocked verdicts to `blocked`. A file reaches the tax source whose institution is
the same one through the institution-name registry, so any registered spelling
matches (`finance_cli ingest normalizer register --name "<institution>" --alias
"<file name's institution>" --commit` adds one). Every entry no tax source/account
takes is listed under `unmatched` (and `NOT MATCHED` under `--format cli`) with
why and the commands that fix it; nothing is recorded for it. Acquired bytes are
registered in `agent_artifacts` on commit and
recorded as `acquired`, preserving evidence already `reconciled`.
Preview is the default; `--commit --reason` records changes, and
`--expect-plan <hash>` can pin the reviewed preview.

Acquisition is not reconciliation: after import, use `ingest tieout` and its
`--record-evidence` preview/commit flow below to mark matching statement
evidence `reconciled`. Keep `manifest.json` (acquisition receipts) distinct from
`ingest_run.json` (batch processing results).


## Command Details

### `ingest batch` (mixed folder)

```bash
finance_cli ingest batch --dir ./inbox/ --format cli
finance_cli ingest batch --dir ./inbox/ --commit --format cli
```

Behavior:
- reads top-level `*.pdf` and `*.csv` in the target directory
- routes PDFs through the configured statement backend (AI by default)
- auto-detects CSV institution and normalizes before import
- processes files in sorted filename order

CSV auto-detection uses the active adapter registry. The built-in registry below
is generated; detection markers summarize static header checks, not the full
detection predicate. User-tier adapters are available only to their owner and
appear in `ingest adapters list`, not this table.

<!-- ADAPTERS:BEGIN -->
<!-- Generated by scripts/gen_ingest_adapter_docs.py; do not edit this block. -->
| Key | Aliases | Source | Account types | Detection markers |
|---|---|---|---|---|
| amex | american_express | American Express | credit_card | Appears On Your Statement As, Extended Details |
| apple_card | apple | Apple Card | credit_card | Amount (USD) |
| barclays | — | Barclays | credit_card | barclays |
| bofa_checking | — | Bank of America | checking | Date,Description,Amount,Running Bal., Summary Amt. |
| chase_checking | chase_bank, chase_chk | Chase | checking | Amount, Balance, Check or Slip, Description, Details, Posting Date |
| chase_credit | — | Chase | credit_card | Amount, Memo, Post Date, Transaction Date, Type |
| paypal_activity | paypal | PayPal | checking | Gross, TimeZone, Transaction ID |
| stripe_balance | stripe_activity, stripe_csv | Stripe | checking |  (utc), _, amount, created, currency, fee, id, net, source, type, ﻿ |
| venmo_wallet | venmo | Venmo | checking | Amount (total), Datetime, Funding Source |
<!-- ADAPTERS:END -->

Regenerate this block after changing an adapter:
`python scripts/gen_ingest_adapter_docs.py`.

Flags:
- `--backend` (`ai`, `azure`, `bsc`) — default `ai`; configurable in `rules.yaml` under `extractors.default_backend`
- `--provider` (`auto`, `openai`, or `claude`) for AI backend PDF parsing; see Provider setup
- `--model` model override for AI backend PDF parsing
- `--institution` institution name hint (required for BSC, optional for Azure)
- `--card-ending` card ending hint (recommended for non-AI backends)
- `--max-tokens` output token cap for AI parse
- `--allow-partial` allow PDF imports with blocked rows removed
- `--require-reconciled` require matched PDF balance rolls; `--allow-mismatch --reason` is a reviewed override only under the warn policy, not strict mode
- `--sections`, repeatable `--route`, and `--account-map` select/route PDF sections
- `--account-id` tag extracted rows with an existing account, not filter pages
- `--manifest` acquisition manifest for per-file routing hints (PDF and CSV)
- `--recursive` include nested files, excluding processed folders
- `--run-record-out` explicitly write the batch run record, including in preview
- `--commit` write mode

Important limit:
- `--replace` remains statement-only; batch exposes reconciliation and account-routing controls.

### `ingest adapters list` and `ingest normalizer`

```bash
# List active built-in and user-tier adapters, including aliases and detection markers
finance_cli ingest adapters list --format json

# Build a user-tier normalizer using the same sandbox and approval binding as MCP
finance_cli ingest normalizer sample --file export.csv --lines 20 --format json
finance_cli ingest normalizer stage --key my_bank --source-file my_bank.py --format json
finance_cli ingest normalizer test --file export.csv --institution my_bank --format json
finance_cli ingest normalizer import --key my_bank --file export.csv --format cli   # what the reader reads the file as, the bank it adds, the import preview, and their plan
finance_cli ingest normalizer import --key my_bank --file export.csv --commit --expect-plan <plan> --format json
# Without importing: register the bank and activate the reader on their own
finance_cli ingest normalizer register --name "My Bank" --alias mybank --commit --format json
finance_cli ingest normalizer activate --key my_bank --commit --expect-plan <plan> --format json
```

`adapters list` returns each adapter's `key`, `aliases`, `tier` (`built_in` or
`user`), `source_name`, statically declared `account_types`, and
`detect_signature`. A dynamic user normalizer may have no statically discoverable
account types. Staged modules do not appear until activated.

The builder commands call the MCP functions of the same names
(`statement_normalizer_sample_csv`, `statement_normalizer_stage`,
`statement_normalizer_test`, `statement_normalizer_import`,
`statement_normalizer_activate`); `register` calls
`institution_names.register_user_institution`, as MCP
`normalizer_register_institution` does. `sample` returns the raw first lines,
the line count, the delimiter, the header row after any preamble and per-column
values and amount signs: everything teaching a format needs, with no code to
run. Stage writes source to the current user's staging directory without
`--commit` and asks no approval in chat: a staged reader takes effect on nothing
until it is approved. Its `SOURCE_NAME` is the bank's name; a bank not
registered yet is registered when the reader is approved. Test runs the real
subprocess harness and records the tested source hash, the hash of the file it
read and the meaning lines it produced. A test that reads no transaction from
the file does not pass; a reader the file contradicts (direction or payment
flags) does not pass, and nothing can be imported or activated with it.

`import` is the one approval that teaches a format: its preview prints the
meaning lines of the passing test (including, when the file says nothing about
which way money moved, that the direction could not be verified and what a
backwards sign would do), the bank it adds when the bank is new, and the import
preview of the file the reader was tested on (account, rows, rule matches), with
the plan binding them. `--commit --expect-plan <plan>` registers the bank if new,
activates exactly that reader and imports exactly those rows; when the reader
was staged or tested again, or the ledger would no longer save the rows as
previewed, nothing is saved and the refusal says which. If the import itself
fails after activation, the reader stays active, no row is saved, and the result
says so (`import_error`): import the file again with `ingest csv`. `activate`
(and `register`) do the reader's part alone, with the same plan binding. The
chat's approval card is the same preview. Built-ins cannot be overwritten by the
builder; use MCP `normalizer_update` to revise an existing active user adapter.
See `docs/skills/NORMALIZER_BUILDER_SKILL.md` for the two module interfaces.

### `ingest doctor` (provider preflight)

```bash
# Inspect credentials, dependencies, model/pricing configuration, and egress policy offline
finance_cli ingest doctor --no-probe --format json

# Include a small live provider probe (may incur usage charges)
finance_cli ingest doctor --provider openai --model gpt-4o-mini --format json
```

The diagnostic resolves the effective provider/model from flags, rules, catalog
defaults, or auto selection and reports `config_source`, per-backend checks, and
a recommended healthy backend. It checks the configured provider's credentials,
workspace-header requirements, model/pricing catalog, PDF/Azure dependencies,
BSC credentials, and raw-statement egress policy. `--no-probe` makes no network
requests. Live probes use an eight-token request and record cost under
`ingest_doctor`; no ledger transactions are imported. Diagnostics name required
environment variables, never expose key values or accept raw keys as flags.
`config_source` is `flag` for explicit CLI selection, `rules` for a configured
rules model, `catalog_default` for a rules provider using its catalog model,
or `auto` for catalog candidate selection.

### `ingest tieout` (committed statement rolls and continuity)

```bash
finance_cli ingest tieout --year 2025 --format json
finance_cli ingest tieout --year 2025 --account-id ACCOUNT --batch-id BATCH --format json

# Preview evidence transitions before explicitly recording them
finance_cli ingest tieout --year 2025 --record-evidence --format json
finance_cli ingest tieout --year 2025 --record-evidence --commit \
  --reason "Reviewed statement balance rolls and continuity" --format json
```

Tie-out recomputes statement balance rolls from committed import batches and the
statement's `pdf:<backend>:<hash>:` transaction keys, including inactive rows.
Cross-format deduplication therefore does not remove printed statement rows
from the roll. Results distinguish `matched`, `mismatch`, and `no_totals`, and
report account-chain closing-to-next-opening breaks and missing periods.
`--record-evidence` is a dry-run unless both `--commit` and `--reason` are supplied;
matching source evidence is then marked `reconciled` with
`reconcile_method=balance_roll` through the tax-source evidence API.

### `ingest statement` (PDF)

```bash
# single file
finance_cli ingest statement --file statement.pdf --format cli

# directory of PDFs
finance_cli ingest statement --dir ./statements/2026-01/ --commit --format cli
```

Behavior:
- requires exactly one of `--file` or `--dir`
- validates output before import (5-gate validation for AI, universal validator for all backends)
- supports strict reconciliation and replace workflows
- requires credentials per backend:
  - AI: `OPENAI_API_KEY` or `ANTHROPIC_API_KEY`
  - Azure: `AZURE_DI_ENDPOINT` + `AZURE_DI_API_KEY`
  - BSC: `BSC_API_KEY`

Flags:
- `--backend` (`ai`, `azure`, `bsc`) — default `ai`
- `--provider` (`auto`, `openai`, or `claude`) — AI backend only
- `--model` — AI backend only
- `--institution` — institution name hint (required for BSC)
- `--card-ending` — card ending hint (recommended for non-AI backends)
- `--max-tokens`
- `--allow-partial`
- `--require-reconciled` — require a matched balance roll, including on AI
- `--replace`
- `--account-id` (must already exist; tags rows only, never filters pages)
- `--commit`
- `--sections`, repeatable `--route`, and `--account-map` — section selection/routing
- `--allow-mismatch --reason` — reviewed mismatch override under the warn policy

#### Gate 4: strict reconciliation

AI Gate 4 ties the rows actually retained after confidence filtering to the
statement's printed opening/closing balances and summary components. It does
not merely accept an AI-supplied `reconciled` flag. Results are `matched`,
`mismatch`, or `no_totals`, with tie-out details for inspection.

`--require-reconciled` rejects both `mismatch` and `no_totals` in preview and
commit, including AI extraction. The `ai_parser.reconcile_policy` setting also
supports `require`, `warn` (default), and `off`. Under `warn`, previews report a
mismatch but commits block it unless explicitly approved with
`--allow-mismatch --reason "..."`; missing totals warn rather than establish a
match. `--allow-mismatch` does not bypass strict reconciliation. A low-confidence
partial import still has to tie out over the retained rows.

```bash
finance_cli ingest statement --file statement.pdf --require-reconciled --format json
finance_cli ingest statement --file statement.pdf --require-reconciled --commit --format json
```


### `ingest csv` (single CSV file)

```bash
finance_cli ingest csv --file export.csv --institution apple_card --format cli
finance_cli ingest csv --file export.csv --institution apple_card --commit --format cli
```

Supported institution keys and aliases come from the generated adapter table
above. Use `finance_cli ingest adapters list --format json` for the active
registry, including user-tier adapters, rather than maintaining a second list.

Notes:
- `--institution` is required for `ingest csv`
- for mixed folders, use `ingest batch` to auto-detect instead
- Stripe balance/history exports split processing fees from gross amounts and retain balance transaction IDs to deduplicate against `stripe sync`. The payment/transfer types are `payout`, `payout_reversal`, `payout_failure`, `payout_cancel`, `transfer`, `transfer_reversal`, `transfer_cancel`, `transfer_failure`, `transfer_refund`, `topup`, `topup_reversal`, `advance`, `advance_funding`, `issuing_authorization_hold`, `issuing_authorization_release`, and `issuing_transaction`. Stripe's `payment` type is a customer charge and remains business income.
- Only `stripe_fee`, `stripe_fx_fee`, `tax_fee`, `fee`, and `network_cost` are classified as `fee` / Cost of Goods Sold. Positive `application_fee` is Connect platform revenue (`application_fee` / Income: Business); `application_fee_refund` is a refund against that revenue (`refund` / Income: Business). Unknown fee-like type names receive no automatic category mapping.
- Explicit account routing retains legacy CSV duplicate identities, including rows previously deactivated by deduplication or by a user.

## Daily Plaid Sync

```bash
finance_cli plaid sync --format cli
finance_cli plaid sync --force --format cli
finance_cli plaid sync --item <item_id> --format cli

finance_cli plaid balance-refresh --format cli
finance_cli plaid liabilities-sync --format cli
```

Use Plaid for ongoing linked accounts; use `ingest` commands for backfill, statement-only institutions, and recovery when linking fails.

## Choosing a Path

1. Mixed PDFs + CSVs in one folder: `ingest batch`.
2. Linked institution ongoing updates: `plaid sync`.
3. Single supported CSV export: `ingest csv`.
4. Single PDF statement or unsupported CSV format: `ingest statement`.
5. Need replace/reconciliation/account override controls: `ingest statement` (not batch).

## Backfill Patterns

### Bulk mixed backfill

```bash
mkdir -p inbox
cp ./statements/*.pdf ./exports/*.csv inbox/
finance_cli ingest batch --dir ./inbox/ --commit --format cli
```

### Bulk PDF-only backfill

```bash
finance_cli ingest statement --dir ./statements/ --commit --format cli
```

### Bulk CSV-only backfill

```bash
for f in ./exports/*.csv; do
  finance_cli ingest csv --file "$f" --institution apple_card --commit --format cli
done
```

### Backfill a tax year from statements

Use statements (not a fresh Plaid link) to reconstruct a full tax year:

```bash
# 1) Collect the year's statement PDFs and supported CSV exports in one folder
mkdir -p inbox
cp ./statements/2025/*.pdf ./exports/2025/*.csv inbox/

# 2) Preview, then commit the mixed folder
finance_cli ingest batch --dir ./inbox/ --format cli
finance_cli ingest batch --dir ./inbox/ --commit --format cli

# 3) Link hash-based accounts to Plaid counterparts, then remove cross-format duplicates
finance_cli dedup backfill-aliases --commit --format cli
finance_cli dedup cross-format --explain --format cli
finance_cli dedup cross-format --tier auto --commit --reason "Reviewed tax-year duplicates" --format cli

# 4) Verify the tax-year window
finance_cli txn list --from 2025-01-01 --to 2025-12-31 --format cli
```

## What Plaid cannot do for tax prep

- The Plaid transaction history window is fixed at Link initialization; relinking or re-syncing does not extend it backwards. Backfill older periods from statements with `ingest batch` / `ingest statement` above.
- Plaid does not provide tax forms such as 1099s; obtain those from the institution.
- Plaid statements are depository-only; credit-card and other statement history must come from PDF/CSV statement ingest.

## Post-Import: Aliases and Cross-Format Dedup

After importing CSV/PDF data alongside Plaid, link the account identities before reviewing duplicate pairs:

```bash
# 1) Link hash-based CSV/PDF accounts to their Plaid counterparts
finance_cli dedup backfill-aliases              # dry-run
finance_cli dedup backfill-aliases --commit     # persist

# 2) Inspect Dedup v2 signals and account/year coverage
finance_cli dedup config show
finance_cli dedup cross-format --explain
finance_cli dedup overlay --account-id <X> --year <Y>

# 3) Commit only the reviewed candidate tier
finance_cli dedup cross-format --tier auto --commit --reason "Reviewed auto-tier duplicates"
finance_cli dedup cross-format --tier likely --commit --reason "Reviewed likely-tier duplicates"

# 4) Review unresolved pairs and persist explicit decisions
finance_cli dedup review
finance_cli dedup decide --pairs decisions.json
finance_cli dedup decide --pairs decisions.json --commit --reason "Reviewed duplicate evidence" --expect-plan <hash>
```

How it works:
- `backfill-aliases` matches hash-based CSV/PDF accounts to Plaid accounts using canonical institution names and card endings; it stores those identities in `account_aliases`.
- Dedup v2 reports `auto | likely | review` tiers with `reasons[]`. Amount/account compatibility, posting-date lag, and normalized description signals determine confidence; date/amount-only ("key-only") coincidence is not proof of duplication and belongs in manual review.
- Inspect `dedup config show` before relying on lag/description gates. `dedup config set` supports `--date-lag-days`, `--min-desc-chars`, and `--review-amount-only-lag-days`, optionally scoped with `--account-id`; preview changes before adding `--commit --reason "..." --expect-plan <hash>`. Preview candidates again after changing a gate; weakening a gate is not approval to delete its newly matched rows.
- Use `--tier auto` or `--tier likely` to restrict a cross-format commit (`--tier auto,likely` or repeated `--tier` selects both). Use `--pairs pairs.json` or repeatable `--pair <keep_id>:<remove_id>` for explicit reviewed selections. An explicit pair selection overrides tier filtering but never structural protections. Add `--expect-pairs <N>` to guard the selected count and `--expect-plan <hash>` to pin the preview.
- `dedup review` accepts `--account-id` / `--year` and returns grouped pairs plus a `decision_template`. `dedup decide` records `duplicate` (keep/deactivate) or `keep_both` in `dedup_pair_decisions`; a `keep_both` pair is not proposed again, including same-source candidates. Inspect the preview before adding `--commit --reason`.
- For same-source CSV duplicates, inspect `finance_cli dedup same-source` first, then select reviewed transaction IDs with `--ids id1,id2` or `--ids-file ids.json` and add `--commit --reason "Reviewed same-source duplicates"`. ID files accept a JSON list of strings or one ID per line. Both selectors require `--commit`; combined selectors are merged and duplicate IDs are removed.
- `dedup overlay --account-id <X> --year <Y>` explains source/date coverage across the account and its aliases. Use it to identify gaps or overlap; it is not itself a duplicate-removal command.
- Keeper selection respects source priority (`csv_import` > `plaid` > `pdf_import`) and protected split families; inspect the reported protections rather than manually deactivating protected rows.
- Plaid re-sync honors `transactions.inactive_reason`: it never reactivates rows deactivated by a user (`user`), dedup (`dedup`), or splitting (`split_parent`). A row removed only by Plaid (`plaid_removed`) may return when Plaid restores it.
- Alias backfill and committed dedup decisions can be rerun without reapplying the same removal.

Selected-pair file formats (replace the example IDs with IDs from the preview):

```json
[{"keep_id": "csv_1", "remove_id": "pdf_1"}]
```

Use that list as `pairs.json` with `finance_cli dedup cross-format --pairs pairs.json`; preview first, then repeat with `--commit --reason "Reviewed selected pairs" --expect-plan <hash>`. For one pair, use `finance_cli dedup cross-format --pair csv_1:pdf_1` with the same preview/commit discipline.

A `decisions.json` file for `dedup decide` includes the outcome and evidence:

```json
[
  {"keep_id": "csv_1", "remove_id": "pdf_1", "decision": "duplicate", "reason": "Same statement charge confirmed"},
  {"keep_id": "csv_2", "remove_id": "pdf_2", "decision": "keep_both", "reason": "Distinct purchases confirmed"}
]
```

When to run:
- After any CSV/PDF import where the institution is also Plaid-linked (e.g., Barclays, Chase)
- After linking a new institution via Plaid that already has CSV/PDF history
- The monthly runbook should include these as steps 4-5 after `ingest batch`

## Dedup and Idempotency

- Plaid dedupe uses Plaid transaction identity.
- PDF ingest dedupes by file hash + backend and per-row PDF keys (backend-scoped).
- CSV ingest dedupes by normalized row fingerprint keys.
- Cross-format dedup resolves account aliases and matches across sources by (account, date, amount).
- Re-importing the same data is safe; duplicates are skipped.

## Verification

```bash
# Verify statement window
finance_cli txn list --from 2026-01-01 --to 2026-01-31 --format cli

# Inspect recent import batches
sqlite3 "${FINANCE_CLI_DB:-finance_cli/data/finance.db}" \
"SELECT source_type, bank_parser, file_path, imported_count, skipped_count, reconcile_status, created_at
   FROM import_batches
  ORDER BY created_at DESC
  LIMIT 20;"
```

## Adding Institutions

For new CSV adapters, follow the [Add Institution Runbook](../developer/ADD_INSTITUTION_RUNBOOK.md).
For PDF-only institutions, `ingest statement` works without a new regex parser. Multiple backends can be used to compare extraction quality on the same PDF.
