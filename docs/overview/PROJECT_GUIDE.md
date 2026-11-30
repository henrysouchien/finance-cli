# Project Guide

Last audited: 2026-06-27

This repo has three main application areas, with private-runtime infrastructure alongside them:

- `finance_cli/` — shared Python engine, CLI, MCP tools, gateway helpers, Telegram modules, local sync, migrations, tests.
- `finance-web/` — FastAPI backend, React/Vite frontend, auth, billing, web chat, Plaid/Telegram webhooks, per-user data.
- `packages/cashnerd-mcp/` — npm package that installs the local MCP binary and skills.
- `infra/user_runtime/` — per-user AgentCore runtime, workspace replication, and durability support.

The CLI/engine remains the source of truth for finance behavior. The web app and agents should call into it instead of duplicating ledger logic.

## Quick Start

CLI / engine:

```bash
cd "${FINANCE_CLI_DIR:-./finance_cli}"  # From the checkout parent, or set FINANCE_CLI_DIR.
python3 -m pip install -e '.[dev]'
python3 -m finance_cli --help
python3 -m pytest -q
```

Web stack:

```bash
python3 -m pip install -e './finance-web[dev]'
cd finance-web/frontend
npm install
```

Then use `finance-web/README.md` for `.env`, gateway, backend/frontend, and Docker Compose commands.

For private-runtime backup, verification, and restore, use `../runbooks/PRIVATE_RUNTIME_OPERATIONS.md`.

## Command Surface

Top-level groups from `python3 -m finance_cli --help`:

```text
txn account cat daily weekly budget export ingest db dedup subs liquidity
balance liability loan plan plaid stripe schwab provider rules setup monthly
notify debt biz summary spending projection goal interventions reminders error issue
ops migrate ledger rulings tax agent
```

Command families:

- Ledger/data quality: `txn`, `account`, `cat`, `rules`, `dedup`, `db`, `ledger`, `rulings`
- Planning/reporting: `daily`, `weekly`, `summary`, `spending`, `projection`, `liquidity`, `balance`, `liability`, `debt`, `budget`, `goal`, `plan`, `biz`
- Ingest/integrations: `ingest`, `plaid`, `stripe`, `schwab`, `provider`, `export`, `monthly`
- Coaching/ops: `interventions`, `reminders`, `notify`, `setup`, `error`, `issue`, `ops`, `migrate`

JSON is the default output. Use `--format cli` for reports intended for people.

## Common Workflows

Health check:

```bash
python3 -m finance_cli setup check --format cli
python3 -m finance_cli db status --format cli
python3 -m finance_cli summary --format cli
```

Provider refresh:

```bash
python3 -m finance_cli plaid status --format cli
python3 -m finance_cli plaid sync --format cli
python3 -m finance_cli plaid balance-refresh --format cli
python3 -m finance_cli plaid liabilities-sync --format cli
python3 -m finance_cli stripe status --format cli
python3 -m finance_cli schwab status --format cli
```

Local file ingest:

```bash
python3 -m finance_cli ingest batch --dir ./inbox --commit --format cli
python3 -m finance_cli dedup backfill-aliases --commit --format cli
python3 -m finance_cli dedup cross-format --explain --format cli
python3 -m finance_cli dedup cross-format --tier auto --commit --reason "Reviewed auto-tier duplicates" --format cli
```

Monthly cycle:

```bash
python3 -m finance_cli monthly run --sync --ai --format cli                                  # preview
python3 -m finance_cli monthly run --sync --ai --commit --reason "monthly close" --format cli  # apply
python3 -m finance_cli notify budget-alerts --channel telegram --format cli
python3 -m finance_cli interventions list --format cli
```

Backup/export:

```bash
python3 -m finance_cli db backup --format cli
python3 -m finance_cli db export-preferences --format cli
python3 -m finance_cli export sheets --new --format cli
```

### Tax-year ledger hygiene (Phases 1, 3, and 5)

Follow [Tax-year ledger hygiene](../AGENT_WORKFLOWS.md#tax-year-ledger-hygiene) in order: backup, ingest/tie-out, dedup decisions, transfer adjudication, confirmed rulings, residual use types, then ledger health. The [schema cheat-sheet](../AGENT_WORKFLOWS.md#ledger-schema-cheat-sheet) explains the tables behind the evidence.

| Surface | Purpose |
|---|---|
| `ledger batches`, `ledger show`, `ledger undo`, `ledger health --year YYYY` | Inspect audited mutations, reverse reviewed batches, and require `ok=true` before filing export. |
| `ledger replay-delta <delta.json> [--commit --reason …] [--accept-overlap LOCAL[=REMOTE[:keep-remote]]] [--reject-overlap LOCAL] [--add-category LOCAL_ID=NAME]` | Carry a `cashnerd replication compare --delta-out` delta into the pinned record ledger (`FINANCE_CLI_DB`, whose `tenant_marker` must equal the delta's `replica.tenant_id`; any other target, or a delta without that tenant, is refused before the ledger is opened for writing): local-only pdf batches re-imported through the statement importer, field edits replayed by dedupe key onto rows that still match the delta's remote snapshot (else `conflict`), overlap candidates never counted twice: an undecided one is imported inactive with a replay-owned note line `overlap_pending:<remote key>`, which `compare` lists as an unresolved overlap until `--accept-overlap` (keep the replayed row, retire the remote row as dedup; the kept row takes over its Plaid id, so later Plaid updates land on it; `=REMOTE:keep-remote` keeps the remote row instead; a local row with several candidates needs `=REMOTE`) or `--reject-overlap` (keep both) decides it, on the original delta or a fresh one. A user can still reactivate a quarantined row by hand, like any user-deactivated row. A local Plaid pending row the record ledger proves was posted under a new id (an active posted row whose stored `raw_plaid_json.pending_transaction_id` names it; recorded by Plaid sync, back-filled with `plaid sync --backfill`) is listed as `superseded` instead of `local_only`/`edits_pending`, and its local `use_type`/category/notes/memo edits are carried onto the posted row under the same per-field rule; an unprovable one stays counted. A row Plaid removed on the record ledger is never reactivated by a replayed edit. A `category_missing` conflict is resolved with `--add-category` (created here under the local id, so `compare` converges to 0/0). One undoable ledger batch per replayed batch (it also records the categories its rows carry) plus one for the edit set. |
| `txn set-use-type` | Preview and commit reason-bearing, plan-bound use-type decisions, including decisions files. |
| `txn transfers detect`, `txn transfers review`, `txn transfers link`, `txn transfers reject` | Resolve transfer/payout legs before classification so they remain payments rather than Schedule C revenue. |
| `rulings propose`, `rulings confirm`, `rulings preview`, `rulings apply` | Turn intake/uncategorized evidence into confirmed classification policies; preview dollar impact and apply the approved plan. |
| `dedup config show`, `dedup config set`, `dedup overlay`, `dedup review`, `dedup decide` | Configure Dedup v2 lag/description gates, inspect coverage and tiers, and persist selected-pair decisions rather than blanket deactivation. |
| `db seed scan`, `db seed mark`, `db seed purge` | Find demo/seed records and preview marking or purging them before a reviewed commit. |
| `ingest tieout`, `ingest sections`, `ingest manifest` | Reconcile statement totals, inspect extracted sections, and track expected statement coverage. |
| `ingest doctor`, `ingest eval`, `ingest adapters` | Diagnose ingest readiness, evaluate extraction, and inspect/manage institution adapters. |

Ledger mutations carry reasons and batch evidence. Bind human approval through `ApprovalPark` to the preview's `plan_hash` and execute with `--expect-plan <hash>` where supported; never replace an approved plan with a broader write.

## Repo Map

```text
finance_cli/
  __main__.py              CLI entrypoint and command dispatch
  commands/                One module per command group
  migrations/              SQLite/SQLCipher migrations (version in db.py)
  mcp_server.py            FastMCP tool library
  tool_registry.py         MCP metadata/classification registry
  gateway/                 Chat gateway service, tools, code execution
  storage_mode.py          local/private_runtime placement lookup and fail-closed policy
  sync/                    local/web sync auth, middleware, subscribers
  telegram_bot/            local Telegram bot helpers and BotStore
  tests/                   CLI/engine pytest suite

finance-web/
  server/app.py            FastAPI app factory
  server/routers/          API route modules
  server/migrations/       PostgreSQL migrations
  frontend/src/            React app

docs/
  architecture/            Current architecture and legacy rationale
  overview/                Start-here guides
  operations/              Ops runbooks
  runbooks/                Private-runtime/Stripe runbooks
  developer/               Implementation guides
  planning/, completed/    Point-in-time planning/archive docs
```

## Runtime Notes

- `.env` at the repo root is auto-loaded by the CLI unless `FINANCE_CLI_DISABLE_DOTENV=1`.
- `FINANCE_CLI_DB` overrides the local DB path.
- Schema version comes from `finance_cli/db.py` (`SCHEMA_VERSION`); current migration counts are maintained only in [CURRENT_STATE.md](../architecture/CURRENT_STATE.md#current-counts) and guarded by `finance_cli/tests/test_docs_counts_drift.py`.
- Money is integer cents throughout the engine.
- File ingest is dry-run by default; use `--commit` to write.
- Provider sync cooldowns can be bypassed with `--force`.
- `GATEWAY_USER_KEYS` is required for gateway identity; the old shared gateway key envs are rejected.
- Web local-ledger routes should use `dependencies.get_user_conn()`; it refuses `private_runtime` ledger access on the edge.
- Eligible authenticated API requests for `private_runtime` users route to their owning AgentCore runtime, which runs the shared engine against its local ledger and persists workspace revisions to S3.
- PostgreSQL mode-lookup failures return HTTP 503 rather than opening local data. Without PostgreSQL, the CLI, `cashnerd start`, and runtime VM use local connections.
- Chat permits one stream per user across edge workers through PostgreSQL `chat_stream_leases`; local mode and the runtime VM use only the in-process lease.

## Verification

Last audit results from 2026-06-27:

```bash
.venv/bin/python -m pytest --collect-only -q finance_cli/tests
# 4245 tests collected

.venv/bin/python -m pytest --collect-only -q finance-web/server/tests
# 740 tests collected

cd finance-web/frontend
npm test -- --reporter=dot --passWithNoTests
# 545 tests passed in 48 files
```

Prefer collect/test commands over copying these counts into new docs.

## Related Docs

- `../architecture/CURRENT_STATE.md` — current architecture.
- `HOW_IT_WORKS.md` — runtime walkthrough.
- `../../finance_cli/README.md` — core package guide.
- `../../finance-web/README.md` — web setup and verification.
- `../../scripts/README.md` — operator/package script guide.
- `../runbooks/PRIVATE_RUNTIME_OPERATIONS.md` — private-runtime backup, verification, and restore.
- `../operations/SECRET_ROTATION.md` — secret/key rotation.
- `../developer/ADD_INSTITUTION_RUNBOOK.md` — CSV normalizer workflow.
