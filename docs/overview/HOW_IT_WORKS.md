# How The System Works

Last audited: 2026-06-27

This is the plain-English runtime walkthrough. For the shortest architecture map, read `../architecture/CURRENT_STATE.md` first.

## 1. CLI And Engine

Every CLI command follows the same skeleton:

```text
python3 -m finance_cli <command>
    |
    v
finance_cli/__main__.py
    - load .env
    - build argparse parser
    - initialize_database()
    - connect()
    |
    v
commands/<group>.py handler
    |
    v
commands/common.py envelope
    - status
    - command
    - data
    - optional summary
    - optional cli_report
```

JSON is the default output. `--format cli` prints the handler's human report when one exists.

`initialize_database()` applies unapplied SQLite migrations from `finance_cli/migrations/`. The schema version is defined in `finance_cli/db.py`.

## 2. Ledger Ownership

`finance_cli/db.py:connect()` opens local SQLite/SQLCipher connections and enforces the edge's ledger-ownership boundary.

```text
edge users.storage_mode lookup (PostgreSQL)
    |
    +--> local: get_user_conn() -> local sqlite/sqlcipher connection
    |
    +--> private_runtime: runtime router -> user's AgentCore runtime
          -> shared engine -> runtime-local sqlite/sqlcipher connection
          -> workspace revisions persisted to the S3 desk bucket
```

The only storage modes are `local` and `private_runtime`. The edge never opens or provisions a `private_runtime` ledger: `get_user_conn()` returns 409 `private_runtime_user`, and `db.connect()` independently refuses the open. A configured PostgreSQL lookup failure returns HTTP 503 rather than falling back to local data.

Without PostgreSQL configuration, the CLI, `cashnerd start`, and runtime VM read storage mode as `local`. The runtime's local ledger is its working copy; the S3 desk workspace supplies durable persistence.

## 3. Web Requests

FastAPI routes live under `finance-web/server/routers/`. Most authenticated local-ledger routes depend on `get_user_conn()`. For `private_runtime` users, middleware forwards eligible authenticated API requests through the AgentCore tunnel before the edge handler runs; edge-owned routes remain on the edge.

```text
browser request
    |
    v
finance-web/server/app.py middleware
    |
    v
auth/session lookup
    |
    v
dependencies.get_user_conn()
    - refuse private_runtime ledger access on the edge
    - provision user paths if missing
    - connect(expected_user_id=user_id)
    |
    v
shared finance_cli logic
    |
    v
JSON response
```

PostgreSQL owns web control-plane state: users, sessions, billing, sync sessions, storage modes, runtime placements, chat-stream leases, support requests, revocation queues, webhook queues, and ops rollups. The per-user finance ledger remains SQLite/SQLCipher, opened on the local host for `local` users or inside the user's private runtime.

Chat admits one stream per user across edge workers using PostgreSQL `chat_stream_leases`. Local mode and the runtime VM use only the in-process lease.

## 4. Private Runtime Persistence

Each `private_runtime` user runs the shared engine in their own AgentCore runtime. `finance-web/server/runtime_router.py` resolves the placement and forwards requests; placement state and generation live in PostgreSQL `runtime_placements`. The edge does not open a copy of the runtime's ledger.

`infra/user_runtime/` owns runtime boot, workspace restore, replication, and flush. The working workspace contains a plain WAL SQLite ledger (database encryption is off in the runtime), rules, uploads, sessions, and other sidecars; at rest in S3 it is protected by SSE-S3. Desk credentials restrict S3 access to the user's `users/<id>/` prefix, and placement generations fence stale runtimes. KMS wraps the SQLCipher export bundles; local-mode ledgers keep their KMS-wrapped DB DEKs.

Workspace revisions persist to the S3 desk bucket. The runtime commit barrier flushes through the loopback adapter and reports whether the revision is durable. Bucket versioning retains overwritten and deleted objects for 35 days, and the daily `finance-private-runtime-backup.timer` runs `scripts/private_runtime_backup_verify.py` at 03:30 UTC. Recovery objectives remain 24 h RPO and 4 h RTO.

Use `../runbooks/PRIVATE_RUNTIME_OPERATIONS.md` for backup, verification, and restore procedures.

## 5. Ingest

There are three main ingest families.

### PDF statements

```text
ingest statement
    -> commands/ingest.py
    -> extractor backend: AI, Azure, or BSC
    -> ingest_validation.py
    -> importers/pdf.py
    -> transactions, balances, import_batches
```

Default behavior is dry-run. Use `--commit` to write.

### CSV files

```text
ingest csv
    -> commands/ingest.py
    -> importers/csv_normalizers.py
    -> importers/__init__.py
    -> transactions, accounts, import_batches
```

Institution adapters normalize source-specific CSVs into a shared row contract. Add new adapters with `../developer/ADD_INSTITUTION_RUNBOOK.md`.

### Providers

```text
plaid sync / balance-refresh / liabilities-sync
    -> commands/plaid_cmd.py
    -> plaid_client.py
    -> provider vault token ref
    -> accounts, transactions, balances, liabilities

stripe sync
    -> commands/stripe_cmd.py
    -> Stripe API
    -> revenue/billing/business reporting rows
```

Provider calls record usage/cost where applicable and obey cooldowns unless `--force` is provided.

## 6. Identity And Dedup

Account identity matters because the same bank account can appear through Plaid, CSV, and PDF.

```text
source file/provider row
    -> canonical institution name
    -> source account id
    -> account_aliases maps hash-based import IDs to canonical accounts
    -> dedupe_key prevents same-source repeats
    -> dedup cross-format handles CSV/PDF/Plaid overlap
```

Important files:

- `finance_cli/institution_names.py`
- `finance_cli/importers/__init__.py`
- `finance_cli/dedup.py`
- `finance_cli/commands/dedup_cmd.py`

## 7. Categorization

Categorization is deterministic first and AI-assisted only when requested.

Current priority shape:

```text
payment keywords
payment exclusions
vendor memory exact match
vendor memory prefix match
Plaid payment flag
keyword rules
source category mappings
Plaid personal_finance_category
optional AI categorization
```

The rules file is `finance_cli/data/rules.yaml` for the local default and per-user `rules.yaml` for web users. `user_rules.py` loads rules; `categorizer.py` applies them.

## 8. MCP, Gateway, And Chat

The MCP tool library is `finance_cli/mcp_server.py`. Tool metadata lives in `finance_cli/tool_registry.py`; gateway/web exposure is derived in `finance_cli/gateway/tools.py`.

```text
chat message
    -> web / Telegram / dev CLI
    -> /api/chat/init creates channel-bound session
    -> gateway streams model response
    -> tool request classified by metadata
    -> read-only tool auto-runs
    -> write tool prompts for approval
    -> BotStore persists messages, request metrics, tool calls
```

Identity-bound `GATEWAY_USER_KEYS` replaced shared gateway API keys. If old envs are set, startup validation fails.

## 9. Billing, Cost, And AI Egress

Billing and cost controls are shared across web, chat, Telegram, and AI categorization.

Key files:

- `finance_cli/billing.py`
- `finance_cli/cost_tracking.py`
- `finance_cli/ai_egress.py`
- `finance-web/server/routers/billing_router.py`
- `finance-web/server/routers/cost_router.py`

Concepts:

- Tiers and active engagements decide feature access.
- Plan config decides default model, cap behavior, and monthly allowance.
- BYOK routes cost attribution differently.
- Credit packs can cover usage beyond allowance.
- Cost rows use USD microdollars (`usd6`) to avoid float drift.

## 10. Observability

Primary observability paths:

- CLI/runtime errors: `finance_cli/error_capture.py`
- Frontend logs: `finance_cli/frontend_logs.py` and `finance-web/server/routers/logs_router.py`
- Performance samples: `finance_cli/perf.py`
- Operation log: `finance_cli/operation_log.py`
- Cost ledger: `finance_cli/cost_tracking.py`
- Private-runtime persistence and adapter events: `infra/user_runtime/`
- CloudWatch filters/dashboards: `infra/finance_web/`

Redaction is shared across Python and frontend TypeScript through paired corpuses/tests.

## 11. Where To Change Things

| If you need to change... | Start here |
|---|---|
| A CLI command | `finance_cli/commands/<group>.py`, then tests in `finance_cli/tests/` |
| Shared finance behavior | Core module in `finance_cli/`, not route-specific code |
| Web API behavior | `finance-web/server/routers/` plus shared engine call sites |
| Web UI behavior | `finance-web/frontend/src/pages/` and `components/` |
| MCP/chat tool behavior | `mcp_server.py`, `tool_registry.py`, `gateway/tools.py` |
| Ledger ownership and routing | `finance_cli/db.py`, `finance_cli/storage_mode.py`, `finance-web/server/runtime_router.py` |
| Private-runtime persistence | `infra/user_runtime/`, `finance_cli/durability.py`, and `../runbooks/PRIVATE_RUNTIME_OPERATIONS.md` |
| CSV normalizers | `finance_cli/importers/csv_normalizers.py` and `../developer/ADD_INSTITUTION_RUNBOOK.md` |
| Secrets or env docs | `docs/operations/SECRET_ROTATION.md` and `.env.example` files |
