# finance_cli Package Guide

Last audited: 2026-06-27

`finance_cli/` is the shared engine for the CLI, MCP tools, gateway/chat surfaces, web routes, Telegram, local sync, and local/private-runtime ledger ownership. Most product behavior belongs here; the web app should usually call into this package instead of reimplementing finance logic.

## Entry Points

```text
__main__.py                 CLI parser, DB bootstrap, command dispatch, envelopes
mcp_server.py               FastMCP tool library, registered through tool_registry.py
mcp_local.py                Local stdio MCP entrypoint
mcp_remote.py               Streamable HTTP MCP entrypoint
mcp_gateway.py              Gateway subprocess entrypoint
gateway/__main__.py         Chat/gateway service entrypoint
telegram_bot/__main__.py    Local Telegram bot entrypoint
local_runtime/cli.py        Local single-user runtime supervisor and cashnerd CLI
```

The CLI default output is JSON. Use `--format cli` only when a human-readable report is needed.

## Runtime Shape

```text
user/agent command
    |
    v
__main__.py parses args and loads env
    |
    v
initialize_database() and db.connect()
    |
    +--> local sqlite/sqlcipher connection
    |
    v
commands/<group>.py handler
    |
    v
success/error envelope from commands/common.py
```

`db.connect()` is intentionally a choke point. It opens a local ledger and independently refuses edge access for users whose PostgreSQL storage mode is `private_runtime`. Eligible authenticated API requests route to the user's AgentCore runtime before edge ledger handlers run; the shared engine there opens its runtime-local ledger, with workspace revisions persisted to the S3 desk bucket. A configured PostgreSQL lookup failure fails closed. Without PostgreSQL, the CLI, `cashnerd start`, and runtime VM read storage mode as `local`.

## Major Modules

| Area | Main files |
|---|---|
| CLI commands | `commands/*.py` |
| SQLite/SQLCipher schema | `db.py`, `migrations/*.sql` |
| Categorization | `categorizer.py`, `user_rules.py`, `ai_categorizer.py`, `data/rules.yaml` |
| Ingest | `commands/ingest.py`, `extractors/`, `importers/`, `ai_statement_parser.py`, `ingest_validation.py` |
| Providers | `plaid_client.py`, `schwab_client.py`, `commands/plaid_cmd.py`, `commands/stripe_cmd.py` |
| Dedup/account identity | `dedup.py`, `institution_names.py`, `importers/__init__.py` |
| Planning/reporting | `budget_engine.py`, `liquidity.py`, `spending_analysis.py`, `forecasting.py`, `debt_calculator.py` |
| Coaching/interventions | `intervention_engine.py`, `interventions/`, `skills.py`, `skill_state.py` |
| Billing/cost | `billing.py`, `cost_tracking.py`, `commands/ops_cmd.py` |
| Gateway/chat | `gateway/`, `telegram_bot/`, `onboarding.py`, `onboarding_contract.py` |
| Local single-user runtime | `local_runtime/` (`cli.py`, `env.py`, `supervisor.py`, `launchd.py`, `replication.py`) — see [LOCAL_PROGRAM.md](../docs/runbooks/LOCAL_PROGRAM.md). `local_runtime/instance_lock.py`: `local.lock`, the one record of which process is a state dir's running supervisor (status, stop, start and the writer-lease checks bind recorded pids through it). `local_runtime/replication.py`: replica config and `replication.json` state, writer-lease session, restore-on-start, `replication compare`/`adopt-replica`/`init --adopt-local` |
| Commit durability | `durability.py`: Tier-2 barrier after a `--commit` (`commit_barrier`; `durable: true` / `computed_but_not_durable`) and the writer-lease lock (`local_writes_locked` / `writer_refusal`); no-op unless replication is enabled or `CASHNERD_RUNTIME_FLUSH_URL` is set |
| Tax prep (`tax` command group; `finance_cli tax --help` lists its leaves, e.g. `prep`, `intake`, `profile`, `sources`, `payments`, `doc`, `adjustments`, `prior-year`, `home-office`, `readiness`, `filing-export`) | `commands/tax_cmd.py`, `commands/tax_doc_cmd.py`, `tax_profile.py`, `tax_intake/`, `tax_sources.py`, `tax_payments.py`, `taxdocs.py`, `tax_doc_reconcile.py`, `tax_adjustments.py`, `tax_prior_year.py`, `tax_readiness.py`, `tax_bridge.py`. `biz tax` is an estimator for planning, not return math; return inputs come from `tax filing-export`. |
| MCP/tool metadata | `mcp_server.py`, `tool_registry.py`, `gateway/tools.py`, `sync/tool_classification.py` |
| Ledger ownership and local sync | `storage_mode.py`, `db.py`, `sync/`, `sync_protocol.py`; edge routing: `../finance-web/server/runtime_router.py`; private-runtime persistence: `../infra/user_runtime/` and [PRIVATE_RUNTIME_OPERATIONS.md](../docs/runbooks/PRIVATE_RUNTIME_OPERATIONS.md) |
| Security/privacy | `crypto_envelope.py`, `db_keys.py`, `backup_crypto.py`, `redaction.py`, `ai_egress.py`, `sensitive_audit.py` |
| Observability | `error_capture.py`, `frontend_logs.py`, `analytics.py`, `perf.py`, `operation_log.py` |

## Data And Schema Notes

- Monetary values are integer cents.
- Schema version is defined in `db.py` (`SCHEMA_VERSION`) and implemented by numbered SQL files in `migrations/`.
- Current migration counts and schema version are maintained in [CURRENT_STATE.md](../docs/architecture/CURRENT_STATE.md#current-counts) and guarded by `tests/test_docs_counts_drift.py`; consult `migrations/` for the actual files rather than a copied last-migration number.
- The local default DB is `finance_cli/data/finance.db`; set `FINANCE_CLI_DB` to override it.
- SQLCipher modes are `off`, `provision`, and `require` through `FINANCE_CLI_REQUIRE_DB_ENCRYPTION`.
- Per-user web paths are documented in `docs/developer/PER_USER_DATA.md`.

## Agent-Facing Contracts

- CLI and MCP results should stay structured and bounded.
- New MCP tools must be registered/classified through `tool_registry.py`; startup validation should fail for unclassified tools.
- Write paths follow the preview, confirmation, and envelope rules in the Agent contract below.
- Chat/web/Telegram exposure is derived in `gateway/tools.py`; do not hard-code ad hoc tool allowlists in route code.
- Provider tokens should be stored as refs, not plaintext. New Plaid token writes use KMS4 `vault://...` refs.

## Agent contract

- **R-M1 (Preview-by-default):** Any command that changes more than one row,
  mutates per-user config, or spends provider credits previews by default
  (`dry_run: true`). It writes only with `--commit` and `--reason "..."`.
  This includes `cat auto-categorize` and `cat normalize`; neither accepts
  `--dry-run`. A write result names its counts through
  `ledger_guard.write_counts`: a commit says `saved: true` and past-tense
  counts (`inserted`, `updated`, `deactivated`, `removed`); a preview says
  `saved: false` and what a commit would do (`would_insert`, `would_update`,
  `would_deactivate`, `would_remove`, and `would_change`), never a past-tense
  count. `saved` names the kind of result, not its size: a commit with nothing
  to do says `saved: true` with zero counts. A commit that could not save (its
  approved preview is gone) exits nonzero with status `not_saved` and a fresh
  preview.
- **R-M2 (Declared dual-path leaves):** Single-row explicit-id edits commit by
  default and accept `--dry-run`. Only the following
  `DECLARED_DUAL_PATH_LEAVES` may carry both `--commit` and `--dry-run`:
  `txn categorize`, `txn edit`, `txn tag`, `txn review`, `txn deactivate`,
  `txn transfers link`, `txn transfers reject`, `tax sources add`,
  `tax sources link`, and `tax sources dismiss`. The three tax-source leaves
  are the declared single-row exceptions shared with the tax CLI contract.
  Bulk modes of `txn categorize` and `txn deactivate` remain preview-default;
  the single-id exception never authorizes an implicit multi-row write.
- **R-M3 (Irreversible DB operations):** Destructive database operations use
  `--yes` for explicit confirmation.
- **R-M4 (Canonical mutation envelope & preview purity):** Every mutating
  command returns `{dry_run, would_change, plan_hash, batch_id, backup_path, next}`;
  `would_change` is the plan's row count, and a commit adds `changed`, the rows
  it wrote. Previews have `dry_run: true`, `batch_id: null`, and `backup_path: null`;
  `next` gives the explicit write command. Previews write nothing outside the
  allow-list `{cost_ledger, agent_command_outcomes}`; reading or previewing a
  backup or preferences bundle also appends a security audit event
  (`sensitive_audit.py`).

The executable contract is `tests/test_cli_agent_contract.py`. Multi-row
mutators accepting `--ids` also accept `--ids-file` so agents need not inline
large identifier lists.

## Tests

Focused examples:

```bash
python3 -m pytest finance_cli/tests/test_categorizer.py -q
python3 -m pytest finance_cli/tests/test_json_contract.py -q
python3 -m pytest -k "ingest or dedup" -q
python3 -m pytest -k "gateway or mcp or tool_registry" -q
.venv/bin/python -m pytest --collect-only -q finance_cli/tests
```

The collect-only audit on 2026-06-27 found 4,245 CLI tests across 298 top-level `test_*.py` modules. Re-run the collect command instead of copying that count into new docs.
