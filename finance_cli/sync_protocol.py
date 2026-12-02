"""Shared sync protocol constants for server and local client."""

from __future__ import annotations

# Historical operations for dropped tables are ignored while sync cursors advance.
RETIRED_TABLES: frozenset[str] = frozenset({"tax_config"})

REPLICATED_TABLES: frozenset[str] = frozenset(
    {
        "transactions",
        "categories",
        "vendor_memory",
        "budgets",
        "subscriptions",
        "goals",
        "manual_loans",
        "debt_balance_portions",
        "accounts",
        "balance_snapshots",
        "liabilities",
        "import_batches",
        "category_mappings",
        "notification_channels",
        "mileage_log",
        "contractors",
        "contractor_payments",
        "contractor_tax_prep_flags",
        "biz_section_budgets",
        "loan_disbursements",
        "loan_payments",
        "loan_events",
        "monthly_plans",
        "projects",
        "account_aliases",
        "provider_routing",
        "cost_limits",
        "plaid_items",
        "stripe_connections",
        "telegram_config",
        "telegram_pending_approvals",
        "intervention_log",
        "intervention_mutes",
        "settings",
        "reminders",
        "user_strategy_preferences",
        "account_alert_rules",
        "spending_freeze_flags",
        "card_paydown_flags",
        "retirement_contribution_targets",
        "hysa_transfer_flags",
        "savings_automations",
        "transaction_dispute_workflows",
        "ledger_batches",
        "ledger_batch_rows",
        "transfer_links",
        "rulings",
        "ruling_applications",
        "dedup_pair_decisions",
        "tax_profile",
        "tax_sources",
        "tax_source_accounts",
        "tax_source_evidence",
        "tax_source_candidates",
        "tax_payments",
        "tax_adjustments",
        "tax_filing_snapshots",
        "tax_prior_returns",
        "carryforwards",
        "tax_closeouts",
        "tax_documents",
        "tax_document_boxes",
        "tax_document_lines",
        # Tax document SHA-256 references need a portable byte index.
        "agent_artifacts",
        "transaction_evidence",
        "tax_reviews",
        "tax_review_items",
        "tax_review_dispositions",
        "tax_gate_events",
        "tax_policy_overrides",
        "_meta_state",
    }
)

DOWNSTREAM_ONLY_TABLES: frozenset[str] = frozenset(
    {
        "cost_ledger",
    }
)

CHANGELOG_TABLES: frozenset[str] = REPLICATED_TABLES | DOWNSTREAM_ONLY_TABLES

NON_REPLICATED_WRITABLE_TABLES: frozenset[str] = frozenset(
    {
        "analytics_events",
        "perf_samples",
        "errors",
        "error_occurrences",
        "error_alerts",
        "issue_reports",
        "cost_alert_log",
        "credit_balance",
        "credit_ledger",
        "frontend_logs",
        "bot_chat_messages",
        "bot_requests",
        "bot_tool_calls",
        "bot_sessions",
        "backup_log",
        "recurring_flows",
        "ai_categorization_log",
        "telegram_processed_updates",
        "telegram_link_attempts",
        "telegram_pending_links",
        "sensitive_audit_events",
        "_operation_log",
        "sync_reset_state",
    }
)

# Deprecated alias retained for older callers.
SYNCABLE_TABLES: frozenset[str] = REPLICATED_TABLES

# Deprecated alias retained for older callers.
SERVER_ONLY_TABLES: frozenset[str] = frozenset()

READ_ONLY_TABLES: frozenset[str] = frozenset(
    {
        "schema_version",
        "tenant_marker",
        "pl_section_map",
        "schedule_c_map",
        "mileage_rates",
    }
)

SECRET_COLUMNS: dict[str, list[str]] = {
    "plaid_items": ["access_token_ref"],
    "stripe_connections": ["api_key_ref"],
    "telegram_config": ["bot_token_ref", "webhook_secret"],
}

SYNCED_SIDECAR_FILES: tuple[str, ...] = (
    "rules.yaml",
    "skill_state.json",
    "agent_memory.md",
    "db-dek.enc",
)

MAX_CHANGESET_OPS: int = 100_000
