"""Shared tax-prep enums: the single owner of source/evidence vocabularies.

Migration 092 (``tax_sources`` and friends) mirrors these values in SQL CHECK
constraints; ``test_migration_092_tax_sources.py`` pins the two together.
``ACCESS_MODES`` is the one cross-plan access-mode enum (plan 00-OVERVIEW C12).
"""

from __future__ import annotations

ACCESS_MODES: tuple[str, ...] = (
    "managed",
    "relay",
    "phone_mirror",
    "api",
    "manual_upload",
    "plaid_statements",
)
ACCESS_MODE_SET: frozenset[str] = frozenset(ACCESS_MODES)

FETCH_TECHNIQUES: tuple[str, ...] = (
    "click_download",
    "inpage_fetch",
    "url_replay",
    "dom_scrape",
    "relay_csv_report_center",
    "iphone_mirroring_files_icloud",
)
FETCH_TECHNIQUE_SET: frozenset[str] = frozenset(FETCH_TECHNIQUES)

SOURCE_KINDS: tuple[str, ...] = (
    "bank",
    "card",
    "brokerage",
    "wallet",
    "payment_processor",
    "platform",
    "store_card",
    "crypto",
    "payroll",
    "government",
    "other",
)

SOURCE_ROLES: tuple[str, ...] = ("business", "personal", "mixed", "unknown")

SOURCE_STATUSES: tuple[str, ...] = ("active", "closed", "not_applicable", "suspected")

DISCOVERED_VIA_VALUES: tuple[str, ...] = (
    "user",
    "plaid",
    "ledger_heuristic",
    "prior_year",
    "intake",
)

EVIDENCE_KINDS: tuple[str, ...] = (
    "statement_month",
    "tax_form",
    "activity_export",
    "attestation",
)

EVIDENCE_STATES: tuple[str, ...] = (
    "requested",
    "acquired",
    "reconciled",
    "attested",
    "blocked",
)

RECONCILE_METHODS: tuple[str, ...] = (
    "balance_roll",
    "csv_total",
    "processor_tieout",
    "form_crossfoot",
    "zero_activity",
)

BLOCKED_REASONS: tuple[str, ...] = (
    "auth_failed",
    "lockout",
    "site_down",
    "app_only",
    "not_available",
    "user_unreachable",
)

ATTESTATION_KINDS: tuple[str, ...] = ("zero_activity", "no_form_issued")

SOURCE_ROLLUPS: tuple[str, ...] = (
    "complete_verified",
    "complete_with_attestations",
    "incomplete",
)

CANDIDATE_STATUSES: tuple[str, ...] = ("open", "added", "dismissed")
