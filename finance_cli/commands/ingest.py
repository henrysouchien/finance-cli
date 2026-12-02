"""Statement and CSV ingest commands."""

from __future__ import annotations

import dataclasses
import datetime
import hashlib
import json
import logging
import sqlite3
import os
import re
import shlex
import tempfile
from contextlib import closing, nullcontext

from pathlib import Path
from typing import Any
from uuid import uuid4

from ..ai_client import default_model as _default_model
from ..ai_client import resolve_api_key
from ..ai_model_catalog import get_catalog_defaults, list_catalog_models, load_packaged_catalog, resolve_transcription_default
from ..ai_statement_parser import DEFAULT_MAX_TEXT_CHARS, DEFAULT_MAX_TOKENS
from ..analytics import log_event
from ..db import _connected_main_db_path, connect
from ..db import backup_database
from ..error_capture import capture_error
from ..exceptions import FinanceCLIError, ValidationError
from ..extractors import (
    EXTRACTOR_BACKENDS,
    ExtractOptions,
    ExtractorOutput,
    get_extractor,
    keep_rows_not_in_statement,
)
from ..importers import (
    describe_import_account,
    detect_csv_institution,
    import_normalized_rows,
    normalize_csv,
)
from ..importers.normalizers import USER_TIER, get_normalizer_loader, normalize_registry_key
from ..importers.row_meaning import meaning_check, reads_as
from ..importers.pdf import extract_pdf_pages_text, import_extracted_statement, statement_already_imported
from ..ingest_manifest import not_included_report, processed_path
from ..models import normalize_date
from ..ingest_validation import reconcile_failure_message, validate_extract_result
from ..ledger_guard import count_key, write_counts
from ..rulings import merge_rule_effects, rule_effects_in_words
from .cat import ai_categorize_hint
from ..preview_guard import build_preview_side_effects, get_preview_cost_rows
from ..statement_sections import LEDGER_KINDS as _LEDGER_SECTION_KINDS
from ..statement_sections import Section, add_section_pattern, add_summary_label, detect_sections, route_sections, split_section_pdfs
from ..statement_previews import StatementPreview, serialize
from ..statement_totals import load_summary_labels, load_tieout_tolerance
from ..user_rules import UserRules, is_legacy_template_ai_parser, load_rules

logger = logging.getLogger(__name__)

_DEFAULT_CONFIDENCE_WARN = 0.80
_DEFAULT_CONFIDENCE_BLOCK = 0.60
_RECONCILE_POLICIES = ("off", "warn", "require")
_DEFAULT_RECONCILE_POLICY = "warn"


def _preview_cost_rows(reports: list[dict[str, Any]]) -> int:
    total = 0
    for report in reports:
        for effect in report.get("side_effects") or []:
            if isinstance(effect, dict) and effect.get("table") == "cost_ledger":
                total += int(effect.get("rows") or 0)
    return total


def _import_endpoint_for_institution(institution: str | None, fallback: str) -> str:
    if institution:
        return normalize_registry_key(institution)
    return fallback


def _import_endpoint_for_file(file_path: Path) -> str:
    return "csv" if file_path.suffix.lower() == ".csv" else "pdf"


def register(subparsers, format_parent) -> None:
    ingest_parser = subparsers.add_parser(
        "ingest",
        parents=[format_parent],
        help="Build transaction history from statements and CSV exports",
    )
    ingest_sub = ingest_parser.add_subparsers(dest="ingest_command", required=True)

    p_stmt = ingest_sub.add_parser(
        "statement",
        parents=[format_parent],
        help="Add to transaction history from a PDF statement",
    )
    p_stmt.add_argument("--file", help="Path to a single PDF statement")
    p_stmt.add_argument("--dir", help="Directory of PDF statements to batch-process")
    p_stmt.add_argument("--backend", choices=list(EXTRACTOR_BACKENDS), help="Extractor backend")
    p_stmt.add_argument("--provider", help="AI provider: claude or openai (AI backend only)")
    p_stmt.add_argument("--model", help="Model name override (AI backend only)")
    p_stmt.add_argument("--max-tokens", type=int, help="Max output tokens for AI response (default: 16384)")
    p_stmt.add_argument("--institution", help="Institution hint (for non-AI backends)")
    p_stmt.add_argument("--card-ending", help="Card ending hint (for non-AI backends)")
    p_stmt.add_argument("--commit", action="store_true", help="Write to DB (default is dry-run)")
    p_stmt.add_argument("--replace", action="store_true", help="Replace previously imported data for same file")
    p_stmt.add_argument(
        "--allow-partial",
        action="store_true",
        help="Import unblocked rows even when some are confidence-blocked",
    )
    p_stmt.add_argument(
        "--require-reconciled",
        action="store_true",
        help="Fail unless the statement balance roll ties out (reconcile_status == matched)",
    )
    p_stmt.add_argument("--account-id", help="Account ID to tag transactions with")
    p_stmt.add_argument(
        "--account-type",
        choices=["checking", "savings", "credit_card"],
        help="What the statement's account is, when the statement does not say (ignored with --account-id)",
    )
    p_stmt.add_argument(
        "--allow-mismatch",
        action="store_true",
        help="Allow a mismatched statement to commit under reconcile_policy=warn (requires --reason with --commit)",
    )
    p_stmt.add_argument("--reason", dest="reason", help="Reason for --allow-mismatch (required with --commit)")
    p_stmt.add_argument(
        "--keep-unfound-rows",
        dest="keep_not_in_statement",
        action="store_true",
        help="Also import extracted rows the statement text does not print (held out by default); the "
        "statement's totals are then not verified",
    )
    p_stmt.add_argument(
        "--expect-plan",
        dest="expect_plan",
        help="Plan hash of the preview you approved: --commit imports exactly that preview's rows (re-previews "
        "instead when it is no longer kept)",
    )
    p_stmt.add_argument("--sections", dest="sections", help="Sections to import: auto, all, or comma-list of section indices")
    p_stmt.add_argument("--route", dest="route", action="append", default=None, help="Route section N to account: N=<account_id> or N=skip (repeatable)")
    p_stmt.add_argument("--account-map", dest="account_map", help="Path to account-map JSON for section routing")
    p_stmt.set_defaults(func=handle_ingest_statement, command_name="ingest.statement")

    p_csv = ingest_sub.add_parser(
        "csv",
        parents=[format_parent],
        help="Add to transaction history from a CSV bank export",
    )
    p_csv.add_argument("--file", required=True, help="Path to CSV export file")
    p_csv.add_argument(
        "--institution",
        required=True,
        help="Institution name (apple_card, barclays, etc.)",
    )
    p_csv.add_argument("--commit", action="store_true", help="Write to DB (default is dry-run)")
    p_csv.add_argument("--reason", default=None, help="Reason for the import")
    p_csv.add_argument(
        "--expect-plan",
        dest="expect_plan",
        help="Plan hash of the preview you approved: --commit saves only while the import is exactly that preview",
    )
    p_csv.set_defaults(func=handle_ingest_csv, command_name="ingest.csv")

    p_batch = ingest_sub.add_parser(
        "batch",
        parents=[format_parent],
        help="Build transaction history in bulk from a folder of statements",
    )
    p_batch.add_argument("--dir", required=True, help="Directory containing PDF/CSV files")
    p_batch.add_argument("--manifest", help="Acquisition manifest JSON used to route matching files")
    p_batch.add_argument("--backend", choices=list(EXTRACTOR_BACKENDS), help="Extractor backend for PDFs")
    p_batch.add_argument("--provider", help="AI provider for PDF parsing: claude or openai")
    p_batch.add_argument("--model", help="Model name override for PDF parsing")
    p_batch.add_argument("--max-tokens", type=int, help="Max output tokens for AI response (default: 16384)")
    p_batch.add_argument("--institution", help="Institution hint (for non-AI backends)")
    p_batch.add_argument("--card-ending", help="Card ending hint (for non-AI backends)")
    p_batch.add_argument("--commit", action="store_true", help="Write to DB (default is dry-run)")
    p_batch.add_argument(
        "--allow-partial",
        action="store_true",
        help="For PDFs: import unblocked rows when some are confidence-blocked",
    )
    p_batch.add_argument(
        "--allow-mismatch",
        action="store_true",
        help="Allow mismatched statements to commit under reconcile_policy=warn (requires --reason with --commit)",
    )
    p_batch.add_argument("--reason", dest="reason", help="Reason for --allow-mismatch (required with --commit)")
    p_batch.add_argument(
        "--require-reconciled",
        action="store_true",
        help="Fail unless the statement balance roll ties out (reconcile_status == matched)",
    )
    p_batch.add_argument(
        "--account-type",
        choices=["checking", "savings", "credit_card"],
        help="What the statements' account is, when a statement does not say (ignored with --account-id)",
    )
    p_batch.add_argument("--sections", dest="sections", help="Sections to import: auto, all, or comma-list of section indices")
    p_batch.add_argument("--route", dest="route", action="append", default=None, help="Route section N to account: N=<account_id> or N=skip (repeatable)")
    p_batch.add_argument("--account-map", dest="account_map", help="Path to account-map JSON for section routing")
    p_batch.add_argument("--account-id", dest="account_id", help="Account ID to tag transactions with")
    p_batch.add_argument("--recursive", action="store_true", help="Walk subdirectories, excluding processed folders")
    p_batch.add_argument("--run-record-out", help="Write ingest_run.json to this path (also in preview)")
    p_batch.set_defaults(func=handle_ingest_batch, command_name="ingest.batch")

    p_routes = ingest_sub.add_parser("routes", parents=[format_parent], help="Manage account routing rules")
    routes_sub = p_routes.add_subparsers(dest="ingest_routes_command", required=True)
    p_routes_add = routes_sub.add_parser("add", parents=[format_parent], help="Preview or add account-map routing rules")
    p_routes_add.add_argument("--account-map", required=True, help="Path to a JSON array of routing rules")
    p_routes_add.add_argument("--commit", action="store_true", help="Write to DB (default is preview)")
    p_routes_add.add_argument("--reason", help="Reason for the change (required with --commit)")
    p_routes_add.add_argument("--expect-plan", help="Expected plan hash from preview")
    p_routes_add.set_defaults(func=handle_ingest_routes_add, command_name="ingest.routes.add")

    from ..tax_constants import ACCESS_MODES

    p_manifest = ingest_sub.add_parser(
        "manifest", parents=[format_parent], help="Scan and verify acquired statement evidence"
    )
    manifest_sub = p_manifest.add_subparsers(dest="ingest_manifest_command", required=True)
    p_manifest_scan = manifest_sub.add_parser(
        "scan", parents=[format_parent], help="Write an acquisition manifest for a directory"
    )
    p_manifest_scan.add_argument("--dir", required=True, help="Directory containing acquired files")
    p_manifest_scan.add_argument("--year", required=True, type=int, help="Tax year")
    p_manifest_scan.add_argument("--method", choices=ACCESS_MODES, default="manual_upload", help="Acquisition access mode")
    p_manifest_scan.set_defaults(func=handle_ingest_manifest_scan, command_name="ingest.manifest.scan")
    p_manifest_verify = manifest_sub.add_parser(
        "verify", parents=[format_parent], help="Verify acquired files against their manifest"
    )
    p_manifest_verify.add_argument("--dir", required=True, help="Directory containing the manifest")
    p_manifest_verify.add_argument("--year", type=int, help="Tax year override")
    p_manifest_verify.set_defaults(func=handle_ingest_manifest_verify, command_name="ingest.manifest.verify")
    p_manifest_sync = manifest_sub.add_parser(
        "sync-evidence", parents=[format_parent], help="Preview or record acquired tax-source evidence"
    )
    p_manifest_sync.add_argument("--dir", required=True, help="Directory containing the manifest")
    p_manifest_sync.add_argument("--year", required=True, type=int, help="Tax year")
    p_manifest_sync.add_argument("--commit", action="store_true", help="Write evidence to DB")
    p_manifest_sync.add_argument("--reason", help="Reason for the change (required with --commit)")
    p_manifest_sync.add_argument("--expect-plan", help="Expected plan hash from preview")
    p_manifest_sync.set_defaults(func=handle_ingest_manifest_sync_evidence, command_name="ingest.manifest.sync-evidence")
    p_models = ingest_sub.add_parser(
        "models",
        parents=[format_parent],
        help="Inspect or extend the AI model catalog",
    )
    models_sub = p_models.add_subparsers(dest="ingest_models_command", required=True)

    p_models_list = models_sub.add_parser(
        "list", parents=[format_parent], help="List effective model catalog entries"
    )
    p_models_list.add_argument("--provider", help="Filter by provider: claude or openai")
    p_models_list.set_defaults(func=handle_ingest_models_list, command_name="ingest.models.list")

    p_models_show = models_sub.add_parser(
        "show", parents=[format_parent], help="Show resolved catalog entry for a model"
    )
    p_models_show.add_argument("--provider", required=True, help="AI provider: claude or openai")
    p_models_show.add_argument("--model", dest="model", help="Model name")
    p_models_show.add_argument("model_arg", nargs="?", help="Model name (positional)")
    p_models_show.set_defaults(func=handle_ingest_models_show, command_name="ingest.models.show")

    p_models_add = models_sub.add_parser(
        "add", parents=[format_parent], help="Preview or add a model catalog overlay entry"
    )
    p_models_add.add_argument("--provider", required=True, help="AI provider: claude or openai")
    p_models_add.add_argument("--prefix", required=True, help="Model prefix for the catalog entry")
    p_models_add.add_argument("--omit", action="append", default=None, help="Parameter to omit (repeatable)")
    p_models_add.add_argument("--max-tokens-param", dest="max_tokens_param", help="Max-tokens parameter name")
    p_models_add.add_argument("--tier", help="Model tier (small, standard, flagship)")
    p_models_add.add_argument("--input-usd6", dest="input_usd6", type=int, help="Input pricing (USD microdollars per million tokens)")
    p_models_add.add_argument("--output-usd6", dest="output_usd6", type=int, help="Output pricing (USD microdollars per million tokens)")
    p_models_add.add_argument("--cache-write-usd6", dest="cache_write_usd6", type=int, help="Cache-write pricing (USD microdollars per million tokens)")
    p_models_add.add_argument("--cache-read-usd6", dest="cache_read_usd6", type=int, help="Cache-read pricing (USD microdollars per million tokens)")
    p_models_add.add_argument("--pricing-source", dest="pricing_source", help="Pricing source URL")
    p_models_add.add_argument("--verified-on", dest="verified_on", help="Pricing verification date (YYYY-MM-DD)")
    p_models_add.add_argument("--reason", help="Reason for the change (required with --commit)")
    p_models_add.add_argument("--expect-plan", dest="expect_plan", help="Expected plan hash from preview")
    p_models_add.add_argument("--commit", action="store_true", help="Write to DB (default is dry-run preview)")
    p_models_add.set_defaults(func=handle_ingest_models_add, command_name="ingest.models.add")
    p_sections = ingest_sub.add_parser(
        "sections",
        parents=[format_parent],
        help="Discover sections in a multi-account PDF statement",
    )
    p_sections.add_argument("--file", help="Path to a single PDF statement")
    p_sections.add_argument("--split-to", metavar="DIR", help="Write a verified PDF for each detected section into DIR")
    p_sections.set_defaults(func=handle_ingest_sections, command_name="ingest.sections")
    sections_sub = p_sections.add_subparsers(dest="ingest_sections_command")
    p_patterns = sections_sub.add_parser(
        "patterns",
        parents=[format_parent],
        help="Extend the statement section pattern pack",
    )
    patterns_sub = p_patterns.add_subparsers(dest="ingest_sections_patterns_command", required=True)
    p_patterns_add = patterns_sub.add_parser(
        "add", parents=[format_parent], help="Preview or add a section pattern"
    )
    p_patterns_add.add_argument("--kind", required=True, help="Section kind (checking, savings, credit_card, summary, non_ledger, ...)")
    p_patterns_add.add_argument("--pattern", required=True, help="Regex pattern for the section kind")
    p_patterns_add.add_argument("--reason", help="Reason for the change (required with --commit)")
    p_patterns_add.add_argument("--expect-plan", dest="expect_plan", help="Expected plan hash from preview")
    p_patterns_add.add_argument("--commit", action="store_true", help="Write to DB (default is dry-run preview)")
    p_patterns_add.set_defaults(func=handle_ingest_sections_patterns_add, command_name="ingest.sections.patterns.add")

    p_labels = ingest_sub.add_parser(
        "labels",
        parents=[format_parent],
        help="Extend the statement summary label pack",
    )
    labels_sub = p_labels.add_subparsers(dest="ingest_labels_command", required=True)
    p_labels_add = labels_sub.add_parser(
        "add", parents=[format_parent], help="Preview or add a summary figure label"
    )
    p_labels_add.add_argument("--figure", required=True, help="Figure: opening, closing, credits, or debits")
    p_labels_add.add_argument("--label", required=True, help="Printed label text for the figure")
    p_labels_add.add_argument("--reason", help="Reason for the change (required with --commit)")
    p_labels_add.add_argument("--expect-plan", dest="expect_plan", help="Expected plan hash from preview")
    p_labels_add.add_argument("--commit", action="store_true", help="Write to DB (default is dry-run preview)")
    p_labels_add.set_defaults(func=handle_ingest_labels_add, command_name="ingest.labels.add")

    p_eval = ingest_sub.add_parser(
        "eval",
        parents=[format_parent],
        help="Benchmark statement extraction across models without writing ledger transactions",
    )
    p_eval.add_argument("--files", action="append", required=True, help="Comma-separated PDF statement files (repeatable)")
    p_eval.add_argument("--models", action="append", required=True, help="Comma-separated <provider>:<model> specs (repeatable)")
    p_eval.add_argument("--control", help="Path to controls JSON for multiset comparison")
    p_eval.add_argument("--out", help="Path to write JSON report")
    p_eval.add_argument("--min-files", dest="min_files", type=int, help="Minimum files required for a recommendation")
    p_eval.set_defaults(func=handle_ingest_eval, command_name="ingest.eval")

    p_tieout = ingest_sub.add_parser("tieout", parents=[format_parent], help="Recompute committed statement rolls and chain continuity")
    p_tieout.add_argument("--year", required=True, type=int)
    p_tieout.add_argument("--account-id")
    p_tieout.add_argument("--batch-id")
    p_tieout.add_argument("--record-evidence", action="store_true")
    p_tieout.add_argument("--commit", action="store_true")
    p_tieout.add_argument("--reason")
    p_tieout.add_argument("--expect-plan")
    p_tieout.set_defaults(func=handle_ingest_tieout, command_name="ingest.tieout")

    p_doctor = ingest_sub.add_parser("doctor", parents=[format_parent], help="Diagnose statement extraction providers")
    p_doctor.add_argument("--provider", choices=["auto", "claude", "openai"])
    p_doctor.add_argument("--model")
    p_doctor.add_argument("--no-probe", action="store_true", help="Check configuration without network requests")
    p_doctor.set_defaults(func=handle_ingest_doctor, command_name="ingest.doctor")

    p_adapters = ingest_sub.add_parser("adapters", parents=[format_parent], help="Inspect CSV adapters")
    adapters_sub = p_adapters.add_subparsers(dest="ingest_adapters_command", required=True)
    p_adapters_list = adapters_sub.add_parser("list", parents=[format_parent], help="List built-in and user CSV adapters")
    p_adapters_list.set_defaults(func=handle_ingest_adapters_list, command_name="ingest.adapters.list")

    p_normalizer = ingest_sub.add_parser("normalizer", parents=[format_parent], help="Build and validate user CSV normalizers")
    normalizer_sub = p_normalizer.add_subparsers(dest="ingest_normalizer_command", required=True)
    p_sample = normalizer_sub.add_parser("sample", parents=[format_parent], help="Sample CSV source lines")
    p_sample.add_argument("--file", required=True)
    p_sample.add_argument("--lines", type=int, default=20)
    p_sample.set_defaults(func=handle_ingest_normalizer_sample, command_name="ingest.normalizer.sample")
    p_test = normalizer_sub.add_parser("test", parents=[format_parent], help="Test a staged or active normalizer")
    p_test.add_argument("--file", required=True)
    p_test.add_argument("--institution", required=True)
    p_test.set_defaults(func=handle_ingest_normalizer_test, command_name="ingest.normalizer.test")
    p_stage = normalizer_sub.add_parser("stage", parents=[format_parent], help="Stage user normalizer source")
    p_stage.add_argument("--key", required=True)
    p_stage.add_argument("--source-file", required=True)
    p_stage.set_defaults(func=handle_ingest_normalizer_stage, command_name="ingest.normalizer.stage")
    p_activate = normalizer_sub.add_parser(
        "activate", parents=[format_parent], help="Preview or activate the exact source that passed testing"
    )
    p_activate.add_argument("--key", required=True)
    p_activate.add_argument(
        "--commit", action="store_true", help="Activate, confirming the meaning lines the preview shows"
    )
    p_activate.add_argument(
        "--expect-plan", help="The plan the preview printed: activate only while the tested reader is unchanged"
    )
    p_activate.add_argument("--reason", help="Reason for the change (accepted with --commit)")
    p_activate.set_defaults(func=handle_ingest_normalizer_activate, command_name="ingest.normalizer.activate")
    p_teach_import = normalizer_sub.add_parser(
        "import",
        parents=[format_parent],
        help="Preview or, with --commit, activate the tested reader and import the file it was tested on",
    )
    p_teach_import.add_argument("--key", required=True)
    p_teach_import.add_argument("--file", required=True, help="The CSV the reader passed its test on")
    p_teach_import.add_argument(
        "--commit", action="store_true", help="Register the bank if new, activate the reader and import the rows"
    )
    p_teach_import.add_argument(
        "--expect-plan", help="The plan the preview printed: save only while the reader and the rows are unchanged"
    )
    p_teach_import.add_argument("--reason", help="Reason for the change (accepted with --commit)")
    p_teach_import.set_defaults(func=handle_ingest_normalizer_import, command_name="ingest.normalizer.import")
    p_register = normalizer_sub.add_parser(
        "register", parents=[format_parent], help="Preview or register the bank a taught format reads"
    )
    p_register.add_argument("--name", required=True, help="The bank's name, as its readers' SOURCE_NAME gives it")
    p_register.add_argument("--alias", action="append", default=[], help="Another spelling of the name (repeatable)")
    p_register.add_argument("--commit", action="store_true", help="Write to the registry (default is a preview)")
    p_register.add_argument("--reason", help="Reason for the change (accepted with --commit)")
    p_register.set_defaults(func=handle_ingest_normalizer_register, command_name="ingest.normalizer.register")


def _coerce_positive_int(raw: Any, key: str, default: int) -> int:
    value = default if raw is None else raw
    try:
        out = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid ai_parser.{key}: expected integer > 0, got {value!r}") from exc
    if out <= 0:
        raise ValueError(f"Invalid ai_parser.{key}: expected integer > 0, got {value!r}")
    return out


def _coerce_unit_float(raw: Any, key: str, default: float) -> float:
    value = default if raw is None else raw
    try:
        out = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid ai_parser.{key}: expected number in [0, 1], got {value!r}") from exc
    if out < 0 or out > 1:
        raise ValueError(f"Invalid ai_parser.{key}: expected number in [0, 1], got {value!r}")
    return out


_VALID_AI_PROVIDERS = frozenset({"claude", "openai"})


def _egress_config(rules: UserRules) -> dict[str, Any]:
    egress = getattr(rules, "egress", None)
    if isinstance(egress, dict) and egress:
        return egress
    raw = getattr(rules, "raw", None)
    if isinstance(raw, dict) and isinstance(raw.get("egress"), dict):
        return raw["egress"]  # type: ignore[return-value]
    return egress if isinstance(egress, dict) else {}


def _allowed_providers(rules: UserRules) -> tuple[str, ...]:
    raw_allowed = _egress_config(rules).get("allowed_providers")
    if raw_allowed is None:
        return ("claude", "openai")
    if isinstance(raw_allowed, str):
        items = [raw_allowed]
    elif isinstance(raw_allowed, (list, tuple, set)):
        items = list(raw_allowed)
    else:
        items = [raw_allowed]
    allowed: list[str] = []
    for item in items:
        prov = str(item or "").strip().lower()
        if prov in _VALID_AI_PROVIDERS and prov not in allowed:
            allowed.append(prov)
    return tuple(allowed)


def _provider_for_model(model: str, conn: sqlite3.Connection | None = None) -> str | None:
    wanted = str(model or "").strip()
    if not wanted:
        return None
    # Exact catalog-default matches first, then longest catalog prefix.
    for entries in get_catalog_defaults().values():
        if isinstance(entries, (list, tuple)):
            for item in entries:
                if isinstance(item, dict) and str(item.get("model") or "") == wanted:
                    prov = str(item.get("provider") or "").strip().lower()
                    if prov in _VALID_AI_PROVIDERS:
                        return prov
    best: tuple[int, str] | None = None
    try:
        catalog_models: list[Any] = list(list_catalog_models(conn=conn))
    except Exception:
        packaged = load_packaged_catalog().get("models") or []
        catalog_models = list(packaged) if isinstance(packaged, list) else []
    wanted_lower = wanted.lower()
    for item in catalog_models:
        if not isinstance(item, dict):
            continue
        prefix = str(item.get("prefix") or "")
        prov = str(item.get("provider") or "").strip().lower()
        if prefix and prov in _VALID_AI_PROVIDERS and wanted_lower.startswith(prefix.lower()):
            if best is None or len(prefix) > best[0]:
                best = (len(prefix), prov)
    if best is not None:
        return best[1]
    if wanted_lower.startswith("claude-"):
        return "claude"
    if wanted_lower.startswith(("gpt-", "o1", "o3", "o4")):
        return "openai"
    return None


def _catalog_model(provider: str, profile: str) -> str:
    try:
        return resolve_transcription_default(provider, profile=profile)[1]
    except Exception:
        return _default_model(provider)


def _auto_candidates(ai_parser: dict[str, Any], profile: str, allowed: tuple[str, ...]) -> list[tuple[str, str]]:
    raw = get_catalog_defaults().get(profile) or []
    entries: list[tuple[str, str]] = []
    if isinstance(raw, (list, tuple)):
        for item in raw:
            if isinstance(item, dict):
                prov = str(item.get("provider") or "").strip().lower()
                mdl = str(item.get("model") or "").strip()
                if prov in _VALID_AI_PROVIDERS and prov in allowed and mdl:
                    entries.append((prov, mdl))
    order_raw = ai_parser.get("provider_order")
    if isinstance(order_raw, str):
        order = [order_raw.strip().lower()]
    elif isinstance(order_raw, (list, tuple)):
        order = [str(p or "").strip().lower() for p in order_raw]
    else:
        order = []
    if order:
        entries.sort(key=lambda e: order.index(e[0]) if e[0] in order else len(order))
    return entries


def _provider_required_message(args) -> str:
    """CLI callers are told the flag; a tool caller (``args.surface`` "mcp"/"web") the option."""
    if str(getattr(args, "surface", "cli") or "cli") == "cli":
        return "AI provider is required; set --provider or ai_parser.provider in rules.yaml"
    return "AI provider is required; choose a provider or set ai_parser.provider in rules.yaml"


def _resolve_ai_runtime_config_with_source(
    args, rules: UserRules, conn: sqlite3.Connection | None = None
) -> tuple[str, str, int, int, float, float, str]:
    ai_parser = rules.ai_parser if isinstance(rules.ai_parser, dict) else {}
    # Directly-constructed rules may still carry the legacy template pin.
    legacy_upgraded = bool(ai_parser.get("_legacy_template_upgraded")) or is_legacy_template_ai_parser(ai_parser)
    profile = str(ai_parser.get("profile") or "transcription").strip() or "transcription"
    allowed = _allowed_providers(rules)

    cli_provider_raw = getattr(args, "provider", None)
    provider_from_cli = cli_provider_raw is not None and str(cli_provider_raw).strip() != ""
    cli_provider = str(cli_provider_raw or "").strip().lower()
    cli_model = str(getattr(args, "model", None) or "").strip()
    rules_provider = str(ai_parser.get("provider") or "").strip().lower()
    rules_model = str(ai_parser.get("model") or "").strip()
    if legacy_upgraded:
        rules_provider = "auto"
        rules_model = ""

    provider: str
    model: str
    config_source: str

    if provider_from_cli or cli_model:
        if cli_model:
            config_source = "flag"
            model = cli_model
            if provider_from_cli and cli_provider != "auto":
                provider = cli_provider
            else:
                # provider is auto / unset: infer from catalog prefix, else rules provider.
                inferred = _provider_for_model(cli_model, conn=conn)
                if inferred:
                    provider = inferred
                elif rules_provider and rules_provider != "auto":
                    provider = rules_provider
                elif provider_from_cli and cli_provider != "auto":
                    provider = cli_provider
                else:
                    raise ValueError(_provider_required_message(args))
        elif cli_provider != "auto":
            config_source = "flag"
            provider = cli_provider
            model = _catalog_model(provider, profile)
        else:
            # --provider auto: fall through to auto selection below.
            provider, model, config_source = _resolve_auto(args, ai_parser, profile, allowed)
    elif not legacy_upgraded and (rules_model or (rules_provider and rules_provider != "auto")):
        if rules_model:
            if not rules_provider:
                raise ValueError(_provider_required_message(args))
            config_source = "rules"
            model = rules_model
            if rules_provider != "auto":
                provider = rules_provider
            else:
                provider = _provider_for_model(rules_model, conn=conn) or ""
                if not provider:
                    raise ValueError(_provider_required_message(args))
        else:
            config_source = "catalog_default"
            provider = rules_provider
            model = _catalog_model(provider, profile)
    else:
        provider, model, config_source = _resolve_auto(args, ai_parser, profile, allowed)

    max_text_chars = _coerce_positive_int(ai_parser.get("max_text_chars"), "max_text_chars", DEFAULT_MAX_TEXT_CHARS)
    cli_max_tokens = getattr(args, "max_tokens", None)
    if cli_max_tokens is not None:
        max_tokens = cli_max_tokens
    else:
        max_tokens = _coerce_positive_int(ai_parser.get("max_tokens"), "max_tokens", DEFAULT_MAX_TOKENS)

    confidence_warn = _coerce_unit_float(ai_parser.get("confidence_warn"), "confidence_warn", _DEFAULT_CONFIDENCE_WARN)
    confidence_block = _coerce_unit_float(ai_parser.get("confidence_block"), "confidence_block", _DEFAULT_CONFIDENCE_BLOCK)
    if confidence_warn < confidence_block:
        raise ValueError("Invalid ai_parser confidence thresholds: confidence_warn must be >= confidence_block")

    return provider, model, max_text_chars, max_tokens, confidence_warn, confidence_block, config_source


def _resolve_auto(args, ai_parser: dict[str, Any], profile: str, allowed: tuple[str, ...]) -> tuple[str, str, str]:
    if not allowed:
        raise ValueError("No AI provider allowed by egress.allowed_providers")
    candidates = _auto_candidates(ai_parser, profile, allowed)
    if not candidates:
        raise ValueError("No AI provider allowed by egress.allowed_providers")
    api_key = getattr(args, "api_key", None)
    for cand_provider, cand_model in candidates:
        try:
            resolve_api_key(cand_provider, api_key=api_key)
        except Exception:
            continue
        return cand_provider, cand_model, "auto"
    # No keyed allowed provider: fall back to first allowed candidate so
    # downstream key resolution raises the clear "<ENV> is not set" error.
    prov, mdl = candidates[0]
    return prov, mdl, "auto"


def _resolve_ai_runtime_config(
    args, rules: UserRules, conn: sqlite3.Connection | None = None
) -> tuple[str, str, int, int, float, float]:
    provider, model, max_text_chars, max_tokens, confidence_warn, confidence_block, _src = (
        _resolve_ai_runtime_config_with_source(args, rules, conn=conn)
    )
    return provider, model, max_text_chars, max_tokens, confidence_warn, confidence_block


def _resolve_reconcile_policy(rules: UserRules) -> str:
    ai_parser = rules.ai_parser if isinstance(rules.ai_parser, dict) else {}
    raw = ai_parser.get("reconcile_policy")
    if raw is False:
        raw = "off"  # YAML 1.1 parses an unquoted `off` as boolean False
    policy = _DEFAULT_RECONCILE_POLICY if raw is None else str(raw).strip().lower()
    if policy not in _RECONCILE_POLICIES:
        raise ValueError(
            f"Invalid ai_parser.reconcile_policy: expected one of {', '.join(_RECONCILE_POLICIES)}, got {raw!r}"
        )
    return policy


def _resolve_backend(args, rules: UserRules) -> str:
    cli_backend = str(getattr(args, "backend", "") or "").strip().lower()
    if cli_backend:
        backend = cli_backend
    else:
        extractors_cfg = rules.extractors if isinstance(rules.extractors, dict) else {}
        backend = str(extractors_cfg.get("default_backend") or "ai").strip().lower() or "ai"

    if backend not in EXTRACTOR_BACKENDS:
        supported = ", ".join(EXTRACTOR_BACKENDS)
        raise ValueError(f"Unsupported extractor backend '{backend}'. Supported: {supported}")
    return backend


def _build_extractor_config(
    backend: str, args, rules: UserRules, conn: sqlite3.Connection | None = None
) -> dict[str, Any]:
    extractors_cfg = rules.extractors if isinstance(rules.extractors, dict) else {}

    if backend == "ai":
        (
            provider,
            model,
            max_text_chars,
            max_tokens,
            confidence_warn,
            confidence_block,
            config_source,
        ) = _resolve_ai_runtime_config_with_source(args, rules, conn=conn)

        return {
            "provider": provider,
            "model": model,
            "max_text_chars": max_text_chars,
            "max_tokens": max_tokens,
            "confidence_warn": confidence_warn,
            "confidence_block": confidence_block,
            "config_source": config_source,
        }

    backend_cfg = extractors_cfg.get(backend) if isinstance(extractors_cfg.get(backend), dict) else {}
    return dict(backend_cfg)


def _validate_file_dir_args(file_arg: str | None, dir_arg: str | None) -> None:
    has_file = bool(str(file_arg or "").strip())
    has_dir = bool(str(dir_arg or "").strip())
    if has_file == has_dir:
        raise ValueError("Exactly one of --file or --dir must be provided")


def _assert_account_exists(conn: sqlite3.Connection, account_id: str | None) -> None:
    if not account_id:
        return
    row = conn.execute("SELECT id FROM accounts WHERE id = ?", (account_id,)).fetchone()
    if not row:
        raise ValueError(f"Account '{account_id}' not found")


def _load_manifest_routes(raw_path: str | Path) -> dict[Path, dict[str, Any]]:
    manifest_path = Path(raw_path).resolve()
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValidationError(f"Could not read acquisition manifest: {exc}", error_code="invalid_manifest") from exc
    if not isinstance(manifest, dict) or not isinstance(manifest.get("entries"), list):
        raise ValidationError("Acquisition manifest requires an entries list", error_code="invalid_manifest")
    routes: dict[Path, dict[str, Any]] = {}
    for entry in manifest["entries"]:
        if not isinstance(entry, dict):
            raise ValidationError("Manifest entries must be objects", error_code="invalid_manifest")
        if entry.get("verdict") != "acquired":
            continue
        raw_entry_path = entry.get("path")
        if not isinstance(raw_entry_path, str) or not raw_entry_path.strip():
            raise ValidationError("Acquired manifest entry requires a path", error_code="invalid_manifest")
        relative_path = Path(raw_entry_path)
        file_path = (manifest_path.parent / relative_path).resolve()
        if relative_path.is_absolute() or ".." in relative_path.parts or not file_path.is_relative_to(manifest_path.parent):
            raise ValidationError(
                f"Manifest path escapes its directory: {raw_entry_path}",
                error_code="invalid_manifest",
                context={"path": raw_entry_path},
            )
        if file_path in routes:
            raise ValidationError(
                f"Multiple acquired manifest entries match {raw_entry_path}",
                error_code="invalid_manifest",
                context={"path": raw_entry_path},
            )
        last4 = entry.get("account_last4")
        if last4 is not None and (not isinstance(last4, str) or len(last4) != 4 or not last4.isdigit()):
            raise ValidationError(
                f"Invalid account_last4 for {raw_entry_path}", error_code="invalid_manifest"
            )
        routes[file_path] = entry
    return routes


def _manifest_file_route(
    conn: sqlite3.Connection, args, entry: dict[str, Any]
) -> tuple[str | None, str | None, str | None]:
    from ..institution_names import canonicalize

    cli_institution = getattr(args, "institution", None)
    cli_last4 = getattr(args, "card_ending", None)
    institution = cli_institution or entry.get("institution_key")
    last4 = cli_last4 or entry.get("account_last4")
    account_id = getattr(args, "account_id", None)
    if not account_id and not (cli_institution or cli_last4):
        account_id = entry.get("account_id")
    if account_id:
        account_id = str(account_id)
        _assert_account_exists(conn, account_id)
        return institution, last4, account_id
    if not institution or not last4:
        return institution, last4, None
    rows = conn.execute(
        """
        SELECT COALESCE(target.id, a.id),
               COALESCE(target.institution_name, a.institution_name)
          FROM accounts a
          LEFT JOIN account_aliases aa ON aa.hash_account_id = a.id
          LEFT JOIN accounts target ON target.id = aa.canonical_id
         WHERE a.card_ending = ?
        """,
        (last4,),
    ).fetchall()
    wanted_institution = canonicalize(str(institution)).casefold()
    candidates = sorted({
        str(row[0]) for row in rows
        if canonicalize(str(row[1] or "")).casefold() == wanted_institution
    })
    if len(candidates) > 1:
        raise ValidationError(
            f"Ambiguous manifest account for {institution}:{last4}; use --account-id",
            context={"institution_key": institution, "account_last4": last4, "candidates": candidates},
        )
    return institution, last4, candidates[0] if candidates else None


def _analytics_csv_account_type(rows: list[dict[str, str]]) -> str:
    account_types = {
        str(row.get("Account Type") or "").strip().lower()
        for row in rows
        if str(row.get("Account Type") or "").strip()
    }
    if len(account_types) != 1:
        return "other"

    account_type = next(iter(account_types))
    if account_type == "investment":
        return "brokerage"
    if account_type in {"checking", "savings", "credit_card", "brokerage"}:
        return account_type
    return "other"


def _analytics_pdf_page_count(file_path: Path) -> int | None:
    try:
        import pdfplumber  # type: ignore
    except Exception:
        return None

    try:
        with pdfplumber.open(str(file_path)) as pdf:
            return len(pdf.pages)
    except Exception:
        return None


_PLACEHOLDER_REASONS = {"", "...", "todo", "tbd", "placeholder", "reason", "n/a", "na", "none", "-", "x", "xxx"}


def _validate_allow_mismatch(*, commit: bool, allow_mismatch: bool, reason: str | None) -> str | None:
    """Return the stripped allow-mismatch reason, validating it when committing."""
    if not allow_mismatch:
        return None
    cleaned = str(reason or "").strip().strip('"').strip("'").strip()
    if commit:
        probe = cleaned.lower().strip(". ")
        if not cleaned or probe in _PLACEHOLDER_REASONS or not cleaned.strip("."):
            raise ValueError("--allow-mismatch requires a non-empty --reason")
    return cleaned or None


def _normalize_account_kind(raw: Any) -> str | None:
    if raw is None:
        return None
    probe = str(raw).strip().lower().replace(" ", "_").replace("-", "_")
    if probe in {"checking", "savings", "depository", "credit_card", "credit", "card"}:
        return probe
    return None


def _account_kind_for_id(conn: sqlite3.Connection, account_id: str | None) -> str | None:
    if not account_id:
        return None
    try:
        row = conn.execute("SELECT account_type FROM accounts WHERE id = ?", (account_id,)).fetchone()
    except Exception:
        return None
    if row is None:
        return None
    try:
        raw = row["account_type"]
    except Exception:
        try:
            raw = row[0]
        except Exception:
            return None
    return _normalize_account_kind(raw)


def _totals_verdict(
    status: str | None,
    tieout_payload: Any,
    *,
    on_import: str,
    message: str | None,
    can_import_unreconciled: bool,
) -> dict[str, Any]:
    """What the statement says against what its rows add up to, and what an import of it does.

    ``on_import``: ``imports`` (the import goes ahead), ``needs_confirmation`` (the totals do not match; the
    import goes ahead only as the rows are listed, marked unreconciled, when the user says so: CLI
    ``--allow-mismatch --reason``) or ``refused`` (this ledger only imports statements that tie out).
    ``can_import_unreconciled``: this ledger takes a statement whose totals are not verified when the user
    says so (so keeping rows the statement does not print, which unverifies it, can succeed).
    """
    payload = tieout_payload if isinstance(tieout_payload, dict) else {}
    kind = _normalize_account_kind(payload.get("kind"))
    return {
        "status": str(status or "no_totals"),
        # Card balances are amounts owed; bank balances are money held.
        "balance": None if kind is None else ("owed" if kind in {"credit_card", "credit", "card"} else "held"),
        "opening_cents": payload.get("opening_cents"),
        "closing_cents": payload.get("closing_cents"),
        "rows_net_cents": payload.get("net_cents"),
        "expected_closing_cents": payload.get("expected_closing_cents"),
        "delta_cents": payload.get("delta_cents"),
        "not_in_statement": list(payload.get("not_in_statement") or []),
        "not_in_statement_kept": bool(payload.get("not_in_statement_kept")),
        "on_import": on_import,
        "can_import_unreconciled": can_import_unreconciled,
        "message": message,
    }


def _what_the_preview_showed(extracted: Any, *, kept: bool) -> str:
    """What a statement's preview said about its totals, in the import page's words, and the rows it held out."""
    payload = extracted.tieout if isinstance(extracted.tieout, dict) else {}
    opening, closing = payload.get("opening_cents"), payload.get("closing_cents")
    expected, delta = payload.get("expected_closing_cents"), payload.get("delta_cents")
    status = str(extracted.reconcile_status or payload.get("status") or "no_totals")
    owed = _normalize_account_kind(payload.get("kind")) in {"credit_card", "credit", "card"}

    def money(cents: int) -> str:
        return f"{'-' if cents < 0 else ''}${abs(cents) / 100:,.2f}"

    def figure(cents: int) -> str:
        return f"{money(cents)} owed" if owed else money(cents)

    if status == "matched":
        said = "totals verified: the rows add up to the statement's closing balance"
    elif status == "no_totals":
        said = "the statement's opening and closing balances could not be found, so the rows were not checked"
    elif None in (opening, closing, expected, delta):
        said = "the statement's balance figures disagree with each other, so the rows were not checked"
    else:
        said = (
            f"the statement says the {'amount owed' if owed else 'balance'} went from {figure(opening)} to "
            f"{figure(closing)}; the rows listed take it to {figure(expected)}, {money(abs(delta))} away from the "
            "statement"
        )
    held = list(extracted.rows_not_in_statement or [])
    if held:
        listed = "; ".join(
            f"{txn.get('date')} {txn.get('description')} {money(int(txn['amount_cents']))}" for txn in held
        )
        count = f"{len(held)} row{'s' if len(held) != 1 else ''}"
        said += f"; {count} not found in the statement ({listed}), {'kept by the user' if kept else 'not imported'}"
    return said


def _enforce_reconcile_policy(
    output: ExtractorOutput,
    *,
    commit: bool,
    require_reconciled: bool,
    reconcile_policy: str,
    allow_mismatch: bool = False,
    allow_mismatch_reason: str | None = None,
    reason: str | None = None,
    surface: str = "cli",
) -> dict[str, Any]:
    """Decide what the tie-out status means for this import, and say it (``_totals_verdict``).

    A held import raises ``ValidationError`` (``statement_totals_mismatch``) carrying the verdict, so every
    caller can show the figures and the way forward. ``surface`` ("cli" or "mcp") picks remedy wording the
    caller can act on: CLI flags and rules.yaml for the CLI, tool-neutral facts for a tool caller.
    """
    status = output.meta.reconcile_status
    # Prefer the result-level status if a re-tieout updated it after extraction.
    if getattr(output.result, "reconcile_status", None):
        status = str(output.result.reconcile_status)
    tieout_payload = output.result.tieout
    effective_reason = allow_mismatch_reason if allow_mismatch_reason is not None else reason
    if allow_mismatch:
        effective_reason = _validate_allow_mismatch(commit=commit, allow_mismatch=True, reason=effective_reason)
    cli = surface == "cli"
    must_match = require_reconciled or reconcile_policy == "require"

    def verdict(on_import: str, message: str | None, payload: Any = tieout_payload) -> dict[str, Any]:
        return _totals_verdict(
            status, payload, on_import=on_import, message=message, can_import_unreconciled=not must_match
        )

    def held(on_import: str, requirement: str) -> ValidationError:
        message = reconcile_failure_message(status, tieout_payload, requirement=requirement, surface=surface)
        return ValidationError(message, error_code="statement_totals_mismatch", context=verdict(on_import, message))

    if must_match:
        if status != "matched":
            if cli:
                requirement = "require_reconciled=True" if require_reconciled else "ai_parser.reconcile_policy=require"
            else:
                requirement = "this ledger only imports statements whose totals tie out"
            raise held("refused", requirement)
        return verdict("imports", None)
    if reconcile_policy == "off" or status == "matched":
        return verdict("imports", None)
    if status == "mismatch":
        if allow_mismatch and commit:
            payload = dict(tieout_payload) if isinstance(tieout_payload, dict) else {"status": status}
            payload["allow_mismatch_reason"] = effective_reason
            output.result.tieout = payload
            return verdict("imports", None, payload)
        if commit:
            raise held(
                "needs_confirmation",
                "ai_parser.reconcile_policy=warn blocks mismatches at --commit "
                "(pass --allow-mismatch --reason \"...\" or set ai_parser.reconcile_policy: off to bypass)"
                if cli
                else "so the import was not saved",
            )
        return verdict(
            "needs_confirmation",
            reconcile_failure_message(
                status,
                tieout_payload,
                requirement="--commit would be blocked" if cli else "saving this import would be blocked",
                surface=surface,
            ),
        )
    return verdict(
        "imports",
        reconcile_failure_message(
            status, tieout_payload, requirement="the balance roll could not be verified", surface=surface
        ),
    )


def _parse_route_flags(raw_routes: Any) -> dict[int, str] | None:
    if not raw_routes:
        return None
    out: dict[int, str] = {}
    items = raw_routes if isinstance(raw_routes, (list, tuple)) else [raw_routes]
    for raw in items:
        text = str(raw).strip()
        if "=" not in text:
            raise ValueError(f"Invalid --route {text!r}; expected N=<account_id> or N=skip")
        key, value = text.split("=", 1)
        try:
            idx = int(key.strip().lstrip("sS"))
        except ValueError as exc:
            raise ValueError(f"Invalid --route {text!r}; section index must be an integer") from exc
        if idx < 1 or not value.strip():
            raise ValueError(f"Invalid --route {text!r}; expected N=<account_id> or N=skip")
        out[idx] = value.strip()
    return out


def _load_account_map_arg(raw: Any) -> list[dict[str, Any]] | None:
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return None
    if isinstance(raw, (list, tuple)):
        parsed = list(raw)
    else:
        path = Path(str(raw)).expanduser()
        if not path.is_file():
            raise FileNotFoundError(f"Account map not found: {path}")
        parsed = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(parsed, list):
        raise ValueError("Account map must be a JSON array of routing rules")
    for rule in parsed:
        if not isinstance(rule, dict) or set(rule) != {"match", "account_id"}:
            raise ValueError("Each route requires match and account_id")
        match = rule["match"]
        if (
            not isinstance(match, dict) or not match
            or set(match) - {"last4", "institution", "filename_glob"}
            or any(not isinstance(value, str) or not value.strip() for value in match.values())
        ):
            raise ValueError("Route match requires last4, institution, or filename_glob strings")
        if "last4" in match and not re.fullmatch(r"\d{4}", match["last4"]):
            raise ValueError("Route last4 must contain four digits")
        if not isinstance(rule["account_id"], str) or not rule["account_id"].strip():
            raise ValueError("Route account_id must be a non-empty string")
    return parsed


def _selected_section_indices(spec: Any, ledger_sections: list) -> set[int] | None:
    if spec is None:
        return None
    text = str(spec).strip().lower()
    if text in {"", "auto", "all"}:
        return None
    out: set[int] = set()
    for part in text.split(","):
        part = part.strip().lstrip("s")
        if not part:
            continue
        try:
            out.add(int(part))
        except ValueError as exc:
            raise ValueError(f"Invalid --sections {spec!r}; expected auto, all, or a comma-list of indices") from exc
    valid_indices = {section.index for section in ledger_sections}
    if not out or not out <= valid_indices:
        raise ValueError(f"--sections must select detected ledger sections {sorted(valid_indices)}")
    return out


def _write_section_pdf(source: Path, pages: list[int], dest: Path) -> None:
    """Materialize an ephemeral backend input; never fall back to the full PDF."""
    from pypdf import PdfReader, PdfWriter

    reader = PdfReader(str(source))
    writer = PdfWriter()
    for page_no in pages:
        if not 1 <= page_no <= len(reader.pages):
            raise ValueError(f"Invalid page {page_no} for {source.name}")
        writer.add_page(reader.pages[page_no - 1])
    if not writer.pages:
        raise ValueError("No pages selected for statement section")
    with dest.open("wb") as fh:
        writer.write(fh)


def _sha256_file_path(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _statement_read_connection(conn):
    # Local batch savepoints must not retain read locks while the extractor
    # records cost on another connection. Use db.connect so secondary reads
    # retain SQLCipher key handling; in-memory DBs reuse the caller.
    db_path = _connected_main_db_path(conn)
    return closing(connect(db_path)) if db_path is not None else nullcontext(conn)


def _detect_and_route_sections(
    conn, pages_text, *, file_path, institution_hint, routes_override, account_map,
):
    with _statement_read_connection(conn) as read_conn:
        sections = detect_sections(pages_text, conn=read_conn)
        return route_sections(
            read_conn, sections, institution_hint=institution_hint,
            routes_override=routes_override, account_map=account_map,
            file_path=file_path,
        )


def _statement_on_ledger(conn, file_path: Path, backend: str, **section: Any) -> dict[str, Any] | None:
    """``statement_already_imported``, read before the paid extraction, so on a read connection."""
    with _statement_read_connection(conn) as read_conn:
        return statement_already_imported(read_conn, file_path, backend, **section)


# What an import result says it did, CLI and MCP alike, named by ``ledger_guard.write_counts``: only a commit says
# ``saved: true`` and ``inserted``. A preview saved nothing: it says so (``saved: false``), how many rows it read
# (``rows_previewed``) and how many a commit would add (``would_insert``), never ``inserted``, and what comes next.
_PREVIEW_NEXT = (
    "Nothing was saved: this is a preview. Rows are saved only by an import (commit=True) the user approves on its "
    "card; until a result says saved=true, they are not in the ledger."
)


def _import_outcome(
    *,
    commit: bool,
    new_rows: int,
    rows_read: int,
    rules_applied: int = 0,
    saved: dict[str, str] | None = None,
    uncategorized_ids: list[str] | None = None,
) -> dict[str, Any]:
    # ``rules_applied``: the new rows the user's active rules changed (`rulings.RulesOnImport`). A commit also says
    # what it saved as its card showed it (``saved``: `_card_money_lines`, the new rows' money in, money out and first
    # and last date), so a reply states those and never reads dates off the file's name, and how to categorize the
    # saved rows nothing categorized (``uncategorized_ids``) with AI: one call (`cat.ai_categorize_hint`).
    outcome = write_counts(saved=commit, inserted=new_rows, rules_applied=rules_applied)
    if commit:
        hint = ai_categorize_hint(list(uncategorized_ids or []), surface="mcp")
        return {**outcome, **(saved or {}), **({"next": hint} if hint else {})}
    return {
        **outcome,
        "rows_previewed": rows_read,
        "next": _PREVIEW_NEXT if new_rows else "Nothing to save: no row here is new to the ledger.",
    }


def _new_rows(report: dict[str, Any]) -> int:
    """The new rows an import result counted: written (a commit) or that a commit would write (a preview)."""
    return int(report.get("inserted", report.get("would_insert", 0)) or 0)


# The rows an approval card lists by name; the rest are counted.
_CARD_ROW_LIMIT = 10


def _card_money(amount: float) -> str:
    return f"{'+' if amount > 0 else '-' if amount < 0 else ''}${abs(amount):,.2f}"


def card_row(row: dict[str, Any]) -> str:
    """One transaction as an approval card lists it: date · description · signed amount (dollars) · what rules do."""
    raw = str(row.get("date") or "")
    try:
        when = datetime.date.fromisoformat(raw[:10])
        shown = f"{when:%b} {when.day}, {when.year}"
    except ValueError:
        shown = raw
    amount = row.get("amount")
    return " · ".join(
        part for part in (shown, str(row.get("description") or "").strip(),
                          _card_money(float(amount)) if amount is not None else "",
                          # What the user's rules do to the row (`rulings.RulesOnImport.mark`).
                          str(row.get("rule_effect") or "")) if part
    )


def _card_account(account: dict[str, Any]) -> str:
    kind = str(account.get("account_type") or "type not known").replace("_", " ")
    name = str(account.get("account_name") or account.get("institution") or "Account")
    ending = str(account.get("card_ending") or "")
    shown = f"{name} ••{ending}" if ending and ending not in name else name
    return f"{shown} ({kind}){', a new account' if account.get('is_new') else ''}"


def _card_totals(totals: dict[str, Any]) -> str:
    status = str(totals.get("status") or "no_totals")
    opening, closing = totals.get("opening_cents"), totals.get("closing_cents")
    if status == "matched" and opening is not None and closing is not None:
        owed = " owed" if totals.get("balance") == "owed" else ""
        return (
            f"The rows add up to the statement: {_card_money(opening / 100).lstrip('+')}{owed} to "
            f"{_card_money(closing / 100).lstrip('+')}{owed}"
        )
    if totals.get("message"):
        return str(totals["message"])
    if status == "no_totals":
        return "The statement's opening and closing balances were not found, so the rows are not checked against it"
    return "The rows do not add up to the statement; they are saved as listed, marked unreconciled"


def _card_money_lines(report: dict[str, Any]) -> dict[str, str]:
    """The new rows' money in and out and their dates, as an import card shows them for the user to check against their
    statement: every new row, not only the listed ones (`ImportReport.count_new`; a CSV's report as ``vars(report)``, a
    statement's report dict)."""
    if not report.get("inserted"):
        return {}
    first = datetime.date.fromisoformat(str(report["first_date"])[:10])
    last = datetime.date.fromisoformat(str(report["last_date"])[:10])
    dates = (
        f"{first:%b} {first.day}, {first.year}" if first == last
        else f"{first:%b} {first.day} – {last:%b} {last.day}, {last.year}" if first.year == last.year
        else f"{first:%b} {first.day}, {first.year} – {last:%b} {last.day}, {last.year}"
    )
    return {
        "money_in": _card_money(report["money_in_cents"] / 100),
        "money_out": _card_money(-report["money_out_cents"] / 100),
        "dates": dates,
    }


def _approval_card(
    *,
    accounts: list[dict[str, Any]],
    preview_rows: list[dict[str, Any]],
    would_insert: int,
    skipped_duplicates: int,
    uncategorized: int,
    totals: dict[str, Any] | None,
    rule_effects: dict[str, Any] | None = None,
    money: dict[str, str] | None = None,
) -> dict[str, Any] | None:
    """What the approval card of an import shows: where the rows go, the rows a commit writes (the first
    ``_CARD_ROW_LIMIT`` by name with what the user's rules do to each, the rest counted), the new rows' money in and out
    and dates (``money``, when the import counted them), the totals check, rows held out because the statement does not
    print, how many saved rows need a category, and what the user's active rules will do to the rows
    (``your_rules``). None when approving would save nothing: no new row, or the totals hold the import (``on_import``
    other than ``imports``); the preview is then the answer, with no card.
    """
    if would_insert <= 0 or (totals and totals.get("on_import", "imports") != "imports"):
        return None
    new = [row for row in preview_rows if row.get("status") == "new"][:_CARD_ROW_LIMIT]
    rows = [card_row(row) for row in new]
    if would_insert > len(new):
        rows.append(f"…and {would_insert - len(new)} more")
    card: dict[str, Any] = {
        "saves_to": "; ".join(_card_account(account) for account in accounts) or "A new account",
        "new_transactions": would_insert,
        "rows_to_save": rows,
        **(money or {}),
    }
    if skipped_duplicates:
        card["already_in_ledger"] = f"{skipped_duplicates} row{'s' if skipped_duplicates != 1 else ''} skipped"
    if totals:
        card["totals_check"] = _card_totals(totals)
    held = [row for row in preview_rows if row.get("status") == "not_in_statement"]
    if held:
        card["held_back"] = [f"{card_row(row)} - not found in the statement, not saved" for row in held]
    if uncategorized:
        card["needs_category"] = f"{uncategorized} of the new transactions"
    rules = rule_effects_in_words(rule_effects, saved=False)
    if rules:
        card["your_rules"] = rules
    return card


def _statement_cli_report(data: dict[str, Any], *, commit_command: str | None) -> str:
    """``--format cli`` of a statement import, for a person: where the rows go, how many were (or would be)
    saved, the totals check in words, what needs a category, held rows, and for a preview its plan hash and
    the exact command that saves it. The JSON format carries every field."""
    saved = bool(data.get("saved"))
    new_rows = int(data.get(count_key("inserted", saved=saved)) or 0)
    lines: list[str] = []
    if data.get("preview_expired"):
        lines.append(
            "Not saved: the preview you approved is no longer kept, so this commit saved nothing. "
            "Below is a new preview of the same file; review it and commit it with its plan hash."
        )
    lines.append(f"Statement {Path(str(data.get('file') or '')).name}: {'imported' if saved else 'preview, nothing saved'}")
    accounts = [data["account"]] if data.get("account") else [
        report["account"] for report in data.get("section_reports") or [] if report.get("account")
    ]
    lines.append("Saves to: " + ("; ".join(_card_account(account) for account in accounts) or "a new account"))
    lines.append(
        f"Rows: {int(data.get('transaction_count') or 0)} read, {new_rows} "
        f"{'saved' if saved else 'would be saved'}, {int(data.get('skipped_duplicates') or 0)} already in the ledger"
    )
    if data.get("already_imported"):
        lines.append(f"This statement was already imported ({data.get('imported_at') or 'earlier'}).")
    totals = data.get("totals") or {"status": data.get("reconcile_status") or "no_totals"}
    matched_without_balances = totals.get("status") == "matched" and totals.get("closing_cents") is None
    lines.append(
        "Totals: " + ("The rows add up to the statement" if matched_without_balances else _card_totals(totals))
    )
    uncategorized = int(data.get("uncategorized") or 0)
    if uncategorized:
        lines.append(f"Needs a category: {uncategorized} of the new transactions")
        hint = ai_categorize_hint(list(data.get("uncategorized_ids") or [])) if saved else None
        if hint:
            lines.append(hint)
    lines.extend(_rule_effect_lines(data, saved=saved))
    held = [
        row for row in data.get("preview_rows") or []
        if row.get("status") == "not_in_statement"
    ]
    for row in held:
        lines.append(f"Held back: {card_row(row)} - not found in the statement, not saved")
    if data.get("unrouted_sections"):
        lines.append(f"Not imported: {len(data['unrouted_sections'])} section(s) with no account to go to")
    if data.get("plan_hash"):
        lines.append(f"Plan: {data['plan_hash']}")
    if not saved:
        lines.append(f"Next: {commit_command}" if new_rows and commit_command else "Nothing to save.")
    lines.append(
        f"Read by {data.get('backend')} ({data.get('provider')}/{data.get('model')}), "
        f"tokens in:{int(data.get('input_tokens') or 0)}/out:{int(data.get('output_tokens') or 0)}, "
        f"{int(data.get('elapsed_ms') or 0)}ms"
    )
    return "\n".join(lines)


def _rule_effect_lines(data: dict[str, Any], *, saved: bool, arrived: str = "imported") -> list[str]:
    """The CLI lines for what the user's active rules did (or will do) to an import's new rows, then, for a commit,
    the command that undoes the import with them (`ledger undo`)."""
    lines: list[str] = []
    effects = data.get("rule_effects")
    words = rule_effects_in_words(effects, saved=saved, arrived=arrived)
    if words:
        lines.append(f"Your rules: {words}")
        lines.extend(
            f"  {card_row({**row, 'rule_effect': row.get('effect')})}" for row in (effects or {}).get("transactions") or []
        )
    if saved:
        lines.extend(f"Undo: finance_cli ledger undo {batch_id} --commit" for batch_id in data.get("batch_ids") or [])
    return lines


def _rules_changed_since_preview(what: str) -> str:
    """Why a bound commit saved nothing when the user's rules would now do something else to its rows."""
    return (
        f"Not saved: your rules would now change {what}'s new transactions differently from the preview you approved "
        f"(a rule or the ledger changed since), so nothing was saved. Preview {what} again to see what your rules will "
        "do now."
    )


# The fields of a CSV preview's listed rows its plan hash's rows half holds. Each row's category is what the user's
# keyword rules and remembered vendors make of it, so it is in the rules half: a rule added while a card waits is then
# reported as a rule change, not as a ledger change.
_CSV_PLAN_ROW_FIELDS = ("date", "description", "amount", "status")


def _csv_plan_hash(file_path: Path, institution: str, report: Any) -> str:
    """What a CSV import shows (a preview) or saved (a commit), as ``sha256:<rows>.<rules>``: the file, its
    destination accounts, the listed rows with their outcome, the counts and the new rows' totals; then what the
    user's rules do to every new row (`rulings.RulesOnImport.signature`) and the category each listed row gets. Chat
    binds an approved card to its preview with it (``expect_plan``): the commit saves only while its own hash is the
    same."""

    def digest(value: Any) -> str:
        return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode("utf-8")).hexdigest()

    rows = {
        "file_sha256": _sha256_file_path(file_path),
        "institution": institution,
        "accounts": [str(account.get("account_id")) for account in report.accounts],
        "rows": [{field: row.get(field) for field in _CSV_PLAN_ROW_FIELDS} for row in report.preview_rows],
        "new_rows": report.inserted,
        "money": [report.money_in_cents, report.money_out_cents, report.first_date, report.last_date],
        "skipped_duplicates": report.skipped_duplicates,
        "errors": report.errors,
    }
    rules = {
        "rulings": report.rules_signature,
        "categories": [row.get("category") for row in report.preview_rows],
    }
    return f"sha256:{digest(rows)}.{digest(rules)}"


def _csv_preview_changed(approved: str, now: str) -> str:
    """Why a CSV commit bound to its preview (``approved``) saved nothing: its rows changed (the ledger did), or only
    what the user's rules do to them."""
    if approved.partition(".")[0] == now.partition(".")[0]:
        return _rules_changed_since_preview("this file")
    return (
        "Not saved: your ledger changed after the preview you approved, so the rows this import would save are no "
        "longer the ones the preview listed; nothing was saved. Preview the file again to see what it would save now."
    )


def _statement_file_tokens(args, file_path: Path, backend: str) -> list[str]:
    """The ``ingest statement`` preview of one file with this run's reading options, as argv tokens."""
    tokens = ["finance_cli", "ingest", "statement", "--file", str(file_path), "--backend", backend]
    for flag, attr in (
        ("--provider", "provider"), ("--model", "model"), ("--institution", "institution"),
        ("--card-ending", "card_ending"), ("--account-id", "account_id"), ("--account-type", "account_type"),
        ("--sections", "sections"), ("--account-map", "account_map"),
    ):
        value = getattr(args, attr, None)
        if value:
            tokens.extend((flag, str(value)))
    for route in getattr(args, "route", None) or []:
        tokens.extend(("--route", str(route)))
    for flag, attr in (("--allow-partial", "allow_partial"), ("--require-reconciled", "require_reconciled")):
        if getattr(args, attr, False):
            tokens.append(flag)
    return tokens


def _statement_commit_command(args, file_path: Path, backend: str, plan_hash: str) -> str:
    """The command that saves the previewed statement: the same reading, bound by its plan hash."""
    tokens = _statement_file_tokens(args, file_path, backend)
    tokens.extend(("--commit", "--expect-plan", plan_hash, "--reason", f"Import {file_path.name}"))
    return shlex.join(tokens)


def _statement_answer_commands(args, file_path: Path, backend: str, error_code: str | None, context: Any) -> list[str]:
    """The preview of one file a folder run could not read without the user's answer, once per possible answer."""
    option, choices = _answer_choices(error_code, context)
    tokens = _statement_file_tokens(args, file_path, backend)
    return [shlex.join([*tokens, option, str(choice)]) for choice in choices]


def _already_imported_statement(
    conn: sqlite3.Connection,
    file_path: Path,
    already: dict[str, Any],
    *,
    backend: str,
    extractor_config: dict[str, Any],
    commit: bool,
) -> dict[str, Any]:
    """The statement result for a file the ledger already holds, answered from its import batches alone."""
    batches = conn.execute(
        "SELECT account_id, reconcile_status FROM import_batches WHERE file_hash_sha256 = ? ORDER BY created_at",
        (already["file_hash"],),
    ).fetchall()
    accounts = {str(row["account_id"]) for row in batches if row["account_id"]}
    account_id = next(iter(accounts)) if len(accounts) == 1 else None
    reconcile_status = str(batches[0]["reconcile_status"] or "no_totals") if batches else "no_totals"
    data: dict[str, Any] = {
        "file": str(file_path),
        "account_id": account_id,
        "account": describe_import_account(conn, account_id) if account_id else None,
        "preview_rows": [],
        "backend": backend,
        "provider": extractor_config.get("provider"),
        "model": extractor_config.get("model"),
        "config_source": extractor_config.get("config_source"),
        "validation": None,
        "transaction_count": int(already.get("extracted_count") or 0),
        "reconciled": reconcile_status == "matched",
        "reconcile_status": reconcile_status,
        "tieout": None,
        "opening_balance_cents": None,
        **_import_outcome(commit=commit, new_rows=0, rows_read=0),
        "skipped_duplicates": int(already.get("skipped_duplicates") or 0),
        "uncategorized": 0,
        "dry_run": not commit,
        "input_tokens": 0,
        "output_tokens": 0,
        "elapsed_ms": 0,
        "warnings": [],
        "already_imported": True,
        "imported_at": already.get("imported_at"),
        "message": already.get("message"),
    }
    if not commit:
        data["side_effects"] = build_preview_side_effects(cost_rows=0)
    logger.info("Statement already imported file=%s imported_at=%s", file_path, data["imported_at"])
    return {
        "data": data,
        "summary": {"total_transactions": data["transaction_count"], "total_amount": 0},
    }


def _process_statement_file(
    conn: sqlite3.Connection,
    *,
    file_path: Path,
    backend: str,
    extractor_config: dict[str, Any],
    commit: bool,
    replace_existing_hash: bool,
    allow_partial: bool,
    require_reconciled: bool,
    institution_hint: str | None,
    card_ending_hint: str | None,
    account_id: str | None,
    api_key: str | None = None,
    ai_egress_mode: str | None = None,
    auto_commit: bool = True,
    rules_path: Path | None = None,
    reconcile_policy: str = _DEFAULT_RECONCILE_POLICY,
    allow_mismatch: bool = False,
    allow_mismatch_reason: str | None = None,
    reason: str | None = None,
    sections_spec: str | None = None,
    routes_override: dict[int, str] | None = None,
    account_map: list[dict[str, Any]] | None = None,
    account_id_is_file_hint: bool = False,
    surface: str = "cli",
    account_type: str | None = None,
    keep_not_in_statement: bool = False,
    expect_plan: str | None = None,
) -> dict[str, Any]:
    db_path = _connected_main_db_path(conn)
    cost_rows_before = get_preview_cost_rows()
    try:
        extractor = get_extractor(backend, extractor_config)
        with _statement_read_connection(conn) as read_conn:
            account_type_hint = _account_kind_for_id(read_conn, account_id) if account_id else _normalize_account_kind(account_type)
            tolerance_cents = load_tieout_tolerance(read_conn)
            summary_labels = {k: tuple(v) for k, v in load_summary_labels(read_conn).items()}
        options = ExtractOptions(
            allow_partial=allow_partial,
            require_reconciled=require_reconciled,
            institution_hint=institution_hint,
            card_ending_hint=card_ending_hint,
            db_path=db_path,
            api_key=api_key,
            ai_egress_mode=ai_egress_mode,
            account_type_hint=account_type_hint,
            tieout_tolerance_cents=tolerance_cents,
            summary_labels=summary_labels,
        )
        # The commit imports the reading the user approved in the preview (plan hash ``expect_plan``), never a
        # second reading. When that reading is no longer kept, nothing is saved: this runs as a preview again,
        # for the user to approve.
        preview = StatementPreview(
            db_path,
            file_path=file_path,
            backend=backend,
            extractor_config=extractor_config,
            answers={
                "account_id": account_id,
                "account_type": account_type_hint,
                "institution_hint": institution_hint,
                "card_ending_hint": card_ending_hint,
                "allow_partial": allow_partial,
                "require_reconciled": require_reconciled,
                "ai_egress_mode": ai_egress_mode,
                "sections": sections_spec,
                "routes": routes_override,
                "account_map": account_map,
            },
        )
        # A preview that names a kept reading (``expect_plan``) shows that reading again, with no second paid read.
        kept = preview.approved(expect_plan) if expect_plan is not None else None
        approved, rules_shown = kept if kept is not None else (None, {})
        preview_expired = commit and expect_plan is not None and approved is None
        if preview_expired:
            # A new preview asks the user afresh, so it shows the held rows held, as any preview does.
            commit = False
            keep_not_in_statement = False
        readings: dict[str, dict[str, Any]] = {}
        # What the user's rules do to each reading's new rows (`rulings.RulesOnImport.signature`), kept with it.
        rule_signatures: dict[str, str] = {}

        def read_statement(name: str, path: Path, read_options: ExtractOptions) -> ExtractorOutput:
            """The approved reading of ``name``, or a fresh one this preview keeps; with held rows kept if asked."""
            if approved is not None:
                output = approved[name]
            else:
                output = extractor.extract(path, read_options)
                readings[name] = serialize(output)
            return keep_rows_not_in_statement(output) if keep_not_in_statement else output

        def recorded_reason(given: str | None, name: str) -> str | None:
            """An import anyway records what the approved preview showed the user, after the reason given."""
            if approved is None or given is None:
                return given
            shown = _what_the_preview_showed(approved[name].result, kept=keep_not_in_statement)
            return f"{given.rstrip('.')}. The preview the user approved said: {shown}."

        def rules_as_shown(name: str, report: dict[str, Any]) -> None:
            """A preview keeps what the user's rules do to the reading's new rows; a commit of an approved preview
            saves only that effect: when the rules or the ledger changed since, so the rules would now do something
            else to these rows, nothing is saved (the caller's savepoint undoes the import) and the user is told."""
            if not commit:
                if report.get("rules_signature"):
                    rule_signatures[name] = str(report["rules_signature"])
                return
            if approved is None:
                return
            shown = rules_shown.get(name)
            if report.get("rules_signature") != shown and (shown is not None or report.get("rule_effects")):
                raise ValidationError(_rules_changed_since_preview("this statement"), error_code="plan_mismatch")

        def plan_fields() -> dict[str, Any]:
            """The plan hash a commit presents to import exactly this preview's reading (kept here)."""
            if approved is not None:
                return {"plan_hash": expect_plan}
            if commit or not readings:
                return {}
            fields: dict[str, Any] = {"plan_hash": preview.keep(readings, rule_signatures)}
            if preview_expired:
                fields["preview_expired"] = True
            return fields

        # --- Multi-section PDFs (I6) -------------------------------------
        _explicit_sectioning = sections_spec is not None or routes_override is not None or account_map is not None
        _detected_sections = None
        _pages_text_for_sections: list[str] = []
        try:
            _pages_text_for_sections = extract_pdf_pages_text(file_path)
        except Exception as _sec_exc:
            if _explicit_sectioning:
                raise ValueError(f"Cannot discover requested statement sections: {_sec_exc}") from _sec_exc
            logger.debug("Section detection unavailable file=%s error=%s", file_path, _sec_exc)
        if _pages_text_for_sections and any(t.strip() for t in _pages_text_for_sections):
            _detected_sections = _detect_and_route_sections(
                conn, _pages_text_for_sections, file_path=file_path,
                institution_hint=institution_hint, routes_override=routes_override,
                account_map=account_map,
            )
        if _detected_sections:
            _ledger_sections = [
                s for s in _detected_sections
                if s.kind in _LEDGER_SECTION_KINDS and int(s.ledger_rows_estimate) > 0
            ]
            if account_id_is_file_hint and len(_ledger_sections) > 1:
                # A manifest resolves a file hint, not an override for every
                # account in a combined statement.
                account_id = None
            if _explicit_sectioning and not _ledger_sections:
                raise ValueError(
                    "No ledger sections detected for the requested split; "
                    "omit --sections, --route, and --account-map to extract the whole statement"
                )
            # Zero-density heuristics do not prove a statement has no ledger;
            # without explicit sectioning, let the whole-file extractor decide.
            if len(_ledger_sections) > 1 or _explicit_sectioning:
                if account_id and len(_ledger_sections) > 1 and sections_spec is None and routes_override is None:
                    _listing = "; ".join(
                        f"section {s.index}: kind={s.kind} last4={s.last4} pages={s.pages}"
                        for s in _ledger_sections
                    )
                    raise ValueError(
                        f"--account-id cannot be used with a PDF containing multiple ledger sections ({_listing}); "
                        "use --route N=<account_id> or --account-map to route each section"
                    )
                _selected = _selected_section_indices(sections_spec, _ledger_sections)
                _selected_ledger = [
                    s for s in _ledger_sections if _selected is None or s.index in _selected
                ]
                if account_id and len(_ledger_sections) == 1 and not routes_override:
                    _assert_account_exists(conn, account_id)
                    _ledger_sections[0].route = {"status": "routed", "account_id": account_id, "via": "account_id"}
                _summary_pages = sorted({p for s in _detected_sections if s.kind == "summary" for p in s.pages})
                _effective_allow_reason = allow_mismatch_reason if allow_mismatch_reason is not None else reason
                if allow_mismatch:
                    _effective_allow_reason = _validate_allow_mismatch(
                        commit=commit, allow_mismatch=True, reason=_effective_allow_reason
                    )
                _unrouted = [
                    section.to_dict() for section in _ledger_sections
                    if (section.route or {}).get("status") == "unrouted"
                ]
                _section_reports: list[dict[str, Any]] = []
                _total_uncategorized = 0
                _uncategorized_ids: list[str] = []
                _total_inserted = 0
                _total_skipped = 0
                _total_txns = 0
                _total_input = 0
                _total_output_tokens = 0
                _total_elapsed = 0
                _first_meta: Any = None
                _extracted_sections: list[tuple[Any, ExtractorOutput, dict[str, Any]]] = []
                with tempfile.TemporaryDirectory() as _tmpdir:
                    for _sec in _selected_ledger:
                        _route = _sec.route or {"status": "unrouted", "candidates": []}
                        if _route.get("status") != "routed":
                            continue
                        _routed_account = str(_route["account_id"])
                        _sec_key = _sec.section_key if len(_ledger_sections) > 1 or sections_spec is not None else None
                        _already = (
                            None if replace_existing_hash else _statement_on_ledger(
                                conn, file_path, backend, section_key=_sec_key, section_pages=_sec.pages
                            )
                        )
                        if _already is not None:
                            # The file's hash settles a section already imported before any paid extraction.
                            _section_reports.append({
                                **_sec.to_dict(),
                                "section_index": _sec.index,
                                "section_pages": list(_sec.pages),
                                "account_id": _routed_account,
                                count_key("inserted", saved=commit): 0,
                                "skipped_duplicates": 0,
                                "transaction_count": 0,
                                "reconcile_status": None,
                                "tieout": None,
                                "warnings": [],
                                "already_imported": True,
                                "imported_at": _already["imported_at"],
                            })
                            continue
                        with _statement_read_connection(conn) as read_conn:
                            _acct_kind = _account_kind_for_id(read_conn, _routed_account)
                        _sec_options = ExtractOptions(
                            allow_partial=allow_partial,
                            require_reconciled=require_reconciled,
                            institution_hint=institution_hint,
                            card_ending_hint=_sec.last4 or card_ending_hint,
                            db_path=db_path,
                            api_key=api_key,
                            ai_egress_mode=ai_egress_mode,
                            account_type_hint=_acct_kind,
                            tieout_tolerance_cents=tolerance_cents,
                            summary_labels=summary_labels,
                        )
                        _pages_for_parse = sorted(set(_summary_pages) | set(_sec.pages))
                        _tmp_pdf = Path(_tmpdir) / f"section_{_sec.index}.pdf"
                        _write_section_pdf(file_path, _pages_for_parse, _tmp_pdf)
                        _sec_name = f"section:{_sec.index}"
                        _sec_output = read_statement(_sec_name, _tmp_pdf, _sec_options)
                        if _first_meta is None:
                            _first_meta = _sec_output.meta
                        _errs, _warns = validate_extract_result(_sec_output.result)
                        if _errs:
                            raise ValueError(f"Extraction validation failed: {'; '.join(_errs)}")
                        _sec_output.result.warnings.extend(_warns)
                        _sec_totals = _enforce_reconcile_policy(
                            _sec_output,
                            commit=commit,
                            require_reconciled=require_reconciled,
                            reconcile_policy=reconcile_policy,
                            allow_mismatch=allow_mismatch,
                            allow_mismatch_reason=recorded_reason(_effective_allow_reason, _sec_name),
                            surface=surface,
                        )
                        _sec_output.result.section_key = _sec_key
                        _sec_output.result.section_pages = list(_sec.pages)
                        _extracted_sections.append((_sec, _sec_output, _sec_totals))
                # Finish all paid extraction before starting ledger writes:
                # a batch's SQLite write lock must not block cost recording.
                # A whole-file batch has no per-section transaction ownership.
                # Delete it only when this atomic import covers every ledger.
                _replace_whole_file = len(_extracted_sections) == len(_ledger_sections)
                if commit:
                    conn.execute("SAVEPOINT statement_sections")
                try:
                    for _sec, _sec_output, _sec_totals in _extracted_sections:
                        _route = _sec.route
                        _routed_account = str(_route["account_id"])
                        _validation_json = (
                            json.dumps(_sec_output.meta.validation_summary, ensure_ascii=True)
                            if _sec_output.meta.validation_summary is not None else None
                        )
                        _report = import_extracted_statement(
                            conn,
                            extracted=_sec_output.result,
                            file_path=file_path,
                            bank_parser=_sec_output.meta.bank_parser_label,
                            dry_run=not commit,
                            replace_existing_hash=replace_existing_hash,
                            allow_whole_file_replace=_replace_whole_file,
                            account_id=_routed_account,
                            content_text=_sec_output.meta.content_text,
                            ai_raw_output_json=_sec_output.meta.raw_api_response,
                            ai_validation_json=_validation_json,
                            ai_model=_sec_output.meta.model_version,
                            ai_prompt_version=_sec_output.meta.ai_prompt_version,
                            ai_prompt_hash=_sec_output.meta.ai_prompt_hash,
                            auto_commit=False,
                            rules_path=rules_path,
                        )
                        rules_as_shown(f"section:{_sec.index}", _report)
                        _sec_inserted = int(_report.get("inserted", 0))
                        _total_uncategorized += int(_report.get("uncategorized", 0))
                        _uncategorized_ids.extend(_report.get("uncategorized_ids") or [])
                        _sec_skipped = int(_report.get("skipped_duplicates", 0))
                        _total_inserted += _sec_inserted
                        _total_skipped += _sec_skipped
                        _total_txns += len(_sec_output.result.transactions)
                        _total_input += int(_sec_output.meta.input_tokens)
                        _total_output_tokens += int(_sec_output.meta.output_tokens)
                        _total_elapsed += int(_sec_output.meta.elapsed_ms)
                        _section_reports.append({
                            **_sec.to_dict(),
                            "section_index": _sec.index,
                            "section_pages": list(_sec.pages),
                            "account_id": _routed_account,
                            count_key("inserted", saved=commit): _sec_inserted,
                            "account": _report.get("account"),
                            "preview_rows": list(_report.get("preview_rows") or []),
                            "rule_effects": _report.get("rule_effects"),
                            "batch_ids": list(_report.get("batch_ids") or []),
                            "skipped_duplicates": _sec_skipped,
                            "transaction_count": len(_sec_output.result.transactions),
                            "reconcile_status": _sec_output.meta.reconcile_status,
                            "tieout": _sec_output.result.tieout,
                            "totals": _sec_totals,
                            "warnings": list(_report.get("warnings") or []),
                            "already_imported": bool(_report.get("already_imported", False)),
                        })
                except Exception:
                    if commit:
                        conn.execute("ROLLBACK TO SAVEPOINT statement_sections")
                        conn.execute("RELEASE SAVEPOINT statement_sections")
                    raise
                else:
                    if commit:
                        conn.execute("RELEASE SAVEPOINT statement_sections")
                        if auto_commit:
                            conn.commit()
                _data: dict[str, Any] = {
                    "file": str(file_path),
                    "backend": _first_meta.backend if _first_meta else backend,
                    "provider": _first_meta.provider if _first_meta else extractor_config.get("provider"),
                    "model": _first_meta.model_version if _first_meta else extractor_config.get("model"),
                    "config_source": extractor_config.get("config_source"),
                    "validation": _first_meta.validation_summary if _first_meta else None,
                    "transaction_count": _total_txns,
                    "reconciled": bool(_section_reports and all(r.get("reconcile_status") == "matched" for r in _section_reports)),
                    "reconcile_status": _section_reports[0].get("reconcile_status") if _section_reports else "no_totals",
                    "tieout": None,
                    "opening_balance_cents": None,
                    **_import_outcome(
                        commit=commit, new_rows=_total_inserted, rows_read=_total_txns,
                        rules_applied=sum(
                            int((r.get("rule_effects") or {}).get("count") or 0) for r in _section_reports
                        ),
                    ),
                    "rule_effects": merge_rule_effects(*(r.get("rule_effects") for r in _section_reports)),
                    **({"batch_ids": [b for r in _section_reports for b in r.get("batch_ids") or []]} if commit else {}),
                    "skipped_duplicates": _total_skipped,
                    "uncategorized": _total_uncategorized,
                    "uncategorized_ids": _uncategorized_ids,
                    "dry_run": not commit,
                    "input_tokens": _total_input,
                    "output_tokens": _total_output_tokens,
                    "elapsed_ms": _total_elapsed,
                    "warnings": [warning for report in _section_reports for warning in report["warnings"]],
                    "sections": [s.to_dict() for s in _detected_sections],
                    "section_reports": _section_reports,
                    "unrouted_sections": _unrouted,
                    "routing_status": "partial" if _unrouted else "routed",
                    **plan_fields(),
                }
                _already_sections = [r for r in _section_reports if r["already_imported"]]
                if _section_reports and len(_already_sections) == len(_section_reports):
                    _data["already_imported"] = True
                    _data["imported_at"] = min(str(r.get("imported_at") or "") for r in _already_sections) or None
                if not commit:
                    _card = _approval_card(
                        accounts=[r["account"] for r in _section_reports if r.get("account")],
                        preview_rows=[row for r in _section_reports for row in r.get("preview_rows") or []],
                        would_insert=_total_inserted,
                        skipped_duplicates=_total_skipped,
                        uncategorized=_total_uncategorized,
                        rule_effects=_data["rule_effects"],
                        totals=next(
                            (r["totals"] for r in _section_reports
                             if (r.get("totals") or {}).get("on_import", "imports") != "imports"),
                            None,
                        ),
                    )
                    if _card is not None:
                        _data["approval_card"] = _card
                    _delta_cost = max(0, get_preview_cost_rows() - cost_rows_before)
                    _data["side_effects"] = build_preview_side_effects(cost_rows=_delta_cost)
                _page_count = _analytics_pdf_page_count(file_path)
                log_event(db_path, "import.pdf_completed", properties={"page_count": int(_page_count)} if _page_count is not None else None)
                return {
                    "data": _data,
                    "summary": {"total_transactions": _total_txns, "total_amount": 0},
                }

        if _explicit_sectioning and not _detected_sections:
            raise ValueError("No statement sections detected; nothing imported")
        # As each routed section above extracts with its detected last4, the whole
        # file extracts with the one ending its text layer names, so the account's
        # identity does not depend on the model reading it.
        _text_endings = {s.last4 for s in _detected_sections or () if s.last4}
        if len(_text_endings) == 1:
            options = dataclasses.replace(options, card_ending_hint=card_ending_hint or next(iter(_text_endings)))
        already = None if replace_existing_hash else _statement_on_ledger(conn, file_path, backend)
        if already is not None:
            # The file's hash settles a re-dropped statement before the paid extraction.
            return _already_imported_statement(
                conn, file_path, already, backend=backend, extractor_config=extractor_config, commit=commit
            )
        output = read_statement("statement", file_path, options)
        # Whole-file imports retain the pre-sectioning dedupe namespace even
        # when detection found a cover summary or trailing disclosure.
        output.result.section_key = None
        output.result.section_pages = None

        effective_allow_reason = allow_mismatch_reason if allow_mismatch_reason is not None else reason
        if allow_mismatch:
            effective_allow_reason = _validate_allow_mismatch(
                commit=commit, allow_mismatch=True, reason=effective_allow_reason
            )

        errors, warnings = validate_extract_result(output.result)
        if errors:
            raise ValueError(f"Extraction validation failed: {'; '.join(errors)}")
        output.result.warnings.extend(warnings)

        totals = _enforce_reconcile_policy(
            output,
            commit=commit,
            require_reconciled=require_reconciled,
            reconcile_policy=reconcile_policy,
            allow_mismatch=allow_mismatch,
            allow_mismatch_reason=recorded_reason(effective_allow_reason, "statement"),
            surface=surface,
        )

        logger.info(
            "Parsed statement file=%s backend=%s provider=%s model=%s transaction_count=%s reconcile_status=%s",
            file_path,
            output.meta.backend,
            output.meta.provider,
            output.meta.model_version,
            len(output.result.transactions),
            output.meta.reconcile_status,
        )

        validation_json = (
            json.dumps(output.meta.validation_summary, ensure_ascii=True)
            if output.meta.validation_summary is not None
            else None
        )
        # A commit runs in a savepoint: when the user's rules would now do something other than the approved preview
        # showed (`rules_as_shown`), the import is undone and nothing is saved.
        if commit:
            conn.execute("SAVEPOINT statement_import")
        try:
            import_report = import_extracted_statement(
                conn,
                extracted=output.result,
                file_path=file_path,
                bank_parser=output.meta.bank_parser_label,
                dry_run=not commit,
                replace_existing_hash=replace_existing_hash,
                account_id=account_id,
                content_text=output.meta.content_text,
                ai_raw_output_json=output.meta.raw_api_response,
                ai_validation_json=validation_json,
                ai_model=output.meta.model_version,
                ai_prompt_version=output.meta.ai_prompt_version,
                ai_prompt_hash=output.meta.ai_prompt_hash,
                auto_commit=False,
                rules_path=rules_path,
            )
            rules_as_shown("statement", import_report)
        except Exception:
            if commit:
                conn.execute("ROLLBACK TO SAVEPOINT statement_import")
                conn.execute("RELEASE SAVEPOINT statement_import")
            raise
        if commit:
            conn.execute("RELEASE SAVEPOINT statement_import")
            if auto_commit:
                conn.commit()

        inserted = int(import_report.get("inserted", 0))
        skipped_duplicates = int(import_report.get("skipped_duplicates", 0))
        transaction_count = len(output.result.transactions)
        effective_account_id = import_report.get("account_id") or account_id
        if not effective_account_id:
            parser_backend = output.meta.bank_parser_label.split(":", 1)[0]
            batch_accounts: set[str] = set()
            if not replace_existing_hash:
                batch_accounts = {
                    str(row["account_id"])
                    for row in conn.execute(
                        """SELECT account_id FROM import_batches
                           WHERE file_hash_sha256 = ?
                             AND (bank_parser = ? OR instr(bank_parser, ?) = 1)
                             AND account_id IS NOT NULL""",
                        (import_report.get("file_hash"), parser_backend, f"{parser_backend}:"),
                    )
                }
            if len(batch_accounts) == 1:
                effective_account_id = next(iter(batch_accounts))
            elif not batch_accounts:
                from collections import Counter
                from ..importers import _resolve_statement_account_id_readonly, _scrub_card_ending

                source = next((
                    str(txn.get("source") or "").strip()
                    for txn in output.result.transactions if str(txn.get("source") or "").strip()
                ), "")
                statement_ending = str(output.result.statement_card_ending or "").strip()
                endings = Counter(
                    str(txn.get("card_ending")).strip()
                    for txn in output.result.transactions
                    if txn.get("card_ending") is not None and str(txn["card_ending"]).strip()
                )
                ending = statement_ending
                if endings:
                    most_common = max(endings.values())
                    choices = sorted(value for value, count in endings.items() if count == most_common)
                    ending = statement_ending if statement_ending in choices else choices[0]
                if source:
                    effective_account_id = _resolve_statement_account_id_readonly(
                        conn,
                        source,
                        _scrub_card_ending(ending) or "",
                        account_type=output.result.statement_account_type,
                    )

        data: dict[str, Any] = {
            "file": str(file_path),
            "account_id": effective_account_id,
            "account": import_report.get("account") or (
                describe_import_account(conn, effective_account_id) if effective_account_id else None
            ),
            "preview_rows": list(import_report.get("preview_rows") or []),
            "backend": output.meta.backend,
            "provider": output.meta.provider,
            "model": output.meta.model_version,
            "config_source": extractor_config.get("config_source"),
            "validation": output.meta.validation_summary,
            "transaction_count": transaction_count,
            "reconciled": output.meta.reconcile_status == "matched",
            "reconcile_status": output.meta.reconcile_status,
            "tieout": output.result.tieout,
            "totals": totals,
            "rows_not_in_statement": int(import_report.get("rows_not_in_statement", 0)),
            "opening_balance_cents": output.result.opening_balance_cents,
            **_import_outcome(
                commit=commit, new_rows=inserted, rows_read=transaction_count,
                rules_applied=int((import_report.get("rule_effects") or {}).get("count") or 0),
                saved=_card_money_lines(import_report),
                uncategorized_ids=list(import_report.get("uncategorized_ids") or []),
            ),
            "rule_effects": import_report.get("rule_effects"),
            **({"batch_ids": list(import_report.get("batch_ids") or [])} if commit else {}),
            "skipped_duplicates": skipped_duplicates,
            "uncategorized": int(import_report.get("uncategorized", 0)),
            "uncategorized_ids": list(import_report.get("uncategorized_ids") or []),
            "dry_run": not commit,
            "input_tokens": int(output.meta.input_tokens),
            "output_tokens": int(output.meta.output_tokens),
            "elapsed_ms": int(output.meta.elapsed_ms),
            "warnings": list(import_report.get("warnings") or []),
            **plan_fields(),
        }
        if not commit:
            delta_cost_rows = max(0, get_preview_cost_rows() - cost_rows_before)
            cost_rows = (
                max(1, delta_cost_rows)
                if output.meta.backend == "ai"
                and (int(output.meta.input_tokens) > 0 or int(output.meta.output_tokens) > 0)
                else delta_cost_rows
            )
            data["side_effects"] = build_preview_side_effects(cost_rows=cost_rows)
            card = _approval_card(
                accounts=[data["account"]] if data["account"] else [],
                preview_rows=data["preview_rows"],
                rule_effects=data["rule_effects"],
                would_insert=inserted,
                skipped_duplicates=skipped_duplicates,
                uncategorized=data["uncategorized"],
                totals=totals,
                money=_card_money_lines(import_report),
            )
            if card is not None:
                data["approval_card"] = card

        if bool(import_report.get("already_imported", False)):
            data["already_imported"] = True
            data["imported_at"] = import_report.get("imported_at")

        page_count = _analytics_pdf_page_count(file_path)
        properties = {"page_count": int(page_count)} if page_count is not None else None
        log_event(db_path, "import.pdf_completed", properties=properties)

        return {
            "data": data,
            "summary": {"total_transactions": transaction_count, "total_amount": 0},
        }
    except Exception as exc:
        log_event(db_path, "import.pdf_completed", outcome="failed")
        capture_error(
            exc,
            source="import",
            endpoint="pdf",
            db_path=db_path,
        )
        raise


def _process_csv_file(
    conn: sqlite3.Connection,
    *,
    file_path: Path,
    commit: bool,
    institution_hint: str | None = None,
    account_id: str | None = None,
    card_ending_hint: str | None = None,
    auto_commit: bool = True,
    rules_path: Path | None = None,
    route_accounts: bool = False,
    account_map: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    db_path = _connected_main_db_path(conn)
    institution: str | None = None
    try:
        normalizer_key = detect_csv_institution(file_path, institution_hint)
        institution = institution_hint or normalizer_key
        if normalizer_key is None:
            raise ValidationError(
                f"Could not match {file_path.name} to a CSV format"
                + (f" of '{institution_hint}'" if institution_hint else "")
                + ". Use ingest csv --institution <normalizer key> for this file."
            )
        logger.info("Detected CSV institution file=%s institution=%s", file_path, normalizer_key)
        normalized = normalize_csv(file_path, normalizer_key)
        if route_accounts and not account_id:
            endings = {str(row.get("Card Ending") or "") for row in normalized.rows} - {""}
            if len(endings) <= 1:
                # Prefer the export's identity. A filename hint may help an
                # explicit rule match, but must never select an account alone.
                filename_last4 = re.search(r"(?<!\d)(\d{4})(?!\d)", file_path.stem) if not endings else None
                last4 = card_ending_hint or next(iter(endings), None)
                section = Section(
                    index=1, pages=[], kind="unknown", ledger_rows_estimate=1,
                    last4=last4 or (filename_last4.group(1) if filename_last4 else None),
                )
                route_sections(
                    conn, [section], institution_hint=normalized.source_name,
                    account_map=account_map, file_path=file_path,
                )
                route = section.route or {}
                if last4 or route.get("via") == "account_map":
                    account_id = route.get("account_id")
        # Filename/manifest last4 hints must not change the established identity
        # of exports whose normalizer has always emitted an empty card ending.
        preserve_empty_ending = False
        if card_ending_hint and not account_id and any(not row.get("Card Ending") for row in normalized.rows):
            from ..institution_names import canonicalize

            existing = conn.execute(
                "SELECT institution_name FROM accounts WHERE COALESCE(card_ending, '') = ''"
            ).fetchall()
            preserve_empty_ending = any(
                canonicalize(str(row[0] or "")).casefold() == canonicalize(normalized.source_name).casefold()
                for row in existing
            )
        if account_id:
            _assert_account_exists(conn, account_id)
            account = conn.execute(
                "SELECT card_ending FROM accounts WHERE id = ?", (account_id,)
            ).fetchone()
            card_ending_hint = card_ending_hint or str(account[0] or "")
        for row in normalized.rows:
            row.setdefault("_raw_card_ending", row.get("Card Ending", ""))
            if card_ending_hint is not None and not (preserve_empty_ending and not row.get("Card Ending")):
                row["Card Ending"] = card_ending_hint
            if account_id:
                row["account_id"] = account_id
        report = import_normalized_rows(
            conn,
            normalized.rows,
            normalized.source_name,
            dry_run=not commit,
            file_path=file_path,
            auto_commit=auto_commit,
            rules_path=rules_path,
            **({"account_id": account_id} if account_id is not None else {}),
        )

        data = {
            "file": str(file_path),
            "institution": institution,
            "source_name": normalized.source_name,
            "account_id": account_id,
            "raw_row_count": normalized.raw_row_count,
            "skipped_row_count": normalized.skipped_row_count,
            **_import_outcome(
                commit=commit, new_rows=report.inserted, rows_read=len(normalized.rows),
                rules_applied=int((report.rule_effects or {}).get("count") or 0),
                saved=_card_money_lines(vars(report)), uncategorized_ids=report.uncategorized_ids,
            ),
            "rule_effects": report.rule_effects,
            **({"batch_ids": report.batch_ids} if commit else {}),
            "skipped_duplicates": report.skipped_duplicates,
            "errors": report.errors,
            "dry_run": not commit,
            "warnings": normalized.warnings,
        }
        if not commit:
            data["side_effects"] = build_preview_side_effects(cost_rows=0)

        cli_lines = [
            (
                f"file={file_path.name} institution={institution} rows={normalized.raw_row_count} "
                f"{count_key('inserted', saved=commit)}={report.inserted} "
                f"skipped_duplicates={report.skipped_duplicates} "
                f"errors={report.errors} dry_run={not commit}"
            )
        ]
        if normalized.warnings:
            cli_lines.append(f"Warnings ({len(normalized.warnings)}):")
            for warning in normalized.warnings:
                cli_lines.append(f"  - {warning}")
        cli_lines.extend(_rule_effect_lines(data, saved=commit))

        log_event(
            db_path,
            "import.csv_completed",
            properties={
                "row_count": int(normalized.raw_row_count),
                "account_type": _analytics_csv_account_type(normalized.rows),
            },
        )

        return {
            "data": data,
            "summary": {"total_transactions": report.inserted, "total_amount": 0},
            "cli_report": "\n".join(cli_lines),
        }
    except Exception as exc:
        log_event(db_path, "import.csv_completed", outcome="failed")
        capture_error(
            exc,
            source="import",
            endpoint=_import_endpoint_for_institution(institution, "csv"),
            db_path=db_path,
        )
        raise


def handle_ingest_statement(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    _validate_file_dir_args(args.file, args.dir)
    if args.dir and getattr(args, "expect_plan", None):
        raise ValueError("--expect-plan names one statement's preview; use it with --file")
    _validate_allow_mismatch(
        commit=bool(getattr(args, "commit", False)),
        allow_mismatch=bool(getattr(args, "allow_mismatch", False)),
        reason=getattr(args, "reason", None),
    )
    _assert_account_exists(conn, args.account_id)
    _stmt_routes_override = _parse_route_flags(getattr(args, "route", None))
    _stmt_account_map = _load_account_map_arg(getattr(args, "account_map", None))
    _stmt_sections_spec = getattr(args, "sections", None)

    backup_path: str | None = None
    if args.commit and args.replace:
        backup_path = str(backup_database(conn=conn))

    rules = load_rules(path=rules_path)
    backend = _resolve_backend(args, rules)
    extractor_config = _build_extractor_config(backend, args, rules, conn=conn)
    reconcile_policy = _resolve_reconcile_policy(rules)
    api_key = getattr(args, "api_key", None)
    ai_egress_mode = getattr(args, "ai_egress_mode", None)

    if args.dir:
        folder = Path(args.dir)
        if not folder.exists() or not folder.is_dir():
            raise FileNotFoundError(f"Directory not found: {folder}")

        files = sorted(path for path in folder.glob("*.pdf") if path.is_file())
        if not files:
            raise ValueError(f"No PDF files found in {folder}")

        inserted = 0
        skipped_duplicates = 0
        failures = 0
        total_input_tokens = 0
        total_output_tokens = 0
        total_elapsed_ms = 0
        reports: list[dict[str, Any]] = []

        for file_path in files:
            savepoint_active = False
            file_cost_before = get_preview_cost_rows()
            if args.commit:
                conn.execute("SAVEPOINT file_ingest")
                savepoint_active = True
            try:
                report = _process_statement_file(
                    conn,
                    file_path=file_path,
                    backend=backend,
                    extractor_config=extractor_config,
                    commit=args.commit,
                    replace_existing_hash=args.replace,
                    allow_partial=args.allow_partial,
                    require_reconciled=args.require_reconciled,
                    reconcile_policy=reconcile_policy,
                    institution_hint=args.institution,
                    card_ending_hint=args.card_ending,
                    account_id=args.account_id,
                    api_key=api_key,
                    ai_egress_mode=ai_egress_mode,
                    auto_commit=not args.commit,
                    rules_path=rules_path,
                    allow_mismatch=bool(getattr(args, "allow_mismatch", False)),
                    allow_mismatch_reason=getattr(args, "reason", None),
                    surface=str(getattr(args, "surface", "cli") or "cli"),
                    sections_spec=_stmt_sections_spec,
                    routes_override=_stmt_routes_override,
                    account_map=_stmt_account_map,
                    account_type=getattr(args, "account_type", None),
                    keep_not_in_statement=bool(getattr(args, "keep_not_in_statement", False)),
                )
                if savepoint_active:
                    conn.execute("RELEASE SAVEPOINT file_ingest")
                    savepoint_active = False
                file_data = dict(report.get("data", {}))
                reports.append(file_data)
                inserted += _new_rows(file_data)
                skipped_duplicates += int(file_data.get("skipped_duplicates", 0))
                total_input_tokens += int(file_data.get("input_tokens", 0))
                total_output_tokens += int(file_data.get("output_tokens", 0))
                total_elapsed_ms += int(file_data.get("elapsed_ms", 0))
            except Exception as exc:
                if savepoint_active:
                    conn.execute("ROLLBACK TO SAVEPOINT file_ingest")
                    conn.execute("RELEASE SAVEPOINT file_ingest")
                    logger.warning(
                        "Rolled back statement ingest savepoint file=%s error=%s",
                        file_path,
                        exc,
                    )
                failures += 1
                file_report: dict[str, Any] = {"file": str(file_path), "error": str(exc)}
                if isinstance(exc, FinanceCLIError):
                    file_report.update(error_code=exc.error_code, next_steps=exc.next_steps, context=exc.context)
                    file_report["next_commands"] = _statement_answer_commands(
                        args, file_path, backend, exc.error_code, exc.context
                    )
                if not args.commit:
                    err_cost_rows = max(0, get_preview_cost_rows() - file_cost_before)
                    if err_cost_rows > 0:
                        file_report["side_effects"] = build_preview_side_effects(cost_rows=err_cost_rows)
                reports.append(file_report)
        data: dict[str, Any] = {
            "reports": reports,
            "config_source": extractor_config.get("config_source"),
            "provider": extractor_config.get("provider"),
            "model": extractor_config.get("model"),
            **write_counts(saved=bool(args.commit), inserted=inserted),
            "skipped_duplicates": skipped_duplicates,
            "errors": failures,
            "total_input_tokens": total_input_tokens,
            "total_output_tokens": total_output_tokens,
            "total_elapsed_ms": total_elapsed_ms,
        }
        if not args.commit:
            data["side_effects"] = build_preview_side_effects(cost_rows=_preview_cost_rows(reports))
        if backup_path:
            data["backup_path"] = backup_path

        written = count_key("inserted", saved=bool(args.commit))
        cli_lines = [
            f"{written}={inserted} skipped_duplicates={skipped_duplicates} "
            f"errors={failures} files={len(files)} config_source={extractor_config.get('config_source')} "
            f"tokens=in:{total_input_tokens}/out:{total_output_tokens} elapsed={total_elapsed_ms}ms"
        ]
        for file_report in reports:
            file_name = Path(str(file_report.get("file", ""))).name
            if file_report.get("error"):
                cli_lines.append(f"  {file_name}: ERROR: {file_report['error']}")
                cli_lines.extend(f"    NEXT: {step}" for step in file_report.get("next_steps") or [])
                cli_lines.extend(f"    RUN:  {command}" for command in file_report.get("next_commands") or [])
                continue
            cli_lines.append(
                f"  {file_name}: {written}={_new_rows(file_report)} "
                f"skipped_duplicates={int(file_report.get('skipped_duplicates', 0))}"
                + (f"; {file_report['message']}" if file_report.get("message") else "")
            )
        result: dict[str, Any] = {
            "data": data,
            "summary": {"total_transactions": inserted, "total_amount": 0},
            "cli_report": "\n".join(cli_lines),
        }
        if failures:
            # A file that failed leaves the run unfinished (the rest still previewed or saved): exit nonzero with
            # the full report, as any partially failed batch does. The summary copy survives the MCP envelope.
            result["status"] = "partial_error"
            result["summary"]["status"] = "partial_error"
        return result

    file_path = Path(args.file)
    result = _process_statement_file(
        conn,
        file_path=file_path,
        backend=backend,
        extractor_config=extractor_config,
        commit=args.commit,
        replace_existing_hash=args.replace,
        allow_partial=args.allow_partial,
        require_reconciled=args.require_reconciled,
        reconcile_policy=reconcile_policy,
        institution_hint=args.institution,
        card_ending_hint=args.card_ending,
        account_id=args.account_id,
        api_key=api_key,
        ai_egress_mode=ai_egress_mode,
        rules_path=rules_path,
        allow_mismatch=bool(getattr(args, "allow_mismatch", False)),
        allow_mismatch_reason=getattr(args, "reason", None),
        surface=str(getattr(args, "surface", "cli") or "cli"),
        sections_spec=_stmt_sections_spec,
        routes_override=_stmt_routes_override,
        account_map=_stmt_account_map,
        account_type=getattr(args, "account_type", None),
        keep_not_in_statement=bool(getattr(args, "keep_not_in_statement", False)),
        expect_plan=getattr(args, "expect_plan", None),
    )
    if backup_path:
        data = dict(result.get("data") or {})
        data["backup_path"] = backup_path
        result["data"] = data
    data = result["data"]
    if data.get("config_source") is None:
        data["config_source"] = extractor_config.get("config_source")
    result["cli_report"] = _statement_cli_report(
        data,
        commit_command=(
            _statement_commit_command(args, file_path, backend, data["plan_hash"]) if data.get("plan_hash") else None
        ),
    )
    if data.get("preview_expired"):
        # The commit could not save: the data is a fresh preview, and the command fails with its next step.
        result["status"] = "not_saved"

    # Move file to processed/ on successful commit (skip for --replace, already-imported, and a commit whose
    # approved preview was gone, which ran as a preview again)
    if args.commit and not args.replace and file_path.exists():
        result_data = result.get("data") or {}
        already_imported = result_data.get("already_imported", False)
        saved = bool(result_data.get("saved")) and int(result_data.get("inserted", 0)) > 0
        if not already_imported and saved and result_data.get("routing_status") != "partial":
            destination = processed_path(file_path.parent, file_path)
            try:
                if destination != file_path:
                    destination.parent.mkdir(exist_ok=True)
                    if destination.exists():
                        raise FileExistsError(f"destination already exists: {destination}")
                    file_path.rename(destination)
            except OSError as exc:
                capture_error(
                    exc,
                    source="import",
                    endpoint="pdf",
                    db_path=_connected_main_db_path(conn),
                )
                logger.warning(
                    "Failed to move processed file source=%s destination=%s error=%s",
                    file_path,
                    destination,
                    exc,
                )

    return result


def validate_ingest_batch_paths(
    dir: str,
    account_map: str | list | None = None,
    run_record_out: str | None = None,
    *,
    validate_path,
) -> dict[str, Any]:
    """Apply the MCP upload boundary to every batch input/output path."""
    return {
        "dir": str(validate_path(dir)),
        "account_map": str(validate_path(account_map)) if isinstance(account_map, str) else account_map,
        "run_record_out": str(validate_path(run_record_out)) if run_record_out is not None else None,
    }


def _batch_files(folder: Path, recursive: bool) -> list[Path]:
    files: list[Path] = []
    for root, dirs, names in os.walk(folder, followlinks=False):
        dirs[:] = sorted(name for name in dirs if name != "processed")
        files.extend(
            Path(root) / name for name in names
            if Path(name).suffix.lower() in {".pdf", ".csv"} and (Path(root) / name).is_file()
        )
        if not recursive:
            break
    return sorted(files, key=lambda path: path.relative_to(folder).as_posix())


def _batch_run_sections(data: dict[str, Any], *, commit: bool, sections_spec: Any) -> list[dict[str, Any]]:
    reports = {item["section_index"]: item for item in data.get("section_reports", [])}
    sections = data.get("sections") or [{
        "index": 1, "section_key": None, "pages": [],
        "route": {"account_id": data.get("account_id"), "status": "routed" if data.get("account_id") else "unrouted"},
    }]
    selected = None
    if sections_spec and str(sections_spec).lower() not in {"auto", "all"}:
        selected = {
            int(part.strip().lstrip("sS"))
            for part in str(sections_spec).split(",") if part.strip()
        }
    result = []
    for section in sections:
        index = section["index"]
        report = reports.get(index)
        route = section.get("route") or {}
        status = route.get("status", "skipped")
        if selected is not None and index not in selected:
            status = "skipped"
        if report is not None:
            status = "imported" if commit else "routed"
        elif not data.get("sections") and commit and not data.get("error"):
            status = "imported"
        result.append({
            "index": index,
            "section_key": section.get("section_key"),
            "pages": section.get("pages", []),
            "account_id": (report or {}).get("account_id") or route.get("account_id") or (
                data.get("account_id") if len(sections) == 1 else None
            ),
            "status": "skipped" if data.get("error") else status,
            count_key("inserted", saved=commit): _new_rows(report or (data if len(sections) == 1 else {})),
            "tieout": (report or (data if len(sections) == 1 else {})).get("tieout"),
        })
    return result


def _same_file_again(file_path: Path, earlier: dict[str, Any], *, commit: bool) -> dict[str, Any]:
    """The result for a file with the same bytes as ``earlier`` in this batch: every row it holds is one the earlier
    file brought (a commit's already-imported answer for the second copy), so it adds nothing."""
    return {
        "file": str(file_path),
        "account_id": earlier.get("account_id"),
        "account": earlier.get("account"),
        "transaction_count": int(earlier.get("transaction_count") or 0),
        **_import_outcome(commit=commit, new_rows=0, rows_read=0),
        "skipped_duplicates": _new_rows(earlier) + int(earlier.get("skipped_duplicates") or 0),
        "uncategorized": 0,
        "dry_run": not commit,
        "input_tokens": 0,
        "output_tokens": 0,
        "elapsed_ms": 0,
        "warnings": [],
        "already_imported": True,
        "same_file_as": earlier["file"],
        "message": f"Same file as {Path(str(earlier['file'])).name} in this batch; its rows are counted there.",
    }


# A file a folder run could not import because it needs the user's answer: the option that carries it.
_ANSWER_OPTIONS = {"account_type_unknown": "--account-type", "institution_unknown": "--institution"}


def _answer_choices(error_code: str | None, context: Any) -> tuple[str, list[Any]]:
    """The option that answers the question a file raised and each possible answer; no answers for other errors.

    One answer per listed choice; a free-text answer is its placeholder.
    """
    option = _ANSWER_OPTIONS.get(str(error_code or ""))
    if option is None:
        return "", []
    context = context or {}
    choices = list(context.get("choices") or []) or [answer for answer in [context.get("answer_placeholder")] if answer]
    return option, choices


def _batch_rerun_commands(args, error_code: str | None, context: dict[str, Any] | None) -> list[str]:
    """The same ``ingest batch`` run, once per possible answer to the question a file raised."""
    option, choices = _answer_choices(error_code, context)
    if not choices:
        return []
    command = ["finance_cli", "ingest", "batch", "--dir", str(args.dir)]
    for flag, attribute in (
        ("--manifest", "manifest"), ("--backend", "backend"), ("--provider", "provider"),
        ("--model", "model"), ("--max-tokens", "max_tokens"), ("--institution", "institution"),
        ("--card-ending", "card_ending"), ("--sections", "sections"), ("--account-map", "account_map"),
        ("--account-id", "account_id"), ("--run-record-out", "run_record_out"),
    ):
        value = getattr(args, attribute, None)
        if value is not None:
            command += [flag, str(value)]
    for route in getattr(args, "route", None) or []:
        command += ["--route", str(route)]
    for flag, attribute in (
        ("--recursive", "recursive"), ("--allow-partial", "allow_partial"),
        ("--allow-mismatch", "allow_mismatch"), ("--require-reconciled", "require_reconciled"),
    ):
        if getattr(args, attribute, False):
            command.append(flag)
    if args.commit:
        command.append("--commit")
    if getattr(args, "reason", None):
        command += ["--reason", str(args.reason)]
    return [shlex.join([*command, option, str(choice)]) for choice in choices]


def handle_ingest_batch(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
) -> dict[str, Any]:
    folder = Path(args.dir)
    _validate_allow_mismatch(
        commit=bool(getattr(args, "commit", False)),
        allow_mismatch=bool(getattr(args, "allow_mismatch", False)),
        reason=getattr(args, "reason", None),
    )
    if not folder.exists() or not folder.is_dir():
        raise FileNotFoundError(f"Directory not found: {folder}")
    db_path = _connected_main_db_path(conn)

    files = _batch_files(folder, bool(getattr(args, "recursive", False)))
    pdf_files = [path for path in files if path.suffix.lower() == ".pdf"]
    csv_files = [path for path in files if path.suffix.lower() == ".csv"]
    if not files:
        raise ValueError(f"No PDF or CSV files found in {folder}")

    manifest_arg = getattr(args, "manifest", None)
    file_routes: dict[Path, tuple[str | None, str | None, str | None]] = {}
    if manifest_arg:
        manifest_routes = _load_manifest_routes(manifest_arg)
        for file_path in files:
            entry = manifest_routes.get(file_path.resolve())
            if entry is not None:
                file_routes[file_path] = _manifest_file_route(conn, args, entry)

    logger.info(
        "Starting ingest batch dir=%s total_files=%s pdf_files=%s csv_files=%s dry_run=%s",
        folder,
        len(files),
        len(pdf_files),
        len(csv_files),
        not args.commit,
    )

    inserted = 0
    skipped_duplicates = 0
    failures = 0
    total_input_tokens = 0
    total_output_tokens = 0
    total_elapsed_ms = 0
    reports: list[dict[str, Any]] = []
    processed_files: list[Path] = []
    move_error_files: list[dict[str, str]] = []
    backend_config: tuple[str, dict[str, Any]] | None = None
    reconcile_policy = _DEFAULT_RECONCILE_POLICY
    api_key = getattr(args, "api_key", None)
    ai_egress_mode = getattr(args, "ai_egress_mode", None)
    _batch_routes_override = _parse_route_flags(getattr(args, "route", None))
    _batch_account_map = _load_account_map_arg(getattr(args, "account_map", None))
    _batch_sections_spec = getattr(args, "sections", None)
    run_record: dict[str, Any] = {
        "run_id": str(uuid4()),
        "dry_run": not args.commit,
        "args": {
            key: getattr(args, key, None) for key in (
                "dir", "commit", "recursive", "account_map", "require_reconciled",
                "sections", "route", "institution", "card_ending", "account_id",
                "backend", "provider", "model", "allow_partial", "allow_mismatch",
                "reason", "manifest", "run_record_out",
            )
        },
        "files": [],
    }
    has_artifacts = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'agent_artifacts'"
    ).fetchone() is not None
    run_files: dict[Path, dict[str, Any]] = {}
    # A file whose bytes an earlier file of this run carried is that statement again: by the time a commit
    # reaches it, the earlier file's rows are in the ledger and it adds nothing. A preview counts it the same.
    reports_by_hash: dict[str, dict[str, Any]] = {}

    for file_path in files:
        sha256 = _sha256_file_path(file_path)
        artifact = conn.execute(
            "SELECT id FROM agent_artifacts WHERE sha256 = ? ORDER BY id LIMIT 1", (sha256,)
        ).fetchone() if has_artifacts else None
        run_file = {
            "path": file_path.relative_to(folder).as_posix(),
            "sha256": sha256,
            "artifact_id": str(artifact[0]) if artifact else None,
            "kind": file_path.suffix.lower()[1:],
            "sections": [],
            "moved_to": None,
        }
        run_record["files"].append(run_file)
        run_files[file_path] = run_file
        twin = reports_by_hash.get(sha256)
        if twin is not None:
            file_data = _same_file_again(file_path, twin, commit=bool(args.commit))
            run_file["sections"] = _batch_run_sections(file_data, commit=args.commit, sections_spec=None)
            reports.append(file_data)
            skipped_duplicates += int(file_data["skipped_duplicates"])
            if twin.get("routing_status") != "partial":
                processed_files.append(file_path)
            continue
        savepoint_active = False
        file_cost_before = get_preview_cost_rows()
        if args.commit:
            conn.execute("SAVEPOINT file_ingest")
            savepoint_active = True
        try:
            logger.info("Processing ingest batch file=%s extension=%s", file_path, file_path.suffix.lower())
            institution_hint, card_ending_hint, account_id = file_routes.get(
                file_path,
                (
                    getattr(args, "institution", None),
                    getattr(args, "card_ending", None),
                    getattr(args, "account_id", None),
                ),
            )
            if file_path.suffix.lower() == ".pdf":
                if backend_config is None:
                    rules = load_rules(path=rules_path)
                    backend = _resolve_backend(args, rules)
                    config = _build_extractor_config(backend, args, rules, conn=conn)
                    reconcile_policy = _resolve_reconcile_policy(rules)
                    backend_config = (backend, config)

                report = _process_statement_file(
                    conn,
                    file_path=file_path,
                    backend=backend_config[0],
                    extractor_config=backend_config[1],
                    commit=args.commit,
                    replace_existing_hash=False,
                    allow_partial=args.allow_partial,
                    require_reconciled=bool(getattr(args, "require_reconciled", False)),
                    reconcile_policy=reconcile_policy,
                    institution_hint=institution_hint,
                    card_ending_hint=card_ending_hint,
                    account_id=account_id,
                    account_id_is_file_hint=file_path in file_routes and not getattr(args, "account_id", None),
                    api_key=api_key,
                    ai_egress_mode=ai_egress_mode,
                    auto_commit=not args.commit,
                    rules_path=rules_path,
                    allow_mismatch=bool(getattr(args, "allow_mismatch", False)),
                    allow_mismatch_reason=getattr(args, "reason", None),
                    surface=str(getattr(args, "surface", "cli") or "cli"),
                    sections_spec=_batch_sections_spec,
                    routes_override=_batch_routes_override,
                    account_map=_batch_account_map,
                    account_type=getattr(args, "account_type", None),
                )
            elif file_path.suffix.lower() == ".csv":
                if file_path not in file_routes:
                    institution_hint = card_ending_hint = account_id = None
                report = _process_csv_file(
                    conn,
                    file_path=file_path,
                    commit=args.commit,
                    institution_hint=institution_hint,
                    account_id=account_id,
                    card_ending_hint=card_ending_hint,
                    auto_commit=not args.commit,
                    rules_path=rules_path,
                    route_accounts=True,
                    account_map=_batch_account_map,
                )
            else:
                if savepoint_active:
                    conn.execute("RELEASE SAVEPOINT file_ingest")
                continue

            if savepoint_active:
                conn.execute("RELEASE SAVEPOINT file_ingest")
                savepoint_active = False
            file_data = dict(report.get("data", {}))
            if file_path.suffix.lower() == ".csv":
                file_data.setdefault("account_id", account_id)
            run_file["sections"] = _batch_run_sections(
                file_data, commit=args.commit, sections_spec=_batch_sections_spec if file_path.suffix.lower() == ".pdf" else None,
            )
            reports.append(file_data)
            reports_by_hash[sha256] = file_data
            inserted += _new_rows(file_data)
            skipped_duplicates += int(file_data.get("skipped_duplicates", 0))
            total_input_tokens += int(file_data.get("input_tokens", 0))
            total_output_tokens += int(file_data.get("output_tokens", 0))
            total_elapsed_ms += int(file_data.get("elapsed_ms", 0))
            if file_data.get("routing_status") != "partial":
                processed_files.append(file_path)
        except Exception as exc:
            if savepoint_active:
                conn.execute("ROLLBACK TO SAVEPOINT file_ingest")
                conn.execute("RELEASE SAVEPOINT file_ingest")
                logger.warning("Rolled back ingest batch savepoint file=%s error=%s", file_path, exc)
            capture_error(
                exc,
                source="import",
                endpoint=_import_endpoint_for_file(file_path),
                db_path=db_path,
            )
            failures += 1
            logger.warning("Ingest batch file failed file=%s error=%s", file_path, exc)
            file_report: dict[str, Any] = {"file": str(file_path), "error": str(exc)}
            if isinstance(exc, FinanceCLIError):
                file_report.update(error_code=exc.error_code, next_steps=exc.next_steps, context=exc.context)
                file_report["next_commands"] = _batch_rerun_commands(args, exc.error_code, exc.context)
            if not args.commit:
                err_cost_rows = max(0, get_preview_cost_rows() - file_cost_before)
                if err_cost_rows > 0:
                    file_report["side_effects"] = build_preview_side_effects(cost_rows=err_cost_rows)
            reports.append(file_report)
            run_file["sections"] = _batch_run_sections(file_report, commit=False, sections_spec=None)
    if args.commit and processed_files:
        for fp in processed_files:
            destination = processed_path(folder, fp)
            if destination == fp:
                continue
            try:
                destination.parent.mkdir(parents=True, exist_ok=True)
                if destination.exists():
                    raise FileExistsError(f"destination already exists: {destination}")
                fp.rename(destination)
                run_files[fp]["moved_to"] = destination.relative_to(folder).as_posix()
            except OSError as exc:
                capture_error(
                    exc,
                    source="import",
                    endpoint=_import_endpoint_for_file(fp),
                    db_path=db_path,
                )
                logger.warning(
                    "Failed to move processed ingest file source=%s destination=%s error=%s",
                    fp,
                    destination,
                    exc,
                )
                move_error_files.append({"file": str(fp), "error": str(exc)})

    move_errors = len(move_error_files)
    run_record_out = getattr(args, "run_record_out", None)
    run_record_path = Path(run_record_out).expanduser() if run_record_out else folder / "ingest_run.json"
    run_record_error = None
    if args.commit or run_record_out:
        try:
            run_record_path.parent.mkdir(parents=True, exist_ok=True)
            run_record_path.write_text(json.dumps(run_record, indent=2, ensure_ascii=True) + "\n", encoding="utf-8")
        except OSError as exc:
            run_record_error = str(exc)
            logger.warning("Failed to write ingest run record path=%s error=%s", run_record_path, exc)

    _batch_config = backend_config[1] if backend_config is not None else {}
    cli_lines = [
        (
            f"{count_key('inserted', saved=bool(args.commit))}={inserted} skipped_duplicates={skipped_duplicates} "
            f"errors={failures} ingest_errors={failures} move_errors={move_errors} "
            f"files={len(files)} dry_run={not args.commit} config_source={_batch_config.get('config_source')} "
            f"tokens=in:{total_input_tokens}/out:{total_output_tokens} elapsed={total_elapsed_ms}ms"
        )
    ]
    for report in reports:
        file_name = Path(str(report.get("file", ""))).name
        if report.get("error"):
            cli_lines.append(f"  {file_name}: ERROR: {report['error']}")
            for step in report.get("next_steps") or []:
                cli_lines.append(f"    NEXT: {step}")
            for command in report.get("next_commands") or []:
                cli_lines.append(f"    RUN:  {command}")
            continue
        cli_lines.append(
            (
                f"  {file_name}: {count_key('inserted', saved=bool(args.commit))}={_new_rows(report)} "
                f"skipped_duplicates={int(report.get('skipped_duplicates', 0))} "
                f"errors={int(report.get('errors', 0))} "
                f"tokens=in:{int(report.get('input_tokens', 0))}/out:{int(report.get('output_tokens', 0))} "
                f"elapsed={int(report.get('elapsed_ms', 0))}ms"
            )
        )
        for warning in report.get("warnings") or []:
            cli_lines.append(f"    WARNING: {warning}")
        if report.get("same_file_as"):
            cli_lines.append(f"    {report['message']}")
    for move_error in move_error_files:
        move_name = Path(move_error["file"]).name
        cli_lines.append(f"  {move_name}: MOVE_ERROR: {move_error['error']}")
    if run_record_error is not None:
        cli_lines.append(f"WARNING: Failed to write ingest run record {run_record_path}: {run_record_error}")

    batch_status = "partial" if failures or any(report.get("routing_status") == "partial" for report in reports) else "complete"
    summary: dict[str, Any] = {"total_transactions": inserted, "total_amount": 0}
    result: dict[str, Any] = {
        "data": {
            "run_id": run_record["run_id"],
            "run_record_out": str(run_record_path) if (args.commit or run_record_out) and run_record_error is None else None,
            **({"run_record_error": run_record_error} if run_record_error is not None else {}),
            "status": batch_status,
            "reports": reports,
            "config_source": _batch_config.get("config_source"),
            "provider": _batch_config.get("provider"),
            "model": _batch_config.get("model"),
            **write_counts(saved=bool(args.commit), inserted=inserted),
            "skipped_duplicates": skipped_duplicates,
            "errors": failures,
            "ingest_errors": failures,
            "move_errors": move_errors,
            "move_error_files": move_error_files,
            "files": len(files),
            "dry_run": not args.commit,
            "total_input_tokens": total_input_tokens,
            "total_output_tokens": total_output_tokens,
            "total_elapsed_ms": total_elapsed_ms,
            **({"side_effects": build_preview_side_effects(cost_rows=_preview_cost_rows(reports))} if not args.commit else {}),
        },
        "summary": summary,
        "cli_report": "\n".join(cli_lines),
    }
    if any(report.get("next_commands") for report in reports):
        # A file waiting on the user's answer leaves the run unfinished: exit nonzero, keeping the
        # full report (other failures stay a "partial" data status). The summary copy survives
        # the MCP result envelope.
        result["status"] = "partial_error"
        summary["status"] = "partial_error"
    return result


def handle_ingest_csv(
    args,
    conn: sqlite3.Connection,
    rules_path: Path | None = None,
    *,
    reader: Any = None,
) -> dict[str, Any]:
    """Import (``args.commit``) or preview a CSV read by the format ``args.institution``.

    ``reader``: the rows a staged reader read from this file (a ``NormalizeResult``), for the teach-and-import step
    (``statement_normalizer_import``), which previews and imports a format the user has not activated yet.
    """
    file_path = Path(args.file)
    if not file_path.exists():
        raise FileNotFoundError(f"CSV not found: {file_path}")
    db_path = _connected_main_db_path(conn)
    # A commit that presents its preview's plan hash (chat binds the approved card this way) runs in a savepoint and
    # saves only while it is exactly that preview (`_csv_plan_hash`); else nothing is saved and the user is told why.
    expect_plan = getattr(args, "expect_plan", None) if args.commit else None
    try:
        normalized = reader if reader is not None else normalize_csv(file_path, args.institution)
        if expect_plan:
            conn.execute("SAVEPOINT csv_import")
        try:
            report = import_normalized_rows(
                conn,
                normalized.rows,
                normalized.source_name,
                dry_run=not args.commit,
                file_path=file_path,
                auto_commit=not expect_plan,
                rules_path=rules_path,
            )
            plan_hash = _csv_plan_hash(file_path, args.institution, report)
            if expect_plan and plan_hash != expect_plan:
                raise ValidationError(_csv_preview_changed(expect_plan, plan_hash), error_code="plan_mismatch")
        except Exception:
            if expect_plan:
                conn.execute("ROLLBACK TO SAVEPOINT csv_import")
                conn.execute("RELEASE SAVEPOINT csv_import")
            raise
        if expect_plan:
            conn.execute("RELEASE SAVEPOINT csv_import")
            conn.commit()

        data = {
            "file": str(file_path),
            "institution": args.institution,
            "source_name": normalized.source_name,
            "raw_row_count": normalized.raw_row_count,
            "skipped_row_count": normalized.skipped_row_count,
            **_import_outcome(
                commit=args.commit, new_rows=report.inserted, rows_read=len(normalized.rows),
                rules_applied=int((report.rule_effects or {}).get("count") or 0),
                saved=_card_money_lines(vars(report)), uncategorized_ids=report.uncategorized_ids,
            ),
            "rule_effects": report.rule_effects,
            **({"batch_ids": report.batch_ids} if args.commit else {}),
            "skipped_duplicates": report.skipped_duplicates,
            "errors": report.errors,
            "accounts": report.accounts,
            "uncategorized": report.uncategorized,
            "uncategorized_ids": report.uncategorized_ids,
            "dry_run": not args.commit,
            "warnings": normalized.warnings,
        }
        if args.commit:
            # This same file was imported before: the repeat added nothing twice.
            data["already_imported"] = report.imported_at is not None
            data["imported_at"] = report.imported_at
        else:
            data["side_effects"] = build_preview_side_effects()
            data["preview_rows"] = report.preview_rows
            data["plan_hash"] = plan_hash
            dates = [normalize_date(row["Date"]) for row in normalized.rows if row.get("Date")]
            data["date_range"] = {"min": min(dates) if dates else None, "max": max(dates) if dates else None}
            entry = get_normalizer_loader().get_entry(normalize_registry_key(args.institution))
            first_taught_import = (
                entry is not None
                and entry.tier == USER_TIER
                and conn.execute(
                    "SELECT 1 FROM import_batches WHERE source_type = 'csv' AND bank_parser = ? LIMIT 1",
                    (normalized.source_name,),
                ).fetchone()
                is None
            )
            if first_taught_import:
                # A format the user taught says, before its first import, what its rows mean for the user to confirm.
                with file_path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
                    checked = meaning_check(fh.readlines(), normalized.rows)
                data["reads_as"] = reads_as(normalized.rows, unverified=checked["unverified"])
            card = _approval_card(
                accounts=report.accounts,
                preview_rows=report.preview_rows,
                rule_effects=report.rule_effects,
                would_insert=report.inserted,
                skipped_duplicates=report.skipped_duplicates,
                uncategorized=report.uncategorized,
                totals=None,
                money=_card_money_lines(vars(report)),
            )
            if card is not None:
                data["approval_card"] = card

        cli_lines = [
            (
                f"file={file_path.name} institution={args.institution} rows={normalized.raw_row_count} "
                f"{count_key('inserted', saved=bool(args.commit))}={report.inserted} "
                f"skipped_duplicates={report.skipped_duplicates} "
                f"errors={report.errors} dry_run={not args.commit}"
            )
        ]
        if normalized.warnings:
            cli_lines.append(f"Warnings ({len(normalized.warnings)}):")
            for warning in normalized.warnings:
                cli_lines.append(f"  - {warning}")
        cli_lines.extend(_rule_effect_lines(data, saved=bool(args.commit)))
        if not args.commit:
            cli_lines.append(f"Plan: {plan_hash} (commit exactly this preview with --commit --expect-plan {plan_hash})")
        hint = ai_categorize_hint(report.uncategorized_ids) if args.commit else None
        if hint:
            cli_lines.append(f"Needs a category: {report.uncategorized} of the new transactions")
            cli_lines.append(hint)

        log_event(
            db_path,
            "import.csv_completed",
            properties={
                "row_count": int(normalized.raw_row_count),
                "account_type": _analytics_csv_account_type(normalized.rows),
            },
        )

        return {
            "data": data,
            "summary": {"total_transactions": report.inserted, "total_amount": 0},
            "cli_report": "\n".join(cli_lines),
        }
    except Exception as exc:
        log_event(db_path, "import.csv_completed", outcome="failed")
        capture_error(
            exc,
            source="import",
            endpoint=normalize_registry_key(args.institution),
            db_path=db_path,
        )
        raise


def _with_not_included(line: str, findings: list[dict[str, str]], next_command: str | None = None) -> str:
    return "\n".join(part for part in (line, not_included_report(findings, next_command)) if part)


def handle_ingest_manifest_scan(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    from ..ingest_manifest import scan_command, scan_manifest

    manifest = scan_manifest(
        args.dir, year=args.year, conn=conn, method=getattr(args, "method", "manual_upload")
    )
    entries = len(manifest.get("entries", []))
    return {
        "data": manifest,
        "summary": {"entries": entries, "not_included": len(manifest["not_included"])},
        "cli_report": _with_not_included(
            f"Scanned acquisition manifest: entries={entries}", manifest["not_included"],
            scan_command(args.dir, args.year),
        ),
    }


def handle_ingest_manifest_verify(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    from ..ingest_manifest import scan_command, verification_error, verify_manifest

    report = verify_manifest(args.dir, year=getattr(args, "year", None), conn=conn)
    if not report.get("ok"):
        raise verification_error(args.dir, report)
    lines = ["Acquisition manifest verified"]
    lines.extend(f"Warning: {warning}" for warning in report["warnings"])
    lines.extend(
        f"- missing {key}: {', '.join(periods)}" for key, periods in sorted(report["missing_periods"].items())
    )
    for key, unknown in sorted(report["coverage_unknown"].items()):
        lines.append(f"- months not known yet for {key}: {unknown['reason']}")
        lines.extend(f"  Next: {command}" for command in unknown["next"])
    return {
        "data": report,
        "summary": {"ok": True, "not_included": len(report["not_included"])},
        "cli_report": _with_not_included(
            "\n".join(lines), report["not_included"], scan_command(args.dir, report.get("year"))
        ),
    }


def _sync_evidence_report(result: dict[str, Any], args) -> str:
    """CLI form of ``ingest manifest sync-evidence``: what is recorded, every entry no source takes, and the next step."""
    from ..ingest_manifest import scan_command

    results = result["results"]
    new = sum(1 for row in results if row.get("evidence_id"))
    if result.get("dry_run"):
        head = f"Manifest evidence for TY{args.year} (preview; nothing saved): {new} new, {len(results) - new} already recorded"
    elif result.get("batch_id"):
        head = f"Recorded manifest evidence for TY{args.year} in batch {result['batch_id']}: {new} new, {len(results) - new} already recorded"
    else:
        head = f"Nothing new to record for TY{args.year}: {len(results)} already recorded"
    lines = [head]
    for row in results:
        status = "new" if row.get("evidence_id") else ("already reconciled; kept" if row["state"] == "reconciled" else "already recorded")
        lines.append(f"- {row.get('file') or 'manifest verdict'} -> {row['institution']} {row['period']}: {row['state']} ({status})")
    unmatched = result["unmatched"]
    if unmatched:
        lines.append(f"NOT MATCHED: {len(unmatched)} manifest entr{'y has' if len(unmatched) == 1 else 'ies have'} no tax source/account; nothing is recorded for {'it' if len(unmatched) == 1 else 'them'}")
        for finding in unmatched:
            account = finding["account_last4"] or "none"
            lines.append(
                f"- {finding['file'] or finding['verdict']} ({finding['institution_key']} {account}, {finding['period']}): {finding['reason']}"
            )
            lines.extend(f"  Run: {command}" for command in finding["next"])
        lines.append(f"  Then preview again: finance_cli ingest manifest sync-evidence --dir {shlex.quote(str(args.dir))} --year {args.year}")
    outside = result["outside_year"]
    if outside:
        lines.append(
            f"OUTSIDE TY{args.year}: {len(outside)} manifest entr{'y is' if len(outside) == 1 else 'ies are'} for another "
            f"tax year; nothing is recorded for {'it' if len(outside) == 1 else 'them'} in TY{args.year}"
        )
        lines.extend(
            f"- {item['file'] or item['verdict']} ({item['institution_key']}, {item['period']})" for item in outside
        )
    lines.extend(f"Warning: {warning}" for warning in result["warnings"])
    report = _with_not_included("\n".join(lines), result["not_included"], scan_command(args.dir, args.year))
    if result.get("dry_run") and result.get("would_change"):
        report += f"\nNothing is saved yet. To record it run: {result['next']}"
    elif not result.get("dry_run") and result.get("next"):
        report += f"\nNext: {result['next']}"
    return report


def handle_ingest_manifest_sync_evidence(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    from ..ingest_manifest import sync_manifest_evidence

    result = sync_manifest_evidence(
        conn,
        dir_path=args.dir,
        year=args.year,
        commit=bool(getattr(args, "commit", False)),
        reason=getattr(args, "reason", None),
        expect_plan=getattr(args, "expect_plan", None),
    )
    return {
        "data": result,
        "summary": {
            "would_change": result.get("would_change", 0),
            "unmatched": len(result["unmatched"]),
            "not_included": len(result["not_included"]),
        },
        "cli_report": _sync_evidence_report(result, args),
    }


def handle_ingest_sections(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    file_arg = getattr(args, "file", None)
    if not file_arg or not str(file_arg).strip():
        raise ValueError("--file is required")
    file_path = Path(str(file_arg))
    if not file_path.exists():
        raise FileNotFoundError(f"PDF statement not found: {file_path}")
    pages_text = extract_pdf_pages_text(file_path)
    sections = detect_sections(pages_text, conn=conn)
    route_sections(conn, sections, file_path=file_path)
    section_dicts = [s.to_dict() for s in sections]
    data: dict[str, Any] = {
        "file": str(file_path),
        "sha256": _sha256_file_path(file_path),
        "pages": len(pages_text),
        "sections": section_dicts,
    }
    split_to = getattr(args, "split_to", None)
    if split_to is not None:
        data["split_files"] = split_section_pdfs(file_path, sections, Path(split_to))
    lines = [
        f"section {s['index']}: kind={s['kind']} last4={s['last4']} pages={s['pages']} "
        f"ledger_rows={s['ledger_rows_estimate']} route={(s['route'] or {}).get('status')}"
        for s in section_dicts
    ]
    return {
        "data": data,
        "summary": {"total_sections": len(section_dicts)},
        "cli_report": "\n".join(lines),
    }


def handle_ingest_routes_add(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    from ..ledger_guard import LedgerPlan, commit_plan, preview_plan

    commit = bool(getattr(args, "commit", False))
    reason = getattr(args, "reason", None)
    if commit and not (reason and str(reason).strip()):
        raise ValueError("--commit requires --reason (reason is required for ledger commit)")
    routes = _load_account_map_arg(args.account_map)
    for route in routes or []:
        _assert_account_exists(conn, route["account_id"])
    key = "ingest_routes"
    row = conn.execute("SELECT key, value FROM settings WHERE key = ?", (key,)).fetchone()
    old_row = {"key": row[0], "value": row[1]} if row is not None else None
    existing = _load_account_map_arg(json.loads(row[1])) if row is not None else []
    entries = list(existing or [])
    for route in routes or []:
        if route not in entries:
            entries.append(route)
    new_row = {"key": key, "value": json.dumps(entries, sort_keys=True)}
    plan = LedgerPlan(
        op="ingest.routes.add", selector={"key": key, "routes": routes}, reason=reason,
        rows=[("settings", key, old_row, new_row)] if old_row != new_row else [],
    )
    extra = {"settings_key": key, "routes": entries}
    if commit:
        result = commit_plan(conn, plan, expect_plan=getattr(args, "expect_plan", None), extra=extra)
    else:
        next_command = (
            f"finance_cli ingest routes add --account-map {shlex.quote(str(args.account_map))} "
            f'--commit --reason "..." --expect-plan {plan.hash}'
        )
        result = preview_plan(plan, next_command=next_command, extra=extra)
    return {
        "data": result, "summary": {"would_change": result["would_change"]},
        "cli_report": f"ingest.routes.add dry_run={result['dry_run']} plan_hash={result['plan_hash']} batch_id={result['batch_id']}",
    }


def handle_ingest_sections_patterns_add(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    commit = bool(getattr(args, "commit", False))
    reason = getattr(args, "reason", None)
    if commit and not (reason and str(reason).strip()):
        raise ValueError("--commit requires --reason (reason is required for ledger commit)")
    result = add_section_pattern(
        conn,
        kind=str(getattr(args, "kind", "") or ""),
        pattern=str(getattr(args, "pattern", "") or ""),
        commit=commit,
        reason=str(reason) if reason else None,
        expect_plan=getattr(args, "expect_plan", None),
    )
    cli_report = (
        f"ingest.sections.patterns.add kind={result.get('kind')} pattern={result.get('pattern')} "
        f"dry_run={result.get('dry_run')} plan_hash={result.get('plan_hash')} batch_id={result.get('batch_id')}"
    )
    return {"data": result, "summary": {"would_change": result.get("would_change", 0)}, "cli_report": cli_report}


def handle_ingest_labels_add(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    commit = bool(getattr(args, "commit", False))
    reason = getattr(args, "reason", None)
    if commit and not (reason and str(reason).strip()):
        raise ValueError("--commit requires --reason (reason is required for ledger commit)")
    result = add_summary_label(
        conn,
        figure=str(getattr(args, "figure", "") or ""),
        label=str(getattr(args, "label", "") or ""),
        commit=commit,
        reason=str(reason) if reason else None,
        expect_plan=getattr(args, "expect_plan", None),
    )
    cli_report = (
        f"ingest.labels.add figure={result.get('figure')} label={result.get('label')} "
        f"dry_run={result.get('dry_run')} plan_hash={result.get('plan_hash')} batch_id={result.get('batch_id')}"
    )
    return {"data": result, "summary": {"would_change": result.get("would_change", 0)}, "cli_report": cli_report}


def handle_ingest_models_list(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    from ..ai_model_catalog import list_catalog_models

    provider = str(getattr(args, "provider", "") or "").strip().lower() or None
    models = list_catalog_models(conn=conn, provider=provider)
    lines = [
        f"{m['provider']} {m['prefix']} source={m['source']} pricing_verified={m['pricing_verified']} "
        f"unpriced={m['unpriced']} omit={','.join(m['omit']) or '-'} max_tokens_param={m['max_tokens_param']}"
        for m in models
    ]
    return {
        "data": {"models": models, "count": len(models)},
        "summary": {"total_models": len(models)},
        "cli_report": "\n".join(lines),
    }


def handle_ingest_models_show(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    from ..ai_model_catalog import resolve_model_entry

    provider = str(getattr(args, "provider", "") or "").strip().lower()
    model = str(getattr(args, "model", None) or getattr(args, "model_arg", None) or "").strip()
    if not provider:
        raise ValueError("--provider is required")
    if not model:
        raise ValueError("--model is required")
    entry = resolve_model_entry(provider, model, conn=conn)
    data = entry.to_dict()
    cli_report = (
        f"{entry.provider} {entry.model} prefix={entry.matched_prefix} source={entry.source} "
        f"pricing_verified={entry.pricing_verified} unpriced={entry.unpriced} "
        f"omit={','.join(entry.omit_params) or '-'} max_tokens_param={entry.max_tokens_param}"
    )
    return {"data": data, "summary": {}, "cli_report": cli_report}


def handle_ingest_models_add(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    from ..ai_model_catalog import add_model_overlay

    provider = str(getattr(args, "provider", "") or "").strip().lower()
    prefix = str(getattr(args, "prefix", "") or "").strip()
    if not provider:
        raise ValueError("--provider is required")
    if not prefix:
        raise ValueError("--prefix is required")
    commit = bool(getattr(args, "commit", False))
    reason = getattr(args, "reason", None)
    if commit and not (reason and str(reason).strip()):
        raise ValueError("--commit requires --reason (reason is required for ledger commit)")
    entry: dict[str, Any] = {"provider": provider, "prefix": prefix}
    omit = getattr(args, "omit", None)
    if omit:
        entry["omit"] = list(omit)
    if getattr(args, "max_tokens_param", None):
        entry["max_tokens_param"] = str(args.max_tokens_param)
    if getattr(args, "tier", None):
        entry["tier"] = str(args.tier)
    pricing_fields = (
        ("input_usd6", "in"),
        ("output_usd6", "out"),
        ("cache_write_usd6", "cache_w"),
        ("cache_read_usd6", "cache_r"),
    )
    if any(getattr(args, attr, None) is not None for attr, _k in pricing_fields):
        entry["pricing"] = {
            key: int(getattr(args, attr) or 0) for attr, key in pricing_fields
        }
    if getattr(args, "pricing_source", None) is not None:
        entry["pricing_source"] = str(args.pricing_source)
    elif "pricing" in entry:
        entry["pricing_source"] = None
    if getattr(args, "verified_on", None) is not None:
        entry["verified_on"] = str(args.verified_on)
    result = add_model_overlay(
        conn,
        entry,
        commit=commit,
        reason=str(reason) if reason else None,
        expect_plan=getattr(args, "expect_plan", None),
    )
    cli_report = (
        f"ingest.models.add provider={provider} prefix={prefix} dry_run={result.get('dry_run')} "
        f"plan_hash={result.get('plan_hash')} batch_id={result.get('batch_id')}"
    )
    return {"data": result, "summary": {"would_change": result.get("would_change", 0)}, "cli_report": cli_report}


def handle_ingest_eval(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    from ..ingest_eval import run_ingest_eval

    rules = load_rules(path=rules_path)
    ai_parser = rules.ai_parser if isinstance(rules.ai_parser, dict) else {}
    db_path = _connected_main_db_path(conn)
    cost_rows_before = int(conn.execute(
        "SELECT COUNT(*) FROM cost_ledger WHERE operation = 'ingest_eval'"
    ).fetchone()[0])
    report = run_ingest_eval(
        getattr(args, "files", None),
        getattr(args, "models", None),
        control=getattr(args, "control", None),
        out=getattr(args, "out", None),
        min_files=getattr(args, "min_files", None),
        db_path=db_path,
        conn=conn,
        rules=rules,
        ai_parser=ai_parser,
    )
    data: dict[str, Any] = dict(report)
    cost_rows_after = int(conn.execute(
        "SELECT COUNT(*) FROM cost_ledger WHERE operation = 'ingest_eval'"
    ).fetchone()[0])
    delta_cost_rows = max(0, cost_rows_after - cost_rows_before)
    data["side_effects"] = build_preview_side_effects(cost_rows=delta_cost_rows)
    rec = report.get("recommendation") or {}
    winner = rec.get("winner") or {}
    cli_lines = [
        f"ingest.eval files={report.get('files_evaluated')} models={len(report.get('models') or [])} "
        f"recommendation={rec.get('status')} winner={winner.get('provider')}:{winner.get('model')} "
        f"reason={rec.get('reason')}"
    ]
    for summary in report.get("models_summary") or []:
        cli_lines.append(
            f"model={summary.get('provider')}:{summary.get('model')} files={summary.get('files_evaluated')} "
            f"tied={summary.get('files_tied')} tieout_pass_rate={summary.get('tieout_pass_rate')} "
            f"exact_match_files={summary.get('exact_match_files')} rows={summary.get('total_rows')} "
            f"cost_usd6={summary.get('total_cost_usd6')} elapsed_ms={summary.get('total_elapsed_ms')}"
        )
    for entry in report.get("evaluations") or []:
        cli_lines.append(
            f"file={entry.get('file')} model={entry.get('provider')}:{entry.get('model')} institution={entry.get('institution')} "
            f"rows={entry.get('rows')} net_cents={entry.get('net_cents')} tieout={entry.get('tieout_status')} "
            f"exact_match={(entry.get('multiset_diff') or {}).get('exact_match')} cost_usd6={entry.get('cost_usd6')}"
        )
    return {
        "data": data,
        "summary": {
            "files_evaluated": report.get("files_evaluated", 0),
            "total_transactions": 0,
            "recommendation_status": rec.get("status"),
        },
        "cli_report": "\n".join(cli_lines),
    }


def run_ingest_tieout(args, conn: sqlite3.Connection) -> dict[str, Any]:
    """Recompute statement arithmetic; optionally append validated source evidence."""
    from ..ledger_guard import STALE_PLAN, LedgerPlan, commit_plan, preview_plan
    from ..statement_totals import compute_statement_tieout
    from ..tax_sources import mark_source_evidence

    commit = bool(getattr(args, "commit", False))
    record = bool(getattr(args, "record_evidence", False))
    reason = str(getattr(args, "reason", None) or "").strip() or None
    if commit and not record:
        raise ValueError("--commit requires --record-evidence")
    if commit and not reason:
        raise ValueError("--commit requires --reason")
    report = compute_statement_tieout(
        conn, year=int(args.year), account_id=getattr(args, "account_id", None),
        batch_id=getattr(args, "batch_id", None),
    )
    data = report["data"]
    if record:
        rows = []
        evidence_results = []
        planned_cells = set()
        linked_accounts = {}
        for statement in data["statements"]:
            if statement["status"] != "matched":
                continue
            batch = conn.execute(
                "SELECT file_hash_sha256 FROM import_batches WHERE id=?",
                (statement["batch_id"],),
            ).fetchone()
            period = str(statement["period"] or "").split("..")[-1][:7]
            if not period:
                continue
            evidence_rows = conn.execute(
                """SELECT e.* FROM tax_source_evidence e
                   JOIN tax_sources s ON s.id=e.source_id
                   WHERE s.tax_year=? AND e.period=? AND e.evidence_kind='statement_month'
                     AND e.supersedes_id IS NULL
                     AND (e.account_id=? OR (e.account_id IS NULL AND EXISTS (
                         SELECT 1 FROM tax_source_accounts a
                          WHERE a.source_id=e.source_id AND a.account_id=?)))
                     AND (e.artifact_sha256 IS NULL OR e.artifact_sha256=?)
                   ORDER BY e.account_id IS NULL, e.id""",
                (int(args.year), period, statement["account_id"], statement["account_id"], batch["file_hash_sha256"]),
            ).fetchall()
            for prior_row in evidence_rows:
                prior = dict(prior_row)
                source_id = prior["source_id"]
                if source_id not in linked_accounts:
                    linked_accounts[source_id] = {
                        row["account_id"] for row in conn.execute(
                            "SELECT account_id FROM tax_source_accounts WHERE source_id=?", (source_id,),
                        )
                    }
                evidence_account = prior["account_id"]
                if evidence_account is None and len(linked_accounts[source_id]) > 1:
                    # Keep shared acquisition as fallback; each account gets
                    # only its own checked roll, never another account's figures.
                    evidence_account = statement["account_id"]
                cell = (source_id, evidence_account, period)
                if cell in planned_cells:
                    continue
                detail = {key: statement[key] for key in ("opening_cents", "net_cents", "closing_cents")}
                detail["account_type"] = statement["kind"]
                validated = mark_source_evidence(
                    conn, source_id=prior["source_id"], period=period, state="reconciled",
                    account_id=evidence_account, tax_year=int(args.year),
                    reconcile_method="balance_roll", detail=detail,
                    artifact_sha256=prior["artifact_sha256"], artifact_relpath=prior["artifact_relpath"],
                    commit=False,
                )
                new = dict(validated["evidence"])
                new.pop("tax_year", None)
                live = [
                    dict(row) for row in conn.execute(
                        """SELECT * FROM tax_source_evidence
                           WHERE source_id=? AND account_id IS ?
                             AND evidence_kind='statement_month' AND period=?
                             AND supersedes_id IS NULL ORDER BY id""",
                        cell,
                    )
                ]
                preserved = next((
                    old for old in live
                    if all(old.get(key) == value for key, value in new.items() if key != "reason")
                ), None)
                if preserved is not None:
                    planned_cells.add(cell)
                    evidence_results.append({"batch_id": statement["batch_id"], "source_id": source_id, "account_id": evidence_account, "period": period, "preserved": True})
                    continue
                identity = json.dumps([statement["batch_id"], new, live], sort_keys=True)
                evidence_id = "tev_" + hashlib.sha256(identity.encode()).hexdigest()[:32]
                planned_cells.add(cell)
                new["id"] = evidence_id
                rows.append(("tax_source_evidence", evidence_id, None, new))
                for old in live:
                    rows.append(("tax_source_evidence", old["id"], old, {"supersedes_id": evidence_id}))
                evidence_results.append({"batch_id": statement["batch_id"], "source_id": source_id, "account_id": evidence_account, "period": period, "evidence_id": evidence_id})
        plan = LedgerPlan(
            op="ingest.tieout", selector={
                "year": int(args.year), "account_id": getattr(args, "account_id", None),
                "batch_id": getattr(args, "batch_id", None),
                "statements": data["statements"],
            }, reason=reason, rows=rows,
        )
        expected = getattr(args, "expect_plan", None)
        if expected is not None and expected != plan.hash:
            raise ValueError(STALE_PLAN)
        command = f"finance_cli ingest tieout --year {int(args.year)}"
        for flag in ("account_id", "batch_id"):
            if getattr(args, flag, None):
                command += f" --{flag.replace('_', '-')} {shlex.quote(str(getattr(args, flag)))}"
        extra = {"evidence": evidence_results}
        if commit and rows:
            envelope = commit_plan(conn, plan, expect_plan=expected, next_command=f"finance_cli tax sources status --year {int(args.year)}", extra=extra)
        else:
            next_command = (
                f"finance_cli tax sources status --year {int(args.year)}" if commit else
                f'{command} --record-evidence --commit --reason "..." --expect-plan {plan.hash}'
            )
            envelope = preview_plan(plan, next_command=next_command, extra=extra)
            envelope["dry_run"] = not commit
        data.update(envelope)
    lines = [
        f"ingest.tieout matched={data['summary']['matched']} mismatch={data['summary']['mismatch']} "
        f"no_totals={data['summary']['no_totals']} chain_breaks={len(data['chain']['breaks'])} "
        f"missing_periods={','.join(data['chain']['missing_periods']) or '-'}"
    ]

    def money(cents):
        return "-" if cents is None else f"{'-' if cents < 0 else ''}${abs(cents) / 100:,.2f}"

    # Every statement whose imported rows do not roll its opening balance to its closing balance, with the figures.
    lines.extend(
        f"- {statement['period'] or 'no period'} {statement['file'] or statement['batch_id']} "
        f"(account {statement['account_id'] or 'unresolved'}): {statement['status']}; opening "
        f"{money(statement['opening_cents'])}, rows {money(statement['net_cents'])}, closing "
        f"{money(statement['closing_cents'])} ({statement['kind']} roll)"
        for statement in data["statements"] if statement["status"] != "matched"
    )
    report["cli_report"] = "\n".join(lines)
    return report


def handle_ingest_tieout(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    return run_ingest_tieout(args, conn)


def _doctor_module_available(name: str) -> bool:
    import importlib.util

    try:
        return importlib.util.find_spec(name) is not None
    except (ImportError, ModuleNotFoundError, ValueError):
        return False


def run_ingest_doctor(
    conn=None, *, provider=None, model=None, no_probe=False, rules=None,
    rules_path=None, api_key=None, ai_egress_mode=None,
) -> dict[str, Any]:
    """Diagnose every extractor without exposing credentials or statement data."""
    from types import SimpleNamespace
    from .. import ai_client
    from ..ai_egress import normalize_ai_egress_mode
    from ..ai_model_catalog import get_provider_config, resolve_model_entry
    from ..cost_tracking import _record_cost_strict, estimate_ai_cost_usd6

    def check(id, ok, next_step=None, **extra):
        row = {"id": id, "status": "OK" if ok else "FAIL", **extra}
        if not ok and next_step:
            row["next_step"] = next_step
        return row

    pdf_tools = [check(name, _doctor_module_available(name), f"pip install {name}") for name in ("pdfplumber", "pypdf")]
    mode = normalize_ai_egress_mode(ai_egress_mode)
    config_check_id = "ai_config"
    try:
        rules = rules if rules is not None else load_rules(path=rules_path)
        allowed = _allowed_providers(rules)
        if not allowed:
            config_check_id = "egress_provider"
        args = SimpleNamespace(provider=provider, model=model, api_key=api_key)
        selected_provider, selected_model, *_, source = _resolve_ai_runtime_config_with_source(args, rules, conn=conn)
    except ValueError as exc:
        diagnostic = check(
            config_check_id, False,
            "Review ai_parser and egress.allowed_providers in rules.yaml; AI is optional for CSV imports.",
            detail=str(exc),
        )
        return {
            "ready": False, "provider": None, "model": None, "config_source": "invalid",
            "backends": [{
                "backend": "ai", "provider": None, "model": None, "config_source": "invalid",
                "checks": [diagnostic, *[dict(item) for item in pdf_tools]],
                "healthy": False,
            }],
            "recommended": None, "pdf_tools": pdf_tools,
            "ai_egress_mode": mode, "no_probe": bool(no_probe),
        }
    parser = rules.ai_parser if isinstance(rules.ai_parser, dict) else {}
    profile = str(parser.get("profile") or "transcription")
    candidates = [(selected_provider, selected_model)]
    for pair in _auto_candidates(parser, profile, ("claude", "openai")):
        if pair not in candidates:
            candidates.append(pair)
    for name in ("claude", "openai"):
        if not any(pair[0] == name for pair in candidates):
            candidates.append((name, _catalog_model(name, profile)))
    backends = []
    for candidate_provider, candidate_model in candidates:
        config = get_provider_config(candidate_provider) or {}
        env = str(config.get("key_env") or ai_client.API_KEY_ENV_VARS.get(candidate_provider, ""))
        explicit = api_key if candidate_provider == selected_provider else None
        key = None
        try:
            key = resolve_api_key(candidate_provider, api_key=explicit)
        except (ValueError, RuntimeError):
            pass
        entry = resolve_model_entry(candidate_provider, candidate_model, conn=conn)
        # Standard API-key prefixes do not identify workspace scope. Only a
        # live provider response can establish that the header is required.
        workspace_configured = bool(os.getenv("ANTHROPIC_WORKSPACE_ID"))
        checks = [
            check("api_key", bool(key), f"Set {env} using finance_cli setup keys set", env_var=env,
                  credential_source="platform_managed" if explicit else "environment"),
            check("model_catalog", entry.matched_prefix is not None, f"finance_cli ingest models show --provider {candidate_provider} --model {candidate_model}"),
            check("pricing_verified", entry.pricing_verified, "Verify this model's pricing source in the catalog"),
            {"id": "workspace_header", "status": "OK" if candidate_provider != "claude" or workspace_configured else "SKIP",
             "env_var": "ANTHROPIC_WORKSPACE_ID",
             "why": "Workspace scope cannot be determined offline; a live probe checks header requirements"},
            check("egress_provider", candidate_provider in allowed, "Allow this provider in egress.allowed_providers"),
            check("ai_egress_mode", mode == "full", "Raw statement extraction requires ai_egress_mode=full", mode=mode),
            *[dict(item) for item in pdf_tools],
        ]
        if no_probe:
            checks.append({"id": "probe", "status": "SKIP", "why": "offline (--no-probe)"})
        elif (candidate_provider, candidate_model) != (selected_provider, selected_model):
            checks.append({"id": "probe", "status": "SKIP", "why": "Only the selected provider/model is probed"})
        elif all(item["status"] in ("OK", "SKIP") for item in checks):
            try:
                _, usage = ai_client.send_request(
                    candidate_provider, system_prompt="Reply OK.", user_prompt="Connectivity check.",
                    model=candidate_model, max_tokens=8, api_key=explicit,
                )
                cost = estimate_ai_cost_usd6(candidate_provider, model=candidate_model, **usage)
                if conn is None:
                    with closing(connect()) as cost_conn:
                        _record_cost_strict(cost_conn, candidate_provider, "ingest_doctor", cost,
                                            idempotency_key=None, model=candidate_model, **usage)
                        cost_conn.commit()
                else:
                    _record_cost_strict(conn, candidate_provider, "ingest_doctor", cost,
                                        idempotency_key=None, model=candidate_model, **usage)
                    conn.commit()
                checks.append({"id": "probe", "status": "OK", "max_tokens": 8, "cost_usd6": cost})
            except ai_client.AIProviderError as exc:
                checks.append({"id": "probe", "status": "FAIL", "code": exc.code,
                               "next_step": exc.catalog_suggestion or exc.next_step})
            except (RuntimeError, ValueError, OSError) as exc:
                checks.append({"id": "probe", "status": "FAIL", "code": "request_error",
                               "next_step": f"Check {candidate_provider} connectivity and credentials ({type(exc).__name__})"})
        else:
            checks.append({"id": "probe", "status": "SKIP", "why": "Resolve failed checks before probing"})
        backends.append({
            "backend": "ai", "provider": candidate_provider, "model": candidate_model,
            "config_source": source if (candidate_provider, candidate_model) == candidates[0] else "catalog_default",
            "tier": entry.tier, "checks": checks,
            "healthy": all(item["status"] in ("OK", "SKIP") for item in checks),
        })
    extractors = rules.extractors if isinstance(rules.extractors, dict) else {}
    azure = extractors.get("azure") or {}
    azure_key_env = str(azure.get("api_key_env") or "AZURE_DI_API_KEY")
    azure_endpoint_env = str(azure.get("endpoint_env") or "AZURE_DI_ENDPOINT")
    bsc = extractors.get("bsc") or {}
    bsc_key_env = str(bsc.get("api_key_env") or "BSC_API_KEY")
    for backend, checks in (
        ("azure", [check("sdk", _doctor_module_available("azure.ai.documentintelligence"), "pip install azure-ai-documentintelligence"),
                   check("api_key", bool(os.getenv(azure_key_env)), f"Set {azure_key_env}", env_var=azure_key_env),
                   check("endpoint", bool(os.getenv(azure_endpoint_env)), f"Set {azure_endpoint_env}", env_var=azure_endpoint_env)]),
        ("bsc", [check("api_key", bool(os.getenv(bsc_key_env)), f"Set {bsc_key_env}", env_var=bsc_key_env)]),
    ):
        checks.extend(dict(item) for item in pdf_tools)
        checks.append(check("ai_egress_mode", mode == "full", "Raw statement extraction requires ai_egress_mode=full", mode=mode))
        backends.append({"backend": backend, "checks": checks, "healthy": all(item["status"] == "OK" for item in checks)})
    recommended = next((
        {"provider": item["provider"], "model": item["model"], "why": "first backend with all checks OK; tier small"}
        for item in backends if item["backend"] == "ai" and item["healthy"] and item["tier"] == "small"
    ), None)
    return {
        "ready": backends[0]["healthy"], "provider": selected_provider, "model": selected_model,
        "config_source": source, "backends": backends, "recommended": recommended,
        "pdf_tools": pdf_tools, "ai_egress_mode": mode, "no_probe": bool(no_probe),
    }


def handle_ingest_doctor(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    data = run_ingest_doctor(
        conn, provider=getattr(args, "provider", None), model=getattr(args, "model", None),
        no_probe=bool(getattr(args, "no_probe", False)), rules_path=rules_path,
        api_key=getattr(args, "api_key", None), ai_egress_mode=getattr(args, "ai_egress_mode", None),
    )
    lines = [f"ingest.doctor ready={data['ready']} provider={data['provider']} model={data['model']} config_source={data['config_source']}"]
    for backend in data["backends"]:
        lines.append(f"{backend['backend']} {backend.get('provider', '')}: " + ", ".join(
            f"{item['id']}={item['status']}" + (f" ({item['next_step']})" if item.get("next_step") else "")
            for item in backend["checks"]
        ))
    return {"data": data, "summary": {"ok": data["ready"]}, "cli_report": "\n".join(lines)}


def handle_ingest_adapters_list(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    from ..importers.csv_normalizers import list_registered_adapters

    adapters = list_registered_adapters(conn=conn)
    return {"data": {"adapters": adapters}, "summary": {"count": len(adapters)},
            "cli_report": "\n".join(f"{item['key']} tier={item['tier']} source={item['source_name']}" for item in adapters)}


def _normalizer_cli_result(result: dict[str, Any]) -> dict[str, Any]:
    """Translate the shared MCP error envelope into the CLI exception contract."""
    if result.get("status") == "error":
        raise ValidationError(
            str(result.get("message") or result.get("error") or "Normalizer operation failed"),
            context={"error_class": result.get("error_class")},
        )
    return result


def handle_ingest_normalizer_sample(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    from ..mcp_server import statement_normalizer_sample_csv

    return _normalizer_cli_result(statement_normalizer_sample_csv(file=args.file, lines=getattr(args, "lines", 20)))


def handle_ingest_normalizer_test(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    from ..mcp_server import statement_normalizer_test

    return _normalizer_cli_result(statement_normalizer_test(file=args.file, institution=args.institution))


def handle_ingest_normalizer_stage(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    from ..mcp_server import statement_normalizer_stage

    return _normalizer_cli_result(statement_normalizer_stage(key=args.key, source=Path(args.source_file).expanduser().read_text(encoding="utf-8")))


def handle_ingest_normalizer_activate(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    """A preview shows the meaning lines the staged reader's passing test produced (with the file's unverified
    direction said in words) and its plan; ``--commit`` activates it, the person confirming exactly those lines, as the
    approval card of ``statement_normalizer_activate`` has them confirm."""
    from ..mcp_server import statement_normalizer_activate

    key = normalize_registry_key(args.key)
    result = _normalizer_cli_result(
        statement_normalizer_activate(key=key, commit=bool(args.commit), expect_plan=args.expect_plan)
    )
    if args.commit:
        result["cli_report"] = f"Activated {key}: CashNerd now reads files of this format as you confirmed."
        return result
    data = result["data"]
    result["cli_report"] = "\n".join([
        f"Activating {key} makes CashNerd read this format's files as:",
        *(f"  - {line}" for line in data["reads_as"]),
        "Nothing is active yet. If every line above is right, confirm it with:",
        f"  finance_cli ingest normalizer activate --key {shlex.quote(key)} --commit --expect-plan {data['plan_hash']}",
    ])
    return result


def handle_ingest_normalizer_import(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    """Teach a format and import the file its reader was tested on, as ``statement_normalizer_import``'s one card
    does: a preview prints what the reader reads the file as, the bank it adds and the import preview, and its plan;
    ``--commit --expect-plan <plan>`` saves exactly that, or nothing when the reader or the ledger changed since."""
    from ..mcp_server import statement_normalizer_import

    key = normalize_registry_key(args.key)
    result = _normalizer_cli_result(
        statement_normalizer_import(key=key, file=args.file, commit=bool(args.commit), expect_plan=args.expect_plan)
    )
    data = result["data"]
    if args.commit:
        if data.get("import_error"):
            result["cli_report"] = str(data["next"])
        else:
            result["cli_report"] = (
                f"Activated {key} and imported {int(data.get('inserted') or 0)} new transaction(s) from "
                f"{Path(args.file).name}."
            )
        return result
    card = data["approval_card"]
    lines = [f"Approving reads {Path(args.file).name} as:", *(f"  - {line}" for line in card["reads_as"])]
    if card.get("adds_bank"):
        lines.append(f"Adds the bank: {card['adds_bank']}")
    for field, value in card.items():
        if field in ("reads_as", "adds_bank"):
            continue
        shown = "; ".join(str(item) for item in value) if isinstance(value, list) else str(value)
        lines.append(f"{field.replace('_', ' ').capitalize()}: {shown}")
    lines += [
        "Nothing is saved yet. If every line above is right, confirm it with:",
        f"  finance_cli ingest normalizer import --key {shlex.quote(key)} --file {shlex.quote(args.file)} --commit "
        f"--expect-plan {data['plan_hash']}",
    ]
    result["cli_report"] = "\n".join(lines)
    return result


def handle_ingest_normalizer_register(args, conn: sqlite3.Connection, rules_path: Path | None = None) -> dict[str, Any]:
    """Register the bank a taught format reads (``institution_names.register_user_institution``, as the MCP tool
    ``normalizer_register_institution``): a preview by default, ``--commit`` writes the registry."""
    from ..institution_names import register_user_institution

    result = register_user_institution(args.name, list(args.alias or []), commit=bool(args.commit))
    saved = bool(result["saved"])
    names = ", ".join(result["registered_keys"])
    if not result[count_key("changed", saved=saved)]:
        report = f"{result['canonical_name']} is already registered (names: {names}); nothing to change."
    elif saved:
        report = f"Registered {result['canonical_name']} (names: {names})."
    else:
        aliases = "".join(f" --alias {shlex.quote(alias)}" for alias in args.alias or [])
        report = (
            f"Would register {result['canonical_name']} (new names: {', '.join(result['new_keys'])}). Nothing is "
            f"saved yet; to register it run: finance_cli ingest normalizer register --name "
            f"{shlex.quote(result['canonical_name'])}{aliases} --commit"
        )
    return {
        "data": result,
        "summary": {"canonical_name": result["canonical_name"], "saved": saved},
        "cli_report": report,
    }
