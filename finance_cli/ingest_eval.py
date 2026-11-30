"""Statement extraction benchmark harness (``ingest eval``).

Runs ``ai_parse_statement`` across a ``model x file`` matrix, computes
tie-out / multiset-diff / cost metrics, records only ``cost_ledger``
rows (``operation="ingest_eval"``), and never writes ``transactions``
or ``import_batches``.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import re
import time
from collections import Counter
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from .ai_statement_parser import PROMPT_VERSION, ai_parse_statement
from .cost_tracking import estimate_ai_cost_usd6, record_cost
from .ingest_validation import statement_kind
from .models import dollars_to_cents
from .statement_totals import tieout

__all__ = [
    "run_ingest_eval",
    "parse_files_arg",
    "parse_models_arg",
    "parse_file_specs",
    "parse_model_specs",
    "normalize_description",
    "multiset_diff",
    "compute_multiset_diff",
]

_DEFAULT_PARSER = ai_parse_statement

_WS_RE = re.compile(r"\s+")


def normalize_description(value: Any) -> str:
    return _WS_RE.sub(" ", str(value or "").strip()).casefold()


def _flatten_specs(values: Any) -> list[str]:
    if values is None:
        return []
    if isinstance(values, (str, Path)):
        raw_items: list[Any] = [values]
    elif isinstance(values, Mapping):
        raw_items = [values]
        return [json.dumps(values)]  # handled by caller for mappings; not used for str specs
    elif isinstance(values, Iterable):
        raw_items = list(values)
    else:
        raw_items = [values]
    out: list[str] = []
    for item in raw_items:
        if isinstance(item, Mapping):
            # Model specs supplied as mappings are handled in parse_models_arg.
            out.append(json.dumps(item))
            continue
        for part in str(item).split(","):
            part = part.strip()
            if part:
                out.append(part)
    return out


def parse_files_arg(values: Any) -> list[Path]:
    if isinstance(values, Mapping):
        values = values.get("files") or values.get("file") or []
    files: list[Path] = []
    seen: set[str] = set()
    for part in _flatten_specs(values):
        if part not in seen:
            seen.add(part)
            files.append(Path(part))
    return files


# Alias
parse_file_specs = parse_files_arg


def parse_models_arg(values: Any) -> list[tuple[str, str]]:
    specs: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()

    def _add(provider: Any, model: Any) -> None:
        prov = str(provider or "").strip().lower()
        mdl = str(model or "").strip()
        if not prov or not mdl:
            raise ValueError(f"Invalid model spec {provider!r}:{model!r}; expected <provider>:<model>")
        key = (prov, mdl)
        if key not in seen:
            seen.add(key)
            specs.append(key)

    if values is None:
        return specs
    if isinstance(values, Mapping):
        _add(values.get("provider"), values.get("model"))
        return specs
    if isinstance(values, (str, Path)):
        items: list[Any] = [values]
    elif isinstance(values, Iterable):
        items = list(values)
    else:
        items = [values]

    for item in items:
        if isinstance(item, Mapping):
            _add(item.get("provider"), item.get("model"))
            continue
        if isinstance(item, (tuple, list)) and len(item) == 2 and not isinstance(item, str):
            _add(item[0], item[1])
            continue
        for part in str(item).split(","):
            part = part.strip()
            if not part:
                continue
            if ":" not in part:
                raise ValueError(f"Invalid model spec {part!r}; expected <provider>:<model>")
            provider, model = part.split(":", 1)
            _add(provider, model)
    return specs


parse_model_specs = parse_models_arg


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _amount_cents(row: Mapping[str, Any]) -> int:
    if row.get("amount_cents") is not None:
        try:
            return int(Decimal(str(row["amount_cents"])))
        except (InvalidOperation, ValueError):
            return 0
    if row.get("amount") is not None:
        try:
            return dollars_to_cents(Decimal(str(row["amount"])))
        except (InvalidOperation, ValueError, ArithmeticError):
            return 0
    return 0


def _row_key(row: Mapping[str, Any]) -> tuple[str, int, str]:
    return (
        str(row.get("date") or ""),
        _amount_cents(row),
        normalize_description(row.get("description")),
    )


def _key_to_dict(key: tuple[str, int, str]) -> dict[str, Any]:
    return {"date": key[0], "amount_cents": key[1], "description": key[2], "normalized_description": key[2]}


def compute_multiset_diff(
    actual_rows: list[Mapping[str, Any]], reference_rows: list[Mapping[str, Any]]
) -> dict[str, Any]:
    actual = Counter(_row_key(r) for r in actual_rows)
    reference = Counter(_row_key(r) for r in reference_rows)
    matched = sum((actual & reference).values())
    missing: list[dict[str, Any]] = []
    extra: list[dict[str, Any]] = []
    for key, count in sorted((reference - actual).items()):
        missing.extend(_key_to_dict(key) for _ in range(count))
    for key, count in sorted((actual - reference).items()):
        extra.extend(_key_to_dict(key) for _ in range(count))
    return {
        "matched_rows": int(matched),
        "missing_rows": missing,
        "extra_rows": extra,
        "exact_match": not missing and not extra,
    }


multiset_diff = compute_multiset_diff


def _load_control(control: Any) -> dict[str, list[dict[str, Any]]] | None:
    if control is None:
        return None
    payload: Any = control
    if isinstance(control, (str, Path)):
        path = Path(control)
        payload = json.loads(path.read_text(encoding="utf-8"))
    return _normalize_control_payload(payload)


def _rows_from_control_value(value: Any) -> list[dict[str, Any]]:
    if isinstance(value, list):
        return [dict(r) for r in value if isinstance(r, Mapping)]
    if isinstance(value, Mapping):
        for key in ("transactions", "rows", "extracted_rows", "expected_rows"):
            if isinstance(value.get(key), list):
                return [dict(r) for r in value[key] if isinstance(r, Mapping)]
    return []


def _normalize_control_payload(payload: Any) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    if isinstance(payload, list):
        for item in payload:
            if not isinstance(item, Mapping):
                continue
            name = item.get("file") or item.get("filename") or item.get("file_name") or item.get("path") or ""
            rows = _rows_from_control_value(item)
            if name:
                out[str(name)] = rows
                out[Path(str(name)).name] = rows
        return out
    if not isinstance(payload, Mapping):
        return out
    # Wrapped forms
    for wrap_key in ("controls", "files", "statements", "control"):
        wrapped = payload.get(wrap_key)
        if isinstance(wrapped, (Mapping, list)):
            return _normalize_control_payload(wrapped)
    for key, value in payload.items():
        rows = _rows_from_control_value(value)
        # Also allow direct list values
        if isinstance(value, list):
            rows = [dict(r) for r in value if isinstance(r, Mapping)]
        out[str(key)] = rows
        out[Path(str(key)).name] = rows
    return out


def _control_for_file(
    controls: dict[str, list[dict[str, Any]]] | None, file_path: Path, file_sha: str
) -> list[dict[str, Any]] | None:
    if controls is None:
        return None
    for candidate in (str(file_path), file_path.name, file_path.stem, file_sha):
        if candidate in controls:
            return controls[candidate]
    return None


def _get(obj: Any, *names: str, default: Any = None) -> Any:
    if isinstance(obj, Mapping):
        for name in names:
            if obj.get(name) is not None:
                return obj[name]
        return default
    for name in names:
        val = getattr(obj, name, None)
        if val is not None:
            return val
    return default


def _coerce_result(raw: Any, provider: str, model: str) -> dict[str, Any]:
    # Unwrap {"result": ...} / {"data": ...}
    if isinstance(raw, Mapping) and ("result" in raw or "data" in raw) and "parsed" not in raw and "transactions" not in raw and "statement" not in raw:
        inner = raw.get("result", raw.get("data"))
        if inner is not None and not isinstance(inner, Mapping):
            raw = inner
        elif isinstance(inner, Mapping):
            merged = dict(inner)
            for k, v in raw.items():
                merged.setdefault(k, v)
            raw = merged

    parsed = _get(raw, "parsed", default=None)
    if isinstance(parsed, str):
        try:
            parsed = json.loads(parsed)
        except Exception:
            parsed = {}
    if not isinstance(parsed, Mapping):
        # Direct payload or object with statement/transactions attributes
        if isinstance(raw, Mapping) and ("statement" in raw or "transactions" in raw):
            parsed = raw
        else:
            stmt_attr = _get(raw, "statement", default=None)
            txn_attr = _get(raw, "transactions", default=None)
            if stmt_attr is not None or txn_attr is not None:
                parsed = {"statement": stmt_attr or {}, "transactions": txn_attr or []}
            else:
                parsed = {}

    statement = parsed.get("statement") if isinstance(parsed, Mapping) else {}
    if not isinstance(statement, Mapping):
        statement = {}
    # ExtractResult-like objects carry statement_account_type directly
    if not statement and _get(raw, "statement_account_type") is not None:
        statement = {"account_type": _get(raw, "statement_account_type")}

    transactions_raw = None
    if isinstance(parsed, Mapping):
        transactions_raw = parsed.get("transactions")
    if transactions_raw is None:
        transactions_raw = _get(raw, "transactions", default=None)
    if not isinstance(transactions_raw, list):
        transactions_raw = []

    rows: list[dict[str, Any]] = []
    for r in transactions_raw:
        if not isinstance(r, Mapping):
            continue
        rows.append(
            {
                "date": str(r.get("date") or ""),
                "description": str(r.get("description") or ""),
                "normalized_description": normalize_description(r.get("description")),
                "amount_cents": _amount_cents(r),
                "transaction_id": r.get("transaction_id"),
            }
        )

    tieout_dict = _get(raw, "tieout", default=None)
    if isinstance(tieout_dict, Mapping):
        tieout_dict = dict(tieout_dict)
    else:
        tieout_dict = None

    extracted_text = _get(raw, "extracted_text", "content_text", default="") or ""
    # Nested parsed may not have text; ExtractResult path handled via explicit tieout

    meta = parsed.get("extraction_meta") if isinstance(parsed, Mapping) else None
    if not isinstance(meta, Mapping):
        meta = {}

    prompt_version = (
        _get(raw, "prompt_version", "ai_prompt_version", default=None)
        or meta.get("prompt_version")
        or PROMPT_VERSION
    )
    prompt_hash = _get(raw, "prompt_hash", "ai_prompt_hash", default=None) or meta.get("prompt_hash") or ""

    cost = _get(raw, "cost_usd6", "cost", default=None)
    cost_usd6: int | None
    if cost is None:
        cost_usd6 = None
    else:
        try:
            cost_usd6 = int(cost)
        except Exception:
            cost_usd6 = None

    validation = _get(raw, "validation", default=None)
    validation_status = None
    if validation is not None:
        validation_status = _get(validation, "reconcile_status", "status", default=None)
    return {
        "parsed": dict(parsed) if isinstance(parsed, Mapping) else {},
        "statement": dict(statement),
        "rows": rows,
        "provider": str(_get(raw, "provider", default=provider) or provider),
        "model": str(_get(raw, "model", "model_version", default=model) or model),
        "prompt_version": str(prompt_version),
        "prompt_hash": str(prompt_hash),
        "input_tokens": int(_get(raw, "input_tokens", default=0) or 0),
        "output_tokens": int(_get(raw, "output_tokens", default=0) or 0),
        "elapsed_ms": int(_get(raw, "elapsed_ms", default=0) or 0),
        "extracted_text": str(extracted_text),
        "tieout": tieout_dict,
        "cost_usd6": cost_usd6,
        "reconcile_status": _get(raw, "reconcile_status", default=None),
        "validation_status": validation_status,
    }


def _compute_tieout(coerced: dict[str, Any]) -> dict[str, Any]:
    existing = coerced.get("tieout")
    if isinstance(existing, Mapping) and existing.get("status"):
        status = str(existing["status"])
        return {
            "status": status,
            "method": str(existing.get("method") or "model_verified"),
            "delta_cents": existing.get("delta_cents"),
            **dict(existing),
            "status": status,
        }
    statement = coerced["statement"]
    computed: dict[str, Any]
    try:
        result = tieout(
            coerced.get("extracted_text") or "",
            [r["amount_cents"] for r in coerced["rows"]],
            kind=statement_kind(statement) if statement else None,
            model_summary=statement,
        )
        computed = result.as_dict()
    except Exception:
        net = sum(r["amount_cents"] for r in coerced["rows"])
        computed = {"status": "no_totals", "method": "none", "delta_cents": None, "net_cents": net}
    if computed.get("status") not in (None, "no_totals"):
        return computed
    fallback = coerced.get("reconcile_status") or coerced.get("validation_status")
    if fallback and str(fallback) in ("matched", "mismatch"):
        return {"status": str(fallback), "method": "model_verified", "delta_cents": computed.get("delta_cents"), **computed, "status": str(fallback), "method": "model_verified"}
    return computed


def _invoke_parser(
    parser: Callable[..., Any],
    file_path: Path,
    provider: str,
    model: str,
    extra_kwargs: dict[str, Any] | None = None,
) -> Any:
    extra = dict(extra_kwargs or {})
    try:
        sig = inspect.signature(parser)
    except (ValueError, TypeError):
        return parser(file_path, provider=provider, model=model, **extra)
    params = sig.parameters
    has_kwargs = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    if has_kwargs:
        return parser(file_path, provider=provider, model=model, **extra)
    accepted = {k: v for k, v in extra.items() if k in params}
    if "provider" in params and "model" in params:
        return parser(file_path, provider=provider, model=model, **accepted)
    positional = [p for p in params.values() if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)]
    if len(positional) >= 3:
        return parser(file_path, provider, model, **accepted)
    if len(positional) == 2:
        return parser(file_path, provider=provider, model=model, **accepted)
    return parser(file_path, **accepted)


def _resolve_min_files(explicit: Any, rules: Any, ai_parser_cfg: Any) -> int:
    if explicit is not None:
        try:
            return int(explicit)
        except Exception:
            pass
    candidates: list[Any] = []
    if isinstance(ai_parser_cfg, Mapping):
        candidates.append(ai_parser_cfg.get("eval_min_files"))
    if isinstance(rules, Mapping):
        if isinstance(rules.get("ai_parser"), Mapping):
            candidates.append(rules["ai_parser"].get("eval_min_files"))
        candidates.append(rules.get("eval_min_files"))
    elif rules is not None:
        ai_parser = getattr(rules, "ai_parser", None)
        if isinstance(ai_parser, Mapping):
            candidates.append(ai_parser.get("eval_min_files"))
    for val in candidates:
        if val is not None:
            try:
                return int(val)
            except Exception:
                continue
    return 10


def _resolve_db_path(db_path: Any, conn: Any) -> Path | None:
    if db_path is not None:
        return Path(db_path)
    if conn is not None:
        try:
            from .db import _connected_main_db_path

            resolved = _connected_main_db_path(conn)
            if resolved is not None:
                return Path(resolved)
        except Exception:
            pass
    return None


def _resolve_ai_parser_cfg(rules: Any, ai_parser_cfg: Any) -> dict[str, Any]:
    if isinstance(ai_parser_cfg, Mapping):
        return dict(ai_parser_cfg)
    if isinstance(rules, Mapping):
        inner = rules.get("ai_parser")
        return dict(inner) if isinstance(inner, Mapping) else {}
    inner = getattr(rules, "ai_parser", None) if rules is not None else None
    return dict(inner) if isinstance(inner, Mapping) else {}


def _positive_int(value: Any) -> int | None:
    try:
        out = int(value)
    except Exception:
        return None
    return out if out > 0 else None


def run_ingest_eval(
    files: Any = None,
    models: Any = None,
    *,
    control: Any = None,
    out: Any = None,
    min_files: Any = None,
    db_path: Any = None,
    conn: Any = None,
    rules: Any = None,
    rules_path: Any = None,
    parser: Callable[..., Any] | None = None,
    parse_fn: Callable[..., Any] | None = None,
    parse_callable: Callable[..., Any] | None = None,
    ai_parser: Any = None,
    **kwargs: Any,
) -> dict[str, Any]:
    # Aliases / flexible kwargs
    if files is None:
        files = kwargs.pop("file_list", kwargs.pop("files_arg", None))
    if models is None:
        models = kwargs.pop("model_list", kwargs.pop("models_arg", None))
    if control is None:
        control = kwargs.pop("control_path", kwargs.pop("controls", None))
    if out is None:
        out = kwargs.pop("out_path", kwargs.pop("output", None))
    if min_files is None:
        min_files = kwargs.pop("eval_min_files", kwargs.pop("min_sample", None))
    if db_path is None:
        db_path = kwargs.pop("database_path", None)
    if parser is None:
        parser = parse_fn or parse_callable or kwargs.pop("parser_callable", None) or kwargs.pop("parse", None)

    # Namespace-like first arg
    if files is not None and hasattr(files, "files") and not isinstance(files, (str, Path, Mapping, Iterable)):
        ns = files
        files = getattr(ns, "files", None)
        if models is None:
            models = getattr(ns, "models", None)
        if control is None:
            control = getattr(ns, "control", None)
        if out is None:
            out = getattr(ns, "out", None)
        if min_files is None:
            min_files = getattr(ns, "min_files", None)

    if rules is None and rules_path is not None:
        try:
            from .user_rules import load_rules

            rules = load_rules(Path(rules_path) if not isinstance(rules_path, Path) else rules_path)
        except Exception:
            rules = None

    file_list = parse_files_arg(files)
    model_list = parse_models_arg(models)
    if not file_list:
        raise ValueError("--files is required")
    if not model_list:
        raise ValueError("--models is required")

    resolved_min = _resolve_min_files(min_files, rules, ai_parser)
    resolved_db = _resolve_db_path(db_path, conn)
    controls = _load_control(control)
    has_control = controls is not None

    ai_cfg = _resolve_ai_parser_cfg(rules, ai_parser)
    # CLI overrides are not modelled here; run_ingest_eval kwargs may carry them.
    max_text_chars = _positive_int(kwargs.pop("max_text_chars", None)) or _positive_int(ai_cfg.get("max_text_chars"))
    max_tokens = _positive_int(kwargs.pop("max_tokens", None)) or _positive_int(ai_cfg.get("max_tokens"))
    parser_kwargs: dict[str, Any] = {}
    if resolved_db is not None:
        parser_kwargs["db_path"] = resolved_db
        parser_kwargs["operation"] = "ingest_eval"
    if max_text_chars is not None:
        parser_kwargs["max_text_chars"] = max_text_chars
    if max_tokens is not None:
        parser_kwargs["max_tokens"] = max_tokens

    effective_parser: Callable[..., Any] = parser if parser is not None else ai_parse_statement
    parser_records_cost = parser is None and effective_parser is _DEFAULT_PARSER and resolved_db is not None

    evaluations: list[dict[str, Any]] = []
    # Store rows per entry index for consensus second pass
    rows_by_entry: list[list[dict[str, Any]]] = []

    for file_path in file_list:
        try:
            file_sha = _sha256_file(file_path)
            sha_error = None
        except Exception as exc:
            file_sha = ""
            sha_error = str(exc)

        for provider, model in model_list:
            started = time.perf_counter()
            entry_error: str | None = sha_error
            coerced: dict[str, Any] | None = None
            if sha_error is None:
                try:
                    raw = _invoke_parser(effective_parser, file_path, provider, model, parser_kwargs)
                    coerced = _coerce_result(raw, provider, model)
                except Exception as exc:
                    entry_error = str(exc)
            measured_ms = int((time.perf_counter() - started) * 1000)

            if coerced is None:
                coerced = {
                    "parsed": {},
                    "statement": {},
                    "rows": [],
                    "provider": provider,
                    "model": model,
                    "prompt_version": PROMPT_VERSION,
                    "prompt_hash": "",
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "elapsed_ms": 0,
                    "extracted_text": "",
                    "tieout": None,
                    "cost_usd6": None,
                    "reconcile_status": None,
                }

            rows = coerced["rows"]
            tieout_dict = _compute_tieout(coerced)
            tieout_status = str(tieout_dict.get("status") or "no_totals")
            if tieout_status not in ("matched", "mismatch", "no_totals"):
                tieout_status = "no_totals"
            elapsed_ms = int(coerced["elapsed_ms"] or measured_ms)
            input_tokens = int(coerced["input_tokens"])
            output_tokens = int(coerced["output_tokens"])
            if coerced["cost_usd6"] is not None:
                cost_usd6 = int(coerced["cost_usd6"])
            else:
                try:
                    cost_usd6 = int(
                        estimate_ai_cost_usd6(
                            coerced["provider"], model=coerced["model"], input_tokens=input_tokens, output_tokens=output_tokens
                        )
                    )
                except Exception:
                    cost_usd6 = 0

            # Record cost only (never transactions/import_batches). The real
            # ai_parse_statement already recorded it (operation="ingest_eval")
            # when db_path was passed, including on failed parses.
            if resolved_db is not None and entry_error is None and not parser_records_cost:
                try:
                    record_cost(
                        resolved_db,
                        coerced["provider"],
                        "ingest_eval",
                        cost_usd6,
                        input_tokens=input_tokens,
                        output_tokens=output_tokens,
                        model=coerced["model"],
                        is_estimated=True,
                    )
                except Exception:
                    pass

            # duplicates within extraction: (date, amount_cents, description)
            dup_counter = Counter((r["date"], r["amount_cents"], r["normalized_description"]) for r in rows)
            duplicate_rows = [
                {"date": k[0], "amount_cents": k[1], "description": k[2], "normalized_description": k[2], "count": c}
                for k, c in sorted(dup_counter.items())
                if c > 1
            ]
            duplicate_count = int(sum(c - 1 for c in dup_counter.values() if c > 1))

            txn_id_count = int(sum(1 for r in rows if r.get("transaction_id") not in (None, "")))
            statement = coerced["statement"]

            entry: dict[str, Any] = {
                "file": str(file_path),
                "file_sha256": file_sha,
                "institution": str(statement.get("institution") or "") if isinstance(statement, Mapping) else "",
                "account_type": statement.get("account_type") if isinstance(statement, Mapping) else None,
                "provider": coerced["provider"],
                "model": coerced["model"],
                "prompt_version": coerced["prompt_version"],
                "prompt_hash": coerced["prompt_hash"],
                "rows": len(rows),
                "row_count": len(rows),
                "net_cents": int(sum(r["amount_cents"] for r in rows)),
                "tieout_status": tieout_status,
                "tieout_method": str(tieout_dict.get("method") or "none"),
                "delta_cents": tieout_dict.get("delta_cents"),
                "tieout": dict(tieout_dict),
                "multiset_diff": {"matched_rows": 0, "missing_rows": [], "extra_rows": [], "exact_match": False},
                "duplicate_flags": {"count": duplicate_count, "rows": duplicate_rows},
                "duplicate_count": duplicate_count,
                "duplicate_rows": duplicate_rows,
                "transaction_id_count": txn_id_count,
                "transaction_id_fidelity": (txn_id_count / len(rows)) if rows else 0.0,
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "cost_usd6": int(cost_usd6),
                "elapsed_ms": elapsed_ms,
            }
            if entry_error is not None:
                entry["error"] = entry_error
            evaluations.append(entry)
            rows_by_entry.append(rows)

    # Multiset diff: control per file, else cross-model consensus
    # Group entry indices by file
    by_file: dict[str, list[int]] = {}
    for idx, entry in enumerate(evaluations):
        by_file.setdefault(entry["file"], []).append(idx)

    for file_str, indices in by_file.items():
        file_path = Path(file_str)
        sha = evaluations[indices[0]]["file_sha256"] if indices else ""
        control_rows = _control_for_file(controls, file_path, sha)
        if control_rows is not None:
            for idx in indices:
                diff = compute_multiset_diff(rows_by_entry[idx], control_rows)
                diff["against"] = "control"
                evaluations[idx]["multiset_diff"] = diff
        else:
            # Consensus: rows present in a strict majority of models for this file.
            n_models = len(indices)
            # presence and multiplicity per key
            presence: Counter = Counter()
            counts_per_key: dict[tuple[str, int, str], Counter] = {}
            first_count: dict[tuple[str, int, str], int] = {}
            for order, idx in enumerate(indices):
                counter = Counter(_row_key(r) for r in rows_by_entry[idx])
                for key, cnt in counter.items():
                    presence[key] += 1
                    counts_per_key.setdefault(key, Counter())[cnt] += 1
                    if key not in first_count:
                        first_count[key] = cnt
            consensus_rows: list[dict[str, Any]] = []
            for key, pres in presence.items():
                if pres * 2 > n_models:
                    # most common multiplicity; tie -> first model's count
                    cnt_counter = counts_per_key[key]
                    max_freq = max(cnt_counter.values())
                    candidates = [c for c, f in cnt_counter.items() if f == max_freq]
                    chosen = first_count[key] if first_count[key] in candidates else min(candidates)
                    consensus_rows.extend(_key_to_dict(key) for _ in range(chosen))
            # If single model, consensus is itself (pres*2 >1 holds)
            for idx in indices:
                diff = compute_multiset_diff(rows_by_entry[idx], consensus_rows)
                diff["against"] = "consensus"
                evaluations[idx]["multiset_diff"] = diff

    # Per-model summary
    models_summary: list[dict[str, Any]] = []
    for provider, model in model_list:
        entries = [e for e in evaluations if e["provider"] == provider and e["model"] == model]
        files_evaluated = len(entries)
        files_tied = sum(1 for e in entries if e["tieout_status"] == "matched")
        exact_files = sum(1 for e in entries if (e.get("multiset_diff") or {}).get("exact_match"))
        control_entries = [e for e in entries if (e.get("multiset_diff") or {}).get("against") == "control"]
        control_exact = sum(1 for e in control_entries if (e.get("multiset_diff") or {}).get("exact_match"))
        models_summary.append(
            {
                "provider": provider,
                "model": model,
                "files_evaluated": files_evaluated,
                "files_tied": files_tied,
                "tieout_pass_rate": (files_tied / files_evaluated) if files_evaluated else 0.0,
                "exact_match_files": int(exact_files),
                "control_files_evaluated": len(control_entries),
                "control_exact_match_files": int(control_exact),
                "total_rows": int(sum(e["rows"] for e in entries)),
                "total_cost_usd6": int(sum(e["cost_usd6"] for e in entries)),
                "total_input_tokens": int(sum(e["input_tokens"] for e in entries)),
                "total_output_tokens": int(sum(e["output_tokens"] for e in entries)),
                "total_elapsed_ms": int(sum(e["elapsed_ms"] for e in entries)),
            }
        )

    distinct_institutions_set = {
        str(e["institution"]).strip().casefold() for e in evaluations if str(e.get("institution") or "").strip()
    }
    # Preserve display names
    distinct_display: list[str] = []
    seen_disp: set[str] = set()
    for e in evaluations:
        name = str(e.get("institution") or "").strip()
        if name and name.casefold() not in seen_disp:
            seen_disp.add(name.casefold())
            distinct_display.append(name)

    num_files = len(file_list)
    if num_files < resolved_min or len(distinct_institutions_set) < 2:
        recommendation: dict[str, Any] = {
            "status": "inconclusive",
            "winner": None,
            "reason": (
                f"Sample size below minimum threshold (evaluated {num_files} file(s) across "
                f"{len(distinct_institutions_set)} institution(s); requires >= {resolved_min} files across >= 2 institutions)"
            ),
        }
    else:
        candidates: list[dict[str, Any]] = []
        for summary in models_summary:
            if summary["files_evaluated"] <= 0:
                continue
            if summary["files_tied"] != summary["files_evaluated"]:
                continue
            if has_control and summary["control_files_evaluated"] > 0:
                if summary["control_exact_match_files"] != summary["control_files_evaluated"]:
                    continue
            candidates.append(summary)
        if not candidates:
            recommendation = {
                "status": "inconclusive",
                "winner": None,
                "reason": "No model achieved 100% tie-out pass rate",
            }
        else:
            winner = min(candidates, key=lambda s: (s["total_cost_usd6"], s["total_elapsed_ms"]))
            recommendation = {
                "status": "recommended",
                "winner": {"provider": winner["provider"], "model": winner["model"]},
                "reason": "cheapest model with 100% tie-out pass rate",
                "total_cost_usd6": winner["total_cost_usd6"],
                "total_elapsed_ms": winner["total_elapsed_ms"],
                "tieout_pass_rate": winner["tieout_pass_rate"],
            }

    report: dict[str, Any] = {
        "files": [str(p) for p in file_list],
        "models": [{"provider": p, "model": m} for p, m in model_list],
        "evaluations": evaluations,
        "results": evaluations,
        "per_file_results": evaluations,
        "models_summary": models_summary,
        "per_model_summary": models_summary,
        "summary_by_model": models_summary,
        "distinct_institutions": distinct_display,
        "institutions": distinct_display,
        "min_files": resolved_min,
        "eval_min_files": resolved_min,
        "files_evaluated": num_files,
        "recommendation": recommendation,
    }

    if out is not None and str(out).strip():
        out_path = Path(out)
        if out_path.parent and str(out_path.parent) not in ("", "."):
            out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2, ensure_ascii=True) + "\n", encoding="utf-8")
        report["out"] = str(out_path)

    return report
