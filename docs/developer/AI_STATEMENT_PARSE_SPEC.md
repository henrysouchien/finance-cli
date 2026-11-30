# AI Statement Parse Spec

## Purpose

Define exactly how we instruct AI models to parse statement exports and how outputs must be validated before import.

This spec is for low-frequency, operator-supervised ingestion.

## Model Role

The model is an extractor, not an authority.

Rules:
- Extract only what is present in the source.
- Never fabricate missing values.
- Use `null` for uncertain fields.
- Preserve transaction descriptions close to statement text.

## Provider Transport Compatibility

This path sends locally extracted PDF **text**, not PDF files or page images.
It is transcription rather than visual reasoning; use a small transcription model
unless the validation report gives a concrete reason to escalate.

Transport, compatibility and pricing come from
`finance_cli/data/ai_model_catalog.yaml`, with per-user model entries in the
DB-resident `ai_parser.models` setting. Matching prefixes inherit fields from
shorter prefixes; longer prefixes win, and a settings entry wins over a packaged
entry at the same prefix.

| Model prefix | API | Sampling parameter | Token-limit parameter |
|---|---|---|---|
| `gpt-6*` (including `gpt-6-luna` and `gpt-6.1-sol`) | OpenAI Chat Completions | Omit `temperature` | `max_completion_tokens` |
| `claude-opus-5-5*`, `claude-sonnet-5-5*`, `claude-haiku-5-5*` | Anthropic Messages | Omit `temperature` | `max_tokens` |
| Other models without a catalog override | Provider's normal API | Retain `temperature` (default `0`) | Provider default, currently `max_tokens` |

An unknown model is not automatically adapted or retried. Unsupported-parameter
errors carry a `catalog_suggestion`; review the compatibility entry rather than
repeatedly sending the same rejected payload.

### Provider selection and defaults

- Precedence is command flags → `rules.yaml` `ai_parser` → catalog defaults.
  There is no ingestion provider/model environment variable.
- Shipped rules use `provider: auto` and `profile: transcription`. Auto selects
  the first keyed provider allowed by `egress.allowed_providers`, using
  `ai_parser.provider_order` when set, otherwise catalog order: OpenAI
  `gpt-6-luna`, then Claude `claude-haiku-5-5`. This is key-based selection,
  not a live availability probe or automatic failover after a provider error.
- Explicit provider/model pins remain effective. A provider-only flag uses that
  provider's catalog transcription default; a model-only flag infers its provider
  from the model prefix where possible.
- Keys are `OPENAI_API_KEY` and `ANTHROPIC_API_KEY`. Workspace-scoped Anthropic
  keys may also require `ANTHROPIC_WORKSPACE_ID`, sent as
  `anthropic-workspace-id`.
- Resolved provider/model and `config_source` (`flag`, `rules`, `catalog_default`,
  or `auto`) are reported. Check configuration without a paid/network probe:
  `finance_cli ingest doctor --no-probe`.
- `finance_cli ingest statement --file statement.pdf --max-tokens 32768`
  sets a response ceiling, not a fixed token charge; token budgets can include
  reasoning/thinking as well as visible JSON.

### Pricing evidence

Inspect effective compatibility, rates and provenance with
`finance_cli ingest models show --provider openai --model gpt-6-luna`.
Catalog entries carry `pricing_source`, `verified_on`, `pricing_verified` and
`unpriced`. `pricing_verified` means rates have a source URL; it is not a fresh
vendor-price lookup. Unknown/unpriced models must not be treated as free.

- `gpt-6-luna` cites the [OpenAI model migration reference](https://developers.openai.com/api/docs/guides/latest-model#update-api-and-model-parameters).
- Other priced OpenAI 4.x entries cite [OpenAI API pricing](https://openai.com/api/pricing/).
- `claude-haiku-5-5` and the older priced Claude entries cite
  [Anthropic pricing](https://platform.claude.com/docs/en/about-claude/pricing);
  parameter guidance also references the [Haiku migration guide](https://platform.claude.com/docs/en/models/haiku-5-5/migration-guide).
- The packaged `gpt-6.1-sol`, `claude-opus-5-5` and `claude-sonnet-5-5` rows have
  numeric rates but no pricing source, so they are **not pricing-verified**.
  Doctor reports that distinction.
- Rates are flat base-tier estimates; vendor long-prompt surcharges are not
  modeled by these rows.

## Required Output JSON

```json
{
  "statement": {
    "institution": "string|null",
    "account_label": "string|null",
    "card_ending": "string|null",
    "account_type": "credit_card|checking|savings|null",
    "statement_period_start": "YYYY-MM-DD|null",
    "statement_period_end": "YYYY-MM-DD|null",
    "new_balance": "number|null",
    "opening_balance": "number|null",
    "closing_balance": "number|null",
    "total_credits": "number|null",
    "total_debits": "number|null",
    "summary_evidence": {
      "opening_balance": "string|null",
      "closing_balance": "string|null",
      "total_credits": "string|null",
      "total_debits": "string|null"
    },
    "apr_purchase": "number|null",
    "apr_balance_transfer": "number|null",
    "apr_cash_advance": "number|null",
    "currency": "USD|null"
  },
  "transactions": [
    {
      "date": "YYYY-MM-DD",
      "description": "string",
      "amount": -12.34,
      "card_ending": "string|null",
      "transaction_id": "string|null",
      "confidence": 0.0,
      "evidence": "string|null"
    }
  ],
  "extraction_meta": {
    "model": "string|null",
    "prompt_version": "string|null",
    "notes": "string|null",
    "expected_transaction_count": "number|null"
  }
}
```

## Prompting Contract

System instructions should explicitly require:
1. Strict JSON only, no markdown, no code fences, no commentary.
2. Output must conform to schema keys exactly (do not add keys).
3. `amount` sign convention:
   - negative = expense/outflow
   - positive = payment/refund/inflow
4. `new_balance` is the ending balance shown on statement, extracted exactly as printed and always positive. Set to null if not explicitly shown.
   - `closing_balance` is the same printed figure as `new_balance`; set both or neither.
   - Transcribe printed `opening_balance`, `total_credits` and `total_debits`; never compute missing figures.
   - Copy the verbatim supporting line into each `summary_evidence` field; use null if no figure is printed.
   - Balance-roll code verifies evidence and interprets balance signs, including credit-card CR balances; the model does not certify reconciliation.
5. If debit/credit columns exist:
   - derive one signed `amount`.
6. Include ALL posted line items: purchases, payments, refunds, interest charges, fees, and adjustments — even if they appear in separate transaction sections. For routed multi-account PDFs, extract only the supplied account-section pages (plus summary pages), not other accounts. Summary totals and running balances are not transactions.
7. All numeric fields must be JSON numbers, never strings.
8. Confidence calibration bands:
   - `0.90–1.00`: date, description, and amount are explicit and unambiguous
   - `0.70–0.89`: minor ambiguity but likely correct
   - `0.40–0.69`: notable ambiguity (layout noise, uncertain token mapping)
   - `0.00–0.39`: weak evidence; include only if the row is still extractable
   - Do not assign 0.0 to all rows by default.

## Validation Gates

## Gate 1: Schema

- JSON parse succeeds.
- Required top-level keys exist.
- `transactions` is an array.
- Required transaction fields exist.

## Gate 2: Field correctness

- `date` parses as ISO date.
- `amount` parses as decimal and converts to integer cents.
- `description` is non-empty after trim.

## Gate 3: Semantic checks

- Transaction dates should be within statement period when period exists (or within allowed drift window).
- Extremely large magnitudes are flagged for review.
- Exact duplicate rows are flagged before DB import.

## Gate 4: Reconciliation

AI, Azure and BSC use the shared deterministic PDF-text balance-roll tie-out in
`statement_totals.py`; the AI path can return `matched`, not just `no_totals`.

- Locate printed opening/closing balances with the summary-label pack. AI also
  transcribes summary figures and evidence; code accepts model figures only
  when their digits occur in the source text and a supplied citation is found.
  Conflicting verified model and located opening/closing balances produce
  `mismatch` with method `conflict`, never a silent choice.
- Checking/savings: `opening + sum(signed transaction amounts) == closing`.
  Credit cards: `opening_owed - sum(signed transaction amounts) == closing_owed`.
  Arithmetic is integer cents; default tolerance is zero.
- Printed credits/debits totals are diagnostics (`credits_delta_cents`,
  `debits_delta_cents`), **not gates**. Interest and fees remain transaction rows
  in the balance roll, avoiding false purchases/payments-total mismatches.
- Status is `matched` when the roll ties within tolerance, `mismatch` when it
  does not or opening/closing evidence conflicts, and `no_totals` when a
  verifiable opening or closing balance is missing. Methods include
  `printed_summary`, `model_verified`, `conflict`, and `none`.
- Routed multi-account files are checked per section/account. `--account-id`
  alone tags rows; it does not select PDF pages.

`ingest statement` and `ingest batch` enforce `ai_parser.reconcile_policy`:

| Policy | Preview | Commit |
|---|---|---|
| `warn` (default) | Report `mismatch`/`no_totals` warnings | Block `mismatch`; warn on `no_totals` |
| `require` | Block anything except `matched` | Block anything except `matched` |
| `off` | Do not block on reconciliation | Do not block on reconciliation |

`--require-reconciled` forces `matched`, including on the AI backend, regardless
of the configured policy. Under `warn`, a reviewed mismatch can commit only with
`--allow-mismatch --reason "explanation"`; that override does not bypass `require`
or `--require-reconciled`. Review evidence lines and deltas before changing the
model or section routing. A statement without printed balances cannot pass the
strict gate.

Tie-out evidence, opening/closing figures and status are persisted on committed
import batches. `finance_cli ingest tieout --year 2025` recomputes statement rolls
from stored rows and reports inter-statement chain breaks and missing periods;
without evidence-recording flags it is read-only.

## Gate 5: Confidence policy

Suggested defaults:
- `min_confidence_warn = 0.80`
- `min_confidence_block = 0.60`

Behavior:
- Rows below warn threshold are reported.
- Rows below block threshold require manual review or explicit override.
- Commit policy default: block partial imports when any rows are below block threshold.
- Partial import is allowed only with explicit override (for operator-supervised edge cases).

## Canonical Conversion

After passing validation, convert to canonical CSV columns:
- `Date`
- `Description`
- `Amount`
- `Card Ending`
- `Account Type` — `credit_card`, `checking`, or `savings` (used by alias system to match hash accounts to Plaid accounts)
- `Source`
- `Use Type`
- `Category`
- `Transaction ID`
- `Is Payment`

Mapping notes:
- `Source` should be set by route/institution profile, not by model.
- The AI output carries `account_type` as a statement hint, not an authoritative account assignment. Institution canonicalization and account/section routing determine the imported account context.
- `Is Payment` derived from sign + keyword heuristics; allow override.
- Institution names are canonicalized via `institution_names.py` before account creation. This ensures CSV/PDF "Barclays" matches Plaid "Barclays - Cards" for alias linking.

## Audit Requirements

Store per ingest run:
- Raw input file hash
- Raw AI output JSON
- Validation report, reconciliation status, tie-out figures/deltas and supporting evidence
- Model metadata (`provider`, `model`, `prompt_version`, `config_source`)
- Final normalized artifact hash (if written)

## Failure Handling

If validation fails:
1. Do not import.
2. Return actionable error report with row indices.
3. Allow re-parse with adjusted prompt/model.

If reconciliation blocks under Gate 4:
1. Do not import.
2. Review printed balance evidence, missing rows and account-section routing.
3. Re-parse or correct the routing; use only the explicit policy override allowed by Gate 4, with a reason. Strict reconciliation cannot be bypassed with `--allow-mismatch`.

If the same source file was already imported and a corrected parse is needed:
1. Use explicit replacement mode for the file hash.
2. Replacement must be intentional because it supersedes prior imported rows for that file.

## Operator Workflow

1. Run AI parse on raw statement.
2. Review validation report.
3. If clean, commit import.
4. If issues, fix prompt or manually correct normalized rows, then re-validate and import.
