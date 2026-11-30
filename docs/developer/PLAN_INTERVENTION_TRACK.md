# PLAN: Intervention Track

> **Restructure note (2026-04-29 / 2026-04-30):** This plan was originally drafted as a sketch at `PLAN_INTERVENTION_HARVEST.md` (`45117d4`) on the assumption that batch 1 distillation would be followed by an upfront harvest of patterns from `_findings_signals.md`. PR-C's shipping pattern (`27a7831`) overrode that framing — the parallel session designed `coach_debt_payoff`'s 4 patterns *alongside* the skill, coupled to the skill's specific data shape. Restructured into this new plan (`PLAN_INTERVENTION_TRACK.md`); the original sketch is preserved at `PLAN_INTERVENTION_HARVEST.md` with a SUPERSEDED banner pointing here, retained as a historical artifact for context on why the restructure happened.

## Why the Restructure

The sketch's three-batch model (I-1 backfill → I-2 debt-payoff-adjacent → I-3 per-skill) treated signals findings as a backlog to harvest. Reality showed three things:

1. **Patterns need tight coupling to their consuming skill.** PR-C's `constant_payment_violation` reads the action-plan artifact (skill-produced); `minimum_only_payments` references the debt-payoff strategy ladder (skill-content); both `dti_threshold_36` and `dti_threshold_43` use thresholds tied to the skill's diagnostic phase. None could have been pre-authored without knowing the skill's data shape.
2. **Signals findings are hundreds of candidates; most don't apply to any specific shipped or planned skill.** Pre-harvesting would produce dead inventory waiting for skills that may never ship.
3. **Patterns without supporting KB topics surface empty-payload responses.** Per the architecture-doc dependency matrix: pattern responses become richer once their corresponding KB topics exist. Pre-authored patterns whose KB doesn't exist yet are payload-only-no-context patterns.

The actual shape: signals findings are *one* input to per-skill pattern design + a watch list for cross-skill general-financial-health gaps. The track restructures into three workstreams:

- **Workstream A** — one-off CFP-tag backfill on the 5 original patterns.
- **Workstream B** — per-skill pattern authoring as a codified ongoing practice.
- **Workstream C** — periodic signals watch-list scan for cross-skill gaps.

## Status

**Current-state note (2026-06-23).** This plan is now a process reference for
how intervention patterns should be authored. Its early catalog counts are
historical. The current live registry has grown beyond the 2026-04-29 seed set;
read `finance_cli.interventions.registry.PATTERN_REGISTRY` and
`finance_cli/tests/test_cfp_schema.py` for authoritative pattern count and
CFP-tag coverage. Workstream A shipped in `e9b9e80`, Phase 4 catalog expansion
later closed, and the architecture-doc clarification below is already reflected
in `docs/AGENT_COACHING_ARCHITECTURE.md`.

**Historical pattern catalog as of 2026-04-29:**

| Pattern | File | CFP tags | Coupled to |
|---|---|---|---|
| D-1 (apr-avalanche) | `finance_cli/interventions/debt.py` | EMPTY | None (general debt suggestion) |
| C-1 (forward burn) | `finance_cli/interventions/cash_flow.py` | EMPTY | None (cash-flow projection) |
| C-5 (buffer health) | `finance_cli/interventions/cash_flow.py` | EMPTY | None (emergency fund) |
| T-2 (untagged biz deductions) | `finance_cli/interventions/tax.py` | EMPTY | None (tax automation) |
| I-1 (income slowdown) | `finance_cli/interventions/income.py` | EMPTY | None (income projection) |
| dti_threshold_36 | `finance_cli/interventions/coach_debt_payoff.py` | TAGGED | coach_debt_payoff |
| dti_threshold_43 | same | TAGGED | coach_debt_payoff |
| minimum_only_payments | same | TAGGED | coach_debt_payoff |
| constant_payment_violation | same | TAGGED | coach_debt_payoff |

The 5 originals predate the prework's `cfp_domains`/`cfp_steps` fields. The 4 PR-C patterns were authored after the schema and have tags from inception. Workstream A backfills the 5 originals.

## Workstream A — CFP-Tag Backfill on 5 Original Patterns

**Status:** shipped 2026-04-30 in `e9b9e80`. The sequence below is retained as
the rationale for the one-off cleanup, not as open implementation work.

**Goal.** Tag the 5 original patterns with `cfp_domains` and `cfp_steps` so the future retrieval-code track can join intervention firing against KB topics correctly.

**Scope.** Schema-only change; no behavior change. Pattern evaluator code stays identical; only the `@register_pattern` decorator gets `cfp_domains` and `cfp_steps` arguments.

**Per-pattern proposed tags:**

| Pattern | What it does | `cfp_domains` | `cfp_steps` |
|---|---|---|---|
| D-1 | APR-avalanche debt suggestion (analyzes user debt cards, suggests highest-rate-first repayment) | `[general_principles]` | `[analyze, develop]` |
| C-1 | Forward-burn cash-flow projection (warns when projected month-end spend is high relative to projected month-end cash) | `[general_principles]` | `[analyze, monitor]` |
| C-5 | Buffer-health diagnosis (flags when liquid cash is below 3-month target) | `[general_principles]` | `[analyze, monitor]` |
| T-2 | Untagged business-deduction pattern catch (identifies transactions that look Schedule-C-eligible but aren't tagged) | `[tax]` | `[analyze, monitor]` |
| I-1 | Income slowdown warning (detects sustained drop in income across streams) | `[general_principles]` | `[analyze, monitor]` |

Rationale per pattern:
- **D-1** is `develop` because it actively suggests a strategy, not just diagnoses. `analyze` covers the per-card APR comparison.
- **C-1** is monitor + analyze — periodic projection is monitor; the over/under-burn assessment is analyze.
- **C-5** is monitor + analyze — buffer health is a periodic check (monitor) and the fall-below-3-months math is analyze.
- **T-2** is in `tax` domain (Schedule C, business expense categorization); periodic catch (monitor) + pattern detection (analyze).
- **I-1** drops `understand` (initially proposed as a third tag, removed because the evaluator does trend-detection-then-forecast-action, not foundational education; matches PR-C's pattern of leaving DTI patterns at `[analyze]` despite DTI being a foundational ratio).

**Implementation sequence:**

1. Plan first (this section). Codex review on the proposed tags.
2. Codex MCP implementation: edit the 5 `@register_pattern` decorators to add `cfp_domains` and `cfp_steps` arguments. Single commit.
3. Update `finance_cli/tests/test_cfp_schema.py` if it currently asserts these patterns have empty tags (it does as of `:121-125` per Codex's earlier batch-end review). Update assertions to expect the new tags.
4. Run the test suite. Confirm all green.
5. Commit.

**Estimated effort:** 30 minutes Codex implementation + Codex review round.

**Validation:**
- `python3 -m pytest finance_cli/tests/test_cfp_schema.py` passes.
- No behavior change in any pattern evaluator (visual diff confirms only decorator args added).
- Manual scan: each pattern's `cfp_domains` matches the domain its evaluator reasons over.

## Workstream B — Per-Skill Pattern Authoring (Ongoing)

**Goal.** Codify the pattern PR-C exemplified so subsequent coaching skills follow the same approach.

**Authoring sequence for skill-coupled patterns** (when designing a new coaching skill):

1. **Identify candidate triggers from the skill's playbook.** Walk the skill's phase arc; ask "what user state should fire engagement here?" Candidates: thresholds crossed, artifacts produced, user behavior departing from plan, time-since-last-action, opportunity moments.
2. **Write each candidate as a pattern spec** — pattern ID, evaluator description, severity (Move enum), payload shape, copy templates, CFP tags, KB topics referenced.
3. **Document data assumptions and detection limits up-front.** PR-C's `coach_debt_payoff.py:9` opens with explicit notes on what the evaluator assumes about input data shape, where the data comes from, and what the evaluator cannot detect. Capture these so the pattern's behavior is auditable when data structure shifts. Goes in module docstring or per-pattern docstring.
4. **Author the patterns alongside the skill PR** (or as a coupled follow-up PR — PR-C followed PR-B for `coach_debt_payoff`). Every pattern's evaluator gets BOTH positive tests (data shape that fires) AND negative tests (data shape that should NOT fire). PR-C's test file (`test_intervention_patterns_coach_debt_payoff.py`) is the worked example — each pattern has at least one fire case and one no-fire case, plus boundary cases at thresholds.
5. **Tag CFP fields from inception.** `cfp_domains` matches the topic the pattern fires alongside; `cfp_steps` matches the agent's intended use of the pattern's payload.
6. **Reference KB topics in the pattern's response copy** when the relevant topics exist. Keep copy lean — agent prompt-injection adds the context.

**Worked example: PR-C's 4 patterns.** Read `finance_cli/interventions/coach_debt_payoff.py` for the canonical example. Each of the 4 patterns is tightly coupled to a phase of `coach_debt_payoff`:

- `dti_threshold_36` and `dti_threshold_43` fire during diagnostic phase 0 (DTI band crossing) and reference the DTI thresholds from `general_principles.personal-financial-ratios.debt-to-income`.
- `minimum_only_payments` fires when the user has been on minimum payments for 3+ months and references the minimum-payment-trap math from `general_principles.credit-cards`.
- `constant_payment_violation` fires when the user's actual debt payment falls below the action-plan-committed amount; reads the action-plan artifact (skill-produced).

This level of coupling is unattainable through pre-harvested pattern catalogs.

**Where this content lives.** Workstream B is documented here (this plan) as the canonical reference. When a skill is designed (per `JOURNEY_DESIGN_TEMPLATE.md`), its plan should reference this section for pattern-authoring discipline.

**No formal schedule.** Workstream B is ongoing — each new coaching skill's PRs include its coupled patterns. Rate is whatever rate skills ship at.

## Workstream C — Signals Watch-List Scan (Ongoing Reference)

**Goal.** Catch general-financial-health signals that don't belong to any specific skill but should fire interventions across the system.

**Periodic activity, not a project.** Triggers:

- **Post-skill-PR.** When a coaching skill ships, scan `_findings_signals.md` for general-health signals adjacent to the skill's domain that didn't get coupled. Most won't matter; one or two might be worth standalone shipping.
- **Post-batch-distillation.** When a distillation batch ships (e.g., batch 2 covering housing topics), the new KB enables previously-empty-payload signals to ship. Scan for housing-domain general signals worth shipping.
- **Ad-hoc.** When a user-experience report or product-ops review surfaces a coverage gap, scan to see if the relevant signal is already cataloged in findings.

**Ship criteria for a watch-list signal becoming a standalone pattern:**

1. **Cross-skill demand.** The signal applies regardless of which coaching skill is engaged (or none). E.g., "credit utilization just spiked above 80%" applies whether the user is in debt-payoff, building-credit, or no skill.
2. **Supporting KB exists.** The pattern's response can reference KB content — not empty-payload.
3. **Severity warrants engagement.** The signal is substantive enough that surfacing it without a coupled skill is appropriate (vs. noise).
4. **Evaluator input is computable.** The signal can actually be evaluated from available product data (transaction tables, account balances, user profile, cached advisory results) without requiring a consuming-skill artifact. Many wiki-surfaced signals are conversational/non-structured ("client mentions guilt about a recent purchase") and can't be cleanly evaluated without skill-mediated context — those stay watch-list. If the signal needs an artifact (action plan, goal record, debt inventory) that only a skill produces, route the pattern back to Workstream B as skill-coupled.

**Worked example.** Take "credit utilization spiked above 80%" from `_findings_signals.md`. Apply criteria: (1) cross-skill demand ✓ (applies to debt-payoff, building-credit, or no skill); (2) supporting KB ✓ (`general_principles.credit-cards` covers utilization mechanics; `general_principles.building-credit` covers Maintain-stage utilization discipline); (3) severity ✓ (≥80% is materially score-damaging); (4) evaluator computable ✓ (utilization = card balance / card limit, both available from connected-account data). Ship as standalone pattern. Conversely, take "client expresses ambivalence about debt strategy choice" — fails criterion (4) because ambivalence detection requires conversational context only a skill provides; stays watch-list (or becomes skill-coupled if a skill needs it).

**Considered-not-shipping log.** When a scan rejects a candidate, record a one-line note in the commit message that ran the scan: "Considered: signal X — not shipping because [criterion failed]." Avoids re-evaluating the same signal in future scans. No formal artifact; commits are the audit trail.

**Most candidates won't ship.** That's correct. Signals findings is a record of "things noticed during wiki compilation that *might* trigger interventions" — most of those are skill-coupled (handled by Workstream B) or low-severity (filtered by the criteria above).

**Output.** Each scan produces a short list (1-3 candidate patterns to ship + a list of "considered, not shipping" with one-line rationale). No formal artifact; commits speak for themselves.

## Architecture-Doc Clarification

`docs/AGENT_COACHING_ARCHITECTURE.md` describes the four-track findings → four-layer composition. The "Signals findings → intervention engine catalog" framing implies a clean pipeline. Reality is messier. Worth a small clarification in the architecture doc:

> **Update needed:** in the §"The Four Findings Tracks" or §"Track Status" section, replace the "Signals findings → intervention engine catalog" framing with: "Signals findings are *one* input to per-skill pattern design (most patterns ship coupled to their consuming skill) plus a watch-list reference for cross-skill general-health gaps (Workstream C of `PLAN_INTERVENTION_TRACK.md`)."

This clarification has since landed in `docs/AGENT_COACHING_ARCHITECTURE.md`.

## Out of Scope

- **Retrieval integration.** When the retrieval-code track ships, intervention metadata becomes the join key for CFP-applicable retrieval. Until then, the prompt-injection path carries intervention payloads. Per CONTRACT.md "Downstream Dependencies."
- **Non-intervention surfaces.** Notifications, dashboards, action-queue UIs. Per `docs/COACHING_PLAYBOOK.md` the engine is not a notification system; this plan covers pattern definitions, not delivery surfaces.
- **Related-topic validator.** `scripts/validate_kb.py` now enforces reciprocal `related_topics` for graph-bearing KB namespaces; retrieval implementation remains on the retrieval-code track.
- **Backfilling tags on every future shipped pattern.** Workstream A is for the 5 pre-prework originals only. Future patterns ship CFP-tagged from inception per Workstream B.

## Dependencies

- **Knowledge track.** Patterns reference KB topics for response context. Workstream A's 5 originals shipped CFP-tagged in `e9b9e80`. Later CFP substrate work added tax, retirement, risk-insurance, estate, investment, professional-conduct, psychology, and additional general-principles KB topics, so old README-only namespace assumptions in this historical plan are no longer current. The durable rule remains: per-skill patterns should ship only when their consuming skill's KB substrate is available or the response can stand on prompt-injected payload alone.
- **Skill plans.** Workstream B is triggered by skill design. Each skill plan should specify its coupled patterns.
- **Signals findings file.** Workstream C reads `docs/afcpe/wiki/_findings_signals.md`.

## Adjustment Policy

- If Workstream A's CFP-tag backfill surfaces a pattern that genuinely doesn't fit the schema (e.g., its evaluator reasons over multiple domains and no single primary makes sense), flag to user; consider whether the pattern should split, the schema should grow, or the tag should be a multi-domain list.
- If Workstream B's per-skill authoring surfaces a recurring pattern shape across multiple skills (e.g., 3 skills each ship a "user dropped below their committed monthly amount" pattern), consider extracting a general-purpose pattern for cross-skill use.
- If Workstream C's scans consistently flag the same gap with no skill ever picking it up, that's a signal to ship the standalone pattern.

## Companion Docs

- `docs/AGENT_COACHING_ARCHITECTURE.md` — the four-track / four-layer model. To be clarified per §"Architecture-Doc Clarification" above.
- `docs/afcpe/wiki/_findings_signals.md` — the watch list (Workstream C reads this).
- `finance_cli/interventions/registry.py` — `CFPDomain` + `CFPProcessStep` enums, `@register_pattern` decorator, registry shape.
- `finance_cli/interventions/coach_debt_payoff.py` — canonical worked example for Workstream B.
- `docs/developer/PLAN_AFCPE_STAGE2_DISTILLATION.md` — the distillation methodology (Workstream B's KB-topic dependency lands here).
- `docs/developer/AFCPE_DISTILLATION_PLAYBOOK.md` — operating manual for distillation.
- `docs/knowledge/CONTRACT.md` — schema spec including the `cfp_domains` and `cfp_steps` fields the backfill targets.
