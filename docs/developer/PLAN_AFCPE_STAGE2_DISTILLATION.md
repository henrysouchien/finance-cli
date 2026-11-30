# AFCPE Stage 2 — Distillation Plan

Execution plan for the knowledge track: wiki articles → schema-compliant KB files in `finance_cli/data/knowledge/`. Slice-driven (not all-73-up-front); first batch unblocks `coach_debt_payoff`.

**Companion docs:**
- `docs/AGENT_COACHING_ARCHITECTURE.md` — the four-track / four-layer model. Read first; this plan does not re-explain composition.
- `docs/knowledge/CONTRACT.md` — schema spec. Authoritative for every frontmatter and structural decision.
- `docs/knowledge/TEMPLATE.md` — examples A-K for the schema; copy-paste starting points.
- `docs/knowledge/REGISTRY_LEGAL_BASIS.md` — controlled-vocabulary registry; expanded as new statutes surface.
- `docs/completed/PLAN_AFCPE_STAGE2_PREWORK.md` (SHIPPED) — schema-friction harvest that produced the current contract.
- `docs/completed/PLAN_SKILL_COACH_DEBT_PAYOFF.md` (parallel session) — defines batch 1 demand spec.
- `docs/afcpe/wiki/_findings_schema.md` — Stage 1 schema friction; harvested into CONTRACT.md but new friction may still surface during distillation.
- `docs/afcpe/wiki/{coaching,concepts,frameworks}/*.md` — source material.

## Status

- Stage 1 wiki: SHIPPED 2026-04-22 (73 articles).
- Stage 2 prework: SHIPPED 2026-04-28 (CONTRACT.md amendments + REGISTRY + TEMPLATE expansion + findings split).
- Architecture doc: SHIPPED 2026-04-29 (`docs/AGENT_COACHING_ARCHITECTURE.md`).
- This plan: SHIPPED / ADOPTED 2026-04-29 (`60c5048`, 3 Codex rounds). It is now the methodology spec for slice-driven KB distillation.
- Knowledge-track output: batch 1 shipped 2026-04-29 (10 KB topics + 2 referrals; `scripts/validate_kb.py` 12/12 OK; final review pass `c17c3c6`), and consolidated batch 2 shipped 2026-05-18 (4 KB topics + 1 referral + 12 `legal_basis` IDs; `scripts/validate_kb.py` 17/17 OK; cross-ref sweep `28eb624`, final fix `730c51b`). Future distillation remains slice-driven by concrete skill/signal demand.

## Why Slice-Driven

The wiki has 73 articles. Distilling all of them up front would burn 4-6 weeks before the agent gets any new knowledge. Slice-driven distillation produces the topics needed by the next coaching skill, ships them, and uses the working slice as forcing pressure to surface schema gaps and operational friction. CONTRACT.md says "expect friction signals from the first ~5 real files" and "after roughly ~20 files without new schema friction, treat the contract as stable" — slice-driven distillation respects that adjustment policy.

Trade-off: the KB grows in coaching-skill-priority order, not in CFP-domain-completeness order. Some `cfp/` domains will sit empty for a long time. Fine — empty domains are honest signals about what the agent can't help with yet.

## Scope

### In Scope (this plan)

- Distillation methodology — per-topic workflow, validation, review cadence, friction-budget handling.
- Batch 1 execution — 10 KB topics + 2 referrals + any required `legal_basis` registry expansion.
- Handoff to `coach_debt_payoff` — definition of "batch 1 done."

### Out of Scope (other plans / future tracks)

- Future batches (batch 2+). Sketched at the end; planned per coaching skill.
- Retrieval implementation. CONTRACT.md "Downstream Dependencies" — retrieval-code track.
- `related_topics` reciprocity validator — delivered in `scripts/validate_kb.py`; retrieval implementation remains downstream.
- Intervention catalog expansion. Signals harvest (`_findings_signals.md`) → separate plan.
- Artifact roadmap. Artifacts harvest (`_findings_artifacts.md`) → separate plan.
- Per-skill playbooks beyond `coach_debt_payoff`. Per-skill plans.
- Wiki source rewrites. Wiki is the intermediate compilation layer; distillation paraphrases for the schema layer.

## Batch 1 Definition

Accept the parallel session's table from `PLAN_SKILL_COACH_DEBT_PAYOFF.md` §"Stage 2 KB Minimum (10 Topics + 2 Referrals)" verbatim as the batch-1 spec. Do not re-litigate which topics get distilled; do validate each topic's claimed frontmatter against CONTRACT.md as part of the per-topic workflow.

**10 KB topics** (all primary `general_principles`):

| Wiki source | `topic_id` | Filename |
|---|---|---|
| `concepts/debt-reduction-strategies.md` | `general_principles.debt-reduction-strategies` | `cfp/general_principles/debt-reduction-strategies.md` |
| `concepts/personal-financial-ratios.md` (DTI) | `general_principles.personal-financial-ratios.debt-to-income` | `cfp/general_principles/personal-financial-ratios-debt-to-income.md` |
| `concepts/personal-financial-ratios.md` (liquidity) | `general_principles.personal-financial-ratios.liquidity` | `cfp/general_principles/personal-financial-ratios-liquidity.md` |
| `concepts/cash-flow-statement.md` | `general_principles.cash-flow-statement` | `cfp/general_principles/cash-flow-statement.md` |
| `concepts/spending-plan.md` | `general_principles.spending-plan` | `cfp/general_principles/spending-plan.md` |
| `concepts/bankruptcy.md` | `general_principles.bankruptcy` | `cfp/general_principles/bankruptcy.md` |
| `concepts/debt-default-and-collections.md` | `general_principles.debt-default-and-collections` | `cfp/general_principles/debt-default-and-collections.md` |
| `concepts/credit-cards.md` | `general_principles.credit-cards` | `cfp/general_principles/credit-cards.md` |
| `concepts/consumer-credit-types.md` | `general_principles.consumer-credit-types` | `cfp/general_principles/consumer-credit-types.md` |
| `concepts/building-credit.md` | `general_principles.building-credit` *or* `general_principles.credit-building` (RESOLVE AT FILE 1 — see preflight below) | `cfp/general_principles/building-credit.md` *or* `credit-building.md` |

**2 referrals:**

| `topic_id` | Filename |
|---|---|
| `referrals.nfcc` | `referrals/nfcc.md` |
| `referrals.fcaa-member-agency-finder` | `referrals/fcaa-member-agency-finder.md` |

**Note on `personal-financial-ratios` 1:N split.** The parallel session's table calls this 1:N per A3 (different intervention join keys: DTI triggers debt-planning interventions, liquidity triggers emergency-fund interventions). Apply the split.

**Note on `building-credit` topic_id naming conflict.** The parallel session's table proposes `general_principles.building-credit` (filename `building-credit.md`); the wiki source's own decomposition annotation proposes `general_principles.credit-building` (filename `credit-building.md`). Resolve at file 1 alongside the legal_basis preflight. Recommendation: keep `building-credit` (matches the wiki article's own filename, more user-facing terminology, and matches the parallel session's plan to minimize cross-doc churn). If `credit-building` is chosen, update the parallel session's plan reference after merge.

**`legal_basis` preflight (decisions before authoring batch 1).** Each row is a registry expansion or naming reconciliation that must be resolved before or at file 1, not deferred to per-topic discovery:

| ID | Status | Rationale | Decide at |
|---|---|---|---|
| `us_federal:croa` | NEW — add to REGISTRY_LEGAL_BASIS.md | Credit Repair Organizations Act; cited explicitly by `building-credit` (credit-repair scam prohibitions). Candidate for `debt-reduction-strategies` if credit-repair scam content remains explicit in that topic; verify when authoring. | File 1 |
| `us_federal:title_11` vs `us_federal:bankruptcy_code` | RECONCILE — registry currently uses `us_federal:title_11`; parallel session table uses `us_federal:bankruptcy_code` | Pick one canonical name. Recommendation: keep `us_federal:title_11` (matches USC-naming pattern of `irc_121`/`irc_108`). Update parallel session's plan after merge if needed. | File 1 |
| `us_state:*:debt_sol` | NEW — add to registry | State debt statute-of-limitations periods; cited by `debt-default-and-collections`. Per-state values would live in jurisdiction-keyed topics if needed. | File 1 |
| `us_federal:bapcpa` | NEW — add to registry | Bankruptcy Abuse Prevention and Consumer Protection Act (2005); cited by `bankruptcy` for means-test + credit-counseling course requirements | File 1 |
| `us_federal:erisa` | CONDITIONAL | Cited by `bankruptcy` only if retirement-account protection content stays in that topic. If the protection content is offloaded to a future retirement-domain topic, drop. | File 1 |

Add new entries to `REGISTRY_LEGAL_BASIS.md` in the same commit as the first citing topic. The preflight is a hard gate: complete before authoring file 1.

## Per-Topic Workflow

For each topic in the batch:

### 1. Read source

- Open the wiki source article (e.g., `docs/afcpe/wiki/concepts/debt-reduction-strategies.md`).
- If the article has a "Stage 2 decomposition" annotation block, read it — the annotation specifies the recommended primary domain, secondary domains, multi-domain routing rule (1-5), `scope` value, `legal_basis` candidates, and any 1:N split rationale.
- **If the article does NOT have a decomposition block** (Stage 1 didn't author them on every article — `personal-financial-ratios`, `cash-flow-statement`, and `spending-plan` are confirmed-missing examples), derive boundary, domain, scope, and legal_basis from: (a) the article body itself, (b) CONTRACT.md routing rules, (c) the consuming skill plan's table (`PLAN_SKILL_COACH_DEBT_PAYOFF.md` §"Stage 2 KB Minimum" for batch 1). Document any inferred decision in the KB topic body or in the per-topic Codex review note so the inference is auditable.

### 2. Decide topic boundary

- If 1:1 with wiki article → one KB topic.
- If 1:N per A3 (different join keys, audiences, or temporal splits) → multiple KB topics. Document the split rationale in the body of each split topic.
- If multi-domain → apply the 5-rule routing hierarchy from CONTRACT.md "Multi-Domain Topic Routing." Most batch-1 topics are Rule 1 (single-domain).

### 3. Determine `topic_id` and filename

- `topic_id` follows dotted segments with kebab-case inside each segment.
- Filename derives from the suffix after the namespace/primary-domain prefix; dots become dashes; `.md` appended. Examples in CONTRACT.md "Filename Convention."

### 4. Write frontmatter

Required fields (per CONTRACT.md schema table):

- `topic_id`
- `cfp_domains` — primary first; secondary optional. Apply the primary-domain "fundamental category" rule (A2).
- `cfp_steps` — at least one for `cfp/` topics.
- `depth` — `foundational` / `intermediate` / `advanced`.

Conditional / optional fields:

- `scope` (B1) — `vocabulary` / `framing_only` / `full`. Apply the precedence rule from CONTRACT.md.
- `specialist_resources` (B1) — list, only when scope is non-`full` (typically) or when the topic surfaces specialists as resources.
- `legal_basis` (B2) — list of `us_federal:*` or `us_state:*:*` IDs from `REGISTRY_LEGAL_BASIS.md`. If a needed ID is absent, add it to the registry in the same commit as the citing topic.
- `refresh_cadence` (B8) — `annual_regulatory` / `event_driven_regulatory` / `market_current` / `industry_practice_shift` / `static`. Default `static` if absent.
- `effective_date` / `expires_at` — for time-sensitive content.
- `jurisdiction` — `us_federal` is default if absent.
- `sources` (B3) — provenance-prefixed entries: `AFCPE: ...`, `Federal law: ...`, `Industry convention: ...`, `External: ...`. Both frontmatter and body Sources section use the same prefix convention.
- `related_interventions` — pattern IDs like `B-2`, `T-3`, if any registered intervention targets this topic. Defer if unclear; add when intervention harvest catches up.
- `related_advisory_tools` — MCP advisory tool IDs (e.g., `advisory_debt_vs_invest`).
- `related_topics` — KB `topic_id` values. Bidirectional invariant for cfp/afcpe/cashnerd edges; populate AFTER sibling topics in the batch are drafted (so reciprocal entries can be added in both files in the same commit).
- `referrals` — list of `referrals.{id}` entries if the topic surfaces external resources.

### 5. Write body

Per `docs/knowledge/TEMPLATE.md` examples:

- Opening paragraph — summary.
- `## Key Concepts` — main content.
- `## Practical Application` — coaching application.
- `## Sources` — provenance-prefixed entries matching frontmatter.

For framing-only topics, add a `## Hand-Off Discipline` section per TEMPLATE Section G.

For 1:N split topics, add a brief "Why split" note in the body so future readers understand the cardinality.

### 6. Cross-reference

- After all 10 batch topics are drafted in a working set, fill in `related_topics` with reciprocal entries.
- **Edges only to existing files.** `related_topics` may reference KB files that exist in the current batch or were authored in prior batches. For relationships to topics that haven't been distilled yet (future batches), use inline body links / `<!-- TODO: add related_topics edge once <topic_id> is distilled -->` comments instead. The graph must not carry dangling edges to nonexistent files; `scripts/validate_kb.py` rejects them, and retrieval expansion would fail at runtime.
- **Referral edges added with their referral files.** The `referrals: [...]` field on a concept topic only references referral files that exist (or are being created in the same commit). For batch 1, the 2 referral files (nfcc, fcaa-member-agency-finder) are authored before or alongside the citing concept topics. Referral side does NOT reciprocate (per CONTRACT.md exemption).
- Don't over-link siblings. Per CONTRACT.md Multi-Domain Topic Routing edge discipline: declare an edge only when there's a real content relationship.

### 7. Validate

Validator-backed checks:

- **Frontmatter schema** — every required field present; every value-typed field uses a value from the schema table or an allowed enum.
- **Reciprocity** — every `related_topics` edge in cfp/afcpe/cashnerd is declared in both files. Referral edges via `referrals: [...]` are unidirectional and exempt.
- **Source provenance parity** — frontmatter `sources` prefixes match the body Sources section's prefixes.
- **Filename ↔ topic_id consistency** — derived filename matches actual filename.
- **Registry completeness** — every `legal_basis` ID exists in `REGISTRY_LEGAL_BASIS.md` (or is added in the same commit).
- **Specialist enum** — every `specialist_resources` value is in the inline CONTRACT.md enum.
- **Refresh cadence** — value is one of the five enum options or absent.

**Lightweight smoke-check tooling.** Manual reciprocity checking is fragile at KB scale. `scripts/validate_kb.py` performs the mechanical checks above: parseable YAML frontmatter, required fields populated, enum values valid, filename ↔ `topic_id`, legal_basis IDs exist in registry, and reciprocal `related_topics` among graph-bearing namespaces. It catches typos and schema-skew before they accumulate.

**Timing.** Run it: (a) locally during authoring (treat as a fast lint), (b) as part of the file 1 / file 5 / batch-end Codex review prompts (Codex runs the script and includes its output), (c) as a pre-commit step if a hook is configured.

## Authoring Conventions (refined from batch 1 files 1-5)

The friction-budget review at file 5 surfaced four authoring patterns that emerged consistently across the first five distilled topics. None require CONTRACT.md amendment; all are codified here as authoring guidance to apply from file 6 onward (and retroactively if friction surfaces during the batch-end review).

**A. `cfp_steps` selection by topic shape.** Tag steps by the topic's primary retrieval use, not by every section present in the body:

- **Diagnostic / measurement topics** (cash-flow-statement, ratios) → `[understand, analyze, monitor]`. Used when the agent reads the topic to evaluate the user's current state.
- **Action-plan / forward-looking topics** (spending-plan; future: action-plan-strategies) → `[develop, implement, monitor]`. Used when the agent uses the topic to construct or execute a plan.
- **Taxonomy / vocabulary topics** (consumer-credit-types) → `[understand, analyze]`. Used when the agent uses the topic to categorize or interpret a situation.
- Avoid `identify` unless the topic genuinely involves goal identification (the CFP step is reserved for goal selection, not artifact-level discovery of a gap).

**B. Source provenance — AFCPE-first rule.** When the AFCPE source carries a benchmark, recommendation, or convention, cite `AFCPE:` even if the benchmark is also industry-standard. Use `Industry convention:` only for benchmarks the AFCPE source explicitly does NOT carry (e.g., DTI's 36% / 43% lender ranges, which the wiki source flags as "lender conventions, not AFCPE-specific"). Same prefix applies in both frontmatter `sources` and body Sources section per B3.

**C. Default body sections.** Default section set: `## Key Concepts`, `## Practical Application`, `## Common Pitfalls`, `## Sources`. Topic-specific headings (e.g., `## Three Types of Consumer Credit`, `## Budgeting Strategies`) may replace `## Key Concepts` when they are clearer for the topic's content. `## Worked Example` is dedicated for formula or math-heavy topics; inline worked examples are acceptable for concept-only topics. Other sections (e.g., `## Recommended Range`, `## Acceleration Clause`) are added when the content warrants — variation is appropriate.

**D. Inline cross-reference convention.** Body uses `topic_id` references for siblings that exist in the current batch or were distilled in a prior batch (e.g., file 3 references `general_principles.personal-financial-ratios.liquidity`). Body uses narrative references ("see net worth statement") for topics not yet distilled. Frontmatter `related_topics` stays empty until the step 6 cross-reference sweep.

These conventions apply going forward without halting the batch. If files 1-5 need adjustment to match (e.g., a misclassified provenance prefix), fix as encountered — do not require a re-review pass.

## Friction-Budget Gates

CONTRACT.md "Adjustment Policy" — friction-budget protocol applies:

- **File 1 (smoke).** Hard gate. After authoring file 1, send to Codex for smoke review (correctness, schema alignment, paraphrase quality vs. wiki source). If new friction surfaces, halt and amend CONTRACT.md before continuing.
- **File 5 (friction-budget checkpoint).** Hard gate. Send files 1-5 to Codex for friction-budget review. Codex specifically scrutinizes: did any topic require interpretation beyond what CONTRACT.md specifies? Are there schema gaps the contract doesn't address? Are sources/legal_basis/scope decisions consistent across the five files? If new friction surfaces, halt, amend CONTRACT.md, re-review files 1-5, then resume.
- **Batch end (full review).** Hard gate. After all 12 files (10 topics + 2 referrals), send the batch as a unit to Codex for full review. Verify reciprocity, source provenance, registry completeness, schema compliance.
- **20-file stability checkpoint.** When cumulative distillation count crosses 20 files without new contract amendments, declare the contract stable. (Batch 1 is 12 files; this checkpoint lands during batch 2 or 3.)

When friction halts distillation:

1. Document the friction in `docs/afcpe/wiki/_findings_schema.md` as a new entry.
2. Decide A-bucket / B-bucket / C-bucket per the prework conventions.
3. Amend CONTRACT.md per the adjustment policy.
4. Codex round on the amendment until PASS.
5. **Migrate previously-distilled files to the amended contract before resuming.** This is stronger than "re-review" — if the amendment renames a field, changes an enum value, splits or renames a topic_id segment, or alters a frontmatter convention, every already-authored file must be edited to match before any new file is authored. Inconsistent frontmatter across files is not acceptable, even temporarily. This aligns with CONTRACT.md "Adjustment Policy" — "clean up the affected files immediately."
6. Codex round on the migrated prior files until PASS (re-running the per-batch checkpoint review).
7. Resume distillation against the amended contract.

## Cross-Cutting Deliverables (Batch 1)

- **2 referral files** in `referrals/` (nfcc, fcaa-member-agency-finder). Frontmatter schema per CONTRACT.md B4.
- **`REGISTRY_LEGAL_BASIS.md` expansion** — add at least `us_federal:croa`. Reconcile the bankruptcy code naming.
- **Reciprocity application** — `related_topics` edges between batch topics added in a single sweep after all topics drafted.
- **`_findings_schema.md` annotations** — append "Distilled YYYY-MM-DD into <topic_id>" notes on entries whose source articles became batch-1 topics.

## Authoring & Review Discipline

**Claude authors topic content.** Distillation is content paraphrase from a source Claude has compiled (Stage 1 wiki) using a schema Claude has just defined (prework). Authoring discipline:

- Read the wiki source + Stage 2 annotation as the spec for what the topic should say.
- Paraphrase aggressively per AFCPE copyright guardrails (15-word direct-quote cap, substantially different wording).
- Apply CONTRACT.md verbatim — frontmatter fields, naming, file location, source provenance.
- Don't introduce material new content beyond what the wiki source carries.

**Codex reviews.** Three checkpoints per batch (file 1, file 5, batch end). Review prompt scrutiny:

- Schema compliance against current CONTRACT.md.
- Source paraphrase accuracy (no hallucinated facts; faithful to wiki source).
- Cross-reference reciprocity.
- New friction surfaces (any required interpretation beyond CONTRACT.md spec).

**Why Claude authors and Codex reviews, inverting the prework pattern.** Distillation is content paraphrase, not code change. The author needs context on the wiki source + the schema; the reviewer benefits from a fresh read against the contract. Pre-work used "Codex implements" because pre-work was schema design (a code-shaped artifact). Distillation is content production from existing artifacts.

## Handoff Signal — "Batch 1 Done"

Batch 1 is done when ALL of the following hold:

1. All 10 KB topics + 2 referral files exist at the expected paths.
2. `git status` is clean (commits cover the new files + registry expansion).
3. Manual reciprocity check passes (every cross-namespace `related_topics` edge declared in both files).
4. Manual schema compliance check passes (frontmatter required fields populated, enum values valid, source provenance parity).
5. `scripts/validate_kb.py` smoke check passes (no parse errors, no missing required fields, no invalid enum values, no orphan registry references).
6. Codex batch-end review returns PASS (or PASS-WITH-EDITS that's been resolved).
7. `_findings_schema.md` either has no new friction entries, or new friction has been resolved per the friction-budget protocol with CONTRACT.md amended and prior files migrated.
8. **Parallel-plan drift re-check** — re-read `PLAN_SKILL_COACH_DEBT_PAYOFF.md` §"Stage 2 KB Minimum (10 Topics + 2 Referrals)" right before declaring done. If the parallel session has updated the table mid-batch, reconcile (either by amending the relevant batch-1 files or by flagging unresolved drift to the user). Confirm no unresolved drift before declaring done.
9. `docs/planning/TODO.md` updated: distillation batch 1 SHIPPED row; `coach_debt_payoff` row no longer blocked on KB topics.
10. Memory file `project_afcpe_coaching_skills.md` updated to reflect batch 1 done; "Next" section points at batch 2.

When all 10 hold, `coach_debt_payoff` is unblocked and can begin its own implementation track.

## Future Batches (Sketch Only)

Order is driven by which coaching skill is next, not by CFP-domain completeness. Likely candidates after batch 1:

- **Batch 2 — emergency-fund / liquidity skill.** Already partially-covered by batch 1's liquidity ratio topic; might need ~5 additional topics from M3 (cash-flow), M4 (employee benefits), M5 (short-term financing).
- **Batch 3 — major-purchase skill (housing or vehicle).** Most M6 housing topics + a few M5 credit-product topics.
- **Batch 4 — retirement readiness skill.** All M9 retirement topics + cross-references to M4 employee benefits + M8 investment fundamentals.
- **Batch 5 — tax planning skill.** M4 tax topics with year-specific topic introduction (first time the year-coexistence trigger logic from B5 fires).

Each batch gets its own per-skill plan + this distillation plan as the methodology reference. The friction-budget protocol persists across batches: if new friction surfaces in batch 3, halt and amend.

## Open Questions to Revisit During Distillation

Items in CONTRACT.md "Open Questions" appendix get re-evaluated when batch context surfaces them:

- **Asset-classes split-vs-consolidate.** Surfaces in M8 batch (investment skill, batch 4 likely). Defer until then.
- **Multi-arc framework structure.** Authoring guidance only; not a contract question. Re-check during M9 batch (retirement + estate).
- **`bankruptcy_code` vs `title_11` registry naming.** Decide at file 1 of batch 1; document decision in CONTRACT.md or registry comment.

## Adjustment Policy

- If new schema friction surfaces during distillation: halt, document, amend CONTRACT.md, re-review prior files, resume.
- If a topic resists distillation (the wiki source isn't faithfully translatable into the schema as-written): flag to user; may indicate a wiki-source gap (re-fetch accordion content?) or a schema gap (B-bucket addition to CONTRACT.md).
- If batch 1 review surfaces ambiguity that the parallel session's table didn't anticipate (e.g., the DTI/liquidity split produces two topics that share too much content): flag to user; decide whether to merge back to 1:1 or keep the split. Document the decision in the topic body.
- If the friction-budget review at file 5 shows zero new friction: declare partial-stability for this batch; full stability waits for the cumulative-20-file checkpoint.
- If `coach_debt_payoff` plan changes the topic list mid-batch: halt and re-scope. Don't distill to a moving target.

## Workflow per Batch

1. **Plan first.** This doc covers methodology; per-batch topic list comes from the consuming skill's plan.
2. **Draft each topic.** Claude authors per the per-topic workflow above.
3. **Codex review at the three checkpoints.** Iterate to PASS.
4. **Commit per topic or per logical group.** Use specific staging; HEREDOC commit messages with `Co-Authored-By: Claude Opus 4.7 (1M context) <noreply@anthropic.com>`. Never `git add -A`.
5. **Validate handoff signal.** All 10 conditions above.
6. **Update TODO + memory.** Reflect batch SHIPPED status.
7. **Hand off.** The consuming skill plan's implementation track unblocks.

## What This Plan Does Not Cover

- The coach_debt_payoff skill itself. That's `PLAN_SKILL_COACH_DEBT_PAYOFF.md` (parallel session).
- Future batches' topic lists. Each consuming skill plan defines its own.
- Retrieval implementation. Retrieval-code track.
- Intervention catalog expansion. Signals harvest plan.
- Artifact roadmap. Artifacts harvest plan.
- Per-topic content beyond what the wiki source already carries. Distillation is paraphrase, not new authorship.
