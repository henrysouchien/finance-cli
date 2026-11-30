# AFCPE Distillation Playbook

Operating manual for running an AFCPE Stage 2 distillation batch. Companion to `PLAN_AFCPE_STAGE2_DISTILLATION.md` (the methodology spec) and `AFCPE_WIKI_PLAYBOOK.md` (the Stage 1 compilation manual).

This doc captures hard-won operational knowledge from **batch 1** (debt-payoff slice, shipped 2026-04-29). When picking up a future batch in a fresh session, read this first.

## Companion Reading

- **`PLAN_AFCPE_STAGE2_DISTILLATION.md`** — the *what* and *why* (friction-budget protocol, authoring conventions, handoff signal definition). Authoritative for methodology.
- **`docs/AGENT_COACHING_ARCHITECTURE.md`** — the four-track / four-layer composition model. Shows where distilled topics fit at runtime.
- **`docs/knowledge/CONTRACT.md`** — the schema spec. Authoritative for every frontmatter and structural decision.
- **`docs/knowledge/TEMPLATE.md`** — examples A-K for the schema; copy-paste starting points.
- **`docs/knowledge/REGISTRY_LEGAL_BASIS.md`** — controlled-vocabulary registry; expanded as new statutes surface.
- **The consuming skill plan** (e.g., `PLAN_SKILL_COACH_DEBT_PAYOFF.md` for batch 1) — defines KB demand for the batch.

## Pre-Batch Checklist

Before authoring file 1 of a new batch:

1. **Read the consuming skill plan** — find its "Stage 2 KB Minimum" or equivalent section; that table defines the batch's demand spec.
2. **Build / verify `scripts/validate_kb.py`** is current. Built in `db14654` for batch 1; should already exist for subsequent batches.
3. **Run a `legal_basis` preflight.** Walk every topic in the batch's spec; identify which `legal_basis` IDs are needed. For each:
   - If already in `REGISTRY_LEGAL_BASIS.md` → use as-is.
   - If missing → add a new entry to the registry **before file 1**, with rationale.
   - If parallel session's spec proposes a name not matching the registry → reconcile (registry-canonical wins; document the reconciliation).
4. **Resolve any `topic_id` naming conflicts** between the consuming skill's spec and the wiki source's Stage 2 decomposition annotation. Surface to user as a hard decision; the user owns the call.
5. **Verify reading path is clear.** Confirm no parallel-session file in working tree is modifying CONTRACT.md / TEMPLATE.md / REGISTRY (rare but worth checking).

**Worked example from batch 1:**

The legal_basis preflight produced this table (5 decisions resolved at file 1):

| ID | Status | Rationale |
|---|---|---|
| `us_federal:croa` | NEW | Cited explicitly by `building-credit` (credit-repair scam protections). |
| `us_federal:title_11` vs `us_federal:bankruptcy_code` | RECONCILE | Registry uses `us_federal:title_11`; parallel session proposed `bankruptcy_code`. Kept `title_11` (matches USC-naming pattern of `irc_121`/`irc_108`). |
| `us_state:*:debt_sol` | NEW | State debt SOL cited by `debt-default-and-collections`; family-pattern wildcard. |
| `us_federal:bapcpa` | NEW | Cited by `bankruptcy` for means-test + BAPCPA-required courses. |
| `us_federal:erisa` | CONDITIONAL | Cited by `bankruptcy` for retirement-asset protection. Kept (content stayed in topic). |

Plus one topic_id naming conflict (`building-credit` vs `credit-building`) — user approved `building-credit` to match wiki filename + parallel session.

## Per-Batch Lifecycle

Sequence of phases for a batch (assume N topics + M referrals):

1. **Pre-batch checklist** (above).
2. **File 1 authoring + smoke gate.** Author the simplest topic in the batch (low complexity, no `legal_basis`, no `specialist_resources`, foundational depth). Sequence: **author → validate → commit (initial) → Codex smoke review.** If review returns PASS-WITH-EDITS, land fixes as a follow-up commit before moving to file 2; if HALT, halt the batch and amend CONTRACT.md per the friction-budget protocol. Don't proceed to file 2 until smoke review is PASS (with or without follow-up fixes).
3. **Files 2 through ~floor(N/2) authoring.** No formal Codex gates between. Validator after each. User-checkpoints between if running interactively. Each file is its own author → validate → commit cycle.
4. **File 5 friction-budget gate.** Codex reviews files 1-5 collectively for accumulated friction. PASS / PASS-WITH-DOCUMENT / HALT.
   - PASS-WITH-DOCUMENT typical at first batch — codify surfaced patterns as authoring conventions in distillation plan.
   - HALT requires CONTRACT.md amendment + migration of files 1-5 before resuming.
5. **Mid-batch authoring fixes** if friction-budget surfaces them. Patch files 1-5 to amended conventions; re-validate.
6. **Files ~floor(N/2)+1 through N authoring.** Apply the codified conventions. Validator after each.
7. **Referral files authoring.** Single-segment topic_ids in `referrals/`. Frontmatter required-field set per CONTRACT.md B4.
8. **Step 6 cross-reference sweep.** Add `related_topics` reciprocal edges across graph-bearing KB topics; add `referrals: [...]` field on concept topics that surface referral files. Run `scripts/validate_kb.py`, which enforces reciprocal `related_topics` for `cfp/`, `afcpe/`, and `cashnerd/` while keeping referral-file `related_topics` as non-traversed metadata.
9. **Batch-end Codex review.** Whole batch + cross-references + provenance + content fidelity. PASS / PASS-WITH-EDITS / HALT.
10. **Batch-end fixes** per Codex round 1.
11. **Codex round 2** to confirm fixes. PASS.
12. **Handoff signal validation.** 10-condition checklist (see PLAN_AFCPE_STAGE2_DISTILLATION.md §Handoff Signal — Batch 1 Done).
13. **TODO.md + memory file updates.** Mark batch SHIPPED; update Next pointer.

## Per-Topic Workflow (Operating Notes)

Refined from batch 1's 12-file run. The 7-step workflow from PLAN_AFCPE_STAGE2_DISTILLATION.md applies; these are the operating notes that reduce friction.

**Step 1 — Read source.** Wiki article + Stage 2 decomposition annotation if present. Three cases:

- **Annotation present and substantive.** Full guidance: primary domain, secondary domains, multi-domain routing rule, scope value, legal_basis candidates, 1:N split rationale (and possibly a topic_id naming proposal). Use it. **Examples in batch 1:** `consumer-credit-types`, `building-credit`, `bankruptcy`, `debt-default-and-collections`, `debt-reduction-strategies`, `credit-cards` — each had a substantive annotation block. Author still validates against the consuming skill table; substantive divergences flagged at batch-end review (batch 1 had three: bankruptcy legal_basis expansion, debt-default state-family addition, debt-reduction-strategies legal_basis omitted then re-added).
- **Annotation present but minimal.** Partial guidance — e.g., primary domain stated but no scope or legal_basis; or 1:N split flagged without specifying boundary. Use what's there; derive the rest from (a) article body, (b) CONTRACT.md routing rules, (c) consuming skill spec. Document inferred pieces in the topic body or commit message so the inference is auditable. Hypothetical for batch 1; expect this case in future batches when a Stage 1 annotator captured one dimension but not all.
- **Annotation missing entirely.** Derive boundary, domain, scope, and legal_basis from the article body + CONTRACT.md + consuming skill spec. Most aggressive inference path — flag clearly in commit message that no source-side annotation existed and document the full reasoning. **Examples in batch 1:** `cash-flow-statement`, `spending-plan`, `personal-financial-ratios` — none had Stage 2 annotations; everything was inferred.

**Step 4 — Frontmatter.** Apply the **Authoring Conventions** from PLAN_AFCPE_STAGE2_DISTILLATION.md §Authoring Conventions:
- **A.** `cfp_steps` selection: diagnostic/measurement → `[understand, analyze, monitor]`; action-plan → `[develop, implement, monitor]`; taxonomy → `[understand, analyze]`. Avoid `identify` (reserved for goal selection).
- **B.** AFCPE-first source-provenance rule: cite `AFCPE:` when source carries the benchmark, even if also industry-standard.
- **C.** Default body sections: Key Concepts (or topic-specific replacement) / Practical Application / Common Pitfalls / Sources.
- **D.** Inline cross-references: use `topic_id` for existing/current-batch siblings, narrative for not-yet-distilled.

**Frontmatter discipline learnings:**

- `legal_basis` decoration is often more thorough than the parallel-session-table proposes. Verify against actual content. Batch 1 diverged from parallel session on 3 topics: `bankruptcy` added 4 statutes (BAPCPA, ERISA, FCRA, IRC §108) beyond the proposed `[bankruptcy_code]`; `debt-default-and-collections` added the state-family wildcard; `debt-reduction-strategies` initially omitted entirely, then corrected during batch-end review to add `[us_federal:irc_108]`.
- `specialist_resources` should match what the body's Hand-Off Discipline section actually routes to. If the body routes to "consumer-rights attorney" as well as bankruptcy attorney, the field needs both `attorney` and `bankruptcy_attorney`.
- Be precise about which statute anchors which content. Batch 1 made an ERISA-vs-IRA error on bankruptcy — ERISA covers ERISA-qualified employer plans (401(k), pension); IRA bankruptcy protection is BAPCPA / Bankruptcy Code §522 territory, not ERISA. Codex caught it at batch-end review. Lesson: verify each `legal_basis` ID actually anchors content the topic discusses, not just adjacent content.
- Source-provenance prefix discipline:
  - `AFCPE:` for AFCPE-source content (including benchmarks reproduced by AFCPE per the AFCPE-first rule).
  - `Federal law:` for federal statutes AND federal regulations (Reg Z, Reg X, Dodd-Frank QM rule, etc.).
  - `Industry convention:` for benchmarks the AFCPE source explicitly does NOT carry (e.g., DTI's 36%/43% which the wiki source flags as "lender conventions, not AFCPE-specific").
  - `External:` for state law, IRS regulations not anchored elsewhere, NFCC/FCAA org references, FICO documentation, CFPB/FTC complaint surfaces.

**Step 5 — Body.** Default section set is loose; topics shape around their content. The riskiest scope value is `framing_only` — those topics need a dedicated **Hand-Off Discipline** section listing the specific decisions that route to specialists (TEMPLATE.md Section G pattern).

**Step 6 — Cross-references** are deferred to the post-authoring sweep. Don't add `related_topics` frontmatter incrementally during authoring; wait until all topics in the batch exist. Inline body references using `topic_id` for current-batch siblings or narrative text for future-batch references are fine during authoring (CONTRACT.md allows inline body links as narrative; only frontmatter `related_topics` is a graph edge).

## Friction-Budget Gate Operations

Three gates per batch. How to actually run each:

### File-1 Smoke Gate

**When.** Immediately after file 1 is authored, validated, and committed (the initial commit; before authoring file 2).

**Codex prompt structure.** Read the file, the wiki source, CONTRACT.md, TEMPLATE.md, the distillation plan, and the consuming skill table. Specifically scrutinize:

- Schema compliance (beyond mechanical checks the validator already covers).
- Paraphrase faithfulness vs. wiki source.
- Source provenance prefix application.
- Body content scope and structure.
- Coverage gaps vs. wiki.
- Cross-reference handling (deferred to step 6 sweep).
- Friction signals — anything requiring interpretation beyond what CONTRACT.md / TEMPLATE.md / distillation plan specifies.

**Outcome.** PASS = continue. PASS-WITH-EDITS = small fixes. HALT = friction warrants CONTRACT.md amendment.

### File-5 Friction-Budget Gate

**When.** After file 5 is authored, validated, and committed.

**Codex prompt structure.** Read all 5 files together + sources + CONTRACT.md + distillation plan. Look for **patterns that emerge ACROSS the 5 files**, not single-file issues:

- Recurring schema friction (CONTRACT.md gaps that authors had to interpret around).
- Source provenance consistency.
- Body structure flexibility — appropriate variation vs. inconsistency that hurts retrieval.
- Wiki-to-topic split signaling.
- Cross-reference handling.
- Coverage gaps + over-aggressive paraphrasing.
- Anything that should warrant a CONTRACT.md amendment, a TEMPLATE.md addition, or distillation-plan authoring-guidance update.

**Outcome.**
- **HALT** = schema gap requiring amendment + migration of files 1-5.
- **DOCUMENT** = pattern is consistent in practice; codify as authoring guidance in distillation plan.
- **ACCEPT** = variation is appropriate; no action.

**Batch 1 outcome:** PASS-WITH-DOCUMENT. Four conventions codified. One mid-batch authoring fix (liquidity provenance correction).

### Batch-End Gate

**When.** After all batch files exist, cross-reference sweep is complete, and validator passes.

**Codex prompt structure.** Read all N+M files + sources + CONTRACT.md + distillation plan + consuming skill spec. Substance focus, not mechanical checks:

- Cross-reference reciprocity (sample, e.g., a high-edge topic and verify each target reciprocates).
- Source-provenance discipline (B3 four-prefix in both frontmatter and body).
- AFCPE-first rule application.
- `legal_basis` divergences from consuming skill spec — defensible or over/under-decoration?
- `scope` and `specialist_resources` discipline (especially Hand-Off Discipline section content for `framing_only` topics).
- Wiki paraphrase fidelity.
- Coverage for the consuming skill (is anything load-bearing missing?).

**Outcome.** PASS / PASS-WITH-EDITS / HALT. PASS-WITH-EDITS is typical first round; iterate to PASS.

**Batch 1 outcome:** PASS-WITH-EDITS round 1 → 5 fixes → PASS round 2.

## Cross-Reference Sweep Mechanics

After all batch topics exist:

1. **Identify legitimate edges.** Walk every topic; for each, list other topics whose content it explicitly references. An edge is legitimate when at least one topic *explicitly references the other's content*, not just shares a thematic connection.

2. **Don't over-link siblings.** Per CONTRACT.md edge discipline: declare an edge only when there's a real content relationship. Topics that came from the same wiki module aren't automatically linked; topics that reference the same statute aren't automatically linked.

3. **Add reciprocal edges.** For every legitimate cfp/afcpe/cashnerd ↔ cfp/afcpe/cashnerd edge, add `related_topics` entries to **both** files in the same commit. Bidirectional invariant per CONTRACT.md.

4. **Add unidirectional referral edges.** Concept-topic → referral via `referrals: [...]` field. Referral side does NOT reciprocate (CONTRACT.md exemption).

5. **Validate.**
   - `python3 scripts/validate_kb.py` → all PASS.
   - Manual reciprocity check: for every `related_topics` entry on each file, verify the target lists this file back. Use grep/rg to walk the graph.

**Batch 1 outcome:** 18 reciprocal cfp ↔ cfp edges + 8 unidirectional referral edges. Average 3.6 edges per concept topic. Three knowledge clusters with cross-cluster bridges.

## Handoff Signal Validation

10 conditions per PLAN_AFCPE_STAGE2_DISTILLATION.md §Handoff Signal. Practical checklist:

1. ✓ All N+M files exist at expected paths. (Run `ls finance_cli/data/knowledge/cfp/{domain}/ finance_cli/data/knowledge/referrals/`.)
2. ✓ git status clean (after final commit).
3. ✓ Manual reciprocity check passes.
4. ✓ Manual schema compliance passes.
5. ✓ `python3 scripts/validate_kb.py` PASS.
6. ✓ Codex batch-end review final round = PASS.
7. ✓ `_findings_schema.md` no new friction (or new friction has been resolved).
8. ✓ Parallel-plan drift re-check: re-read consuming skill's KB demand table; verify no mid-batch drift.
9. ✓ TODO.md updated.
10. ✓ Memory file `project_afcpe_coaching_skills.md` updated.

## Common Gotchas + Lessons from Batch 1

**`.git/index.lock` in Codex MCP sandbox.** Codex MCP's `workspace-write` sandbox cannot write to `.git/`. When using Codex for implementation, it makes the file changes but `git add` fails on `.git/index.lock: Operation not permitted`. Pattern: tell Codex to STOP and report on `.git/index.lock` failure; commit on Claude side. Recurred in PR-2 commits 2a + 2b + validate_kb.py work; expect it.

**Parallel-session files in working tree.** Multiple Claude sessions run in parallel. Common parallel-session files to NOT touch: `docs/planning/TODO.md` (carefully targeted edits only), `docs/planning/PLAN_SKILL_COACH_*`, `docs/design/JOURNEY_DESIGN_TEMPLATE.md`, `docs/planning/PLAN_SYSTEM_PROMPT_*`, frontend files. Stage specifically by name; never `git add -A`. Working-tree state preservation matters.

**Validator script must exist before file 1.** `scripts/validate_kb.py` was built in `db14654` (same day as file 1 in `c3f8fb5`). For batch 2+ it should already exist.

**`legal_basis` divergence from consuming skill spec is OK.** Validate against actual topic content, not just the spec table. Defensible divergences:
- Adding statutes the spec missed (batch 1: bankruptcy gained 4 statutes beyond the spec's `[bankruptcy_code]`).
- Adjusting prefix labels per CONTRACT.md (federal regulations are `Federal law:`, not `External:`).
- Removing statutes that aren't actually anchored in the topic body.

Document the divergence in commit message + flag at batch-end review.

**AFCPE-first rule trap.** It's tempting to label industry-standard benchmarks as `Industry convention:` even when the AFCPE wiki source carries them. The rule: if AFCPE reproduces the benchmark in its source, cite `AFCPE:`. Batch 1 had to fix the liquidity 3-6 month range at file-5 friction-budget gate (was `Industry convention:`, wiki actually had it under AFCPE).

**ERISA-vs-IRA-vs-Bankruptcy Code discipline.** ERISA covers ERISA-qualified employer plans (401(k), pension). IRA protection in bankruptcy is a separate mechanism under Bankruptcy Code §522. Don't conflate. Batch 1 had this error at first authoring of bankruptcy.md; Codex caught it at batch-end review.

**Inline body references vs. frontmatter graph edges.** Per CONTRACT.md: inline body links are narrative context and are NOT graph edges. Use them freely during authoring for not-yet-distilled topics. The bidirectional invariant applies only to `related_topics` frontmatter declarations.

**Don't over-link siblings.** Topics that came from the same wiki module aren't automatically linked. The cross-reference sweep is selective. Batch 1 averaged 3.6 edges per topic; batches that average above ~5 should re-examine for over-linking.

**Stage 2 decomposition annotations are not on every wiki article.** Files 2 (spending-plan), 4 (liquidity portion of personal-financial-ratios), among others, don't have explicit decomposition annotations. Derive from article body + CONTRACT.md + consuming skill table when annotation is missing. Document inferred decisions in topic body or in commit message so the inference is auditable.

## Lessons from Batch 2

**Pre-emptive smoke-style reviews on intermediate files are worth running.** Per the playbook, formal Codex gates land at file 1, file 5 (or combined post-author for N=5 batches), and batch-end. Batch 2 ran additional smoke-style reviews on files 2, 3, and 4 — each caught real P0 or P1 issues (file 2: factually stale CFPB rule description; file 3: over-categorical "211 is never an application surface" claim; file 4: TANF/Medicaid auto-linkage overclaim) that would have compounded into the batch-end review. Cost is one Codex round per file; benefit is per-file fixes rather than late-stage rework. Recommended pattern for batches with N ≥ 4.

**Wiki sources can carry stale factual claims that distillation quietly perpetuates.** Batch 2 file 4 hit this hardest: the wiki claimed "TANF application typically triggers Medicaid screening" but TANF and Medicaid were decoupled in the 1996 welfare-reform legislation — no automatic federal linkage exists. The AFCPE-first source-provenance rule does NOT mean AFCPE-claims-are-current. When a wiki claim is about regulatory linkage, program structure, or anything else that may have changed since AFCPE drafting, verify against current federal guidance independently. Codex's independent verification caught this only at the per-file review stage. Similar patterns showed up across batch 2 (file 2's CFPB ability-to-repay framing, file 5's `$200/month from 45-65 = $98K` figure that didn't match modern monthly-compounding reality).

**Registry entries carry the same factual-error risk as topic bodies — fix together.** Batch 2 file 2's CFPB rule P0 was a factually stale description in both the topic body AND the registry entry I'd added for it in the pre-batch commit. Both needed correction in the same fix commit. When fixing a topic-body factual claim that derives from a registry-tracked statute, audit the registry entry for the same error in the same pass.

**Self-contradiction check between Hand-Off Discipline section and body.** Batch 2 file 2 had the body's AI-coach paragraph saying "the coach can surface eligibility for specific products" — directly contradicting the Hand-Off Discipline section three paragraphs above that barred specific-named-lender/product recommendation. Codex caught it. When a topic carries a Hand-Off section, walk the rest of the body and verify nothing breaches the boundary the Hand-Off establishes.

**Hand-Off Discipline section pattern for `scope: framing_only` topics.** Codified during batch 2 combined post-author review. Pattern:

> For `scope: framing_only` topics, include a `## Hand-Off Discipline` section with one affirmative sentence naming the coach's role, followed by bullets enumerating out-of-scope actions. Each bullet should name the prohibited action, explain the boundary when useful, and route to the applicable `specialist_resources` enum value or `referrals.*` topic. Bullet count and structure follow topic shape (varies appropriately — don't force uniform bullets across topics). Walk the rest of the body after authoring the Hand-Off section and verify no body content breaches the boundary the Hand-Off establishes.

`specialist_resources` frontmatter MUST list every specialist type the Hand-Off section routes to — Codex caught a batch-1 file (`debt-reduction-strategies.md`) at batch-2 batch-end review where the body routed to `fiduciary` and `hud_counselor` but the frontmatter only listed `attorney` and `bankruptcy_attorney`. Sweep at batch-end: for every Hand-Off bullet that names a specialist, verify the corresponding enum value is in `specialist_resources`.

**`related_advisory_tools` mirroring when KB topic body names MCP tools.** Codified during batch 2 combined post-author review. Pattern:

> If a KB topic body names MCP advisory tools by name as execution surfaces (e.g., `advisory_future_value`, `advisory_debt_vs_invest`), mirror the stable tool IDs in `related_advisory_tools` frontmatter. Do not add tool references to unrelated concept topics merely because some downstream consuming skill happens to use those tools — the field is for topics that materially reference the tools, not for indirect-use propagation.

TVM (batch 2 file 5) is the first batch-2 file to land this pattern. Short-term-financing also names MCP advisory tools but as referrals-in-context rather than as execution surfaces; it does not need the field.

**Composite referral-file source-provenance: External-first compression is acceptable batch coherence.** Batch-1 referral files (`nfcc.md`, `fcaa-member-agency-finder.md`) use a compressed pattern: `External: NFCC public resource at nfcc.org and AFCPE Money Management Essentials Module 5 references to NFCC...` — both the public-resource fact and the AFCPE curriculum support are folded into a single `External:` entry. Batch 2's `211.md` followed the same pattern. Strict AFCPE-first source-provenance discipline would split this into two entries (`External:` for the public-resource fact, `AFCPE:` for the curriculum support). Decision for the batch-1 + batch-2 referral files: keep the compressed pattern, because (a) it's coherent across the referral-file precedent, (b) referral files exist to point at external public resources first, with AFCPE-curriculum support as secondary context, and (c) referral-file sources aren't required by CONTRACT (the `sources` field is optional on referrals). Future referral-file authoring: continue the compressed `External:` pattern; do not over-decorate with separate AFCPE: entries unless the AFCPE curriculum reference carries materially load-bearing content beyond what 211/NFCC/FCAA's own public materials carry.

**Effective-Date Notice section preserved per CONTRACT evergreen-plus-dated split.** TVM (file 5) carries an `## Effective-Date Notice` section per its wiki source's _TEMPLATE.md convention; the body holds evergreen TVM mechanics, and specific market figures (current interest rates, current inflation, current historical-return data) are explicitly excluded and pointed to current data providers. Pattern is appropriate for any topic whose body would otherwise drift toward year-keyed figures that should be sourced fresh per client engagement.

## Parallel-Session Coordination

The user is typically running multiple Claude sessions in parallel. Distillation work coexists with other tracks:

- **Parallel session is building the consuming skill.** They reference batch's KB topics via `topic_id`. Their plan (e.g., `PLAN_SKILL_COACH_DEBT_PAYOFF.md`) defines the batch's KB demand. They expect this batch's topics to exist at the expected paths with the expected schema.
- **Parallel session may modify TODO.md mid-session.** Re-read before any TODO.md edits; make minimal targeted updates rather than restructuring.
- **Parallel session may add new doc files** in `docs/planning/` (`JOURNEY_DESIGN_TEMPLATE.md`, `PLAN_SYSTEM_PROMPT_BEHAVIORAL_DEFAULTS.md`, etc.). Don't touch them.
- **Memory files (`~/.claude/projects/.../memory/`)** are per-session. Update the AFCPE memory file for distillation status; don't touch parallel-session memory files.

When in doubt: don't touch unfamiliar files. Flag to user. Stage by name.

## Recovery and Escalation

Operating issues that surface mid-batch and how to handle them:

**Botched commit.** A commit that staged the wrong files, omitted a needed file, or got an inaccurate commit message. Recovery: if the commit isn't yet referenced by other commits, `git commit --amend` (only when the commit is your most recent and isn't part of a chain). If the commit is older or has been pushed, `git revert` and a follow-up clean commit. Never use destructive operations to "fix" history; per CLAUDE.md, no `git reset --hard` or `git checkout --` to discard work. Flag to user when in doubt.

**Codex round returns PASS-WITH-EDITS that you disagree with.** Sometimes Codex flags a "fix" the author considers defensible. Pattern: don't auto-apply; surface the disagreement to the user with both perspectives. Codex caught real errors in batch 1 (the ERISA-vs-IRA fix, the IRC §108 anchoring on debt-reduction-strategies); also pushed for changes the author had reasonable counter-arguments to. The user owns the final call. Document the disagreement and the chosen path in the commit message that lands the round.

**Validator passes but content is wrong.** The validator only catches mechanical errors (parseable YAML, required fields, enum values, filename ↔ topic_id, registry IDs). It does NOT catch substantive content errors — wrong paraphrase, hallucinated facts, mis-applied source-provenance prefix, mis-attributed legal authority (the ERISA-vs-IRA case). Codex review at the friction-budget gates is the catching mechanism for these. If a content error surfaces post-merge, treat it like any other authoring fix — file a follow-up commit referring to the topic and the corrected content.

**Topic resists distillation.** The wiki source isn't faithfully translatable into the schema as-written. May indicate:
- A wiki-source gap (re-fetch accordion content if the source had partial scrape).
- A schema gap (B-bucket addition to CONTRACT.md needed). Treat as friction-budget HALT signal; amend CONTRACT.md before continuing.
- A topic-boundary issue (1:N split should apply but spec doesn't reflect it). Surface to user; decide whether to update the consuming skill spec or fold content into the existing topic.

**Mid-batch consuming-skill-spec changes.** The parallel session updates `PLAN_SKILL_COACH_*.md` mid-batch — the topic list changes, frontmatter expectations shift, an added topic appears. Detection: parallel-plan drift re-check should run not only at handoff (condition 8 of handoff signal) but periodically during a long batch. If detected:
- **No drift** (most common) → continue.
- **Spec adds a topic** → decide whether to absorb into current batch or defer to a future batch. Absorb if low-effort and the new topic is foundational to the consuming skill; defer otherwise.
- **Spec changes existing topic's expected frontmatter** → re-author the affected topic to match new spec; treat as friction-budget signal if the change has cross-topic implications.
- **Spec removes a topic** → decide whether to leave the existing distilled topic in place (other future skills may use it) or delete it. Default: leave in place; deletion only if the topic carried content that's actually wrong now.

**Batch-spec divergence at file authoring.** Author's content review concludes the consuming skill's frontmatter proposal is wrong. Examples from batch 1: the legal_basis decoration on bankruptcy, debt-default, debt-reduction-strategies all diverged from parallel-session table. Pattern: validate against actual topic content; document the divergence in commit message; flag at batch-end review for Codex assessment. Codex sometimes confirms the divergence (bankruptcy expansion); sometimes pushes back (debt-reduction-strategies needed IRC §108 added back).

**Friction-budget HALT scenario.** A friction-budget gate returns HALT requiring CONTRACT.md amendment. Process:
1. Document the friction in `docs/afcpe/wiki/_findings_schema.md` as a new entry.
2. Decide A-bucket / B-bucket / C-bucket per prework conventions.
3. Amend CONTRACT.md per Adjustment Policy.
4. Codex round on the amendment until PASS.
5. **Migrate** previously-distilled files to the amended contract before resuming.
6. Codex re-round on the migrated files.
7. Resume distillation.

Don't try to work around a HALT by patching individual files. The whole point of HALT is that the schema itself needs to change.

## Prompt-Sizing for Codex Gates

Batch 1 was 12 files; future batches may be larger. Prompt-sizing patterns to scale:

**Always include full source for files under primary review.** Codex needs the actual file contents to assess fidelity, schema, and provenance. Do NOT review from summaries of files under review.

**Companion docs (CONTRACT.md, distillation plan, architecture doc) can be summarized after the first pass within a batch.** First gate of a new batch sends them in full; subsequent gates within the same batch can reference the same companion docs by name without resending in full. Codex's read-only sandbox lets it re-read on demand if needed.

**Wiki-source paraphrase fidelity check requires full source.** Don't ask Codex to verify paraphrase fidelity from a summary of the wiki — it can't. Either include the wiki source in the prompt or instruct Codex to read the wiki source directly from disk (it has read-only access to the repo).

**For batches above ~15 files, cluster the batch-end review.** Run the review in two passes if needed: cluster A (first half of files + cross-references for that half) and cluster B (second half + cross-references for that half + cross-cluster edges). Each cluster is a separate Codex round; final round verifies the full graph. Avoid trying to fit 20+ files into a single review prompt.

**Token limit signal.** If a Codex round returns weirdly thin or skipped scrutiny in some areas, the prompt is too big. Reduce scope, send in clusters, or split into multiple focused reviews.

**Cross-batch review (e.g., when revisiting prior batches' files for stability check).** Don't load every file into one prompt. Use the topic_id graph to identify the specific edges that need verification; review only those.

## Tooling Reference

**`scripts/validate_kb.py`** — lightweight schema/path/graph validator. Imports `CFPDomain` + `CFPProcessStep` from `finance_cli.interventions.registry`; parses `REGISTRY_LEGAL_BASIS.md` for legal_basis IDs; validates required frontmatter, filename ↔ `topic_id`, legal-basis references, and bidirectional `related_topics` among graph-bearing namespaces. Runs `python3 scripts/validate_kb.py [path]`; defaults to `finance_cli/data/knowledge/`. **NOT a content review tool.**

**`docs/knowledge/REGISTRY_LEGAL_BASIS.md`** — controlled-vocabulary registry for `legal_basis` IDs. Add new entries when first cited during distillation; same commit as the citing topic. Wildcards (`us_state:*:*`) supported by validator.

**Codex MCP for implementation** — `mcp__codex__codex` with `approval-policy: "never"`, `sandbox: "workspace-write"`, explicit `cwd`. Inherits model + reasoning from `~/.codex/config.toml`. Hits `.git/index.lock` on staging — stop and report; commit on Claude side.

**Codex CLI for review** — `codex exec` (read-only sandbox) for friction-budget gates and batch-end review. Wraps via the gstack `/codex` skill in interactive flows; direct CLI invocation works for scripted review prompts.

## Picking Up a Fresh Session

If a future session is taking over a batch (or starting batch N+1):

1. **Read this playbook end-to-end.**
2. **Read PLAN_AFCPE_STAGE2_DISTILLATION.md** — methodology spec.
3. **Read the consuming skill plan** for the batch (defines KB demand).
4. **Read CONTRACT.md** if not recently consulted.
5. **Run pre-batch checklist** — legal_basis preflight, naming-conflict resolution, validator status check.
6. **Inventory batch state.** If picking up a batch in progress: which files exist? Which gates have run? What was the last commit? Read git log.
7. **Resume per the per-batch lifecycle phase that's next.**

Starting a fresh batch from scratch is essentially the batch-1 sequence with the conventions already codified — much lighter than batch 1 was. Estimated friction is lower; the schema is more settled (the 20-file stability checkpoint per `PLAN_AFCPE_STAGE2_DISTILLATION.md` likely lands during batch 2 or 3, at which point CONTRACT.md is treated as fully stable); the operating manual is this doc.

## Maintenance

This doc should update when:

- A new batch surfaces a recurring gotcha not yet captured here.
- The friction-budget protocol changes materially.
- Tooling changes (new validator capabilities, new registry conventions).
- A new pattern emerges that's worth codifying.

Don't update for:

- One-off authoring fixes — those go in commit messages.
- Status of specific batches — TODO.md and memory track that.
- Schema changes to CONTRACT.md — those go in CONTRACT.md.

## Companion Docs Cross-Reference

| Need | Doc |
|---|---|
| What and why of distillation methodology | `PLAN_AFCPE_STAGE2_DISTILLATION.md` |
| How to actually run a batch | This doc |
| Composition model (4 tracks → 4 layers) | `docs/AGENT_COACHING_ARCHITECTURE.md` |
| Schema spec | `docs/knowledge/CONTRACT.md` |
| Frontmatter examples | `docs/knowledge/TEMPLATE.md` |
| Legal_basis registry | `docs/knowledge/REGISTRY_LEGAL_BASIS.md` |
| Validator script | `scripts/validate_kb.py` |
| Wiki source articles (the input to distillation) | `docs/afcpe/wiki/{coaching,concepts,frameworks}/*.md` |
| Wiki authoring + cross-link manual | `docs/afcpe/wiki/_TEMPLATE.md`, `docs/afcpe/wiki/_manifest.md`, `docs/afcpe/wiki/_index.md`, `docs/afcpe/wiki/_by-module.md` |
| Stage 1 wiki compilation manual | `AFCPE_WIKI_PLAYBOOK.md` |
| Schema-friction harvest history | `docs/afcpe/wiki/_findings_schema.md` |
| Findings (artifacts/signals/workflows) for other tracks | `docs/afcpe/wiki/_findings_{artifacts,signals,workflows}.md` |
| Consuming skill plans | `docs/planning/PLAN_SKILL_*.md` |
