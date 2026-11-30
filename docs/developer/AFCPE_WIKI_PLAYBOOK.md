# AFCPE Wiki Compilation Playbook

Operating manual for compiling AFCPE MME1 source material into the wiki. Companion to `PLAN_AFCPE_WIKI.md` (which covers architecture and decisions). This doc covers mechanics — how a session actually runs.

Audience: future Claude sessions (or the founder) picking up AFCPE wiki work mid-project.

## Pre-Flight

Before touching any source material, load these into context:

1. **`docs/completed/PLAN_AFCPE_WIKI.md`** — three-stage pipeline, directory layout, copyright guardrails. This is the decision record.
2. **`docs/knowledge/CONTRACT.md`** — the downstream KB contract. Stage 2 routes wiki articles into this schema. Don't need to comply with it at wiki stage, but understanding it prevents Stage-2-painful choices now.
3. **`docs/afcpe/wiki/_TEMPLATE.md`** — the article template. Every article uses this structure.
4. **`docs/afcpe/wiki/_manifest.md`** — compilation state. Tells you what's already compiled, what's pending, which lessons fed which articles.
5. **`docs/afcpe/wiki/_index.md`** — browseable list of existing articles. Cross-link targets.
6. **Findings files** — four running logs of observations surfaced by prior modules: `docs/afcpe/wiki/_findings_schema.md`, `docs/afcpe/wiki/_findings_artifacts.md`, `docs/afcpe/wiki/_findings_signals.md`, and `docs/afcpe/wiki/_findings_workflows.md`. Read them to understand what's already been flagged; append to the relevant file at module end (see Step 5 below).
7. **`docs/afcpe/mme1/manifest.json`** — source manifest. Full lesson structure, URLs, minute counts.

Pull `project_afcpe_coaching_skills.md` from memory if available — it has recent status + schema friction observations.

## Processing Order

Completed modules can be skipped. Recommended order for the remainder:

| Order | Module | Lessons | Expected articles | Namespace |
|---|---|---|---|---|
| ✅ 1 | M1 — Set the Stage | 7 | 12 (2 framework + 10 coaching) | `coaching/`, `frameworks/` |
| 2 | M2 — Action Plans | 2 | ~3-4 | `coaching/`, `frameworks/` |
| 3 | Review M1+M2 cross-links | — | — | — |
| 4 | M3 — Planning Tools (cash flow, budget, net worth, ratios) | 5 | ~5-6 | `concepts/` (general principles) |
| 5 | M4 — Money, Taxes, Employment | 3 | ~3-4 | `concepts/` (general principles + tax) |
| 6 | M5 — Credit and Debt | 4 | ~5-6 | `concepts/` (general principles) |
| 7 | M6 — Major Acquisitions | 4 | ~4-5 | `concepts/` (general principles) |
| 8 | M7 — Financial Risks | 2 | ~3-4 | `concepts/` (risk & insurance) |
| 9 | M8 — Investments | 4 | ~4-5 | `concepts/` (investment) |
| 10 | M9 — Retirement + Estate | 3 | ~4-5 | `concepts/` (retirement + estate) |

Post-M2 review pass is not optional — it's the checkpoint for the coaching namespace before we shift to CFP-domain concept content. M3 friction ("does this belong in concepts/ or somewhere else?") is a real risk worth catching before propagating.

## Per-Module Workflow

Same shape every module:

### Step 1 — Read all lesson HTML in parallel

```
ls docs/afcpe/mme1/module<N>_topic<id>/*.html
```

Read every lesson for the module in a single parallel batch. Source files are 15-35KB each, ~200KB total per module. Fits comfortably in context.

**Do not** read one lesson at a time and draft it before reading the rest. The whole point of wiki-first is to see cross-lesson concept threads. Reading lesson-by-lesson produces fragmented articles.

### Step 2 — Propose article granularity to the user

Before drafting, write out a proposed article list with source-lesson mapping. Example format:

```
Frameworks (1):
1. `frameworks/goal-setting-workflow.md` — spans topic1049 + topic1050

Coaching (3):
2. `coaching/smart-goals.md` — topic1049
3. `coaching/goal-conflict-resolution.md` — topic1049
4. `coaching/action-plan-strategies.md` — topic1050
```

**Get user sign-off on granularity before drafting.** This is where mistakes are cheapest to fix. Adjusting an article list is a five-minute conversation; rewriting 4 articles is an hour.

Default heuristic from M1: **1-2 articles per lesson**, with occasional cross-lesson framework articles. Going finer ("1 concept per article") fragments badly. Going coarser ("1 lesson = 1 article") loses retrieval precision. M1 ended at 1.7 articles/lesson, which felt right.

### Step 3 — Draft articles

Each article follows `_TEMPLATE.md`. Sections: Overview, Key Points, Practical Application (often with AI-coach translation), Common Pitfalls, Connections, Sources.

Paraphrase aggressively. See [Drafting Rules](#drafting-rules) below.

If drafting more than 3 articles in a session, use `TaskCreate` to track progress. Mark tasks `in_progress` before each article, `completed` after. Protects against losing track in long sessions.

### Step 4 — Update tracking docs

After each batch (not each article), update:

- **`_manifest.md`** — flip lesson status from `pending` to `compiled`, list articles fed
- **`_index.md`** — add new articles to appropriate section (alphabetical within section)
- **`_by-module.md`** — add module entry with framework + coaching + concept article lists
- **Findings files** — append observations to the relevant file:
  - Schema/contract friction → `_findings_schema.md`
  - Implied artifacts → `_findings_artifacts.md`
  - Intervention signals → `_findings_signals.md`
  - Coaching workflows / prompt patterns → `_findings_workflows.md`
  Keep these in sync even when the observation feels minor — the logs are only useful if they're current.

Commit these together with the article additions. The wiki (`docs/afcpe/wiki/`) is tracked; only the raw `docs/afcpe/mme1/` source is gitignored.

### Step 5 — Checkpoint with user

After each module, pause. Surface:
- Articles drafted
- Any schema friction noticed (for eventual contract adjustment) — also appended to `_findings_schema.md`
- Any artifacts implied by the module content (user-visible documents or views the product should produce) — also appended to `_findings_artifacts.md`
- Any intervention signals implied (measurements, conditions, patterns that could trigger coaching interventions) — also appended to `_findings_signals.md`
- Any coaching workflows / prompt patterns surfaced (conversational moves, diagnostic sequences, transforms, style rules that should inform prompt design + skill architecture) — also appended to `_findings_workflows.md`
- Any source content deferred (Storyline iframes, ambiguous content)
- Proposal for next module or stop

User reviews voice/accuracy/granularity on 1-3 articles. If there's drift, catch it before propagating to the next module.

The four findings files are the durable record — the checkpoint conversation is for alignment, but the logs are what survive across sessions and feed into Stage 2 and product roadmap cycles.

## Drafting Rules

### Paraphrasing

AFCPE MME1 is paid content. Copyright rules:

- **Max 15 words** for any direct quote
- **Substantially different wording** for summaries (rewrite structure, not just synonym-swap)
- **Facts are not copyrightable** — definitions, regulatory limits, technical calculations can be stated directly
- **Frameworks get cited as sources**, not reproduced verbatim

Test: if you took the wiki article and handed it to a copyright lawyer alongside the source HTML, would they say it's a derivative work or an independent summary? Independent is the goal.

### Granularity Heuristics (from M1)

Good article boundaries:

- **One coherent skill or concept cluster** — e.g. `listening-and-reflection.md` covers all of topic1042's listening+reflection content as one cohesive skill
- **Discoverable by a specific question** — "what is motivational interviewing?" points cleanly to `motivational-interviewing.md`
- **2-4 main body sections** — overview + 2-3 substantive sections + practical/pitfalls/connections/sources. If you're writing 8 body sections, you probably have two articles

Bad article boundaries:

- **One concept per article** — fragments retrieval, over-links, hard to maintain
- **One lesson = one article** when the lesson has 3 distinct skills — loses retrieval precision
- **Umbrella articles** that cover everything vaguely related — "communication" as a single article covering listening, questioning, reflection, nonverbal, cultural is too coarse

### Article Shape

Length: 500-2000 words per article. M1 averaged ~1500. Going shorter than 500 usually means the topic should merge with a sibling; going over 2500 usually means it should split.

**Opening sentence matters.** First line under the h1 is a one-sentence summary in blockquote. This shows up in indexes and link previews. Write it last if you need to — it's often the hardest sentence.

**"Practical Application" section is AFCPE-adjacent, not AFCPE-sourced.** M1 articles include a "For an AI coach" paragraph in most articles. This is CashNerd-specific commentary grounded in the AFCPE methodology but not copied from source. Keep it. If the founder wants the wiki to be more AFCPE-pure and push AI-coach framing to Stage 2, that's a reasonable future adjustment.

**"Common Pitfalls" section pulls double duty.** It's both for the human counselor and for the AI coach — same pitfalls often apply to both. Don't duplicate; write once for both audiences.

**Handle time-sensitive content by separation, not mixture.** When source material mixes enduring principles with figures that change annually (tax brackets, contribution limits, program income thresholds, benefit amounts), write the body around the principles and add an "Effective-date notice" footer per `_TEMPLATE.md`. Do not embed year-specific numbers inline in the body — the article will rot silently, and the Stage-2 split-into-dated-topics opportunity gets lost. Exceptions: illustrative examples where a year stamp ("using 2026 figures for illustration") makes clear the number is pedagogical, not authoritative. First surfaced on M4 tax content; applies to every future module that touches tax, contribution limits, or program eligibility thresholds.

- **Stage 2 decomposition.** When drafting a wiki article that touches multiple CFP domains, surface the anticipated Stage 2 decomposition in the article's Connections section under a "Stage 2 decomposition" note. List the likely per-domain concept topic IDs and (if applicable) the methodology topic ID. This does not commit the drafter to a final decomposition — it flags the article for explicit Stage-2 attention rather than discovery.

### Cross-Links

Use `[[article-slug]]` format. Obsidian renders these as clickable; agents will use explicit paths when retrieval is wired.

**Density:** 3-8 cross-links per article. Under 3 means the article is probably disconnected (suspicious). Over 10 means the article is probably not standing on its own.

**Where to cross-link:**
- Near the top (source-lessons + related block)
- Inline when referring to a concept covered elsewhere ("see [[listening-and-reflection]] for the technique")
- In the Connections section near the bottom

**Don't cross-link to articles that don't exist yet.** When drafting M3 and tempted to link to `concepts/cash-flow-statement`, make sure that article is actually written first (or will be written in the same batch).

### Sources Section

Every article ends with a Sources block citing AFCPE MME1 with module number, topic ID, and scope of what's drawn from where.

Format:

```markdown
## Sources

- AFCPE Money Management Essentials (MME1), Module N topicNNNN — list of concepts/sections drawn from
- Additional source if applicable
```

Note when source content was not captured (Storyline iframes, etc.) — especially when the missing content would have been the primary reference. This helps future decisions about whether to fetch it.

## Namespace Routing

Where does a new article live? Three buckets:

### `coaching/`

Coaching methodology — how a counselor or AI coach engages with a client. Communication skills, techniques, behavioral strategies, counselor posture.

Examples from M1: `counseling-environment`, `listening-and-reflection`, `motivational-interviewing`, `question-types`, `behavioral-finance-applications`.

Mostly sourced from M1-M2. Some concept content in later modules may also be methodology (e.g. "how to teach the client about credit scores" — coaching), but that's rare.

Stage 2: distills to `finance_cli/data/knowledge/afcpe/`.

### `concepts/`

Personal-finance subject-matter content. Facts, frameworks, calculations, regulations, comparisons. Not how-to-coach; what-the-client-needs-to-know.

No articles yet. Starts with M3.

Examples that will land here: `cash-flow-statement`, `net-worth-statement`, `credit-score`, `roth-ira`, `insurance-products`, `time-value-of-money`.

Stage 2: distills to `finance_cli/data/knowledge/cfp/{domain}/` — so articles here will need to imply their CFP domain (general_principles, tax, risk_insurance, investment, retirement, estate, psychology).

**Decision at draft time:** if the article is about a financial concept or mechanism, it goes in `concepts/`. If it's about *how to explain or coach around* that concept, it goes in `coaching/`. When in doubt, the topic-level question decides:

- "What is a credit score?" → `concepts/credit-score.md`
- "How do I help a client improve their credit score?" → could be its own article OR a section in `concepts/credit-score.md`. Default to a section unless the coaching process has enough depth to stand alone.

### `frameworks/`

Multi-lesson workflows, process-level content, spines that other articles reference.

Examples from M1: `counseling-process-overview`, `client-intake-workflow`.

These are typically where cross-lesson synthesis lives. Small section of the wiki but heavily linked-to.

M2 will likely add: `goal-setting-workflow`. M3+ may add: `financial-planning-tools-overview` (if the five tools from M3 hang together cleanly as a workflow) — or those five may just be five `concepts/` articles. Decide when reading M3.

Framework articles do not need to force every process into a rigid single N-step loop. If the source material genuinely contains multiple parallel workflows, use a multi-arc structure and make the arcs explicit. M9's retirement-and-estate framework is the precedent: retirement planning and estate-document planning can run side by side inside one framework article without flattening one into the other.

### `field-notes/`

Not for compilation work. Reserved for insights filed back from real coaching sessions. Don't populate during wiki compilation — this is later, usage-driven content.

## Update Procedures

### After drafting a batch

1. Edit `_manifest.md` — flip lesson rows from `pending` to `compiled`, fill the "Wiki articles fed" column. If a lesson contributes to multiple articles, list all of them.
2. Edit `_index.md` — add new articles to the appropriate section (Coaching Methodology / Personal-Finance Concepts / Frameworks). Keep each section alphabetical.
3. Edit `_by-module.md` — populate the module's section with framework + coaching + concept article lists.

Use `Write` (full rewrite) for these when the edits span most of the file. Use `Edit` for small targeted changes. Either works.

### When a module is complete

Add a "Module N status: COMPLETE" note in `_manifest.md` and `_by-module.md`. Note any deferred source content (Storyline iframes, glossary entries, etc.) that wasn't captured — future sessions will need to know.

## Lessons from M1

### What worked

- **Reading all lessons in a module before drafting any.** Cross-lesson threads (like the 5-stage counseling process appearing in 5 different lessons) only surface when you see the whole module at once.
- **Framework article as spine.** `counseling-process-overview.md` is heavily cross-linked from other M1 articles. Writing it first gave every subsequent article a natural anchor.
- **Granularity proposal before drafting.** Proposing 12 articles and getting sign-off before writing any caught over-splitting proposals early.
- **Common Pitfalls as a section.** Useful for both human counselor and AI coach. Prevents the AI-coach framing from being decorative.

### What to avoid

- **Pre-computing CFP-domain mapping on every article.** We considered a "CFP mapping (informational)" field in the template and dropped it — redundant on coaching articles, routing is easy to decide at Stage 2. Don't add it back.
- **One concept per article.** Early granularity sketch had 14 M1 articles. Merged to 12 before drafting, which was right. If anything, one or two could probably have merged further (e.g. question-types + listening-and-reflection could have lived together). Erring slightly coarser than finer is safer.
- **Cross-linking to not-yet-written articles.** A few early drafts referenced articles that came later in the drafting order. Readable in isolation but produces broken Obsidian renders mid-session. Draft the target article first, or use a placeholder and fix after.
- **Replicating the source structure.** AFCPE lesson boundaries are not wiki article boundaries. Don't take topic1043 and write `coaching/topic1043.md`. Write 4 articles the wiki cares about.

### Schema friction observed

Noted in memory and worth re-surfacing at Stage 2:

- Contract treats `afcpe/` as flat; M1 wants a methodology/framework split
- Behavioral-finance + growth-mindset content has CFP-Psychology overlap but isn't CFP-Psychology proper — routes to `afcpe/`, not `cfp/psychology/`
- Cross-article concept overlap handled by wiki cross-links; Stage 2 will need primary-home + cross-ref pattern

## Stopping / Stage 2 Handoff

### What "done with Stage 1" looks like

- All 9 modules compiled (or explicitly deferred with reason)
- `_manifest.md` shows all lessons as `compiled` (or `partial` with captured scope noted)
- Cross-link density reviewed — every article has 3+ inbound links, 3+ outbound
- Field-notes directory is empty (field notes come from real coaching use, not compilation)

Checkpoint before Stage 2: ~15 concept articles written without schema friction means the contract is probably stable. If friction *is* surfacing, adjust `CONTRACT.md` + re-review affected wiki articles before starting Stage 2.

### Stage 2 kickoff (separate plan, not this one)

Stage 2 distills wiki articles into schema-compliant files in `finance_cli/data/knowledge/{afcpe,cfp/*}/`. It is its own plan — will be drafted when wiki is stable.

Stage 2 will need:
- Per-article CFP domain assignment (what we chose not to precompute in wiki)
- `topic_id` namespace decisions (one-wiki-article = one-topic_id, or split further?)
- `cfp_steps` tagging
- `sources`, `effective_date`, `jurisdiction` frontmatter per KB contract

Don't start Stage 2 in the same session as a Stage 1 module. Separate concerns; separate reviews.

## Out of Scope for Wiki Work

- **Quiz reproduction.** AFCPE explicitly forbids copying; not in download. If a specific coaching skill needs a quiz concept, derive it in original wording.
- **Storyline iframe fetch.** Deferred. Fetch via authenticated curl if a specific article needs the case content. Not an every-article requirement.
- **Schema-compliance checks.** Wiki doesn't follow the KB contract. Stage 2 does. Don't add frontmatter to wiki articles.
- **Python retrieval code.** Separate track — runs in parallel with wiki + Stage 2 work, but not as part of it.
