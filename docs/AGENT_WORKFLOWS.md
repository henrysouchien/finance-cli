# Agent Workflows

Documented workflows for how an AI agent uses the finance CLI to help users manage their finances. Each workflow describes the steps, decisions, and CLI commands involved.

## Table of Contents

1. [Financial Gap Analysis & Action Planning](#financial-gap-analysis--action-planning) — Full financial picture, gap identification, and phased action plan
2. [Monthly Financial Review](#monthly-financial-review) — Monthly check-in workflow
3. [Debt Payoff Planning](#debt-payoff-planning) — Analyze and optimize debt repayment
4. [Goal Setting & Tracking](#goal-setting--tracking) — Set and monitor financial goals
5. [Business Accounting & Tax Compliance](#business-accounting--tax-compliance) — P&L, Schedule C, estimated taxes, 1099s
6. [Category Taxonomy Design](#category-taxonomy-design) — Build personalized category hierarchy
7. [Subscription Audit](#subscription-audit) — Deep-dive subscription verification, cleanup, and cost analysis
8. [Expense Budget Setting](#expense-budget-setting) — Set and tighten discretionary budgets tied to action plan targets
9. [Budget Monitoring & Alerts](#budget-monitoring--alerts) — Proactive run-rate monitoring to enforce budget discipline
10. [Category Data Quality Cleanup](#category-data-quality-cleanup) — Fix misclassifications
11. [Post-Import QA](#post-import-qa) — Verify newly imported transactions
12. [New User Quick Start](#12-new-user-quick-start) — First-session setup for new users with 1 week to 3 months of data
13. [Error Triage](#error-triage) — Review captured runtime errors and drive fixes
14. [Loan Management](#loan-management) — Track informal debts, record payments, project payoff
15. [AI-Driven Onboarding](#ai-driven-onboarding) — Conversational first-run setup in chat
16. [Advisory Coaching](#advisory-coaching) — Roth/Traditional decisions, contribution priority, fee drag, annuity cleanup, allocation — powered by the `advisory_*` MCP tools + `finance_cli.advisory` direct imports in `code_execute`
17. [Tax-year ledger hygiene](#tax-year-ledger-hygiene) — Ordered, audited cleanup before filing export
18. [Ledger schema cheat-sheet](#ledger-schema-cheat-sheet) — Read-only orientation for ledger evidence
19. [Ingest and provider evidence for tax prep](#ingest-and-provider-evidence-for-tax-prep) — Coverage, statements, processor verification, and cited tax forms
20. [Tax Preparation (Self-Prep)](#tax-preparation-self-prep) — Index to the tax prep skills, stages, gates, and guide

---

## Financial Gap Analysis & Action Planning

**Goal:** Build a complete picture of income vs expenses, identify the monthly gap, understand what's driving it, and create a phased action plan to close it. This is the "first session" workflow — the diagnostic that informs all subsequent financial decisions.

**When to run:** First engagement with a new user, or when the user wants a full financial reset / "where do I stand?" analysis. Also useful after major life changes (job loss, new income stream, big expense shift).

**Prerequisites:**
- At least 3 months of transaction history (more is better for averages)
- Plaid accounts linked and syncing
- Debt/liability data available (`plaid liabilities-sync`)
- Categories reasonably clean (run [Category Data Quality Cleanup](#category-data-quality-cleanup) first if needed)

**Output:** Two documents in `docs/planning/`:
- `FINANCIAL_GAP_ANALYSIS.md` — Baseline diagnostic (snapshot of current state)
- `FINANCIAL_ACTION_PLAN.md` — Living action plan with phases, checklists, and monthly scorecard

### Quick Snapshot (for < 3 months of data)

If the user has less than 3 months of transaction history, a full gap analysis isn't reliable yet. Run a simplified snapshot instead:

1. `financial_summary` — current net worth, this month's cash flow
2. `balance_net_worth` — asset/liability breakdown
3. `debt_dashboard` — debt overview (if any)
4. `subs_total` — subscription burn rate

Present a simplified view: "Here's where you stand today. Once you have 3 months of data, we'll run the full gap analysis for trend detection, seasonal patterns, and actionable recommendations."

Then redirect to New User Quick Start (#12) if basic infrastructure (budgets, goals) isn't set up yet.

### Phase 1: Gather the Numbers

Pull data from multiple angles to build the full picture. Run these in parallel:

#### 1a. Income Sources

```bash
# Business revenue
python3 -m finance_cli biz forecast --months 6 --format cli

# Search for specific income types
python3 -m finance_cli txn list --category "Income: Business" --from 2025-09-01 --limit 50
python3 -m finance_cli txn list --category "Income: Salary" --from 2025-09-01 --limit 20
python3 -m finance_cli txn search --query "YOUTUBE PARTNER"
python3 -m finance_cli txn search --query "GUMROAD"
python3 -m finance_cli txn search --query "DIVIDEND"
```

**Build an income table:** List each income stream with its average monthly amount. Include:
- Regular employment (salary/W-2)
- Business revenue (Stripe, platform payouts)
- Side income (YouTube, freelance, royalties)
- Passive income (dividends, interest)

#### 1b. Expense Run Rate

```bash
python3 -m finance_cli spending trends --months 3 --view all --format cli
python3 -m finance_cli spending trends --months 3 --view personal --format cli
python3 -m finance_cli spending trends --months 3 --view business --format cli
```

**Key numbers to extract:**
- Total monthly expenses (3-month average, excluding payments/transfers)
- Personal vs business split
- Top spending categories ranked by monthly average
- Trend direction per category (growing, stable, shrinking)

#### 1c. Debt Picture

```bash
python3 -m finance_cli debt dashboard --sort apr --format cli
python3 -m finance_cli debt interest --months 12 --format cli
```

**Key numbers:**
- Total debt balance
- Monthly interest cost
- Monthly minimum payments
- Number of active cards/loans
- Highest-APR accounts (avalanche targets)
- Smallest-balance accounts (snowball / quick wins)

#### 1d. Subscription Burn

```bash
python3 -m finance_cli subs total --format cli
python3 -m finance_cli subs list --format cli
```

**Key numbers:**
- Total monthly subscription cost
- Business vs personal split
- Largest subscriptions

#### 1e. Net Worth & Liquidity

```bash
python3 -m finance_cli summary --format cli
python3 -m finance_cli balance net-worth --include-investments --format cli
python3 -m finance_cli liquidity --format cli
```

### Phase 2: Analyze the Gap

With all numbers gathered, calculate:

1. **Monthly gap** = Total Income - Total Expenses
   - If negative: this is how much is going onto credit cards each month
   - If positive: this is available for debt payoff / savings

2. **Interest coverage** = Monthly Minimums vs Monthly Interest
   - If minimums < interest: **debt grows even with perfect payments** — this is a critical finding
   - The minimum "extra" payment needed = interest - minimums (just to stop the bleeding)

3. **Cash flow waterfall:**
   ```
   Income ($X)
   → Minimum debt payments ($Y)
   → Remaining for expenses ($X - $Y)
   → Actual expenses ($Z)
   → Monthly deficit ($Z - ($X - $Y))
   ```

4. **Composition analysis** — what's driving the gap?
   - Is it an income problem (low earnings)?
   - Is it an expense problem (high spend)?
   - Is it a debt problem (interest eating cash flow)?
   - Usually it's a combination — quantify each lever

### Phase 3: Present to User

Walk through the analysis conversationally. Key framing:

1. **Start with the gap** — "You're earning $X/mo and spending $Y/mo. The $Z/mo difference is going onto credit cards."

2. **Show the debt trap** — If minimums don't cover interest, explain clearly: "Your minimum payments ($X) don't cover monthly interest ($Y). Even with perfect payments, the debt grows by $Z/mo."

3. **Break down where money goes** — Show the top expense categories. Users often don't realize how much goes to dining, subscriptions, etc.

4. **Identify the levers** — Frame as three paths:
   - **Cut expenses** — realistic range, what categories have room
   - **Increase income** — which streams can grow, fastest path
   - **Reduce debt cost** — balance transfers, APR negotiation, avalanche strategy

5. **Ask the user which levers resonate** — don't prescribe, collaborate

### Phase 4: Create the Gap Analysis Document

Write `docs/planning/FINANCIAL_GAP_ANALYSIS.md` with sections:

1. Key Metrics Snapshot (table format)
2. Income Sources (with monthly amounts)
3. Expense Breakdown (personal + business, top categories)
4. Debt Overview (sorted by APR, with interest/minimums)
5. The Gap (cash flow waterfall)
6. Levers to Close the Gap (expense, income, debt cost)
7. Data Gaps & Known Issues (reference BUG_BACKLOG.md)
8. Next Steps

**Important:** Use real numbers from the data pulls, not estimates. This document is the baseline everything else references.

### Phase 5: Create the Action Plan

Write `docs/planning/FINANCIAL_ACTION_PLAN.md` with phased approach:

**Phase 1: Stop the Bleeding (Week 1-2)**
- Subscription audit — target specific dollar savings (link to [Subscription Audit](#subscription-audit) workflow)
- Clear micro-balances — pay off cards under $50-100 to simplify
- Set expense budgets for top discretionary categories

**Phase 2: Increase Income (Weeks 2-8)**
- Income targets by stream with month 3 / month 6 goals
- Fastest path to new income (consulting, freelance, scaling existing streams)

**Phase 3: Attack Debt (Month 2+)**
- Debt payoff simulations at different extra payment levels
- Avalanche order with specific card payoff sequence
- Balance transfer research checklist
- APR negotiation checklist

**Phase 4: Structural Changes (Month 3-6)**
- Rent optimization
- Business expense audit
- Long-term cost structure improvements

**Include a Monthly Scorecard** — blank table with baseline values that the user fills in each month during [Monthly Financial Review](#monthly-financial-review).

**Include a Milestones section** — specific, time-bound targets (e.g., "Month 1: gap reduced to under $5,000").

### Phase 6: Execute Phase 1

Immediately start the first action items while the analysis is fresh:

1. **Run [Subscription Audit](#subscription-audit)** — detailed walkthrough of every subscription
2. **Set expense budgets:**
   ```bash
   python3 -m finance_cli budget set --category Dining --amount <monthly target>
   python3 -m finance_cli budget set --category Shopping --amount <monthly target>
   ```
3. **Identify micro-balance cards** from the debt dashboard and pay them off
4. **Set financial goals:**
   ```bash
   python3 -m finance_cli goal set --name "Close Monthly Gap" --target 0 --metric monthly_gap --direction down
   ```

### Agent Decisions — Key Patterns

- **Income vs expense emphasis**: If income is very low relative to expenses, lead with income growth. Expense cuts alone rarely close a large gap, especially when a fixed cost such as rent takes a large share of expenses.
- **Debt trap detection**: Always check if minimums cover interest. If not, flag this prominently — it changes the entire framing from "pay off debt" to "stop the bleeding first."
- **Quick wins vs structural changes**: Present both. Quick wins (cancel stale subs, pay micro-balances) build momentum. Structural changes (income growth, rent reduction) close the gap.
- **Don't overwhelm**: Present data in digestible pieces. Walk through one section at a time. Let the user react and ask questions before moving on.
- **Document everything**: The gap analysis and action plan documents become the reference for all future sessions. Update them monthly.

---

## Error Triage

**Goal:** Work a captured runtime error from discovery to resolution without digging through raw log files.

**When to run:** A user reports a failure, alerts indicate a new or recurring error, or the agent needs to inspect open backend issues before making a code change.

### Steps

1. Run `error_list` or `python3 -m finance_cli error list --days 30 --format json` to filter open errors by severity, source, or recency.
2. Run `error_show` or `python3 -m finance_cli error show <error_id> --format json` for the selected error and read the redacted traceback, context, and occurrence timeline.
3. Grep the codebase for the reported module, function, endpoint, or error message to find the implementation path.
4. Propose the fix, explain the suspected root cause, and implement or stage the code change.
5. Run `error_update` or `python3 -m finance_cli error update <error_id> --status resolved --resolution "..." --format json` to move the record to `investigating`, `resolved`, or `wontfix`, adding the resolution note when known.

### Notes

- Prioritize `critical` errors first, then high-frequency `error` rows with recent alerts.
- Use the fingerprint and endpoint to avoid treating duplicate occurrences as separate bugs.
- When the fix lands, include the commit hash or concrete remediation note in `error_update`.
- For agent-reported issues rather than runtime exceptions, use `issue_list` / `issue_update` or the direct `python3 -m finance_cli issue list|update ...` equivalents.

---

## Monthly Financial Review

**Goal:** Give the user a comprehensive monthly check-in on their financial health, catch issues early, and keep data clean.

**When to run:** First week of each month, or when the user asks "how am I doing?"

**Prerequisites:**
- Plaid accounts linked and syncing
- Categories and budgets configured
- At least 2-3 months of transaction history

### Step 1: Sync & Pipeline

Run the monthly pipeline to ensure data is current:
```bash
python3 -m finance_cli monthly run --sync --month YYYY-MM                                  # preview: nothing written
python3 -m finance_cli monthly run --sync --month YYYY-MM --commit --reason "monthly close"  # apply
```
This runs: Plaid sync → dedup → auto-categorize → subscription detect → export.

If `--ai` is needed for remaining uncategorized transactions (it sends their descriptions and amounts to the AI
provider, so run it when the user asks; an import never runs it and prints the command for its own rows, `--ids`):
```bash
python3 -m finance_cli cat auto-categorize --ai
python3 -m finance_cli cat auto-categorize --ai --ids <id>,<id>   # only these rows, e.g. an import's uncategorized_ids
```

### Step 2: Financial Health Dashboard

Pull the one-page summary:
```bash
python3 -m finance_cli summary --format cli
```

**Key metrics to review with the user:**
- **Net worth trend** — is it growing or shrinking month over month?
- **Savings rate** — negative means spending exceeds income. Flag if below 0%.
- **Emergency fund** — less than 3 months is a warning; less than 1 month is critical.
- **Debt-to-income** — above 3x warrants immediate attention.
- **Data health** — unreviewed and uncategorized counts should trend toward zero.

### Step 3: Spending Trends

Compare spending by category across recent months:
```bash
python3 -m finance_cli spending trends --months 3 --format cli
```

**Agent decisions:**
- Flag categories with ↑ trend arrows — these are growing faster than their historical average.
- If a category jumped >50% month-over-month, investigate: `txn list --category "Category Name" --from YYYY-MM-01 --to YYYY-MM-30`
- Compare against budgets: `budget status --format cli`

### Step 4: Budget Review

Check budget performance:
```bash
python3 -m finance_cli budget status --format cli
```

**Agent decisions:**
- Categories consistently over budget → suggest budget increase or spending reduction
- Categories consistently under budget → suggest budget decrease (free up budget capacity)
- New high-spend categories without budgets → suggest adding budgets

### Step 5: Fixed Obligations Check

Review recurring costs:
```bash
python3 -m finance_cli liability obligations --format cli
```

**Agent decisions:**
- Compare total obligations to income — if obligations exceed 70% of income, flag as high risk
- Look for new subscriptions via `subs detect` (a preview; `--commit` writes) — any unexpected additions?
- Check for subscriptions that could be cancelled via `subs audit`

### Step 6: Forward Look

Project where things are heading:
```bash
python3 -m finance_cli projection --months 6 --format cli
python3 -m finance_cli goal status --format cli
```

**Agent decisions:**
- If net worth projection is declining, summarize the key drivers (high expenses vs low income vs debt growth)
- If goals are "not on track", suggest concrete actions (increase savings, reduce spending in specific categories, apply lump sum to debt)
- If debt payoff timeline is long, run `debt simulate --extra N --strategy compare` with achievable extra payment amounts

### Step 7: Create Monthly Plan

Lock in targets for the coming month:
```bash
python3 -m finance_cli plan create --month YYYY-MM
python3 -m finance_cli plan show --month YYYY-MM --format cli
```

### Presentation to User

Summarize findings in this order:
1. **Headlines** — net worth change, savings rate, emergency fund status
2. **Wins** — categories under budget, debt reduction progress, goal milestones
3. **Concerns** — overspending categories, rising trends, data quality issues
4. **Recommendations** — 2-3 specific, actionable items for the next month

---

## Debt Payoff Planning

**Goal:** Help the user understand their debt situation and develop an optimal payoff strategy.

**When to run:** When the user asks about debt, wants to pay off credit cards, or has a windfall (tax refund, bonus) to allocate.

**Prerequisites:**
- Liability data from Plaid (`plaid liabilities-sync`)
- Credit card balances current (`plaid balance-refresh`)

### Step 1: Current Debt Picture

```bash
python3 -m finance_cli debt dashboard --format cli
```

**Review with user:**
- Total debt balance and weighted average APR
- Which cards have highest APR (avalanche targets)
- Which cards have lowest balance (snowball targets)
- Cards with unknown APR — these need manual lookup
- Credit utilization per card (>30% impacts credit score)

### Step 2: Minimum Payment Baseline

```bash
python3 -m finance_cli debt interest --months 24 --format cli
```

Shows what happens with minimum payments only — total interest paid, balance trajectory. This is the "do nothing extra" scenario.

### Step 3: Find Extra Payment Capacity

```bash
python3 -m finance_cli debt impact --cut-pct 50 --months 3 --format cli
```

Shows which discretionary categories could be cut and the debt payoff impact. Helps the user find realistic extra payment amounts. Interest and months saved compare the same payoff model with and without the freed cash; when minimum payments alone never clear the balance within 360 months, no saving is estimated and each scenario reports its own payoff time.

**Agent decisions:**
- Identify the user's actual discretionary spending (the tool classifies automatically using `essential_categories` from rules.yaml)
- Suggest a realistic extra payment amount (not the maximum — the user needs to sustain it)
- If no discretionary spending to cut, suggest income-side strategies

### Step 4: Compare Strategies

```bash
python3 -m finance_cli debt simulate --extra 500 --strategy compare --format cli
```

Shows avalanche and snowball, each next to its own minimum-payments-only run (same payoff model, no extra):
- **Avalanche** — mathematically optimal, saves most interest
- **Snowball** — pays off smallest balances first, psychological wins
- For most users, avalanche is better unless they need motivational wins
- "Savings vs Minimums Only" reads "not estimated" when minimum payments alone never clear the balance within 360 months; the line then states the strategy's own payoff time.

### Step 5: Model Windfalls (if applicable)

If the user has a lump sum (tax refund, bonus, gift):
```bash
python3 -m finance_cli debt simulate --extra 500 --lump-sum 5000 --strategy compare --format cli
```

Shows the impact of a one-time payment on top of regular extra payments.

**Agent decisions:**
- Compare "lump sum to debt" vs "lump sum to emergency fund" if emergency fund is below 3 months
- If multiple windfall amounts are possible, run scenarios at different levels

### Step 6: Set Goals

Once a strategy is chosen:
```bash
python3 -m finance_cli goal set --name "Debt Free" --target 0 --metric total_debt --direction down
```

Track progress monthly via `goal status`.

### Presentation to User

1. **Current state** — total debt, monthly interest cost, time to payoff at minimums
2. **Opportunity** — how much extra payment is realistic from their budget
3. **Strategy comparison** — avalanche vs snowball with months and interest saved
4. **Recommendation** — specific strategy, monthly amount, and projected payoff date
5. **Next check-in** — set expectation for monthly review

---

## Goal Setting & Tracking

**Goal:** Help the user define and track financial milestones.

**When to run:** During initial setup, at life changes, or when the user expresses financial aspirations.

### Supported Goals

| Goal Type | Metric | Direction | Example |
|-----------|--------|-----------|---------|
| Emergency fund | `liquid_cash` | up | $25,000 in liquid savings |
| Debt freedom | `total_debt` | down | $0 total debt |
| Net worth milestone | `net_worth` | up | $100,000 net worth |
| Investment target | `investments` | up | $200,000 in investments |
| Savings rate | `savings_rate` | up | 20% savings rate |

### Step 1: Assess Current Position

```bash
python3 -m finance_cli summary --format cli
```

Review current values for each metric to establish baselines.

### Step 2: Set Goals

Work with the user to define realistic, ordered goals:

```bash
# Priority 1: Emergency fund (3-6 months expenses)
python3 -m finance_cli goal set --name "Emergency Fund" --target 25000 --metric liquid_cash

# Priority 2: Debt elimination
python3 -m finance_cli goal set --name "Debt Free" --target 0 --metric total_debt --direction down

# Priority 3: Net worth milestone
python3 -m finance_cli goal set --name "Net Worth 100K" --target 100000 --metric net_worth
```

**Agent decisions:**
- For emergency fund targets: calculate from actual monthly expenses (`summary` shows this)
- For debt goals: always use direction=down with target=0
- For savings rate: 20% is a common benchmark; adjust based on user's debt situation
- Suggest prioritization: emergency fund → high-interest debt → investments → other goals

### Step 3: Monitor Progress

```bash
python3 -m finance_cli goal status --format cli
```

Shows progress bars and time-to-target estimates for each goal.

**Agent decisions:**
- If a goal shows "Not on track" — the monthly trend is flat or adverse. Investigate why and suggest corrective actions.
- If progress is ahead of schedule — celebrate the win and discuss whether to accelerate or maintain pace.
- If a goal is completed (100%) — congratulate and suggest the next goal in priority order.

### Step 4: Course Corrections

When goals are off track:
1. Run `spending trends` to find where money is going
2. Run `budget status` to see where overspending occurs
3. Run `debt impact` to quantify the effect of spending changes
4. Update budgets or suggest specific category cuts

### Integration with Monthly Review

Goal status should be part of every [Monthly Financial Review](#monthly-financial-review) (Step 6). Track progress over time and adjust targets as circumstances change.

---

## Business Accounting & Tax Compliance

**Goal:** Help the user manage their business finances — track income/expenses, generate tax reports, file estimated taxes, track contractors and mileage deductions.

**When to run:** Quarterly for estimated tax payments, annually for tax prep, monthly for P&L review. Also when setting up a new business account or onboarding Stripe.

**Prerequisites:**
- At least one account flagged as business (`account set-business <id> --business --backfill`)
- Business transactions categorized with `use_type = 'Business'`
- Active DB-backed rulings configured for mixed business/personal expenses (rent, utilities, internet)
- P&L section mappings seeded (happens automatically via `setup init`)

### Initial Setup (One-Time)

#### 1. Flag Business Accounts

Identify which accounts are business-use and flag them:
```bash
python3 -m finance_cli account list --format cli
python3 -m finance_cli account set-business <account_id> --business --backfill
```
The `--backfill` flag retroactively sets `use_type = 'Business'` on all transactions for that account.

#### 2. Configure Mixed-Use Rulings

For expenses used partly for business and partly personally (home office rent, internet, electric), preview DB-backed rulings through MCP. A rule says only how much of a payment is a business expense for taxes (and its category); every part of a split still counts in the user's spending. It cannot share a cost with another person, and CashNerd has no way to do that yet: asked to split a cost with a partner, roommate or anyone else, make no rule and never change the charge's amount; say so plainly, say the whole charge stays in their spending, and offer a category of their own to see just those charges on the Transactions page (no entry they add, a repayment included, lowers their spending). Use the user's actual vendor descriptions, percentages, and effective dates; `business_pct=25` means 25%, not 0.25:
```python
rulings_add(
    label="Home-office rent",
    description_contains=["PROPERTY MANAGER"],
    business_pct=25,
    business_category="Rent",
    personal_category="Rent",
    effective_from="2026-01-01",
    year=2026,
)
rulings_add(
    label="Business internet",
    description_contains=["VERIZON"],
    business_pct=80,
    business_category="Utilities",
    personal_category="Utilities",
    effective_from="2026-01-01",
    year=2026,
)
```

These calls preview only (`saved: false`): each says which transactions the rule would change, as `would_change_transactions`. Repeat each with `commit=True`. In web chat or Telegram that call is the rule's one approval card, and the user's approval there is the confirmation the rulings contract requires: the rule is made active and applied to every matching transaction in the same call (split child transactions included). Where no approval surface asks the user (stdio or remote MCP, the CLI), the commit saves a proposal and changes no transaction: confirm it with the user's approval through `rulings_confirm(ruling_id=..., commit=True, reason=..., expect_plan=...)`, then preview and commit `rulings_apply(year=...)` to generate the split children. Either way the committed result's `took_effect`, `transactions_changed` and `effect` say exactly what happened; say a rule is in place only when they do. Categorization does not apply mixed-use splits.

Once a rule is active it is applied to matching transactions as they enter the ledger: CSV and statement imports, bank and Stripe syncs, and `txn_add`. The import's preview reports what the rules would do (`would_apply_rules`, `rule_effects`), the commit reports what they did (`rules_applied`, `rule_effects`), and undoing that import's ledger batch undoes the rules' changes with its rows. A transaction two equal rules disagree on is saved unchanged and named under `rule_effects.conflicts`; the import is not refused. A CSV or statement commit made against an approved preview saves nothing when the rules' effect changed since that preview: preview the file again. Rows already in the ledger when a rule is confirmed without an approval card, and rows that were waiting from before rules applied at import, change only through `rulings_apply(year=...)`, whose `not_applied` lists them by year.

#### 3. Connect Stripe (if applicable)

```bash
python3 -m finance_cli stripe link
python3 -m finance_cli stripe status
python3 -m finance_cli stripe sync
```

This syncs gross charges, fees, and refunds as business transactions. Revenue appears in `Income: Business` with `source = 'stripe'`.

Use a restricted read-only live key where possible; `stripe status` reports `key_kind`, `key_mode`, and per-resource `read_permissions`. Check the key's expiry and rotation settings in Stripe Dashboard; saved configuration is not proof that a key remains valid, and status does not report its expiration date. Never paste API keys or pairing URLs into chat, issue text, logs, or this document. Configure `STRIPE_API_KEY` privately (or use the supported per-user secret store) before `stripe link`; the finance CLI validates the configured credential rather than issuing a browser pairing URL.

`stripe revenue --year 2025` is a view of already-synced, active ledger rows, not an independent verification against Stripe. For filing evidence use the live `stripe tax-summary` recipe in [Ingest and provider evidence for tax prep](#stripe-tax-year-verification).

#### 4. Configure Tax Settings

Set up home office and tax parameters for the year:
```bash
python3 -m finance_cli biz tax-setup --year 2026 --method simplified --sqft 200
```

Options:
- `--method simplified` — IRS simplified method ($5/sqft, max 300 sqft = $1,500 deduction)
- `--method actual` — Actual expense method (requires tracking all home expenses)
- `--sqft` — Square footage of dedicated office space
- `--filing-status single|mfj` — For QBI deduction threshold
- `--salary` — W-2 salary for total income context in estimated tax

### Monthly Business Review

#### Step 1: P&L Statement

```bash
python3 -m finance_cli biz pl --month 2026-03 --format cli
```

Shows income statement broken into sections: Revenue, COGS, Gross Profit, Operating Expenses (by section: Marketing, Technology, Professional, Facilities, People, Other), and Net Income.

**Agent decisions:**
- Compare to prior month: `biz pl --month 2026-02 --format cli`
- If expenses in a section seem high, drill in: `txn list --use-type Business --category "Software & Subscriptions" --from 2026-03-01 --to 2026-03-31`
- Check P&L section mappings: `biz pl` will show "(unmapped)" for categories not assigned to a P&L section

#### Step 2: Cash Flow

```bash
python3 -m finance_cli biz cashflow --month 2026-03 --format cli
```

Shows operating, investing, and financing cash flows from business accounts only.

#### Step 3: Business Budget Check

```bash
python3 -m finance_cli biz budget status --month 2026-03 --format cli
```

Compares actual spend against section-level budgets. Set budgets with:
```bash
python3 -m finance_cli biz budget set --section opex_technology --amount 500 --period monthly --from 2026-01
```

#### Step 4: Revenue Trends

```bash
python3 -m finance_cli biz forecast --months 6 --format cli
python3 -m finance_cli biz seasonal --format cli
```

Forecast shows revenue trend by stream (Stripe, Kartra, Gumroad, Amazon KDP, etc.) with linear regression projections. Seasonal shows month-of-year patterns with confidence levels.

#### Step 5: Runway

```bash
python3 -m finance_cli biz runway --months 6 --format cli
```

Shows burn rate and how many months of operating cash remain at current spend levels.

### Quarterly Estimated Tax

Run before each IRS estimated tax deadline (Apr 15, Jun 15, Sep 15, Jan 15):

```bash
python3 -m finance_cli biz estimated-tax --quarter 2026-Q1 --include-se --format cli
```

**What it calculates:**
- YTD net business income (from Schedule C categories)
- Self-employment tax (Social Security + Medicare on 92.35% of net income)
- Federal income tax estimate (using bracket tables)
- Total estimated tax due for the quarter
- Safe harbor amount (prior year's total tax / 4)

**Agent decisions:**
- Compare estimated tax to safe harbor — if safe harbor is lower, the user can pay that instead
- If income is lumpy (e.g., big Q4), suggest adjusting quarterly amounts rather than equal installments
- Flag if the user hasn't set `--salary` and has W-2 income — total income affects bracket

### Annual Tax Prep

#### Step 1: Schedule C Summary

```bash
python3 -m finance_cli biz tax --year 2025 --format cli
```

Shows the full Schedule C with:
- Line 1: Gross receipts
- Line 2-6: Returns, COGS, gross profit
- Line 7-27: Expenses by Schedule C line item (mapped via `schedule_c_map` table)
- Line 28-31: Net profit/loss
- Home office deduction (simplified or actual method)
- QBI (Qualified Business Income) deduction estimate

**Agent decisions:**
- Verify all business categories map to Schedule C lines — unmapped categories show as "(unmapped)" and won't appear on the return
- Check deduction percentages in `schedule_c_map` — some categories like "Meals" are only 50% deductible
- Flag large or unusual expense categories for user review

#### Step 2: Full Tax Package Export

```bash
python3 -m finance_cli biz tax-package --year 2025 --format cli
```

Exports a comprehensive tax package including:
- Schedule C summary
- All business transactions grouped by category
- Revenue by source
- Home office calculation
- Mileage deduction summary

#### Step 3: 1099 Contractor Report

```bash
python3 -m finance_cli biz 1099-report --year 2025 --format cli
```

Shows per-contractor payment totals. Flags contractors paid $600+ (1099-NEC threshold).

**Prerequisite:** Contractors must be registered and payments linked:
```bash
python3 -m finance_cli biz contractor add --name "Jane Smith" --tin-last4 1234 --type individual
python3 -m finance_cli biz contractor link --contractor-id <id> --transaction-id <txn_id>
```

#### Step 4: Mileage Deduction

```bash
python3 -m finance_cli biz mileage summary --year 2025 --format cli
```

Shows total business miles and deduction at the IRS standard rate. Trips are logged throughout the year:
```bash
python3 -m finance_cli biz mileage add --date 2026-03-04 --miles 25.5 --purpose "Client meeting" --destination "Midtown"
```

### Key Tables & Mappings

| Table | Purpose |
|-------|---------|
| `pl_section_map` | Maps categories → P&L sections (revenue, cogs, opex_*) |
| `schedule_c_map` | Maps categories → Schedule C line items with deduction % |
| `biz_section_budgets` | Section-level expense budgets |
| `mileage_log` | Business trip records: date, miles, purpose, destination |
| `mileage_rates` | IRS standard mileage rates by year |
| `contractors` | 1099-NEC contractors: name, TIN last 4, entity type |
| `contractor_payments` | Links transactions to contractors |
| `stripe_connections` | Stripe API connections for revenue sync |

### Split Rule Mechanics

When a split rule matches a transaction, the system:
1. Creates two child transactions (business and personal portions)
2. Sets the parent transaction to `is_active = 0`
3. Children inherit the parent's date, description, and account
4. Each child gets the appropriate `use_type`, `category`, and proportional `amount_cents`

This means `biz pl` only sees the business portion of split expenses, and personal reports only see the personal portion.

### Agent Decisions — Common Patterns

- **New vendor shows up in business expenses but isn't mapped** → Add keyword rule to `rules.yaml` with `use_type: Business`, then check if the category maps to a P&L section
- **User asks "is this deductible?"** → Check `schedule_c_map` for the category. If mapped with `deduction_pct < 100`, explain the partial deduction (e.g., meals at 50%)
- **Revenue seems low** → Check `stripe sync` status, verify business income transactions aren't miscategorized, run `biz forecast` to see the trend
- **Estimated tax seems too high** → Check if personal expenses are leaking into business categories (audit `txn list --use-type Business`), verify split rule percentages are correct
- **1099 threshold approaching** → Proactively flag when a contractor is nearing $600 to ensure the user has their TIN on file

---

## Category Taxonomy Design

**Goal:** Help the user build a personalized hierarchical category taxonomy from their existing flat category set.

**When to run:** After the user has imported enough transactions to have meaningful data (100+ transactions across multiple categories). Usually after initial data quality cleanup.

**Prerequisites:**
- Categories table has data (`cat list` returns categories with transaction counts)
- Category data quality is clean (no major misclassification issues)
- `parent_id` and `level` columns exist on the categories table

### Phase 1: Audit Current State

Understand what the user's data looks like before proposing any structure.

1. **Pull category distribution** — query active transaction counts by category to understand where spending volume lives:
   ```sql
   SELECT c.name, c.is_income, COUNT(t.id) AS txn_count,
          SUM(t.amount_cents) AS total_cents
     FROM categories c
     LEFT JOIN transactions t ON t.category_id = c.id AND t.is_active = 1
    GROUP BY c.id ORDER BY txn_count DESC;
   ```

2. **Review provider category signals** — the `source_category` field preserves what Plaid/bank originally called each transaction. These already have a natural hierarchy (e.g., Plaid PFC: `FOOD_AND_DRINK` → `FOOD_AND_DRINK_RESTAURANT`). Analyze which provider groups map to which local categories:
   ```sql
   SELECT c.name AS local_category,
          t.source_category,
          COUNT(*) AS cnt
     FROM transactions t
     JOIN categories c ON c.id = t.category_id
    WHERE t.is_active = 1 AND t.source_category IS NOT NULL
    GROUP BY c.name, t.source_category
    ORDER BY c.name, cnt DESC;
   ```

3. **Identify natural groupings** — look for categories that share a provider primary group. For example, if Coffee, Dining, and Groceries all come from `FOOD_AND_DRINK_*` source categories, they naturally belong under a "Food & Drink" parent.

4. **Check for user-created categories** — `is_system = 0` categories were created by the user or by import processes. These may need to be folded into the hierarchy or kept as custom leaves.

### Phase 2: Research & Draft Hierarchy

Use provider taxonomy as the backbone, but design for the user's actual spending patterns.

1. **Map Plaid PFC primary groups to parent categories.** The `PFC_PRIMARY_MAP` in `categorizer.py` already defines the mapping from Plaid's primary groups to local categories. Use this as the starting skeleton:
   - `FOOD_AND_DRINK` → Food & Drink (children: Coffee, Dining, Groceries)
   - `TRANSPORTATION` → Transportation (single child or split: Rideshare, Gas, Transit, Parking)
   - `RENT_AND_UTILITIES` → Housing (children: Rent, Utilities)
   - etc.

2. **Decide depth** — 2 levels is the sweet spot for personal finance. More than 2 levels adds complexity without proportional insight. Parent categories are for rollup reporting; leaf categories are for transaction-level detail.

3. **Handle edge cases:**
   - **Income categories** — keep separate tree (Income → Salary, Business, Other)
   - **Payments & Transfers** — exclude from spending rollups (flagged via `is_payment`). Note: Plaid marks ALL `TRANSFER_OUT` as payments, including checks. The `payment_exclusions` list in `rules.yaml` suppresses `is_payment` for patterns like "Check " so they surface as uncategorized instead of being hidden.
   - **Personal Expense** — this is a catch-all. The agent should help the user decide: keep as a leaf under a parent, or break it up further based on their data
   - **User-created categories** — ask the user where these fit, or suggest placements based on transaction descriptions

4. **Present the draft to the user** — show a tree view with transaction counts at each node so they can see how their spending rolls up:
   ```
   Food & Drink (817)
   ├── Dining (492)
   ├── Groceries (293)
   └── Coffee (52)

   Transportation (465)
   └── Transportation (465)

   Housing (39)
   ├── Rent (10)
   └── Utilities (29)
   ```

### Phase 3: User Review & Iteration

This is interactive — the agent proposes, the user adjusts.

1. **Walk through each parent group** — explain what's in it, why, and what the rollup means for their spending reports.

2. **Ask about ambiguous categories:**
   - "Personal Expense has 426 transactions — do you want to keep it as-is, or should we break it into subcategories?"
   - "Software & Subscriptions could live under 'Professional' or stay standalone — what makes sense for how you think about this spending?"

3. **Ask about granularity preferences:**
   - "Do you want Transportation broken into Rideshare / Gas / Transit, or is one bucket enough?"
   - "Should we split Entertainment into subcategories (Music, Streaming, Events)?"

4. **Iterate** — update the tree based on feedback, re-show with counts.

### Phase 4: Apply the Hierarchy

Once the user approves the tree:

1. **Create parent categories:**
   ```
   cat add "Food & Drink"
   cat add "Housing"
   ```

2. **Assign parents to existing leaf categories:**
   ```sql
   UPDATE categories SET parent_id = (SELECT id FROM categories WHERE name = 'Food & Drink'), level = 1
    WHERE name IN ('Coffee', 'Dining', 'Groceries');
   ```
   (Or via future `cat set-parent` command if implemented.)

3. **Verify the tree:**
   ```
   cat list  -- should show parent/child relationships
   ```

4. **Update `CANONICAL_CATEGORIES`** in `user_rules.py` if new parent categories are added as system categories.

5. **Test rollup queries** — confirm spending reports aggregate correctly to parent level.

### Phase 4b: Post-Hierarchy Data Quality Audit

The rollup view often reveals misclassifications that weren't obvious in the flat list. After applying the hierarchy, audit each parent group's composition.

1. **Check catch-all categories** — Personal Expense, Shopping, and Other tend to accumulate misclassified transactions. Query the provider signal (`source_category`) for each to find items that belong elsewhere:
   ```sql
   SELECT t.source_category, COUNT(*) AS cnt,
          printf('$%.0f', ABS(SUM(t.amount_cents))/100.0) AS total
     FROM transactions t JOIN categories c ON c.id = t.category_id
    WHERE c.name = 'Personal Expense' AND t.is_active = 1
    GROUP BY t.source_category ORDER BY cnt DESC;
   ```

2. **Look for keyword overrides** — transactions where a keyword rule placed them in a catch-all but the provider knew the right category. Common patterns:
   - "Fees & Adjustments" provider label overridden by broad keywords (e.g., "ANNUAL FEE" in Personal Expense instead of Bank Charges & Fees)
   - Installment plan fees (e.g., "PLAN FEE - CURSOR") matched by vendor keywords instead of fee keywords
   - AI-categorized transactions from before payment detection was added

3. **Fix keyword placement** — move fee/charge keywords to Bank Charges & Fees, remove overbroad keywords from catch-all blocks. Then reset affected transactions and re-run:
   ```
   cat auto-categorize
   ```

4. **Verify parent group sizes make sense** — if a parent group has unexpectedly high or low transaction counts relative to its children, investigate. The rollup should feel intuitively right.

### Phase 5: Enable Hierarchy-Aware Reporting

Built into the CLI — reporting commands automatically roll up to parent groups.

**Commands updated:**

1. **`weekly`** — groups spending by parent category with indented children:
   ```
   Food & Drink: -303.33
     Groceries: -149.17
     Dining: -104.58
     Coffee: -49.58
   Professional: -632.10
     Professional Fees: -362.54
     Software & Subscriptions: -269.56
   Transportation: -6.00
   ```
   Standalone categories (no children) show without indentation. JSON output includes `group_name` on every row for programmatic access.

2. **`daily`** — each transaction includes `group_name` alongside `category_name`, enabling `Group > Category` display (e.g., "Professional > Software & Subscriptions").

3. **`budget suggest`** — cut suggestions roll up to parent groups so recommendations are actionable at the right level (e.g., "cut Food & Drink by $36" instead of three separate line items).

4. **`budget status`** and **`budget forecast`** — group by parent category with rollup totals and indented children, same pattern as `weekly`. Budgets are still set per-leaf, but the display shows parent-level aggregation:
   ```
   Food & Drink: spent=-1309.94 budget=775.00 remaining=-534.94
     Dining: spent=-918.65 budget=300.00 remaining=-618.65
     Groceries: spent=-284.46 budget=400.00 remaining=115.54
     Coffee: spent=-106.83 budget=75.00 remaining=-31.83
   ```
   Setting a budget on a parent category is blocked — `set_budget()` enforces leaf-only budgets.

5. **`export monthly-summary`** — CSV includes `group_name` column for pivot table analysis.

**Implementation pattern:**
All rollup queries use the same JOIN:
```sql
LEFT JOIN categories p ON p.id = c.parent_id
COALESCE(p.name, c.name) AS group_name
```
This means standalone categories (like Transportation with no parent) use their own name as the group.

### Design Principles

- **2 levels max** — parent (rollup) and leaf (transaction-level). Keep it simple.
- **Provider-informed, user-decided** — use Plaid PFC / bank labels as the starting skeleton, but the user has final say on groupings.
- **Leaf categories don't change** — the existing 22 canonical categories remain as leaves. We're adding parents above them, not renaming or merging.
- **Payments excluded** — `is_payment = 1` transactions are excluded from spending rollups regardless of hierarchy.
- **Reversible** — setting `parent_id = NULL` on a category removes it from the tree with no data loss.

### Key Data Sources

| Source | What it tells us | How to query |
|--------|-----------------|--------------|
| `categories` table | Current flat category set | `cat list` |
| `transactions.source_category` | Provider's original label (Plaid PFC detailed, bank label) | SQL group by |
| `PFC_PRIMARY_MAP` in `categorizer.py` | Plaid primary → local category mapping | Code read |
| `category_mappings` table | Source category → canonical category rules | SQL query |
| `rules.yaml` `category_aliases` | Legacy/bank label → canonical name aliases | File read |

---

## Subscription Audit

**Goal:** Produce a clean, accurate subscription tracker — detect recurring charges, verify amounts/categories/use_type, identify stale entries, surface cancellation opportunities, and quantify total subscription burn.

**When to run:** Monthly as part of Phase 1 "Stop the Bleeding", or when the user suspects subscription creep.

**Prerequisites:**
- At least 3 months of transaction history (for pattern detection)
- Categories and keyword rules configured
- `subs detect --commit` has been run at least once

### Step 1: Run Detection & Pull Current List

```bash
python3 -m finance_cli subs detect            # preview: what would be added, refreshed or deactivated
python3 -m finance_cli subs detect --commit --expect-plan <plan_hash> --reason "record detected subscriptions"   # write it; `ledger undo <batch>` reverses it
python3 -m finance_cli subs list --format cli
```

The CLI list shows each subscription's ID prefix. `subs update` and `subs cancel` accept an unambiguous prefix, so copy the displayed ID prefix unless the command asks for the full ID.

**What to look for:**
- Total monthly burn — is it in line with expectations?
- Any vendors the user doesn't recognize
- Subscriptions marked as wrong `use_type` (Business vs Personal)

### Step 2: Verify Each Subscription Against Transaction Data

For each subscription in the list, pull the actual transaction history to verify:

```bash
python3 -m finance_cli txn search --query "VENDOR_NAME" --limit 20
```

**Common issues the auto-detector gets wrong:**

1. **Inflated amounts from plan fees** — Amex "Pay It Plan It" creates `PLAN FEE - <vendor>` transactions at $1-2 each. The detector sees these as the subscription charge instead of (or in addition to) the real charge, inflating the detected amount and distorting frequency.
   - Fix: Ensure plan fee keyword rule has higher priority/longer match than vendor keywords (see `rules.yaml` "PLAN FEE -" at priority 10)

2. **Variable-amount subscriptions missed** — Usage-based services (metered API or cloud usage charges) have different amounts each month. The detector expects consistent amounts and misses them entirely.
   - Fix: Manually add with `subs add` at the average monthly amount

3. **Multiple charges per vendor per month** — Services with multiple seats/plans (e.g., a vendor billing two seats plus usage) appear as inconsistent patterns rather than a single subscription.
   - Fix: Add each seat/plan as a separate subscription entry

4. **Stale subscriptions not auto-expired** — Cancelled services remain "active" in the tracker indefinitely. No mechanism to flag subs with no charges in 60+ days.
   - Fix: For each subscription, verify there are recent charges. Cancel stale entries with `subs cancel <id>`

5. **Apple.com/Bill bundles multiple services** — Apple bills all subscriptions (iCloud, Apple TV+, apps) under one merchant name at different amounts on different dates. The detector picks up one pattern and misses the others.
   - Fix: Look at all distinct recurring amounts. Update the auto-detected entry to the combined total with `subs update <id> --amount <total>`

### Step 3: Walk Through With User

Go subscription by subscription and ask:
- **Is this still active?** — If no charges in 60+ days, suggest cancelling from tracker
- **Is the amount correct?** — Compare to actual recent charges
- **Is the use_type right?** — Business tools on personal cards may be detected as Personal
- **Is this essential?** — Flag discretionary subs for potential cuts

**Agent decisions per subscription:**
- If the user says "already cancelled" → `subs cancel <id>`
- If amount is wrong → `subs update <id> --amount <correct_amount>`
- If use_type is wrong → `subs update <id> --use-type Business` or `subs update <id> --use-type Personal`
- If the user doesn't recognize it → search transactions to identify the vendor

### Step 4: Identify Missing Subscriptions

The auto-detector misses subscriptions that don't match its pattern criteria. Manually search for known subscription vendors:

```bash
# Search for common SaaS/subscription patterns
python3 -m finance_cli txn search --query "ANTHROPIC"
python3 -m finance_cli txn search --query "OPENAI"
python3 -m finance_cli txn search --query "CLAUDE.AI"
python3 -m finance_cli txn search --query "CURSOR"
```

Also check the user's `Software & Subscriptions` category for recurring vendors not in the tracker:
```bash
python3 -m finance_cli txn list --category "Software & Subscriptions" --from 2025-12-01 --limit 50
```

Add missing subscriptions:
```bash
python3 -m finance_cli subs add --vendor "<vendor>" --amount <monthly amount> --frequency monthly --category "Software & Subscriptions" --use-type Business
```

### Step 5: Fix Underlying Categorization Issues

Subscription audit often reveals categorization problems:

1. **Transactions in wrong category** — e.g., NordVPN in "Casinos and Gambling", plan fees in "Software & Subscriptions"
   - Fix: `txn categorize <id> --category "correct category" --remember`
   - For bulk: `txn categorize --ids id1,id2 --category "correct category"` (or `--query/--from/--to`) previews by default; re-run with `--commit --expect-plan <plan_hash>` to apply, and undo with `ledger undo <batch_id> --commit --reason "..."`
   - To change `use_type` on existing rows: `txn set-use-type --ids id1,id2 --use-type Business --reason "..."` (preview), then `--commit --expect-plan <plan_hash>`

2. **Missing keyword rules** — new vendors not matched by any rule
   - Fix: Add to `rules.yaml` under the appropriate category block
   - Then: `cat auto-categorize` to apply retroactively

3. **Keyword rule priority conflicts** — e.g., "PLAN FEE - CLAUDE.AI" matching "CLAUDE.AI" keyword (9 chars) instead of "PLAN FEE -" (10 chars) because longest-keyword-wins
   - Fix: Ensure the correct keyword is longer, or bump its priority in `rules.yaml`

### Step 6: Produce Final Summary

```bash
python3 -m finance_cli subs list --format cli
python3 -m finance_cli subs total --format cli
```

Present to the user organized by use_type:
- **Business subscriptions** — total, largest items, any that could be downgraded
- **Personal subscriptions** — total, essential vs discretionary
- **Potential savings** — specific subs to cancel/downgrade and the monthly impact

### Step 7: Connect to Action Plan

If the user has a financial action plan or debt payoff strategy:
- Quantify subscription savings vs baseline
- Run `subs audit` to classify essential vs discretionary
- Run `debt impact` to model how subscription cuts accelerate debt payoff

```bash
python3 -m finance_cli subs audit --format cli
python3 -m finance_cli debt impact --cut-pct 50 --format cli
```

### Known Detector Limitations (SUB-001)

The auto-detector has documented limitations (see BUG_BACKLOG.md SUB-001):
1. Misses variable-amount recurring charges (usage-based billing)
2. Confused by multiple charges per vendor per month (multi-seat plans)
3. No staleness detection (cancelled subs stay "active")
4. Plan fees ($1-2 Amex installment fees) inflate detected amounts

Until these are fixed, **manual verification against transaction data is essential** for every subscription audit.

---

## Expense Budget Setting

**Goal:** Set realistic but disciplined spending budgets for discretionary categories, tied to the financial action plan's savings targets. Budgets create accountability for the expense-cutting lever of the gap analysis.

**When to run:** After the [Financial Gap Analysis](#financial-gap-analysis--action-planning) identifies a monthly gap, and after the [Subscription Audit](#subscription-audit) has cleaned up recurring costs. Also useful during monthly reviews when budgets need tightening or loosening.

**Prerequisites:**
- Gap analysis complete with savings targets defined
- Subscription audit complete (so subscription costs are accurate)
- At least 2-3 months of spending data for reliable averages
- Categories are clean (run [Category Data Quality Cleanup](#category-data-quality-cleanup) first if needed — budget tracking is meaningless if transactions are miscategorized)

### Setting Budgets Without a Gap Analysis (Starter Path)

For users who haven't done a gap analysis yet (typically < 3 months of data):

1. Run `spending_trends` for whatever data exists (even 1 month)
2. Use current spending levels as the baseline — don't try to reduce yet
3. Set budgets at approximately current levels for the top 3-5 discretionary categories
4. Frame as maintenance budgets: "These track your current spending so you'll notice if anything spikes. After a full gap analysis, we can set reduction targets."

This is the approach used in New User Quick Start (#12). The full workflow below applies after a gap analysis has identified specific reduction opportunities.

### Step 1: Pull Spending Averages

Get the 3-month average for each category to understand the baseline:

```bash
python3 -m finance_cli spending trends --months 3 --view personal --format cli
python3 -m finance_cli spending trends --months 3 --view business --format cli
```

**Key output:** Per-category monthly average and trend direction (growing/shrinking). Focus on the top discretionary categories — these have the most room to cut.

### Step 2: Check Existing Budgets

```bash
python3 -m finance_cli budget list --format cli
```

**Watch for:**
- **Use-type split** — `budget list` shows `[Personal]` and `[Business]`; treat same-category rows as distinct if the use type differs
- **True duplicate entries** — same category + use_type + period with overlapping active dates should be cleaned up
- **Expired entries** — budgets with `effective_to` in the past. These are dead rows that can be deleted

### Step 3: Clean Up Stale Budgets

Remove expired or duplicate budget entries with the budget delete command:

```bash
python3 -m finance_cli budget delete --id <budget_id>
python3 -m finance_cli budget delete --category Dining --period monthly --view personal
```

Only delete entries that are clearly stale (expired `effective_to`) or true duplicates (same category + use_type + period).

### Step 4: Build the Budget Table

Create a comparison table for the user:

| Category | 3-Mo Avg | Current Budget | Proposed Target | Monthly Savings |
|---|---|---|---|---|
| Dining | <3-mo avg> | <current> | <target> | <avg − target> |
| Shopping | <3-mo avg> | <current> | <target> | <avg − target> |
| ... | ... | ... | ... | ... |

**How to set targets:**

1. **Discretionary categories** (Dining, Shopping, Entertainment, Coffee, Travel) — these are the primary levers. Set targets aggressively below the average, but not to zero. The user needs to sustain these budgets month over month.

2. **Essential categories** (Rent, Utilities, Insurance, Groceries) — set at or slightly above actual spend. These aren't cut targets, they're tracking guardrails.

3. **Business categories** — set separately using `--view business`. Business budgets are about cost control, not gap-closing (business expenses should generate ROI).

**Agent decisions:**
- Total savings from discretionary budget cuts should align with the action plan's monthly savings target
- If the user pushes back on a target, negotiate — a slightly higher budget the user will keep is better than no budget
- Flag categories where the average is already below budget — these don't need tightening

### Step 5: Set the Budgets

For new budgets:
```bash
python3 -m finance_cli budget set --category Dining --amount <monthly target>
python3 -m finance_cli budget set --category Shopping --amount <monthly target>
```

For updating existing budgets:
```bash
python3 -m finance_cli budget update --category Dining --amount <new target> --view personal
python3 -m finance_cli budget update --id <budget_id> --amount <new target>
```

**Important:** `budget set` upserts the active row for the same category, period, and view. Use `budget update` when you are intentionally changing an existing target and `budget delete` when removing stale rows.

### Step 6: Verify and Present

```bash
python3 -m finance_cli budget status --format cli
```

Shows current month spend vs budget for each category. Present to the user with:
- Which categories are already over budget (if mid-month)
- Which have headroom
- Total monthly savings if all budgets are hit

### Step 7: Connect to Action Plan

Update the action plan document with:
- Budget targets set (mark as complete)
- Expected monthly savings from budget discipline
- How the savings feed into debt payoff (e.g., "the monthly budget savings go to the highest-APR card")

### Monthly Budget Review

Part of every [Monthly Financial Review](#monthly-financial-review):

```bash
python3 -m finance_cli budget status --format cli
python3 -m finance_cli budget forecast --format cli
```

**Agent decisions during review:**
- If a category is consistently over budget for 2+ months → either the budget is unrealistic (raise it) or the user needs more aggressive behavior change (discuss strategies)
- If a category is consistently under budget → consider tightening further or celebrating the win
- If new spending categories emerge that aren't budgeted → add them
- Adjust targets quarterly based on actual performance

### Lessons from Real Sessions

- **Budget update/delete now exists** — use `budget update` / `budget delete`; older session notes that recommend raw SQL are stale.
- **Use_type split is visible** — Personal and Business budgets now show in `budget list`; do not collapse them into one target.
- **Budget targets should come from the action plan** — not arbitrary. Derive each target from the gap analysis's monthly savings need and how it splits across categories. Budgets without a reason behind them don't stick.
- **Only complete months are compared, streaked or averaged** — a month is complete when the ledger's newest transaction is within three days of the month's end (the month in progress included); a month with no transaction at all (before the data, after it, or in a gap between imports) has no data and null figures, never $0. `spending_trends` lists the complete ones in `complete_months`, labels any other month with data in `partial_month_labels` (e.g. "through Oct 15") and explains every incomplete month in `month_notes`. For "this month vs last month" read its `this_month_vs_last` first: each month's figure with its own span, `change` only when both are whole months, and an `answer` that says why not and what import would make them comparable. Quote a partial month with its label; never compare it with another month, average it, prorate it or project it to month-end. A pace, forecast or on-track call needs data that reaches today or the month's end: the budget tools answer "am I on track?" in `on_track` (with `pace_ready`), and when it is not answerable they return no forecast and you make none.

---

## Budget Monitoring & Alerts

**Goal:** Proactively surface budget overages and at-risk categories so the user gets early warnings before the month ends, rather than discovering overspending after the fact. This is the enforcement mechanism that makes budgets stick.

**When to run:** Continuously throughout the month — integrated into weekly summaries, monthly pipeline, and available on-demand via CLI/MCP. Most valuable mid-month (day 10-20) when projections stabilize.

**Prerequisites:**
- Budgets set for key categories (see [Expense Budget Setting](#expense-budget-setting))
- Transactions flowing regularly (Plaid sync or manual imports)
- At least a few days of data in the current month (day 1-2 projections are noisy)

### How It Works

The `budget alerts` command wraps the existing `budget forecast` run-rate projection with alert classification:

1. Calculates **daily run rate** = total spend / days elapsed
2. Projects **end-of-month spend** = daily run rate × days in month
3. Classifies each budgeted category by severity:
   - **OVER** — actual spend already exceeds budget (immediate attention)
   - **AT RISK** — projected to exceed budget at current pace (course-correct now)
   - **WARNING** — projected to exceed 80% of budget (watch closely)
   - **OK** — on track (no action needed)

### Step 1: Run Budget Alerts

**Standalone check:**
```bash
python3 -m finance_cli budget alerts --view personal --format cli
```

**Via MCP (for agent use):**
```python
budget_alerts(view="personal")
```

**Example output:**
```
Budget Alerts — <Month YYYY> (day <d> of <n>, <r> days remaining)

OVER BUDGET:
  Dining [Personal]: <spent> spent / <budget> budget (105%) — <amount> over

AT RISK (projected to exceed):
  Shopping [Personal]: <spent> spent / <budget> budget — on pace for <projected> (<amount> over)

WARNING (>80% projected):
  Coffee [Personal]: <spent> spent / <budget> budget — on pace for <projected> (<amount> over)

12 categories on track
```

### Step 2: Interpret the Alerts

**Agent decisions by severity:**

- **`pace_ready` false** (the data stops before today, or covers only the month's first 3 days): nothing is at risk, a warning or OK - only a budget already over is listed. The reply is `on_track.answer`: each budget's spent and left to the date the data reaches, and what would answer the question (importing the missing days, or waiting until 4 days of the month have data).

- **OVER**: The budget is already blown. Discuss with the user:
  - Was this a one-time spike or a pattern?
  - Should the budget be raised (unrealistic target)?
  - Or should spending be frozen for the rest of the month?

- **AT RISK**: There's still time to course-correct. Show the user:
  - Current daily run rate vs what they can spend per remaining day
  - `remaining_daily_budget` field tells them exactly how much per day remains for the category
  - Specific transactions driving the overage if a few big purchases skewed it

- **WARNING**: Flag but don't alarm. Mention in passing during check-ins.

- **OK**: Don't mention — no news is good news.

### Step 3: Early-Month Noise

**Important caveat:** Early in a month, projections are noisy. A single grocery run on day 2 extrapolated to 31 days looks like a massive overage, so no projection is made until 4 days of the month have data (`pace_ready` stays false; `month_note` says how many days there are).

**Agent decisions:**
- Days 4-7: Projections exist but are early. Don't recommend drastic action.
- Days 8-15: Projections stabilize. Flag at-risk categories with moderate confidence.
- Days 16+: Projections are reliable. OVER and AT RISK categories need real attention.

### Integration Points

Budget alerts are already integrated into three places:

1. **`weekly` command** — alerts appended to current-week output (CLI and JSON). Skipped for historical `--week` views since projections use `date.today()`.

2. **`monthly run` pipeline** — budget check runs as a health check step, reporting counts: `✓ Budget check: 1 over budget, 2 at risk`

3. **Standalone `budget alerts`** — CLI and MCP tool for on-demand checking.

### Step 4: Connect to Action Plan

Budget alerts tie directly to the [Financial Gap Analysis](#financial-gap-analysis--action-planning) savings targets:

- If discretionary budgets (Dining, Shopping, Entertainment, Coffee, Travel) are consistently AT RISK or OVER, the action plan's monthly savings target won't be met
- Use `budget status` for the full picture (all categories with remaining amounts)
- Use `debt impact` to show the user what budget overages mean for debt payoff timeline

### Monitoring Cadence

| Timing | Action |
|--------|--------|
| Weekly | Check `budget alerts` during weekly review — built into `weekly` output |
| Mid-month (day 15) | Standalone `budget alerts` check — projections are now reliable |
| End of month | `budget status` for final actuals vs budget |
| Monthly pipeline | `monthly run` includes budget check automatically |
| Agent check-in | Proactively call `budget_alerts()` MCP tool at start of finance conversations |

### Agent Check-In Protocol

When the user starts a conversation related to finances, spending, budgets, or the action plan, the agent should **proactively** run `budget_alerts(view="personal")` before diving into the requested task. This surfaces budget issues early without the user having to ask.

**When to trigger:**
- User asks about finances, spending, budget status, or the action plan
- User asks to review transactions, do a weekly/monthly check-in, or plan purchases
- Start of any session where finance CLI work is expected
- NOT needed for pure development/code tasks on the finance_cli codebase itself

**How to present:**
- If **no alerts** (all OK): Don't mention it — no news is good news
- If **warnings only** (>80% projected): Brief one-liner: "Heads up — Dining is trending at 92% of budget this month."
- If **at risk** (projected to exceed): Call it out with the projected overage and the `remaining_daily_budget` from the tool result.
- If **over budget**: Lead with it: the category, how far over its budget it is, and the days left in the month, all from the tool result.

**Tone:** Informational, not judgmental. The goal is awareness, not guilt. Present the data and let the user decide how to respond.

**Timing within conversation:** Surface alerts early (first or second message), then move on to whatever the user actually asked about. Don't belabor the point — one mention per conversation unless the user wants to dig in.

### Lessons from Implementation

- **Run-rate projection already existed** in `monthly_budget_forecast()` — the alerts feature is a thin classification layer on top, not new math
- **Early-month noise is real** — in the first days of a month several categories can show "at risk" from normal spending extrapolated from a tiny sample
- **The `remaining_daily_budget` field is the most actionable number** — it tells the user exactly how much they can spend per day to stay on budget
- **Codex review caught 10 issues** across 4 rounds before implementation — edge cases like zero budgets, historical week views, and return contract mismatches were all fixed pre-implementation

---

## Category Data Quality Cleanup

**Goal:** Fix systematic misclassifications by leveraging provider category signals (`source_category`) and tuning keyword rules.

**When to run:** After initial data import, or when the user notices spending reports look wrong.

**Reference implementation:** See `docs/completed/CATEGORY_DATA_CLEANUP_PLAN.md` for a completed example of this workflow.

### Steps

1. **Dry run to assess scope:**
   ```
   cat auto-categorize --dry-run
   ```
   Shows how many transactions would change and by which source (vendor_memory, keyword_rule, category_mapping, AI).

2. **Audit provider signals** — query `source_category` for transactions in catch-all categories (Personal Expense, Shopping) to see if the provider already knows the right category:
   ```sql
   SELECT t.source_category, COUNT(*) FROM transactions t
     JOIN categories c ON c.id = t.category_id
    WHERE c.name = 'Personal Expense' AND t.is_active = 1
      AND t.source_category IS NOT NULL
    GROUP BY t.source_category ORDER BY COUNT(*) DESC;
   ```

3. **Identify overbroad keywords** — keywords like `TST` (Toast POS prefix) or `TIN` (matches "CUPERTINO") that override correct provider categories. Remove or narrow them in `rules.yaml`.

4. **Move misplaced keywords** — keywords in the wrong category block (e.g., LYFT in Personal Expense instead of Transportation).

5. **Add missing keywords** — vendors that consistently land in the wrong category.

6. **Apply and verify:**
   ```
   cat auto-categorize
   cat auto-categorize --ai  # for remaining NULLs
   ```

7. **Spot check by vendor** — query transactions for specific vendors to confirm correct placement.

### Key principle
Provider categories (`source_category`) are a strong signal — Plaid and banks usually know what a transaction is. Keyword rules should only override when the provider is wrong, not as a catch-all.

---

## Tax-year ledger hygiene

**Goal:** Reach a reconciled, classified tax-year ledger without ad hoc SQL mutations. Run this pipeline in order; category cleanup alone is not a filing-readiness check.

**Approval contract:** Preview the exact mutation before committing. Human approvals use an `ApprovalPark` ask bound to `plan_hash`, `ids_hash`, and the executable binding, with the user's verbatim approval quote captured as evidence. Execute the approved plan using `--expect-plan <hash>` where supported; if the plan changes, preview again and obtain a new approval rather than reusing the old vote.

1. **Back up first:** `finance_cli db backup`. Preserve the returned backup path before importing or cleaning up a tax year.
2. **Ingest and reconcile statements/CSVs:** Use `finance_cli ingest statement` or `finance_cli ingest batch` to preview the files, then commit the reviewed import. Use `finance_cli ingest tieout --year YYYY` to reconcile statement evidence against ledger rows; resolve missing, duplicated, or unexplained statement coverage before classifying.
3. **Resolve duplicates:** Run `finance_cli dedup cross-format --explain` and inspect the `auto`, `likely`, and `review` tiers and their reasons. Commit only reviewed `auto`/`likely` candidates using `--tier` or an explicit `--pairs` selection. Use `finance_cli dedup review` for unresolved pairs, then `finance_cli dedup decide --pairs decisions.json --commit --reason "Reviewed duplicate evidence"` to persist keep/deactivate or keep-both decisions. Finish with `finance_cli dedup overlay --account-id <X> --year YYYY` to check source/date coverage. See the [ingest dedup runbook](ingest/INGEST_WORKFLOW.md#post-import-aliases-and-cross-format-dedup) for selection formats and signal gates.
4. **Resolve transfers before classification:** Preview `finance_cli txn transfers detect --year YYYY`, commit the reviewed detection plan, then inspect `finance_cli txn transfers review`. Adjudicate ambiguous candidates with `finance_cli txn transfers link` or `finance_cli txn transfers reject`; do not guess from the description alone. Linked payout, own-account transfer, and card-payment legs stay `is_payment=1`, so classification skips them and Schedule C line 1 does not double-count payouts as revenue.
5. **Confirm and apply rulings:** Preview `finance_cli rulings propose --from-intake --year YYYY` and `finance_cli rulings propose --from-uncategorized --year YYYY`, then persist reviewed proposals with `--commit --reason "Reviewed ruling proposals"` and the preview's `--expect-plan <hash>`. Review each proposal's evidence; preview `finance_cli rulings confirm <ruling_id>` and commit accepted confirmations with a reason and expected plan hash. Proposed rulings are not silently applied. Run `finance_cli rulings preview --year YYYY` to inspect the dollar impact, then execute `finance_cli rulings apply --year YYYY --commit --expect-plan <hash> --reason "Approved tax-year rulings"`. Keep `filing_adjustment` treatment distinct from ledger treatment; do not manually split rows to mimic a filing-only adjustment.
6. **Fill residual use types:** Preview `finance_cli cat classify-use-type`, which fills remaining NULL `use_type` values while skipping transfers/payments, then run `finance_cli cat classify-use-type --commit` for the approved changes. Resolve remaining one-off cases with `finance_cli txn set-use-type --from-file decisions.json --commit --reason "Reviewed residual use types"` using a reviewed `ledger-decisions/v1` file and its expected plan hash rather than direct database writes.
7. **Gate filing on ledger health:** Run `finance_cli ledger health --year YYYY`. Require `ok=true` before `finance_cli tax filing-export --year YYYY`; an assertion that the books look clean is not a substitute for this result. Resolve each blocker using the reported next command and recheck health.

Every ledger mutation is audited in `ledger_batches` with row evidence in `ledger_batch_rows`. Inspect history with `finance_cli ledger batches` and `finance_cli ledger show <batch_id>`. To reverse a batch, preview `finance_cli ledger undo <batch_id>` and commit the reviewed reversal with `finance_cli ledger undo <batch_id> --commit`; do not repair the audit trail with manual updates.

---

## Post-Import QA

**Goal:** Ensure newly imported transactions are correctly categorized and no data quality issues were introduced.

**When to run:** After every CSV import, PDF import, or Plaid sync.

### Steps

1. **Run cross-format dedup** — catch duplicates across import paths (CSV vs PDF vs Plaid), using the configured posting-lag and description gates:
   ```
   dedup cross-format --explain --format cli
   ```
   Inspect the tiers and `reasons[]`; commit only reviewed `auto`/`likely` tiers or explicit pairs. Date/amount-only ("key-only") matches require `dedup review` and a persisted `dedup decide` outcome rather than blanket deactivation:
   ```
   dedup cross-format --tier auto --commit --reason "Reviewed auto-tier duplicates"
   ```

2. **Check for uncategorized transactions:**
   ```sql
   SELECT COUNT(*) FROM transactions
    WHERE is_active = 1 AND is_payment = 0 AND category_id IS NULL;
   ```

3. **Auto-categorize:**
   ```
   cat auto-categorize
   ```
   Applies keyword rules, vendor memory, and category mappings. For remaining NULLs:
   ```
   cat auto-categorize --ai
   ```

4. **Review AI-categorized transactions** — AI categorization has lower confidence. Spot check a sample:
   ```sql
   SELECT t.description, c.name, t.category_confidence
     FROM transactions t JOIN categories c ON c.id = t.category_id
    WHERE t.category_source = 'ai' AND t.is_active = 1
    ORDER BY t.date DESC LIMIT 20;
   ```

5. **Fix misclassifications** — use `txn set-category` for individual corrections. This automatically creates vendor_memory entries so the same vendor is handled correctly on future imports.

6. **Check payment detection** — verify payment transactions are correctly flagged:
   ```sql
   SELECT t.description, t.is_payment, c.name
     FROM transactions t LEFT JOIN categories c ON c.id = t.category_id
    WHERE t.is_active = 1 AND t.date >= date('now', '-7 days')
      AND (t.description LIKE '%PAYMENT%' OR t.description LIKE '%TRANSFER%' OR t.description LIKE '%Check %')
    ORDER BY t.date DESC;
   ```
   Note: Check transactions (e.g., "Check 1143") are excluded from `is_payment` via `payment_exclusions` in `rules.yaml`. They show up as uncategorized rather than hidden in Payments & Transfers. Categorize them appropriately (e.g., Rent) and use `--remember` to seed vendor memory for future matches.

### Step 7: Next Steps

Based on account state, recommend the appropriate next workflow:

- **First import (no budgets/goals set):** → Run New User Quick Start (#12) to set up categories, subscriptions, budgets, and a first goal
- **Budgets and goals already exist:** → Run Monthly Review (#2) to incorporate the new data
- **3+ months of data, no gap analysis done yet:** → Run Gap Analysis (#1) for a comprehensive diagnostic

### Agent decisions
- If AI confidence is below 0.7, flag the transaction for user review.
- If the same vendor appears uncategorized repeatedly, propose a keyword rule or vendor_memory entry.
- If a payment was missed by keyword detection, consider adding a new pattern to `payment_keywords` in `rules.yaml`.

---

## 12. New User Quick Start

**When to use:** After a user's first import — whether via Plaid, CSV upload, or the onboarding wizard. Works with as little as 1 week of data.

**Time:** ~30 minutes

**Goal:** Set up basic financial infrastructure (categories, subscriptions, budgets, one goal) so the user gets immediate value and has a foundation for deeper analysis later.

### Phase 1: Verify the Import (5 min)

1. Run `db_status` — confirm transactions landed, check date range and account count
2. If multi-source import (e.g. Plaid + CSV): run `dedup_cross_format` to catch overlaps
3. Run `cat_auto_categorize` — let the rules engine do a first pass
4. Report: "X transactions imported covering [date range]. Y already categorized, Z need attention."

### Phase 2: Quick Category Cleanup (10 min)

1. `txn_list --uncategorized --limit 30` — show what the auto-categorizer missed
2. Identify the top 5-10 recurring vendors among uncategorized transactions
3. Bulk categorize each with `txn_categorize --bulk --query "VENDOR" --category "Category" --remember` — this teaches the system for future imports
4. Re-run `cat_auto_categorize` to pick up newly learned vendor patterns
5. Report: "Down from Z to W uncategorized. Top vendors now recognized."

### Phase 3: Detect Subscriptions (5 min)

1. Run `subs_detect` to preview the recurring charges it finds, then `subs_detect(dry_run=False, reason="onboarding: save detected subscriptions", expect_plan=<preview plan_hash>)` to save them
2. Run `subs_list` to show what was found
3. Run `subs_total` — monthly subscription burn rate
4. Report: "Found N subscriptions totaling $X/month."

### Phase 4: Set Initial Budgets (5 min)

1. Run `spending_trends --months 1` (or however many months of data exist) to see current spending by category
2. Suggest budgets at approximately current spending levels for the top 3-5 discretionary categories (Dining, Shopping, Entertainment, Coffee, etc.)
3. Frame as: "These are baseline budgets based on your current spending. After we have 3 months of data, we'll do a full gap analysis and can tighten them."
4. Set budgets with `budget_set`

### Phase 5: Set a First Goal (3 min)

1. Run `balance_net_worth` to see current position
2. Suggest a simple 6-month net worth target (e.g. +5-10% from current)
3. Set with `goal_set --metric net_worth --target <amount> --direction up --deadline <6mo>`
4. Frame as: "This gives us something to track. We'll refine after the first gap analysis."

### Phase 6: Show the Dashboard (2 min)

1. Run `financial_summary` — the one-page financial health view
2. Walk through: net worth, this month's spending, budget status, goal progress
3. Point to next steps: "Check in weekly with `weekly_summary`. After 3 months of data, we'll run a full gap analysis (#1) for deeper insights."

### Key Differences from Gap Analysis (#1)

- Works with even 1 week of data (Gap Analysis needs 3+ months)
- Sets up infrastructure (budgets, goals, subscriptions) rather than diagnosing patterns
- Budgets are set at current levels (maintenance), not reduced
- No trend analysis or seasonal detection — not enough data yet

---

## Loan Management

**Goal:** Help users track informal debts (family loans, personal IOUs), record payments, and project payoff timelines. Manual loans integrate into debt dashboard, net worth, obligations, and financial summary.

**When to run:** When a user mentions owing money informally ("I borrowed from my parents", "I owe a friend $5K"), wants to track repayments, or needs to see how informal debts affect their financial picture.

**Prerequisites:**
- None — loan tracking is standalone, no external integrations needed

### Phase 1: Record the Loan

1. Gather loan details conversationally:
   - Who is the creditor? (e.g., "Mom", "Friend Bob")
   - How much was borrowed? (total, or multiple tranches over time)
   - When did it start?
   - Any agreed payment terms? (monthly amount, due day)
   - Any interest? (most family loans are 0%)

2. Create the loan:
   ```
   loan_add(creditor="Mom", amount=5000, start_date="2025-06-01",
            monthly_payment=500, due_day=1, description="House down payment help")
   ```

3. If borrowed in multiple tranches, add each disbursement:
   ```
   loan_disburse(loan_id="<id>", amount=2000, date="2025-09-15", notes="Additional help")
   ```

### Phase 2: Show Impact on Financial Picture

After creating the loan, show how it affects the user's finances:

1. **Debt dashboard** — `debt_dashboard()` — loan appears with "Loan: Mom" label
2. **Net worth** — `balance_net_worth()` — loan is subtracted from net worth
3. **Obligations** — `liability_obligations()` — monthly payment appears in fixed costs
4. **Payoff timeline** — `loan_schedule(loan_id="<id>")` — projected payoff date

Frame it: "This $5,000 loan reduces your net worth by that amount and adds $500/mo to your fixed obligations. At $500/mo with 0% interest, you'll be paid off in 10 months."

### Phase 3: Record Payments Over Time

When the user reports making a payment:

1. **Link to existing transaction** (preferred — maintains audit trail):
   ```
   # Find the payment transaction
   txn_search(query="Mom payment")
   # Link it
   loan_payment(loan_id="<id>", amount=500, transaction_id="<txn_id>")
   ```

2. **Manual recording** (if no matching transaction):
   ```
   loan_payment(loan_id="<id>", amount=500, date="2025-07-01", notes="Cash payment")
   ```

3. After recording, show updated status:
   ```
   loan_show(loan_id="<id>")  # balance, payment history, remaining
   ```

### Phase 4: Lifecycle Events

- **Adjust terms**: if payment amount or schedule changes:
  ```
  loan_adjust(loan_id="<id>", monthly_payment=300)
  ```

- **Close when paid off**: balance reaches 0 automatically, or close manually:
  ```
  loan_close(loan_id="<id>")
  ```

- **Debt forgiveness**: if creditor forgives the remaining balance:
  ```
  loan_close(loan_id="<id>", forgiven=True)
  ```

- **Borrow more**: reopens a closed loan if needed:
  ```
  loan_disburse(loan_id="<id>", amount=1000, notes="Additional help")
  ```

### Integration with Other Workflows

- **Debt Payoff Planning (#3)**: Manual loans automatically appear in `debt simulate` and `debt impact`. They rank lowest in avalanche strategy (0% APR).
- **Financial Gap Analysis (#1)**: Manual loans are included in net worth and obligations calculations.
- **Monthly Financial Review (#2)**: `loan_list()` shows outstanding balances; upcoming payments appear in `liability_upcoming()`.
- **Budget Monitoring (#9)**: Loan payments are part of fixed obligations in the summary dashboard.

## AI-Driven Onboarding

**Goal:** Take a new user from zero setup to a working dashboard in one guided chat session.

**When to run:** First authenticated web or Telegram session when the user has no imported data, or when resuming an incomplete onboarding.

### Flow Summary

Start by calling `onboarding_detect()` to determine whether onboarding should begin, resume, or be skipped.

1. **Data completeness**
   - Connect accounts with `plaid_link`, then `plaid_sync` and `plaid_balance_refresh`. Opening Plaid Link asks no approval: it opens the bank's own consent dialog and stores no bank token and no transaction until the user finishes there
   - Initialize setup with `setup_init`
   - Fill gaps with `ingest_csv` / `ingest_statement` when available. For a CSV in a format CashNerd cannot read yet, look at it with `statement_normalizer_sample_csv` (never `code_execute`), stage and test a reader (neither asks), then call `statement_normalizer_import` once: one approval card teaches the format and imports the file
   - Run dedupe and first-pass categorization
   - Teach top uncategorized vendors
2. **Financial profile**
   - Ask natural questions about employment, income stability, priorities, debt, and emergency fund
   - Infer user type from transactions and income patterns
   - Persist profile in agent memory and onboarding state
3. **Assessment**
   - Present balances, cash flow, debt, liquidity, subscriptions, and business metrics as appropriate
   - Adapt depth to the amount of history available
4. **Setup and goals**
   - Propose realistic budgets
   - Create 1-2 starter goals
   - For mixed business/personal usage, create DB-backed rulings with `rulings_add`, confirm agent proposals with `rulings_confirm`, then use `rulings_apply` for the relevant tax year before tax setup (see [Configure Mixed-Use Rulings](#2-configure-mixed-use-rulings) for preview/commit steps)
5. **Handoff**
   - Save onboarding notes and persistent profile
   - Show `financial_summary`
   - Explain the weekly and monthly follow-up cadence

### Resume Logic

- Call `onboarding_detect()` first to determine whether the user is new, mid-flow, or already complete.
- If `resume_checkpoint` is set, resume from that step rather than restarting from the top.
- If `is_onboarding_complete`, skip onboarding.
- Use explicit session markers such as `onboarding:phase1_complete` and `onboarding:complete`.

### Approval Pattern

- Every write asks on an approval card unless its registry entry declares why it needs none (opening Plaid Link; staging a candidate reader). Low-risk infrastructure tools may run directly in onboarding mode.
- For high-value writes, summarize the batch in plain language, wait for the user's yes, then execute.

For the full conversation design, persistence model, and runtime requirements, see `docs/design/SPEC_AI_ONBOARDING.md`.

---

## Advisory Coaching

**Goal:** Answer the coaching-math questions the user can't get from a PFM tool alone — Roth vs Traditional, where the next dollar should go, does this annuity still make sense, what allocation fits their age. All without market data or stock analysis.

**When to run:** Any user question that requires financial-decision math, not just data reporting. Examples:
- "Should I contribute to Roth or Traditional 401(k) at my income?"
- "Where should I put my next paycheck dollar?" / "What's my contribution order?"
- "My advisor put me in a 4.5% annuity — should I surrender it?"
- "What should my stocks/bonds split look like at 58?"
- "I'm in a 0.75% expense ratio fund — how much is that costing me over 25 years?"
- "Should I pay down this 6% student loan or invest?"

**The two delivery surfaces** (use whichever fits the question):

1. **MCP tools** — 13 read-only `advisory_*` tools for single-shot questions. Good when the agent needs one specific number (tax bracket, future value, fee impact, priority sequence). Percentages at the boundary as floats (e.g., `annual_rate_pct=8.0`).

2. **Direct import in `code_execute`** — the architectural bet from the FM-1 spec. Agents can write:
   ```python
   from finance_cli.advisory import (
       future_value, federal_tax, taxable_income_from_gross,
       roth_vs_traditional, roth_conversion_analysis,
       contribution_priority, PriorityStep,
       annuity_surrender_analysis, fund_fee_comparison,
       target_allocation,
   )
   from decimal import Decimal
   ```
   …then compose freely (chain multiple calls, plot with matplotlib, build tables). This is the preferred path for *compound* questions where the agent wants to reason about intermediate values or produce visualizations.

**Rate convention:** fractions internally (`Decimal("0.08")` = 8%); percentages at the MCP boundary only. Don't mix.

**Output shape:**
- MCP tools return `{data: <result_dict>, summary: <one-line human summary>}`
- Direct-import functions return frozen dataclasses (`RothTraditionalComparison`, `FicaResult`, `PriorityStep`, etc.)

**Coaching composition pattern (what the agent should do with the math):**

1. Call the relevant advisory function(s)
2. Interpret the structured output (winner, recommendation, advantage_cents, reason text)
3. Translate into plain-language framing the user can act on ("Traditional wins by $16K" → "that's roughly a year's worth of take-home at your bracket — worth deferring")
4. Surface non-obvious caveats the math doesn't capture (1035 exchange for annuities, RMD considerations, sequence-of-returns risk, 5-year rule for Roth conversions)
5. Offer a forward step ("want me to model X?")

**Scope boundaries documented in module docstrings** — the agent should quote these when relevant:
- `annuity_surrender_analysis`: fixed-rate only. NOT for variable annuities, GLWB/GMIB/GMAB riders, indexed annuities, SPIAs, DIAs.
- `fund_fee_comparison`: single annual gross return assumption. Ignores dividend/turnover tax-drag asymmetry (would favor index funds more than the output shows).
- `contribution_priority`: W-2 assumption. Self-employed / Solo 401(k) users need a different model.
- `target_allocation`: heuristic glide path, not actual target-date-fund logic. Modern target-date funds hold more equities than this formula.
- Federal tax only (2025 + 2026 brackets). No state tax, QBI, phaseouts beyond what's named.

**Tax years supported:** 2025, 2026. Unsupported year raises `ValueError` with the supported set.

**Reference:** `docs/completed/PLAN_FM1A_FINANCIAL_MATH_LIBRARY.md` + `docs/completed/PLAN_FM1B_FINANCIAL_MATH_LIBRARY.md` for full module APIs; `docs/design/SPEC_FINANCIAL_MATH_LIBRARY.md` for design rationale (Reddit signal research that validated the 7-module scope).

---

## Ledger schema cheat-sheet

This is a read-only orientation to ledger evidence, not an invitation to write SQL. Use the workflow commands above for mutations so approval, backup, and undo evidence remain intact. The columns below are selected operational fields, not an exhaustive schema reference; amounts are integer cents and business percentages are basis points (10,000 = 100%).

| Table | Columns to recognize | Role |
|---|---|---|
| `accounts` | `id`, `account_name`, `account_type`, `institution_name`, `card_ending`, `plaid_account_id`, `plaid_item_id`, `is_business` | Account identity, provider linkage, and default business context; transaction-level use types still require evidence. |
| `transactions` | `id`, `account_id`, `date`, `description`, `amount_cents`, `source`, `category_id`, `category_source`, `use_type`, `is_payment`, `is_active`, `inactive_reason`, `split_group_id`, `stripe_txn_id` | Ledger rows, classification provenance, payment exclusion, deactivation protection, split lineage, and Stripe identity. |
| `rulings` | `id`, `label`, `status`, `match_scope`, `match_spec`, `category_id`, `personal_category_id`, `use_type`, `business_pct_bp`, `treatment`, `schedule_c_line`, `effective_from`, `effective_to`, `evidence`, `intake_fact_key`, `created_batch`, `confirmed_at` | Confirmed classification policy; `treatment` separates ledger mutations from filing-only adjustments. |
| `ruling_applications` | `id`, `ruling_id`, `txn_id`, `batch_id`, `action`, `split_group_id` | Evidence linking each applied ruling to the affected transaction and mutation batch. |
| `transfer_links` | `id`, `kind`, `status`, `leg_a_txn_id`, `leg_b_txn_id`, `external_ref`, `amount_cents`, `evidence`, `batch_id` | Matched, review, or rejected transfer/payout relationships, including external counterpart evidence. |
| `dedup_pair_decisions` | `txn_a`, `txn_b`, `decision` | Durable pair adjudication, including `keep_both`, so accepted distinct transactions are not repeatedly proposed as duplicates. |
| `ledger_batches` | `id`, `op`, `surface`, `actor`, `reason`, `selector_json`, `plan_hash`, `rows_changed`, `backup_path`, `status`, `undone_by` | Reason-bearing mutation history and the approved plan/backup binding; undo is another recorded operation. |
| `ledger_batch_rows` | `id`, `batch_id`, `table_name`, `row_pk`, `old_json`, `new_json`, `seq` | Ordered before/after row evidence used to inspect and reverse a batch. |

---

## Ingest and provider evidence for tax prep

### Start with coverage and statement evidence

Use command output instead of probing guessed SQL columns. `ingest tieout --year 2025` reports file, section, account, period, printed/derived balances, and `matched`/`mismatch`/`no_totals`, plus chain breaks and missing periods. `ingest manifest` verifies the acquired files and their expected periods; acquisition alone is not reconciliation. The [ingest workflow](ingest/INGEST_WORKFLOW.md) covers provider setup, section routing, CSV adapters, manifest verification, and evidence commits.

```bash
python3 -m finance_cli plaid coverage --year 2025
python3 -m finance_cli ingest tieout --year 2025
```

Coverage is a local, per-account assessment of active ledger history by source, Item reachability, and the recorded Link history window; it does not query the bank or promise recovery. Read `reachable`, `can_backfill_year`, and `next_step`. An Item requiring reauthentication points to:

```bash
python3 -m finance_cli plaid link --update --item <item_id>
```

For a healthy Item whose window can reach the year, preview the targeted backfill before a real sync:

```bash
python3 -m finance_cli plaid sync --backfill --dry-run --account <account_id>
```

The preview reports proposed inserts/reactivations and cross-source candidates without changing ledger/provider state. Normal preview telemetry may still be recorded. Backfill ignores the cursor; it does not extend the Link-time history window. Plaid defaults to 90 days when omitted and permits up to 730; CashNerd requests 730 by default for new Items through its client/configuration setting, not a Link CLI flag. Update-mode Link preserves the original window. Actual availability remains institution-dependent. If coverage recommends statement ingest, acquire and reconcile the missing statements rather than retrying indefinitely.

### What Plaid cannot do for tax prep

- Transactions are not 1099s, W-2s, brokerage tax lots, or proof that no form was issued. Obtain the issuer's tax documents separately.
- Plaid Statements is a depository-account product, not a general brokerage tax-document downloader. Product access and institution support are prerequisites.
- A bank portal showing no documents is a `portal_none` acquisition result, not a `none_issued` attestation. Record blocked/hostile-site acquisition and its next step in the manifest rather than claiming coverage.

### Stripe tax-year verification

These are finance CLI commands, not the separate Stripe developer CLI. After configuring and validating the credential, check permissions and obtain the live processor view:

```bash
python3 -m finance_cli stripe status
python3 -m finance_cli stripe tax-summary --year 2025
python3 -m finance_cli stripe tax-summary --year 2025 --link-payouts
```

`tax-summary` reads live balance transactions, payouts, and disputes with pagination; it returns monthly/tax-year totals, `ledger_tieout`, unmatched payouts, year-end tail, and named checks. Defaults are UTC, `--basis created`, and `--tail-days 90`; select `--basis available_on` only when that is the intended accounting basis. Test keys are rejected unless explicitly allowed for sandbox-only work with `--allow-test`; a sandbox report is not filing evidence. `--out <path>` explicitly writes a hashed JSON artifact.

`--link-payouts` previews links to bank legs from PDF/CSV as well as Plaid. Review unmatched/ambiguous payouts before applying the same command with `--commit --reason "Reviewed processor payout links"`. Pairing uses `processor_payout` transfer relationships, not deletion of a bank deposit or another gross-income row. Treat failed checks as unresolved, not as an invitation to adjust totals manually.

The `form_1099k` state is not issuer evidence: a transaction summary cannot prove issuance or non-issuance of a 1099-K. Import the actual form or record a supported attestation through `tax doc`.

### Cited tax documents

```bash
python3 -m finance_cli tax doc expected --year 2025
python3 -m finance_cli tax doc import --file ./issuer-1099.pdf --year 2025 --issuer-key stripe --type 1099-K --payload ./extraction.json
python3 -m finance_cli tax doc reconcile --year 2025
python3 -m finance_cli tax doc attest-none --year 2025 --issuer-key stripe --type 1099-K
```

Import and attestation commands preview by default; after reviewing the evidence, repeat with `--commit --reason "Reviewed issuer document evidence"`. The import payload supplies extracted boxes/lines with integer-cent values and page/text citations; full taxpayer identifiers do not belong in the payload. The importer stores the PDF hash and artifact path, derives citation verification, and checks the values. Identical bytes are a no-op; a new version for the same issuer/type/account supersedes the prior version rather than overwriting it.

`expected` distinguishes received, missing, conditional, and attested sources. `reconcile` reports `tie`, `explained`, and `unexplained`; 1099-B is crossfoot-only rather than a bank-income tie-out. To record a supported difference, preview `tax doc reconcile --year 2025 --explain "BOX=Evidence-backed explanation"` and then commit with a reason. An explanation is not proof that unexplained boxes are reconciled.

`attest-none` supports 1099-K and records who made the attestation and its reason. Use it only with evidence that the issuer did not issue the form, never merely because a portal is empty. This evidence workflow supplements [Tax-year ledger hygiene](#tax-year-ledger-hygiene); it does not replace the filing workflow or issuer documents.

---

## Tax Preparation (Self-Prep)

Index for an agent preparing a user's own return (prep mode, not readiness coaching). The method lives in one skill; the commands are the deterministic gates it consults.

- **Start:** call `get_skill('tax_prep_assist')`, then `setup_check(profile='tax', year=<tax year>, probe=True)` (CLI: `python3 -m finance_cli setup check --profile tax --year <tax year> --probe`). Stop on any FAIL.
- **Stages** (canonical list in `finance_cli/data/workflows/tax_prep.yaml`): `preflight`, `intake`, `acquire`, `ingest_reconcile`, `rulings`, `freeze`, `entry`, `review_handoff`, `human_send`, `closeout`. Stage state is read from `agent_job_list` (CLI: `python3 -m finance_cli agent job list`), not a finance table.
- **Worker skills:** `get_skill('tax_entry_freetaxusa')` for return entry from the frozen payload; `get_skill('tax_return_review')` for the independent review (a different `(provider, model_id)` than the author).
- **Gates:** `tax_gates_show` lists the human gates and `tax_review_gate_status(year=<tax year>)` reports whether handoff is allowed (CLI: `python3 -m finance_cli tax gates show`, `python3 -m finance_cli tax gate --year <tax year>`); Send is the human's, after `tax_handoff` issues a token.
- **Deadlines:** always `tax_deadline(year=<tax year>)` (CLI: `python3 -m finance_cli tax deadline --year <tax year>`), never an estimate of the clock.
- **Mutations:** preview first, a verified backup, then the human's approval on the plan hash, then `--commit --reason`.
- **Guide:** the full human-facing walkthrough is `docs/tax/TAX_PREP_WORKFLOW.md`; the ingest-side evidence work is in [Ingest and provider evidence for tax prep](#ingest-and-provider-evidence-for-tax-prep).
