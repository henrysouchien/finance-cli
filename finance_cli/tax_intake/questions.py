"""Tax intake question catalog (pure data; no merchants, no percentages).

Each entry is a plain literal so the catalog stays importable in sandboxed and compiled
builds. The ``fact_key`` namespace is the interface consumed by ``tax_profile`` and by the
Ledger plan's ``rulings propose --from-intake``.

Entry shape::

    {
        "fact_key": str,
        "section": one of SECTIONS,
        "prompt_plain": str,
        "why_it_matters": str,
        "answer_type": one of ANSWER_TYPES,
        "options": [{"value": ..., "label": ..., "impact_hint": ..., "exclusive"?: bool}],
        "applies_if": [{"fact_key": str, "op": "==" | "!=" | "in" | "truthy", "value": ...}],
        "reuse": "sticky" | "reconfirm" | "volatile",
        "evidence_required": "none" | "ledger_tie" | "document" | "attest",
        "requires": [one of PREREQUISITES],      # optional; asked only once each holds
        "relevant_if": [one of LEDGER_SIGNALS],  # optional; asked only while each holds
        "max": int,                              # optional; upper bound of an ``int`` answer
        "review_checks": [str],                  # optional; reviewer checks shown this answer
        "form_line": str,                        # optional; the return line the answer fills
        "affects_return": bool,                  # optional, default True; False = closeout-only
    }

Answer types: ``bool``, ``int`` (>= 0, at most ``max`` when given), ``int_cents``, ``bp`` (0-10000),
``text`` (non-empty; ``options`` name explicit non-free-text answers), ``enum`` (one option value),
``list`` (any list; with ``options`` a non-empty list of distinct option values, where an
``exclusive`` option must stand alone), ``object``, ``date`` (``YYYY-MM-DD``) and ``year`` (a
four-digit year no later than the tax year).

``applies_if`` conditions are ANDed against the year's live facts. ``expense_policy.<family>``
keys are an open set validated by ``finance_cli.tax_intake.normalize_and_validate_expense_policy``
and are intentionally not catalogued. ``requires`` names ledger state (not facts) a question can
only be answered against: ``tax_sources`` means at least one institution is recorded for the
year with ``tax sources add``. An unmet prerequisite lists the question as blocked.
``relevant_if`` names ledger state that makes a question relevant at all; while it does not
hold the question is not asked and not counted: ``earned_income_credit_possible`` means the
frozen figures or the verified readback could carry an earned income credit
(``finance_cli.tax_intake.earned_income_credit_screen``); ``year_has_ledger_rows`` means the books hold
transactions dated in the tax year, so an answer that names its ledger rows (``tie.txn_ids``) can be given.

``review_checks`` lists the reviewer checks (``review_checklist.yaml`` agent checks) whose work
order shows this answer with who gave it and when. A taxpayer answer, attested or not, is the
taxpayer's statement; it is never verification.

``affects_return: False`` marks a closeout-only question: the return does not carry its answer, so
it never counts toward readiness (D5), the freeze, the review or the handoff, and it is not part of
what the filing snapshot hashes (``CLOSEOUT_ONLY_KEYS``). The closeout checklist asks for it.
"""

from __future__ import annotations

from typing import Any

SECTIONS: tuple[str, ...] = (
    "identity",
    "institutions",
    "commingling",
    "business",
    "expense_policy",
    "home_office",
    "health",
    "assets",
    "prior_year",
    "payments",
    "credits",
)

ANSWER_TYPES: tuple[str, ...] = (
    "bool", "enum", "int_cents", "bp", "int", "text", "list", "object", "date", "year",
)
REUSE_MODES: tuple[str, ...] = ("sticky", "reconfirm", "volatile")
EVIDENCE_REQUIREMENTS: tuple[str, ...] = ("none", "ledger_tie", "document", "attest")
APPLIES_IF_OPS: tuple[str, ...] = ("==", "!=", "in", "truthy")
PREREQUISITES: tuple[str, ...] = ("tax_sources",)
LEDGER_SIGNALS: tuple[str, ...] = ("earned_income_credit_possible", "year_has_ledger_rows")

_SCHEDULE_C_ENTITIES = ["sole_prop", "single_member_llc"]
_ON_SCHEDULE_C = [{"fact_key": "business.entity_type", "op": "in", "value": _SCHEDULE_C_ENTITIES}]
_EIC = ["earned_income_credit_possible"]

QUESTIONS: tuple[dict[str, Any], ...] = (
    # ------------------------------------------------------------------ identity
    {
        "fact_key": "identity.filing_status",
        "section": "identity",
        "prompt_plain": "What is your federal filing status for this tax year?",
        "why_it_matters": "Selects the standard deduction, tax brackets and the QBI threshold used in every estimate.",
        "answer_type": "enum",
        "options": [
            {"value": "single", "label": "Single", "impact_hint": "Single brackets and standard deduction"},
            {
                "value": "mfj",
                "label": "Married filing jointly",
                "impact_hint": "Joint brackets; spouse income must be included",
            },
            {
                "value": "mfs",
                "label": "Married filing separately",
                "impact_hint": "Separate brackets; several credits are limited",
            },
            {
                "value": "hoh",
                "label": "Head of household",
                "impact_hint": "Requires a qualifying dependent; larger standard deduction",
            },
            {
                "value": "qss",
                "label": "Qualifying surviving spouse",
                "impact_hint": "Not modeled by the estimator; produces a refusal with a next step",
            },
        ],
        "applies_if": [],
        "reuse": "sticky",
        "evidence_required": "none",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "identity.dependents",
        "section": "identity",
        "prompt_plain": "How many dependents will you claim?",
        "why_it_matters": "Dependents change credits and may change filing status eligibility.",
        "answer_type": "int",
        "options": [],
        "applies_if": [],
        "reuse": "reconfirm",
        "evidence_required": "none",
    },
    {
        "fact_key": "identity.state",
        "section": "identity",
        "prompt_plain": "Which state do you file a resident return in? (two-letter code)",
        "why_it_matters": "The estimator supports only some states; any other state is refused rather than estimated.",
        "answer_type": "text",
        "options": [],
        "applies_if": [],
        "reuse": "sticky",
        "evidence_required": "none",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "identity.locality",
        "section": "identity",
        "prompt_plain": "Which city or locality tax applies to you? (for example NYC, or none)",
        "why_it_matters": "New York residents owe a local income tax that changes the total estimate.",
        "answer_type": "text",
        "options": [],
        "applies_if": [{"fact_key": "identity.state", "op": "==", "value": "NY"}],
        "reuse": "sticky",
        "evidence_required": "none",
    },
    {
        "fact_key": "identity.timezone",
        "section": "identity",
        "prompt_plain": "Which timezone should deadlines and cutoffs be computed in? (IANA name)",
        "why_it_matters": "Filing deadlines and gate timestamps are evaluated in your local time.",
        "answer_type": "text",
        "options": [],
        "applies_if": [],
        "reuse": "sticky",
        "evidence_required": "none",
    },
    {
        "fact_key": "identity.extension_filed",
        "section": "identity",
        "prompt_plain": "Have you filed an extension for this tax year?",
        "why_it_matters": "An extension moves the filing deadline but not the payment deadline.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [],
        "reuse": "volatile",
        "evidence_required": "none",
    },
    {
        "fact_key": "identity.prior_year_folder",
        "section": "identity",
        "prompt_plain": (
            "Which folder holds your prior-year return and tax documents? Answer none if you have no "
            "prior-year documents."
        ),
        "why_it_matters": (
            "The agent searches only this folder for prior-year material instead of scanning your home directory; "
            "with none, prior-year amounts and carryovers rest on your own answers."
        ),
        "answer_type": "text",
        "options": [
            {
                "value": "none",
                "label": "No prior-year documents",
                "impact_hint": "Nothing to search; the reviewer relies on your prior-year answers",
            },
        ],
        "applies_if": [],
        "reuse": "sticky",
        "evidence_required": "none",
        "review_checks": ["A6"],
    },
    # -------------------------------------------------------------- institutions
    {
        "fact_key": "institutions.inventory_confirmed",
        "section": "institutions",
        "prompt_plain": (
            "Confirm the institution list is complete: every bank, card, store card, wallet, brokerage, "
            "crypto account, closed account and second profile for this year."
        ),
        "why_it_matters": "Completeness is never claimed while an account you remember later is missing from the inventory.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [],
        "reuse": "volatile",
        "evidence_required": "attest",
        "requires": ["tax_sources"],
    },
    {
        "fact_key": "institutions.second_profiles",
        "section": "institutions",
        "prompt_plain": "List any second logins or profiles (spouse, old email, other country) that hold accounts.",
        "why_it_matters": "Accounts under a second profile are the most common source of forgotten statements.",
        "answer_type": "list",
        "options": [],
        "applies_if": [],
        "reuse": "reconfirm",
        "evidence_required": "none",
    },
    # -------------------------------------------------------------- commingling
    {
        "fact_key": "commingling.business_on_personal",
        "section": "commingling",
        "prompt_plain": "Did business income or expenses run through your personal accounts or cards?",
        "why_it_matters": "Business activity on personal accounts must be separated before Schedule C totals are trusted.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [],
        "reuse": "reconfirm",
        "evidence_required": "none",
        "review_checks": ["A8"],
    },
    {
        "fact_key": "commingling.personal_on_business",
        "section": "commingling",
        "prompt_plain": "Did personal spending run through your business accounts or cards?",
        "why_it_matters": "Personal spending on business accounts would otherwise be deducted as a business expense.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [],
        "reuse": "reconfirm",
        "evidence_required": "none",
        "review_checks": ["A8"],
    },
    # ---------------------------------------------------------------- business
    {
        "fact_key": "business.entity_type",
        "section": "business",
        "prompt_plain": "How is your business organized?",
        "why_it_matters": "Entity type decides whether the activity belongs on Schedule C at all.",
        "answer_type": "enum",
        "options": [
            {"value": "sole_prop", "label": "Sole proprietorship", "impact_hint": "Reported on Schedule C"},
            {
                "value": "single_member_llc",
                "label": "Single-member LLC (disregarded)",
                "impact_hint": "Reported on Schedule C",
            },
            {
                "value": "multi_member_llc",
                "label": "Multi-member LLC / partnership",
                "impact_hint": "Not Schedule C; needs a partnership return",
            },
            {"value": "s_corp", "label": "S corporation", "impact_hint": "Not Schedule C; needs a corporate return"},
            {"value": "c_corp", "label": "C corporation", "impact_hint": "Not Schedule C; needs a corporate return"},
        ],
        "applies_if": [],
        "reuse": "sticky",
        "evidence_required": "none",
        "review_checks": ["A8"],
    },
    {
        "fact_key": "business.revenue_platforms",
        "section": "business",
        "prompt_plain": "Which platforms or processors pay you business revenue? (for example Stripe, PayPal, Venmo)",
        "why_it_matters": "Each platform becomes a source whose statements and 1099-K forms must be acquired.",
        "answer_type": "list",
        "options": [],
        "applies_if": [],
        "reuse": "reconfirm",
        "evidence_required": "none",
    },
    {
        "fact_key": "business.income_matchers",
        "section": "business",
        "prompt_plain": "Which deposits are business income? Describe each as a match rule with a short reason.",
        "why_it_matters": "Credits that match are classified as business income instead of transfers or personal deposits.",
        "answer_type": "list",
        "options": [],
        "applies_if": [],
        "reuse": "reconfirm",
        "evidence_required": "none",
    },
    {
        "fact_key": "business.employees",
        "section": "business",
        "prompt_plain": "Did the business pay any employees (not contractors) this year?",
        "why_it_matters": "Employees add payroll tax filings that the estimator does not model.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [],
        "reuse": "reconfirm",
        "evidence_required": "none",
    },
    {
        "fact_key": "business.other_income_types",
        "section": "business",
        "prompt_plain": "Did you have other income this year (W-2 wages, rental, capital gains, K-1, unemployment)?",
        "why_it_matters": "Income types the estimator does not model make the total refuse instead of misleading you.",
        "answer_type": "list",
        "options": [],
        "applies_if": [],
        "reuse": "volatile",
        "evidence_required": "none",
    },
    {
        "fact_key": "business.naics",
        "section": "business",
        "prompt_plain": "What is your six-digit NAICS business code?",
        "why_it_matters": (
            "Used to pick expense defaults. Schedule C line B takes the IRS activity code, which can differ "
            "from the NAICS code."
        ),
        "answer_type": "text",
        "options": [],
        "applies_if": [],
        "reuse": "sticky",
        "evidence_required": "none",
        "review_checks": ["A8"],
    },
    {
        "fact_key": "business.irs_activity_code",
        "section": "business",
        "prompt_plain": (
            "What is your six-digit principal business code from the Schedule C instructions' list of "
            "business activity codes?"
        ),
        "why_it_matters": "Printed on Schedule C line B; the IRS list is not the NAICS list and its code can differ.",
        "answer_type": "text",
        "options": [],
        "applies_if": _ON_SCHEDULE_C,
        "reuse": "reconfirm",
        "evidence_required": "attest",
        "review_checks": ["A8"],
        "form_line": "Schedule C line B",
    },
    {
        "fact_key": "business.accounting_method",
        "section": "business",
        "prompt_plain": "Which accounting method does the business use?",
        "why_it_matters": "Schedule C asks for it, and it decides in which year income and expenses count.",
        "answer_type": "enum",
        "options": [
            {"value": "cash", "label": "Cash", "impact_hint": "Income when received, expenses when paid"},
            {"value": "accrual", "label": "Accrual", "impact_hint": "Income when earned, expenses when incurred"},
            {"value": "other", "label": "Other", "impact_hint": "The return asks you to name the method"},
        ],
        "applies_if": _ON_SCHEDULE_C,
        "reuse": "reconfirm",
        "evidence_required": "attest",
        "review_checks": ["A8"],
        "form_line": "Schedule C line F",
    },
    {
        "fact_key": "business.material_participation",
        "section": "business",
        "prompt_plain": "Did you materially participate in running the business this year (regular, continuous and substantial work)?",
        "why_it_matters": "Without material participation a loss is passive and limited; Schedule C asks it directly.",
        "answer_type": "bool",
        "options": [],
        "applies_if": _ON_SCHEDULE_C,
        "reuse": "volatile",
        "evidence_required": "attest",
        "review_checks": ["A8"],
        "form_line": "Schedule C line G",
    },
    {
        "fact_key": "business.started_or_acquired_year",
        "section": "business",
        "prompt_plain": "In which year did you start or acquire this business? (four-digit year)",
        "why_it_matters": (
            "A business started or acquired this tax year checks Schedule C line H and has no prior-year "
            "business carryovers; an older business should have earlier returns."
        ),
        "answer_type": "year",
        "options": [],
        "applies_if": _ON_SCHEDULE_C,
        "reuse": "reconfirm",
        "evidence_required": "attest",
        "review_checks": ["A6", "A8"],
        "form_line": "Schedule C line H (checked when this year is the tax year)",
    },
    {
        "fact_key": "business.payments_requiring_1099",
        "section": "business",
        "prompt_plain": (
            "Did the business make any payments this year that require you to file Forms 1099 "
            "(for example paying a contractor enough to need a Form 1099-NEC)?"
        ),
        "why_it_matters": "Schedule C line I asks it directly; a yes leads to line J.",
        "answer_type": "bool",
        "options": [],
        "applies_if": _ON_SCHEDULE_C,
        "reuse": "volatile",
        "evidence_required": "attest",
        "review_checks": ["A8"],
        "form_line": "Schedule C line I",
    },
    {
        "fact_key": "business.filed_required_1099s",
        "section": "business",
        "prompt_plain": "Did you file, or will you file, every Form 1099 those payments require?",
        "why_it_matters": "Schedule C line J asks it whenever line I is yes; unfiled forms carry their own penalties.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [*_ON_SCHEDULE_C, {"fact_key": "business.payments_requiring_1099", "op": "==", "value": True}],
        "reuse": "volatile",
        "evidence_required": "attest",
        "review_checks": ["A8"],
        "form_line": "Schedule C line J",
    },
    # ------------------------------------------------------------- home office
    {
        "fact_key": "home_office.method",
        "section": "home_office",
        "prompt_plain": "Do you claim a home office, and if so which method?",
        "why_it_matters": "Decides whether home rent and utilities become a filing adjustment instead of ledger expenses.",
        "answer_type": "enum",
        "options": [
            {"value": "none", "label": "No home office", "impact_hint": "No home-office deduction"},
            {
                "value": "simplified",
                "label": "Simplified method",
                "impact_hint": "Flat rate per square foot, capped at 300 sq ft",
            },
            {
                "value": "actual",
                "label": "Actual expenses (Form 8829)",
                "impact_hint": "Business-use share of rent, utilities and other home costs",
            },
        ],
        "applies_if": [],
        "reuse": "reconfirm",
        "evidence_required": "none",
    },
    {
        "fact_key": "home_office.exclusive_use",
        "section": "home_office",
        "prompt_plain": "Do you use the office space regularly and exclusively for business?",
        "why_it_matters": "Exclusive and regular use is a legal condition of the deduction.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [{"fact_key": "home_office.method", "op": "in", "value": ["simplified", "actual"]}],
        "reuse": "reconfirm",
        "evidence_required": "attest",
    },
    {
        "fact_key": "home_office.office_sqft",
        "section": "home_office",
        "prompt_plain": "How many square feet is the office space?",
        "why_it_matters": "The simplified method multiplies this by a flat rate; the actual method uses it for the business share.",
        "answer_type": "int",
        "options": [],
        "applies_if": [{"fact_key": "home_office.method", "op": "in", "value": ["simplified", "actual"]}],
        "reuse": "sticky",
        "evidence_required": "none",
    },
    {
        "fact_key": "home_office.total_sqft",
        "section": "home_office",
        "prompt_plain": "How many total square feet is your home?",
        "why_it_matters": "The actual method needs office size divided by total home size to compute the business share.",
        "answer_type": "int",
        "options": [],
        "applies_if": [{"fact_key": "home_office.method", "op": "==", "value": "actual"}],
        "reuse": "sticky",
        "evidence_required": "none",
    },
    {
        "fact_key": "home_office.expenses",
        "section": "home_office",
        "prompt_plain": "What did you spend this year on the home (rent or mortgage interest, utilities, insurance, repairs, ...)?",
        "why_it_matters": "The actual method deducts the office's share of these costs on Form 8829.",
        "answer_type": "object",
        # Kept equal to tax_profile.HOME_OFFICE_EXPENSES_SHAPE, the shape every write is validated against.
        "value_shape": (
            'an object {"<expense>": {"direct_cents": <integer cents>, "indirect_cents": <integer cents>}, ...} '
            "whose expense names are mortgage_interest, property_taxes, casualty_losses, depreciation, rent, "
            "utilities, insurance, repairs, other; direct_cents is spent on the office alone, indirect_cents on "
            "the whole home (the office share is taken by area); {} records that there are none"
        ),
        "options": [],
        "applies_if": [{"fact_key": "home_office.method", "op": "==", "value": "actual"}],
        "reuse": "volatile",
        "evidence_required": "none",
    },
    {
        "fact_key": "home_office.same_space_as_prior_year",
        "section": "home_office",
        "prompt_plain": "Is the office the same space you claimed last year?",
        "why_it_matters": "A changed space invalidates last year's ratio and depreciation carry-over.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [{"fact_key": "home_office.method", "op": "in", "value": ["simplified", "actual"]}],
        "reuse": "volatile",
        "evidence_required": "none",
    },
    # ------------------------------------------------------------------ health
    {
        "fact_key": "health.coverage_type",
        "section": "health",
        "prompt_plain": "How were you covered by health insurance this year?",
        "why_it_matters": "Only self-paid marketplace or other coverage can support a self-employed health insurance deduction.",
        "answer_type": "enum",
        "options": [
            {"value": "none", "label": "No coverage", "impact_hint": "No premium deduction"},
            {"value": "medicaid", "label": "Medicaid", "impact_hint": "No premium deduction"},
            {"value": "marketplace", "label": "Marketplace plan", "impact_hint": "Premiums may be deductible"},
            {"value": "employer", "label": "Employer plan", "impact_hint": "Premiums are normally not self-employed deductible"},
            {"value": "other", "label": "Other self-paid plan", "impact_hint": "Premiums may be deductible"},
        ],
        "applies_if": [],
        "reuse": "reconfirm",
        "evidence_required": "none",
    },
    {
        "fact_key": "health.premiums_paid",
        "section": "health",
        "prompt_plain": "How much did you actually pay in health insurance premiums this year, and which payments show it?",
        "why_it_matters": "An unverified premium would become a deduction with no supporting payment.",
        "answer_type": "object",
        "value_shape": (
            '{"annual_cents": <PREMIUMS_PAID_CENTS>, "tie": {"txn_ids": ["<PREMIUM_TXN_ID>", ...]}}; with no premium '
            'payment in the ledger, "tie": {"attested": true} is the user\'s statement'
        ),
        "options": [],
        "applies_if": [{"fact_key": "health.coverage_type", "op": "in", "value": ["marketplace", "other"]}],
        # Its tie names the premium payments' ledger rows, which exist only once the year is imported: asked then.
        "relevant_if": ["year_has_ledger_rows"],
        "reuse": "volatile",
        "evidence_required": "ledger_tie",
    },
    {
        "fact_key": "insurance.policies",
        "section": "health",
        "prompt_plain": "Which other insurance policies do you pay for yourself? (disability, long-term care, ...)",
        "why_it_matters": "Some policy types affect deductions; others are personal and must stay out of business expenses.",
        "answer_type": "list",
        "options": [],
        "applies_if": [],
        "reuse": "reconfirm",
        "evidence_required": "none",
    },
    # ------------------------------------------------------------------ assets
    {
        "fact_key": "assets.digital_assets",
        "section": "assets",
        "prompt_plain": "Did you sell, exchange, receive or otherwise dispose of digital assets this year?",
        "why_it_matters": "The return asks this question directly and crypto activity needs separate gain reporting.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [],
        "reuse": "volatile",
        "evidence_required": "none",
    },
    {
        "fact_key": "assets.foreign_accounts",
        "section": "assets",
        "prompt_plain": "Do you hold any financial accounts outside the United States?",
        "why_it_matters": "Foreign accounts can trigger FBAR and FATCA reporting regardless of income.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [],
        "reuse": "reconfirm",
        "evidence_required": "none",
    },
    {
        "fact_key": "assets.foreign_accounts_detail",
        "section": "assets",
        "prompt_plain": "Describe each foreign account: institution, country and the highest balance during the year.",
        "why_it_matters": "Reporting thresholds depend on the aggregate maximum balance.",
        "answer_type": "text",
        "options": [],
        "applies_if": [{"fact_key": "assets.foreign_accounts", "op": "==", "value": True}],
        "reuse": "reconfirm",
        "evidence_required": "none",
    },
    # -------------------------------------------------------------- prior year
    {
        "fact_key": "prior_year.return_filed",
        "section": "prior_year",
        "prompt_plain": "Did you file a federal income tax return for the year before this one?",
        "why_it_matters": "The prior-year return is where opening carryovers and last year's figures come from.",
        "answer_type": "enum",
        "options": [
            {"value": "filed", "label": "Filed", "impact_hint": "Its carryovers and figures can be compared with this year"},
            {
                "value": "prepared_not_filed",
                "label": "Prepared but not filed",
                "impact_hint": "Nothing carried from it is confirmed until it is filed",
            },
            {
                "value": "none",
                "label": "No return for that year",
                "impact_hint": "Nothing to compare; carryovers can still come from earlier years",
            },
        ],
        "applies_if": [],
        "reuse": "volatile",
        "evidence_required": "attest",
        "review_checks": ["A6"],
    },
    {
        "fact_key": "prior_year.carryovers",
        "section": "prior_year",
        "prompt_plain": "Which amounts carry into this year from earlier returns? List every one that applies, or [\"none\"].",
        "why_it_matters": "Each carryover must appear on this year's worksheets; none means none should.",
        "answer_type": "list",
        "options": [
            {"value": "none", "label": "None", "impact_hint": "No carryover enters this year", "exclusive": True},
            {"value": "nol", "label": "Net operating loss", "impact_hint": "Carried on the NOL worksheet, never as a current-year expense"},
            {
                "value": "home_office",
                "label": "Home-office expenses disallowed last year (Form 8829)",
                "impact_hint": "Carried on this year's Form 8829",
            },
            {
                "value": "depreciation_section_179",
                "label": "Depreciation of earlier assets or a section 179 carryover",
                "impact_hint": "Continues on Form 4562",
            },
            {"value": "capital_loss", "label": "Capital loss carryover", "impact_hint": "Carried on Schedule D"},
            {"value": "passive_loss", "label": "Disallowed passive activity loss", "impact_hint": "Carried on Form 8582"},
        ],
        "applies_if": [],
        "reuse": "volatile",
        "evidence_required": "attest",
        "review_checks": ["A6"],
    },
    # ---------------------------------------------------------------- payments
    {
        "fact_key": "payments.estimated_payments_made",
        "section": "payments",
        "prompt_plain": (
            "Did you make any estimated tax payments or an extension payment for this tax year, federal or state?"
        ),
        "why_it_matters": (
            "Each payment made must be recorded so the return claims it; answering no closes the estimated-payments "
            "line in the closeout checklist."
        ),
        "answer_type": "bool",
        "options": [],
        "applies_if": [],
        "reuse": "volatile",
        "evidence_required": "attest",
        "affects_return": False,
    },
    # ----------------------------------------------------------------- credits
    # Asked only when the frozen figures or the verified readback could carry an earned income
    # credit (IRS Pub. 596 rules; FTB 3514 for California). Filing status and resident state are
    # the identity answers above and are not asked again.
    {
        "fact_key": "credits.date_of_birth",
        "section": "credits",
        "prompt_plain": "What is your date of birth? (YYYY-MM-DD)",
        "why_it_matters": (
            "Your age at the end of the year decides whether you can take the credit without a qualifying child "
            "(25 through 64 for the federal credit; at least 18 for California's)."
        ),
        "answer_type": "date",
        "options": [],
        "applies_if": [],
        "relevant_if": _EIC,
        "reuse": "reconfirm",
        "evidence_required": "attest",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "credits.spouse_date_of_birth",
        "section": "credits",
        "prompt_plain": "What is your spouse's date of birth? (YYYY-MM-DD)",
        "why_it_matters": "On a joint return the age rule is met when either spouse meets it.",
        "answer_type": "date",
        "options": [],
        "applies_if": [{"fact_key": "identity.filing_status", "op": "==", "value": "mfj"}],
        "relevant_if": _EIC,
        "reuse": "reconfirm",
        "evidence_required": "attest",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "credits.claimable_as_dependent",
        "section": "credits",
        "prompt_plain": "Can anyone else claim you (or your spouse, if filing jointly) as a dependent this year?",
        "why_it_matters": "Someone who can be claimed as another person's dependent cannot take the credit.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [],
        "relevant_if": _EIC,
        "reuse": "volatile",
        "evidence_required": "attest",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "credits.qualifying_child_of_another",
        "section": "credits",
        "prompt_plain": (
            "Could you (or your spouse, if filing jointly) be someone else's qualifying child this year, "
            "for example a parent's?"
        ),
        "why_it_matters": "A person who is another taxpayer's qualifying child cannot take the credit.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [],
        "relevant_if": _EIC,
        "reuse": "volatile",
        "evidence_required": "attest",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "credits.taxpayer_id",
        "section": "credits",
        "prompt_plain": (
            "By this return's due date (including extensions), which number did you (and your spouse, if filing "
            "jointly) have? If the two of you differ, answer for the more limited one."
        ),
        "why_it_matters": (
            "The federal credit needs an SSN valid for work issued by the due date; California also accepts an "
            "ITIN or any SSN."
        ),
        "answer_type": "enum",
        "options": [
            {
                "value": "ssn_valid_for_work",
                "label": "SSN valid for work (including one valid for work only with DHS authorization)",
                "impact_hint": "Meets the federal and California number rule",
            },
            {
                "value": "ssn_not_valid_for_work",
                "label": "SSN whose card says not valid for employment",
                "impact_hint": "No federal credit; the California credit is still possible",
            },
            {
                "value": "itin",
                "label": "Individual taxpayer identification number (ITIN)",
                "impact_hint": "No federal credit; the California credit is still possible",
            },
            {"value": "none", "label": "No SSN or ITIN by the due date", "impact_hint": "No earned income credit"},
        ],
        "applies_if": [],
        "relevant_if": _EIC,
        "reuse": "reconfirm",
        "evidence_required": "attest",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "credits.months_main_home_in_us",
        "section": "credits",
        "prompt_plain": (
            "For how many months this year was your main home in the United States (the 50 states and DC; "
            "extended active military duty abroad counts as the U.S.)?"
        ),
        "why_it_matters": "Without a qualifying child, your main home must be in the U.S. for more than half the year.",
        "answer_type": "int",
        "max": 12,
        "options": [],
        "applies_if": [],
        "relevant_if": _EIC,
        "reuse": "volatile",
        "evidence_required": "attest",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "credits.months_main_home_in_state",
        "section": "credits",
        "prompt_plain": "For how many months this year was your main home in the state you file a resident return in?",
        "why_it_matters": "State credits such as California's need your main home in the state for more than half the year.",
        "answer_type": "int",
        "max": 12,
        "options": [],
        "applies_if": [{"fact_key": "identity.state", "op": "truthy"}],
        "relevant_if": _EIC,
        "reuse": "volatile",
        "evidence_required": "attest",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "credits.us_citizen_or_resident_all_year",
        "section": "credits",
        "prompt_plain": "Were you (and your spouse, if filing jointly) a U.S. citizen or resident alien for the whole year?",
        "why_it_matters": (
            "A nonresident alien for any part of the year cannot take the credit unless married filing jointly "
            "with an election to be treated as a resident."
        ),
        "answer_type": "bool",
        "options": [],
        "applies_if": [],
        "relevant_if": _EIC,
        "reuse": "reconfirm",
        "evidence_required": "attest",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "credits.foreign_earned_income_exclusion",
        "section": "credits",
        "prompt_plain": "Are you filing Form 2555 to exclude foreign earned income or foreign housing this year?",
        "why_it_matters": "Filing Form 2555 rules out the earned income credit, federal and California.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [],
        "relevant_if": _EIC,
        "reuse": "volatile",
        "evidence_required": "attest",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "credits.eic_qualifying_children",
        "section": "credits",
        "prompt_plain": (
            "How many children qualify you for the earned income credit? Count each son, daughter, stepchild, "
            "foster child, brother, sister (or their descendant) who was under 19 at year end (under 24 if a "
            "full-time student, any age if permanently disabled) and younger than you, lived with you in the U.S. "
            "for more than half the year, and has an SSN by the due date. Answer 0 if none."
        ),
        "why_it_matters": "The number of qualifying children sets the credit's income limits and amount.",
        "answer_type": "int",
        "options": [],
        "applies_if": [],
        "relevant_if": _EIC,
        "reuse": "volatile",
        "evidence_required": "attest",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "credits.investment_income_cents",
        "section": "credits",
        "prompt_plain": (
            "What was your total investment income this year, in cents? Include taxable and tax-exempt interest, "
            "dividends, capital gain net income, and net rental, royalty and passive income. Answer 0 if none."
        ),
        "why_it_matters": "Investment income above the year's limit (the federal and state limits differ) rules out the credit.",
        "answer_type": "int_cents",
        "options": [],
        "applies_if": [],
        "relevant_if": _EIC,
        "reuse": "volatile",
        "evidence_required": "attest",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "credits.separated_spouse_rule",
        "section": "credits",
        "prompt_plain": (
            "You file married filing separately: did a qualifying child live with you for more than half the year, "
            "and did you either live apart from your spouse for the last 6 months of the year or have a written "
            "separation agreement or decree and not live together at year end?"
        ),
        "why_it_matters": "A married person filing separately can take the credit only under this separated-spouse rule.",
        "answer_type": "bool",
        "options": [],
        "applies_if": [{"fact_key": "identity.filing_status", "op": "==", "value": "mfs"}],
        "relevant_if": _EIC,
        "reuse": "volatile",
        "evidence_required": "attest",
        "review_checks": ["A2"],
    },
    {
        "fact_key": "credits.prior_credit_disallowed",
        "section": "credits",
        "prompt_plain": (
            "Has the IRS or your state ever reduced or denied your earned income credit for a reason other than "
            "a math or clerical error?"
        ),
        "why_it_matters": "A past disallowance can require Form 8862 (and FTB 3514 line 1b) or bar the credit for 2 or 10 years.",
        "answer_type": "enum",
        "options": [
            {"value": "no", "label": "No", "impact_hint": "No extra form"},
            {
                "value": "yes_allowed_since",
                "label": "Yes, but a later claim was allowed after filing Form 8862",
                "impact_hint": "Form 8862 is not needed again",
            },
            {
                "value": "yes",
                "label": "Yes, and no claim has been allowed since",
                "impact_hint": "Form 8862 may be needed, or a 2- or 10-year ban may apply",
            },
        ],
        "applies_if": [],
        "relevant_if": _EIC,
        "reuse": "reconfirm",
        "evidence_required": "attest",
        "review_checks": ["A2"],
    },
)

QUESTIONS_BY_KEY: dict[str, dict[str, Any]] = {question["fact_key"]: question for question in QUESTIONS}

# Facts the return does not carry: excluded from readiness and from the filing snapshot's profile.
CLOSEOUT_ONLY_KEYS: frozenset[str] = frozenset(
    question["fact_key"] for question in QUESTIONS if question.get("affects_return") is False
)
