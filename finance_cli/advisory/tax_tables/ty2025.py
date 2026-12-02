"""Statutory tax tables for tax year 2025.

Every entry is wrapped with provenance via ``sourced``. Entries marked
``provisional`` carry values that have not been re-verified against the primary
source and must be confirmed with ``tax tables verify --year 2025``.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from .schema import sourced


_RP_2024_40 = "IRS Rev. Proc. 2024-40, IRB 2024-45, § 2.01"
_URL_RP_2024_40 = "https://www.irs.gov/irb/2024-45_IRB"
_RP_2025_32 = "IRS Rev. Proc. 2025-32, IRB 2025-45, § 3.01"
_URL_RP_2025_32 = "https://www.irs.gov/irb/2025-45_IRB"
_SSA = "SSA 2025 COLA fact sheet"
_URL_SSA = "https://www.ssa.gov/oact/cola/cbb.html"
_F8959 = "IRS Form 8959 instructions"
_URL_F8959 = "https://www.irs.gov/instructions/i8959"
_SCH_SE = "IRS Schedule SE instructions"
_URL_SCH_SE = "https://www.irs.gov/instructions/i1040sse"
_NY_IT201 = "NY Form IT-201-I (2025), New York State tax rate schedule"
_URL_NY_IT201 = "https://www.tax.ny.gov/forms/html-instructions/2025/it/it201i-2025.htm#nys-tax-rate-schedule"
_NYC_IT201 = "NY Form IT-201-I (2025), New York City tax rate schedule"
_URL_NYC_IT201 = "https://www.tax.ny.gov/forms/html-instructions/2025/it/it201i-2025.htm#nyc-tax-rate-schedule"
_QBI_SOURCE = "IRS Rev. Proc. 2024-40, IRB 2024-45, § 2.27 (Section 199A threshold amounts)"
_URL_QBI = "https://www.irs.gov/pub/irs-drop/rp-24-40.pdf"
_URL_NY_UBT = "https://www.nyc.gov/site/finance/taxes/business-unincorporated-business-tax-ubt.page"


RAW_ENTRIES: dict[str, dict[str, Any]] = {
    # --- Federal standard deduction (OBBBA, Rev. Proc. 2025-32 § 3.01) ---
    "standard_deduction.single": sourced(15_750_00, _RP_2025_32, _URL_RP_2025_32),
    "standard_deduction.married_filing_jointly": sourced(31_500_00, _RP_2025_32, _URL_RP_2025_32),
    "standard_deduction.married_filing_separately": sourced(15_750_00, _RP_2025_32, _URL_RP_2025_32),
    "standard_deduction.head_of_household": sourced(23_625_00, _RP_2025_32, _URL_RP_2025_32),
    # --- Federal ordinary-income brackets: (lower_bound_cents, rate_pct) ---
    "federal_brackets.single": sourced(
        [
            (0, Decimal("10")),
            (11_925_00, Decimal("12")),
            (48_475_00, Decimal("22")),
            (103_350_00, Decimal("24")),
            (197_300_00, Decimal("32")),
            (250_525_00, Decimal("35")),
            (626_350_00, Decimal("37")),
        ],
        _RP_2024_40 + " Table 3",
        _URL_RP_2024_40,
    ),
    "federal_brackets.married_filing_jointly": sourced(
        [
            (0, Decimal("10")),
            (23_850_00, Decimal("12")),
            (96_950_00, Decimal("22")),
            (206_700_00, Decimal("24")),
            (394_600_00, Decimal("32")),
            (501_050_00, Decimal("35")),
            (751_600_00, Decimal("37")),
        ],
        _RP_2024_40 + " Table 1",
        _URL_RP_2024_40,
    ),
    "federal_brackets.married_filing_separately": sourced(
        [
            (0, Decimal("10")),
            (11_925_00, Decimal("12")),
            (48_475_00, Decimal("22")),
            (103_350_00, Decimal("24")),
            (197_300_00, Decimal("32")),
            (250_525_00, Decimal("35")),
            (375_800_00, Decimal("37")),
        ],
        _RP_2024_40 + " Table 4",
        _URL_RP_2024_40,
    ),
    "federal_brackets.head_of_household": sourced(
        [
            (0, Decimal("10")),
            (17_000_00, Decimal("12")),
            (64_850_00, Decimal("22")),
            (103_350_00, Decimal("24")),
            (197_300_00, Decimal("32")),
            (250_500_00, Decimal("35")),
            (626_350_00, Decimal("37")),
        ],
        _RP_2024_40 + " Table 2",
        _URL_RP_2024_40,
    ),
    # --- FICA constants ---
    "fica.ss_rate": sourced(Decimal("0.062"), _SSA, _URL_SSA),
    "fica.ss_wage_base_cents": sourced(17_610_000, _SSA, _URL_SSA),
    "fica.medicare_rate": sourced(Decimal("0.0145"), _SSA, _URL_SSA),
    "fica.additional_medicare_rate": sourced(Decimal("0.009"), _F8959, _URL_F8959),
    "fica.additional_medicare_thresholds_cents": sourced(
        {
            "single": 20_000_000,
            "married_filing_jointly": 25_000_000,
            "married_filing_separately": 12_500_000,
            "head_of_household": 20_000_000,
        },
        _F8959,
        _URL_F8959,
    ),
    "fica.se_earnings_multiplier": sourced(Decimal("0.9235"), _SCH_SE, _URL_SCH_SE),
    "fica.se_ss_rate": sourced(Decimal("0.124"), _SCH_SE, _URL_SCH_SE),
    "fica.se_medicare_rate": sourced(Decimal("0.029"), _SCH_SE, _URL_SCH_SE),
    # --- Self-employment tax (float parameters used by Schedule SE estimates) ---
    "se_tax.ss_wage_base_cents": sourced(17_610_000, _SSA, _URL_SSA),
    "se_tax.ss_rate": sourced(0.124, _SCH_SE, _URL_SCH_SE),
    "se_tax.medicare_rate": sourced(0.029, _SCH_SE, _URL_SCH_SE),
    "se_tax.se_earnings_multiplier": sourced(0.9235, _SCH_SE, _URL_SCH_SE),
    "se_tax.additional_medicare_rate": sourced(0.009, _F8959, _URL_F8959),
    "se_tax.additional_medicare_thresholds_cents": sourced(
        {"single": 20_000_000, "mfj": 25_000_000, "mfs": 12_500_000, "hoh": 20_000_000},
        _F8959,
        _URL_F8959,
    ),
    "se_tax.floor_cents": sourced(
        40_000,
        "IRS Schedule SE instructions (net earnings under $400 not subject to SE tax)",
        _URL_SCH_SE,
    ),
    # --- QBI (section 199A) taxable-income thresholds ---
    "qbi_thresholds.single": sourced(19_730_000, _QBI_SOURCE, _URL_QBI),
    "qbi_thresholds.married_filing_jointly": sourced(39_460_000, _QBI_SOURCE, _URL_QBI),
    "qbi_thresholds.married_filing_separately": sourced(19_730_000, _QBI_SOURCE, _URL_QBI),
    "qbi_thresholds.head_of_household": sourced(19_730_000, _QBI_SOURCE, _URL_QBI),
    # --- Home office (simplified method) ---
    "home_office.simplified_rate_cents_per_sqft": sourced(
        500, "IRS Rev. Proc. 2013-13 / Pub. 587 simplified method ($5 per sq ft)", "https://www.irs.gov/publications/p587"
    ),
    "home_office.simplified_max_sqft": sourced(
        300, "IRS Rev. Proc. 2013-13 / Pub. 587 simplified method (300 sq ft cap)", "https://www.irs.gov/publications/p587"
    ),
    # --- Standard mileage rate (business, cents per mile) ---
    "mileage_rate_cents": sourced(
        70, "IRS Notice 2025-5 (2025 business standard mileage rate)", "https://www.irs.gov/tax-professionals/standard-mileage-rates"
    ),
    # --- New York State ---
    "ny_standard_deduction.single": sourced(8_000_00, _NY_IT201, _URL_NY_IT201),
    "ny_standard_deduction.married_filing_jointly": sourced(16_050_00, _NY_IT201, _URL_NY_IT201),
    "ny_standard_deduction.married_filing_separately": sourced(8_000_00, _NY_IT201, _URL_NY_IT201),
    "ny_standard_deduction.head_of_household": sourced(11_200_00, _NY_IT201, _URL_NY_IT201),
    "ny_brackets.single": sourced(
        [
            (0, 8_500_00, 0.04),
            (8_500_00, 11_700_00, 0.045),
            (11_700_00, 13_900_00, 0.0525),
            (13_900_00, 80_650_00, 0.055),
            (80_650_00, 215_400_00, 0.06),
            (215_400_00, 1_077_550_00, 0.0685),
            (1_077_550_00, 5_000_000_00, 0.0965),
            (5_000_000_00, 25_000_000_00, 0.103),
            (25_000_000_00, None, 0.109),
        ],
        _NY_IT201,
        _URL_NY_IT201,
    ),
    "ny_brackets.married_filing_jointly": sourced(
        [
            (0, 17_150_00, 0.04),
            (17_150_00, 23_600_00, 0.045),
            (23_600_00, 27_900_00, 0.0525),
            (27_900_00, 161_550_00, 0.055),
            (161_550_00, 323_200_00, 0.06),
            (323_200_00, 2_155_350_00, 0.0685),
            (2_155_350_00, 5_000_000_00, 0.0965),
            (5_000_000_00, 25_000_000_00, 0.103),
            (25_000_000_00, None, 0.109),
        ],
        _NY_IT201,
        _URL_NY_IT201,
    ),
    "ny_brackets.married_filing_separately": sourced(
        [
            (0, 8_500_00, 0.04),
            (8_500_00, 11_700_00, 0.045),
            (11_700_00, 13_900_00, 0.0525),
            (13_900_00, 80_650_00, 0.055),
            (80_650_00, 215_400_00, 0.06),
            (215_400_00, 1_077_550_00, 0.0685),
            (1_077_550_00, 5_000_000_00, 0.0965),
            (5_000_000_00, 25_000_000_00, 0.103),
            (25_000_000_00, None, 0.109),
        ],
        _NY_IT201,
        _URL_NY_IT201,
    ),
    "ny_brackets.head_of_household": sourced(
        [
            (0, 12_800_00, 0.04),
            (12_800_00, 17_650_00, 0.045),
            (17_650_00, 20_900_00, 0.0525),
            (20_900_00, 107_650_00, 0.055),
            (107_650_00, 269_300_00, 0.06),
            (269_300_00, 1_616_450_00, 0.0685),
            (1_616_450_00, 5_000_000_00, 0.0965),
            (5_000_000_00, 25_000_000_00, 0.103),
            (25_000_000_00, None, 0.109),
        ],
        _NY_IT201,
        _URL_NY_IT201,
    ),
    # --- New York City ---
    "nyc_brackets.single": sourced(
        [
            (0, 12_000_00, 0.03078),
            (12_000_00, 25_000_00, 0.03762),
            (25_000_00, 50_000_00, 0.03819),
            (50_000_00, None, 0.03876),
        ],
        _NYC_IT201,
        _URL_NYC_IT201,
    ),
    "nyc_brackets.married_filing_jointly": sourced(
        [
            (0, 21_600_00, 0.03078),
            (21_600_00, 45_000_00, 0.03762),
            (45_000_00, 90_000_00, 0.03819),
            (90_000_00, None, 0.03876),
        ],
        _NYC_IT201,
        _URL_NYC_IT201,
    ),
    "nyc_brackets.married_filing_separately": sourced(
        [
            (0, 12_000_00, 0.03078),
            (12_000_00, 25_000_00, 0.03762),
            (25_000_00, 50_000_00, 0.03819),
            (50_000_00, None, 0.03876),
        ],
        _NYC_IT201,
        _URL_NYC_IT201,
    ),
    "nyc_brackets.head_of_household": sourced(
        [
            (0, 14_400_00, 0.03078),
            (14_400_00, 30_000_00, 0.03762),
            (30_000_00, 60_000_00, 0.03819),
            (60_000_00, None, 0.03876),
        ],
        _NYC_IT201,
        _URL_NYC_IT201,
    ),
    "nyc_ubt.rate": sourced(0.04, "NYC Unincorporated Business Tax (NYC-202 instructions)", _URL_NY_UBT),
    "nyc_ubt.threshold_cents": sourced(
        9_500_000, "NYC Unincorporated Business Tax gross-income filing threshold (NYC-202 instructions)", _URL_NY_UBT
    ),
    # --- Information-return thresholds (TY2025 payments; $600 pre-OBBBA threshold) ---
    "form_1099_thresholds.nec_cents": sourced(
        60_000, "IRC § 6041A / Form 1099-NEC instructions (TY2025: $600)", "https://www.irs.gov/instructions/i1099mec"
    ),
    "form_1099_thresholds.approaching_nec_cents": sourced(
        50_000,
        "finance_cli early-warning level at ~83% of the Form 1099-NEC threshold (TY2025)",
        "https://www.irs.gov/instructions/i1099mec",
    ),
    "form_1099_thresholds.misc_cents": sourced(
        60_000, "IRC § 6041 / Form 1099-MISC instructions (TY2025: $600)", "https://www.irs.gov/instructions/i1099mec"
    ),
    "form_1099_thresholds.k_cents": sourced(
        2_000_000,
        "IRC § 6050W as amended by P.L. 119-21 (OBBBA) § 70432: $20,000 and 200 transactions",
        "https://www.irs.gov/instructions/i1099k",
    ),
    "form_1099_thresholds.int_cents": sourced(
        1_000,
        "IRC § 6049 / Treas. Reg. § 1.6049-4: Form 1099-INT for $10 or more of interest paid",
        "https://www.irs.gov/instructions/i1099int",
    ),
    # --- Schedule C line map ---
    # The one owner of Schedule C line numbers and labels for TY2025: the category seed derives each row's line
    # number from its label here, and every report labels a line from here. Checked line by line against the 2025
    # form (Parts I-III). 2025 moved other expenses (from line 48) to line 27b; line 27a is now the energy efficient
    # commercial buildings deduction (Instructions for Schedule C (2025), What's New).
    "schedule_c_lines": sourced(
        {
            "1": "Gross receipts or sales",
            "2": "Returns and allowances",
            "3": "Subtract line 2 from line 1",
            "4": "Cost of goods sold",
            "5": "Gross profit",
            "6": "Other income",
            "7": "Gross income",
            "8": "Advertising",
            "9": "Car and truck expenses",
            "10": "Commissions and fees",
            "11": "Contract labor",
            "12": "Depletion",
            "13": "Depreciation and section 179",
            "14": "Employee benefit programs",
            "15": "Insurance (other than health)",
            "16a": "Mortgage interest (paid to banks, etc.)",
            "16b": "Other interest",
            "17": "Legal and professional services",
            "18": "Office expense",
            "19": "Pension and profit-sharing plans",
            "20a": "Rent or lease (vehicles, machinery, equipment)",
            "20b": "Rent or lease (other business property)",
            "21": "Repairs and maintenance",
            "22": "Supplies",
            "23": "Taxes and licenses",
            "24a": "Travel",
            "24b": "Deductible meals",
            "25": "Utilities",
            "26": "Wages",
            "27a": "Energy efficient commercial buildings deduction",
            "27b": "Other expenses",
            "28": "Total expenses",
            "29": "Tentative profit or (loss)",
            "30": "Expenses for business use of your home",
            "31": "Net profit or (loss)",
            "42": "COGS (Part III)",
        },
        "IRS Schedule C (Form 1040) 2025 and its 2025 instructions (What's New: other expenses on line 27b)",
        "https://www.irs.gov/pub/irs-prior/f1040sc--2025.pdf",
        as_of="2026-11-30",
    ),
    # --- Filing deadlines (TY2025 returns, filed in 2026) ---
    "deadlines.federal": sourced(
        {"due_date": "2026-04-15", "extended_due_date": "2026-10-15"},
        "IRS Pub. 509, Tax Calendars (Form 1040 / Form 4868)",
        "https://www.irs.gov/publications/p509",
    ),
    "deadlines.NY": sourced(
        {"due_date": "2026-04-15", "extended_due_date": "2026-10-15"},
        "NY Form IT-201 instructions / Form IT-370 (automatic extension)",
        _URL_NY_IT201,
    ),
    # --- Payment payee descriptor hints (bank-description matching) ---
    "payment_payee_hints.US-FED": sourced(
        ["IRS", "EFTPS", "USATAXPYMT", "UNITED STATES TREASURY", "INTERNAL REVENUE"],
        "IRS payment channels (Direct Pay / EFTPS / USATAXPYMT bank descriptors)",
        "https://www.irs.gov/payments",
    ),
    "payment_payee_hints.US-NY": sourced(
        ["NYS", "NY STATE", "NYS DTF", "NEW YORK STATE TAX", "NYC DOF"],
        "NY DTF / NYC DOF payment channels (bank descriptors)",
        "https://www.tax.ny.gov/pay/",
    ),
    # --- Side filings ---
    "side_filings": sourced(
        [
            {
                "form": "IT-204-LL",
                "jurisdiction": "US-NY",
                "name": "Annual filing fee payment form for partnerships and LLCs",
                "applies_to": "LLC / partnership with NY source income",
                "due_rule": "Same due date as the entity's NY return (extension via IT-370 does not extend payment)",
            },
        ],
        "NY Form IT-204-LL instructions",
        "https://www.tax.ny.gov/forms/current-forms/it/it204ll.htm",
    ),
    # --- Live-verification checklist ---
    "verify_live": sourced(
        [
            {
                "key": "standard_deduction",
                "description": "Federal standard deduction by filing status",
                "source": _RP_2025_32,
                "url": _URL_RP_2025_32,
                "as_of": "2026-10-01",
                "status": "verified",
            },
            {
                "key": "federal_brackets",
                "description": "Federal ordinary-income bracket thresholds",
                "source": _RP_2024_40,
                "url": _URL_RP_2024_40,
                "as_of": "2026-10-01",
                "status": "verified",
            },
            {
                "key": "fica.ss_wage_base_cents",
                "description": "Social Security wage base",
                "source": _SSA,
                "url": _URL_SSA,
                "as_of": "2026-10-01",
                "status": "verified",
            },
            {
                "key": "qbi_thresholds",
                "description": "Section 199A taxable-income thresholds",
                "source": _QBI_SOURCE,
                "url": _URL_QBI,
                "as_of": "2026-10-01",
                "status": "verified",
            },
            {
                "key": "mileage_rate_cents",
                "description": "Business standard mileage rate",
                "source": "IRS Notice 2025-5",
                "url": "https://www.irs.gov/tax-professionals/standard-mileage-rates",
                "as_of": "2026-10-01",
                "status": "verified",
            },
            {
                "key": "ny_brackets",
                "description": "NY State rate schedules (Form IT-201-I 2025)",
                "source": _NY_IT201,
                "url": _URL_NY_IT201,
                "as_of": "2026-10-01",
                "status": "verified",
            },
            {
                "key": "nyc_brackets",
                "description": "NYC resident rate schedules (Form IT-201-I 2025)",
                "source": _NYC_IT201,
                "url": _URL_NYC_IT201,
                "as_of": "2026-10-01",
                "status": "verified",
            },
            {
                "key": "form_1099_thresholds",
                "description": "Form 1099-NEC / 1099-MISC / 1099-K / 1099-INT reporting thresholds",
                "source": "IRC §§ 6041, 6041A, 6049, 6050W",
                "url": "https://www.irs.gov/instructions/i1099mec",
                "as_of": "2026-10-01",
                "status": "verified",
            },
            {
                "key": "deadlines",
                "description": "Federal and NY filing and extension deadlines",
                "source": "IRS Pub. 509",
                "url": "https://www.irs.gov/publications/p509",
                "as_of": "2026-10-01",
                "status": "verified",
            },
        ],
        "Shipped TY2025 verification register",
        "https://www.irs.gov/",
    ),
}
