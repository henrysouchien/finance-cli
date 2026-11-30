"""Packaged discovery defaults; user additions live in the ``discovery.patterns`` fact.

Each entry has ``regex``, ``canonical_name``, a tax source ``kind``, and ``expects``
(form names). Patterns identify institutions, not whether a transaction is funding.
"""

import re
from typing import Any

from ..exceptions import ValidationError
from ..tax_constants import SOURCE_KINDS


def validate_discovery_patterns(value: Any) -> list[dict[str, Any]]:
    """Validate and compile a discovery.patterns value for writes and reads."""
    if not isinstance(value, list):
        raise ValidationError(
            "discovery.patterns must be a list of issuer patterns",
            error_code="invalid_discovery_patterns",
        )
    patterns = []
    for entry in value:
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("regex"), str) or not entry["regex"].strip()
            or not isinstance(entry.get("canonical_name"), str) or not entry["canonical_name"].strip()
            or entry.get("kind") not in SOURCE_KINDS
            or not isinstance(entry.get("expects"), list)
            or any(not isinstance(form, str) or not form.strip() for form in entry["expects"])
        ):
            raise ValidationError(
                "discovery.patterns entries require regex, canonical_name, kind and expects (a list of forms)",
                error_code="invalid_discovery_patterns",
            )
        try:
            compiled = re.compile(entry["regex"], re.I)
        except (re.error, ValueError, OverflowError, RecursionError) as exc:
            raise ValidationError(
                f"Invalid discovery pattern: {exc}", error_code="invalid_discovery_patterns"
            ) from exc
        patterns.append({**entry, "compiled": compiled})
    return patterns


ISSUER_PATTERNS: tuple[dict, ...] = (
    {"regex": r"\b(?:amex|american\s+express)\b", "canonical_name": "American Express", "kind": "card", "expects": []},
    {"regex": r"\bchase\b", "canonical_name": "Chase", "kind": "card", "expects": []},
    {"regex": r"\bcapital\s*one\b", "canonical_name": "Capital One", "kind": "card", "expects": []},
    {"regex": r"\bdiscover(?:\s+card)?\b", "canonical_name": "Discover", "kind": "card", "expects": []},
    {"regex": r"\b(?:citi|citibank|citicards)\b", "canonical_name": "Citi", "kind": "card", "expects": []},
    {"regex": r"\bbarclays\b", "canonical_name": "Barclays", "kind": "card", "expects": []},
    {"regex": r"\b(?:bank\s+of\s+america|bofa)\b", "canonical_name": "Bank of America", "kind": "bank", "expects": []},
    {"regex": r"\bpaypal\b", "canonical_name": "PayPal", "kind": "wallet", "expects": ["1099-K"]},
    {"regex": r"\bvenmo\b", "canonical_name": "Venmo", "kind": "wallet", "expects": ["1099-K"]},
    {"regex": r"\bcash\s*app\b", "canonical_name": "Cash App", "kind": "wallet", "expects": ["1099-K"]},
    {"regex": r"\bstripe\b", "canonical_name": "Stripe", "kind": "payment_processor", "expects": ["1099-K"]},
    {"regex": r"\b(?:fidelity|fid\s+bkg)\b", "canonical_name": "Fidelity", "kind": "brokerage", "expects": ["1099-INT", "1099-DIV", "1099-B"]},
    {"regex": r"\b(?:charles\s+)?schwab\b", "canonical_name": "Schwab", "kind": "brokerage", "expects": ["1099-INT", "1099-DIV", "1099-B"]},
    {"regex": r"\brobinhood\b", "canonical_name": "Robinhood", "kind": "brokerage", "expects": ["1099-DIV", "1099-B"]},
)
