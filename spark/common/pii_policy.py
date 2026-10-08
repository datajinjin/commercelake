"""PII classification and layer policy.

Bronze (restricted zone)  : raw CDC as captured. Access limited to the pipeline role.
Silver (pseudonymized)    : direct identifiers hashed/masked/dropped per POLICY below.
Gold   (analytics-safe)   : no direct PII and no contact pseudonyms; only surrogate keys and
                            coarse attributes (city/region).

Payment data never contains PAN/CVV (see generator/synthetic.py): the PSP token itself is
treated as sensitive and dropped from Silver; only brand + last4 survive.
"""
from __future__ import annotations

import hashlib
import hmac
import re
from collections.abc import Mapping
from typing import Any

from spark.common.table_specs import TABLE_SPECS

# column -> (classification, silver action, silver column name)
POLICY: dict[str, dict[str, tuple[str, str, str | None]]] = {
    "customers": {
        "email": ("direct_pii", "hmac_sha256", "email_hash"),
        "phone": ("direct_pii", "mask_phone", "phone_masked"),
        "full_name": ("direct_pii", "drop", None),
        "street_address": ("direct_pii", "drop", None),
        "city": ("quasi_identifier", "keep", "city"),
        "region": ("quasi_identifier", "keep", "region"),
    },
    "payments": {
        "payment_token": ("sensitive_credential_ref", "drop", None),
        "card_last4": ("quasi_identifier", "keep", "card_last4"),
    },
}


def pseudonymize_email(email: str | None, key: bytes) -> str | None:
    """Keyed HMAC-SHA256 of the normalized email. Keyed (not plain SHA-256) so the value
    cannot be reversed with a dictionary of known emails without the key."""
    if email is None:
        return None
    normalized = email.strip().lower()
    return hmac.new(key, normalized.encode(), hashlib.sha256).hexdigest()


def mask_phone(phone: str | None) -> str | None:
    if phone is None:
        return None
    digits = re.sub(r"\D", "", phone)
    if len(digits) < 4:
        return "*" * len(digits)
    return f"***-****-{digits[-4:]}"


def silver_columns(table: str) -> list[tuple[str, str]]:
    """Silver data columns (name, type) after applying the PII policy."""
    spec = TABLE_SPECS[table]
    policy = POLICY.get(table, {})
    out: list[tuple[str, str]] = []
    for col, typ in spec.columns:
        if col not in policy:
            out.append((col, typ))
            continue
        _, action, new_name = policy[col]
        if action == "drop":
            continue
        out.append((new_name or col, "string" if action in ("hmac_sha256", "mask_phone") else typ))
    return out


def apply_pii_policy(table: str, row: Mapping[str, Any], key: bytes, is_deleted: bool = False) -> dict[str, Any]:
    """Row-level reference implementation of the Silver transform (Spark mirrors this).

    For PII-restricted tables a delete tombstone keeps only the primary key: an erased
    customer leaves no pseudonymous identifiers behind in Silver.
    """
    spec = TABLE_SPECS[table]
    policy = POLICY.get(table, {})
    out: dict[str, Any] = {}
    for col, _ in spec.columns:
        value = row.get(col)
        if col in policy:
            _, action, new_name = policy[col]
            if action == "drop":
                continue
            if action == "hmac_sha256":
                value = pseudonymize_email(value, key)
            elif action == "mask_phone":
                value = mask_phone(value)
            col = new_name or col
        out[col] = value
    if is_deleted and spec.pii_restricted:
        out = {c: (v if c in spec.pk else None) for c, v in out.items()}
    return out


def gold_forbidden_columns() -> set[str]:
    """Columns that must never appear in Gold (raw PII and their pseudonyms)."""
    forbidden: set[str] = set()
    for cols in POLICY.values():
        for raw, (cls, _action, new_name) in cols.items():
            if cls in ("direct_pii", "sensitive_credential_ref"):
                forbidden.add(raw)
                if new_name:
                    forbidden.add(new_name)
    return forbidden
