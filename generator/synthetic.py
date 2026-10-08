"""Pure synthetic-value factories. No real personal data and never a card PAN.

Emails use the reserved example.com domain; phone numbers are random; payment data is a
synthetic token + brand + last4, mirroring a tokenized PSP integration where the data
platform never receives PAN/CVV.
"""
from __future__ import annotations

import random
import re
from decimal import ROUND_HALF_UP, Decimal

CITIES = [
    ("Seoul", "Capital"), ("Incheon", "Capital"), ("Suwon", "Capital"), ("Busan", "Yeongnam"),
    ("Daegu", "Yeongnam"), ("Ulsan", "Yeongnam"), ("Gwangju", "Honam"), ("Jeonju", "Honam"),
    ("Daejeon", "Chungcheong"), ("Cheongju", "Chungcheong"), ("Gangneung", "Gangwon"), ("Jeju", "Jeju"),
]
CATEGORIES = ["electronics", "fashion", "home", "beauty", "grocery", "sports", "books", "toys"]
CARD_BRANDS = ["VISA", "MASTERCARD", "AMEX", "JCB", "LOCAL"]
_SYLLABLES = ["min", "seo", "ji", "hoon", "yeon", "woo", "ha", "jun", "eun", "soo", "da", "rin"]


def full_name(rng: random.Random) -> str:
    return f"{rng.choice(_SYLLABLES).title()} {rng.choice(_SYLLABLES)}{rng.choice(_SYLLABLES)}"


def email(rng: random.Random) -> str:
    return f"user_{rng.getrandbits(40):010x}@example.com"


def phone(rng: random.Random) -> str:
    return f"010-{rng.randrange(10000):04d}-{rng.randrange(10000):04d}"


def street_address(rng: random.Random) -> str:
    return f"{rng.randint(1, 999)} Synthetic-ro {rng.randint(1, 50)}-gil"


def city_region(rng: random.Random) -> tuple[str, str]:
    return rng.choice(CITIES)


def product(rng: random.Random, n: int) -> dict:
    category = rng.choice(CATEGORIES)
    price = Decimal(rng.randint(10, 3000) * 100).quantize(Decimal("0.01"))
    return {"sku": f"SKU-{n:06d}-{rng.getrandbits(16):04x}", "name": f"{category.title()} item {n}",
            "category": category, "price": price}


_TOKEN_ALPHABET = "abcdefghijkmnopqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789"


def payment_token(rng: random.Random) -> str:
    """PSP-style opaque token. Rejection-sampled so it can never contain a Luhn-valid 13-19
    digit run that a DLP scanner would flag as a card number."""
    while True:
        token = "tok_" + "".join(rng.choice(_TOKEN_ALPHABET) for _ in range(24))
        if not looks_like_pan(token):
            return token


def card_brand(rng: random.Random) -> str:
    return rng.choice(CARD_BRANDS)


def card_last4(rng: random.Random) -> str:
    return f"{rng.randrange(10000):04d}"


def money(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


_DIGIT_RUN = re.compile(r"\d{13,19}")


def luhn_valid(digits: str) -> bool:
    total = 0
    for i, ch in enumerate(reversed(digits)):
        d = int(ch)
        if i % 2 == 1:
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return total % 10 == 0


def looks_like_pan(value: str) -> bool:
    """Heuristic DLP check used in tests: any 13-19 digit run that passes Luhn."""
    compact = re.sub(r"[\s-]", "", value)
    return any(luhn_valid(m) for m in _DIGIT_RUN.findall(compact))
