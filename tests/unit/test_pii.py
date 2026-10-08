import random

from generator import synthetic
from spark.common.pii_policy import (
    apply_pii_policy,
    gold_forbidden_columns,
    mask_phone,
    pseudonymize_email,
    silver_columns,
)

CUSTOMER = {"customer_id": 1, "email": " User@Example.com ", "phone": "010-1234-5678", "full_name": "Kim Test",
            "street_address": "1 Synthetic-ro", "city": "Seoul", "region": "Capital",
            "created_at": "2024-01-01T00:00:00Z", "updated_at": "2024-01-01T00:00:00Z"}


def test_email_pseudonym_is_deterministic_normalized_and_keyed(hmac_key):
    a = pseudonymize_email("user@example.com", hmac_key)
    assert a == pseudonymize_email("  USER@example.com", hmac_key)
    assert a != pseudonymize_email("user@example.com", b"other-key")
    assert len(a) == 64 and "@" not in a
    assert pseudonymize_email(None, hmac_key) is None


def test_phone_mask():
    assert mask_phone("010-1234-5678") == "***-****-5678"
    assert mask_phone("12") == "**"
    assert mask_phone(None) is None


def test_silver_customer_has_no_direct_pii(hmac_key):
    out = apply_pii_policy("customers", CUSTOMER, hmac_key)
    assert set(out) == {"customer_id", "email_hash", "phone_masked", "city", "region", "created_at", "updated_at"}
    assert "User@Example.com" not in str(out.values()) and "Kim Test" not in str(out.values())
    assert out["phone_masked"].endswith("5678")


def test_silver_columns_match_row_transform(hmac_key):
    assert [c for c, _ in silver_columns("customers")] == list(apply_pii_policy("customers", CUSTOMER, hmac_key))


def test_payment_token_dropped_last4_kept(hmac_key):
    row = {"payment_id": 1, "order_id": 1, "status": "SUCCEEDED", "amount": "1.00", "payment_token": "tok_x",
           "card_brand": "VISA", "card_last4": "4242", "created_at": None, "updated_at": None}
    out = apply_pii_policy("payments", row, hmac_key)
    assert "payment_token" not in out and out["card_last4"] == "4242"


def test_gold_forbidden_columns():
    assert {"email", "phone", "full_name", "street_address", "email_hash", "phone_masked",
            "payment_token"} <= gold_forbidden_columns()
    assert "city" not in gold_forbidden_columns()


def test_generator_never_produces_pan():
    rng = random.Random(0)
    for _ in range(5000):
        for value in (synthetic.payment_token(rng), synthetic.card_last4(rng), synthetic.phone(rng),
                      synthetic.email(rng)):
            assert not synthetic.looks_like_pan(value), value
    assert all(len(synthetic.card_last4(rng)) == 4 for _ in range(100))


def test_pan_detector_catches_known_test_pan():
    assert synthetic.looks_like_pan("4111 1111 1111 1111")  # public test number
    assert not synthetic.looks_like_pan("4111 1111 1111 1112")


def test_synthetic_emails_use_reserved_domain():
    rng = random.Random(1)
    assert all(synthetic.email(rng).endswith("@example.com") for _ in range(100))
