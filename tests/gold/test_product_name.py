import pytest

from pipeline.gold.product_name import short_name, short_name_with_rule


@pytest.mark.parametrize(
    ("title", "expected"),
    [
        (
            "PowerGen 2.4A Dual USB Travel Charger for Apple And Android",
            "PowerGen 2.4A Dual USB Travel Charger",
        ),
        (
            "Plantronics M50 Bluetooth Headset - Black",
            "Plantronics M50 Bluetooth Headset",
        ),
        (
            "AmazonBasics Apple Certified Lightning to USB Cable - 3 Feet (0.9 Meters) - Black",
            "AmazonBasics Lightning to USB Cable",
        ),
        ("Apple Lightning to USB Cable", "Apple Lightning to USB Cable"),
        (
            "Tech Armor Apple iPhone 6, 6s, iPhone 7, iPhone 8 Ballistic Glass Screen Protector, ...",
            "Tech Armor Screen Protector",
        ),
        (
            "Anker PowerCore+ mini 3350mAh Lipstick-Sized Portable Charger (3rd Generation, ...)",
            "Anker PowerCore+ mini 3350mAh Charger",
        ),
    ],
)
def test_short_name_golden_cases(title: str, expected: str) -> None:
    assert short_name(title) == expected


@pytest.mark.parametrize("title", [None, "", "   ", "(brand) [model] ®™©"])
def test_empty_or_removed_title_falls_back_to_product_id(title: str | None) -> None:
    name, rule = short_name_with_rule(title, product_id="B00TEST123")
    assert name == "B00TEST123"
    assert rule == "fallback"


@pytest.mark.parametrize(
    "title",
    [
        None,
        "",
        "   ",
        "E3 M50 10000mAh 2.4A",
        "A title that is deliberately much longer than fifty characters and must truncate",
        "Brand, many compatible devices, screen protector",
        "Premium ultra compact portable universal family-sized charger",
        "PowerGen 2.4A Dual USB Travel Charger for Apple And Android",
    ],
)
def test_short_name_invariants_and_determinism(title: str | None) -> None:
    first, rule = short_name_with_rule(title, product_id="B00TEST123")
    second, second_rule = short_name_with_rule(title, product_id="B00TEST123")

    assert first
    assert len(first) <= 50
    assert first == second
    assert rule == second_rule
    assert rule in {"cut", "brand_kind", "truncate", "fallback"}
    assert first == first.rstrip(" ,;:-–+")
    assert not first.lower().endswith(
        (" with", " for", " fits", " w/", " compatible")
    )
    assert any(character.isalnum() for character in first)


def test_brand_kind_rule_is_reported() -> None:
    name, rule = short_name_with_rule(
        "Tech Armor Apple iPhone 6, 6s, iPhone 7, iPhone 8 Ballistic Glass Screen Protector, ...",
        product_id="B00TEST123",
    )
    assert name == "Tech Armor Screen Protector"
    assert rule == "brand_kind"


def test_brand_kind_preserves_a_compact_model_prefix() -> None:
    name, rule = short_name_with_rule(
        "Anker PowerCore+ mini 3350mAh Lipstick-Sized Portable Charger "
        "(3rd Generation, Premium Aluminum Power Bank) One of the Most Compact "
        "External Batteries, Uses Panasonic Cells",
        product_id="B005X1Y7I2",
    )
    assert name == "Anker PowerCore+ mini 3350mAh Charger"
    assert rule == "brand_kind"


def test_configured_kind_replaces_a_device_or_model_comma_suffix() -> None:
    name, rule = short_name_with_rule(
        "Sandisk 16GB MicroSDHC Memory Card, Class 4 (RETAIL PACKAGE)",
        product_id="B001F7AJKI",
    )
    assert name == "Sandisk 16GB MicroSDHC Memory Card"
    assert rule == "brand_kind"


def test_brand_after_leading_kind_is_kept_for_comma_separated_titles() -> None:
    name, rule = short_name_with_rule(
        "Stylus, amPen Capacitive Stylus Ultra-sensitive for iPad Air",
        product_id="B0059KTEBC",
    )
    assert name == "amPen Capacitive Stylus"
    assert rule == "brand_kind"


def test_truncation_stops_at_word_boundary() -> None:
    name, rule = short_name_with_rule(
        "Brand one two three four five six seven eight nine ten eleven twelve",
        max_len=20,
        product_id="B00TEST123",
    )
    assert name == "Brand one two three"
    assert rule == "truncate"
