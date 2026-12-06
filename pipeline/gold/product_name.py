## pipeline/gold/product_name.py
"""Deterministic short product names for Gold analytics."""

from __future__ import annotations

import html
import re

NOISE_TERMS: tuple[str, ...] = (
    "premium",
    "ultra",
    "compact",
    "portable",
    "certified",
    "universal",
    "lipstick-sized",
    "classic",
    "slim",
    "family-sized",
    "rapid rate",
    "apple certified",
)

PRODUCT_KIND_TERMS: tuple[str, ...] = (
    "screen protector",
    "car mount",
    "car charger",
    "charger",
    "power bank",
    "cable",
    "headset",
    "stylus",
    "fm transmitter",
    "adapter",
    "memory card",
    "case",
    "mount",
)

_CUT_RE = re.compile(
    r" - | – | \+ | w/ | compatible with | with | for | fits ",
    re.IGNORECASE,
)
_MARKS_RE = re.compile(r"[®™©]")
_ENCLOSED_RE = re.compile(r"\([^()]*\)|\[[^\[\]]*\]")
_WHITESPACE_RE = re.compile(r"\s+")
_NOISE_RE = re.compile(
    r"(?<!\w)(?:"
    + "|".join(re.escape(term) for term in sorted(NOISE_TERMS, key=len, reverse=True))
    + r")(?!\w)",
    re.IGNORECASE,
)
_KIND_RE = re.compile(
    r"(?<!\w)(?:"
    + "|".join(
        re.escape(term) for term in sorted(PRODUCT_KIND_TERMS, key=len, reverse=True)
    )
    + r")(?!\w)",
    re.IGNORECASE,
)
_TRAILING_PUNCTUATION = " ,;:-–+"


def _strip_enclosed(text: str) -> str:
    while True:
        cleaned = _ENCLOSED_RE.sub(" ", text)
        if cleaned == text:
            return cleaned
        text = cleaned


def _clean_title(title: str) -> str:
    text = _MARKS_RE.sub("", html.unescape(title))
    text = _strip_enclosed(text)
    cut = _CUT_RE.search(text)
    if cut is not None:
        text = text[: cut.start()]
    text = _NOISE_RE.sub(" ", text)
    return _WHITESPACE_RE.sub(" ", text).strip(_TRAILING_PUNCTUATION)


def _find_product_kind(title: str) -> str | None:
    matches = list(_KIND_RE.finditer(title))
    if not matches:
        return None
    earliest = min(match.start() for match in matches)
    candidates = [match for match in matches if match.start() == earliest]
    return max(candidates, key=lambda match: len(match.group())).group()


def _first_words(text: str, count: int) -> list[str]:
    return re.findall(r"[^\W_]+(?:[+'’.-][^\W_]+)*", text, flags=re.UNICODE)[:count]


def _truncate_at_word(text: str, max_len: int) -> str:
    words = text.split()
    result: list[str] = []
    for word in words:
        candidate = " ".join((*result, word))
        if len(candidate) > max_len:
            break
        result.append(word)
    return " ".join(result).strip(_TRAILING_PUNCTUATION)


def _fallback_name(product_id: str | None, max_len: int) -> str:
    fallback = str(product_id).strip() if product_id is not None else ""
    if not fallback:
        fallback = "Unknown product"
    if len(fallback) > max_len:
        fallback = fallback[:max_len].rstrip(_TRAILING_PUNCTUATION)
    return fallback or "Unknown product"[:max_len]


def short_name_with_rule(
    title: str | None,
    product_id: str | None = None,
    max_len: int = 50,
) -> tuple[str, str]:
    """Return a short product name and the deterministic rule used."""
    if max_len < 1:
        raise ValueError("max_len must be at least 1")
    if title is None or not title.strip():
        return _fallback_name(product_id, max_len), "fallback"

    original = _MARKS_RE.sub("", html.unescape(title))
    cleaned = _clean_title(title)
    if not cleaned:
        return _fallback_name(product_id, max_len), "fallback"

    if len(cleaned) > max_len or "," in cleaned:
        kind_match = _KIND_RE.search(cleaned)
        if kind_match is not None:
            prefix = cleaned[: kind_match.start()].strip(_TRAILING_PUNCTUATION)
            if prefix:
                candidate = f"{prefix} {kind_match.group()}"
                if len(candidate) <= max_len and "," not in candidate:
                    return candidate, "brand_kind"
            else:
                comma = cleaned.find(",", kind_match.end())
                if comma >= 0:
                    brand_words = _first_words(cleaned[comma + 1 :], 2)
                    candidate = " ".join((*brand_words, kind_match.group()))
                    if brand_words and len(candidate) <= max_len:
                        return candidate, "brand_kind"

        product_kind = _find_product_kind(original)
        brand_words = _first_words(original, 2)
        if product_kind is not None and brand_words:
            candidate = " ".join((*brand_words, product_kind))
            if len(candidate) <= max_len:
                return candidate, "brand_kind"

    if len(cleaned) > max_len:
        cleaned = _truncate_at_word(cleaned, max_len)
        if not cleaned:
            return _fallback_name(product_id, max_len), "fallback"
        return cleaned, "truncate"

    return cleaned, "cut"


def short_name(
    title: str | None,
    max_len: int = 50,
    *,
    product_id: str | None = None,
) -> str:
    """Normalize a title; pass product_id to use it as the empty-title fallback."""
    return short_name_with_rule(title, product_id=product_id, max_len=max_len)[0]
