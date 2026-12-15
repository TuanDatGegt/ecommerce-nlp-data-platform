# pipeline/nlp/data/labels.py
# spec010-managed: v1
"""Ánh xạ nhãn cảm xúc: 1-2 sao -> negative, 3 -> neutral, 4-5 -> positive.

Định nghĩa Python (star_to_label) và SQL (label_id_sql) phải khớp nhau; AC-010-01 kiểm điều này.
"""
from __future__ import annotations

LABELS = ("negative", "neutral", "positive")
LABEL2ID = {name: i for i, name in enumerate(LABELS)}
ID2LABEL = {i: name for name, i in LABEL2ID.items()}


def star_to_label(star) -> str:
    """Trả về nhãn chữ. Giá trị ngoài [1,5], không nguyên, null hoặc NaN -> ValueError."""
    try:
        value = float(star)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"star_rating không hợp lệ: {star!r}") from exc
    if not value.is_integer() or not 1 <= value <= 5:
        raise ValueError(f"star_rating ngoài [1,5]: {star!r}")
    value = int(value)
    if value <= 2:
        return "negative"
    if value == 3:
        return "neutral"
    return "positive"


def label_id_sql(star_col: str = "star_rating") -> str:
    """Biểu thức SQL DuckDB tương đương (giả định star đã lọc trong [1,5])."""
    return (
        f"(CASE WHEN {star_col} <= 2 THEN {LABEL2ID['negative']} "
        f"WHEN {star_col} = 3 THEN {LABEL2ID['neutral']} "
        f"ELSE {LABEL2ID['positive']} END)"
    )
