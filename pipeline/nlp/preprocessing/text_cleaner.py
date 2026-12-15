# pipeline/nlp/preprocessing/text_cleaner.py
# spec010-managed: v1
"""Làm sạch nhẹ văn bản review cho transformer: giải mã HTML entity, bỏ thẻ HTML, gọn khoảng trắng.

Cố ý KHÔNG lowercase hay bỏ dấu câu: model tự xử lý, và biến đổi mạnh làm mất tín hiệu cảm xúc.
"""
from __future__ import annotations

import html
import re

_TAG = re.compile(r"<[^>]+>")
_WS = re.compile(r"\s+")


def clean_review_text(text) -> str:
    if text is None or not isinstance(text, str):
        return ""
    text = html.unescape(text)
    text = _TAG.sub(" ", text)
    return _WS.sub(" ", text).strip()
