# pipeline/nlp/data/dataset.py
# spec010-managed: v1
"""Dataset cho transformer với dynamic padding: tokenize từng mẫu khi cần, KHÔNG pad ở đây.

Mỗi item chỉ gồm các khóa token (input_ids, attention_mask, ...) và "labels"; không có khóa chuỗi
để DataCollatorWithPadding gom batch được. Tokenizer nhận vào là callable kiểu HuggingFace.
"""
from __future__ import annotations

from pipeline.nlp.preprocessing.text_cleaner import clean_review_text


def _get(seq, idx):
    value = seq[idx]
    return value.as_py() if hasattr(value, "as_py") else value


class ReviewNLPDataset:
    def __init__(self, texts, labels=None, tokenizer=None, max_length: int = 128, clean: bool = True):
        if tokenizer is None:
            raise ValueError("Cần truyền tokenizer")
        if labels is not None and len(labels) != len(texts):
            raise ValueError("texts và labels phải cùng độ dài")
        self.texts, self.labels, self.tokenizer = texts, labels, tokenizer
        self.max_length, self.clean = max_length, clean

    def __len__(self) -> int:
        return len(self.texts)

    def __getitem__(self, idx: int) -> dict:
        text = _get(self.texts, idx)
        text = clean_review_text(text) if self.clean else str(text or "")
        enc = self.tokenizer(text, truncation=True, max_length=self.max_length, padding=False)
        item = {k: v for k, v in dict(enc).items()}
        if self.labels is not None:
            item["labels"] = int(_get(self.labels, idx))
        return item


def make_collator(tokenizer):
    from transformers import DataCollatorWithPadding

    return DataCollatorWithPadding(tokenizer)
