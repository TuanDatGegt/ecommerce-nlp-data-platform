# pipeline/nlp/models/transformer.py
# spec010-managed: v1
"""Dựng model + tokenizer cho phân loại 3 lớp (T-1009). Chưa hiện thực hoá."""
from __future__ import annotations


def build_model_and_tokenizer(cfg: dict):
    raise NotImplementedError(
        "T-1009: dựng AutoModelForSequenceClassification(num_labels=3, id2label/label2id từ labels.py) "
        "và AutoTokenizer từ cfg['model']['backbone']"
    )
