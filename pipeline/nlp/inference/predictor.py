# pipeline/nlp/inference/predictor.py
# spec010-managed: v1
"""Suy luận cảm xúc 3 lớp (T-1010). Thư viện thuần Python, không import FastAPI. Chưa hiện thực hoá."""
from __future__ import annotations


class SentimentPredictor:
    def __init__(self, model_dir: str | None = None, device: str = "cpu"):
        self.model_dir = model_dir
        self.device = device

    def predict_batch(self, texts: list[str]) -> list[dict]:
        """Mỗi phần tử: label, p_negative, p_neutral, p_positive (tổng = 1), sentiment_score = p_pos - p_neg."""
        raise NotImplementedError("T-1010: nạp model một lần, suy luận theo lô, xử lý text rỗng/None không làm sập lô")
