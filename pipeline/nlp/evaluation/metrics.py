# pipeline/nlp/evaluation/metrics.py
# spec010-managed: v1
"""Chỉ số đánh giá phân loại: accuracy, macro-F1, weighted-F1, báo cáo theo lớp."""
from __future__ import annotations

from sklearn.metrics import accuracy_score, classification_report, f1_score


def compute_nlp_metrics(y_true, y_pred, labels=None) -> dict:
    return {
        "accuracy": float(accuracy_score(y_true, y_pred)),
        "f1_macro": float(f1_score(y_true, y_pred, average="macro", labels=labels, zero_division=0)),
        "f1_weighted": float(f1_score(y_true, y_pred, average="weighted", labels=labels, zero_division=0)),
        "report": classification_report(y_true, y_pred, labels=labels, output_dict=True, zero_division=0),
    }
