"""
tests/nlp/test_evaluation.py

Kiểm thử các hàm tính toán metric.
"""

from pipeline.nlp.evaluation.metrics import compute_nlp_metrics

def test_compute_nlp_metrics():
    y_true = [1, 2, 0, 1]
    y_pred = [1, 2, 0, 0]
    res = compute_nlp_metrics(y_true, y_pred)
    assert "f1_macro" in res
    assert res["accuracy"] == 0.75
