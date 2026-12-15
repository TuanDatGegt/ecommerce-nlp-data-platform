# pipeline/nlp/models/traditional_ml.py
# spec010-managed: v1
"""Baseline TF-IDF + Logistic Regression. Chạy trên mẫu (một chunk là dư), không cần học tăng dần."""
from __future__ import annotations

from pathlib import Path

from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline

from pipeline.nlp.evaluation.metrics import compute_nlp_metrics


def build_baseline_pipeline(cfg: dict | None = None) -> Pipeline:
    cfg = cfg or {}
    tf = cfg.get("tfidf", {})
    clf = cfg.get("clf", {})
    return Pipeline([
        ("tfidf", TfidfVectorizer(
            ngram_range=tuple(tf.get("ngram_range", (1, 2))),
            max_features=tf.get("max_features", 100000),
            min_df=tf.get("min_df", 3),
            sublinear_tf=tf.get("sublinear_tf", True),
        )),
        ("clf", LogisticRegression(
            C=clf.get("C", 4.0), max_iter=clf.get("max_iter", 300),
            class_weight=clf.get("class_weight", "balanced"), random_state=42,
        )),
    ])


def train_and_evaluate(train_texts, train_labels, eval_texts, eval_labels, cfg: dict | None = None):
    model = build_baseline_pipeline(cfg)
    model.fit(list(train_texts), list(train_labels))
    metrics = compute_nlp_metrics(list(eval_labels), model.predict(list(eval_texts)))
    return model, metrics


def save_baseline(model, path: str | Path) -> Path:
    import joblib

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, path)
    return path
