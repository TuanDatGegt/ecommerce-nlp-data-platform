# pipeline/nlp/data/sampler.py
# spec010-managed: v1
"""Tạo mẫu nhỏ nhiều category (train/val/test + manifest) cho baseline và chạy thử.

Split đến từ SQL trong split.py (một định nghĩa duy nhất), không tính lại bằng Python.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import duckdb

import pandas as pd

from pipeline.nlp.data.loader import DEFAULT_FIELDS, list_categories, load_silver_sample


def create_sample(
    silver_dir: str | Path,
    out_dir: str | Path,
    *,
    categories: list[str] | None = None,
    per_category: int = 2000,
    min_chars: int = 10,
    seed: int = 42,
    fields=DEFAULT_FIELDS,
    split: tuple[float, float] = (0.8, 0.1),
    duckdb_cfg: dict | None = None,
) -> dict:
    out_dir = Path(out_dir)
    cats = categories or list_categories(silver_dir)
    frames, skipped = [], {}
    for cat in cats:
        try:
            frames.append(load_silver_sample(silver_dir, cat, per_category, min_chars=min_chars, seed=seed,
                                             fields=fields, split=split, duckdb_cfg=duckdb_cfg))
        except FileNotFoundError as exc:
            skipped[cat] = str(exc)
    if not frames:
        raise ValueError("Không đọc được category nào từ Silver")
    full = pd.concat(frames, ignore_index=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    counts = {}
    for name in ("train", "val", "test"):
        part = full[full["split"] == name].reset_index(drop=True)
        part.to_parquet(out_dir / f"{name}.parquet", index=False)
        counts[name] = {
            "rows": int(len(part)),
            "by_label": {str(k): int(v) for k, v in part["label"].value_counts().sort_index().items()},
            "products": int(part["product_id"].nunique()),
        }
    manifest = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "seed": seed, "per_category": per_category, "min_chars": min_chars,
        "split_strategy": "hash(product_id)", "duckdb_version": duckdb.__version__,
        "categories": [c for c in cats if c not in skipped], "skipped": skipped,
        "total_rows": int(len(full)), "splits": counts,
    }
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    return manifest
