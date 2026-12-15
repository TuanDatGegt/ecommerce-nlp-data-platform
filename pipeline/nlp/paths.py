# pipeline/nlp/paths.py
# spec010-managed: v1
"""Đường dẫn dùng chung cho NLP, không hardcode.

Thứ tự: biến môi trường (DATA_LAKE_PATH, NLP_ARTIFACT_PATH) -> configs.settings.DATA_LAKE_PATH.
Artifact (shard, mẫu, model, checkpoint, báo cáo) nằm NGOÀI repo, dưới nlp_root().
"""
from __future__ import annotations

import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def data_lake_root() -> Path:
    env = os.environ.get("DATA_LAKE_PATH")
    if env:
        return Path(env)
    try:
        from configs.settings import DATA_LAKE_PATH  # type: ignore
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(
            "Không xác định được DATA_LAKE_PATH: đặt biến môi trường DATA_LAKE_PATH "
            "hoặc khai báo DATA_LAKE_PATH trong configs/settings.py"
        ) from exc
    return Path(DATA_LAKE_PATH)


def nlp_root() -> Path:
    env = os.environ.get("NLP_ARTIFACT_PATH")
    return Path(env) if env else data_lake_root() / "nlp"


def silver_dir() -> Path:
    return data_lake_root() / "silver"


def sample_dir(name: str = "sentiment_v1") -> Path:
    return nlp_root() / "samples" / name


def shards_dir(name: str = "sentiment_v1") -> Path:
    return nlp_root() / "shards" / name


def runs_dir(run_name: str) -> Path:
    return nlp_root() / "runs" / run_name


def reports_dir() -> Path:
    return nlp_root() / "reports"
