# pipeline/nlp/config.py
# spec010-managed: v1
"""Đọc cấu hình NLP từ một file duy nhất: configs/nlp/config.yaml."""
from __future__ import annotations

from pathlib import Path

from pipeline.nlp.paths import REPO_ROOT

DEFAULT_CONFIG_PATH = REPO_ROOT / "configs" / "nlp" / "config.yaml"


def load_config(path: str | Path | None = None) -> dict:
    import yaml

    p = Path(path) if path else DEFAULT_CONFIG_PATH
    with p.open(encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    if not isinstance(cfg, dict):
        raise ValueError(f"Cấu hình NLP không hợp lệ: {p}")
    return cfg
