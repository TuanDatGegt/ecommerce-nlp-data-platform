#!/usr/bin/env python3
# scripts/run_nlp_pipeline.py
# spec010-managed: v1
"""Chạy SPEC-010 từ dòng lệnh: python scripts/run_nlp_pipeline.py {sample|shards|baseline|train|curve} ..."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.nlp.pipeline import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
