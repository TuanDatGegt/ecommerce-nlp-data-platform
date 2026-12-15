## pipeline/gold/build_missing_marts.py
"""Build the optional marts (word cloud + review detail) for categories missing them.

Each category runs in its own process so a failure does not stop the rest and
DuckDB memory is fully released between categories.

Usage (from project root):
    python -m scripts.build_missing_marts --limit 1     # thử 1 category
    python -m scripts.build_missing_marts               # chạy hết
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

from configs.settings import GOLD_DATA_PATH, SILVER_DATA_PATH

_REQUIRED_MARTS = ("mart_review_detail", "mart_word_cloud")


def _missing_categories() -> tuple[list[str], list[str]]:
    marts = Path(GOLD_DATA_PATH) / "marts"
    all_cats = sorted(
        p.name.removeprefix("category=")
        for p in Path(SILVER_DATA_PATH).glob("category=*")
        if p.is_dir()
    )
    missing = [
        cat
        for cat in all_cats
        if not all(
            (marts / mart / f"category={cat}" / ".enabled").is_file()
            for mart in _REQUIRED_MARTS
        )
    ]
    return all_cats, missing


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--limit", type=int, default=None, help="chỉ chạy N category đầu"
    )
    args = parser.parse_args()

    all_cats, missing = _missing_categories()
    print(f"Thiếu {len(missing)}/{len(all_cats)} category", flush=True)
    if args.limit is not None:
        missing = missing[: args.limit]

    failed: list[str] = []
    for index, cat in enumerate(missing, 1):
        print(f"[{index}/{len(missing)}] {cat}", flush=True)
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "pipeline.gold.analytical_marts",
                "--category",
                cat,
                "--with-review-text-terms",
                "--with-review-detail",
            ]
        )
        if result.returncode != 0:
            failed.append(cat)
            print(f"  -> LỖI ({result.returncode}): {cat}", flush=True)

    print("Category lỗi:", failed or "không có")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
