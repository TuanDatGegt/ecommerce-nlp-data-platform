# pipeline/nlp/data/loader.py
# spec010-managed: v1
"""Đọc mẫu nhỏ từ Silver bằng DuckDB (không nạp cả category vào pandas).

Mẫu tất định: ORDER BY hash(review_id || seed) LIMIT n, kết quả không phụ thuộc số luồng.
"""
from __future__ import annotations

import re
from pathlib import Path

import duckdb
import pandas as pd

from pipeline.nlp.data.labels import label_id_sql
from pipeline.nlp.data.split import split_sql

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
DEFAULT_FIELDS = ("review_headline", "review_body")


def connect_duckdb(cfg: dict | None = None):
    cfg = cfg or {}
    con = duckdb.connect(":memory:")
    con.execute(f"SET memory_limit='{cfg.get('memory_limit', '3GB')}'")
    con.execute(f"SET threads={int(cfg.get('threads', 3))}")
    if cfg.get("temp_directory"):
        con.execute("SET temp_directory='{}'".format(str(cfg["temp_directory"]).replace("'", "''")))
    if cfg.get("max_temp_directory_size"):
        try:
            con.execute(f"SET max_temp_directory_size='{cfg['max_temp_directory_size']}'")
        except duckdb.Error:  # phiên bản DuckDB cũ chưa có tuỳ chọn này
            pass
    return con


def list_categories(silver_dir: str | Path) -> list[str]:
    out = []
    for p in sorted(Path(silver_dir).glob("category=*")):
        if p.is_dir() and any(p.rglob("*.parquet")):
            out.append(p.name.split("=", 1)[1])
    return out


def category_glob(silver_dir: str | Path, category: str) -> str:
    d = Path(silver_dir) / f"category={category}"
    if not d.is_dir() or not any(d.rglob("*.parquet")):
        raise FileNotFoundError(f"Không có Parquet Silver cho category: {category} ({d})")
    return str(d / "**" / "*.parquet")


def text_sql(fields=DEFAULT_FIELDS) -> str:
    for f in fields:
        if not _IDENT.match(f):
            raise ValueError(f"Tên cột văn bản không hợp lệ: {f!r}")
    parts = ", ".join(f"NULLIF(TRIM(CAST({f} AS VARCHAR)), '')" for f in fields)
    return f"concat_ws(' ', {parts})"


def q(value: str) -> str:
    return value.replace("'", "''")


def load_silver_sample(
    silver_dir: str | Path,
    category: str,
    sample_size: int,
    *,
    min_chars: int = 10,
    seed: int = 42,
    fields=DEFAULT_FIELDS,
    split: tuple[float, float] = (0.8, 0.1),
    duckdb_cfg: dict | None = None,
) -> pd.DataFrame:
    """Mẫu hợp lệ của một category: review_id, product_id, category, star_rating, label, text, split."""
    glob = category_glob(silver_dir, category)
    sql = f"""
        SELECT review_id, product_id, category, star_rating, {label_id_sql('star_rating')} AS label,
               text, {split_sql('product_id', seed, split[0], split[1])} AS split
        FROM (
            SELECT review_id, product_id, '{q(category)}' AS category,
                   TRY_CAST(star_rating AS INTEGER) AS star_rating, {text_sql(fields)} AS text
            FROM read_parquet('{q(glob)}', union_by_name=true)
        )
        WHERE review_id IS NOT NULL AND product_id IS NOT NULL
          AND star_rating BETWEEN 1 AND 5 AND length(text) >= {int(min_chars)}
        ORDER BY hash(CAST(review_id AS VARCHAR) || ':{int(seed)}')
        LIMIT {int(sample_size)}
    """
    con = connect_duckdb(duckdb_cfg)
    try:
        return con.execute(sql).df()
    finally:
        con.close()
