# pipeline/nlp/data/split.py
# spec010-managed: v1
"""Định nghĩa DUY NHẤT cho (a) split train/val/test theo product_id, (b) gán shard theo review_id.

Mọi nơi khác (loader, sampler, shard_builder) chỉ được dùng các hàm trong file này.
Lưu ý: hash() của DuckDB không được đảm bảo ổn định giữa các phiên bản DuckDB. Vì vậy split/shard
được ghi cố định vào dữ liệu đã build, và manifest ghi lại duckdb_version.
"""
from __future__ import annotations

import duckdb
import pandas as pd

DEFAULT_SEED = 42


def split_sql(col: str = "product_id", seed: int = DEFAULT_SEED, train: float = 0.8, val: float = 0.1) -> str:
    t = round(train * 100)
    v = round((train + val) * 100)
    h = f"(hash(CAST({col} AS VARCHAR) || ':{int(seed)}') % 100)"
    return f"(CASE WHEN {h} < {t} THEN 'train' WHEN {h} < {v} THEN 'val' ELSE 'test' END)"


def shard_sql(col: str = "review_id", num_shards: int = 40) -> str:
    return f"CAST(hash(CAST({col} AS VARCHAR)) % {int(num_shards)} AS INTEGER)"


def _run(df: pd.DataFrame, select_expr: str, alias: str) -> pd.DataFrame:
    con = duckdb.connect()
    try:
        con.register("t", df)
        return con.execute(f"SELECT t.*, {select_expr} AS {alias} FROM t").df()
    finally:
        con.close()


def assign_split(df: pd.DataFrame, product_col: str = "product_id", seed: int = DEFAULT_SEED,
                 train: float = 0.8, val: float = 0.1) -> pd.DataFrame:
    """Thêm cột split cho DataFrame bằng đúng biểu thức SQL dùng khi build shard."""
    return _run(df, split_sql(product_col, seed, train, val), "split")


def assign_shard(df: pd.DataFrame, review_col: str = "review_id", num_shards: int = 40) -> pd.DataFrame:
    """Thêm cột shard_id cho DataFrame bằng đúng biểu thức SQL dùng khi build shard."""
    return _run(df, shard_sql(review_col, num_shards), "shard_id")
