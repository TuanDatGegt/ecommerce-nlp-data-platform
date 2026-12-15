# pipeline/nlp/data/chunk_reader.py
# spec010-managed: v1
"""Đọc một shard thành bảng Arrow (không qua pandas) trong ngân sách RAM."""
from __future__ import annotations

import re
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


class ChunkBudgetExceeded(RuntimeError):
    """Dữ liệu của chunk lớn hơn ngân sách RAM đã khai báo."""


def list_shards(root: str | Path) -> list[int]:
    ids = []
    for p in Path(root).glob("shard_id=*"):
        m = re.fullmatch(r"shard_id=(\d+)", p.name)
        if m and p.is_dir():
            ids.append(int(m.group(1)))
    return sorted(ids)


def shard_path(root: str | Path, shard_id: int) -> Path:
    return Path(root) / f"shard_id={int(shard_id)}"


def _split_files(shard: str | Path, split: str) -> list[Path]:
    return sorted((Path(shard) / f"split={split}").glob("*.parquet"))


def read_shard(
    shard: str | Path,
    split: str = "train",
    *,
    columns: list[str] | None = None,
    max_rows: int | None = None,
    budget_gb: float | None = None,
    seed: int = 42,
) -> pa.Table:
    files = _split_files(shard, split)
    if not files:
        raise FileNotFoundError(f"Không có dữ liệu split={split} trong {shard}")
    counts = [pq.ParquetFile(f).metadata.num_rows for f in files]
    total = sum(counts)
    budget = None if budget_gb is None else budget_gb * 1024 ** 3

    if max_rows is not None and total > max_rows:
        rng = np.random.default_rng(seed)
        tables, cum_prev, alloc_prev = [], 0, 0
        for f, n in zip(files, counts):
            cum_prev += n
            alloc_cum = round(max_rows * cum_prev / total)
            take = min(n, alloc_cum - alloc_prev)
            alloc_prev = alloc_cum
            if take <= 0:
                continue
            t = pq.read_table(f, columns=columns)
            idx = np.sort(rng.choice(n, size=take, replace=False))
            tables.append(t.take(pa.array(idx)))
        table = pa.concat_tables(tables)
    else:
        if budget is not None:
            est = sum(pq.ParquetFile(f).metadata.row_group(i).total_byte_size
                      for f in files for i in range(pq.ParquetFile(f).metadata.num_row_groups))
            if est > budget:
                raise ChunkBudgetExceeded(f"Ước lượng {est/1024**3:.2f}GB > ngân sách {budget_gb}GB (shard {shard})")
        table = pa.concat_tables([pq.read_table(f, columns=columns) for f in files])

    if budget is not None and table.nbytes > budget:
        raise ChunkBudgetExceeded(f"Bảng {table.nbytes/1024**3:.2f}GB > ngân sách {budget_gb}GB (shard {shard})")
    return table


def read_fixed_split(
    root: str | Path,
    split: str,
    n_rows: int,
    *,
    columns: list[str] | None = None,
    seed: int = 42,
) -> pa.Table:
    """Tập val/test cố định: lấy lần lượt từ các shard cho đến đủ n_rows (tất định theo seed)."""
    parts, remaining = [], n_rows
    for sid in list_shards(root):
        if remaining <= 0:
            break
        try:
            t = read_shard(shard_path(root, sid), split, columns=columns, max_rows=remaining, seed=seed + sid)
        except FileNotFoundError:
            continue
        parts.append(t)
        remaining -= t.num_rows
    if not parts:
        raise FileNotFoundError(f"Không có dữ liệu split={split} trong {root}")
    return pa.concat_tables(parts)
