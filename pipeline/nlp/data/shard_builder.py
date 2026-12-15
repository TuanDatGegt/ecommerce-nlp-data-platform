# pipeline/nlp/data/shard_builder.py
# spec010-managed: v1
"""Chia Silver thành các shard trộn đều mọi category, để huấn luyện theo chunk.

Layout đầu ra: <out_dir>/shard_id=<k>/split=<train|val|test>/<category>__*.parquet + manifest.json
- Chạy theo TỪNG category (mỗi lượt một COPY) để RAM/đĩa tạm có trần.
- Chỉ build num_build shard đầu (thường = max_chunks), không build thừa.
- Resume theo category: mỗi category xong ghi marker trong thư mục .building.
"""
from __future__ import annotations

import json
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from pipeline.nlp.data.labels import label_id_sql
from pipeline.nlp.data.loader import DEFAULT_FIELDS, category_glob, connect_duckdb, list_categories, q, text_sql
from pipeline.nlp.data.split import shard_sql, split_sql


def _slug(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", name).strip("_") or "x"


def _build_one_category(con, glob, category, tmp, *, num_shards, num_build, min_chars, seed, fields, split) -> int:
    sql = f"""
        SELECT review_id, product_id, category, star_rating, label, text, shard_id, split FROM (
            SELECT review_id, product_id, '{q(category)}' AS category, star_rating,
                   {label_id_sql('star_rating')} AS label, text,
                   {shard_sql('review_id', num_shards)} AS shard_id,
                   {split_sql('product_id', seed, split[0], split[1])} AS split
            FROM (
                SELECT review_id, product_id, TRY_CAST(star_rating AS INTEGER) AS star_rating,
                       {text_sql(fields)} AS text
                FROM read_parquet('{q(glob)}', union_by_name=true)
            )
            WHERE review_id IS NOT NULL AND product_id IS NOT NULL
              AND star_rating BETWEEN 1 AND 5 AND length(text) >= {int(min_chars)}
        ) WHERE shard_id < {int(num_build)}
    """
    con.execute(f"COPY ({sql}) TO '{q(str(tmp))}' (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (shard_id, split))")
    return 0


def _relocate(tmp: Path, work: Path, slug: str) -> int:
    rows = 0
    for f in sorted(tmp.glob("shard_id=*/split=*/*.parquet")):
        rows += pq.ParquetFile(f).metadata.num_rows
        dest = work / f.parent.parent.name / f.parent.name
        dest.mkdir(parents=True, exist_ok=True)
        shutil.move(str(f), str(dest / f"{slug}__{f.name}"))
    shutil.rmtree(tmp, ignore_errors=True)
    return rows


def build_shards(
    silver_dir: str | Path,
    out_dir: str | Path,
    *,
    num_shards: int = 40,
    num_build: int | None = None,
    min_chars: int = 10,
    seed: int = 42,
    fields=DEFAULT_FIELDS,
    split: tuple[float, float] = (0.8, 0.1),
    categories: list[str] | None = None,
    overwrite: bool = False,
    duckdb_cfg: dict | None = None,
) -> dict:
    out_dir = Path(out_dir)
    num_build = num_build or num_shards
    if not 1 <= num_build <= num_shards:
        raise ValueError("num_build phải nằm trong [1, num_shards]")
    if num_build * 3 > 90:
        raise ValueError("num_build quá lớn (>30): vượt giới hạn file mở đồng thời của DuckDB khi ghi PARTITION_BY")
    if out_dir.exists() and any(out_dir.iterdir()):
        if not overwrite:
            raise FileExistsError(f"{out_dir} đã có dữ liệu; dùng overwrite=True để build lại")
        shutil.rmtree(out_dir)
    work = out_dir.with_name(out_dir.name + ".building")
    work.mkdir(parents=True, exist_ok=True)

    cats = categories or list_categories(silver_dir)
    if not cats:
        raise FileNotFoundError(f"Không tìm thấy category nào trong {silver_dir}")

    per_category: dict[str, int] = {}
    con = connect_duckdb(duckdb_cfg)
    try:
        for cat in cats:
            slug = _slug(cat)
            marker = work / f".done_{slug}.json"
            if marker.exists():
                per_category[cat] = json.loads(marker.read_text(encoding="utf-8"))["rows"]
                continue
            glob = category_glob(silver_dir, cat)
            tmp = work / f"_tmp_{slug}"
            shutil.rmtree(tmp, ignore_errors=True)
            _build_one_category(con, glob, cat, tmp, num_shards=num_shards, num_build=num_build,
                                min_chars=min_chars, seed=seed, fields=fields, split=split)
            rows = _relocate(tmp, work, slug)
            marker.write_text(json.dumps({"category": cat, "rows": rows}), encoding="utf-8")
            per_category[cat] = rows
    finally:
        con.close()

    shards: dict[str, dict[str, int]] = {}
    for f in work.glob("shard_id=*/split=*/*.parquet"):
        sid = f.parent.parent.name.split("=", 1)[1]
        spl = f.parent.name.split("=", 1)[1]
        shards.setdefault(sid, {}).setdefault(spl, 0)
        shards[sid][spl] += pq.ParquetFile(f).metadata.num_rows
    manifest = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "duckdb_version": duckdb.__version__,
        "params": {"num_shards": num_shards, "num_build": num_build, "min_chars": min_chars, "seed": seed,
                   "fields": list(fields), "split": list(split)},
        "rows_per_category": per_category,
        "rows_total": int(sum(per_category.values())),
        "shards": {k: shards[k] for k in sorted(shards, key=int)},
    }
    (work / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    for m in work.glob(".done_*.json"):
        m.unlink()
    work.rename(out_dir)
    return manifest
