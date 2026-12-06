"""Gold product dimension generation from Silver Parquet parts."""

from __future__ import annotations

import argparse
import logging
import os
import re
import time
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from configs.settings import GOLD_DATA_PATH, METADATA_PATH, SILVER_DATA_PATH
from pipeline.gold.config import (
    DUCKDB_MAX_TEMP_SIZE,
    DUCKDB_TEMP_DIR,
    GOLD_DIM_DUCKDB_MEMORY_LIMIT,
    GOLD_DIM_DUCKDB_THREADS,
)
from pipeline.gold.product_name import short_name_with_rule

logger = logging.getLogger("gold_pipeline.product_dimension")
_MEMORY_SIZE_RE = re.compile(
    r"\d+(?:B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)", re.IGNORECASE
)

_DIM_SCHEMA = pa.schema(
    [
        pa.field("product_id", pa.string()),
        pa.field("category", pa.string()),
        pa.field("product_title", pa.string()),
        pa.field("short_name", pa.string()),
        pa.field("name_rule", pa.string()),
        pa.field("review_count", pa.int64()),
    ]
)


def build_dim_product_by_category(
    con: duckdb.DuckDBPyConnection,
    silver_path_pattern: str | Path,
    category_name: str,
    output_parquet_path: str | Path,
    max_len: int = 50,
    batch_size: int = 50_000,
) -> int:
    """Write one deterministic dim_product Parquet part for a Silver category."""
    if batch_size < 1:
        raise ValueError("batch_size must be at least 1")
    if max_len < 1:
        raise ValueError("max_len must be at least 1")

    output_path = Path(output_parquet_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = output_path.with_name(f"{output_path.name}.tmp")
    temp_path.unlink(missing_ok=True)

    columns = {
        row[0].lower()
        for row in con.execute(
            """
            DESCRIBE SELECT * FROM read_parquet(
                ?, hive_partitioning = false, union_by_name = true
            )
            """,
            [str(silver_path_pattern)],
        ).fetchall()
    }
    latest_order = (
        "TRY_CAST(ingest_time AS TIMESTAMP) DESC NULLS LAST"
        if "ingest_time" in columns
        else "TRY_CAST(review_date AS TIMESTAMP) DESC NULLS LAST"
    )
    query = f"""
        SELECT
            product_id,
            FIRST(
                product_title
                ORDER BY {latest_order},
                         product_title DESC NULLS LAST,
                         review_id DESC NULLS LAST
            ) AS product_title,
            COUNT(*) AS review_count
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true)
        GROUP BY product_id
        ORDER BY product_id NULLS FIRST
    """

    row_count = 0
    try:
        result = con.execute(query, [str(silver_path_pattern)])
        with pq.ParquetWriter(temp_path, _DIM_SCHEMA, compression="zstd") as writer:
            while rows := result.fetchmany(batch_size):
                records = []
                for product_id, title, review_count in rows:
                    product_id_text = (
                        None if product_id is None else str(product_id)
                    )
                    title_text = None if title is None else str(title)
                    name, rule = short_name_with_rule(
                        title_text,
                        product_id=product_id_text,
                        max_len=max_len,
                    )
                    records.append(
                        {
                            "product_id": product_id_text,
                            "category": category_name,
                            "product_title": title_text,
                            "short_name": name,
                            "name_rule": rule,
                            "review_count": int(review_count),
                        }
                    )
                writer.write_table(
                    pa.Table.from_pylist(records, schema=_DIM_SCHEMA)
                )
                row_count += len(records)

        os.replace(temp_path, output_path)
    finally:
        temp_path.unlink(missing_ok=True)
    return row_count


def _dim_execution_config() -> tuple[str, int, str, Path]:
    memory_limit = GOLD_DIM_DUCKDB_MEMORY_LIMIT
    threads = GOLD_DIM_DUCKDB_THREADS
    max_temp_size = DUCKDB_MAX_TEMP_SIZE
    if not _MEMORY_SIZE_RE.fullmatch(memory_limit):
        raise ValueError("GOLD_DIM_DUCKDB_MEMORY_LIMIT must be a DuckDB memory size")
    if not _MEMORY_SIZE_RE.fullmatch(max_temp_size):
        raise ValueError("DUCKDB_MAX_TEMP_SIZE must be a DuckDB memory size")
    if not 1 <= threads <= 4:
        raise ValueError("GOLD_DIM_DUCKDB_THREADS must be between 1 and 4")
    temp_dir = Path(
        os.getenv("GOLD_DIM_DUCKDB_TEMP_DIR", str(DUCKDB_TEMP_DIR or METADATA_PATH))
    )
    temp_dir.mkdir(parents=True, exist_ok=True)
    return memory_limit, threads, max_temp_size, temp_dir


def _dimension_connection(
    memory_limit: str,
    threads: int,
    max_temp_size: str,
    temp_dir: Path,
) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(database=":memory:")
    con.execute(f"SET memory_limit = '{memory_limit}'")
    con.execute(f"SET threads = {threads}")
    con.execute(f"SET max_temp_directory_size = '{max_temp_size}'")
    escaped_temp_dir = str(temp_dir).replace("'", "''")
    con.execute(f"SET temp_directory = '{escaped_temp_dir}'")
    con.execute("SET preserve_insertion_order = false")
    return con


def build_dim_product_for_category(
    silver_path_pattern: str | Path,
    category_name: str,
    output_parquet_path: str | Path,
    batch_size: int = 50_000,
) -> int:
    """Build one category dimension in an isolated, resource-limited connection."""
    config = _dim_execution_config()
    con = _dimension_connection(*config)
    try:
        return build_dim_product_by_category(
            con,
            silver_path_pattern,
            category_name,
            output_parquet_path,
            batch_size=batch_size,
        )
    finally:
        con.close()


def run_dim_product_pipeline(
    category: str | None = None,
    silver_root: str | Path = SILVER_DATA_PATH,
    gold_root: str | Path = GOLD_DATA_PATH,
    batch_size: int = 50_000,
) -> list[dict[str, int | str | float]]:
    """Generate dim_product for all Silver categories, one DuckDB connection at a time."""
    silver_root = Path(silver_root)
    gold_root = Path(gold_root)
    category_dirs = sorted(
        path
        for path in silver_root.glob("category=*")
        if path.is_dir()
        and (category is None or path.name.removeprefix("category=") == category)
    )
    if category is not None and not category_dirs:
        raise FileNotFoundError(f"Silver category not found: {category}")
    if not category_dirs:
        raise FileNotFoundError(f"No Silver category partitions found: {silver_root}")

    config = _dim_execution_config()

    results: list[dict[str, int | str | float]] = []
    for category_dir in category_dirs:
        category_name = category_dir.name.removeprefix("category=")
        output_path = (
            gold_root
            / "dim_product"
            / f"category={category_name}"
            / "part_00000.parquet"
        )
        start = time.perf_counter()
        con = _dimension_connection(*config)
        try:
            rows = build_dim_product_by_category(
                con,
                category_dir / "*.parquet",
                category_name,
                output_path,
                batch_size=batch_size,
            )
        finally:
            con.close()

        elapsed = time.perf_counter() - start
        result: dict[str, int | str | float] = {
            "category": category_name,
            "products": rows,
            "seconds": round(elapsed, 2),
        }
        results.append(result)
        logger.info(
            "[%s] dim_product: %s products in %.2fs",
            category_name,
            f"{rows:,}",
            elapsed,
        )
    return results


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Build Gold dim_product from Silver")
    parser.add_argument("--category", type=str, default=None)
    parser.add_argument("--batch-size", type=int, default=50_000)
    args = parser.parse_args()
    run_dim_product_pipeline(category=args.category, batch_size=args.batch_size)


if __name__ == "__main__":
    main()
