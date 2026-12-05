from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path

import duckdb
import pandas as pd

from pipeline.gold.product_dimension import build_dim_product_by_category


def _write_silver_parts(directory: Path) -> list[Path]:
    directory.mkdir(parents=True)
    rows = pd.DataFrame(
        {
            "review_id": ["R1", "R2", "R3", "R4", "R5", "R6", "R7"],
            "product_id": ["P1", "P1", "P2", "P2", "P3", "P4", None],
            "product_title": [
                "Old Product Charger",
                "New Product Charger",
                "Title A Cable",
                "Title B Cable",
                None,
                "",
                None,
            ],
            "review_date": [
                date(2020, 1, 1),
                date(2020, 1, 2),
                date(2020, 2, 1),
                date(2020, 2, 1),
                date(2020, 3, 1),
                date(2020, 3, 2),
                date(2020, 3, 3),
            ],
        }
    )
    paths = [
        directory / "part_00000.parquet",
        directory / "part_00001.parquet",
    ]
    rows.iloc[:4].to_parquet(paths[0], index=False)
    rows.iloc[4:].to_parquet(paths[1], index=False)
    return paths


def _content_hash(connection: duckdb.DuckDBPyConnection, path: Path) -> str:
    rows = connection.execute(
        "SELECT * FROM read_parquet(?) ORDER BY product_id NULLS FIRST",
        [str(path)],
    ).fetchall()
    canonical = json.dumps(rows, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def test_dim_product_uses_latest_review_date_and_is_repeatable(tmp_path: Path) -> None:
    silver_dir = tmp_path / "silver" / "category=Electronics"
    _write_silver_parts(silver_dir)
    output = tmp_path / "gold" / "dim_product" / "category=Electronics" / "part_00000.parquet"
    connection = duckdb.connect(":memory:")
    try:
        expected_count = connection.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT DISTINCT product_id
                FROM read_parquet(?, hive_partitioning = false, union_by_name = true)
            )
            """,
            [str(silver_dir / "*.parquet")],
        ).fetchone()[0]

        first_count = build_dim_product_by_category(
            connection,
            silver_dir / "*.parquet",
            "Electronics",
            output,
            batch_size=2,
        )
        first_hash = _content_hash(connection, output)

        second_count = build_dim_product_by_category(
            connection,
            silver_dir / "*.parquet",
            "Electronics",
            output,
            batch_size=2,
        )
        second_hash = _content_hash(connection, output)
        products = connection.execute(
            "SELECT * FROM read_parquet(?) ORDER BY product_id NULLS FIRST",
            [str(output)],
        ).fetchall()
    finally:
        connection.close()

    assert first_count == second_count == expected_count == 5
    assert first_hash == second_hash
    by_id = {row[0]: row for row in products}
    assert by_id["P1"][2] == "New Product Charger"
    assert by_id["P1"][5] == 2
    assert by_id["P2"][2] == "Title B Cable"
    assert by_id["P3"][3:5] == ("P3", "fallback")
    assert by_id["P4"][3:5] == ("P4", "fallback")
    assert by_id[None][3:5] == ("Unknown product", "fallback")
    assert all(row[1] == "Electronics" for row in products)
    assert all(row[3] and len(row[3]) <= 50 for row in products)
