from __future__ import annotations

import hashlib
import json
from pathlib import Path

import duckdb

from pipeline.gold.analytical_marts import build_dashboard_marts


def _write_parquet(
    connection: duckdb.DuckDBPyConnection,
    table_name: str,
    schema: str,
    rows: list[tuple[object, ...]],
    path: Path,
) -> None:
    connection.execute(f"CREATE TABLE {table_name} ({schema})")
    placeholders = ", ".join("?" for _ in rows[0])
    connection.executemany(f"INSERT INTO {table_name} VALUES ({placeholders})", rows)
    safe_path = str(path).replace("'", "''")
    connection.execute(f"COPY {table_name} TO '{safe_path}' (FORMAT PARQUET)")


def _canonical_hash(path: Path) -> str:
    connection = duckdb.connect(":memory:")
    try:
        result = connection.execute(
            "SELECT * FROM read_parquet(?) ORDER BY ALL", [str(path)]
        )
        columns = [column[0] for column in result.description]
        rows = [dict(zip(columns, row)) for row in result.fetchall()]
        canonical = json.dumps(rows, sort_keys=True, default=str).encode()
        return hashlib.sha256(canonical).hexdigest()
    finally:
        connection.close()


def _make_fixture(root: Path) -> tuple[Path, Path]:
    silver_category = root / "silver" / "category=Tiny"
    dimension_category = root / "gold" / "dim_product" / "category=Tiny"
    silver_category.mkdir(parents=True)
    dimension_category.mkdir(parents=True)

    connection = duckdb.connect(":memory:")
    try:
        _write_parquet(
            connection,
            "silver_rows",
            """
            review_id VARCHAR, product_id VARCHAR, product_title VARCHAR,
            review_date DATE, star_rating INTEGER, helpful_votes INTEGER,
            total_votes INTEGER, verified_purchase BOOLEAN, vine BOOLEAN,
            review_headline VARCHAR, review_body VARCHAR
            """,
            [
                ("R1", "P1", "Source title 1", "2024-01-05", 5, 2, 3, True, False, "Helpful", "The quick brown fox 123 charger"),
                ("R2", "P1", "Source title 2", "2024-01-07", 3, 1, 2, False, False, "Useful", "quick charger and cable"),
            ],
            silver_category / "part_00000.parquet",
        )
        _write_parquet(
            connection,
            "silver_rows_2",
            """
            review_id VARCHAR, product_id VARCHAR, product_title VARCHAR,
            review_date DATE, star_rating INTEGER, helpful_votes INTEGER,
            total_votes INTEGER, verified_purchase BOOLEAN, vine BOOLEAN,
            review_headline VARCHAR, review_body VARCHAR
            """,
            [
                ("R3", "P1", "Source title 3", "2024-02-02", 1, 0, 0, True, True, "Low", "cable 10000 battery"),
                ("R4", "P2", "Source title 4", "2024-02-10", 4, None, 2, False, True, "Cable", None),
            ],
            silver_category / "part_00001.parquet",
        )
        _write_parquet(
            connection,
            "dimension",
            """
            product_id VARCHAR, category VARCHAR, product_title VARCHAR,
            short_name VARCHAR, name_rule VARCHAR, review_count BIGINT
            """,
            [
                ("P1", "Tiny", "Latest title 1", "Charger", "cut", 3),
                ("P2", "Tiny", "Latest title 2", "Cable", "cut", 1),
            ],
            dimension_category / "part_00000.parquet",
        )
    finally:
        connection.close()
    return root / "silver", root / "gold"


def test_analytical_marts_are_correct_and_repeatable(tmp_path: Path) -> None:
    silver_root, gold_root = _make_fixture(tmp_path)
    temp_dir = tmp_path / "duckdb-temp"

    result = build_dashboard_marts(
        silver_root=silver_root,
        gold_root=gold_root,
        feedback_limit=2,
        memory_limit="512MiB",
        threads=1,
        temp_dir=temp_dir,
        with_review_text_terms=True,
        with_review_detail=True,
    )
    assert result == [
        {"category": "Tiny", "reviews": 4, "products": 2, "rows": 4, "buckets": 1}
    ]

    marts_dir = gold_root / "marts"
    connection = duckdb.connect(":memory:")
    try:
        monthly = connection.execute(
            """
            SELECT product_id, year, month, review_count, star1, star3, star4, star5
            FROM read_parquet(?)
            ORDER BY product_id, year, month
            """,
            [str(marts_dir / "mart_product_monthly" / "category=Tiny" / "part*.parquet")],
        ).fetchall()
        assert monthly == [
            ("P1", 2024, 1, 2, 0, 1, 0, 1),
            ("P1", 2024, 2, 1, 1, 0, 0, 0),
            ("P2", 2024, 2, 1, 0, 0, 1, 0),
        ]
        summary = connection.execute(
            """
            SELECT product_id, product_title, short_name, review_count, star1,
                   star3, star4, star5, first_review_date::VARCHAR,
                   last_review_date::VARCHAR
            FROM read_parquet(?)
            ORDER BY product_id
            """,
            [str(marts_dir / "mart_product_summary" / "category=Tiny" / "part*.parquet")],
        ).fetchall()
        assert summary == [
            ("P1", "Latest title 1", "Charger", 3, 1, 1, 0, 1, "2024-01-05", "2024-02-02"),
            ("P2", "Latest title 2", "Cable", 1, 0, 0, 1, 0, "2024-02-10", "2024-02-10"),
        ]
        helpfulness = connection.execute(
            """
            SELECT helpful_votes_sum, total_votes_sum
            FROM read_parquet(?)
            WHERE metric = 'helpfulness_rate'
            """,
            [str(marts_dir / "mart_review_quality" / "category=Tiny" / "part*.parquet")],
        ).fetchall()
        assert sum(row[0] or 0 for row in helpfulness) == 3
        assert sum(row[1] or 0 for row in helpfulness) == 7
        feedback = connection.execute(
            """
            SELECT product_id, review_id
            FROM read_parquet(?)
            ORDER BY product_id, helpful_votes DESC NULLS LAST, review_id
            """,
            [str(marts_dir / "mart_product_feedback" / "category=Tiny" / "part*.parquet")],
        ).fetchall()
        assert feedback == [("P1", "R1"), ("P1", "R2"), ("P2", "R4")]
        proxy = connection.execute(
            """
            SELECT sentiment, SUM(review_count)
            FROM read_parquet(?)
            GROUP BY sentiment
            ORDER BY sentiment
            """,
            [str(marts_dir / "mart_rating_proxy" / "category=Tiny" / "part*.parquet")],
        ).fetchall()
        assert proxy == [("negative", 1), ("neutral", 1), ("positive", 2)]
        counts = connection.execute(
            """
            SELECT
                (SELECT review_count FROM read_parquet(?)) AS overview_rows,
                (SELECT SUM(review_count) FROM read_parquet(?)) AS monthly_rows,
                (SELECT SUM(review_count) FROM read_parquet(?)) AS category_rows,
                (SELECT SUM(review_count) FROM read_parquet(?)) AS proxy_rows,
                (SELECT COUNT(*) FROM read_parquet(?)) AS detail_rows
            """,
            [
                str(marts_dir / "mart_overview.parquet"),
                str(marts_dir / "mart_product_monthly" / "category=Tiny" / "part*.parquet"),
                str(marts_dir / "mart_category_analytics" / "category=Tiny" / "part*.parquet"),
                str(marts_dir / "mart_rating_proxy" / "category=Tiny" / "part*.parquet"),
                str(marts_dir / "mart_review_detail" / "category=Tiny" / "part*.parquet"),
            ],
        ).fetchone()
        assert counts == (4, 4, 4, 4, 4)
        terms = connection.execute(
            """
            SELECT word, weight
            FROM read_parquet(?)
            ORDER BY weight DESC, word
            """,
            [str(marts_dir / "mart_word_cloud" / "category=Tiny" / "part*.parquet")],
        ).fetchall()
        assert terms[:3] == [("cable", 2), ("charger", 2), ("quick", 2)]
        assert "the" not in {word for word, _weight in terms}
        assert all(not word.isdigit() for word, _weight in terms)
        name_cloud = connection.execute(
            """
            SELECT short_name, review_count, product_count
            FROM read_parquet(?)
            ORDER BY review_count DESC, short_name
            """,
            [str(marts_dir / "mart_product_names" / "category=Tiny" / "part*.parquet")],
        ).fetchall()
        assert name_cloud == [("Charger", 3, 1), ("Cable", 1, 1)]
        name_tokens = connection.execute(
            """
            SELECT token, weight
            FROM read_parquet(?)
            ORDER BY weight DESC, token
            """,
            [str(marts_dir / "mart_product_name_terms" / "category=Tiny" / "part*.parquet")],
        ).fetchall()
        assert name_tokens == [("charger", 3), ("cable", 1)]
        details = connection.execute(
            """
            SELECT review_id, short_name, review_body
            FROM read_parquet(?)
            WHERE review_id = 'R1'
            """,
            [str(marts_dir / "mart_review_detail" / "category=Tiny" / "part*.parquet")],
        ).fetchone()
        assert details == ("R1", "Charger", "The quick brown fox 123 charger")
        cloud_schema = connection.execute(
            "DESCRIBE SELECT * FROM read_parquet(?)",
            [str(marts_dir / "mart_word_cloud" / "category=Tiny" / "part*.parquet")],
        ).fetchall()
        assert "review_body" not in {column[0] for column in cloud_schema}
    finally:
        connection.close()

    before = {
        path.relative_to(marts_dir): _canonical_hash(path)
        for path in sorted(marts_dir.rglob("*.parquet"))
    }
    build_dashboard_marts(
        silver_root=silver_root,
        gold_root=gold_root,
        feedback_limit=2,
        memory_limit="512MiB",
        threads=1,
        temp_dir=temp_dir,
        with_review_text_terms=True,
        with_review_detail=True,
    )
    after = {
        path.relative_to(marts_dir): _canonical_hash(path)
        for path in sorted(marts_dir.rglob("*.parquet"))
    }
    assert after == before
    assert not list(marts_dir.rglob("*.parquet.tmp"))


def test_review_text_and_detail_marts_are_disabled_by_default(tmp_path: Path) -> None:
    silver_root, gold_root = _make_fixture(tmp_path)
    build_dashboard_marts(
        silver_root=silver_root,
        gold_root=gold_root,
        memory_limit="512MiB",
        threads=1,
        max_temp_size="2GB",
        temp_dir=tmp_path / "duckdb-temp",
    )

    marts_dir = gold_root / "marts"
    assert not list((marts_dir / "mart_word_cloud").rglob("part*.parquet"))
    assert not list((marts_dir / "mart_review_detail").rglob("part*.parquet"))
    assert (marts_dir / "mart_product_names" / "category=Tiny" / "part_00000.parquet").is_file()
    assert (marts_dir / "mart_product_name_terms" / "category=Tiny" / "part_00000.parquet").is_file()


def test_hash_bucketed_marts_match_single_bucket_content(
    tmp_path: Path,
    monkeypatch,
) -> None:
    import pipeline.gold.analytical_marts as marts

    silver_single, gold_single = _make_fixture(tmp_path / "single")
    single_result = build_dashboard_marts(
        silver_root=silver_single,
        gold_root=gold_single,
        memory_limit="512MiB",
        threads=1,
        max_temp_size="2GB",
        temp_dir=tmp_path / "single-temp",
    )

    silver_bucketed, gold_bucketed = _make_fixture(tmp_path / "bucketed")
    monkeypatch.setattr(marts, "_BUCKET_TARGET_ROWS", 2)
    bucketed_result = build_dashboard_marts(
        silver_root=silver_bucketed,
        gold_root=gold_bucketed,
        memory_limit="512MiB",
        threads=1,
        max_temp_size="2GB",
        temp_dir=tmp_path / "bucketed-temp",
    )
    assert single_result[0]["buckets"] == 1
    assert bucketed_result[0]["buckets"] == 2
    assert bucketed_result[0]["reviews"] == 4

    mart_names = (
        "mart_product_monthly",
        "mart_product_summary",
        "mart_category_analytics",
        "mart_review_quality",
        "mart_rating_proxy",
        "mart_product_feedback",
        "mart_product_names",
        "mart_product_name_terms",
    )
    for mart_name in mart_names:
        single_path = gold_single / "marts" / mart_name / "category=Tiny" / "part*.parquet"
        bucketed_path = gold_bucketed / "marts" / mart_name / "category=Tiny" / "part*.parquet"
        assert _canonical_hash(single_path) == _canonical_hash(bucketed_path)
