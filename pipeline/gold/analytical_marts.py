## pipeline/gold/analytical_marts.py
"""Build deterministic, query-ready analytical marts from Silver Parquet."""

from __future__ import annotations

import argparse
import os
import re
import tempfile
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from configs.settings import GOLD_DATA_PATH, METADATA_PATH, SILVER_DATA_PATH
from pipeline.gold.config import (
    DUCKDB_MAX_TEMP_SIZE,
    GOLD_MART_DUCKDB_MEMORY_LIMIT,
    GOLD_MART_DUCKDB_THREADS,
    GOLD_PRODUCT_NAME_CLOUD_TOP_K,
    WORD_CLOUD_TOP_K,
)

_BUCKET_TARGET_ROWS = 1_000_000
# Khi cần review_body (word cloud / review detail) dùng bucket nhỏ hơn để giảm RAM.
_BUCKET_TARGET_ROWS_TEXT = 500_000
_OPTIONAL_MART_MARKER = ".enabled"

_MEMORY_SIZE_RE = re.compile(r"\d+(?:B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)", re.IGNORECASE)
ENGLISH_STOP_WORDS = frozenset("""
    a about above after again against all am an and any are arent as at be because
    been before being below between both but by can cannot could couldnt did didnt
    do does doesnt doing dont down during each few for from further had hadnt has
    hasnt have havent having he hed hell hes her here heres hers herself him
    himself his how hows i id ill im ive if in into is isnt it its itself just
    lets me more most mustnt my myself no nor not of off on once only or other
    ought our ours ourselves out over own same shant she shed shell shes should
    shouldnt so some such than that thats the their theirs them themselves then
    there theres these they theyd theyll theyre theyve this those through to too
    under until up very was wasnt we wed well were weve were werent what whats
    when whens where wheres which while who whos whom why whys with wont would
    wouldnt you youd youll youre youve your yours yourself yourselves
    """.split())
# Rác thường gặp trong review Amazon (thẻ HTML, entity, URL).
_REVIEW_NOISE_WORDS = frozenset(
    {"br", "quot", "amp", "nbsp", "href", "http", "https", "www", "com"}
)


def _quote_path(path: Path) -> str:
    return str(path).replace("'", "''")


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _connection(
    memory_limit: str,
    threads: int,
    max_temp_size: str,
    temp_dir: Path,
) -> duckdb.DuckDBPyConnection:
    if not _MEMORY_SIZE_RE.fullmatch(memory_limit):
        raise ValueError("memory_limit must be a DuckDB memory size")
    if not _MEMORY_SIZE_RE.fullmatch(max_temp_size):
        raise ValueError("max_temp_size must be a DuckDB memory size")
    if not 1 <= threads <= 4:
        raise ValueError("threads must be between 1 and 4")
    temp_dir.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(database=":memory:")
    safe_temp_dir = _quote_path(temp_dir)
    con.execute(f"SET memory_limit = '{memory_limit}'")
    con.execute(f"SET threads = {threads}")
    con.execute(f"SET max_temp_directory_size = '{max_temp_size}'")
    con.execute(f"SET temp_directory = '{safe_temp_dir}'")
    con.execute("SET preserve_insertion_order = false")
    return con


def _write_query(
    con: duckdb.DuckDBPyConnection,
    query: str,
    output_path: Path,
    parameters: list[object] | None = None,
) -> tuple[Path, Path]:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = output_path.with_name(f"{output_path.name}.tmp")
    temp_path.unlink(missing_ok=True)
    con.execute(
        f"COPY ({query}) TO '{_quote_path(temp_path)}' "
        "(FORMAT PARQUET, COMPRESSION 'zstd')",
        parameters or [],
    )
    return temp_path, output_path


def _commit_outputs(outputs: list[tuple[Path, Path]]) -> None:
    for temp_path, output_path in outputs:
        os.replace(temp_path, output_path)


def _category_paths(
    silver_root: Path,
    gold_root: Path,
    category_filter: str | None = None,
) -> list[tuple[str, Path, Path]]:
    categories: list[tuple[str, Path, Path]] = []
    for silver_category in sorted(silver_root.glob("category=*")):
        if not silver_category.is_dir() or not list(silver_category.glob("*.parquet")):
            continue
        category = silver_category.name.removeprefix("category=")
        if category_filter is not None and category != category_filter:
            continue
        dimension = gold_root / "dim_product" / f"category={category}"
        if not list(dimension.glob("part*.parquet")):
            raise FileNotFoundError(
                f"Gold dim_product is missing for category {category}: {dimension}"
            )
        categories.append((category, silver_category, dimension))
    if not categories:
        raise FileNotFoundError(
            f"No Silver category Parquet parts found in {silver_root}"
        )
    return categories


def _row_count(parquet_files: list[Path]) -> int:
    return sum(pq.ParquetFile(path).metadata.num_rows for path in parquet_files)


def _bucket_count(row_count: int, target: int = _BUCKET_TARGET_ROWS) -> int:
    required = max(1, (row_count + target - 1) // target)
    buckets = 1
    while buckets < required:
        buckets *= 2
    return buckets


def _stage_bucketed_source(
    category: str,
    silver_pattern: Path,
    stage_dir: Path,
    bucket_count: int,
    memory_limit: str,
    threads: int,
    max_temp_size: str,
    temp_dir: Path,
    include_review_text: bool,
) -> None:
    columns = [
        "TRY_CAST(review_id AS VARCHAR) AS review_id",
        "TRY_CAST(product_id AS VARCHAR) AS product_id",
        "TRY_CAST(review_date AS DATE) AS review_date",
        "TRY_CAST(star_rating AS INTEGER) AS star_rating",
        "TRY_CAST(helpful_votes AS BIGINT) AS helpful_votes",
        "TRY_CAST(total_votes AS BIGINT) AS total_votes",
        "COALESCE(TRY_CAST(verified_purchase AS BOOLEAN), false) AS verified_purchase",
        "COALESCE(TRY_CAST(vine AS BOOLEAN), false) AS vine",
        "TRY_CAST(review_headline AS VARCHAR) AS review_headline",
    ]
    if include_review_text:
        columns.append("TRY_CAST(review_body AS VARCHAR) AS review_body")
    columns.extend(
        [
            f"{_sql_string(category)}::VARCHAR AS category",
            f"(HASH(product_id) % {bucket_count})::INTEGER AS bucket",
        ]
    )
    con = _connection(memory_limit, threads, max_temp_size, temp_dir)
    try:
        # Giảm buffer mỗi partition khi ghi PARTITION_BY (bản DuckDB cũ có thể không có).
        try:
            con.execute("SET partitioned_write_flush_threshold = 25000")
        except duckdb.Error:
            pass
        stage_dir.mkdir(parents=True, exist_ok=True)
        query = f"""
            SELECT {", ".join(columns)}
            FROM read_parquet(
                ?, hive_partitioning = false, union_by_name = true
            )
        """
        con.execute(
            f"COPY ({query}) TO '{_quote_path(stage_dir)}' "
            "(FORMAT PARQUET, COMPRESSION 'zstd', PARTITION_BY (bucket))",
            [str(silver_pattern)],
        )
    finally:
        con.close()


def _write_optional_marker(mart_dir: Path, enabled: bool) -> None:
    marker = mart_dir / _OPTIONAL_MART_MARKER
    if enabled:
        marker.parent.mkdir(parents=True, exist_ok=True)
        temp_marker = marker.with_suffix(".tmp")
        temp_marker.write_text("enabled\n", encoding="ascii")
        os.replace(temp_marker, marker)
    else:
        marker.unlink(missing_ok=True)


def _build_category(
    category: str,
    silver_category: Path,
    dimension_dir: Path,
    marts_dir: Path,
    memory_limit: str,
    threads: int,
    max_temp_size: str,
    temp_dir: Path,
    feedback_limit: int,
    product_name_top_k: int,
    with_review_detail: bool,
    bucket_index: int,
    include_product_name_clouds: bool,
) -> dict[str, int | str]:
    silver_pattern = silver_category / "*.parquet"
    dimension_pattern = dimension_dir / "part*.parquet"
    con = _connection(memory_limit, threads, max_temp_size, temp_dir)
    outputs: list[tuple[Path, Path]] = []
    try:
        # Chỉ nạp phần dim_product thuộc bucket hiện tại (thay vì cả category).
        con.execute(
            """
            CREATE TEMP TABLE dim_b AS
            SELECT TRY_CAST(d.product_id AS VARCHAR) AS product_id,
                   d.product_title,
                   d.short_name
            FROM read_parquet(
                ?, hive_partitioning = false, union_by_name = true
            ) d
            WHERE d.category = ?
              AND TRY_CAST(d.product_id AS VARCHAR) IN (
                  SELECT DISTINCT TRY_CAST(product_id AS VARCHAR)
                  FROM read_parquet(
                      ?, hive_partitioning = false, union_by_name = true
                  )
              )
            """,
            [str(dimension_pattern), category, str(silver_pattern)],
        )
        con.execute(
            """
            CREATE TEMP TABLE mart_source AS
            SELECT
                ?::VARCHAR AS category,
                TRY_CAST(s.review_id AS VARCHAR) AS review_id,
                TRY_CAST(s.product_id AS VARCHAR) AS product_id,
                COALESCE(d.product_title, TRY_CAST(s.product_id AS VARCHAR))
                    AS product_title,
                COALESCE(d.short_name, TRY_CAST(s.product_id AS VARCHAR))
                    AS short_name,
                TRY_CAST(s.review_date AS DATE) AS review_date,
                TRY_CAST(s.star_rating AS INTEGER) AS star_rating,
                TRY_CAST(s.helpful_votes AS BIGINT) AS helpful_votes,
                TRY_CAST(s.total_votes AS BIGINT) AS total_votes,
                COALESCE(TRY_CAST(s.verified_purchase AS BOOLEAN), false)
                    AS verified_purchase,
                COALESCE(TRY_CAST(s.vine AS BOOLEAN), false) AS vine,
                TRY_CAST(s.review_headline AS VARCHAR) AS review_headline
            FROM read_parquet(?, hive_partitioning = false, union_by_name = true) s
            LEFT JOIN dim_b d
              ON TRY_CAST(s.product_id AS VARCHAR) = d.product_id
            """,
            [category, str(silver_pattern)],
        )

        review_detail_query = (
            """
            SELECT
                TRY_CAST(s.review_id AS VARCHAR) AS review_id,
                ?::VARCHAR AS category,
                TRY_CAST(s.product_id AS VARCHAR) AS product_id,
                COALESCE(d.product_title, TRY_CAST(s.product_id AS VARCHAR))
                    AS product_title,
                COALESCE(d.short_name, TRY_CAST(s.product_id AS VARCHAR))
                    AS short_name,
                TRY_CAST(s.review_date AS DATE) AS review_date,
                TRY_CAST(s.star_rating AS INTEGER) AS star_rating,
                TRY_CAST(s.review_headline AS VARCHAR) AS review_headline,
                TRY_CAST(s.review_body AS VARCHAR) AS review_body,
                COALESCE(TRY_CAST(s.verified_purchase AS BOOLEAN), false)
                    AS verified_purchase,
                COALESCE(TRY_CAST(s.vine AS BOOLEAN), false) AS vine,
                TRY_CAST(s.helpful_votes AS BIGINT) AS helpful_votes
            FROM read_parquet(?, hive_partitioning = false, union_by_name = true) s
            LEFT JOIN dim_b d
              ON TRY_CAST(s.product_id AS VARCHAR) = d.product_id
        """
            if with_review_detail
            else None
        )

        con.execute("""
            CREATE TEMP TABLE product_monthly AS
            SELECT
                category,
                product_id,
                product_title,
                short_name,
                YEAR(review_date)::INTEGER AS year,
                MONTH(review_date)::INTEGER AS month,
                COUNT(*)::BIGINT AS review_count,
                COUNT(star_rating)::BIGINT AS rating_count,
                COUNT(*) FILTER (WHERE star_rating = 1)::BIGINT AS star1,
                COUNT(*) FILTER (WHERE star_rating = 2)::BIGINT AS star2,
                COUNT(*) FILTER (WHERE star_rating = 3)::BIGINT AS star3,
                COUNT(*) FILTER (WHERE star_rating = 4)::BIGINT AS star4,
                COUNT(*) FILTER (WHERE star_rating = 5)::BIGINT AS star5,
                COUNT(*) FILTER (WHERE verified_purchase)::BIGINT AS verified_count,
                COUNT(*) FILTER (WHERE NOT verified_purchase)::BIGINT
                    AS unverified_count,
                COUNT(*) FILTER (WHERE vine)::BIGINT AS vine_count,
                COUNT(*) FILTER (WHERE NOT vine)::BIGINT AS non_vine_count,
                SUM(helpful_votes)::BIGINT AS helpful_votes_sum,
                SUM(total_votes)::BIGINT AS total_votes_sum,
                MIN(review_date) AS first_review_date,
                MAX(review_date) AS last_review_date
            FROM mart_source
            GROUP BY category, product_id, product_title, short_name, year, month
            """)
        con.execute("""
            CREATE TEMP TABLE product_summary AS
            SELECT
                category,
                product_id,
                product_title,
                short_name,
                SUM(review_count)::BIGINT AS review_count,
                SUM(rating_count)::BIGINT AS rating_count,
                SUM(star1)::BIGINT AS star1,
                SUM(star2)::BIGINT AS star2,
                SUM(star3)::BIGINT AS star3,
                SUM(star4)::BIGINT AS star4,
                SUM(star5)::BIGINT AS star5,
                SUM(verified_count)::BIGINT AS verified_count,
                SUM(unverified_count)::BIGINT AS unverified_count,
                SUM(vine_count)::BIGINT AS vine_count,
                SUM(non_vine_count)::BIGINT AS non_vine_count,
                SUM(helpful_votes_sum)::BIGINT AS helpful_votes_sum,
                SUM(total_votes_sum)::BIGINT AS total_votes_sum,
                MIN(first_review_date) AS first_review_date,
                MAX(last_review_date) AS last_review_date
            FROM product_monthly
            GROUP BY category, product_id, product_title, short_name
            """)
        con.execute("""
            CREATE TEMP TABLE category_analytics AS
            SELECT
                category,
                year,
                month,
                SUM(review_count)::BIGINT AS review_count,
                SUM(rating_count)::BIGINT AS rating_count,
                SUM(star1)::BIGINT AS star1,
                SUM(star2)::BIGINT AS star2,
                SUM(star3)::BIGINT AS star3,
                SUM(star4)::BIGINT AS star4,
                SUM(star5)::BIGINT AS star5,
                SUM(verified_count)::BIGINT AS verified_count,
                SUM(unverified_count)::BIGINT AS unverified_count,
                SUM(vine_count)::BIGINT AS vine_count,
                SUM(non_vine_count)::BIGINT AS non_vine_count,
                SUM(helpful_votes_sum)::BIGINT AS helpful_votes_sum,
                SUM(total_votes_sum)::BIGINT AS total_votes_sum,
                MIN(first_review_date) AS first_review_date,
                MAX(last_review_date) AS last_review_date
            FROM product_monthly
            GROUP BY category, year, month
            """)
        con.execute("""
            CREATE TEMP TABLE rating_proxy AS
            SELECT
                category,
                product_id,
                review_date,
                YEAR(review_date)::INTEGER AS year,
                MONTH(review_date)::INTEGER AS month,
                star_rating,
                verified_purchase,
                vine,
                CASE
                    WHEN helpful_votes IS NULL THEN 'missing'
                    WHEN helpful_votes = 0 THEN '0'
                    WHEN helpful_votes = 1 THEN '1'
                    WHEN helpful_votes BETWEEN 2 AND 5 THEN '2-5'
                    WHEN helpful_votes BETWEEN 6 AND 10 THEN '6-10'
                    WHEN helpful_votes BETWEEN 11 AND 20 THEN '11-20'
                    ELSE '21+'
                END AS helpful_bucket,
                CASE
                    WHEN star_rating IN (4, 5) THEN 'positive'
                    WHEN star_rating = 3 THEN 'neutral'
                    WHEN star_rating IN (1, 2) THEN 'negative'
                    ELSE 'unrated'
                END AS sentiment,
                COUNT(*)::BIGINT AS review_count,
                SUM(helpful_votes)::BIGINT AS helpful_votes_sum,
                SUM(total_votes)::BIGINT AS total_votes_sum
            FROM mart_source
            GROUP BY
                category, product_id, review_date, year, month, helpful_bucket,
                star_rating, verified_purchase, vine
            """)
        con.execute("""
            CREATE TEMP TABLE review_quality AS
            SELECT
                category, year, month, 'helpful_histogram' AS metric,
                CASE
                    WHEN helpful_votes IS NULL THEN 'missing'
                    WHEN helpful_votes = 0 THEN '0'
                    WHEN helpful_votes = 1 THEN '1'
                    WHEN helpful_votes BETWEEN 2 AND 5 THEN '2-5'
                    WHEN helpful_votes BETWEEN 6 AND 10 THEN '6-10'
                    WHEN helpful_votes BETWEEN 11 AND 20 THEN '11-20'
                    ELSE '21+'
                END AS bucket,
                NULL::VARCHAR AS dimension,
                COUNT(*)::BIGINT AS review_count,
                COUNT(star_rating)::BIGINT AS rating_count,
                SUM(star_rating)::BIGINT AS rating_sum,
                SUM(helpful_votes)::BIGINT AS helpful_votes_sum,
                SUM(total_votes)::BIGINT AS total_votes_sum
            FROM (
                SELECT *,
                       YEAR(review_date)::INTEGER AS year,
                       MONTH(review_date)::INTEGER AS month
                FROM mart_source
            )
            GROUP BY category, year, month, bucket

            UNION ALL

            SELECT
                category, year, month, 'helpfulness_rate', NULL, 'all',
                COUNT(*)::BIGINT, COUNT(star_rating)::BIGINT,
                SUM(star_rating)::BIGINT, SUM(helpful_votes)::BIGINT,
                SUM(total_votes)::BIGINT
            FROM (
                SELECT *,
                       YEAR(review_date)::INTEGER AS year,
                       MONTH(review_date)::INTEGER AS month
                FROM mart_source
            )
            GROUP BY category, year, month

            UNION ALL

            SELECT
                category, year, month, 'verified_rating', NULL,
                CASE WHEN verified_purchase THEN 'verified' ELSE 'unverified' END,
                COUNT(*)::BIGINT, COUNT(star_rating)::BIGINT,
                SUM(star_rating)::BIGINT, SUM(helpful_votes)::BIGINT,
                SUM(total_votes)::BIGINT
            FROM (
                SELECT *,
                       YEAR(review_date)::INTEGER AS year,
                       MONTH(review_date)::INTEGER AS month
                FROM mart_source
            )
            GROUP BY category, year, month, verified_purchase

            UNION ALL

            SELECT
                category, year, month, 'vine_rating', NULL,
                CASE WHEN vine THEN 'vine' ELSE 'non_vine' END,
                COUNT(*)::BIGINT, COUNT(star_rating)::BIGINT,
                SUM(star_rating)::BIGINT, SUM(helpful_votes)::BIGINT,
                SUM(total_votes)::BIGINT
            FROM (
                SELECT *,
                       YEAR(review_date)::INTEGER AS year,
                       MONTH(review_date)::INTEGER AS month
                FROM mart_source
            )
            GROUP BY category, year, month, vine
            """)
        con.execute(f"""
            CREATE TEMP TABLE product_feedback AS
            SELECT category, product_id, review_id, review_date,
                   review_headline, star_rating, helpful_votes, total_votes,
               verified_purchase, vine
            FROM mart_source
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY category, product_id
                ORDER BY helpful_votes DESC NULLS LAST,
                         review_date DESC NULLS LAST,
                         review_id ASC NULLS LAST
            ) <= {feedback_limit}
            """)
        if include_product_name_clouds:
            con.execute(
                f"""
            CREATE TEMP TABLE product_name_cloud AS
            SELECT category, short_name,
                   SUM(review_count)::BIGINT AS review_count,
                   COUNT(*)::BIGINT AS product_count
            FROM read_parquet(
                ?, hive_partitioning = false, union_by_name = true
            )
            WHERE short_name IS NOT NULL AND TRIM(short_name) <> ''
            GROUP BY category, short_name
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY category
                ORDER BY SUM(review_count) DESC, short_name
            ) <= {product_name_top_k}
                """,
                [str(dimension_pattern)],
            )
            stop_words_sql = ", ".join(
                _sql_string(word) for word in sorted(ENGLISH_STOP_WORDS)
            )
            con.execute(
                f"""
            CREATE TEMP TABLE product_name_terms AS
            SELECT category, token,
                   SUM(review_count)::BIGINT AS weight
            FROM read_parquet(
                ?, hive_partitioning = false, union_by_name = true
            ) d,
            UNNEST(
                regexp_split_to_array(
                    LOWER(COALESCE(d.short_name, '')),
                    '[^a-z0-9]+'
                )
            ) AS words(token)
            WHERE LENGTH(token) >= 3
              AND token NOT IN ({stop_words_sql})
            GROUP BY category, token
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY category
                ORDER BY SUM(review_count) DESC, token
            ) <= {product_name_top_k}
                """,
                [str(dimension_pattern)],
            )
        tables = (
            (
                "mart_product_monthly",
                "product_monthly",
                "category, product_id, year NULLS FIRST, month NULLS FIRST",
            ),
            (
                "mart_product_summary",
                "product_summary",
                "category, review_count DESC, product_id",
            ),
            (
                "mart_category_analytics",
                "category_analytics",
                "category, year NULLS FIRST, month NULLS FIRST",
            ),
            (
                "mart_review_quality",
                "review_quality",
                "category, year NULLS FIRST, month NULLS FIRST, metric, bucket, dimension",
            ),
            (
                "mart_rating_proxy",
                "rating_proxy",
                "category, review_date NULLS LAST, product_id, star_rating, verified_purchase, vine, helpful_bucket",
            ),
            (
                "mart_product_feedback",
                "product_feedback",
                "category, product_id, helpful_votes DESC NULLS LAST, review_date DESC NULLS LAST, review_id",
            ),
        ) + (
            (
                (
                    "mart_product_names",
                    "product_name_cloud",
                    "category, review_count DESC, short_name",
                ),
                (
                    "mart_product_name_terms",
                    "product_name_terms",
                    "category, weight DESC, token",
                ),
            )
            if include_product_name_clouds
            else ()
        )
        for mart_name, table_name, order_by in tables:
            output_path = (
                marts_dir
                / mart_name
                / f"category={category}"
                / f"part_{bucket_index:05d}.parquet"
            )
            outputs.append(
                _write_query(
                    con,
                    f"SELECT * FROM {table_name} ORDER BY {order_by}",
                    output_path,
                )
            )
        if review_detail_query is not None:
            review_detail_path = (
                marts_dir
                / "mart_review_detail"
                / f"category={category}"
                / f"part_{bucket_index:05d}.parquet"
            )
            outputs.append(
                _write_query(
                    con,
                    review_detail_query
                    + " ORDER BY product_id, review_date DESC NULLS LAST, review_id",
                    review_detail_path,
                    [category, str(silver_pattern)],
                )
            )

        counts = {
            "reviews": int(
                con.execute(
                    "SELECT COALESCE(SUM(review_count), 0) FROM product_summary"
                ).fetchone()[0]
            ),
            "products": int(
                con.execute("SELECT COUNT(*) FROM product_summary").fetchone()[0]
            ),
        }
        _commit_outputs(outputs)
        _write_optional_marker(
            marts_dir / "mart_review_detail" / f"category={category}",
            with_review_detail,
        )
        if include_product_name_clouds:
            _write_optional_marker(
                marts_dir / "mart_product_names" / f"category={category}",
                True,
            )
            _write_optional_marker(
                marts_dir / "mart_product_name_terms" / f"category={category}",
                True,
            )
        return {"category": category, **counts}
    finally:
        for temp_path, _ in outputs:
            temp_path.unlink(missing_ok=True)
        con.close()


def _build_review_text_terms(
    category: str,
    source_stage: Path,
    bucket_count: int,
    marts_dir: Path,
    memory_limit: str,
    threads: int,
    max_temp_size: str,
    temp_dir: Path,
) -> None:
    stop_words_sql = ", ".join(
        _sql_string(word) for word in sorted(ENGLISH_STOP_WORDS | _REVIEW_NOISE_WORDS)
    )
    partial_dir = marts_dir / ".review_text_terms_partial" / f"category={category}"
    for bucket_index in range(bucket_count):
        bucket_dir = source_stage / f"bucket={bucket_index}"
        if not list(bucket_dir.glob("*.parquet")):
            continue
        con = _connection(memory_limit, threads, max_temp_size, temp_dir)
        try:
            partial_path = partial_dir / f"part_{bucket_index:05d}.parquet"
            output = _write_query(
                con,
                f"""
                SELECT token AS word, COUNT(*)::BIGINT AS weight
                FROM read_parquet(
                    '{_quote_path(bucket_dir / "*.parquet")}',
                    hive_partitioning = false,
                    union_by_name = true
                ) source,
                UNNEST(
                    regexp_split_to_array(
                        regexp_replace(
                            replace(
                                replace(
                                    LOWER(COALESCE(source.review_body, '')),
                                    '''', ''
                                ),
                                '’', ''
                            ),
                            '<[^>]*>', ' ', 'g'
                        ),
                        '[^a-z]+'
                    )
                ) AS words(token)
                WHERE LENGTH(token) BETWEEN 3 AND 20
                  AND token NOT IN ({stop_words_sql})
                GROUP BY token
                HAVING COUNT(*) >= 3
                ORDER BY token
                """,
                partial_path,
            )
            _commit_outputs([output])
        finally:
            con.close()


def _merge_review_text_terms(
    category: str,
    marts_dir: Path,
    memory_limit: str,
    threads: int,
    max_temp_size: str,
    temp_dir: Path,
    word_cloud_top_k: int,
) -> None:
    partials = (
        marts_dir
        / ".review_text_terms_partial"
        / f"category={category}"
        / "part*.parquet"
    )
    if not list(partials.parent.glob("part*.parquet")):
        raise FileNotFoundError(f"No review text-term partials found for {category}")
    con = _connection(memory_limit, threads, max_temp_size, temp_dir)
    output_path = (
        marts_dir / "mart_word_cloud" / f"category={category}" / "part_00000.parquet"
    )
    try:
        output = _write_query(
            con,
            f"""
            SELECT word, SUM(weight)::BIGINT AS weight
            FROM read_parquet(
                '{_quote_path(partials)}',
                hive_partitioning = false,
                union_by_name = true
            )
            GROUP BY word
            ORDER BY weight DESC, word
            LIMIT {word_cloud_top_k}
            """,
            output_path,
        )
        _commit_outputs([output])
        _write_optional_marker(output_path.parent, True)
    finally:
        con.close()


def _merge_bucket_aggregates(
    category: str,
    marts_dir: Path,
    memory_limit: str,
    threads: int,
    max_temp_size: str,
    temp_dir: Path,
) -> None:
    definitions = (
        (
            "mart_category_analytics",
            ("category", "year", "month"),
            (
                "review_count",
                "rating_count",
                "star1",
                "star2",
                "star3",
                "star4",
                "star5",
                "verified_count",
                "unverified_count",
                "vine_count",
                "non_vine_count",
                "helpful_votes_sum",
                "total_votes_sum",
            ),
            ("first_review_date", "last_review_date"),
        ),
        (
            "mart_review_quality",
            ("category", "year", "month", "metric", "bucket", "dimension"),
            (
                "review_count",
                "rating_count",
                "rating_sum",
                "helpful_votes_sum",
                "total_votes_sum",
            ),
            (),
        ),
    )
    con = _connection(memory_limit, threads, max_temp_size, temp_dir)
    try:
        for mart_name, group_columns, sum_columns, min_max_columns in definitions:
            category_dir = marts_dir / mart_name / f"category={category}"
            parts = sorted(category_dir.glob("part*.parquet"))
            if len(parts) <= 1:
                continue
            groups_sql = ", ".join(group_columns)
            selections = [groups_sql]
            selections.extend(
                f"SUM({column})::BIGINT AS {column}" for column in sum_columns
            )
            if min_max_columns:
                selections.extend(
                    (
                        f"MIN({min_max_columns[0]}) AS {min_max_columns[0]}",
                        f"MAX({min_max_columns[1]}) AS {min_max_columns[1]}",
                    )
                )
            final_path = category_dir / "part_00000.parquet"
            outputs = _write_query(
                con,
                f"""
                SELECT {", ".join(selections)}
                FROM read_parquet(
                    '{_quote_path(category_dir / "part*.parquet")}',
                    hive_partitioning = false,
                    union_by_name = true
                )
                GROUP BY {groups_sql}
                ORDER BY {groups_sql}
                """,
                final_path,
            )
            _commit_outputs([outputs])
            for stale_part in category_dir.glob("part*.parquet"):
                if stale_part != final_path:
                    stale_part.unlink()
    finally:
        con.close()


def _publish_category_stage(
    stage_marts: Path,
    gold_marts: Path,
    category: str,
) -> None:
    for mart_dir in stage_marts.iterdir():
        if not mart_dir.is_dir() or mart_dir.name.startswith("."):
            continue
        stage_category = mart_dir / f"category={category}"
        staged_parts = sorted(stage_category.glob("part*.parquet"))
        if not staged_parts:
            continue
        target_category = gold_marts / mart_dir.name / f"category={category}"
        target_category.mkdir(parents=True, exist_ok=True)
        for stale_part in target_category.glob("part*.parquet"):
            stale_part.unlink()
        for staged_part in staged_parts:
            os.replace(staged_part, target_category / staged_part.name)

    for mart_name in (
        "mart_word_cloud",
        "mart_review_detail",
        "mart_product_names",
        "mart_product_name_terms",
    ):
        staged_marker = (
            stage_marts / mart_name / f"category={category}" / _OPTIONAL_MART_MARKER
        )
        target_dir = gold_marts / mart_name / f"category={category}"
        target_marker = target_dir / _OPTIONAL_MART_MARKER
        # Không xóa marker cũ khi lần chạy này không build mart tùy chọn,
        # để chạy lại pipeline không cờ không làm mất word cloud/review detail.
        if staged_marker.is_file():
            target_dir.mkdir(parents=True, exist_ok=True)
            os.replace(staged_marker, target_marker)


def _build_overview(
    gold_root: Path,
    memory_limit: str,
    threads: int,
    max_temp_size: str,
    temp_dir: Path,
) -> None:
    marts_dir = gold_root / "marts"
    product_parts = marts_dir / "mart_product_summary" / "category=*" / "part*.parquet"
    con = _connection(memory_limit, threads, max_temp_size, temp_dir)
    outputs: list[tuple[Path, Path]] = []
    try:
        output_path = marts_dir / "mart_overview.parquet"
        outputs.append(
            _write_query(
                con,
                f"""
                SELECT
                    COUNT(*)::BIGINT AS product_count,
                    COUNT(DISTINCT category)::BIGINT AS category_count,
                    SUM(review_count)::BIGINT AS review_count,
                    SUM(rating_count)::BIGINT AS rating_count,
                    SUM(star1)::BIGINT AS star1,
                    SUM(star2)::BIGINT AS star2,
                    SUM(star3)::BIGINT AS star3,
                    SUM(star4)::BIGINT AS star4,
                    SUM(star5)::BIGINT AS star5,
                    SUM(verified_count)::BIGINT AS verified_count,
                    SUM(unverified_count)::BIGINT AS unverified_count,
                    SUM(vine_count)::BIGINT AS vine_count,
                    SUM(non_vine_count)::BIGINT AS non_vine_count
                FROM read_parquet(
                    '{_quote_path(product_parts)}',
                    hive_partitioning = false,
                    union_by_name = true
                )
                """,
                output_path,
            )
        )
        _commit_outputs(outputs)
    finally:
        for temp_path, _ in outputs:
            temp_path.unlink(missing_ok=True)
        con.close()


def build_dashboard_marts(
    silver_root: str | Path = SILVER_DATA_PATH,
    gold_root: str | Path = GOLD_DATA_PATH,
    feedback_limit: int = 10,
    memory_limit: str | None = None,
    threads: int | None = None,
    max_temp_size: str = DUCKDB_MAX_TEMP_SIZE,
    temp_dir: str | Path | None = None,
    category: str | None = None,
    word_cloud_top_k: int = WORD_CLOUD_TOP_K,
    product_name_top_k: int = GOLD_PRODUCT_NAME_CLOUD_TOP_K,
    with_review_text_terms: bool = False,
    with_review_detail: bool = False,
) -> list[dict[str, int | str]]:
    """Build mart Parquet parts; target files are replaced atomically.

    This function overwrites matching files under ``gold_root/marts``. Callers
    should use a scratch Gold root for validation and get approval before a
    production rebuild.
    """
    if feedback_limit < 1:
        raise ValueError("feedback_limit must be at least 1")
    if word_cloud_top_k < 1 or word_cloud_top_k > 10_000:
        raise ValueError("word_cloud_top_k must be between 1 and 10000")
    if product_name_top_k < 1 or product_name_top_k > 10_000:
        raise ValueError("product_name_top_k must be between 1 and 10000")
    silver_root = Path(silver_root)
    gold_root = Path(gold_root)
    memory_limit = memory_limit or GOLD_MART_DUCKDB_MEMORY_LIMIT
    threads = threads or GOLD_MART_DUCKDB_THREADS
    temp_dir = Path(temp_dir or (gold_root / "marts" / ".duckdb_temp"))

    categories = _category_paths(silver_root, gold_root, category)
    if category is not None and not categories:
        raise FileNotFoundError(f"Silver category not found: {category}")

    gold_marts = gold_root / "marts"
    temp_dir.parent.mkdir(parents=True, exist_ok=True)
    needs_text = with_review_text_terms or with_review_detail
    bucket_target = _BUCKET_TARGET_ROWS_TEXT if needs_text else _BUCKET_TARGET_ROWS
    results: list[dict[str, int | str]] = []
    for category_name, silver_category, dimension_dir in categories:
        silver_pattern = silver_category / "*.parquet"
        row_count = _row_count(sorted(silver_category.glob("*.parquet")))
        bucket_count = _bucket_count(row_count, bucket_target)
        with tempfile.TemporaryDirectory(
            prefix=f"gold-mart-{category_name}-",
            dir=temp_dir.parent,
        ) as staging_root_text:
            staging_root = Path(staging_root_text)
            source_stage = staging_root / "source"
            staged_marts = staging_root / "marts"
            _stage_bucketed_source(
                category_name,
                silver_pattern,
                source_stage,
                bucket_count,
                memory_limit,
                threads,
                max_temp_size,
                temp_dir,
                needs_text,
            )
            bucket_results: list[dict[str, int | str]] = []
            for bucket_index in range(bucket_count):
                bucket_dir = source_stage / f"bucket={bucket_index}"
                if not list(bucket_dir.glob("*.parquet")):
                    continue
                bucket_results.append(
                    _build_category(
                        category_name,
                        bucket_dir,
                        dimension_dir,
                        staged_marts,
                        memory_limit,
                        threads,
                        max_temp_size,
                        temp_dir,
                        feedback_limit,
                        product_name_top_k,
                        with_review_detail,
                        bucket_index,
                        not any(int(item["products"]) for item in bucket_results),
                    )
                )
            if with_review_text_terms:
                _build_review_text_terms(
                    category_name,
                    source_stage,
                    bucket_count,
                    staged_marts,
                    memory_limit,
                    threads,
                    max_temp_size,
                    temp_dir,
                )
                _merge_review_text_terms(
                    category_name,
                    staged_marts,
                    memory_limit,
                    threads,
                    max_temp_size,
                    temp_dir,
                    word_cloud_top_k,
                )

            _merge_bucket_aggregates(
                category_name,
                staged_marts,
                memory_limit,
                threads,
                max_temp_size,
                temp_dir,
            )
            reviews = sum(int(item["reviews"]) for item in bucket_results)
            products = sum(int(item["products"]) for item in bucket_results)
            if reviews != row_count:
                raise RuntimeError(
                    f"[{category_name}] Mart review count {reviews:,} "
                    f"does not match Silver rows {row_count:,}"
                )
            _publish_category_stage(staged_marts, gold_marts, category_name)
            results.append(
                {
                    "category": category_name,
                    "reviews": reviews,
                    "products": products,
                    "rows": row_count,
                    "buckets": bucket_count,
                }
            )
    _build_overview(gold_root, memory_limit, threads, max_temp_size, temp_dir)
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Build analytical marts from Silver")
    parser.add_argument("--category", default=None)
    parser.add_argument("--feedback-limit", type=int, default=10)
    parser.add_argument("--word-cloud-top-k", type=int, default=WORD_CLOUD_TOP_K)
    parser.add_argument(
        "--product-name-top-k",
        type=int,
        default=GOLD_PRODUCT_NAME_CLOUD_TOP_K,
    )
    parser.add_argument("--with-review-text-terms", action="store_true")
    parser.add_argument("--with-review-detail", action="store_true")
    args = parser.parse_args()
    build_dashboard_marts(
        category=args.category,
        feedback_limit=args.feedback_limit,
        word_cloud_top_k=args.word_cloud_top_k,
        product_name_top_k=args.product_name_top_k,
        with_review_text_terms=args.with_review_text_terms,
        with_review_detail=args.with_review_detail,
    )


if __name__ == "__main__":
    main()
