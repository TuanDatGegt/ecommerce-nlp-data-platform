## web/backend/db.py
"""Read-only queries over the existing Gold Parquet parts."""

from __future__ import annotations

import os
import re
import tempfile
import threading
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any

import duckdb

from configs import settings

_QUERY_SEMAPHORE = threading.BoundedSemaphore(1)


class DataUnavailableError(RuntimeError):
    """Raised when the configured Gold snapshot is missing or incomplete."""


class UnknownCategoryError(LookupError):
    """Raised when a requested category has no Gold dashboard parts."""


class QueryTimeoutError(TimeoutError):
    """Raised when a DuckDB query exceeds the configured time limit."""


def gold_data_path() -> Path:
    return Path(settings.GOLD_DATA_PATH)


def _dashboard_parts_path() -> Path:
    return gold_data_path() / "dashboard" / "parts"


def _nlp_features_path() -> Path:
    return gold_data_path() / "nlp_features"


def _marts_path() -> Path:
    return gold_data_path() / "marts"


def _query_timeout() -> float:
    timeout = float(os.getenv("WEB_QUERY_TIMEOUT_SECONDS", "8"))
    if not 0.1 <= timeout <= 120:
        raise RuntimeError("WEB_QUERY_TIMEOUT_SECONDS must be between 0.1 and 120")
    return timeout


def _connection() -> duckdb.DuckDBPyConnection:
    memory_limit = os.getenv("WEB_DUCKDB_MEMORY_LIMIT", "512MiB")
    if not re.fullmatch(r"\d+(?:B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)", memory_limit, re.I):
        raise RuntimeError("WEB_DUCKDB_MEMORY_LIMIT must be a DuckDB memory size")

    threads = int(os.getenv("WEB_DUCKDB_THREADS", "1"))
    if not 1 <= threads <= 4:
        raise RuntimeError("WEB_DUCKDB_THREADS must be between 1 and 4")

    temp_dir = Path(
        os.getenv(
            "WEB_DUCKDB_TEMP_DIR",
            str(Path(tempfile.gettempdir()) / "ecommerce-dashboard-duckdb"),
        )
    )
    temp_dir.mkdir(parents=True, exist_ok=True)

    connection = duckdb.connect(database=":memory:")
    connection.execute(f"SET memory_limit = '{memory_limit}'")
    connection.execute(f"SET threads = {threads}")
    safe_temp_dir = str(temp_dir).replace("'", "''")
    connection.execute(f"SET temp_directory = '{safe_temp_dir}'")
    return connection


def _query(sql: str, parameters: list[Any] | None = None) -> list[dict[str, Any]]:
    deadline = time.monotonic() + _query_timeout()
    if not _QUERY_SEMAPHORE.acquire(timeout=max(0.0, deadline - time.monotonic())):
        raise QueryTimeoutError("Timed out waiting for the DuckDB query slot")

    connection = None
    timer = None
    try:
        connection = _connection()
        timer = threading.Timer(
            max(0.001, deadline - time.monotonic()),
            connection.interrupt,
        )
        timer.daemon = True
        timer.start()
        result = connection.execute(sql, parameters or [])
        columns = [column[0] for column in result.description or ()]
        return [dict(zip(columns, row)) for row in result.fetchall()]
    except duckdb.InterruptException as exc:
        raise QueryTimeoutError("DuckDB query exceeded its time limit") from exc
    finally:
        try:
            if timer is not None:
                timer.cancel()
            if connection is not None:
                connection.close()
        finally:
            _QUERY_SEMAPHORE.release()


def list_categories() -> list[str]:
    parts_path = _dashboard_parts_path()
    if not parts_path.is_dir():
        raise DataUnavailableError(f"Gold dashboard parts not found: {parts_path}")

    categories = sorted(
        directory.name.removeprefix("category=")
        for directory in parts_path.glob("category=*")
        if directory.is_dir()
        and (
            directory / f"cat_month_{directory.name.removeprefix('category=')}.parquet"
        ).is_file()
    )
    if not categories:
        raise DataUnavailableError("No Gold category summary parts are available")
    return categories


def validate_category(category: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_-]+", category):
        raise UnknownCategoryError(category)
    if category not in list_categories():
        raise UnknownCategoryError(category)
    return category


def _category_part(category: str, part: str) -> Path:
    validate_category(category)
    path = (
        _dashboard_parts_path() / f"category={category}" / f"{part}_{category}.parquet"
    )
    if not path.is_file():
        raise DataUnavailableError(
            f"Gold {part} part not found for category {category}"
        )
    return path


def _month_conditions(
    start_month: str | None,
    end_month: str | None,
) -> tuple[str, list[int]]:
    conditions: list[str] = []
    parameters: list[int] = []
    if start_month is not None:
        conditions.append("(year * 100 + month) >= ?")
        parameters.append(int(start_month.replace("-", "")))
    if end_month is not None:
        conditions.append("(year * 100 + month) <= ?")
        parameters.append(int(end_month.replace("-", "")))
    return (" WHERE " + " AND ".join(conditions) if conditions else ""), parameters


def _summary_from_monthly(
    category: str,
    start_month: str | None = None,
    end_month: str | None = None,
) -> dict[str, Any]:
    path = _category_part(category, "cat_month")
    where, parameters = _month_conditions(start_month, end_month)
    rows = _query(
        f"""
        SELECT
            SUM(review_count) AS review_count,
            SUM(star1) AS star1,
            SUM(star2) AS star2,
            SUM(star3) AS star3,
            SUM(star4) AS star4,
            SUM(star5) AS star5,
            ROUND(
                SUM(star1 + 2 * star2 + 3 * star3 + 4 * star4 + 5 * star5)
                / NULLIF(SUM(review_count), 0),
                2
            ) AS avg_rating,
            ROUND(
                SUM(verified_pct * review_count) / NULLIF(SUM(review_count), 0),
                2
            ) AS verified_pct,
            ROUND(
                SUM(avg_helpful_votes * review_count) / NULLIF(SUM(review_count), 0),
                2
            ) AS avg_helpful_votes
        FROM read_parquet(?, hive_partitioning = false)
        {where}
        """,
        [str(path), *parameters],
    )
    values = rows[0]
    count = int(values["review_count"] or 0)
    return {
        "category": category,
        "review_count": count,
        "avg_rating": values["avg_rating"],
        "verified_pct": values["verified_pct"],
        "avg_helpful_votes": values["avg_helpful_votes"],
        "rating_counts": {
            rating: int(values[f"star{rating}"] or 0) for rating in range(1, 6)
        },
        "start_month": start_month,
        "end_month": end_month,
    }


def get_dashboard_kpi_table() -> list[dict[str, Any]]:
    parts_path = _dashboard_parts_path()
    if not list_categories():
        raise DataUnavailableError("No Gold category summary parts are available")
    monthly_path = parts_path / "category=*" / "cat_month_*.parquet"
    verified_path = parts_path / "category=*" / "rating_verified_*.parquet"
    monthly_rows = _query(
        """
        SELECT
            category,
            SUM(review_count) AS review_count,
            ROUND(
                SUM(star1 + 2 * star2 + 3 * star3 + 4 * star4 + 5 * star5)
                / NULLIF(SUM(review_count), 0),
                2
            ) AS avg_rating
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true)
        GROUP BY category
        ORDER BY category
        """,
        [str(monthly_path)],
    )
    verified_rows = _query(
        """
        SELECT
            category,
            ROUND(
                100.0 * SUM(review_count) FILTER (WHERE verified_purchase)
                / NULLIF(SUM(review_count), 0),
                2
            ) AS verified_pct
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true)
        GROUP BY category
        """,
        [str(verified_path)],
    )
    verified_by_category = {
        row["category"]: row["verified_pct"] for row in verified_rows
    }
    return [
        {
            "category": row["category"],
            "review_count": int(row["review_count"] or 0),
            "avg_rating": row["avg_rating"],
            "verified_pct": verified_by_category.get(row["category"]),
        }
        for row in monthly_rows
    ]


def get_category_summary(
    category: str,
    start_month: str | None = None,
    end_month: str | None = None,
) -> dict[str, Any]:
    summary = _summary_from_monthly(category, start_month, end_month)
    if start_month is None and end_month is None:
        verified_path = _category_part(category, "rating_verified")
        verified_rows = _query(
            """
            SELECT
                ROUND(
                    100.0 * SUM(review_count) FILTER (WHERE verified_purchase)
                    / NULLIF(SUM(review_count), 0),
                    2
                ) AS verified_pct
            FROM read_parquet(?, hive_partitioning = false)
            """,
            [str(verified_path)],
        )
        summary["verified_pct"] = verified_rows[0]["verified_pct"]
    return summary


def get_rating_distribution(
    category: str,
    start_month: str | None = None,
    end_month: str | None = None,
) -> list[dict[str, Any]]:
    summary = _summary_from_monthly(category, start_month, end_month)
    total = summary["review_count"]
    return [
        {
            "rating": rating,
            "review_count": count,
            "percentage": round(100.0 * count / total, 2) if total else 0.0,
        }
        for rating, count in summary["rating_counts"].items()
    ]


def get_trend(
    category: str,
    start_month: str | None = None,
    end_month: str | None = None,
) -> list[dict[str, Any]]:
    path = _category_part(category, "cat_month")
    month_where, parameters = _month_conditions(start_month, end_month)
    where = " WHERE year IS NOT NULL AND month IS NOT NULL"
    if month_where:
        where += " AND " + month_where.removeprefix(" WHERE ")
    rows = _query(
        f"""
        SELECT year, month, review_count, avg_rating
        FROM read_parquet(?, hive_partitioning = false)
        {where}
        ORDER BY year, month
        """,
        [str(path), *parameters],
    )
    return [
        {
            "month": f"{int(row['year']):04d}-{int(row['month']):02d}",
            "review_count": int(row["review_count"]),
            "avg_rating": row["avg_rating"],
        }
        for row in rows
    ]


def get_top_products(
    category: str,
    min_reviews: int,
    limit: int,
) -> list[dict[str, Any]]:
    path = _category_part(category, "product")
    dim_dir = gold_data_path() / "dim_product" / f"category={category}"
    dim_pattern = dim_dir / "part*.parquet"
    if any(dim_dir.glob("part*.parquet")):
        return _query(
            """
            SELECT p.product_id,
                   COALESCE(d.product_title, p.product_title) AS product_title,
                   d.short_name, d.name_rule, p.review_count, p.avg_rating,
                   p.verified_pct, p.first_review_date, p.last_review_date
            FROM read_parquet(?, hive_partitioning = false) AS p
            LEFT JOIN read_parquet(
                ?, hive_partitioning = false, union_by_name = true
            ) AS d USING (category, product_id)
            WHERE p.review_count >= ?
            ORDER BY p.review_count DESC, p.product_id
            LIMIT ?
            """,
            [str(path), str(dim_pattern), min_reviews, limit],
        )

    return _query(
        """
        SELECT product_id, product_title,
               NULL::VARCHAR AS short_name,
               NULL::VARCHAR AS name_rule,
               review_count, avg_rating, verified_pct,
               first_review_date, last_review_date
        FROM read_parquet(?, hive_partitioning = false)
        WHERE review_count >= ?
        ORDER BY review_count DESC, product_id
        LIMIT ?
        """,
        [str(path), min_reviews, limit],
    )


def get_word_cloud(category: str, limit: int) -> list[dict[str, Any]]:
    dim_dir = gold_data_path() / "dim_product" / f"category={category}"
    dim_pattern = dim_dir / "part*.parquet"
    if not any(dim_dir.glob("part*.parquet")):
        raise DataUnavailableError(
            f"Gold dim_product has not been generated for category {category}"
        )
    return _query(
        """
        SELECT short_name,
               SUM(review_count) AS weight,
               COUNT(*) AS product_count
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true)
        WHERE category = ?
          AND short_name IS NOT NULL
          AND TRIM(short_name) <> ''
        GROUP BY short_name
        ORDER BY weight DESC, short_name
        LIMIT ?
        """,
        [str(dim_pattern), category, limit],
    )


def _review_parts(category: str | None) -> str:
    base = _nlp_features_path()
    if category is None:
        pattern = base / "category=*" / "part*.parquet"
        if not any(base.glob("category=*/part*.parquet")):
            raise DataUnavailableError("Gold NLP review parts are not available")
        return str(pattern)

    validate_category(category)
    category_path = base / f"category={category}"
    if not any(category_path.glob("part*.parquet")):
        raise DataUnavailableError(
            f"Gold NLP review parts not found for category {category}"
        )
    return str(category_path / "part*.parquet")


def _month_start(month: str) -> date:
    return datetime.strptime(f"{month}-01", "%Y-%m-%d").date()


def _next_month(month: str) -> date:
    start = _month_start(month)
    return date(start.year + (start.month == 12), start.month % 12 + 1, 1)


def get_reviews(
    product_id: str,
    category: str | None,
    page: int,
    page_size: int,
    start_month: str | None = None,
    end_month: str | None = None,
) -> dict[str, Any]:
    parts = _review_parts(category)
    conditions = ["product_id = ?"]
    parameters: list[Any] = [product_id]
    if start_month is not None:
        conditions.append("review_date >= ?")
        parameters.append(_month_start(start_month))
    if end_month is not None:
        conditions.append("review_date < ?")
        parameters.append(_next_month(end_month))
    where = " AND ".join(conditions)

    count_rows = _query(
        f"""
        SELECT COUNT(*) AS total
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true)
        WHERE {where}
        """,
        [parts, *parameters],
    )
    total = int(count_rows[0]["total"])
    offset = (page - 1) * page_size
    items = _query(
        f"""
        SELECT review_id, product_id, product_title, review_date, star_rating,
               clean_headline, clean_body, helpful_votes, total_votes,
               verified_purchase
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true)
        WHERE {where}
        ORDER BY review_date DESC NULLS LAST, review_id
        LIMIT ? OFFSET ?
        """,
        [parts, *parameters, page_size, offset],
    )
    return {
        "product_id": product_id,
        "category": category,
        "page": page,
        "page_size": page_size,
        "total": total,
        "total_pages": (total + page_size - 1) // page_size,
        "items": items,
    }


def gold_updated_at() -> str | None:
    roots = (_dashboard_parts_path(), _nlp_features_path(), _marts_path())
    paths = (
        path for root in roots if root.is_dir() for path in root.rglob("*.parquet")
    )
    latest_mtime = max((path.stat().st_mtime for path in paths), default=None)
    if latest_mtime is None:
        return None
    return (
        datetime.fromtimestamp(latest_mtime).astimezone().isoformat(timespec="seconds")
    )
