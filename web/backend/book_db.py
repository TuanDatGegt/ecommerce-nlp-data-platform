## web/backend/book_db.py
"""Read-only queries over the precomputed analytical marts."""

from __future__ import annotations

import base64
import binascii
import json
import re
from datetime import date
from pathlib import Path
from typing import Any

from configs import settings
from web.backend import db


def _marts_dir() -> Path:
    return Path(settings.GOLD_DATA_PATH) / "marts"


def _mart_glob(name: str, partitioned: bool = True) -> str:
    if partitioned:
        root = _marts_dir() / name
        if not any(root.glob("category=*/part*.parquet")):
            raise db.DataUnavailableError(f"Analytical mart is unavailable: {root}")
        return str(root / "category=*" / "part*.parquet")

    path = _marts_dir() / f"{name}.parquet"
    if not path.is_file():
        raise db.DataUnavailableError(f"Analytical mart is unavailable: {path}")
    return str(path)


def _category_path(name: str, category: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_-]+", category):
        raise db.UnknownCategoryError(category)
    path = _marts_dir() / name / f"category={category}" / "part*.parquet"
    if not any(path.parent.glob("part*.parquet")):
        raise db.UnknownCategoryError(category)
    return str(path)


def _optional_category_path(name: str, category: str) -> str | None:
    if not re.fullmatch(r"[A-Za-z0-9_-]+", category):
        raise db.UnknownCategoryError(category)
    directory = _marts_dir() / name / f"category={category}"
    if not (directory / ".enabled").is_file():
        return None
    if not any(directory.glob("part*.parquet")):
        return None
    return str(directory / "part*.parquet")


def list_categories() -> list[str]:
    root = _marts_dir() / "mart_product_summary"
    if not root.is_dir():
        raise db.DataUnavailableError(f"Analytical mart is unavailable: {root}")
    categories = sorted(
        directory.name.removeprefix("category=")
        for directory in root.glob("category=*")
        if directory.is_dir() and any(directory.glob("part*.parquet"))
    )
    if not categories:
        raise db.DataUnavailableError(
            "No analytical product summary parts are available"
        )
    return categories


def _month_filter(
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


def _period_filter(
    start_month: str | None,
    end_month: str | None,
    year: int | None = None,
    month: int | None = None,
) -> tuple[str, list[int]]:
    where, parameters = _month_filter(start_month, end_month)
    conditions = [where.removeprefix(" WHERE ")] if where else []
    if year is not None:
        conditions.append("year = ?")
        parameters.append(year)
    if month is not None:
        conditions.append("month = ?")
        parameters.append(month)
    return (" WHERE " + " AND ".join(conditions) if conditions else ""), parameters


def _proxy_filters(
    path: str,
    category: str | None,
    product_id: str | None,
    start_date: str | None,
    end_date: str | None,
    year: int | None,
    month: int | None,
    rating: int | None,
    verified_purchase: bool | None,
    vine: bool | None,
    start_month: str | None,
    end_month: str | None,
    alias: str | None = None,
) -> tuple[str, list[Any]]:
    column = (lambda name: f"{alias}.{name}") if alias else (lambda name: name)
    conditions: list[str] = []
    parameters: list[Any] = [path]
    if category is not None:
        conditions.append(f"{column('category')} = ?")
        parameters.append(category)
    optional_filters = (
        (f"{column('product_id')} = ?", product_id),
        (f"{column('review_date')} >= CAST(? AS DATE)", start_date),
        (f"{column('review_date')} <= CAST(? AS DATE)", end_date),
        (f"{column('year')} = ?", year),
        (f"{column('month')} = ?", month),
        (f"{column('star_rating')} = ?", rating),
        (f"{column('verified_purchase')} = ?", verified_purchase),
        (f"{column('vine')} = ?", vine),
        (
            f"({column('year')} * 100 + {column('month')}) >= ?",
            int(start_month.replace("-", "")) if start_month else None,
        ),
        (
            f"({column('year')} * 100 + {column('month')}) <= ?",
            int(end_month.replace("-", "")) if end_month else None,
        ),
    )
    for condition, value in optional_filters:
        if value is not None:
            conditions.append(condition)
            parameters.append(value)
    return (" WHERE " + " AND ".join(conditions) if conditions else ""), parameters


def _rating_values(row: dict[str, Any]) -> dict[str, int]:
    return {
        f"star{rating}": int(row.get(f"star{rating}") or 0) for rating in range(1, 6)
    }


def _summary_values(rows: list[dict[str, Any]]) -> dict[str, Any]:
    totals = {
        "review_count": sum(int(row.get("review_count") or 0) for row in rows),
        "rating_count": sum(int(row.get("rating_count") or 0) for row in rows),
        "verified_count": sum(int(row.get("verified_count") or 0) for row in rows),
        "unverified_count": sum(int(row.get("unverified_count") or 0) for row in rows),
    }
    for rating in range(1, 6):
        totals[f"star{rating}"] = sum(
            int(row.get(f"star{rating}") or 0) for row in rows
        )
    rating_count = totals["rating_count"]
    review_count = totals["review_count"]
    totals["avg_rating"] = (
        sum(rating * totals[f"star{rating}"] for rating in range(1, 6)) / rating_count
        if rating_count
        else None
    )
    totals["positive_rate"] = (
        100.0 * (totals["star4"] + totals["star5"]) / rating_count
        if rating_count
        else None
    )
    totals["negative_rate"] = (
        100.0 * (totals["star1"] + totals["star2"]) / rating_count
        if rating_count
        else None
    )
    totals["verified_rate"] = (
        100.0 * totals["verified_count"] / review_count if review_count else None
    )
    return totals


def get_overview(
    start_month: str | None = None,
    end_month: str | None = None,
    year: int | None = None,
    month: int | None = None,
) -> dict[str, Any]:
    category_path = _mart_glob("mart_category_analytics")
    where, parameters = _period_filter(start_month, end_month, year, month)
    categories = db._query(
        f"""
        SELECT category,
               SUM(review_count)::BIGINT AS review_count,
               SUM(rating_count)::BIGINT AS rating_count,
               SUM(star1)::BIGINT AS star1,
               SUM(star2)::BIGINT AS star2,
               SUM(star3)::BIGINT AS star3,
               SUM(star4)::BIGINT AS star4,
               SUM(star5)::BIGINT AS star5,
               SUM(verified_count)::BIGINT AS verified_count,
               SUM(unverified_count)::BIGINT AS unverified_count
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true) f
        {where}
        GROUP BY category
        ORDER BY category
        """,
        [category_path, *parameters],
    )
    monthly_where = " WHERE year IS NOT NULL AND month IS NOT NULL"
    if where:
        monthly_where += " AND " + where.removeprefix(" WHERE ")
    monthly = db._query(
        f"""
        SELECT year, month,
               SUM(review_count)::BIGINT AS review_count,
               SUM(star1)::BIGINT AS star1,
               SUM(star2)::BIGINT AS star2,
               SUM(star3)::BIGINT AS star3,
               SUM(star4)::BIGINT AS star4,
               SUM(star5)::BIGINT AS star5
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true)
        {monthly_where}
        GROUP BY year, month
        ORDER BY year, month
        """,
        [category_path, *parameters],
    )
    totals = _summary_values(categories)
    overview_path = _mart_glob("mart_overview", partitioned=False)
    overview_row = db._query(
        """
        SELECT product_count, category_count
        FROM read_parquet(?, hive_partitioning = false)
        LIMIT 1
        """,
        [overview_path],
    )[0]
    return {
        "kpis": {
            **totals,
            "product_count": int(overview_row["product_count"] or 0),
            "category_count": len([row for row in categories if row["review_count"]]),
            "product_count_scope": "all_time",
        },
        "rating_distribution": [
            {
                "rating": rating,
                "review_count": totals[f"star{rating}"],
                "percentage": (
                    100.0 * totals[f"star{rating}"] / totals["rating_count"]
                    if totals["rating_count"]
                    else 0.0
                ),
            }
            for rating in range(1, 6)
        ],
        "monthly": [
            {
                "month": f"{int(row['year']):04d}-{int(row['month']):02d}",
                "review_count": int(row["review_count"] or 0),
            }
            for row in monthly
        ],
        "categories": [
            {
                **row,
                "review_count": int(row["review_count"] or 0),
                "verified_count": int(row["verified_count"] or 0),
                "unverified_count": int(row["unverified_count"] or 0),
                "avg_rating": (
                    sum(
                        rating * int(row[f"star{rating}"] or 0)
                        for rating in range(1, 6)
                    )
                    / int(row["rating_count"])
                    if row["rating_count"]
                    else None
                ),
                "rating_counts": _rating_values(row),
            }
            for row in categories
        ],
        "verified_distribution": [
            {
                "name": "Verified",
                "value": totals["verified_count"],
            },
            {
                "name": "Unverified",
                "value": totals["unverified_count"],
            },
        ],
        "filters": {
            "start_month": start_month,
            "end_month": end_month,
            "year": year,
            "month": month,
        },
    }


def get_filtered_overview(
    product_id: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    year: int | None = None,
    month: int | None = None,
    rating: int | None = None,
    verified_purchase: bool | None = None,
    vine: bool | None = None,
    start_month: str | None = None,
    end_month: str | None = None,
) -> dict[str, Any]:
    path = _mart_glob("mart_rating_proxy")
    where, parameters = _proxy_filters(
        path,
        None,
        product_id,
        start_date,
        end_date,
        year,
        month,
        rating,
        verified_purchase,
        vine,
        start_month,
        end_month,
    )
    rows = db._query(
        f"""
        SELECT
            GROUPING(category)::INTEGER AS category_group,
            GROUPING(year)::INTEGER AS year_group,
            GROUPING(star_rating)::INTEGER AS rating_group,
            GROUPING(verified_purchase)::INTEGER AS verified_group,
            category, year, month, star_rating, verified_purchase,
            SUM(review_count)::BIGINT AS review_count,
            COUNT(DISTINCT product_id)::BIGINT AS product_count,
            SUM(review_count) FILTER (WHERE star_rating IS NOT NULL)::BIGINT
                AS rating_count,
            SUM(review_count) FILTER (WHERE star_rating = 1)::BIGINT AS star1,
            SUM(review_count) FILTER (WHERE star_rating = 2)::BIGINT AS star2,
            SUM(review_count) FILTER (WHERE star_rating = 3)::BIGINT AS star3,
            SUM(review_count) FILTER (WHERE star_rating = 4)::BIGINT AS star4,
            SUM(review_count) FILTER (WHERE star_rating = 5)::BIGINT AS star5,
            SUM(review_count) FILTER (WHERE verified_purchase)::BIGINT
                AS verified_count,
            SUM(review_count) FILTER (WHERE NOT verified_purchase)::BIGINT
                AS unverified_count
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true)
        {where}
        GROUP BY GROUPING SETS (
            (), (category), (year, month), (star_rating), (verified_purchase)
        )
        """,
        parameters,
    )
    totals = next(
        row
        for row in rows
        if row["category_group"] == 1
        and row["year_group"] == 1
        and row["rating_group"] == 1
        and row["verified_group"] == 1
    )
    categories = [row for row in rows if row["category_group"] == 0]
    monthly = [
        row
        for row in rows
        if row["year_group"] == 0
        and row["year"] is not None
        and row["month"] is not None
    ]
    ratings = {
        int(row["star_rating"]): int(row["review_count"] or 0)
        for row in rows
        if row["rating_group"] == 0 and row["star_rating"] is not None
    }
    verified_counts = {
        bool(row["verified_purchase"]): int(row["review_count"] or 0)
        for row in rows
        if row["verified_group"] == 0 and row["verified_purchase"] is not None
    }
    review_count = int(totals["review_count"] or 0)
    rating_count = int(totals["rating_count"] or 0)
    rating_sum = sum(rating * ratings.get(rating, 0) for rating in range(1, 6))
    category_data = []
    for row in categories:
        row_ratings = {
            f"star{value}": int(row.get(f"star{value}") or 0) for value in range(1, 6)
        }
        row_rating_count = int(row["rating_count"] or 0)
        category_data.append(
            {
                "category": row["category"],
                "review_count": int(row["review_count"] or 0),
                "verified_count": int(row["verified_count"] or 0),
                "unverified_count": int(row["unverified_count"] or 0),
                "avg_rating": (
                    sum(value * row_ratings[f"star{value}"] for value in range(1, 6))
                    / row_rating_count
                    if row_rating_count
                    else None
                ),
                "rating_counts": row_ratings,
            }
        )
    return {
        "kpis": {
            "review_count": review_count,
            "rating_count": rating_count,
            "product_count": int(totals["product_count"] or 0),
            "category_count": len(category_data),
            "verified_count": int(totals["verified_count"] or 0),
            "unverified_count": int(totals["unverified_count"] or 0),
            **{f"star{value}": ratings.get(value, 0) for value in range(1, 6)},
            "avg_rating": rating_sum / rating_count if rating_count else None,
            "positive_rate": (
                100.0 * (ratings.get(4, 0) + ratings.get(5, 0)) / rating_count
                if rating_count
                else None
            ),
            "negative_rate": (
                100.0 * (ratings.get(1, 0) + ratings.get(2, 0)) / rating_count
                if rating_count
                else None
            ),
            "verified_rate": (
                100.0 * int(totals["verified_count"] or 0) / review_count
                if review_count
                else None
            ),
            "product_count_scope": "filtered",
        },
        "rating_distribution": [
            {
                "rating": value,
                "review_count": ratings.get(value, 0),
                "percentage": (
                    100.0 * ratings.get(value, 0) / rating_count
                    if rating_count
                    else 0.0
                ),
            }
            for value in range(1, 6)
        ],
        "monthly": [
            {
                "month": f"{int(row['year']):04d}-{int(row['month']):02d}",
                "review_count": int(row["review_count"] or 0),
            }
            for row in sorted(monthly, key=lambda row: (row["year"], row["month"]))
        ],
        "categories": sorted(category_data, key=lambda row: row["category"]),
        "verified_distribution": [
            {"name": "Verified", "value": verified_counts.get(True, 0)},
            {"name": "Unverified", "value": verified_counts.get(False, 0)},
        ],
        "filters": {
            "product_id": product_id,
            "start_date": start_date,
            "end_date": end_date,
            "year": year,
            "month": month,
            "rating": rating,
            "verified_purchase": verified_purchase,
            "vine": vine,
            "start_month": start_month,
            "end_month": end_month,
        },
    }


def get_category_explorer(
    category: str,
    min_reviews: int = 10,
    start_month: str | None = None,
    end_month: str | None = None,
    product_id: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    year: int | None = None,
    month: int | None = None,
    rating: int | None = None,
    verified_purchase: bool | None = None,
    vine: bool | None = None,
) -> dict[str, Any]:
    if category not in list_categories():
        raise db.UnknownCategoryError(category)

    advanced_filters = (
        product_id,
        start_date,
        end_date,
        year,
        month,
        rating,
        verified_purchase,
        vine,
    )
    if any(value is not None for value in advanced_filters):
        return _get_filtered_category_explorer(
            category,
            min_reviews,
            start_month,
            end_month,
            product_id,
            start_date,
            end_date,
            year,
            month,
            rating,
            verified_purchase,
            vine,
        )

    category_path = _mart_glob("mart_category_analytics")
    where, parameters = _month_filter(start_month, end_month)
    summary_rows = db._query(
        f"""
        SELECT SUM(review_count)::BIGINT AS review_count,
               SUM(rating_count)::BIGINT AS rating_count,
               SUM(star1)::BIGINT AS star1, SUM(star2)::BIGINT AS star2,
               SUM(star3)::BIGINT AS star3, SUM(star4)::BIGINT AS star4,
               SUM(star5)::BIGINT AS star5,
               SUM(verified_count)::BIGINT AS verified_count,
               SUM(unverified_count)::BIGINT AS unverified_count
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true) f
        WHERE category = ? {(" AND " + where.removeprefix(" WHERE ")) if where else ""}
        """,
        [category_path, category, *parameters],
    )
    category_summary = _summary_values(summary_rows)

    products_path = _category_path("mart_product_summary", category)
    products = db._query(
        """
        SELECT product_id, product_title, short_name, review_count,
               (star1 + 2 * star2 + 3 * star3 + 4 * star4 + 5 * star5)
                   / NULLIF(rating_count, 0)::DOUBLE AS avg_rating,
               first_review_date, last_review_date,
               verified_count * 100.0 / NULLIF(review_count, 0) AS verified_rate,
               COUNT(*) OVER ()::BIGINT AS product_count
        FROM read_parquet(?, hive_partitioning = false)
        WHERE review_count >= ?
        ORDER BY review_count DESC, product_id
        LIMIT 2000
        """,
        [products_path, min_reviews],
    )
    product_count = int(products[0]["product_count"]) if products else 0
    for product in products:
        product.pop("product_count")
    top_products = products[:10]
    names_path = _optional_category_path("mart_product_names", category)
    word_cloud = (
        db._query(
            """
        SELECT short_name, review_count AS weight, product_count
        FROM read_parquet(?, hive_partitioning = false)
        WHERE category = ?
        ORDER BY weight DESC, short_name
        LIMIT 100
        """,
            [names_path, category],
        )
        if names_path
        else []
    )
    product_tokens_path = _optional_category_path("mart_product_name_terms", category)
    product_name_tokens = (
        db._query(
            """
        SELECT token AS word, weight
        FROM read_parquet(?, hive_partitioning = false)
        ORDER BY weight DESC, token
        LIMIT 300
        """,
            [product_tokens_path],
        )
        if product_tokens_path
        else []
    )
    return {
        "category": category,
        "summary": {
            **category_summary,
            "product_count": product_count,
        },
        "products": products,
        "top_products": top_products,
        "word_cloud": word_cloud,
        "word_cloud_tokens": product_name_tokens,
        "rating_counts": {
            f"star{rating}": category_summary[f"star{rating}"] for rating in range(1, 6)
        },
        "filters": {"start_month": start_month, "end_month": end_month},
        "product_metrics_scope": "all_time",
    }


def _get_filtered_category_explorer(
    category: str,
    min_reviews: int,
    start_month: str | None,
    end_month: str | None,
    product_id: str | None,
    start_date: str | None,
    end_date: str | None,
    year: int | None,
    month: int | None,
    rating: int | None,
    verified_purchase: bool | None,
    vine: bool | None,
) -> dict[str, Any]:
    proxy_path = _category_path("mart_rating_proxy", category)
    where, filter_parameters = _proxy_filters(
        proxy_path,
        category,
        product_id,
        start_date,
        end_date,
        year,
        month,
        rating,
        verified_purchase,
        vine,
        start_month,
        end_month,
        alias="f",
    )
    summary_rows = db._query(
        f"""
        SELECT SUM(review_count)::BIGINT AS review_count,
               SUM(review_count) FILTER (WHERE star_rating IS NOT NULL)::BIGINT
                   AS rating_count,
               SUM(review_count) FILTER (WHERE star_rating = 1)::BIGINT AS star1,
               SUM(review_count) FILTER (WHERE star_rating = 2)::BIGINT AS star2,
               SUM(review_count) FILTER (WHERE star_rating = 3)::BIGINT AS star3,
               SUM(review_count) FILTER (WHERE star_rating = 4)::BIGINT AS star4,
               SUM(review_count) FILTER (WHERE star_rating = 5)::BIGINT AS star5,
               SUM(review_count) FILTER (WHERE verified_purchase)::BIGINT
                   AS verified_count,
               SUM(review_count) FILTER (WHERE NOT verified_purchase)::BIGINT
                   AS unverified_count
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true) f
        {where}
        """,
        filter_parameters,
    )
    summary = _summary_values(summary_rows)
    product_path = _category_path("mart_product_summary", category)
    products = db._query(
        f"""
        SELECT p.product_id, p.product_title, p.short_name,
               SUM(f.review_count)::BIGINT AS review_count,
               SUM(f.review_count) FILTER (WHERE f.star_rating = 1)::BIGINT AS star1,
               SUM(f.review_count) FILTER (WHERE f.star_rating = 2)::BIGINT AS star2,
               SUM(f.review_count) FILTER (WHERE f.star_rating = 3)::BIGINT AS star3,
               SUM(f.review_count) FILTER (WHERE f.star_rating = 4)::BIGINT AS star4,
               SUM(f.review_count) FILTER (WHERE f.star_rating = 5)::BIGINT AS star5,
               SUM(f.review_count) FILTER (WHERE f.star_rating IS NOT NULL)::BIGINT
                   AS rating_count,
               MIN(f.review_date) AS first_review_date,
               MAX(f.review_date) AS last_review_date,
               100.0 * SUM(f.review_count) FILTER (WHERE f.verified_purchase)
                   / NULLIF(SUM(f.review_count), 0) AS verified_rate,
               COUNT(*) OVER ()::BIGINT AS product_count
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true) f
        JOIN read_parquet(?, hive_partitioning = false, union_by_name = true) p
          USING (product_id)
        {where}
        GROUP BY p.product_id, p.product_title, p.short_name
        HAVING SUM(f.review_count) >= ?
        ORDER BY review_count DESC, p.product_id
        LIMIT 300
        """,
        [filter_parameters[0], str(product_path), *filter_parameters[1:], min_reviews],
    )
    product_count = int(products[0]["product_count"]) if products else 0
    for product in products:
        product["avg_rating"] = (
            sum(value * int(product[f"star{value}"] or 0) for value in range(1, 6))
            / int(product["rating_count"])
            if product["rating_count"]
            else None
        )
        product.pop("product_count")
    names = db._query(
        f"""
        SELECT p.short_name, SUM(f.review_count)::BIGINT AS weight,
               COUNT(DISTINCT f.product_id)::BIGINT AS product_count
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true) f
        JOIN read_parquet(?, hive_partitioning = false, union_by_name = true) p
          USING (product_id)
        {where}
        GROUP BY p.short_name
        ORDER BY weight DESC, p.short_name
        LIMIT 100
        """,
        [filter_parameters[0], str(product_path), *filter_parameters[1:]],
    )
    product_tokens_path = _optional_category_path("mart_product_name_terms", category)
    product_name_tokens = (
        db._query(
            """
        SELECT token AS word, weight
        FROM read_parquet(?, hive_partitioning = false)
        ORDER BY weight DESC, token
        LIMIT 300
        """,
            [product_tokens_path],
        )
        if product_tokens_path
        else []
    )
    return {
        "category": category,
        "summary": {
            **summary,
            "product_count": product_count,
        },
        "products": products,
        "top_products": products[:10],
        "word_cloud": names,
        "word_cloud_tokens": product_name_tokens,
        "rating_counts": {
            f"star{value}": summary[f"star{value}"] for value in range(1, 6)
        },
        "filters": {
            "product_id": product_id,
            "start_date": start_date,
            "end_date": end_date,
            "year": year,
            "month": month,
            "rating": rating,
            "verified_purchase": verified_purchase,
            "vine": vine,
            "start_month": start_month,
            "end_month": end_month,
        },
        "product_metrics_scope": "filtered",
    }


def search_products(category: str, query: str, limit: int = 12) -> list[dict[str, Any]]:
    list_categories()
    if category not in list_categories():
        raise db.UnknownCategoryError(category)
    path = _category_path("mart_product_summary", category)
    pattern = f"%{query.strip()}%"
    return db._query(
        """
        SELECT product_id, product_title, short_name, review_count
        FROM read_parquet(?, hive_partitioning = false)
        WHERE LOWER(product_id) LIKE LOWER(?)
           OR LOWER(short_name) LIKE LOWER(?)
        ORDER BY review_count DESC, short_name, product_id
        LIMIT ?
        """,
        [path, pattern, pattern, limit],
    )


def get_product_analytics(
    category: str,
    product_id: str,
    start_month: str | None = None,
    end_month: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    year: int | None = None,
    month: int | None = None,
    rating: int | None = None,
    verified_purchase: bool | None = None,
    vine: bool | None = None,
) -> dict[str, Any]:
    advanced_filters = (
        start_date,
        end_date,
        year,
        month,
        rating,
        verified_purchase,
        vine,
    )
    if any(value is not None for value in advanced_filters):
        return _get_filtered_product_analytics(
            category,
            product_id,
            start_month,
            end_month,
            start_date,
            end_date,
            year,
            month,
            rating,
            verified_purchase,
            vine,
        )

    monthly_path = _category_path("mart_product_monthly", category)
    where, parameters = _month_filter(start_month, end_month)
    conditions = "WHERE category = ? AND product_id = ?"
    if where:
        conditions += " AND " + where.removeprefix(" WHERE ")
    rows = db._query(
        f"""
        SELECT year, month,
               SUM(review_count)::BIGINT AS review_count,
               SUM(rating_count)::BIGINT AS rating_count,
               SUM(star1)::BIGINT AS star1, SUM(star2)::BIGINT AS star2,
               SUM(star3)::BIGINT AS star3, SUM(star4)::BIGINT AS star4,
               SUM(star5)::BIGINT AS star5,
               SUM(verified_count)::BIGINT AS verified_count,
               SUM(unverified_count)::BIGINT AS unverified_count,
               MIN(first_review_date) AS first_review_date,
               MAX(last_review_date) AS last_review_date
        FROM read_parquet(?, hive_partitioning = false)
        {conditions}
        GROUP BY year, month
        ORDER BY year, month
        """,
        [monthly_path, category, product_id, *parameters],
    )
    if not rows:
        summary_path = _category_path("mart_product_summary", category)
        product_exists = db._query(
            """
            SELECT COUNT(*)::BIGINT AS product_count
            FROM read_parquet(?, hive_partitioning = false)
            WHERE product_id = ?
            """,
            [summary_path, product_id],
        )[0]["product_count"]
        if not product_exists:
            raise db.UnknownCategoryError(category)

    totals = _summary_values(rows)
    by_month: dict[int, dict[str, int]] = {}
    for row in rows:
        if row["month"] is None:
            continue
        month = int(row["month"])
        bucket = by_month.setdefault(
            month, {"review_count": 0, **{f"star{i}": 0 for i in range(1, 6)}}
        )
        bucket["review_count"] += int(row["review_count"] or 0)
        for rating in range(1, 6):
            bucket[f"star{rating}"] += int(row[f"star{rating}"] or 0)
    peak_month = (
        min(
            by_month,
            key=lambda month: (-by_month[month]["review_count"], month),
        )
        if by_month
        else None
    )

    feedback_path = _category_path("mart_product_feedback", category)
    feedback_where = "WHERE category = ? AND product_id = ?"
    feedback_parameters: list[Any] = [feedback_path, category, product_id]
    feedback = db._query(
        f"""
        SELECT review_id, review_date, review_headline, star_rating,
               helpful_votes, total_votes, verified_purchase
        FROM read_parquet(?, hive_partitioning = false)
        {feedback_where}
        ORDER BY helpful_votes DESC NULLS LAST,
                 review_date DESC NULLS LAST, review_id
        LIMIT 10
        """,
        feedback_parameters,
    )
    first_date = min(
        (row["first_review_date"] for row in rows if row["first_review_date"]),
        default=None,
    )
    last_date = max(
        (row["last_review_date"] for row in rows if row["last_review_date"]),
        default=None,
    )
    return {
        "category": category,
        "product_id": product_id,
        "summary": {
            **totals,
            "first_review_date": first_date.isoformat() if first_date else None,
            "last_review_date": last_date.isoformat() if last_date else None,
            "peak_month": peak_month,
        },
        "monthly": [
            {
                "month": (
                    f"{int(row['year']):04d}-{int(row['month']):02d}"
                    if row["year"] is not None and row["month"] is not None
                    else None
                ),
                "year": row["year"],
                "month_number": row["month"],
                "review_count": int(row["review_count"] or 0),
                **_rating_values(row),
            }
            for row in rows
        ],
        "seasonality": [
            {
                "month": month,
                **values,
                "avg_rating": (
                    sum(rating * values[f"star{rating}"] for rating in range(1, 6))
                    / sum(values[f"star{rating}"] for rating in range(1, 6))
                    if sum(values[f"star{rating}"] for rating in range(1, 6))
                    else None
                ),
            }
            for month, values in sorted(by_month.items())
        ],
        "feedback": feedback,
        "filters": {"start_month": start_month, "end_month": end_month},
    }


def _get_filtered_product_analytics(
    category: str,
    product_id: str,
    start_month: str | None,
    end_month: str | None,
    start_date: str | None,
    end_date: str | None,
    year: int | None,
    month: int | None,
    rating: int | None,
    verified_purchase: bool | None,
    vine: bool | None,
) -> dict[str, Any]:
    path = _category_path("mart_rating_proxy", category)
    where, parameters = _proxy_filters(
        path,
        category,
        product_id,
        start_date,
        end_date,
        year,
        month,
        rating,
        verified_purchase,
        vine,
        start_month,
        end_month,
    )
    rows = db._query(
        f"""
        SELECT year, month,
               SUM(review_count)::BIGINT AS review_count,
               SUM(review_count) FILTER (WHERE star_rating IS NOT NULL)::BIGINT
                   AS rating_count,
               SUM(review_count) FILTER (WHERE star_rating = 1)::BIGINT AS star1,
               SUM(review_count) FILTER (WHERE star_rating = 2)::BIGINT AS star2,
               SUM(review_count) FILTER (WHERE star_rating = 3)::BIGINT AS star3,
               SUM(review_count) FILTER (WHERE star_rating = 4)::BIGINT AS star4,
               SUM(review_count) FILTER (WHERE star_rating = 5)::BIGINT AS star5,
               SUM(review_count) FILTER (WHERE verified_purchase)::BIGINT
                   AS verified_count,
               SUM(review_count) FILTER (WHERE NOT verified_purchase)::BIGINT
                   AS unverified_count,
               MIN(review_date) AS first_review_date,
               MAX(review_date) AS last_review_date
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true)
        {where}
        GROUP BY year, month
        ORDER BY year, month
        """,
        parameters,
    )
    summary_path = _category_path("mart_product_summary", category)
    product_exists = db._query(
        """
        SELECT COUNT(*)::BIGINT AS product_count
        FROM read_parquet(?, hive_partitioning = false)
        WHERE product_id = ?
        """,
        [summary_path, product_id],
    )[0]["product_count"]
    if not product_exists:
        raise db.UnknownCategoryError(category)

    totals = _summary_values(rows)
    by_month: dict[int, dict[str, int]] = {}
    for row in rows:
        if row["month"] is None:
            continue
        month_number = int(row["month"])
        bucket = by_month.setdefault(
            month_number,
            {"review_count": 0, **{f"star{value}": 0 for value in range(1, 6)}},
        )
        bucket["review_count"] += int(row["review_count"] or 0)
        for value in range(1, 6):
            bucket[f"star{value}"] += int(row[f"star{value}"] or 0)

    feedback_path = _category_path("mart_product_feedback", category)
    feedback_conditions = ["category = ?", "product_id = ?"]
    feedback_parameters: list[Any] = [feedback_path, category, product_id]
    for condition, value in (
        ("review_date >= CAST(? AS DATE)", start_date),
        ("review_date <= CAST(? AS DATE)", end_date),
        ("YEAR(review_date) = ?", year),
        ("MONTH(review_date) = ?", month),
        ("star_rating = ?", rating),
        ("verified_purchase = ?", verified_purchase),
        ("vine = ?", vine),
    ):
        if value is not None:
            feedback_conditions.append(condition)
            feedback_parameters.append(value)
    if start_month is not None:
        feedback_conditions.append(
            "(YEAR(review_date) * 100 + MONTH(review_date)) >= ?"
        )
        feedback_parameters.append(int(start_month.replace("-", "")))
    if end_month is not None:
        feedback_conditions.append(
            "(YEAR(review_date) * 100 + MONTH(review_date)) <= ?"
        )
        feedback_parameters.append(int(end_month.replace("-", "")))
    feedback = db._query(
        f"""
        SELECT review_id, review_date, review_headline, star_rating,
               helpful_votes, total_votes, verified_purchase
        FROM read_parquet(?, hive_partitioning = false)
        WHERE {" AND ".join(feedback_conditions)}
        ORDER BY helpful_votes DESC NULLS LAST,
                 review_date DESC NULLS LAST, review_id
        LIMIT 10
        """,
        feedback_parameters,
    )
    first_date = min(
        (row["first_review_date"] for row in rows if row["first_review_date"]),
        default=None,
    )
    last_date = max(
        (row["last_review_date"] for row in rows if row["last_review_date"]),
        default=None,
    )
    return {
        "category": category,
        "product_id": product_id,
        "summary": {
            **totals,
            "first_review_date": first_date.isoformat() if first_date else None,
            "last_review_date": last_date.isoformat() if last_date else None,
            "peak_month": (
                min(
                    by_month,
                    key=lambda value: (-by_month[value]["review_count"], value),
                )
                if by_month
                else None
            ),
        },
        "monthly": [
            {
                "month": (
                    f"{int(row['year']):04d}-{int(row['month']):02d}"
                    if row["year"] is not None and row["month"] is not None
                    else None
                ),
                "year": row["year"],
                "month_number": row["month"],
                "review_count": int(row["review_count"] or 0),
                **_rating_values(row),
            }
            for row in rows
        ],
        "seasonality": [
            {
                "month": month_number,
                **values,
                "avg_rating": (
                    sum(value * values[f"star{value}"] for value in range(1, 6))
                    / sum(values[f"star{value}"] for value in range(1, 6))
                    if sum(values[f"star{value}"] for value in range(1, 6))
                    else None
                ),
            }
            for month_number, values in sorted(by_month.items())
        ],
        "feedback": feedback,
        "filters": {
            "product_id": product_id,
            "start_date": start_date,
            "end_date": end_date,
            "year": year,
            "month": month,
            "rating": rating,
            "verified_purchase": verified_purchase,
            "vine": vine,
            "start_month": start_month,
            "end_month": end_month,
        },
    }


def get_review_quality(
    category: str,
    start_month: str | None = None,
    end_month: str | None = None,
    product_id: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    year: int | None = None,
    month: int | None = None,
    rating: int | None = None,
    verified_purchase: bool | None = None,
    vine: bool | None = None,
) -> dict[str, Any]:
    advanced_filters = (
        product_id,
        start_date,
        end_date,
        year,
        month,
        rating,
        verified_purchase,
        vine,
    )
    if any(value is not None for value in advanced_filters):
        return _get_filtered_review_quality(
            category,
            start_month,
            end_month,
            product_id,
            start_date,
            end_date,
            year,
            month,
            rating,
            verified_purchase,
            vine,
        )

    path = _category_path("mart_review_quality", category)
    where, parameters = _month_filter(start_month, end_month)
    where_sql = where.removeprefix(" WHERE ")
    filter_sql = f" AND {where_sql}" if where_sql else ""
    rows = db._query(
        f"""
        SELECT metric, bucket, dimension,
               SUM(review_count)::BIGINT AS review_count,
               SUM(rating_count)::BIGINT AS rating_count,
               SUM(rating_sum)::BIGINT AS rating_sum,
               SUM(helpful_votes_sum)::BIGINT AS helpful_votes_sum,
               SUM(total_votes_sum)::BIGINT AS total_votes_sum
        FROM read_parquet(?, hive_partitioning = false)
        WHERE category = ?{filter_sql}
        GROUP BY metric, bucket, dimension
        ORDER BY metric, bucket, dimension
        """,
        [path, category, *parameters],
    )
    trend_rows = db._query(
        f"""
        SELECT year, month,
               SUM(helpful_votes_sum)::BIGINT AS helpful_votes_sum,
               SUM(total_votes_sum)::BIGINT AS total_votes_sum
        FROM read_parquet(?, hive_partitioning = false)
        WHERE category = ? AND metric = 'helpfulness_rate'
          AND year IS NOT NULL AND month IS NOT NULL{filter_sql}
        GROUP BY year, month
        ORDER BY year, month
        """,
        [path, category, *parameters],
    )
    histogram = [
        {"bucket": row["bucket"], "review_count": int(row["review_count"] or 0)}
        for row in rows
        if row["metric"] == "helpful_histogram"
    ]
    bin_order = {
        "0": 0,
        "1": 1,
        "2-5": 2,
        "6-10": 3,
        "11-20": 4,
        "21+": 5,
        "missing": 6,
    }
    histogram.sort(key=lambda row: bin_order.get(row["bucket"], 99))
    helpfulness = next(
        (row for row in rows if row["metric"] == "helpfulness_rate"), None
    )
    helpfulness_rate = None
    if helpfulness and helpfulness["total_votes_sum"]:
        helpfulness_rate = int(helpfulness["helpful_votes_sum"] or 0) / int(
            helpfulness["total_votes_sum"]
        )

    def rating_groups(metric: str) -> list[dict[str, Any]]:
        return [
            {
                "group": row["dimension"],
                "review_count": int(row["review_count"] or 0),
                "avg_rating": (
                    int(row["rating_sum"] or 0) / int(row["rating_count"])
                    if row["rating_count"]
                    else None
                ),
            }
            for row in rows
            if row["metric"] == metric
        ]

    return {
        "category": category,
        "helpful_histogram": histogram,
        "helpfulness": {
            "helpful_votes_sum": (
                int(helpfulness["helpful_votes_sum"] or 0) if helpfulness else 0
            ),
            "total_votes_sum": (
                int(helpfulness["total_votes_sum"] or 0) if helpfulness else 0
            ),
            "rate": helpfulness_rate,
        },
        "helpfulness_trend": [
            {
                "month": f"{int(row['year']):04d}-{int(row['month']):02d}",
                "rate": (
                    int(row["helpful_votes_sum"] or 0) / int(row["total_votes_sum"])
                    if row["total_votes_sum"]
                    else None
                ),
            }
            for row in trend_rows
        ],
        "rating_by_verified": rating_groups("verified_rating"),
        "vine_comparison": rating_groups("vine_rating"),
        "filters": {"start_month": start_month, "end_month": end_month},
    }


def _get_filtered_review_quality(
    category: str,
    start_month: str | None,
    end_month: str | None,
    product_id: str | None,
    start_date: str | None,
    end_date: str | None,
    year: int | None,
    month: int | None,
    rating: int | None,
    verified_purchase: bool | None,
    vine: bool | None,
) -> dict[str, Any]:
    path = _category_path("mart_rating_proxy", category)
    where, parameters = _proxy_filters(
        path,
        category,
        product_id,
        start_date,
        end_date,
        year,
        month,
        rating,
        verified_purchase,
        vine,
        start_month,
        end_month,
    )
    rows = db._query(
        f"""
        SELECT
            GROUPING(helpful_bucket)::INTEGER AS bucket_group,
            GROUPING(year)::INTEGER AS year_group,
            GROUPING(verified_purchase)::INTEGER AS verified_group,
            GROUPING(vine)::INTEGER AS vine_group,
            helpful_bucket, year, month, verified_purchase, vine,
            SUM(review_count)::BIGINT AS review_count,
            SUM(review_count) FILTER (WHERE star_rating IS NOT NULL)::BIGINT
                AS rating_count,
            SUM(star_rating * review_count)::BIGINT AS rating_sum,
            SUM(helpful_votes_sum)::BIGINT AS helpful_votes_sum,
            SUM(total_votes_sum)::BIGINT AS total_votes_sum
        FROM read_parquet(?, hive_partitioning = false, union_by_name = true)
        {where}
        GROUP BY GROUPING SETS (
            (helpful_bucket), (year, month), (), (verified_purchase), (vine)
        )
        """,
        parameters,
    )
    total = next(
        row
        for row in rows
        if row["bucket_group"] == 1
        and row["year_group"] == 1
        and row["verified_group"] == 1
        and row["vine_group"] == 1
    )
    histogram = [
        {
            "bucket": row["helpful_bucket"],
            "review_count": int(row["review_count"] or 0),
        }
        for row in rows
        if row["bucket_group"] == 0
    ]
    bin_order = {
        "0": 0,
        "1": 1,
        "2-5": 2,
        "6-10": 3,
        "11-20": 4,
        "21+": 5,
        "missing": 6,
    }
    histogram.sort(key=lambda row: bin_order.get(row["bucket"], 99))
    trends = [
        row
        for row in rows
        if row["year_group"] == 0
        and row["year"] is not None
        and row["month"] is not None
    ]

    def groups(group_name: str) -> list[dict[str, Any]]:
        grouping_key = (
            "verified_group" if group_name == "verified_rating" else "vine_group"
        )
        dimension_key = (
            "verified_purchase" if group_name == "verified_rating" else "vine"
        )
        label = (
            (lambda value: "verified" if value else "unverified")
            if group_name == "verified_rating"
            else (lambda value: "vine" if value else "non_vine")
        )
        return [
            {
                "group": label(row[dimension_key]),
                "review_count": int(row["review_count"] or 0),
                "avg_rating": (
                    int(row["rating_sum"] or 0) / int(row["rating_count"])
                    if row["rating_count"]
                    else None
                ),
            }
            for row in rows
            if row[grouping_key] == 0 and row[dimension_key] is not None
        ]

    helpful_sum = int(total["helpful_votes_sum"] or 0)
    total_sum = int(total["total_votes_sum"] or 0)
    return {
        "category": category,
        "helpful_histogram": histogram,
        "helpfulness": {
            "helpful_votes_sum": helpful_sum,
            "total_votes_sum": total_sum,
            "rate": helpful_sum / total_sum if total_sum else None,
        },
        "helpfulness_trend": [
            {
                "month": f"{int(row['year']):04d}-{int(row['month']):02d}",
                "rate": (
                    int(row["helpful_votes_sum"] or 0) / int(row["total_votes_sum"])
                    if row["total_votes_sum"]
                    else None
                ),
            }
            for row in sorted(trends, key=lambda row: (row["year"], row["month"]))
        ],
        "rating_by_verified": groups("verified_rating"),
        "vine_comparison": groups("vine_rating"),
        "filters": {
            "product_id": product_id,
            "start_date": start_date,
            "end_date": end_date,
            "year": year,
            "month": month,
            "rating": rating,
            "verified_purchase": verified_purchase,
            "vine": vine,
            "start_month": start_month,
            "end_month": end_month,
        },
    }


def get_category_word_cloud(category: str, limit: int = 100) -> list[dict[str, Any]]:
    path = _optional_category_path("mart_word_cloud", category)
    if path is None:
        return []
    return db._query(
        """
        SELECT word, weight
        FROM read_parquet(?, hive_partitioning = false)
        ORDER BY weight DESC, word
        LIMIT ?
        """,
        [path, limit],
    )


def encode_review_cursor(review_date: Any, review_id: str) -> str:
    payload = {
        "review_date": review_date.isoformat() if review_date else None,
        "review_id": review_id,
    }
    return (
        base64.urlsafe_b64encode(
            json.dumps(payload, separators=(",", ":")).encode("utf-8")
        )
        .decode("ascii")
        .rstrip("=")
    )


def decode_review_cursor(cursor: str) -> tuple[str | None, str]:
    try:
        encoded = cursor.encode("ascii")
        payload = json.loads(
            base64.b64decode(
                encoded + b"=" * (-len(encoded) % 4),
                altchars=b"-_",
                validate=True,
            )
        )
        review_date = payload["review_date"]
        review_id = payload["review_id"]
        if review_date is not None and (
            not isinstance(review_date, str)
            or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", review_date)
        ):
            raise ValueError("Invalid cursor date")
        if (
            review_date is not None
            and date.fromisoformat(review_date).isoformat() != review_date
        ):
            raise ValueError("Invalid cursor date")
        if not isinstance(review_id, str) or not review_id:
            raise ValueError("Invalid cursor review_id")
        return review_date, review_id
    except (
        UnicodeError,
        ValueError,
        TypeError,
        KeyError,
        json.JSONDecodeError,
        binascii.Error,
    ) as exc:
        raise ValueError("cursor is invalid") from exc


def get_reviews_page(
    category: str,
    product_id: str | None = None,
    rating: int | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    cursor: str | None = None,
    page_size: int = 50,
    year: int | None = None,
    month: int | None = None,
    verified_purchase: bool | None = None,
    vine: bool | None = None,
    start_month: str | None = None,
    end_month: str | None = None,
) -> dict[str, Any]:
    path = _optional_category_path("mart_review_detail", category)
    if path is None:
        return {
            "category": category,
            "items": [],
            "has_more": False,
            "next_cursor": None,
            "supported": False,
            "status": "not_supported",
        }
    conditions = ["category = ?"]
    parameters: list[Any] = [path, category]
    if product_id is not None:
        conditions.append("product_id = ?")
        parameters.append(product_id)
    if rating is not None:
        conditions.append("star_rating = ?")
        parameters.append(rating)
    if start_date is not None:
        conditions.append("review_date >= CAST(? AS DATE)")
        parameters.append(start_date)
    if end_date is not None:
        conditions.append("review_date <= CAST(? AS DATE)")
        parameters.append(end_date)
    if start_month is not None:
        conditions.append("(YEAR(review_date) * 100 + MONTH(review_date)) >= ?")
        parameters.append(int(start_month.replace("-", "")))
    if end_month is not None:
        conditions.append("(YEAR(review_date) * 100 + MONTH(review_date)) <= ?")
        parameters.append(int(end_month.replace("-", "")))
    if year is not None:
        conditions.append("YEAR(review_date) = ?")
        parameters.append(year)
    if month is not None:
        conditions.append("MONTH(review_date) = ?")
        parameters.append(month)
    if verified_purchase is not None:
        conditions.append("verified_purchase = ?")
        parameters.append(verified_purchase)
    if vine is not None:
        conditions.append("vine = ?")
        parameters.append(vine)

    decoded_cursor = decode_review_cursor(cursor) if cursor else None
    if decoded_cursor:
        cursor_date, cursor_id = decoded_cursor
        if cursor_date is None:
            conditions.append("review_date IS NULL AND COALESCE(review_id, '') > ?")
            parameters.append(cursor_id)
        else:
            conditions.append(
                "(review_date < CAST(? AS DATE) "
                "OR (review_date = CAST(? AS DATE) AND COALESCE(review_id, '') > ?) "
                "OR review_date IS NULL)"
            )
            parameters.extend([cursor_date, cursor_date, cursor_id])

    rows = db._query(
        f"""
        SELECT review_id, review_date, product_id, short_name,
               product_title, star_rating, review_headline,
               LEFT(COALESCE(review_body, ''), 500) AS body_excerpt,
               verified_purchase, helpful_votes
        FROM read_parquet(?, hive_partitioning = false)
        WHERE {" AND ".join(conditions)}
        ORDER BY review_date DESC NULLS LAST, COALESCE(review_id, '') ASC
        LIMIT ?
        """,
        [*parameters, page_size + 1],
    )
    has_more = len(rows) > page_size
    items = rows[:page_size]
    next_cursor = None
    if has_more and items:
        last = items[-1]
        next_cursor = encode_review_cursor(last["review_date"], last["review_id"])
    for item in items:
        if item["review_date"] is not None:
            item["review_date"] = item["review_date"].isoformat()
    return {
        "category": category,
        "filters": {
            "product_id": product_id,
            "rating": rating,
            "start_date": start_date,
            "end_date": end_date,
            "year": year,
            "month": month,
            "verified_purchase": verified_purchase,
            "vine": vine,
            "start_month": start_month,
            "end_month": end_month,
        },
        "page_size": page_size,
        "items": items,
        "has_more": has_more,
        "next_cursor": next_cursor,
    }


def get_rating_proxy(
    category: str,
    product_id: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    year: int | None = None,
    month: int | None = None,
    rating: int | None = None,
    verified_purchase: bool | None = None,
    vine: bool | None = None,
    start_month: str | None = None,
    end_month: str | None = None,
) -> dict[str, Any]:
    path = _category_path("mart_rating_proxy", category)
    where, parameters = _proxy_filters(
        path,
        category,
        product_id,
        start_date,
        end_date,
        year,
        month,
        rating,
        verified_purchase,
        vine,
        start_month,
        end_month,
    )

    distribution = db._query(
        f"""
        SELECT sentiment, SUM(review_count)::BIGINT AS review_count
        FROM read_parquet(?, hive_partitioning = false)
        {where}
        GROUP BY sentiment
        ORDER BY CASE sentiment
            WHEN 'positive' THEN 1 WHEN 'neutral' THEN 2
            WHEN 'negative' THEN 3 ELSE 4 END
        """,
        parameters,
    )
    monthly = db._query(
        f"""
        SELECT year, month, sentiment,
               SUM(review_count)::BIGINT AS review_count
        FROM read_parquet(?, hive_partitioning = false)
        {where} {"AND" if where else "WHERE"} year IS NOT NULL AND month IS NOT NULL
        GROUP BY year, month, sentiment
        ORDER BY year, month, sentiment
        """,
        parameters,
    )
    return {
        "category": category,
        "label": "rating-based, không phải NLP",
        "distribution": [
            {"sentiment": row["sentiment"], "review_count": int(row["review_count"])}
            for row in distribution
        ],
        "monthly": [
            {
                "year": int(row["year"]),
                "month": int(row["month"]),
                "sentiment": row["sentiment"],
                "review_count": int(row["review_count"]),
            }
            for row in monthly
        ],
        "filters": {
            "product_id": product_id,
            "start_date": start_date,
            "end_date": end_date,
            "year": year,
            "month": month,
            "rating": rating,
            "verified_purchase": verified_purchase,
            "vine": vine,
            "start_month": start_month,
            "end_month": end_month,
        },
    }
