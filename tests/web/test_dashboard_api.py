from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb
import pytest
from fastapi.testclient import TestClient

from configs import settings
from web.backend.main import app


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


@pytest.fixture
def dashboard_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    gold_path = tmp_path / "gold"
    dashboard_parts = gold_path / "dashboard" / "parts" / "category=Tiny"
    dim_product_parts = gold_path / "dim_product" / "category=Tiny"
    nlp_parts = gold_path / "nlp_features" / "category=Tiny"
    dashboard_parts.mkdir(parents=True)
    dim_product_parts.mkdir(parents=True)
    nlp_parts.mkdir(parents=True)
    monkeypatch.setattr(settings, "GOLD_DATA_PATH", gold_path)

    connection = duckdb.connect(":memory:")
    try:
        _write_parquet(
            connection,
            "monthly",
            """
            category VARCHAR, year INTEGER, month INTEGER, review_count BIGINT,
            avg_rating DOUBLE, star1 BIGINT, star2 BIGINT, star3 BIGINT,
            star4 BIGINT, star5 BIGINT, verified_pct DOUBLE, vine_pct DOUBLE,
            avg_helpful_votes DOUBLE, helpful_ratio DOUBLE, avg_review_len DOUBLE,
            avg_headline_len DOUBLE, unique_customers BIGINT, unique_products BIGINT
            """,
            [
                ("Tiny", 2024, 1, 2, 3.0, 1, 0, 0, 0, 1, 50.0, 0.0, 1.0, 20.0, 30.0, 5.0, 2, 2),
                ("Tiny", 2024, 2, 1, 5.0, 0, 0, 0, 0, 1, 100.0, 0.0, 2.0, 50.0, 40.0, 6.0, 1, 1),
            ],
            dashboard_parts / "cat_month_Tiny.parquet",
        )
        _write_parquet(
            connection,
            "verified",
            """
            category VARCHAR, verified_purchase BOOLEAN, vine BOOLEAN,
            review_count BIGINT, avg_rating DOUBLE
            """,
            [("Tiny", True, False, 2, 4.0), ("Tiny", False, False, 1, 1.0)],
            dashboard_parts / "rating_verified_Tiny.parquet",
        )
        _write_parquet(
            connection,
            "products",
            """
            category VARCHAR, product_id VARCHAR, product_title VARCHAR,
            review_count BIGINT, avg_rating DOUBLE, verified_pct DOUBLE,
            first_review_date DATE, last_review_date DATE
            """,
            [
                ("Tiny", "P1", "Product One", 12, 4.5, 75.0, date(2024, 1, 1), date(2024, 2, 1)),
                ("Tiny", "P2", "Product Two", 3, 3.0, 50.0, date(2024, 2, 2), date(2024, 2, 2)),
            ],
            dashboard_parts / "product_Tiny.parquet",
        )
        _write_parquet(
            connection,
            "dim_products",
            """
            product_id VARCHAR, category VARCHAR, product_title VARCHAR,
            short_name VARCHAR, name_rule VARCHAR, review_count BIGINT
            """,
            [
                ("P1", "Tiny", "Product One latest", "Charger", "brand_kind", 12),
                ("P2", "Tiny", "Product Two", "Case", "cut", 3),
                ("P3", "Tiny", "Another Charger", "Charger", "cut", 5),
            ],
            dim_product_parts / "part_00000.parquet",
        )
        _write_parquet(
            connection,
            "reviews",
            """
            review_id VARCHAR, product_id VARCHAR, product_title VARCHAR,
            review_date DATE, star_rating BIGINT, clean_headline VARCHAR,
            clean_body VARCHAR, helpful_votes BIGINT, total_votes BIGINT,
            verified_purchase BOOLEAN
            """,
            [
                ("R1", "P1", "Product One", date(2024, 1, 1), 4, "Older", "First review", 1, 2, True),
                ("R2", "P1", "Product One", date(2024, 1, 3), 5, "Newer", "Second review", 2, 3, False),
                ("R3", "P2", "Product Two", date(2024, 2, 2), 3, "Other", "Other review", 0, 1, True),
            ],
            nlp_parts / "part_00000.parquet",
        )
    finally:
        connection.close()

    return TestClient(app)


def test_dashboard_summary_and_gold_aggregations(dashboard_client: TestClient) -> None:
    client = dashboard_client

    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["gold_available"] is True
    assert health.json()["categories"] == 1

    categories = client.get("/categories").json()["items"]
    assert categories == [
        {
            "category": "Tiny",
            "review_count": 3,
            "avg_rating": 3.67,
            "verified_pct": 66.67,
        }
    ]

    summary = client.get("/categories/Tiny/summary").json()
    assert summary["review_count"] == 3
    assert summary["avg_rating"] == 3.67
    assert summary["verified_pct"] == 66.67
    assert summary["rating_counts"] == {"1": 1, "2": 0, "3": 0, "4": 0, "5": 2}

    january = client.get(
        "/categories/Tiny/summary",
        params={"start_month": "2024-01", "end_month": "2024-01"},
    ).json()
    assert january["review_count"] == 2
    assert january["avg_rating"] == 3.0

    distribution = client.get("/rating-distribution", params={"category": "Tiny"}).json()
    assert distribution["items"][0] == {
        "rating": 1,
        "review_count": 1,
        "percentage": 33.33,
    }
    assert distribution["items"][4]["percentage"] == 66.67

    trend = client.get("/trend", params={"category": "Tiny"}).json()["items"]
    assert [item["month"] for item in trend] == ["2024-01", "2024-02"]
    assert [item["review_count"] for item in trend] == [2, 1]

    products = client.get("/top-products", params={"category": "Tiny"}).json()["items"]
    assert [product["product_id"] for product in products] == ["P1"]
    assert products[0]["short_name"] == "Charger"
    assert products[0]["product_title"] == "Product One latest"

    word_cloud = client.get("/word-cloud", params={"category": "Tiny"}).json()
    assert word_cloud["weight"] == "review_count"
    assert word_cloud["items"][0] == {
        "short_name": "Charger",
        "weight": 17,
        "product_count": 2,
    }


def test_reviews_pagination_and_invalid_parameters(dashboard_client: TestClient) -> None:
    client = dashboard_client
    first_page = client.get(
        "/reviews",
        params={"product_id": "P1", "category": "Tiny", "page": 1, "page_size": 1},
    )
    assert first_page.status_code == 200
    assert first_page.json()["total"] == 2
    assert first_page.json()["items"][0]["review_id"] == "R2"

    second_page = client.get(
        "/reviews",
        params={"product_id": "P1", "category": "Tiny", "page": 2, "page_size": 1},
    )
    assert second_page.json()["items"][0]["review_id"] == "R1"

    january_reviews = client.get(
        "/reviews",
        params={
            "product_id": "P1",
            "category": "Tiny",
            "start_month": "2024-01",
            "end_month": "2024-01",
        },
    )
    assert january_reviews.json()["total"] == 2

    assert client.get("/categories/Unknown/summary").status_code == 404
    assert client.get("/top-products", params={"category": "Tiny", "min_reviews": 0}).status_code == 422
    assert client.get("/word-cloud", params={"category": "Tiny", "limit": 201}).status_code == 422
    assert client.get(
        "/reviews",
        params={"product_id": "P1", "category": "Tiny", "page_size": 101},
    ).status_code == 422
    assert client.get(
        "/categories/Tiny/summary",
        params={"start_month": "2024-02", "end_month": "2024-01"},
    ).status_code == 422
    assert client.get(
        "/trend",
        params={"category": "Tiny", "start_month": "2024-13"},
    ).status_code == 422
    assert client.get("/").status_code == 200
