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
def analytical_book_client(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> TestClient:
    gold_path = tmp_path / "gold"
    marts = gold_path / "marts"
    for name in (
        "mart_category_analytics",
        "mart_product_monthly",
        "mart_product_summary",
        "mart_review_quality",
        "mart_product_feedback",
        "mart_word_cloud",
        "mart_review_detail",
        "mart_rating_proxy",
        "mart_product_names",
        "mart_product_name_terms",
    ):
        (marts / name / "category=Tiny").mkdir(parents=True)
    monkeypatch.setattr(settings, "GOLD_DATA_PATH", gold_path)

    connection = duckdb.connect(":memory:")
    try:
        _write_parquet(
            connection,
            "category_analytics",
            """
            category VARCHAR, year INTEGER, month INTEGER, review_count BIGINT,
            rating_count BIGINT, star1 BIGINT, star2 BIGINT, star3 BIGINT,
            star4 BIGINT, star5 BIGINT, verified_count BIGINT,
            unverified_count BIGINT, vine_count BIGINT, non_vine_count BIGINT,
            helpful_votes_sum BIGINT, total_votes_sum BIGINT,
            first_review_date DATE, last_review_date DATE
            """,
            [
                ("Tiny", 2024, 1, 2, 2, 0, 0, 1, 0, 1, 1, 1, 0, 2, 3, 5, date(2024, 1, 5), date(2024, 1, 7)),
                ("Tiny", 2024, 2, 2, 2, 1, 0, 0, 1, 0, 1, 1, 2, 0, 0, 2, date(2024, 2, 2), date(2024, 2, 10)),
            ],
            marts / "mart_category_analytics" / "category=Tiny" / "part_00000.parquet",
        )
        _write_parquet(
            connection,
            "product_monthly",
            """
            category VARCHAR, product_id VARCHAR, product_title VARCHAR,
            short_name VARCHAR, year INTEGER, month INTEGER,
            review_count BIGINT, rating_count BIGINT, star1 BIGINT,
            star2 BIGINT, star3 BIGINT, star4 BIGINT, star5 BIGINT,
            verified_count BIGINT, unverified_count BIGINT, vine_count BIGINT,
            non_vine_count BIGINT, helpful_votes_sum BIGINT,
            total_votes_sum BIGINT, first_review_date DATE, last_review_date DATE
            """,
            [
                ("Tiny", "P1", "Original Charger", "Charger", 2024, 1, 2, 2, 0, 0, 1, 0, 1, 1, 1, 0, 2, 3, 5, date(2024, 1, 5), date(2024, 1, 7)),
                ("Tiny", "P1", "Original Charger", "Charger", 2024, 2, 1, 1, 1, 0, 0, 0, 0, 1, 0, 1, 0, 0, 0, date(2024, 2, 2), date(2024, 2, 2)),
                ("Tiny", "P2", "Original Cable", "Cable", 2024, 2, 1, 1, 0, 0, 0, 1, 0, 0, 1, 1, 0, 0, 2, date(2024, 2, 10), date(2024, 2, 10)),
            ],
            marts / "mart_product_monthly" / "category=Tiny" / "part_00000.parquet",
        )
        _write_parquet(
            connection,
            "product_summary",
            """
            category VARCHAR, product_id VARCHAR, product_title VARCHAR,
            short_name VARCHAR, review_count BIGINT, rating_count BIGINT,
            star1 BIGINT, star2 BIGINT, star3 BIGINT, star4 BIGINT,
            star5 BIGINT, verified_count BIGINT, unverified_count BIGINT,
            vine_count BIGINT, non_vine_count BIGINT, helpful_votes_sum BIGINT,
            total_votes_sum BIGINT, first_review_date DATE, last_review_date DATE
            """,
            [
                ("Tiny", "P1", "Original Charger", "Charger", 3, 3, 1, 0, 1, 0, 1, 2, 1, 1, 2, 3, 5, date(2024, 1, 5), date(2024, 2, 2)),
                ("Tiny", "P2", "Original Cable", "Cable", 1, 1, 0, 0, 0, 1, 0, 0, 1, 1, 0, 0, 2, date(2024, 2, 10), date(2024, 2, 10)),
            ],
            marts / "mart_product_summary" / "category=Tiny" / "part_00000.parquet",
        )
        _write_parquet(
            connection,
            "quality",
            """
            category VARCHAR, year INTEGER, month INTEGER, metric VARCHAR,
            bucket VARCHAR, dimension VARCHAR, review_count BIGINT,
            rating_count BIGINT, rating_sum BIGINT, helpful_votes_sum BIGINT,
            total_votes_sum BIGINT
            """,
            [
                ("Tiny", 2024, 1, "helpful_histogram", "1", None, 1, 1, 3, 1, 2),
                ("Tiny", 2024, 1, "helpful_histogram", "2-5", None, 1, 1, 5, 2, 3),
                ("Tiny", 2024, 1, "helpfulness_rate", None, "all", 2, 2, 8, 3, 5),
                ("Tiny", 2024, 1, "verified_rating", None, "verified", 1, 1, 5, 2, 3),
                ("Tiny", 2024, 1, "verified_rating", None, "unverified", 1, 1, 3, 1, 2),
                ("Tiny", 2024, 1, "vine_rating", None, "non_vine", 2, 2, 8, 3, 5),
                ("Tiny", 2024, 2, "helpful_histogram", "0", None, 2, 2, 5, 0, 2),
                ("Tiny", 2024, 2, "helpfulness_rate", None, "all", 2, 2, 5, 0, 2),
                ("Tiny", 2024, 2, "verified_rating", None, "verified", 1, 1, 1, 0, 0),
                ("Tiny", 2024, 2, "verified_rating", None, "unverified", 1, 1, 4, 0, 2),
                ("Tiny", 2024, 2, "vine_rating", None, "vine", 2, 2, 5, 0, 2),
            ],
            marts / "mart_review_quality" / "category=Tiny" / "part_00000.parquet",
        )
        _write_parquet(
            connection,
            "feedback",
            """
            category VARCHAR, product_id VARCHAR, review_id VARCHAR,
            review_date DATE, review_headline VARCHAR, star_rating INTEGER,
            helpful_votes INTEGER, total_votes INTEGER, verified_purchase BOOLEAN,
            vine BOOLEAN
            """,
            [
                ("Tiny", "P1", "R1", date(2024, 1, 5), "Helpful review", 5, 2, 3, True, False),
                ("Tiny", "P1", "R2", date(2024, 1, 7), "Useful review", 3, 1, 2, False, False),
            ],
            marts / "mart_product_feedback" / "category=Tiny" / "part_00000.parquet",
        )
        _write_parquet(
            connection,
            "names",
            "category VARCHAR, short_name VARCHAR, review_count BIGINT, product_count BIGINT",
            [("Tiny", "Charger", 3, 1), ("Tiny", "Cable", 1, 1)],
            marts / "mart_product_names" / "category=Tiny" / "part_00000.parquet",
        )
        _write_parquet(
            connection,
            "name_tokens",
            "category VARCHAR, token VARCHAR, weight BIGINT",
            [("Tiny", "charger", 3), ("Tiny", "cable", 1)],
            marts / "mart_product_name_terms" / "category=Tiny" / "part_00000.parquet",
        )
        _write_parquet(
            connection,
            "overview",
            """
            product_count BIGINT, category_count BIGINT, review_count BIGINT,
            rating_count BIGINT, star1 BIGINT, star2 BIGINT, star3 BIGINT,
            star4 BIGINT, star5 BIGINT, verified_count BIGINT,
            unverified_count BIGINT, vine_count BIGINT, non_vine_count BIGINT
            """,
            [(2, 1, 4, 4, 1, 0, 1, 1, 1, 2, 2, 2, 2)],
            marts / "mart_overview.parquet",
        )
        _write_parquet(
            connection,
            "text_terms",
            "word VARCHAR, weight BIGINT",
            [("charger", 9), ("cable", 4)],
            marts / "mart_word_cloud" / "category=Tiny" / "part_00000.parquet",
        )
        _write_parquet(
            connection,
            "review_detail",
            """
            review_id VARCHAR, category VARCHAR, product_id VARCHAR,
            product_title VARCHAR, short_name VARCHAR, review_date DATE,
            star_rating INTEGER, review_headline VARCHAR, review_body VARCHAR,
            verified_purchase BOOLEAN, vine BOOLEAN, helpful_votes INTEGER
            """,
            [
                ("R1", "Tiny", "P1", "Original Charger", "Charger", date(2024, 2, 2), 5, "Best", "Excellent charger.", True, False, 4),
                ("R2", "Tiny", "P1", "Original Charger", "Charger", date(2024, 1, 5), 4, "Long", "x" * 650, False, False, 2),
                ("R3", "Tiny", "P2", "Original Cable", "Cable", date(2024, 1, 5), 1, "Bad", "Poor cable.", True, True, 1),
                ("R4", "Tiny", "P1", "Original Charger", "Charger", None, 3, "Undated", "No date.", False, True, 0),
            ],
            marts / "mart_review_detail" / "category=Tiny" / "part_00000.parquet",
        )
        _write_parquet(
            connection,
            "rating_proxy",
            """
            category VARCHAR, product_id VARCHAR, review_date DATE,
            year INTEGER, month INTEGER, star_rating INTEGER,
            verified_purchase BOOLEAN, vine BOOLEAN, helpful_bucket VARCHAR,
            sentiment VARCHAR, review_count BIGINT, helpful_votes_sum BIGINT,
            total_votes_sum BIGINT
            """,
            [
                ("Tiny", "P1", date(2024, 2, 2), 2024, 2, 5, True, False, "2-5", "positive", 1, 2, 3),
                ("Tiny", "P1", date(2024, 1, 5), 2024, 1, 4, False, False, "1", "positive", 1, 1, 2),
                ("Tiny", "P2", date(2024, 1, 5), 2024, 1, 1, True, True, "1", "negative", 1, 1, 1),
                ("Tiny", "P1", None, None, None, 3, False, True, "0", "neutral", 1, 0, 0),
            ],
            marts / "mart_rating_proxy" / "category=Tiny" / "part_00000.parquet",
        )
    finally:
        connection.close()

    for mart_name in (
        "mart_word_cloud",
        "mart_review_detail",
        "mart_product_names",
        "mart_product_name_terms",
    ):
        (marts / mart_name / "category=Tiny" / ".enabled").write_text(
            "enabled\n", encoding="ascii"
        )

    return TestClient(app)


def test_analytical_book_endpoints_read_marts(
    analytical_book_client: TestClient,
) -> None:
    client = analytical_book_client
    assert client.get("/book/health").json()["marts_available"] is True
    assert client.get("/book/categories").json()["items"][0]["category"] == "Tiny"

    overview = client.get(
        "/book/overview",
        params={"start_month": "2024-01", "end_month": "2024-01"},
    ).json()
    assert overview["kpis"]["review_count"] == 2
    assert overview["kpis"]["avg_rating"] == 4.0
    assert overview["kpis"]["positive_rate"] == 50.0
    assert overview["kpis"]["verified_rate"] == 50.0
    assert overview["kpis"]["product_count"] == 2
    assert overview["monthly"] == [{"month": "2024-01", "review_count": 2}]

    category = client.get(
        "/book/category-explorer",
        params={"category": "Tiny", "min_reviews": 2, "start_month": "2024-01", "end_month": "2024-01"},
    ).json()
    assert category["summary"]["review_count"] == 2
    assert category["summary"]["negative_rate"] == 0.0
    assert category["summary"]["product_count"] == 1
    assert category["top_products"][0]["short_name"] == "Charger"
    assert category["word_cloud"][0]["weight"] == 3
    assert category["word_cloud_tokens"][0] == {"word": "charger", "weight": 3}

    suggestions = client.get(
        "/book/products/search",
        params={"category": "Tiny", "q": "charger"},
    ).json()
    assert suggestions["items"][0]["product_id"] == "P1"

    product = client.get(
        "/book/product",
        params={"category": "Tiny", "product_id": "P1"},
    ).json()
    assert product["summary"]["review_count"] == 3
    assert product["summary"]["avg_rating"] == 3.0
    assert product["summary"]["peak_month"] == 1
    assert product["feedback"][0]["review_id"] == "R1"

    empty_period = client.get(
        "/book/product",
        params={
            "category": "Tiny",
            "product_id": "P1",
            "start_month": "2025-01",
            "end_month": "2025-02",
        },
    )
    assert empty_period.status_code == 200
    assert empty_period.json()["summary"]["review_count"] == 0
    assert empty_period.json()["monthly"] == []

    quality = client.get(
        "/book/quality",
        params={"category": "Tiny", "start_month": "2024-01", "end_month": "2024-01"},
    ).json()
    assert quality["helpfulness"]["rate"] == 0.6
    assert quality["helpfulness_trend"] == [{"month": "2024-01", "rate": 0.6}]
    assert [row["bucket"] for row in quality["helpful_histogram"]] == ["1", "2-5"]
    terms = client.get(
        "/book/word-cloud", params={"category": "Tiny"}
    ).json()
    assert terms["top_k"] == 100
    assert terms["weight"] == "token_count"
    assert terms["items"][0] == {"word": "charger", "weight": 9}

    first_page = client.get(
        "/book/reviews",
        params={"category": "Tiny", "page_size": 2},
    ).json()
    assert [row["review_id"] for row in first_page["items"]] == ["R1", "R2"]
    assert first_page["has_more"] is True
    second_page = client.get(
        "/book/reviews",
        params={
            "category": "Tiny",
            "page_size": 2,
            "cursor": first_page["next_cursor"],
        },
    ).json()
    assert [row["review_id"] for row in second_page["items"]] == ["R3", "R4"]
    assert second_page["has_more"] is False
    filtered_reviews = client.get(
        "/book/reviews",
        params={
            "category": "Tiny",
            "product_id": "P1",
            "rating": 4,
            "start_date": "2024-01-05",
            "end_date": "2024-01-05",
        },
    ).json()
    assert [row["review_id"] for row in filtered_reviews["items"]] == ["R2"]
    assert len(filtered_reviews["items"][0]["body_excerpt"]) == 500
    assert client.get(
        "/book/reviews",
        params={"category": "Tiny", "start_date": "2024-02-30"},
    ).status_code == 422
    assert client.get(
        "/book/reviews",
        params={"category": "Tiny", "rating": 6},
    ).status_code == 422
    assert client.get(
        "/book/reviews",
        params={"category": "Tiny", "cursor": "not-a-cursor"},
    ).status_code == 422
    cross_filtered = client.get(
        "/book/reviews",
        params={
            "category": "Tiny",
            "product_id": "P1",
            "rating": 4,
            "year": 2024,
            "month": 1,
            "verified": "false",
            "vine": "false",
        },
    )
    assert [row["review_id"] for row in cross_filtered.json()["items"]] == ["R2"]

    proxy = client.get("/book/rating-proxy", params={"category": "Tiny"}).json()
    assert proxy["label"] == "rating-based, không phải NLP"
    assert proxy["distribution"] == [
        {"sentiment": "positive", "review_count": 2},
        {"sentiment": "neutral", "review_count": 1},
        {"sentiment": "negative", "review_count": 1},
    ]
    filtered_proxy = client.get(
        "/book/rating-proxy",
        params={
            "category": "Tiny",
            "product_id": "P1",
            "year": 2024,
            "month": 1,
            "rating": 4,
            "verified": "false",
            "vine": "false",
        },
    ).json()
    assert filtered_proxy["distribution"] == [
        {"sentiment": "positive", "review_count": 1}
    ]
    filtered_overview = client.get(
        "/book/overview",
        params={"rating": 4, "verified": "false"},
    ).json()
    assert filtered_overview["kpis"]["review_count"] == 1
    assert filtered_overview["kpis"]["product_count"] == 1
    assert filtered_overview["rating_distribution"][3]["review_count"] == 1
    filtered_category = client.get(
        "/book/category-explorer",
        params={
            "category": "Tiny",
            "rating": 4,
            "verified": "false",
            "min_reviews": 1,
        },
    ).json()
    assert filtered_category["summary"]["review_count"] == 1
    assert filtered_category["top_products"][0]["product_id"] == "P1"
    filtered_product = client.get(
        "/book/product",
        params={
            "category": "Tiny",
            "product_id": "P1",
            "rating": 4,
            "verified": "false",
        },
    ).json()
    assert filtered_product["summary"]["review_count"] == 1
    assert filtered_product["summary"]["avg_rating"] == 4.0
    filtered_quality = client.get(
        "/book/quality",
        params={"category": "Tiny", "rating": 4, "verified": "false"},
    ).json()
    assert filtered_quality["helpfulness"]["rate"] == 0.5
    assert filtered_quality["helpful_histogram"] == [
        {"bucket": "1", "review_count": 1}
    ]

    csv_export = client.get(
        "/book/reviews.csv",
        params={"category": "Tiny", "product_id": "P1", "limit": 1},
    )
    assert csv_export.status_code == 200
    assert csv_export.headers["x-export-truncated"] == "true"
    assert "review_id,review_date" in csv_export.text
    assert "R1" in csv_export.text
    assert client.get(
        "/book/reviews.csv", params={"category": "Tiny", "limit": 10001}
    ).status_code == 422
    assert client.get("/book/quality", params={"category": "Unknown"}).status_code == 404
    assert client.get(
        "/book/overview", params={"start_month": "2024-13"}
    ).status_code == 422
    assert client.get(
        "/book/products/search", params={"category": "Tiny", "q": " "}
    ).status_code == 422


def test_review_text_and_detail_endpoints_are_empty_when_disabled(
    analytical_book_client: TestClient,
) -> None:
    for mart_name in ("mart_word_cloud", "mart_review_detail"):
        marker = (
            Path(settings.GOLD_DATA_PATH)
            / "marts"
            / mart_name
            / "category=Tiny"
            / ".enabled"
        )
        marker.unlink()

    terms = analytical_book_client.get(
        "/book/word-cloud", params={"category": "Tiny"}
    )
    assert terms.status_code == 200
    assert terms.json()["items"] == []

    reviews = analytical_book_client.get(
        "/book/reviews", params={"category": "Tiny"}
    )
    assert reviews.status_code == 200
    assert reviews.json()["items"] == []
    assert reviews.json()["supported"] is False
    assert reviews.json()["status"] == "not_supported"


def test_analytical_book_pages_and_global_filter_controls_are_present() -> None:
    index = Path(__file__).resolve().parents[2] / "web" / "frontend" / "index.html"
    content = index.read_text(encoding="utf-8")
    assert content.count('class="chapter"') == 6
    assert content.count('class="slide-panel"') == 8
    assert 'class="filter-panel"' in content
    assert 'id="page-label">Slide 1 / 8' in content
    assert 'class="chapter reserved"' not in content
    assert 'id="previous-chapter"' in content
    assert 'id="next-chapter"' in content
    assert 'id="progress"' in content
    assert 'id="start-month"' in content
    assert 'id="end-month"' in content
    assert "10 · Từ thường gặp" in content
    assert "17 · Từ phổ biến" in content
    assert "22 · Reviews" in content
    assert "rating-based, không phải NLP" in content
    assert content.count("Cần chạy NLP") == 9
    assert 'id="review-export"' in content
    assert 'id="filter-vine"' in content
