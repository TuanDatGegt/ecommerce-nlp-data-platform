## tests/test_gold_pipeline.py
import duckdb
import pandas as pd
from pathlib import Path

from pipeline.gold.features import process_nlp_features_by_category
from pipeline.gold.aggregations import process_dashboard_aggregations_by_category
from pipeline.gold.product_dimension import build_dim_product_by_category


def _write_silver_fixture(tmp_path: Path, data: dict) -> Path:
    silver_path = tmp_path / "silver" / "category=Electronics" / "part_00000.parquet"
    silver_path.parent.mkdir(parents=True)
    pd.DataFrame(data).to_parquet(silver_path, index=False)
    return silver_path


def test_gold_nlp_features(tmp_path: Path):
    con = duckdb.connect(database=":memory:")
    try:
        silver_path = _write_silver_fixture(
            tmp_path,
            {
                "review_id": ["R1", "R2"],
                "customer_id": ["C1", "C2"],
                "product_id": ["P1", "P1"],
                "product_title": ["Phone Case", "Phone Case"],
                "star_rating": [5, 2],
                "helpful_votes": [8, 1],
                "total_votes": [10, 2],
                "vine": [False, False],
                "verified_purchase": [True, True],
                "review_date": ["2026-01-15", "2026-01-20"],
                "review_headline": ["Awesome", "Bad"],
                "review_body": [
                    "Fits perfectly on my phone!",
                    "Broke after two days.",
                ],
            },
        )
        output_path = tmp_path / "gold" / "nlp_features.parquet"

        rows = process_nlp_features_by_category(
            con,
            silver_path_pattern=str(silver_path),
            category_name="Electronics",
            output_parquet_path=str(output_path),
            min_body_len=0,
        )
        features = con.execute("SELECT * FROM tmp_nlp_features").df()

        assert rows == 2
        assert len(features) == 2
        assert features["body_len_chars"].tolist() == [27, 21]
        assert features["sentiment_label_from_rating"].tolist() == [
            "positive",
            "negative",
        ]
        assert features["is_helpful"].tolist() == [True, False]
    finally:
        con.close()


def test_gold_dashboard_aggregations(tmp_path: Path):
    con = duckdb.connect(database=":memory:")
    try:
        silver_path = _write_silver_fixture(
            tmp_path,
            {
                "review_id": ["R1", "R2", "R3"],
                "customer_id": ["C1", "C2", "C3"],
                "product_id": ["P1", "P1", "P2"],
                "product_title": ["Item A", "Item A", "Item B"],
                "star_rating": [5, 4, 1],
                "helpful_votes": [10, 5, 0],
                "total_votes": [10, 5, 2],
                "vine": [False, False, False],
                "verified_purchase": [True, True, False],
                "review_date": ["2026-01-10", "2026-01-15", "2026-01-20"],
                "review_headline": ["H1", "H2", "H3"],
                "review_body": ["Body 1", "Body 2", "Body 3"],
            },
        )
        dim_path = (
            tmp_path
            / "gold"
            / "dim_product"
            / "category=Electronics"
            / "part_00000.parquet"
        )
        build_dim_product_by_category(
            con,
            silver_path.parent / "*.parquet",
            "Electronics",
            dim_path,
        )
        dim_path_sql = str(dim_path).replace("'", "''")
        con.execute(
            "CREATE TEMP VIEW tmp_dim_product AS "
            f"SELECT * FROM read_parquet('{dim_path_sql}')"
        )

        process_nlp_features_by_category(
            con,
            silver_path_pattern=str(silver_path),
            category_name="Electronics",
            output_parquet_path=str(tmp_path / "gold" / "features.parquet"),
            min_body_len=0,
        )
        process_dashboard_aggregations_by_category(con, "Electronics")

        product = con.execute(
            "SELECT * FROM tmp_product_stats WHERE product_id = 'P1'"
        ).df()
        assert len(product) == 1
        assert product.iloc[0]["review_count"] == 2
        assert product.iloc[0]["avg_rating"] == 4.5
    finally:
        con.close()
