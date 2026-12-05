from pathlib import Path

import duckdb
import pandas as pd

from pipeline.gold.aggregations import process_dashboard_aggregations_by_category
from pipeline.gold.features import process_nlp_features_by_category
from pipeline.gold.product_dimension import build_dim_product_by_category


def test_ac_003_05_current_gold_api_creates_features_and_aggregations(tmp_path: Path):
    silver_path = tmp_path / "silver" / "category=Books" / "part_00000.parquet"
    silver_path.parent.mkdir(parents=True)
    silver_rows = pd.DataFrame(
        {
            "review_id": ["R1", "R2"],
            "customer_id": ["C1", "C2"],
            "product_id": ["P1", "P1"],
            "product_title": ["Item A", "Item A"],
            "star_rating": [5, 4],
            "helpful_votes": [8, 2],
            "total_votes": [10, 4],
            "vine": [False, False],
            "verified_purchase": [True, True],
            "review_date": ["2026-01-10", "2026-01-15"],
            "review_headline": ["Good", "Very good"],
            "review_body": ["A useful item", "A very useful item"],
        }
    )
    silver_rows.iloc[[0]].to_parquet(silver_path, index=False)
    silver_part_two = silver_path.with_name("part_00001.parquet")
    silver_rows.iloc[[1]].to_parquet(silver_part_two, index=False)
    con = duckdb.connect(database=":memory:")
    try:
        dim_path = (
            tmp_path
            / "gold"
            / "dim_product"
            / "category=Books"
            / "part_00000.parquet"
        )
        build_dim_product_by_category(
            con,
            silver_path.parent / "*.parquet",
            "Books",
            dim_path,
        )
        dim_path_sql = str(dim_path).replace("'", "''")
        con.execute(
            "CREATE TEMP VIEW tmp_dim_product AS "
            f"SELECT * FROM read_parquet('{dim_path_sql}')"
        )
        rows = process_nlp_features_by_category(
            con,
            silver_path_pattern=str(silver_path.parent / "*.parquet"),
            category_name="Books",
            output_parquet_path=str(tmp_path / "gold" / "features.parquet"),
            min_body_len=0,
        )
        process_dashboard_aggregations_by_category(con, "Books")
        features = con.execute("SELECT * FROM tmp_nlp_features").df()
        product = con.execute(
            "SELECT * FROM tmp_product_stats WHERE product_id = 'P1'"
        ).df()
    finally:
        con.close()

    assert rows == 2
    assert {"body_len_chars", "is_helpful", "sentiment_label_from_rating"} <= set(
        features.columns
    )
    assert len(product) == 1
    assert product.iloc[0]["review_count"] == 2
    assert product.iloc[0]["avg_rating"] == 4.5
    assert product.iloc[0]["product_title"] == "Item A"
    assert product.iloc[0]["short_name"] == "Item A"
