## tests/test_e2e_pipeline.py
import pytest
import pandas as pd
from pathlib import Path

from pipeline.storage import PipelineStorage
from pipeline.bronze.processor import (
    add_metadata_columns,
    optimize_dataframe,
    validate_chunk,
    process_and_save_chunk,
)
from pipeline.silver.cleaner import clean_review_dataframe
from pipeline.silver.validator import create_validation_views
from pipeline.gold.features import process_nlp_features_by_category
from pipeline.gold.product_dimension import build_dim_product_by_category
from pipeline.gold.aggregations import process_dashboard_aggregations_by_category
import duckdb


@pytest.fixture
def mock_pipeline_storage(tmp_path: Path) -> PipelineStorage:
    """Khởi tạo PipelineStorage trên đĩa tạm pytest."""
    base_dir = tmp_path / "data"
    return PipelineStorage(base_dir=str(base_dir))


def test_e2e_pipeline_flow(mock_pipeline_storage: PipelineStorage):
    storage = mock_pipeline_storage

    # =========================================================================
    # STEP 1: DỮ LIỆU ĐẦU VÀO THÔ (RAW TSV MOCK)
    # =========================================================================
    raw_data = {
        "marketplace": ["US", "US", "US", "US"],
        "customer_id": ["C101", "C102", "C102", "C103"],
        "review_id": ["R1", "R2", "R2", "R3_BAD"],  # R2 bị trùng, R3_BAD rating vi phạm
        "product_id": ["P001", "P001", "P001", "P002"],
        "product_parent": ["100", "100", "100", "200"],
        "product_title": [
            "Wireless Mouse",
            "Wireless Mouse",
            "Wireless Mouse",
            "Keyboard",
        ],
        "product_category": [
            "Electronics",
            "Electronics",
            "Electronics",
            "Electronics",
        ],
        "star_rating": [5, 4, 4, 99],  # 99 -> Invalid
        "helpful_votes": ["10", "2", "2", "0"],
        "total_votes": ["10", "5", "5", "0"],
        "vine": ["N", "N", "N", "N"],
        "verified_purchase": ["Y", "Y", "Y", "N"],
        "review_headline": ["<b>Great item!</b>", "Good value", "Good value", "Bad"],
        "review_body": [
            "Fits perfectly &amp; works fast.",
            "Decent mouse.",
            "Decent mouse.",
            "Error body",
        ],
        "review_date": ["2026-01-10", "2026-01-12", "2026-01-12", "2026-01-15"],
    }
    df_raw = pd.DataFrame(raw_data)

    # =========================================================================
    # STEP 2: XỬ LÝ TẦNG BRONZE
    # =========================================================================
    df_opt = optimize_dataframe(df_raw)
    df_with_metadata = add_metadata_columns(df_opt, "mock_reviews.tsv", "test-batch")
    df_bronze = validate_chunk(df_with_metadata)
    df_bronze["category"] = "Electronics"

    bronze_path = process_and_save_chunk(
        df=df_bronze,
        storage=storage,
        category="Electronics",
        year=2026,
        month="01",
        chunk_idx=0,
    )
    assert bronze_path.exists()
    assert bronze_path.relative_to(storage.base_dir).as_posix() == (
        "bronze/category=Electronics/part_00000.parquet"
    )

    # =========================================================================
    # STEP 3: XỬ LÝ TẦNG SILVER (DUCKDB + CLEANER)
    # =========================================================================
    con = duckdb.connect(database=":memory:")
    con.execute(
        f"CREATE TABLE t_bronze AS SELECT * FROM read_parquet('{bronze_path}');"
    )

    create_validation_views(con, "t_bronze")

    valid_silver_df = con.execute("SELECT * FROM v_silver_valid").df()
    invalid_silver_df = con.execute("SELECT * FROM v_silver_invalid").df()

    # Bronze hiện lọc rating 99 trước khi ghi; Silver không nhận bản ghi lỗi.
    assert len(invalid_silver_df) == 0

    # R1 và R2 đạt chuẩn (R2 trùng đã bị Bronze khử) -> 2 bản ghi hợp lệ
    assert len(valid_silver_df) == 2

    # ทำ sạch văn bản
    clean_silver_df = clean_review_dataframe(valid_silver_df)

    silver_path = storage.save_parquet(
        clean_silver_df,
        "silver/reviews/year=2026/month=01/category=Electronics/part_00000.parquet",
    )
    assert silver_path.exists()

    # =========================================================================
    # STEP 4: XỬ LÝ TẦNG GOLD (FEATURES + AGGREGATIONS)
    # =========================================================================
    con.execute(
        f"CREATE TABLE t_silver AS SELECT * FROM read_parquet('{silver_path}');"
    )

    gold_path = storage.get_full_path(
        "gold/nlp_features/category=Electronics/part_00000.parquet"
    )
    rows = process_nlp_features_by_category(
        con,
        silver_path_pattern=str(silver_path),
        category_name="Electronics",
        output_parquet_path=str(gold_path),
        min_body_len=0,
    )
    dim_product_path = (
        storage.get_full_path(
            "gold/dim_product/category=Electronics/part_00000.parquet"
        )
    )
    build_dim_product_by_category(
        con,
        str(silver_path),
        "Electronics",
        dim_product_path,
    )
    dim_product_path_sql = str(dim_product_path).replace("'", "''")
    con.execute(
        "CREATE TEMP VIEW tmp_dim_product AS "
        f"SELECT * FROM read_parquet('{dim_product_path_sql}')"
    )
    process_dashboard_aggregations_by_category(con, "Electronics")

    fact_df = con.execute("SELECT * FROM tmp_nlp_features").df()
    agg_prod_df = con.execute("SELECT * FROM tmp_product_stats").df()

    # Kiểm tra Fact Features
    assert rows == 2
    assert "body_len_chars" in fact_df.columns
    assert "is_helpful" in fact_df.columns
    assert "sentiment_label_from_rating" in fact_df.columns
    assert set(fact_df["sentiment_label_from_rating"]) == {"positive"}

    # Kiểm tra Aggregations
    assert len(agg_prod_df) == 1  # 1 sản phẩm P001
    assert agg_prod_df["review_count"].iloc[0] == 2
    assert agg_prod_df["avg_rating"].iloc[0] == 4.5

    con.close()
