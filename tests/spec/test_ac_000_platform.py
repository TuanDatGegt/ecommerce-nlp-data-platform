import duckdb
from datetime import datetime

from pipeline.bronze.processor import (
    add_metadata_columns,
    optimize_dataframe,
    process_and_save_chunk,
    validate_chunk,
)
from pipeline.dlq import DeadLetterQueue
from pipeline.gold.pipeline import run_category_pipeline
from pipeline.silver.cleaner import clean_review_dataframe
from pipeline.silver.pipeline import DROP_COLUMNS
from pipeline.silver.validator import create_validation_views
from pipeline.storage import PipelineStorage
from utils.checkpoint import load_manifest, save_manifest


def test_ac_000_01_pipeline_outputs_use_configured_data_root(
    tmp_path, monkeypatch, bronze_edge_case_df
):
    data_root = tmp_path / "configured-data-lake"
    monkeypatch.setattr("configs.settings.DATA_LAKE_PATH", data_root)
    monkeypatch.setattr(
        "pipeline.storage.pipeline_storage.DATA_LAKE_PATH", data_root
    )
    monkeypatch.setattr(
        "pipeline.gold.pipeline.DUCKDB_TEMP_DIR",
        str(data_root / "metadata" / "duckdb_temp"),
    )
    manifest_path = data_root / "metadata" / "processed_files.json"
    monkeypatch.setattr("configs.settings.MANIFEST_PATH", manifest_path)
    monkeypatch.setattr("utils.checkpoint.MANIFEST_PATH", manifest_path)

    storage = PipelineStorage()
    bronze_df = validate_chunk(
        add_metadata_columns(
            optimize_dataframe(bronze_edge_case_df.copy()),
            "fixture.tsv",
            "fixture-run",
        )
    )
    bronze_df["category"] = "Electronics"
    bronze_path = process_and_save_chunk(
        bronze_df, storage, "Electronics", 2026, "01", 0
    )

    con = duckdb.connect(database=":memory:")
    try:
        con.execute(
            "CREATE TABLE t_bronze AS SELECT * FROM read_parquet(?)",
            [str(bronze_path)],
        )
        create_validation_views(con, "t_bronze")
        silver_df = con.execute("SELECT * FROM v_silver_valid").df()
    finally:
        con.close()

    silver_df = clean_review_dataframe(
        silver_df.drop(columns=DROP_COLUMNS, errors="ignore")
    )
    silver_path = storage.write_parquet(
        silver_df, "silver/category=Electronics/part_00000.parquet"
    )

    result = run_category_pipeline("Electronics", storage, force=True)
    save_manifest({"fixture.tsv": True})

    gold_paths = [
        storage.get_full_path(
            "gold/nlp_features/category=Electronics/part_00000.parquet"
        ),
        storage.get_full_path(
            "gold/dim_product/category=Electronics/part_00000.parquet"
        ),
        *storage.list_files(
            "gold/dashboard/parts/category=Electronics", "*.parquet"
        ),
    ]
    written_paths = [bronze_path, silver_path, manifest_path, *gold_paths]

    assert result["status"] == "success"
    assert all(path.is_file() for path in written_paths)
    assert all(path.is_relative_to(data_root) for path in written_paths)
    assert load_manifest()["fixture.tsv"] is True


def test_ac_000_04_dlq_records_follow_jsonl_schema(tmp_path):
    storage = PipelineStorage(tmp_path / "data")
    output_path = DeadLetterQueue(storage).write_error(
        {"review_id": "bad-1"},
        layer="bronze",
        source_file="fixture.tsv",
        error_message="invalid rating",
        run_id="fixture-run",
    )

    assert output_path.suffix == ".jsonl"
    record = DeadLetterQueue(storage).read_errors("bronze")[0]
    assert set(record) == {"record", "layer", "reason", "run_id", "ts"}
    assert record["record"] == {"review_id": "bad-1"}
    assert record["layer"] == "bronze"
    assert record["reason"] == "invalid rating"
    assert record["run_id"] == "fixture-run"
    datetime.fromisoformat(record["ts"])
