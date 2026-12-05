import hashlib
from pathlib import Path
from queue import Queue

from pipeline.bronze.pipeline import process_single_file
from pipeline.storage import PipelineStorage


def test_ac_001_02_bronze_rerun_is_idempotent(
    tmp_path, monkeypatch, bronze_fixture_path
):
    data_root = tmp_path / "data-lake"
    monkeypatch.setattr(
        "pipeline.storage.pipeline_storage.DATA_LAKE_PATH", data_root
    )
    monkeypatch.setattr(
        "pipeline.bronze.pipeline.CHECKPOINT_PATH",
        data_root / "metadata" / "processed_files.json",
    )
    storage = PipelineStorage()
    metrics_queue = Queue()
    task = (str(bronze_fixture_path), metrics_queue)

    process_single_file(task)
    first_run_files = storage.list_files(
        "bronze/category=Electronics", "*.parquet"
    )
    assert len(first_run_files) == 1
    first_checksum = hashlib.sha256(first_run_files[0].read_bytes()).hexdigest()

    process_single_file(task)
    second_run_files = storage.list_files(
        "bronze/category=Electronics", "*.parquet"
    )
    second_checksum = hashlib.sha256(second_run_files[0].read_bytes()).hexdigest()

    assert second_run_files == first_run_files
    assert second_checksum == first_checksum
    assert Path(second_run_files[0]).is_relative_to(data_root)


def test_ac_001_bronze_fixture_covers_required_edge_cases(bronze_edge_case_df):
    assert len(bronze_edge_case_df) == 8
    assert "R_BAD_RATING" in set(bronze_edge_case_df["review_id"].dropna())
    assert "R_BAD_VOTES" in set(bronze_edge_case_df["review_id"].dropna())
    assert bronze_edge_case_df["review_id"].isna().any()
    assert bronze_edge_case_df["product_id"].isna().any()
    assert (bronze_edge_case_df["review_id"] == "R_DUP").sum() == 2
    assert "R_MALFORMED" not in set(bronze_edge_case_df["review_id"].dropna())
    assert "<p>" in bronze_edge_case_df.loc[
        bronze_edge_case_df["review_id"] == "R_HTML", "review_body"
    ].iloc[0]
