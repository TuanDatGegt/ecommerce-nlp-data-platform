import json

import duckdb
import pandas as pd
import pytest

from pipeline.bronze.processor import add_metadata_columns, optimize_dataframe
from pipeline.dlq import DeadLetterQueue
from pipeline.silver import bucketed
from pipeline.silver.pipeline import process_category
from pipeline.storage import PipelineStorage
from pipeline.silver.validator import create_validation_views
from utils.metrics import PipelineMetrics


def _process_fixture_category(
    tmp_path, data, category="Electronics", bucket_count=None, lake_name="lake"
):
    storage = PipelineStorage(tmp_path / lake_name)
    storage.write_parquet(
        data, f"bronze/category={category}/part_00000.parquet"
    )
    dlq = DeadLetterQueue(storage)
    con = duckdb.connect(database=":memory:")
    try:
        result = process_category(
            con,
            storage,
            dlq,
            storage.get_full_path("bronze"),
            category,
            f"silver/category={category}/part_00000.parquet",
            False,
            bucket_count=bucket_count,
        )
    finally:
        con.close()
    return storage, result, dlq.read_errors("silver")


def _prepare_silver_input(data):
    return add_metadata_columns(
        optimize_dataframe(data.copy()),
        "fixture.tsv",
        "fixture-run",
    )


def test_ac_002_silver_fixture_writes_each_invalid_row_with_spec_reason(
    tmp_path, bronze_edge_case_df
):
    storage, result, errors = _process_fixture_category(
        tmp_path, _prepare_silver_input(bronze_edge_case_df)
    )

    reason_counts = pd.Series([error["reason"] for error in errors]).value_counts()
    assert reason_counts.to_dict() == {
        "RATING_OUT_OF_RANGE": 1,
        "VOTES_INCONSISTENT": 1,
        "NULL_PRODUCT_ID": 1,
        "NULL_REVIEW_BODY": 1,
        "NULL_REVIEW_ID": 1,
    }
    assert result["invalid"] == len(errors) == 5
    assert result["bronze"] == (
        result["written"] + result["invalid"] + result["dups"]
    )
    silver = storage.read_parquet(
        "silver/category=Electronics/part_00000.parquet"
    )
    assert set(silver["review_id"]) == {"R_DUP", "R_HTML"}
    assert silver.loc[silver["review_id"] == "R_DUP", "review_body"].iloc[0] == (
        "newer duplicate review body"
    )


def test_ac_002_silver_fixture_with_over_1000_errors_writes_them_all(
    tmp_path, bronze_edge_case_df
):
    invalid_row = bronze_edge_case_df.iloc[[0]]
    invalid_rows = pd.concat([invalid_row] * 1_001, ignore_index=True)
    invalid_rows["review_id"] = [f"R_BAD_{index}" for index in range(1_001)]

    _, result, errors = _process_fixture_category(
        tmp_path, _prepare_silver_input(invalid_rows)
    )

    assert result["invalid"] == 1_001
    assert len(errors) == 1_001
    assert {error["reason"] for error in errors} == {"RATING_OUT_OF_RANGE"}


def test_ac_002_silver_clean_fixture_writes_no_dlq(tmp_path, bronze_edge_case_df):
    clean_rows = bronze_edge_case_df[
        bronze_edge_case_df["review_id"].isin(["R_DUP", "R_HTML"])
    ].drop_duplicates("review_id")

    _, result, errors = _process_fixture_category(
        tmp_path, _prepare_silver_input(clean_rows)
    )

    assert result["invalid"] == 0
    assert errors == []


def test_ac_002_silver_metrics_balance_or_fail():
    metrics = PipelineMetrics()
    metrics.record_rows(
        rows_in=8,
        rows_out=2,
        rows_dlq=5,
        rows_deduped=1,
        rows_filtered_lang=0,
    )

    metrics.assert_balanced()
    summary = metrics.summary()
    assert summary["rows_in"] == 8
    assert summary["rows_out"] == 2
    assert summary["rows_dlq"] == 5
    assert summary["rows_deduped"] == 1
    assert summary["rows_filtered_lang"] == 0

    unbalanced = PipelineMetrics()
    unbalanced.record_rows(rows_in=8, rows_out=2, rows_dlq=4, rows_deduped=1)
    with pytest.raises(ValueError, match="do not balance"):
        unbalanced.assert_balanced()


def _deduplicate(data):
    con = duckdb.connect(database=":memory:")
    try:
        con.register("t_bronze", pd.DataFrame(data))
        outputs = []
        for _ in range(2):
            create_validation_views(con, "t_bronze")
            outputs.append(
                con.execute(
                    """
                    SELECT batch_id, review_date, review_body
                    FROM v_silver_valid
                    """
                ).df()
            )
        return outputs
    finally:
        con.close()


def test_ac_002_03_dedup_prefers_newest_ingest_time():
    rows = {
        "review_id": ["R_DUP", "R_DUP"],
        "product_id": ["P1", "P1"],
        "star_rating": [5, 5],
        "helpful_votes": [1, 1],
        "total_votes": [2, 2],
        "review_body": ["newer review date", "newer ingestion"],
        "review_date": ["2026-03-01", "2026-01-01"],
        "ingest_time": ["2026-01-01T10:00:00+00:00", "2026-01-02T10:00:00+00:00"],
        "batch_id": ["z-batch", "a-batch"],
    }

    outputs = _deduplicate(rows)

    assert outputs[0].equals(outputs[1])
    assert outputs[0].iloc[0]["review_body"] == "newer ingestion"


def test_ac_002_03_dedup_equal_ingest_time_has_stable_tie_break():
    rows = {
        "review_id": ["R_DUP", "R_DUP"],
        "product_id": ["P1", "P1"],
        "star_rating": [5, 5],
        "helpful_votes": [1, 1],
        "total_votes": [2, 2],
        "review_body": ["batch one", "batch two"],
        "review_date": ["2026-03-01", "2026-01-01"],
        "ingest_time": ["2026-01-02T10:00:00+00:00"] * 2,
        "batch_id": ["b1", "b2"],
    }

    forward = _deduplicate(rows)
    reversed_input = _deduplicate(
        {column: values[::-1] for column, values in rows.items()}
    )

    assert forward[0].equals(forward[1])
    assert reversed_input[0].equals(reversed_input[1])
    assert forward[0].equals(reversed_input[0])
    assert forward[0].iloc[0]["batch_id"] == "b2"


def _silver_content_hash(storage, category="Electronics"):
    output_dir = storage.get_full_path(f"silver/category={category}")
    return bucketed.content_sha256(sorted(output_dir.glob("part_*.parquet")))


def test_ac_002_04_bucketed_output_matches_unbucketed_content(
    tmp_path, bronze_edge_case_df
):
    data = _prepare_silver_input(bronze_edge_case_df)
    unbucketed_storage, unbucketed_result, unbucketed_errors = _process_fixture_category(
        tmp_path, data, lake_name="unbucketed"
    )
    bucketed_storage, bucketed_result, bucketed_errors = _process_fixture_category(
        tmp_path, data, bucket_count=2, lake_name="bucketed"
    )
    bucketed_hash = _silver_content_hash(bucketed_storage)
    con = duckdb.connect(database=":memory:")
    try:
        repeated_result = process_category(
            con,
            bucketed_storage,
            DeadLetterQueue(bucketed_storage),
            bucketed_storage.get_full_path("bronze"),
            "Electronics",
            "silver/category=Electronics/part_00000.parquet",
            True,
            bucket_count=2,
        )
    finally:
        con.close()

    assert unbucketed_result["bronze"] == bucketed_result["bronze"] == 8
    assert unbucketed_result["invalid"] == bucketed_result["invalid"] == 5
    assert unbucketed_result["dups"] == bucketed_result["dups"] == 1
    assert unbucketed_result["written"] == bucketed_result["written"] == 2
    assert len(unbucketed_errors) == len(bucketed_errors) == 5
    assert _silver_content_hash(unbucketed_storage) == bucketed_hash
    assert repeated_result["written"] == bucketed_result["written"] == 2
    assert _silver_content_hash(bucketed_storage) == bucketed_hash
    silver = pd.concat(
        [
            pd.read_parquet(path)
            for path in bucketed_storage.get_full_path(
                "silver/category=Electronics"
            ).glob("part_*.parquet")
        ],
        ignore_index=True,
    )
    assert "category" not in silver.columns
    assert silver["review_id"].is_unique
    assert silver.loc[silver["review_id"] == "R_DUP", "review_body"].iloc[0] == (
        "newer duplicate review body"
    )


def test_ac_002_04_bucketed_checkpoint_resumes_completed_buckets(
    tmp_path, monkeypatch, bronze_edge_case_df, caplog
):
    storage = PipelineStorage(tmp_path / "resume")
    storage.write_parquet(
        _prepare_silver_input(bronze_edge_case_df),
        "bronze/category=Electronics/part_00000.parquet",
    )
    dlq = DeadLetterQueue(storage)
    con = duckdb.connect(database=":memory:")
    process_args = (
        con,
        storage,
        dlq,
        storage.get_full_path("bronze"),
        "Electronics",
        "silver/category=Electronics/part_00000.parquet",
        False,
    )
    original_process_bucket = bucketed._process_bucket
    failed_once = False

    def fail_before_second_bucket(*args, **kwargs):
        nonlocal failed_once
        if args[0] == 1 and not failed_once:
            failed_once = True
            raise RuntimeError("simulated bucket failure")
        return original_process_bucket(*args, **kwargs)

    try:
        monkeypatch.setattr(bucketed, "_process_bucket", fail_before_second_bucket)
        with pytest.raises(RuntimeError, match="simulated bucket failure"):
            process_category(*process_args, bucket_count=2)

        monkeypatch.setattr(bucketed, "_process_bucket", original_process_bucket)
        result = process_category(*process_args, bucket_count=2)
    finally:
        con.close()

    assert result["written"] == 2
    assert result["bronze"] == (
        result["written"] + result["invalid"] + result["dups"]
    )
    checkpoint_files = list(
        storage.get_full_path("metadata/silver_checkpoints/category=Electronics").glob(
            "*.json"
        )
    )
    assert len(checkpoint_files) == 1
    checkpoint = json.loads(checkpoint_files[0].read_text(encoding="utf-8"))
    assert checkpoint["promoted"] is True
    assert set(checkpoint["buckets"]) == {"0", "1"}
    assert "resume skip bucket=0" in caplog.text


def test_ac_002_04_bucketed_connection_applies_memory_settings(tmp_path):
    con = bucketed._connect(tmp_path / "duckdb-temp", "4.5GiB", 1)
    try:
        settings = bucketed._settings(con)
    finally:
        con.close()

    assert settings == {
        "memory_limit": "4.5 GiB",
        "threads": 1,
        "preserve_insertion_order": False,
        "max_temp_directory_size": "50.0 GiB",
    }


def test_ac_002_04_bucketed_all_invalid_category_is_complete_and_skipped(
    tmp_path, bronze_edge_case_df
):
    invalid_rows = _prepare_silver_input(bronze_edge_case_df)
    invalid_rows["star_rating"] = 0
    storage, result, errors = _process_fixture_category(
        tmp_path, invalid_rows, bucket_count=2
    )
    con = duckdb.connect(database=":memory:")
    try:
        rerun = process_category(
            con,
            storage,
            DeadLetterQueue(storage),
            storage.get_full_path("bronze"),
            "Electronics",
            "silver/category=Electronics/part_00000.parquet",
            False,
            bucket_count=2,
        )
    finally:
        con.close()

    assert result["written"] == 0
    assert result["invalid"] == len(errors) == 8
    assert rerun is None
    assert not list(
        storage.get_full_path("silver/category=Electronics").glob("part_*.parquet")
    )
    assert storage.get_full_path(
        "silver/category=Electronics/_silver_manifest.json"
    ).is_file()


def test_ac_002_04_content_hash_ignores_part_file_boundaries(tmp_path):
    first = pd.DataFrame(
        {"review_id": ["R1", "R2"], "review_body": ["one", "two"]}
    )
    second = pd.DataFrame(
        {"review_id": ["R2", "R1"], "review_body": ["two", "one"]}
    )
    first_path = tmp_path / "first.parquet"
    second_left = tmp_path / "second-left.parquet"
    second_right = tmp_path / "second-right.parquet"
    first.to_parquet(first_path, index=False)
    second.iloc[[0]].to_parquet(second_left, index=False)
    second.iloc[[1]].to_parquet(second_right, index=False)

    assert bucketed.content_sha256([first_path]) == bucketed.content_sha256(
        [second_right, second_left]
    )
