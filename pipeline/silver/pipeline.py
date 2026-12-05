## pipeline/silver/pipeline.py
import argparse
import os
import time

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from utils.metrics import PipelineMetrics

from pipeline.storage import PipelineStorage
from pipeline.dlq import DeadLetterQueue
from pipeline.silver.bucketed import (
    PhaseRssMonitor,
    has_incomplete_checkpoint,
    process_bucketed_category,
)
from pipeline.silver.validator import create_validation_views
from pipeline.silver.cleaner import clean_review_table
from utils.logger import setup_logger

logger = setup_logger("silver_pipeline", "logs/silver_pipeline.log")

BATCH_ROWS = 100_000
MEMORY_LIMIT = os.getenv("SILVER_DUCKDB_MEMORY_LIMIT", "4.5GiB")
DUCKDB_THREADS = int(os.getenv("SILVER_DUCKDB_THREADS", "1"))
BUCKET_THRESHOLD_ROWS = 1_000_000
BUCKET_COUNT = 16

# Layout Data Lake (phẳng, chỉ phân vùng theo category):
#   bronze/category=<tên>/part_*.parquet   (nguồn)
#   silver/category=<tên>/part_*.parquet   (đầu ra)
BRONZE_REL = "bronze"
SILVER_OUT = "silver/category={cat}/part_00000.parquet"

# Cột KHÔNG ghi ra Silver. Chỉ bỏ ở bước ghi: validator/dedup vẫn dùng được ingest_time, review_date.
# category lấy từ tên thư mục; year/month không lưu ở Silver, Gold tự tính từ review_date.
DROP_COLUMNS = [
    "marketplace",
    "source_file",
    "ingest_time",
    "batch_id",
    "category",
    "year",
    "month",
]


def _arrow_reader(result):
    """DuckDB >= 1.4 dùng to_arrow_reader; bản cũ hơn dùng fetch_record_batch."""
    if hasattr(result, "to_arrow_reader"):
        return result.to_arrow_reader(BATCH_ROWS)
    return result.fetch_record_batch(BATCH_ROWS)


def discover_categories(bronze_dir):
    """Lấy danh sách category từ TÊN THƯ MỤC bronze/category=<tên>/ (không quét dữ liệu)."""
    return sorted(
        {
            p.parent.name.split("=", 1)[1]
            for p in bronze_dir.glob("category=*/*.parquet")
        }
    )


def _configure_connection(con, temp_dir):
    temp_dir.mkdir(parents=True, exist_ok=True)
    con.execute(f"SET memory_limit='{MEMORY_LIMIT}'")
    escaped_temp_dir = str(temp_dir).replace("'", "''")
    con.execute(f"SET temp_directory='{escaped_temp_dir}'")
    con.execute(f"SET threads={DUCKDB_THREADS}")
    con.execute("SET preserve_insertion_order=false")
    con.execute("SET max_temp_directory_size='50GiB'")


def process_category(
    con, storage, dlq, bronze_dir, cat, out_rel, force, bucket_count=None
):
    out_path = storage.get_full_path(out_rel)
    completion_marker = out_path.parent / "_silver_manifest.json"
    if (
        (out_path.exists() or completion_marker.exists())
        and not force
        and not has_incomplete_checkpoint(storage, cat)
    ):
        logger.info(f"[SKIP] {cat}: đã có {out_path.name} (dùng --force để chạy lại)")
        return None

    pattern = str(bronze_dir / f"category={cat}" / "*.parquet").replace("'", "''")
    monitor = PhaseRssMonitor(
        spill_dir=storage.get_full_path("metadata/duckdb_temp")
    )
    started_at = time.perf_counter()
    monitor.start()
    try:
        monitor.set_phase("count_bronze")
        con.execute(f"""
            CREATE OR REPLACE VIEW v_bronze_cat AS
            SELECT * FROM read_parquet('{pattern}', hive_partitioning=false, union_by_name=true)
        """)
        bronze_count = con.execute("SELECT COUNT(*) FROM v_bronze_cat").fetchone()[0]
        if bronze_count == 0:
            return None

        if bucket_count is not None or bronze_count > BUCKET_THRESHOLD_ROWS:
            return process_bucketed_category(
                storage=storage,
                bronze_dir=bronze_dir,
                category=cat,
                output_relative_path=out_rel,
                bronze_count=bronze_count,
                bucket_count=BUCKET_COUNT if bucket_count is None else bucket_count,
                memory_limit=MEMORY_LIMIT,
                threads=DUCKDB_THREADS,
                force=force,
                monitor=monitor,
                started_at=started_at,
            )
    finally:
        monitor.stop()

    if out_path.exists() and not force:
        logger.info(f"[SKIP] {cat}: đã có {out_path.name} (dùng --force để chạy lại)")
        return None

    # Validation + dedup CHỈ trên dữ liệu của category này
    create_validation_views(con, "v_bronze_cat")
    invalid_count = con.execute("SELECT COUNT(*) FROM v_silver_invalid").fetchone()[0]
    if invalid_count:
        def invalid_batches():
            reader = _arrow_reader(con.execute("SELECT * FROM v_silver_invalid"))
            for batch in reader:
                yield pa.Table.from_batches([batch]).to_pandas()

        dlq.write_error(
            data=invalid_batches(),
            layer="silver",
            source_file=f"bronze/category={cat}",
            error_message=f"[{cat}] Silver validation failed",
        )

    # Stream: DuckDB -> lô Arrow -> làm sạch -> ghi từng row group. RAM luôn ~ 1 lô.
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_name(out_path.name + ".tmp")
    tmp_path.unlink(missing_ok=True)  # dọn file dở dang của lần chạy trước
    all_cols = [r[0] for r in con.execute("DESCRIBE v_silver_valid").fetchall()]
    keep_cols = [c for c in all_cols if c not in DROP_COLUMNS]
    select_list = ", ".join('"{}"'.format(c.replace('"', '""')) for c in keep_cols)
    reader = _arrow_reader(
        con.execute(f"SELECT {select_list} FROM v_silver_valid ORDER BY review_id")
    )
    writer, written = None, 0
    try:
        for batch in reader:
            table = clean_review_table(pa.Table.from_batches([batch]))
            if writer is None:
                writer = pq.ParquetWriter(
                    str(tmp_path), table.schema, compression="snappy"
                )
            writer.write_table(table)
            written += table.num_rows
    except Exception:
        if writer is not None:
            writer.close()
            writer = None
        tmp_path.unlink(missing_ok=True)  # không để file dở dang khi lỗi giữa chừng
        raise
    finally:
        if writer is not None:
            writer.close()
    if tmp_path.exists():
        os.replace(tmp_path, out_path)  # chỉ đổi tên khi ghi xong

    dup_removed = bronze_count - invalid_count - written
    metrics = PipelineMetrics()
    metrics.record_rows(
        rows_in=bronze_count,
        rows_out=written,
        rows_dlq=invalid_count,
        rows_deduped=dup_removed,
        rows_filtered_lang=0,
    )
    metrics.assert_balanced()
    logger.info(
        f"[{cat}] bronze={bronze_count:,} | invalid={invalid_count:,} | "
        f"trùng review_id={dup_removed:,} | silver={written:,}"
    )
    return {
        "bronze": bronze_count,
        "invalid": invalid_count,
        "dups": dup_removed,
        "written": written,
        "filtered_lang": 0,
    }


def run_pipeline(force=False, only=None):
    logger.info("=============================================")
    logger.info("  STARTING SILVER PIPELINE (PER-CATEGORY, STREAMING)")
    logger.info("=============================================")

    storage = PipelineStorage()
    dlq = DeadLetterQueue(storage=storage)

    bronze_dir = storage.get_full_path(BRONZE_REL)
    if not bronze_dir.exists():
        logger.warning(f"Thư mục nguồn Bronze không tồn tại: {bronze_dir}")
        return

    available = discover_categories(bronze_dir)
    categories = [c for c in available if c in only] if only else available
    if only:
        missing = sorted(set(only) - set(available))
        if missing:
            logger.warning(
                f"Không thấy trong Bronze: {missing}. Đang có {len(available)} ngành."
            )
    logger.info(f"[DISCOVER] {len(categories)} ngành hàng")

    temp_dir = storage.get_full_path("metadata/duckdb_temp")
    temp_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(database=":memory:")
    _configure_connection(con, temp_dir)
    logger.info(
        "[Silver] DuckDB settings: %s",
        con.execute(
            """
            SELECT current_setting('memory_limit'),
                   current_setting('threads'),
                   current_setting('preserve_insertion_order'),
                   current_setting('max_temp_directory_size')
            """
        ).fetchone(),
    )

    totals = {
        "bronze": 0,
        "invalid": 0,
        "dups": 0,
        "written": 0,
        "filtered_lang": 0,
    }
    metrics = PipelineMetrics()
    failed = []
    try:
        for i, cat in enumerate(categories, 1):
            logger.info(f"--- ({i}/{len(categories)}) {cat} ---")
            try:
                res = process_category(
                    con,
                    storage,
                    dlq,
                    bronze_dir,
                    cat,
                    SILVER_OUT.format(cat=cat),  # đường dẫn TƯƠNG ĐỐI
                    force,
                )
            except Exception as e:  # 1 ngành lỗi không làm hỏng các ngành còn lại
                logger.error(f"[{cat}] THẤT BẠI: {e}", exc_info=True)
                failed.append(cat)
                continue
            if res:
                for k in totals:
                    totals[k] += res[k]
                metrics.record_rows(
                    rows_in=res["bronze"],
                    rows_out=res["written"],
                    rows_dlq=res["invalid"],
                    rows_deduped=res["dups"],
                    rows_filtered_lang=res["filtered_lang"],
                )
                metrics.assert_balanced()
    finally:
        con.close()

    logger.info("\n========= BRONZE TO SILVER EXECUTION SUMMARY =========")
    logger.info(f"Bronze (các ngành đã xử lý) : {totals['bronze']:,}")
    logger.info(f"Không hợp lệ -> DLQ         : {totals['invalid']:,}")
    logger.info(f"Trùng review_id đã loại     : {totals['dups']:,}")
    logger.info(f"Lọc ngôn ngữ                : {totals['filtered_lang']:,}")
    logger.info(f"Silver ghi thành công       : {totals['written']:,}")
    logger.info(
        "[METRICS] rows_in=%s rows_out=%s rows_dlq=%s rows_deduped=%s "
        "rows_filtered_lang=%s",
        metrics.rows_in,
        metrics.rows_out,
        metrics.rows_dlq,
        metrics.rows_deduped,
        metrics.rows_filtered_lang,
    )
    logger.info("=====================================================\n")

    if failed:
        raise RuntimeError(
            f"Silver pipeline lỗi ở {len(failed)} ngành: {failed}. Chạy lại để resume."
        )
    logger.info("=== HOÀN THÀNH SILVER PIPELINE ===")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Silver Layer Pipeline")
    ap.add_argument("--force", action="store_true", help="Ghi đè category đã có")
    ap.add_argument(
        "--only", help="Chỉ chạy các ngành, cách nhau bằng dấu phẩy: Apparel,Books"
    )
    a = ap.parse_args()
    run_pipeline(
        force=a.force,
        only={c.strip() for c in a.only.split(",")} if a.only else None,
    )
