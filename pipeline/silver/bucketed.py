import hashlib
import heapq
import json
import logging
import os
import re
import shutil
import threading
import time
from pathlib import Path
from uuid import uuid4

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from pipeline.dlq import DeadLetterQueue
from pipeline.silver.cleaner import clean_review_table
from pipeline.silver.validator import create_validation_views
from pipeline.storage import PipelineStorage
from utils.metrics import PipelineMetrics

logger = logging.getLogger("silver_pipeline")

BATCH_ROWS = 100_000
DROP_COLUMNS = {
    "marketplace",
    "source_file",
    "ingest_time",
    "batch_id",
    "category",
    "year",
    "month",
}
BUCKET_ALGORITHM = "duckdb-hash-review-id-v1"


class PhaseRssMonitor:
    def __init__(
        self, spill_dir: Path | None = None, interval_seconds: float = 0.05
    ):
        self.interval_seconds = interval_seconds
        self.spill_dir = spill_dir
        self.phase_peaks: dict[str, int] = {}
        self.peak_spill_bytes = 0
        self.phase = "setup"
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._started = False
        self._stopped = False
        self._thread = threading.Thread(target=self._sample_loop, daemon=True)

    @staticmethod
    def _read_rss_bytes() -> int | None:
        try:
            with open("/proc/self/status", encoding="ascii") as status_file:
                for line in status_file:
                    if line.startswith("VmRSS:"):
                        return int(line.split()[1]) * 1024
        except (OSError, ValueError, IndexError):
            return None
        return None

    def _sample(self) -> None:
        rss_bytes = self._read_rss_bytes()
        with self._lock:
            if rss_bytes is not None:
                self.phase_peaks[self.phase] = max(
                    rss_bytes, self.phase_peaks.get(self.phase, 0)
                )
            if self.spill_dir and self.spill_dir.exists():
                size = 0
                for root, _, names in os.walk(self.spill_dir):
                    for name in names:
                        try:
                            size += (Path(root) / name).stat().st_size
                        except FileNotFoundError:
                            pass
                self.peak_spill_bytes = max(self.peak_spill_bytes, size)

    def _sample_loop(self) -> None:
        while not self._stop.is_set():
            self._sample()
            self._stop.wait(self.interval_seconds)

    def start(self) -> None:
        if self._started:
            return
        self._thread.start()
        self._started = True
        self._sample()

    @property
    def started(self) -> bool:
        return self._started

    def set_spill_dir(self, spill_dir: Path) -> None:
        with self._lock:
            self.spill_dir = spill_dir

    def set_phase(self, phase: str) -> None:
        with self._lock:
            self.phase = phase
        self._sample()

    def stop(self) -> None:
        if self._stopped:
            return
        self._sample()
        self._stop.set()
        self._thread.join()
        self._stopped = True

    def summary_mib(self) -> dict[str, float]:
        with self._lock:
            return {
                phase: round(rss / (1024 * 1024), 1)
                for phase, rss in sorted(self.phase_peaks.items())
            }

    @property
    def peak_rss_mib(self) -> float | None:
        with self._lock:
            if not self.phase_peaks:
                return None
            return round(max(self.phase_peaks.values()) / (1024 * 1024), 1)


def _quote_sql_path(path: Path) -> str:
    return str(path).replace("'", "''")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(8 * 1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _iter_sorted_rows(path: Path):
    previous_key = None
    parquet_file = pq.ParquetFile(path)
    for batch in parquet_file.iter_batches(batch_size=4096):
        for row in pa.Table.from_batches([batch]).to_pylist():
            row_json = json.dumps(
                row,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                default=str,
            )
            key = (str(row.get("review_id")), row_json)
            if previous_key is not None and key < previous_key:
                raise ValueError(f"Silver part is not sorted by review_id: {path}")
            previous_key = key
            yield key, row_json


def content_sha256(paths: list[Path]) -> str:
    """Hash Silver rows in canonical order, independent of part-file boundaries."""
    digest = hashlib.sha256()
    streams = [_iter_sorted_rows(path) for path in sorted(paths)]
    for _, row_json in heapq.merge(*streams, key=lambda item: item[0]):
        encoded = row_json.encode("utf-8")
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)
    return digest.hexdigest()


def _atomic_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_name(f"{path.name}.{os.getpid()}.{uuid4().hex}.tmp")
    try:
        with temp_path.open("w", encoding="utf-8") as output:
            json.dump(payload, output, ensure_ascii=False, indent=2, sort_keys=True)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temp_path, path)
    finally:
        temp_path.unlink(missing_ok=True)


def _load_checkpoint(path: Path, signature: str, bucket_count: int) -> dict:
    if not path.exists():
        return {
            "signature": signature,
            "bucket_count": bucket_count,
            "buckets": {},
            "promoted": False,
        }
    with path.open(encoding="utf-8") as source:
        checkpoint = json.load(source)
    if (
        checkpoint.get("signature") != signature
        or checkpoint.get("bucket_count") != bucket_count
    ):
        raise ValueError(f"Silver bucket checkpoint does not match input: {path}")
    return checkpoint


def has_incomplete_checkpoint(storage: PipelineStorage, category: str) -> bool:
    checkpoint_dir = storage.get_full_path(
        f"metadata/silver_checkpoints/category={category}"
    )
    if not checkpoint_dir.exists():
        return False
    stage_parent = storage.get_full_path(
        f"metadata/silver_staging/category={category}"
    )
    for checkpoint_path in checkpoint_dir.glob("*.json"):
        with checkpoint_path.open(encoding="utf-8") as source:
            checkpoint = json.load(source)
        if not checkpoint.get("promoted") and (
            stage_parent / checkpoint_path.stem
        ).exists():
            return True
    return False


def _write_checkpoint(path: Path, checkpoint: dict) -> None:
    checkpoint["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    _atomic_json(path, checkpoint)


def _input_signature(
    source_files: list[Path], bucket_count: int, memory_limit: str, threads: int
) -> str:
    payload = {
        "algorithm": BUCKET_ALGORITHM,
        "duckdb_version": duckdb.__version__,
        "bucket_count": bucket_count,
        "memory_limit": memory_limit,
        "threads": threads,
        "files": [
            {
                "name": path.name,
                "size": path.stat().st_size,
                "mtime_ns": path.stat().st_mtime_ns,
            }
            for path in source_files
        ],
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _connect(temp_dir: Path, memory_limit: str, threads: int) -> duckdb.DuckDBPyConnection:
    if not re.fullmatch(
        r"\d+(?:\.\d+)?(?:B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)",
        memory_limit,
        flags=re.IGNORECASE,
    ):
        raise ValueError(f"Invalid Silver DuckDB memory limit: {memory_limit}")
    if threads < 1:
        raise ValueError("Silver DuckDB threads must be at least one")
    temp_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(database=":memory:")
    con.execute(f"SET memory_limit='{memory_limit}'")
    con.execute(f"SET temp_directory='{_quote_sql_path(temp_dir)}'")
    con.execute(f"SET threads={int(threads)}")
    con.execute("SET preserve_insertion_order=false")
    con.execute("SET max_temp_directory_size='50GiB'")
    return con


def _settings(con: duckdb.DuckDBPyConnection) -> dict:
    values = con.execute(
        """
        SELECT current_setting('memory_limit'),
               current_setting('threads'),
               current_setting('preserve_insertion_order'),
               current_setting('max_temp_directory_size')
        """
    ).fetchone()
    return {
        "memory_limit": values[0],
        "threads": values[1],
        "preserve_insertion_order": values[2],
        "max_temp_directory_size": values[3],
    }


def _make_bucket_inputs(
    source_pattern: str,
    stage_root: Path,
    bucket_count: int,
    bronze_count: int,
    memory_limit: str,
    threads: int,
    signature: str,
    monitor: PhaseRssMonitor,
) -> tuple[Path, dict[int, int]]:
    input_dir = stage_root / "inputs"
    success_marker = input_dir / "_SUCCESS.json"
    if success_marker.is_file():
        with success_marker.open(encoding="utf-8") as source:
            state = json.load(source)
        if state.get("signature") == signature:
            counts = {int(key): int(value) for key, value in state["rows"].items()}
            files_present = all(
                count == 0
                or any((input_dir / f"_silver_bucket={bucket}").glob("*.parquet"))
                for bucket, count in counts.items()
            )
            if sum(counts.values()) == bronze_count and files_present:
                return input_dir, counts

    stage_root.mkdir(parents=True, exist_ok=True)
    temp_input_dir = stage_root / "inputs.tmp"
    if temp_input_dir.exists():
        shutil.rmtree(temp_input_dir)
    temp_input_dir.mkdir(parents=True)

    con = _connect(stage_root / "duckdb_temp" / "bucketize", memory_limit, threads)
    try:
        settings = _settings(con)
        logger.info("[Silver bucketize] DuckDB settings: %s", settings)
        monitor.set_phase("bucketize_read_bronze")
        query = f"""
            COPY (
                SELECT *,
                    CASE WHEN review_id IS NULL THEN 0
                         ELSE hash(review_id) % {bucket_count}
                    END AS _silver_bucket
                FROM read_parquet(
                    '{_quote_sql_path(Path(source_pattern))}',
                    hive_partitioning=false,
                    union_by_name=true
                )
            ) TO '{_quote_sql_path(temp_input_dir)}'
            (FORMAT PARQUET, COMPRESSION 'snappy', PARTITION_BY (_silver_bucket))
        """
        con.execute(query)
        input_pattern = _quote_sql_path(
            temp_input_dir / "_silver_bucket=*" / "*.parquet"
        )
        rows = con.execute(
            f"""
            SELECT _silver_bucket, COUNT(*)
            FROM read_parquet('{input_pattern}', hive_partitioning=true)
            GROUP BY _silver_bucket
            """
        ).fetchall()
        counts = {bucket: 0 for bucket in range(bucket_count)}
        counts.update({int(bucket): int(count) for bucket, count in rows})
        if sum(counts.values()) != bronze_count:
            raise RuntimeError(
                f"Bucketization lost rows: bronze={bronze_count}, "
                f"bucketed={sum(counts.values())}"
            )
        _atomic_json(
            temp_input_dir / "_SUCCESS.json",
            {"signature": signature, "rows": counts},
        )
    except Exception:
        con.close()
        shutil.rmtree(temp_input_dir, ignore_errors=False)
        raise
    else:
        con.close()

    if input_dir.exists():
        shutil.rmtree(input_dir)
    os.replace(temp_input_dir, input_dir)
    return input_dir, counts


def _bucket_files_valid(
    entry: dict, output_dir: Path, dlq_dir: Path, dlq_file_name: str
) -> bool:
    output_name = entry.get("output_file")
    if output_name:
        output_path = output_dir / output_name
        if (
            not output_path.is_file()
            or output_path.stat().st_size != entry.get("output_bytes")
            or _sha256(output_path) != entry.get("output_sha256")
        ):
            return False
    dlq_path = dlq_dir / dlq_file_name
    if entry.get("dlq_sha256") is None:
        return not dlq_path.exists()
    return (
        dlq_path.is_file()
        and dlq_path.stat().st_size == entry.get("dlq_bytes")
        and _sha256(dlq_path) == entry.get("dlq_sha256")
    )


def _process_bucket(
    bucket: int,
    bucket_count: int,
    category: str,
    expected_rows: int,
    input_dir: Path,
    stage_root: Path,
    output_dir: Path,
    storage: PipelineStorage,
    checkpoint: dict,
    checkpoint_path: Path,
    memory_limit: str,
    threads: int,
    monitor: PhaseRssMonitor,
) -> dict:
    output_name = f"part_{bucket:05d}.parquet"
    dlq_file_name = f"error_{category}_bucket_{bucket:05d}.jsonl"
    dlq_storage = PipelineStorage(base_dir=stage_root / "dlq_lake")
    staged_dlq_dir = dlq_storage.get_full_path("dlq/silver")
    output_dir.mkdir(parents=True, exist_ok=True)
    staged_dlq_dir.mkdir(parents=True, exist_ok=True)

    prior = checkpoint["buckets"].get(str(bucket))
    if prior and _bucket_files_valid(
        prior, output_dir, staged_dlq_dir, dlq_file_name
    ):
        logger.info("[Silver bucket] resume skip bucket=%s", bucket)
        return prior

    (output_dir / output_name).unlink(missing_ok=True)
    (staged_dlq_dir / dlq_file_name).unlink(missing_ok=True)
    if expected_rows == 0:
        entry = {
            "rows_in": 0,
            "rows_out": 0,
            "rows_dlq": 0,
            "rows_deduped": 0,
            "rows_filtered_lang": 0,
            "output_file": None,
            "output_bytes": 0,
            "output_sha256": None,
            "dlq_bytes": 0,
            "dlq_sha256": None,
            "duckdb_settings": {},
        }
        checkpoint["buckets"][str(bucket)] = entry
        _write_checkpoint(checkpoint_path, checkpoint)
        return entry

    bucket_input_dir = input_dir / f"_silver_bucket={bucket}"
    bucket_pattern = _quote_sql_path(bucket_input_dir / "*.parquet")
    con = _connect(
        stage_root / "duckdb_temp" / f"bucket_{bucket:05d}",
        memory_limit,
        threads,
    )
    try:
        logger.info(
            "[Silver bucket=%s/%s] DuckDB settings: %s",
            bucket,
            bucket_count,
            _settings(con),
        )
        monitor.set_phase(f"bucket_{bucket:05d}_read_bronze")
        con.execute(
            f"""
            CREATE OR REPLACE VIEW v_bronze_cat AS
            SELECT * FROM read_parquet(
                '{bucket_pattern}',
                hive_partitioning=false,
                union_by_name=true
            )
            """
        )
        rows_in = int(con.execute("SELECT COUNT(*) FROM v_bronze_cat").fetchone()[0])
        if rows_in != expected_rows:
            raise RuntimeError(
                f"Bucket row count changed: expected={expected_rows}, actual={rows_in}"
            )

        monitor.set_phase(f"bucket_{bucket:05d}_validate")
        create_validation_views(con, "v_bronze_cat")
        rows_dlq = int(
            con.execute("SELECT COUNT(*) FROM v_silver_invalid").fetchone()[0]
        )

        monitor.set_phase(f"bucket_{bucket:05d}_language_filter_not_applied")
        rows_filtered_lang = 0

        monitor.set_phase(f"bucket_{bucket:05d}_write_dlq")
        staged_dlq_path = None
        if rows_dlq:
            def read_invalid_batches():
                reader = con.execute("SELECT * FROM v_silver_invalid").to_arrow_reader(
                    BATCH_ROWS
                )
                for batch in reader:
                    yield pa.Table.from_batches([batch]).to_pandas()

            staged_dlq = DeadLetterQueue(storage=dlq_storage)
            staged_dlq_path = staged_dlq.write_error(
                data=read_invalid_batches(),
                layer="silver",
                source_file=f"bronze/category={category}",
                error_message=f"[{category}] Silver validation failed",
                output_file_name=dlq_file_name,
            )

        monitor.set_phase(f"bucket_{bucket:05d}_dedup")
        columns = [row[0] for row in con.execute("DESCRIBE v_silver_valid").fetchall()]
        keep_columns = [column for column in columns if column not in DROP_COLUMNS]
        select_list = ", ".join(
            '"' + column.replace('"', '""') + '"' for column in keep_columns
        )
        dedup_path = stage_root / "work" / f"bucket_{bucket:05d}.parquet"
        dedup_path.parent.mkdir(parents=True, exist_ok=True)
        dedup_path.unlink(missing_ok=True)
        con.execute(
            f"""
            COPY (
                SELECT {select_list}
                FROM v_silver_valid
                ORDER BY review_id
            ) TO '{_quote_sql_path(dedup_path)}'
            (FORMAT PARQUET, COMPRESSION 'snappy')
            """
        )
        rows_out = int(
            con.execute(
                "SELECT COUNT(*) FROM read_parquet(?, hive_partitioning=false)",
                [str(dedup_path)],
            ).fetchone()[0]
        )
        rows_deduped = rows_in - rows_dlq - rows_out
        bucket_metrics = PipelineMetrics()
        bucket_metrics.record_rows(
            rows_in=rows_in,
            rows_out=rows_out,
            rows_dlq=rows_dlq,
            rows_deduped=rows_deduped,
            rows_filtered_lang=rows_filtered_lang,
        )
        bucket_metrics.assert_balanced()

        monitor.set_phase(f"bucket_{bucket:05d}_write_parquet")
        output_path = output_dir / output_name
        temp_output_path = output_path.with_name(output_path.name + ".tmp")
        temp_output_path.unlink(missing_ok=True)
        writer = None
        try:
            reader = con.execute(
                "SELECT * FROM read_parquet(?, hive_partitioning=false)",
                [str(dedup_path)],
            ).to_arrow_reader(BATCH_ROWS)
            for batch in reader:
                table = clean_review_table(pa.Table.from_batches([batch]))
                if writer is None:
                    writer = pq.ParquetWriter(
                        str(temp_output_path), table.schema, compression="snappy"
                    )
                writer.write_table(table)
        except Exception:
            if writer is not None:
                writer.close()
            temp_output_path.unlink(missing_ok=True)
            raise
        else:
            if writer is not None:
                writer.close()
        if temp_output_path.exists():
            os.replace(temp_output_path, output_path)
        dedup_path.unlink(missing_ok=True)

        entry = {
            "rows_in": rows_in,
            "rows_out": rows_out,
            "rows_dlq": rows_dlq,
            "rows_deduped": rows_deduped,
            "rows_filtered_lang": rows_filtered_lang,
            "output_file": output_name if output_path.exists() else None,
            "output_bytes": output_path.stat().st_size if output_path.exists() else 0,
            "output_sha256": _sha256(output_path) if output_path.exists() else None,
            "dlq_bytes": staged_dlq_path.stat().st_size if staged_dlq_path else 0,
            "dlq_sha256": _sha256(staged_dlq_path) if staged_dlq_path else None,
            "duckdb_settings": _settings(con),
            "phase_peak_rss_mib": monitor.summary_mib(),
        }
        checkpoint["buckets"][str(bucket)] = entry
        _write_checkpoint(checkpoint_path, checkpoint)
        logger.info(
            "[Silver bucket=%s/%s] rows_in=%s rows_out=%s rows_dlq=%s "
            "rows_deduped=%s rows_filtered_lang=%s",
            bucket,
            bucket_count,
            rows_in,
            rows_out,
            rows_dlq,
            rows_deduped,
            rows_filtered_lang,
        )
        return entry
    finally:
        con.close()


def _promote_outputs(
    storage: PipelineStorage,
    stage_root: Path,
    category: str,
    output_dir: Path,
    final_dir: Path,
    checkpoint: dict,
    checkpoint_path: Path,
) -> None:
    staged_dlq_dir = stage_root / "dlq_lake" / "dlq" / "silver"
    final_dlq_dir = storage.get_full_path("dlq/silver")
    final_dlq_dir.mkdir(parents=True, exist_ok=True)
    for bucket, entry in sorted(checkpoint["buckets"].items(), key=lambda item: int(item[0])):
        dlq_name = f"error_{category}_bucket_{int(bucket):05d}.jsonl"
        staged_path = staged_dlq_dir / dlq_name
        final_path = final_dlq_dir / dlq_name
        if entry.get("dlq_sha256") is None:
            final_path.unlink(missing_ok=True)
        elif staged_path.exists():
            if _sha256(staged_path) != entry["dlq_sha256"]:
                raise RuntimeError(f"Staged Silver DLQ checksum mismatch: {staged_path}")
            os.replace(staged_path, final_path)
        elif not (
            final_path.is_file()
            and _sha256(final_path) == entry["dlq_sha256"]
        ):
            raise RuntimeError(f"Silver DLQ bucket output is missing: {dlq_name}")

    final_dir.parent.mkdir(parents=True, exist_ok=True)
    backup_dir = storage.get_full_path(
        f"metadata/silver_backups/{final_dir.name}-{uuid4().hex}"
    )
    backup_dir.parent.mkdir(parents=True, exist_ok=True)
    had_previous = final_dir.exists()
    if had_previous:
        os.replace(final_dir, backup_dir)
    try:
        os.replace(output_dir, final_dir)
    except Exception:
        if had_previous and backup_dir.exists() and not final_dir.exists():
            os.replace(backup_dir, final_dir)
        raise
    if backup_dir.exists():
        shutil.rmtree(backup_dir)

    checkpoint["promoted"] = True
    _write_checkpoint(checkpoint_path, checkpoint)


def process_bucketed_category(
    storage: PipelineStorage,
    bronze_dir: Path,
    category: str,
    output_relative_path: str,
    bronze_count: int,
    bucket_count: int,
    memory_limit: str,
    threads: int,
    force: bool,
    monitor: PhaseRssMonitor | None = None,
    started_at: float | None = None,
) -> dict:
    if bucket_count < 1:
        raise ValueError("bucket_count must be at least one")

    source_files = sorted((bronze_dir / f"category={category}").glob("*.parquet"))
    signature = _input_signature(source_files, bucket_count, memory_limit, threads)
    stage_root = storage.get_full_path(
        f"metadata/silver_staging/category={category}/{signature[:16]}"
    )
    checkpoint_path = storage.get_full_path(
        f"metadata/silver_checkpoints/category={category}/{signature[:16]}.json"
    )
    final_dir = storage.get_full_path(output_relative_path).parent
    checkpoint = _load_checkpoint(checkpoint_path, signature, bucket_count)
    start_time = started_at or time.perf_counter()

    if checkpoint.get("promoted") and force:
        checkpoint = {
            "signature": signature,
            "bucket_count": bucket_count,
            "buckets": {},
            "promoted": False,
        }
        _write_checkpoint(checkpoint_path, checkpoint)
    if (
        not force
        and checkpoint.get("promoted")
        and (final_dir / "_silver_manifest.json").is_file()
    ):
        logger.info("[SKIP] %s: Silver parts already exist", category)
        return None

    if (
        not force
        and not stage_root.exists()
        and (final_dir / "_silver_manifest.json").is_file()
    ):
        logger.info("[SKIP] %s: Silver parts already exist", category)
        return None

    monitor = monitor or PhaseRssMonitor()
    monitor.set_spill_dir(stage_root / "duckdb_temp")
    if not monitor.started:
        monitor.start()
    try:
        source_pattern = str(bronze_dir / f"category={category}" / "*.parquet")
        input_dir, input_counts = _make_bucket_inputs(
            source_pattern,
            stage_root,
            bucket_count,
            bronze_count,
            memory_limit,
            threads,
            signature,
            monitor,
        )
        output_dir = stage_root / "outputs"
        output_dir.mkdir(parents=True, exist_ok=True)
        for bucket in range(bucket_count):
            _process_bucket(
                bucket,
                bucket_count,
                category,
                input_counts[bucket],
                input_dir,
                stage_root,
                output_dir,
                storage,
                checkpoint,
                checkpoint_path,
                memory_limit,
                threads,
                monitor,
            )
        metrics = PipelineMetrics()
        for bucket in range(bucket_count):
            entry = checkpoint["buckets"][str(bucket)]
            metrics.record_rows(
                rows_in=entry["rows_in"],
                rows_out=entry["rows_out"],
                rows_dlq=entry["rows_dlq"],
                rows_deduped=entry["rows_deduped"],
                rows_filtered_lang=entry["rows_filtered_lang"],
            )
        metrics.assert_balanced()
        if metrics.rows_in != bronze_count or sum(input_counts.values()) != bronze_count:
            raise RuntimeError(
                f"Category accounting mismatch: bronze={bronze_count}, "
                f"bucket_metrics={metrics.rows_in}, bucket_inputs={sum(input_counts.values())}"
            )

        manifest = {
            "signature": signature,
            "bucket_count": bucket_count,
            "metrics": metrics.summary(),
            "outputs": {
                str(bucket): checkpoint["buckets"][str(bucket)]["output_sha256"]
                for bucket in range(bucket_count)
            },
        }
        _atomic_json(output_dir / "_silver_manifest.json", manifest)
        _promote_outputs(
            storage,
            stage_root,
            category,
            output_dir,
            final_dir,
            checkpoint,
            checkpoint_path,
        )
        monitor.stop()
        result = {
            "bronze": metrics.rows_in,
            "invalid": metrics.rows_dlq,
            "dups": metrics.rows_deduped,
            "written": metrics.rows_out,
            "filtered_lang": metrics.rows_filtered_lang,
            "bucket_count": bucket_count,
            "peak_rss_mib": monitor.peak_rss_mib,
            "phase_peak_rss_mib": monitor.summary_mib(),
            "spill_bytes": monitor.peak_spill_bytes,
            "memory_limit": memory_limit,
            "threads": threads,
            "elapsed_seconds": round(time.perf_counter() - start_time, 2),
        }
        logger.info("[Silver resource summary] %s", result)
        return result
    finally:
        monitor.stop()
        if checkpoint.get("promoted") and stage_root.exists():
            shutil.rmtree(stage_root)
