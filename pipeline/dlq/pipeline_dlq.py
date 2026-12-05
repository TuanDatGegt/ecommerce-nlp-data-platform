## pipeline/dlq/pipeline_dlq.py
import json
import logging
import os
from collections.abc import Iterable
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
import pandas as pd
from pipeline.storage.pipeline_storage import PipelineStorage

logger = logging.getLogger("pipeline_dlq")


class DeadLetterQueue:
    """
    Dead Letter Queue (DLQ) Handler.
    Quản lý và cách ly bản ghi lỗi, ghi file JSON trực tiếp vào data/dlq/<layer>/
    """

    def __init__(self, storage: PipelineStorage = None):
        self.storage = storage or PipelineStorage()

    def write_error(
        self,
        data,
        layer: str,
        source_file: str,
        error_message: str,
        run_id: str | None = None,
        output_file_name: str | None = None,
    ) -> Path:
        """
        Ghi nhận thông tin lỗi và danh sách bản ghi không hợp lệ vào
        data/dlq/<layer>/error_<date>.jsonl.
        """
        timestamp = datetime.now(timezone.utc).isoformat()
        filename = output_file_name or f"error_{timestamp[:10]}.jsonl"
        if Path(filename).name != filename or not filename.endswith(".jsonl"):
            raise ValueError("output_file_name must be a JSONL file name, not a path")
        relative_path = f"dlq/{layer}/{filename}"
        run_identifier = run_id or str(uuid4())
        full_path = self.storage.get_full_path(relative_path)
        full_path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = (
            full_path.with_name(f"{full_path.name}.{uuid4().hex}.tmp")
            if output_file_name
            else full_path
        )
        record_count = 0
        try:
            with open(temp_path, "w" if output_file_name else "a", encoding="utf-8") as f:
                for record in self._iter_records(data):
                    record = dict(record)
                    reason = record.pop("dlq_rejection_reason", None) or error_message
                    payload = {
                        "record": record,
                        "layer": layer,
                        "reason": str(reason),
                        "run_id": run_identifier,
                        "ts": timestamp,
                    }
                    f.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
                    record_count += 1
                if output_file_name:
                    f.flush()
                    os.fsync(f.fileno())
            if output_file_name:
                os.replace(temp_path, full_path)
        finally:
            if output_file_name:
                temp_path.unlink(missing_ok=True)
        logger.warning(
            f"[DLQ] Đã ghi nhận {record_count} bản ghi lỗi tại layer '{layer}':{full_path}"
        )

        return full_path

    @classmethod
    def _iter_records(cls, data):
        if isinstance(data, pd.DataFrame):
            columns = data.columns
            for values in data.itertuples(index=False, name=None):
                yield dict(zip(columns, values))
        elif isinstance(data, dict):
            yield data
        elif isinstance(data, str):
            yield {"raw_data": data}
        elif isinstance(data, Iterable):
            for item in data:
                yield from cls._iter_records(item)
        else:
            yield {"raw_data": str(data)}

    def read_errors(self, layer: str) -> list[dict]:
        """Đọc toàn bộ báo cáo lỗi của một layer phục vụ kiểm tra/truy vết."""
        error_files = self.storage.list_files(f"dlq/{layer}", pattern="*.jsonl")
        results = []
        for file_path in error_files:
            try:
                with open(file_path, "r", encoding="utf-8") as f:
                    results.extend(json.loads(line) for line in f if line.strip())
            except (OSError, json.JSONDecodeError) as e:
                logger.error(f"[DLQ READ ERROR] Thất bại khi đọc file {file_path}:{e}")
        return results
