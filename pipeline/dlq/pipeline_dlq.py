## pipeline/dlq/pipeline_dlq.py
import json
import logging
from datetime import datetime, timezone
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
    ) -> Path:
        """
        Ghi nhận thông tin lỗi và danh sách bản ghi không hợp lệ vào
        data/dlq/<layer>/error_<date>.jsonl.
        """
        timestamp = datetime.now(timezone.utc).isoformat()
        filename = f"error_{timestamp[:10]}.jsonl"
        relative_path = f"dlq/{layer}/{filename}"
        run_identifier = run_id or str(uuid4())
        records: list[dict] = []
        if isinstance(data, pd.DataFrame) and not data.empty:
            records = data.to_dict(orient="records")
        elif isinstance(data, dict):
            records = [data]
        elif isinstance(data, list):
            records = data
        else:
            records = [{"raw_data": str(data)}]
        full_path = self.storage.get_full_path(relative_path)
        full_path.parent.mkdir(parents=True, exist_ok=True)
        with open(full_path, "a", encoding="utf-8") as f:
            for record in records:
                payload = {
                    "record": record,
                    "layer": layer,
                    "reason": str(error_message),
                    "run_id": run_identifier,
                    "ts": timestamp,
                }
                f.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
        logger.warning(
            f"[DLQ] Đã ghi nhận {len(records)} bản ghi lỗi tại layer '{layer}':{full_path}"
        )

        return full_path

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
