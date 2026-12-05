## utils/metrics.py
import time


class PipelineMetrics:
    def __init__(self):
        self.start_time = time.time()
        self.rows_in = 0
        self.rows_out = 0
        self.rows_dlq = 0
        self.rows_dropped = 0
        self.rows_deduped = 0
        self.rows_filtered_lang = 0
        self.total_rows = 0
        self.failed_rows = 0
        self.processed_files = 0

    def record_rows(
        self,
        rows_in: int,
        rows_out: int,
        rows_dlq: int = 0,
        rows_dropped: int = 0,
        rows_deduped: int = 0,
        rows_filtered_lang: int = 0,
    ) -> None:
        self.rows_in += rows_in
        self.rows_out += rows_out
        self.rows_dlq += rows_dlq
        self.rows_dropped += rows_dropped
        self.rows_deduped += rows_deduped
        self.rows_filtered_lang += rows_filtered_lang
        self.total_rows += rows_out
        self.failed_rows += rows_dlq

    def assert_balanced(self) -> None:
        counts = (
            self.rows_in,
            self.rows_out,
            self.rows_dlq,
            self.rows_deduped,
            self.rows_filtered_lang,
        )
        if any(count < 0 for count in counts):
            raise ValueError(f"Row metrics cannot be negative: {counts}")
        accounted_rows = (
            self.rows_out
            + self.rows_dlq
            + self.rows_deduped
            + self.rows_filtered_lang
        )
        if self.rows_in != accounted_rows:
            raise ValueError(
                "Silver row metrics do not balance: "
                f"rows_in={self.rows_in}, accounted_rows={accounted_rows}"
            )

    def add_rows(self, n):
        self.rows_out += n
        self.total_rows += n

    def add_failed_rows(self, n):
        self.rows_dlq += n
        self.failed_rows += n

    def add_file(self):
        self.processed_files += 1

    def summary(self):
        duration = time.time() - self.start_time

        return {
            "processed_files": self.processed_files,
            "processed_rows": self.total_rows,
            "failed_rows": self.failed_rows,
            "rows_in": self.rows_in,
            "rows_out": self.rows_out,
            "rows_dlq": self.rows_dlq,
            "rows_dropped": self.rows_dropped,
            "rows_deduped": self.rows_deduped,
            "rows_filtered_lang": self.rows_filtered_lang,
            "duration_seconds": round(duration, 2),
        }
