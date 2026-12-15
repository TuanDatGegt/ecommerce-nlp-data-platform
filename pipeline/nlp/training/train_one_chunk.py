# pipeline/nlp/training/train_one_chunk.py
# spec010-managed: v1
"""Worker huấn luyện MỘT chunk (T-1009). Chưa hiện thực hoá: cố ý dừng thay vì ghi số liệu giả.

Hợp đồng khi hiện thực hoá:
 1. ChunkJob.load(--job). Nạp checkpoint trước (job.prev_checkpoint): trọng số, optimizer AdamW, scheduler.
 2. Đọc job.shard_dir bằng chunk_reader.read_shard(split="train", budget_gb=chunked_training.chunk_budget_gb).
    Tokenize trong DataLoader (dynamic padding), KHÔNG pre-tokenize cả chunk.
 3. Lịch LR dùng CHUNG toàn bộ chunk: tiếp tục từ job.global_step, tổng bước dự kiến theo job.total_chunks.
 4. Đánh giá trên tập val CỐ ĐỊNH (chunk_reader.read_fixed_split), lưu checkpoint mới (atomic).
 5. Ghi <out_dir>/chunks/chunk_<id>.result.json với đủ checkpoint.RESULT_KEYS, trong đó
    peak_ram_gb / peak_vram_gb phải đo thật (resource.getrusage, torch.cuda.max_memory_allocated).
"""
from __future__ import annotations


def main(argv: list[str] | None = None) -> None:
    raise NotImplementedError("T-1009: huấn luyện một chunk theo hợp đồng ở docstring của module này")


if __name__ == "__main__":
    main()
