<!-- specs/010-nlp-model-training/tasks.md · spec010-managed: v2 -->
# SPEC-010: Danh sách task

Trạng thái: **Sẵn sàng review** = code đã viết và có test, cần bạn chạy `pytest` và đọc diff; **Todo** = chưa làm; **Hoãn** = chờ điều kiện.

| Task | Nội dung | AC | Trạng thái |
|---|---|---|---|
| T-1001 | `labels.py`, `config.py`, `paths.py`, `configs/nlp/config.yaml` | AC-010-01 | Sẵn sàng review |
| T-1002 | `split.py`: định nghĩa split/shard duy nhất | AC-010-02 | Sẵn sàng review |
| T-1003 | `loader.py`, `sampler.py` (DuckDB, mẫu tất định) | AC-010-03, 04 | Sẵn sàng review |
| T-1004 | `shard_builder.py` (từng category, resume, chỉ build `max_chunks`) | AC-010-05 | Sẵn sàng review |
| T-1005 | `chunk_reader.py` (Arrow, ngân sách RAM, val cố định) | AC-010-06 | Sẵn sàng review |
| T-1006 | `chunked_trainer.py`, `checkpoint.py` (vòng chunk, state, resume, dừng sớm) | AC-010-07 | Sẵn sàng review |
| T-1007 | `learning_curve.py` (dừng sớm đúng, vẽ biểu đồ) | AC-010-08 | Sẵn sàng review |
| T-1008 | Baseline TF-IDF + LogReg, `dataset.py` | AC-010-09, 10 | Sẵn sàng review |
| T-1009 | `train_one_chunk.py` + `transformer.py`: checkpoint, lịch LR chung, val cố định, đo RAM/VRAM thật | AC-010-11 | Todo |
| T-1010 | `SentimentPredictor` | AC-010-12 | Todo |
| T-1011 | Chấm điểm batch ghi `gold/review_sentiment/` (resumable, DLQ) | (thêm AC) | Todo |
| T-1012 | ABSA | (thêm AC) | Hoãn: chờ nguồn nhãn aspect |
| T-1013 | Chạy thật: `sample` → `baseline` → `shards` → `train`; ghi kết quả vào `reports/` | AC-010-13 | Todo |
