<!-- specs/010-nlp-model-training/plan.md · spec010-managed: v2 -->
# SPEC-010: Kế hoạch triển khai

## 1. Luồng dữ liệu
```text
Silver (category=*/**.parquet)
   ├─► sample  (DuckDB, mẫu nhỏ nhiều category) ─► samples/{train,val,test}.parquet ─► baseline TF-IDF + LogReg
   └─► shards  (từng category, shard = hash(review_id) % N, chỉ build max_chunks)
          └─► shard_id=k/split=*/   ─► orchestrator ─► [subprocess: train_one_chunk] × max_chunks
                                            │                 nạp checkpoint → train → eval val cố định → lưu → thoát
                                            └─► chunk_log.jsonl + state.json ─► learning curve / dừng sớm
```

## 2. Module (`pipeline/nlp/`)
| File | Vai trò |
|---|---|
| `paths.py`, `config.py` | Đường dẫn (env/settings) và đọc `configs/nlp/config.yaml` |
| `data/labels.py`, `data/split.py` | Nhãn và split/shard: định nghĩa duy nhất |
| `data/loader.py`, `data/sampler.py` | Mẫu nhỏ từ Silver bằng DuckDB |
| `data/shard_builder.py`, `data/chunk_reader.py` | Chia shard và đọc shard bằng Arrow trong ngân sách RAM |
| `data/dataset.py`, `preprocessing/text_cleaner.py` | Dataset dynamic padding, làm sạch nhẹ |
| `models/traditional_ml.py`, `models/transformer.py` | Baseline (có code), transformer (T-1009) |
| `training/checkpoint.py`, `training/chunked_trainer.py`, `training/train_one_chunk.py` | Hợp đồng/state, vòng điều phối, worker (T-1009) |
| `evaluation/metrics.py`, `evaluation/learning_curve.py` | Chỉ số, đường cong học, dừng sớm |
| `inference/predictor.py` | Suy luận (T-1010) |
| `pipeline.py`, `scripts/run_nlp_pipeline.py` | CLI: `sample`, `shards`, `baseline`, `train`, `curve` |

## 3. Cách chạy
```bash
pip install -r requirements-nlp.txt
pytest tests/spec/test_ac_010_nlp.py -q
python scripts/run_nlp_pipeline.py sample                 # mẫu nhỏ
python scripts/run_nlp_pipeline.py baseline               # baseline, ghi reports/baseline/metrics.json
python scripts/run_nlp_pipeline.py shards                 # chia shard (tốn đĩa, xem mục 4)
python scripts/run_nlp_pipeline.py train --run-name sentiment_v1   # cần T-1009
python scripts/run_nlp_pipeline.py curve --run-name sentiment_v1
```

## 4. Ngân sách tài nguyên
- Shard chứa lại văn bản của các review đã chọn (nén zstd). Dung lượng ≈ phần trăm review được chọn × dung lượng văn bản Silver. Với `num_shards=40`, `max_chunks=8` chỉ khoảng 1/5 dữ liệu được ghi. **Kiểm tra dung lượng ổ trống và đặt `duckdb.temp_directory` trước khi chạy `shards`.**
- `chunk_budget_gb` tính theo bộ nhớ của bảng Arrow, không phải dung lượng file Parquet.
- Tokenize trong DataLoader (không pre-tokenize cả chunk); `batch_size=16`, `grad_accum=2`, `max_seq_length=128`, fp16.

## 5. Mốc
- M1: nền dữ liệu (nhãn, split, loader, sampler, shard, chunk reader), có test.
- M2: baseline và báo cáo.
- M3: `train_one_chunk` (T-1009): nạp/lưu checkpoint, lịch LR chung, đo RAM/VRAM thật.
- M4: predictor và chấm điểm batch (T-1010, T-1011).
- M5: ABSA, chỉ khi có nguồn nhãn.
