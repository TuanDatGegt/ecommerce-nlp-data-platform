<!-- specs/010-nlp-model-training/spec.md · spec010-managed: v2 -->
# SPEC-010: Huấn luyện mô hình NLP cảm xúc review (v2)

## 1. Mục tiêu và phạm vi
- **Task A (trong phạm vi):** phân loại cảm xúc 3 lớp từ văn bản review. Nhãn yếu lấy từ `star_rating`: 1–2 → `negative`, 3 → `neutral`, 4–5 → `positive`.
- **Task B, ABSA (hoãn):** không có code cho đến khi có nguồn nhãn aspect (xem ADR-010-05). Số sao không được quy đổi thành cảm xúc theo khía cạnh.
- **Huấn luyện theo chunk:** đọc một phần dữ liệu trong ngân sách RAM, huấn luyện, ghi thông số, thoát tiến trình để giải phóng RAM/VRAM, rồi học tiếp ở chunk sau.
- **Ngoài phạm vi:** sửa hay chạy lại Bronze/Silver/Gold; embedding, RAG, web.

## 2. Hợp đồng dữ liệu
- Đầu vào: `<DATA_LAKE_PATH>/silver/category=<tên>/**/*.parquet`. Cột dùng: `review_id, product_id, star_rating` và các cột văn bản trong `data.text_fields`.
- Đầu ra (ngoài repo, dưới `NLP_ARTIFACT_PATH`, mặc định `<DATA_LAKE_PATH>/nlp`): `samples/`, `shards/`, `runs/`, `reports/`, `models/`.
- Schema mẫu và shard: `review_id, product_id, category, star_rating, label (0/1/2), text`. Shard nằm tại `shard_id=<k>/split=<train|val|test>/*.parquet`, kèm `manifest.json`.
- Split theo `hash(product_id)`, tỷ lệ 80/10/10: một sản phẩm thuộc đúng một split. Shard theo `hash(review_id) % num_shards`, trộn đều mọi category.

## 3. Yêu cầu chức năng
| ID | Yêu cầu |
|---|---|
| FR-010-01 | Ánh xạ nhãn ở một nơi (`data/labels.py`); sao ngoài [1,5] hoặc null bị loại ở bước đọc, không đoán. |
| FR-010-02 | Định nghĩa split và shard ở một nơi duy nhất (`data/split.py`, SQL); mọi module khác dùng lại. |
| FR-010-03 | Đọc Silver bằng DuckDB, không nạp cả category vào pandas; mẫu tất định `ORDER BY hash(review_id, seed) LIMIT n`; đọc cả thư mục con. |
| FR-010-04 | Shard builder chạy từng category một lượt COPY, resume theo category, chỉ build `max_chunks` shard, ghi manifest (có `duckdb_version`). |
| FR-010-05 | Chunk reader đọc bằng Arrow, tôn trọng `chunk_budget_gb`, `max_rows` ngẫu nhiên tất định; có tập val cố định tách khỏi train theo product. |
| FR-010-06 | Orchestrator chạy từng chunk trong một subprocess; ghi `chunk_log.jsonl` và `state.json` (ghi nguyên tử); resume bỏ qua chunk đã xong; dừng sớm theo macro-F1 so với điểm tốt nhất trước đó. |
| FR-010-07 | Worker trả `result.json` đủ `RESULT_KEYS`; `peak_ram_gb`, `peak_vram_gb` phải là số đo thật. Lịch LR dùng chung toàn bộ chunk (tiếp tục theo `global_step`). |
| FR-010-08 | Baseline TF-IDF + Logistic Regression huấn luyện trên mẫu nhỏ, ghi `metrics.json`. |
| FR-010-09 | `SentimentPredictor` là thư viện thuần Python (không import FastAPI), trả 3 xác suất. |

## 4. Yêu cầu phi chức năng
- NFR-010-01: RAM đỉnh khi huấn luyện ≤ 6GB; VRAM đỉnh ≤ 3.5GB (RTX 3050 4GB).
- NFR-010-02: không có số liệu giả; phần chưa làm phải `raise NotImplementedError("T-10xx")`.
- NFR-010-03: không sửa `pipeline/bronze`, `pipeline/silver`, `pipeline/gold`, `configs/schemas`.
- NFR-010-04: không hardcode đường dẫn; cấu hình ở một file `configs/nlp/config.yaml`.

## 5. Tiêu chí chấp nhận
Test nằm ở `tests/spec/test_ac_010_nlp.py`, tên hàm theo ID.

| AC | Tiêu chí | Trạng thái |
|---|---|---|
| AC-010-01 | Nhãn Python và SQL khớp; giá trị ngoài [1,5], null, NaN bị báo lỗi | Có test |
| AC-010-02 | Split tất định, mỗi product đúng một split, tỷ lệ ≈ 80/10/10, seed có tác dụng | Có test |
| AC-010-03 | Loader tất định theo seed, chỉ trả dòng hợp lệ, đọc được thư mục con, category thiếu → `FileNotFoundError` | Có test |
| AC-010-04 | Sampler: train/val/test không chung product; manifest đủ số liệu | Có test |
| AC-010-05 | Shard: mỗi dòng hợp lệ nằm đúng một shard, chỉ build `num_build` shard, có `category`, split/shard khớp định nghĩa, resume theo category, từ chối ghi đè | Có test |
| AC-010-06 | Chunk reader: `max_rows` tất định, vượt ngân sách → `ChunkBudgetExceeded`, val cố định | Có test |
| AC-010-07 | Orchestrator: thứ tự, resume, kế thừa checkpoint và `global_step`, lỗi không đánh dấu hoàn thành, state hợp lệ, dừng sớm | Có test |
| AC-010-08 | Dừng sớm so với điểm tốt nhất trước đó | Có test |
| AC-010-09 | Baseline đạt macro-F1 ≥ 0.9 trên dữ liệu tổng hợp tách được | Có test |
| AC-010-10 | Dataset trả item thân thiện với `DataCollatorWithPadding` (không có khóa chuỗi, `padding=False`) | Có test |
| AC-010-11 | `train_one_chunk` ghi kết quả với RAM/VRAM đo thật | xfail, chờ T-1009 |
| AC-010-12 | `SentimentPredictor`: 3 xác suất tổng bằng 1, text rỗng không làm sập lô | xfail, chờ T-1010 |
| AC-010-13 | Không có thay đổi trong Bronze/Silver/Gold (kiểm tay: `git diff --stat -- pipeline/bronze pipeline/silver pipeline/gold configs/schemas`) | Kiểm tay |
