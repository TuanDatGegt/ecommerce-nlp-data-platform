# Review Analytics Platform — Roadmap V8 (Spec-Driven Development)

> **Phiên bản:** V8.1 · 2026-12-04 · thay thế V8 (2026-12-03)
> **Phần cứng:** Acer Nitro 5 — Intel 11th-gen (4 core/8 thread), RAM 16GB, RTX 3050 4GB VRAM, Ubuntu 24.04, NVMe SSD.
> **Dữ liệu:** Amazon Reviews, 37 category (~50GB TSV, tải qua Kaggle API). Bronze hiện ~110M review — số liệu cần đo lại ở T-003.
> **V8 khác V7 ở đâu:** V7 là "kiến trúc + checklist". V8 biến nó thành *spec có tiêu chí chấp nhận đo được*, *nhật ký quyết định còn mở*, và *task truy vết ngược về tiêu chí*. Tiến độ tính bằng **số tiêu chí chấp nhận (AC) đạt**, không còn là % ước lượng cảm tính.

---

## 0. Cách dùng tài liệu này (SDD trong một trang)

**Vòng lặp:** `Constitution → Specify → Clarify → Plan → Tasks → Implement → Verify (AC) → Reconcile (cập nhật spec)`

| Artifact | Trả lời câu hỏi | Mục trong tài liệu | Vị trí đề xuất trong repo |
|---|---|---|---|
| Constitution | Luật bất biến của dự án | §1 | `specs/constitution.md` |
| Spec | Làm **cái gì**, vì sao, đạt khi nào (FR/NFR/AC) | §5 | `specs/NNN-<tên>/spec.md` |
| Clarify log / ADR | Quyết định nào còn mở, đang chặn gì | §4 | `specs/adr/ADR-NNN.md` |
| Plan | Làm **thế nào** (kiến trúc, schema, ngân sách) | §6 | `specs/NNN-<tên>/plan.md` |
| Tasks | Việc nhỏ, mỗi việc truy về AC | §7 | `specs/NNN-<tên>/tasks.md` |

Tài liệu này là **bản tổng hợp (index)**; ở T-000 mỗi SPEC được tách thành thư mục riêng và tài liệu này chỉ còn giữ §1–§4 và bảng tiến độ.

**Quy ước ID:** `C-n` (nguyên tắc), `SPEC-nnn`, `FR-nnn-mm` (chức năng), `NFR-nnn-mm` (phi chức năng), `AC-nnn-mm` (tiêu chí chấp nhận), `ADR-nnn` (quyết định), `T-nnn` (task), `D-n` (drift).

**Năm quy tắc vận hành**
1. Spec trước, code sau — không viết code cho yêu cầu chưa có AC.
2. Mỗi FR có ít nhất 1 AC; mỗi AC có ít nhất 1 test hoặc phép đo cụ thể. Chưa có test → chưa "Done".
3. Đổi hành vi → sửa spec **trong cùng commit/PR**. Code lệch spec là bug, hoặc spec phải sửa (ghi vào §3).
4. Mục `[CẦN LÀM RÕ]` chặn các task liên quan — không đoán, không tự quyết trong lúc code.
5. Tiến độ = AC đạt / AC tổng (bảng ở §8).

**Ký hiệu trạng thái:** ✅ đã có test thật và pass · 🟡 có code nhưng chưa được AC xác nhận · 🔴 chưa có · ⚠️ code và spec đang lệch nhau · ❓ chưa đủ thông tin, cần audit.
Audit ngày 2026-12-05: `PYTHONPATH=$PWD pytest -q` đạt **25 passed**; `pytest --collect-only -q` thu thập **25 tests**. Có **3/45 AC được xác minh**: AC-000-01, AC-001-02, AC-003-05. Các phép thử Bronze→Gold chỉ dùng fixture nhỏ; chưa audit Silver/Gold bằng dữ liệu thật, chưa đo RAM/spill/throughput.

---

## 1. Constitution — nguyên tắc bất biến

| ID | Nguyên tắc | Cách kiểm |
|---|---|---|
| C-1 | **Local-first, online-ready.** Chỉ `pipeline_storage` biết dữ liệu nằm ở đâu; chuyển sang `fsspec`/S3 chỉ sửa 1 file. | AC-000-02 |
| C-2 | **Ngân sách RAM/VRAM là ràng buộc cứng.** `MAX_WORKERS=3`; DuckDB `memory_limit='6GB'`, `threads=3`; embedding fp16, `batch_size=32`; tổng đỉnh ≤ 14GB / 16GB. | NFR của từng spec |
| C-3 | **Ngân sách đĩa.** Mọi job khai báo giới hạn temp/spill; không để một job làm đầy ổ dữ liệu. | NFR-002-03 |
| C-4 | **Streaming / out-of-core.** Không load toàn bộ dữ liệu vào RAM; đơn vị công việc nhỏ nhất: 1 file TSV (Bronze), 1 category (Silver, Gold). | NFR-001-01, NFR-002-01 |
| C-5 | **Idempotent & resumable.** Chạy lại không nhân đôi dữ liệu; chết giữa chừng thì chạy tiếp được. | AC-001-02/03, AC-002-05 |
| C-6 | **Không loại bỏ im lặng.** Mỗi dòng bị loại phải vào DLQ (kèm lý do) hoặc được đếm trong metrics theo lý do. Luôn bảo toàn: `in = out + dlq + dropped`. | AC-001-01, AC-002-02 |
| C-7 | **Một cửa I/O và cấu hình.** Đường dẫn, bí mật chỉ đến từ `settings`/`.env`; không hardcode, không commit bí mật. | AC-000-01/02 |
| C-8 | **Service "để dành" không chạy mặc định.** `web/` chỉ bật qua `docker-compose.web.yml`. | AC-009-02 |
| C-9 | **Test thật.** "Pass" chỉ có nghĩa khi `pytest --collect-only` liệt kê test ứng với AC đó; code do agent/AI sinh luôn được review tay trước khi merge. | DoD §8 |
| C-10 | **Spec là nguồn sự thật.** Mọi lệch giữa spec và code phải được ghi vào §3 và có task xử lý. | §3 |

---

## 2. Baseline — spec vs thực tế (cập nhật 2026-12-05)

| Hạng mục | Spec | Ước lượng (cảm tính) | Bằng chứng ghi nhận | Còn thiếu để "Done" theo AC | Số AC |
|---|---|---|---|---|---|
| Nền tảng dùng chung (storage, DLQ, checkpoint, config) | SPEC-000 | chưa ước lượng | Storage lấy gốc từ settings; DLQ JSONL; checkpoint atomic; AC-000-01 pass trên fixture | DLQ reason enum, ghi metrics theo unit, xác minh crash/resume; storage chưa là cửa I/O duy nhất | 4 |
| Bronze ingestion | SPEC-001 | ~70% | TSV theo chunk; partition `category=`; AC-001-02 idempotency pass trên fixture | Bảo toàn dòng/DLQ cho malformed TSV; schema đóng băng; đo RAM; tên file cần gắn source_file | 6 |
| Silver cleaning/validation | SPEC-002 | ~70% | DuckDB fixture xác minh reason code, dedup và làm sạch; chưa AC nào được xác nhận | DLQ đầy đủ thay vì sample; metrics bảo toàn dòng; ngân sách spill; chốt ADR-008/009 | 6 |
| Gold / features / aggregations | SPEC-003 | ~60% | Tests đồng bộ API hiện tại; AC-003-05 pass; chỉ chạy fixture | Chốt metric + `as_of_date`; rebuild và kiểm tra trên 37 category (chưa thực hiện) | 6 |
| Airflow & triển khai local | SPEC-004 | ~45% | Có DAG và Docker Compose; một số cấu hình lệch roadmap | Diff compose/.env với spec; bỏ MinIO; pin version; chốt ADR-007; phụ thuộc DAG + pool | 5 |
| PostgreSQL warehouse | SPEC-005 | ~10% | Chưa có schema trong `warehouse/sql/` | **Chờ ADR-003** — có thể không cần | 3 (có điều kiện) |
| Dashboard phân tích | SPEC-006 | ~10% | Có khai báo Superset, chưa lưu dashboard/dataset | Datasets SQL + dashboard export; chốt ADR-004 | 4 |
| Embedding / vector store | SPEC-007 | ~5% | Chỉ có ChromaDB trong Compose | Chốt phạm vi embedding (ADR-006); embedder resumable | 5 |
| RAG / recommendation | SPEC-008 | ~5% | Chưa triển khai đáng kể | Chốt LLM (ADR-005); retrieval + trích dẫn + bộ eval | 4 |
| Web cho người dùng | SPEC-009 | ~0–5% | Backend là TODO; chưa có frontend và Dockerfile | **Hoãn** tới khi SPEC-007/008 đạt AC | 2 |

### Audit phiên bản mới nhất — 2026-12-05

| Hạng mục đo | Kết quả |
|---|---|
| Thu thập test | `pytest --collect-only -q`: 25 test, gồm tests AC SPEC-000–003 |
| Test chạy | `PYTHONPATH=$PWD pytest -q`: 25 passed |
| AC đã xác minh | 3/45: AC-000-01, AC-001-02, AC-003-05; các test dữ liệu chỉ dùng fixture |
| Gold/E2E | Chạy được với API hiện tại trong `pipeline/gold/features.py`; không chạy trên dữ liệu thật |
| Docker Compose | Cấu hình hợp lệ với env giả để xác minh cú pháp; cần cung cấp `AIRFLOW__CORE__FERNET_KEY` local trước khi chạy |
| Phân vùng | Bronze và Silver dùng `category=`; test kiểm tra đúng partition |
| Nền tảng | DLQ theo JSONL, checkpoint ghi temp rồi replace atomic, metrics có `rows_in/out/dlq/dropped` |
| Bảo mật | `.env` đã bị ignore và không có trong Git history; `.env.example` chỉ có tên biến; rotate credential vẫn cần làm thủ công |
| Embedding/RAG/Web | Chưa có implementation sử dụng; thư mục embedding chỉ có `__init__.py`; backend FastAPI là TODO |

**Đường găng.** SPEC-000 → 001 → 002 → 003 là nền cho mọi thứ còn lại. Sau khi Gold ổn định, Dashboard (SPEC-006) và Embedding (SPEC-007, chỉ cần Silver) có thể chạy **song song**; RAG (SPEC-008) đi sau Embedding; Web đi cuối.

---

## 3. Sổ drift — V7 nói gì, thực tế đang thế nào

> Các dòng D-1…D-6 ghi lại các quyết định/triển khai đã phát sinh sau V7; **cần đối chiếu với repo ở T-004** trước khi coi là chốt.

| # | V7 nói | Thực tế ghi nhận | Xử lý | Task |
|---|---|---|---|---|
| D-1 | Partition `year=YYYY/month=MM`, có thư mục con `reviews` | Chỉ partition `category=<name>` (37 category) | Sửa spec theo ADR-002 | T-001 |
| D-2 | `DATA_ROOT = Path("data")`; manifest ở `data/metadata/processed_files.json` | Data lake nằm trên ổ riêng (vd. `/mnt/data2/e-commerce-dataset`), đường dẫn qua `.env`: `DATA_LAKE_PATH`, `RAW_DATA_PATH`, `SAMPLE_DATA_PATH`, `MANIFEST_PATH` | FR-000-01 | T-110 |
| D-3 | Silver quét toàn bộ `bronze/**` rồi `fetchmany` | Đã chuyển sang streaming theo category sau lỗi OOM do spill đầy đĩa | FR-002-01, NFR-002-03 | T-105 |
| D-4 | Dedup "giữ bản mới nhất theo `ingest_time`" | `ingest_time` (cùng `source_file`, `batch_id`, `marketplace`…) bị bỏ khỏi output Silver | FR-002-03 quy định thứ tự | T-103 |
| D-5 | Superset chạy trong `docker-compose.yml`, `localhost:8088` | Có ý định cài Superset toàn máy, dùng chung nhiều project | ADR-004 | T-300 |
| D-6 | Gold nạp vào PostgreSQL star schema (Phase 4A) | Chưa quyết định nạp DB; nghiêng về giữ Parquet | ADR-003 | T-300 |
| D-7 | Gold có test | Tests lệch với API Gold hiện tại | AC-003-05 | T-107 |
| D-8 | Compose/Airflow theo mục 6 V7 | "Một số cấu hình lệch roadmap" (chưa liệt kê chi tiết) | Diff có hệ thống | T-004 |
| D-9 | Airflow limit 2GB, job Bronze/Silver cần 4–6GB RAM | Lỗ hổng thiết kế từ V7: nếu job chạy *trong* container Airflow sẽ OOM | ADR-007 | T-202 |
| D-10 | Constitution C-7: không commit bí mật; `.env` là cấu hình local | `.env` hiện chứa Kaggle token, password SQL/Postgres/Superset và DB credentials | Rotate/thu hồi secret, loại khỏi Git, giữ `.env.example` không bí mật | T-004, T-110 |
| D-11 | Constitution C-2: `MAX_WORKERS=3` | `.env` đặt `MAX_WORKERS=4`; Bronze giới hạn thực tế còn `min(..., 3)` | Đưa env về 3 hoặc chốt cấu hình, ghi task | T-004 |

---

## 4. Nhật ký làm rõ / quyết định (ADR)

| ID | Quyết định | Trạng thái | Các lựa chọn | Đề xuất | Chặn | Chốt trước |
|---|---|---|---|---|---|---|
| ADR-001 | Bỏ MinIO, ghi Parquet trực tiếp ra đĩa | ✅ Accepted (V7) | — | — | — | — |
| ADR-002 | Partition chỉ theo `category=`; đơn vị công việc = category | ✅ Accepted (as-built) | — | Cập nhật spec/schema cho khớp | SPEC-001/002/003 | M0 |
| ADR-003 | Gold có nạp vào PostgreSQL không? | 🔓 Open | **A** Superset đọc thẳng Parquet qua DuckDB · **B** Postgres chỉ chứa `agg_*` + dim · **C** star schema đầy đủ ~110M dòng fact | A trước; B khi cần đa người dùng/online; tránh C trừ khi có use case rõ (110M dòng fact với Postgres 1.5GB RAM là nặng). Lưu ý: Postgres vẫn có thể cần làm metadata DB cho Airflow/Superset | SPEC-005, một phần SPEC-006 | M3 |
| ADR-004 | Superset: trong compose hay cài toàn máy? Kết nối nguồn nào? | 🔓 Open | **A** container trong compose (V7) · **B** cài native dùng chung nhiều project | B nếu dùng chung nhiều project (spec chỉ cần quản lý datasets/dashboards export); A nếu muốn repo tự đóng gói. Nếu A: pin version, cài `duckdb-engine` khi chọn ADR-003=A | SPEC-004, SPEC-006 | M3 |
| ADR-005 | LLM cho chat/RAG: local hay API ngoài? | 🔓 Open | Local (4GB VRAM chỉ vừa model cỡ ≲3B lượng tử hoá, hoặc offload CPU) · API ngoài | Quyết định **sau** khi có retrieval eval (AC-007-04) | SPEC-008 | M5 |
| ADR-006 | Phạm vi embedding | 🔓 Open | Toàn bộ ~110M (≈170GB fp32 / 85GB fp16 — loại) · tập con phân tầng theo category · top review theo `helpful_votes` | Tập con phân tầng, cỡ ~10k/category ≈ 370k vector (vừa Chroma 1GB; cần benchmark) | SPEC-007 | M4 |
| ADR-007 | Batch job chạy ở đâu? | 🔓 Open | Trong container Airflow (2GB — không đủ) · container `pipeline` riêng (Dockerfile.pipeline) · trên host | Container `pipeline` riêng, limit ~6GB; Airflow chỉ điều phối | SPEC-004 | M2 |
| ADR-008 | Chính sách chuẩn hoá văn bản ở Silver | 🔓 Open | (a) V7: lowercase + bỏ ký tự đặc biệt · (b) chỉ strip HTML + chuẩn hoá khoảng trắng, giữ hoa/thường và dấu câu · (c) giữ cả hai cột | (b) làm cột chính cho embedding/LLM (text ít bị biến đổi hơn); (c) chỉ khi đĩa cho phép | SPEC-002, SPEC-007 | M1 |
| ADR-009 | Công cụ lọc ngôn ngữ | 🔓 Open | `langdetect` (V7) · fastText lid · bỏ lọc | Benchmark ở T-104 rồi chốt. Ước lượng thô: ~1 ms/dòng ⇒ ~30 giờ CPU cho ~110M dòng — cần đo thật | SPEC-002 | M1 |

---

## 5. Specs

> Mỗi spec gồm: mục tiêu, phạm vi, hợp đồng (contract), FR/NFR, AC, điểm cần làm rõ. Ngưỡng ghi "(đề xuất)" là số tôi đặt ra để có thứ đo — bạn chỉnh ở bước Clarify, chưa phải số đã chốt.

### SPEC-000 — Nền tảng dùng chung (storage, DLQ, checkpoint, config)

**Mục tiêu.** Mọi layer dùng chung một cách đọc/ghi Parquet, ghi lỗi, lưu checkpoint và đọc cấu hình — để đổi nơi lưu trữ hay thêm layer không phải sửa nhiều chỗ.
**Phạm vi.** `pipeline/storage/pipeline_storage.py`, `pipeline/dlq/pipeline_dlq.py`, `utils/{checkpoint,logger,metrics}.py`, `configs/settings.py`. Ngoài phạm vi: logic của từng layer.

**Hợp đồng**
- `pipeline_storage`: `write_parquet(table, layer, partition, filename)`, `read_parquet_glob(layer, pattern)`, hàm resolve đường dẫn layer. Gốc dữ liệu lấy từ settings (`DATA_LAKE_PATH`…), không hardcode.
- DLQ: JSONL tại `<DATA_LAKE_PATH>/dlq/<layer>/error_<YYYY-MM-DD>.jsonl`, mỗi dòng `{record, layer, reason, run_id, ts}`; `reason` thuộc enum định nghĩa trong spec của layer.

| ID | Yêu cầu | Hiện trạng |
|---|---|---|
| FR-000-01 | Mọi đường dẫn dữ liệu đến từ `settings` (đọc `.env`); code layer không chứa literal path | ⚠️ (D-2) |
| FR-000-02 | `pipeline_storage` là cửa duy nhất để ghi Parquet và resolve path; DuckDB được đọc trực tiếp các path do storage trả về | 🟡 (còn client MinIO cần bỏ) |
| FR-000-03 | DLQ ghi theo định dạng trên, dùng chung cho Bronze/Silver/Gold | 🟡 |
| FR-000-04 | Checkpoint ghi nguyên tử (ghi file tạm rồi rename); khoá theo `(layer, unit_of_work, input_fingerprint)` | ❓ |
| FR-000-05 | Log có cấu trúc mỗi unit: `run_id, layer, unit, rows_in, rows_out, rows_dlq, rows_dropped, duration_s, peak_rss_mb` | ❓ |

| AC | Tiêu chí | Cách kiểm |
|---|---|---|
| AC-000-01 | Đổi `DATA_LAKE_PATH` sang thư mục tạm → chạy Bronze→Gold trên fixture: mọi output nằm trong thư mục đó, không ghi ra ngoài | Integration test, so cây thư mục trước/sau |
| AC-000-02 | Không có `import minio`/`boto3` và không có literal đường dẫn dữ liệu trong `pipeline/` | `grep` trong test/CI = 0 kết quả |
| AC-000-03 | `kill -9` giữa lúc ghi checkpoint → file vẫn parse được; lần chạy sau resume đúng | Test mô phỏng crash |
| AC-000-04 | Mọi dòng DLQ hợp lệ với schema trên và `reason` ∈ enum | Unit test validate schema |

---

### SPEC-001 — Bronze Ingestion

**Mục tiêu.** Tải 37 file TSV qua Kaggle API và chuyển thành Parquet có schema cố định, partition theo `category=`, kèm lineage — bản sao trung thực của nguồn, chưa làm sạch.
**Phạm vi.** `pipeline/bronze/{downloader,processor,pipeline}.py`. Ngoài phạm vi: làm sạch, khử trùng (thuộc Silver).

**Hợp đồng**
- Input: dataset Kaggle (37 TSV). Output: `<DATA_LAKE_PATH>/bronze/category=<name>/*.parquet`, nén snappy.
- Schema Bronze (đóng băng trong `configs/schemas/review_schemas.py` ở T-001): các cột gốc của review (`review_id, customer_id, product_id, product_parent, product_title, product_category, star_rating, helpful_votes, total_votes, vine, verified_purchase, review_headline, review_body, review_date`) + cột lineage (`marketplace, source_file, ingest_time, batch_id`).

| ID | Yêu cầu | Hiện trạng |
|---|---|---|
| FR-001-01 | Tải TSV qua Kaggle API; cache hit dựa trên manifest (`MANIFEST_PATH`); dọn file tạm sau giải nén | 🟡 (có tải; cache/dọn: ❓) |
| FR-001-02 | Đọc TSV theo chunk 150.000 dòng; dòng không parse được → DLQ, không làm chết job | 🟡 (chunk có; DLQ: ❓) |
| FR-001-03 | Validate sơ bộ: cột bắt buộc, kiểu dữ liệu theo schema đóng băng | ❓ |
| FR-001-04 | Ghi Parquet partition `category=`; tên file tất định theo `(source_file, chunk_idx)` | 🟡 (lưu Parquet có; partition: ⚠️ D-1) |
| FR-001-05 | Gắn lineage `source_file`, `ingest_time`, `batch_id` cho mỗi dòng | ❓ |
| FR-001-06 | `ProcessPoolExecutor(max_workers=3)`; checkpoint theo file; resume bỏ qua file đã xong | 🟡 |
| NFR-001-01 | RAM đỉnh ≤ 6GB | ❓ |
| NFR-001-02 | Chạy lại khi không có file mới là no-op (không tải lại, không ghi lại) | ❓ |

| AC | Tiêu chí | Cách kiểm |
|---|---|---|
| AC-001-01 | Với 1 TSV mẫu: `rows_in = rows_out + rows_dlq` | Integration test trên fixture |
| AC-001-02 | Chạy 2 lần liên tiếp → số dòng và nội dung không đổi, không nhân đôi file | So row count + checksum nội dung |
| AC-001-03 | Kill giữa chừng rồi chạy lại → tổng dòng bằng lần chạy liền một mạch | Test mô phỏng crash |
| AC-001-04 | RAM đỉnh ≤ 6GB trên file TSV lớn nhất | `peak_rss_mb` trong metrics |
| AC-001-05 | Schema Parquet khớp schema đóng băng | So `pa.Schema` |
| AC-001-06 | Không còn `kaggle/`, `monitoring/`, `state/`, `sample/` trùng lặp trong `pipeline/bronze/`; `sample/` dời sang `scripts/dev/` | Test cấu trúc thư mục |

**Làm rõ còn mở.** Không có (ADR-002 đã chốt) — chỉ cần T-001 ghi vào schema.

---

### SPEC-002 — Silver Cleaning & Validation

**Mục tiêu.** Dữ liệu sạch, nhất quán, không trùng, đủ dùng cho Gold và NLP. **Đơn vị công việc: 1 category.**
**Phạm vi.** `pipeline/silver/{cleaner,validator,pipeline}.py`. `pipeline.py` là nơi duy nhất mở kết nối DuckDB.

**Hợp đồng**
- Input: `bronze/category=X`. Output: `silver/category=X/*.parquet`.
- Schema Silver = schema Bronze **trừ** `marketplace, source_file, ingest_time, batch_id, category, month, year` (category chỉ nằm ở partition path).
- Reason code DLQ: `RATING_OUT_OF_RANGE`, `VOTES_INCONSISTENT`, `NULL_PRODUCT_ID`, `NULL_REVIEW_BODY`, `NULL_REVIEW_ID`.
- Metrics đếm (không ghi DLQ từng dòng): `rows_deduped`, `rows_filtered_lang`.

| ID | Yêu cầu | Hiện trạng |
|---|---|---|
| FR-002-01 | Xử lý streaming theo category; ghi atomic (thư mục tạm → rename) | ⚠️ (D-3: code đã per-category, spec chưa) |
| FR-002-02 | Validation bằng SQL DuckDB: `star_rating ∈ [1,5]`; `helpful_votes ≤ total_votes`; `product_id`, `review_body`, `review_id` không null. Vi phạm → DLQ kèm reason code | 🟡 |
| FR-002-03 | Dedup theo `review_id`: giữ bản mới nhất theo `ingest_time`, tie-break tất định (vd. `batch_id` giảm dần); thực hiện **trước** khi bỏ cột lineage | 🟡 (dedup có; thứ tự với việc bỏ cột: ❓ — D-4) |
| FR-002-04 | Làm sạch văn bản: strip HTML, chuẩn hoá khoảng trắng. Lowercase / bỏ ký tự đặc biệt: theo ADR-008 | 🟡 |
| FR-002-05 | Lọc ngôn ngữ (mặc định giữ `en`, cấu hình được) | ❓ (ADR-009) |
| FR-002-06 | Output theo schema Silver ở trên | ⚠️ (D-4: đã quyết định, chưa vào schema đóng băng) |
| NFR-002-01 | DuckDB `memory_limit='6GB'`, `threads=3`; RAM đỉnh ≤ 6GB | 🟡 |
| NFR-002-02 | Không OOM ở category lớn nhất | ⚠️ (từng OOM) |
| NFR-002-03 | Spill đĩa ≤ ngân sách (`max_temp_directory_size`, giá trị chốt ở T-105); temp dir nằm trên ổ còn đủ chỗ | 🔴 |
| NFR-002-04 | Throughput lọc ngôn ngữ được đo; ngoại suy cho toàn bộ dữ liệu nằm trong ngưỡng chấp nhận (ADR-009) | 🔴 |

| AC | Tiêu chí | Cách kiểm |
|---|---|---|
| AC-002-01 | Fixture chứa từng loại vi phạm → mỗi dòng vào DLQ đúng reason code; fixture sạch → 0 dòng DLQ | Unit/integration test |
| AC-002-02 | Mỗi category: `rows_bronze = rows_silver + rows_dlq + rows_deduped + rows_filtered_lang` | Kiểm bằng metrics |
| AC-002-03 | Không có `review_id` trùng trong Silver của mỗi category; với 2 bản trùng, bản `ingest_time` mới hơn được giữ | Test SQL + fixture |
| AC-002-04 | Category lớn nhất chạy xong không OOM, RAM đỉnh ≤ 6GB, spill ≤ ngân sách | `peak_rss_mb`, kích thước temp dir |
| AC-002-05 | Chạy lại cùng category → kết quả giống hệt (số dòng + checksum nội dung) | So checksum |
| AC-002-06 | Schema Silver không chứa các cột đã loại và chứa mọi cột Gold cần | So schema |

**Làm rõ còn mở.** ADR-008 (chuẩn hoá văn bản), ADR-009 (công cụ lọc ngôn ngữ).

---

### SPEC-003 — Gold: Features & Aggregations

**Mục tiêu.** Bảng feature và bảng tổng hợp phục vụ (a) dashboard so sánh 37 category, (b) NLP/RAG về sau (lọc metadata, xếp hạng review). **Dashboard không bao giờ phải `GROUP BY` trên hàng chục triệu dòng.**
**Phạm vi.** `pipeline/gold/{features,aggregations,pipeline}.py`, thuần SQL DuckDB.

**Hợp đồng — các bảng Gold (đề xuất, chốt ở T-106)**

| Bảng | Grain (1 dòng =) | Cột chính | Người dùng |
|---|---|---|---|
| `review_features` | 1 review (partition `category=`) | `review_id, product_id, star_rating, review_length, helpful_ratio, rating_bucket, review_age_days, verified_purchase` | NLP/RAG, kiểm tra |
| `agg_category` | 1 category | số review, rating TB, % verified, phân phối rating 1–5 | Dashboard |
| `agg_category_period` | category × (tuần \| tháng) | số review, rating TB, `helpful_ratio` TB | Dashboard |
| `agg_product` | 1 `product_id` | số review, rating TB, review đầu/cuối | Dashboard, recommend |

**Định nghĩa metric (đề xuất — V7 chưa nêu ngưỡng/đơn vị)**
- `helpful_ratio = helpful_votes / total_votes`; **NULL** khi `total_votes = 0` (không dùng 0).
- `rating_bucket`: `low` = 1–2, `medium` = 3, `high` = 4–5.
- `review_length` = số ký tự của `review_body` đã làm sạch.
- `review_age_days = as_of_date − review_date`, với `as_of_date` là tham số, mặc định = `max(review_date)` của Silver — **không** dùng ngày hôm nay, để kết quả tái lập được.

| ID | Yêu cầu | Hiện trạng |
|---|---|---|
| FR-003-01 | Sinh `review_features` theo định nghĩa trên | 🟡 |
| FR-003-02 | Sinh `agg_category`, `agg_category_period`, `agg_product` | 🟡 (có bảng tổng hợp; cần rebuild cho 37 category) |
| FR-003-03 | Mọi chỉ số phụ thuộc thời gian dùng tham số `as_of_date` | 🔴 |
| FR-003-04 | Xử lý theo category, ghi atomic, đọc Silver qua DuckDB view | ❓ |
| FR-003-05 | Cột trong `review_features` đủ để làm metadata filter cho vector store (SPEC-007) | ❓ |
| NFR-003-01 | RAM đỉnh ≤ 4GB | ❓ |

| AC | Tiêu chí | Cách kiểm |
|---|---|---|
| AC-003-01 | `helpful_ratio ∈ [0,1]` hoặc NULL; không có NaN/inf | Test SQL |
| AC-003-02 | Với fixture 10 dòng, mọi bảng `agg_*` khớp file kết quả tính tay (golden file) | Golden test |
| AC-003-03 | `sum(review_count)` của `agg_category` = số dòng Silver | Test đối chiếu |
| AC-003-04 | Chạy lại với cùng `as_of_date` → output giống hệt | So checksum |
| AC-003-05 | Test suite Gold chạy trên API hiện tại, pass, và `pytest --collect-only` thấy đủ test tương ứng AC | CI |
| AC-003-06 | RAM đỉnh ≤ 4GB khi chạy category lớn nhất | `peak_rss_mb` |

**Làm rõ còn mở.** Chốt định nghĩa metric ở trên (T-106); `review_length` tính theo ký tự hay từ.

---

### SPEC-004 — Orchestration & triển khai local

**Mục tiêu.** Một lệnh chạy được Bronze→Silver→Gold, resumable, nằm trong ngân sách RAM; stack hằng ngày gọn và có thể tái lập.
**Phạm vi.** `airflow/dags/*`, `docker-compose.yml`, `docker/*`, `.env`/`.env.example`, `scripts/run_*.py`.

| ID | Yêu cầu | Hiện trạng |
|---|---|---|
| FR-004-01 | 3 DAG `bronze_ingestion`, `silver_cleaning`, `gold_feature`; DAG sau chỉ chạy khi DAG trước thành công (Dataset hoặc `TriggerDagRunOperator`) | 🟡 (V7 ghi `silver_cleaning` mới là stub — cần kiểm) |
| FR-004-02 | Một job nặng tại một thời điểm (Airflow pool 1 slot) | 🔴 |
| FR-004-03 | Job nặng chạy trong container `pipeline` (Dockerfile.pipeline) có limit riêng; Airflow chỉ điều phối | 🔴 (ADR-007) |
| FR-004-04 | `docker-compose.yml` chỉ gồm service local; **không** có MinIO; image pin phiên bản (không `:latest`); mỗi service có `deploy.resources.limits.memory` | ⚠️ (D-8) |
| FR-004-05 | `scripts/run_{bronze,silver,gold}.py` chạy tay độc lập với Airflow | 🟡 |
| FR-004-06 | `.env.example` đầy đủ biến; `.env` không chứa biến MinIO | ❓ |
| NFR-004-01 | Tổng limit service nền ≤ 8GB; đỉnh khi chạy batch ≤ 14GB | ❓ |

| AC | Tiêu chí | Cách kiểm |
|---|---|---|
| AC-004-01 | `docker compose config` hợp lệ; `docker compose up` lên sạch; tổng limit nền ≤ 8GB | `docker compose config`, `docker stats` |
| AC-004-02 | Trigger chuỗi DAG trên 1 file mẫu → có đủ output Bronze, Silver, Gold | E2E trên fixture |
| AC-004-03 | Không còn service/biến `minio` trong compose, `.env`, `.env.example` | `grep` = 0 |
| AC-004-04 | Kích hoạt 2 DAG nặng cùng lúc → xếp hàng, không chạy song song | Quan sát trạng thái task |
| AC-004-05 | Không image nào dùng tag `latest` | `grep` = 0 |

**Làm rõ còn mở.** ADR-007 (chỗ chạy job nặng), ADR-004 (Superset có nằm trong compose không).

---

### SPEC-005 — PostgreSQL Warehouse *(có điều kiện — chờ ADR-003)*

**Mục tiêu.** Lớp truy vấn nhanh, đa người dùng cho dashboard/web nếu Parquet + DuckDB không còn đủ.
**Chỉ bắt đầu khi** ADR-003 chọn B hoặc C. Nếu chọn A, spec này được đánh dấu `Deferred` và Postgres chỉ còn vai trò metadata DB.

**Hợp đồng (nếu B):** schema `warehouse` gồm `dim_category`, `dim_product`, `dim_date`, các bảng `agg_*` nạp từ Gold bằng `COPY`; **không** chứa `review_body`. Nếu C: thêm `fact_review` (chỉ cột feature, không text) — cần ước lượng dung lượng ở T-310 trước khi duyệt.

| ID | Yêu cầu | Hiện trạng |
|---|---|---|
| FR-005-01 | DDL trong `warehouse/sql/schema/`, migration trong `warehouse/sql/migrations/` | 🔴 |
| FR-005-02 | Loader Gold → Postgres bằng `COPY`, idempotent (nạp lại không nhân đôi) | 🔴 |
| NFR-005-01 | Nằm trong limit 1.5GB RAM của service Postgres | 🔴 |

| AC | Tiêu chí | Cách kiểm |
|---|---|---|
| AC-005-01 | Migration chạy từ DB rỗng đến schema đầy đủ; chạy lại không lỗi | Test migration |
| AC-005-02 | Số dòng từng bảng warehouse = số dòng bảng Gold tương ứng | Test đối chiếu |
| AC-005-03 | Truy vấn dashboard trên bảng `agg_*`: p95 ≤ 2s (đề xuất) | Đo thời gian |

---

### SPEC-006 — Dashboard phân tích (Superset)

**Mục tiêu.** Dashboard so sánh 37 category, tái lập được từ repo (datasets và dashboards đều version-control).

**User stories**
- US-6.1 Là chủ dự án, tôi muốn một trang tổng quan 37 category (số review, rating TB, % verified) để biết dữ liệu nghiêng về đâu.
- US-6.2 Tôi muốn xem xu hướng rating và số review theo tháng của từng category để phát hiện biến động.
- US-6.3 Tôi muốn xem top/bottom sản phẩm theo rating (lọc tối thiểu N review) để chọn ví dụ demo chatbot.
- US-6.4 Tôi muốn xem phân phối `helpful_ratio` và độ dài review theo category để định hướng cho phần NLP.

| ID | Yêu cầu | Hiện trạng |
|---|---|---|
| FR-006-01 | Datasets là file SQL trong `analytics/superset/datasets/`, chỉ đọc bảng `agg_*` | 🔴 |
| FR-006-02 | Dashboard export lưu trong `analytics/superset/dashboards/`; import vào instance mới tái lập được | 🔴 |
| FR-006-03 | Bộ lọc chung: category, khoảng thời gian | 🔴 |
| FR-006-04 | Superset chỉ bind `127.0.0.1:8088`; `SUPERSET_SECRET_KEY` từ `.env`; pin version | 🟡 (có khai báo trong compose) |

| AC | Tiêu chí | Cách kiểm |
|---|---|---|
| AC-006-01 | Import dashboards vào Superset sạch → mọi chart render không lỗi | Smoke test (API/screenshot) |
| AC-006-02 | Mỗi chart tải ≤ 3s (p95) trên dữ liệu đầy đủ (đề xuất) | Đo thời gian |
| AC-006-03 | Không dataset nào đọc `review_features` | `grep` trong `datasets/` |
| AC-006-04 | Cổng 8088 không lắng nghe ngoài loopback | `ss -tlnp` |

**Làm rõ còn mở.** ADR-004, ADR-003 (nguồn dữ liệu là Parquet/DuckDB hay Postgres).

---

### SPEC-007 — Embedding & Vector store

**Mục tiêu.** Vector hoá một **tập con** review để phục vụ tìm kiếm ngữ nghĩa/RAG.

**Ràng buộc quyết định phạm vi.** ~110M review × 384 chiều ≈ **170GB** (fp32) hoặc **85GB** (fp16) — không thể nằm trong ChromaDB với limit 1GB RAM. Chroma 1GB chỉ chứa cỡ vài trăm nghìn vector (ước lượng thô, cần benchmark). Vì vậy phạm vi embedding là tập con (ADR-006).

**Hợp đồng.** Input: Silver (cột văn bản theo ADR-008) + danh sách `review_id` được chọn. Output: shard `.npy` + manifest trong `pipeline/embedding/checkpoints/`, và collection trong `vector_store/chroma_db/` (`PersistentClient`). ID vector = `review_id`; metadata: `category, star_rating, product_id`.

| ID | Yêu cầu | Hiện trạng |
|---|---|---|
| FR-007-01 | Sampler chọn tập con theo chiến lược ADR-006, tất định (seed cố định), xuất danh sách `review_id` | 🔴 |
| FR-007-02 | Model `all-MiniLM-L6-v2`, fp16, `batch_size=32`, `max_seq_length` cấu hình (128–256), `torch.cuda.empty_cache()` sau mỗi batch | 🔴 |
| FR-007-03 | Checkpoint theo shard (vd. 50k vector/shard) + manifest thứ tự `review_id`; resume không embed lại shard đã xong | 🔴 |
| FR-007-04 | Upsert vào Chroma theo `review_id` (idempotent); collection metadata ghi `model`, `max_seq_length`, `embedding_version` | 🔴 |
| NFR-007-01 | VRAM đỉnh ≤ 1.5GB; RAM đỉnh ≤ 3GB | 🔴 |

| AC | Tiêu chí | Cách kiểm |
|---|---|---|
| AC-007-01 | Embed 1.000 review mẫu → shape `(1000, 384)`, không NaN | Unit test |
| AC-007-02 | Kill giữa chừng rồi resume → không embed lại shard xong, tổng vector đúng, không trùng ID | Test mô phỏng crash |
| AC-007-03 | `collection.count()` = số `review_id` đã embed | Test đối chiếu |
| AC-007-04 | Bộ 20 truy vấn vàng: ≥ 80% có kết quả đúng category/sản phẩm kỳ vọng trong top-5 (ngưỡng đề xuất) | Eval script |
| AC-007-05 | VRAM đỉnh ≤ 1.5GB | `torch.cuda.max_memory_allocated` |

**Làm rõ còn mở.** ADR-006 (phạm vi), ADR-008 (cột văn bản nào đưa vào model).

---

### SPEC-008 — RAG & Recommendation

**Mục tiêu.** Trả lời câu hỏi về sản phẩm/category dựa trên review thật, **có trích dẫn**; gợi ý sản phẩm tương tự.

**User stories**
- US-8.1 "Khách hàng hay phàn nàn gì về sản phẩm X / category Y?" → tóm tắt có dẫn nguồn `review_id`.
- US-8.2 "Gợi ý sản phẩm giống X" → danh sách sản phẩm kèm lý do.

**Non-goal (MVP):** collaborative filtering theo `customer_id`; recommendation chỉ dựa trên nội dung (embedding).

| ID | Yêu cầu | Hiện trạng |
|---|---|---|
| FR-008-01 | Retrieval: embed câu hỏi → top-k từ Chroma, hỗ trợ lọc metadata (category, `star_rating`) | 🔴 |
| FR-008-02 | Prompt gồm ngữ cảnh truy xuất và yêu cầu trích dẫn `review_id` | 🔴 |
| FR-008-03 | Truy xuất rỗng/dưới ngưỡng điểm → trả lời "không đủ dữ liệu", không bịa | 🔴 |
| FR-008-04 | Recommendation content-based: sản phẩm gần nhất theo vector đại diện sản phẩm | 🔴 |
| FR-008-05 | Logic RAG là thư viện thuần Python (không import FastAPI) trong `web/backend/services/`, test được bằng CLI/pytest; lớp HTTP chỉ bọc mỏng | 🔴 |
| NFR-008-01 | VRAM đỉnh khi phục vụ (LLM + embed câu hỏi) ≤ 3.5GB (đề xuất); không chạy đồng thời với job embedding batch | 🔴 |

| AC | Tiêu chí | Cách kiểm |
|---|---|---|
| AC-008-01 | Mọi câu trả lời có ≥ 1 trích dẫn và mọi `review_id` trích dẫn tồn tại trong Silver | Test tự động trên bộ eval |
| AC-008-02 | Truy vấn không có dữ liệu liên quan → câu trả lời từ chối, không có trích dẫn bịa | Test với câu hỏi ngoài miền |
| AC-008-03 | Bộ eval 30 câu: ≥ 80% đạt rubric (đúng chủ đề, có dẫn nguồn, không bịa) — ngưỡng đề xuất | Eval script + chấm tay mẫu |
| AC-008-04 | VRAM đỉnh khi phục vụ ≤ 3.5GB | `torch.cuda.max_memory_allocated` |

**Làm rõ còn mở.** ADR-005 (LLM local hay API ngoài).

---

### SPEC-009 — Web cho người dùng *(hoãn)*

**Cổng vào:** chỉ bắt đầu khi AC-007-* và AC-008-* đạt. **Non-goal của các milestone M0–M5.**
**Hợp đồng (từ V7):** backend FastAPI với 4 router `analytics`, `recommend`, `chat`, `feedback`; frontend tự thiết kế; chạy qua `docker-compose.web.yml` + `.env.web` (không commit).

| ID | Yêu cầu | Hiện trạng |
|---|---|---|
| FR-009-01 | 4 router + schema Pydantic; chỉ gọi thư viện của SPEC-008, không chứa logic RAG | 🔴 (backend là TODO) |
| FR-009-02 | Frontend + Dockerfile cho backend/frontend | 🔴 |
| FR-009-03 | Danh sách kiểm bảo mật trước khi public: CORS, rate limit, SSL, không lộ API key | 🔴 |

| AC | Tiêu chí | Cách kiểm |
|---|---|---|
| AC-009-01 | OpenAPI sinh ra khớp contract trong spec | Contract test |
| AC-009-02 | `docker compose up` (stack local) không chứa service web; `-f docker-compose.web.yml` mới bật được | `docker compose config --services` |

---

## 6. Plan — kiến trúc & ngân sách

### 6.1 Luồng dữ liệu

```text
Kaggle API → Bronze → Silver → Gold ──► Dashboard (SPEC-006) ──[ADR-003]──► Warehouse (SPEC-005)
 (37 TSV)   Parquet   Parquet   agg_*
            category= category=  features
                         │
                         └──► Embedding (SPEC-007) → ChromaDB → RAG/Recommend (SPEC-008) → Web (SPEC-009)

Mỗi layer: checkpoint + DLQ + metrics (SPEC-000) · điều phối bởi Airflow (SPEC-004)
```

### 6.2 Cây thư mục (thay đổi so với V7)

```text
e-commerce-chatbox/
├── specs/                              # MỚI — nguồn sự thật
│   ├── constitution.md
│   ├── adr/ADR-001.md … ADR-009.md
│   └── 000-foundations/ … 009-web/     # mỗi thư mục: spec.md, plan.md, tasks.md
├── tests/                              # MỚI
│   ├── fixtures/                       # TSV mẫu có lỗi cố ý (T-002)
│   └── spec/test_ac_<NNN>_<tên>.py     # mỗi AC một test, đặt tên theo ID
├── airflow/dags/{bronze_ingestion,silver_cleaning,gold_feature}_dag.py
├── pipeline/
│   ├── bronze/{downloader,processor,pipeline}.py
│   ├── silver/{cleaner,validator,pipeline}.py
│   ├── gold/{features,aggregations,pipeline}.py
│   ├── embedding/{embedder.py,checkpoints/}
│   ├── dlq/pipeline_dlq.py
│   └── storage/pipeline_storage.py     # đọc gốc dữ liệu từ settings, không hardcode
├── warehouse/sql/{schema,migrations}/  # chỉ khi ADR-003 = B/C
├── vector_store/chroma_db/
├── analytics/superset/{dashboards,datasets}/
├── web/{backend,frontend}/             # hoãn (SPEC-009)
├── configs/{config.yaml,settings.py,db_config.py,schemas/review_schemas.py}
├── scripts/{run_bronze,run_silver,run_gold}.py  (+ dev/ cho sample)
├── utils/{checkpoint,logger,metrics}.py
├── docker/{Dockerfile.pipeline,Dockerfile.airflow,requirements.txt}
├── docker-compose.yml                  # local: airflow, postgres, chromadb (+ superset nếu ADR-004 = A)
├── docker-compose.web.yml              # hoãn
├── .env, .env.example, .env.web.example
└── logs/

# Data lake nằm NGOÀI repo, đường dẫn qua .env (DATA_LAKE_PATH …):
<DATA_LAKE_PATH>/{raw,sample,metadata}/
<DATA_LAKE_PATH>/bronze/category=<name>/*.parquet
<DATA_LAKE_PATH>/silver/category=<name>/*.parquet
<DATA_LAKE_PATH>/gold/<bảng>/…
<DATA_LAKE_PATH>/dlq/{bronze,silver,gold}/*.jsonl
```

### 6.3 Ngân sách tài nguyên (giữ từ V7, thêm đĩa và serving)

| Nhóm | RAM | VRAM | Ghi chú |
|---|---|---|---|
| Service nền: OS 2GB + Postgres 1.5GB + Airflow 2GB + ChromaDB 1GB + Superset 1.5GB | ~8GB | — | Bỏ Superset khỏi compose nếu ADR-004 = B |
| Bronze / Silver | 4–6GB đỉnh | — | Chỉ 1 job nặng tại một thời điểm |
| Gold | 3–4GB đỉnh | — | |
| Embedding | 2–3GB | 1.2–1.5GB | |
| Serving RAG | TBD | ≤ 3.5GB (đề xuất) | Phụ thuộc ADR-005 |
| Đĩa | TBD | — | Đo ở T-003: dung lượng Bronze/Silver/Gold + temp spill DuckDB |

Tổng khi nặng nhất: nền 8GB + batch ≤ 6GB ≈ **14GB / 16GB** (đệm ~2GB). `web/` (~2.5GB) không nằm trong tổng này vì không chạy mặc định.

### 6.4 Kiểm tra Constitution trước khi duyệt một Plan
Mỗi plan/PR trả lời nhanh: có đổi đường dẫn/ghi file ngoài `pipeline_storage` (C-1, C-7)? RAM/VRAM/đĩa đỉnh bao nhiêu (C-2, C-3)? Chạy lại có an toàn không (C-5)? Dòng bị loại đi đâu (C-6)? Có test thật cho từng AC (C-9)?

---

## 7. Tasks

> Cỡ: **S** ≲ nửa ngày · **M** 1–2 ngày · **L** ≥ 3 ngày (ước lượng thô, hiệu chỉnh lại sau T-003). Mỗi task kết thúc khi các AC liệt kê đạt (xem DoD §8).

### M0 — Đóng băng spec & đo thực tế
| ID | Task | Liên quan | Phụ thuộc | Cỡ |
|---|---|---|---|---|
| T-000 | Tạo `specs/`, tách tài liệu này thành `constitution.md`, `adr/`, và `NNN-<tên>/spec.md` | toàn bộ | — | S |
| T-001 | Đóng băng schema Bronze/Silver/Gold vào `configs/schemas/` + `data-model.md` mỗi spec (ghi nhận ADR-002, D-1, D-4) | AC-001-05, AC-002-06 | T-000 | M |
| T-002 | Tạo fixture: 1 TSV ~10k dòng có lỗi cố ý (rating 0/6, `helpful > total`, id null, `review_id` trùng, HTML, không phải tiếng Anh, dòng TSV hỏng) | nền cho mọi AC | T-001 | M |
| T-003 | **Spec audit:** viết khung `tests/spec/test_ac_*.py` cho từng AC (đánh `xfail` nếu chưa đạt), chạy trên code hiện tại, xuất bảng AC đạt/chưa đạt + đo dung lượng đĩa, số dòng thật. Kiểm `pytest --collect-only` không có file rỗng | tất cả AC | T-002 | M |
| T-004 | Diff `docker-compose.yml`, `.env`, DAG so với SPEC-004; hoàn thiện sổ drift §3 | D-1…D-9 | T-000 | S |
| T-005 | Chốt ADR-007, ADR-008 (đủ để viết test Silver/Airflow) | ADR | T-000 | S |

### M1 — Bronze → Silver → Gold đạt AC
| ID | Task | AC | Phụ thuộc | Cỡ |
|---|---|---|---|---|
| T-110 | Hoàn tất `pipeline_storage` (bỏ client MinIO; gốc dữ liệu từ settings); dọn literal path | AC-000-01…04 | T-003 | M |
| T-100 | Bronze: thêm test bảo toàn dòng, idempotency, resume | AC-001-01…03 | T-003 | M |
| T-101 | Bronze: dọn `kaggle/`, `monitoring/`, `state/`, `sample/` theo V7 §3.1; `sample/` → `scripts/dev/` | AC-001-06 | T-100 | S |
| T-102 | Silver: chuẩn hoá reason code + metrics `rows_*`; test | AC-002-01, 02 | T-003 | M |
| T-103 | Silver: dedup **trước** khi bỏ `ingest_time`, tie-break tất định | AC-002-03, 06 | T-102 | S |
| T-104 | Benchmark lọc ngôn ngữ trên 100k dòng, ngoại suy toàn bộ; chốt ADR-009 | NFR-002-04 | T-002 | S |
| T-105 | Silver: ghi atomic theo category + ngân sách spill (`max_temp_directory_size`); chạy category lớn nhất | AC-002-04, 05 | T-102 | M |
| T-106 | Gold: viết `metrics.md` (định nghĩa metric), thêm tham số `as_of_date` | AC-003-01, 04 | T-103 | M |
| T-107 | Gold: đồng bộ tests với API hiện tại; golden test cho `agg_*` | AC-003-02, 03, 05 | T-106 | M |
| T-108 | Gold: rebuild `agg_category`, `agg_category_period`, `agg_product` cho 37 category | AC-003-06 | T-107 | L |
| T-109 | Chạy đầy đủ 37 category Bronze→Gold, lưu báo cáo metrics vào `docs/run-reports/` | AC-001-04, AC-002-04 | T-105, T-108 | L |

### M2 — Orchestration & triển khai local
| ID | Task | AC | Phụ thuộc | Cỡ |
|---|---|---|---|---|
| T-200 | Pin version image (Airflow, Postgres, ChromaDB, Superset nếu có); bỏ `:latest` | AC-004-05 | T-004 | S |
| T-201 | Xoá service/biến MinIO khỏi compose, `.env`, `.env.example` | AC-004-03 | T-004 | S |
| T-202 | Tách service `pipeline` (limit ~6GB) theo ADR-007; Airflow gọi qua `DockerOperator`/`BashOperator` | FR-004-03 | T-005 | M |
| T-203 | Hoàn thiện 3 DAG: phụ thuộc, pool 1 slot, chạy theo category | AC-004-02, 04 | T-202, T-109 | M |
| T-204 | E2E DAG trên fixture; kiểm `docker stats` với limit từng service | AC-004-01, 02 | T-203 | M |

### M3 — Lớp phục vụ phân tích (chạy song song được với M4)
| ID | Task | AC | Phụ thuộc | Cỡ |
|---|---|---|---|---|
| T-300 | Chốt ADR-003 và ADR-004 | — | T-108 | S |
| T-301 | Viết datasets SQL chỉ đọc `agg_*` | AC-006-03 | T-300 | M |
| T-302 | Dựng dashboard theo US-6.1…6.4, bộ lọc category/thời gian | AC-006-01, 02 | T-301 | L |
| T-303 | Export dashboard vào `analytics/superset/dashboards/`; thử import vào instance sạch; kiểm bind loopback | AC-006-01, 04 | T-302 | M |
| T-310 | *(nếu ADR-003 = B/C)* Ước lượng dung lượng, viết DDL + migration | AC-005-01 | T-300 | M |
| T-311 | *(nếu ADR-003 = B/C)* Loader Gold → Postgres bằng `COPY` | AC-005-02, 03 | T-310 | M |

### M4 — Embedding & vector store
| ID | Task | AC | Phụ thuộc | Cỡ |
|---|---|---|---|---|
| T-400 | Chốt ADR-006 (phạm vi) và ADR-008 (cột văn bản) | — | T-105 | S |
| T-401 | Sampler tất định xuất danh sách `review_id` | FR-007-01 | T-400 | M |
| T-402 | Embedder fp16, shard `.npy` + manifest, resume | AC-007-01, 02, 05 | T-401 | M |
| T-403 | Upsert Chroma + metadata + `embedding_version` | AC-007-03 | T-402 | M |
| T-404 | Soạn 20 truy vấn vàng, eval retrieval | AC-007-04 | T-403 | M |

### M5 — RAG & recommendation
| ID | Task | AC | Phụ thuộc | Cỡ |
|---|---|---|---|---|
| T-500 | Chốt ADR-005 (LLM) dựa trên kết quả T-404 | — | T-404 | S |
| T-501 | Retrieval service (thư viện thuần Python) + lọc metadata | FR-008-01, 05 | T-403 | M |
| T-502 | Prompt có trích dẫn, ngưỡng "không đủ dữ liệu" | AC-008-01, 02 | T-500, T-501 | M |
| T-503 | Bộ eval 30 câu + script chấm | AC-008-03 | T-502 | M |
| T-504 | Recommendation content-based | FR-008-04 | T-501 | M |
| T-505 | Đo VRAM khi phục vụ | AC-008-04 | T-502 | S |

### M6 — Web *(hoãn; chỉ lập kế hoạch chi tiết khi M4–M5 đạt AC)*
| ID | Task | AC | Cỡ |
|---|---|---|---|
| T-600 | Backend FastAPI theo contract, `docker-compose.web.yml`, `.env.web.example` | AC-009-01, 02 | L |
| T-601 | Frontend + Dockerfile | FR-009-02 | L |
| T-602 | Kiểm bảo mật trước khi public | FR-009-03 | M |

---

## 8. Truy vết, tiến độ và Definition of Done

### 8.1 Bảng tiến độ theo AC *(audit mới nhất: 2026-12-04)*

| Spec | Test | Module chính | AC tổng | AC đạt |
|---|---|---|---|---|
| SPEC-000 | AC-000-01 fixture integration; JSONL schema test | `pipeline/storage`, `pipeline/dlq`, `utils/`, `configs/` | 4 | 1 |
| SPEC-001 | AC-001-02: xử lý lại fixture không đổi checksum/nhân file | `pipeline/bronze/` | 6 | 1 |
| SPEC-002 | Fixture reason-code/dedup/cleaner; chưa đạt AC đầy đủ | `pipeline/silver/` | 6 | 0 |
| SPEC-003 | AC-003-05: API hiện tại pass và test được collect | `pipeline/gold/` | 6 | 1 |
| SPEC-004 | Chưa có test compose/DAG theo AC | `airflow/`, `docker*`, `.env*` | 5 | 0 |
| SPEC-005 *(có điều kiện)* | Chưa có | `warehouse/sql/` | 3 | 0 |
| SPEC-006 | Chưa có | `analytics/superset/` | 4 | 0 |
| SPEC-007 | Chưa có | `pipeline/embedding/`, `vector_store/` | 5 | 0 |
| SPEC-008 | Chưa có | `web/backend/services/` | 4 | 0 |
| SPEC-009 *(hoãn)* | Chưa có | `web/` | 2 | 0 |
| **Tổng** | **3/45 AC verified** | | **45** | **3** |

### 8.2 Definition of Done (một task / một spec)
- [ ] Mọi AC liên quan có test hoặc phép đo, **đã chạy và pass**; `pytest --collect-only` liệt kê các test đó (không file test rỗng).
- [ ] Spec/ADR/sổ drift được cập nhật trong cùng commit nếu hành vi thay đổi.
- [ ] Metrics của lần chạy kiểm chứng được lưu (RAM đỉnh, VRAM nếu có, spill đĩa, `rows_*`).
- [ ] Qua bước kiểm Constitution §6.4.
- [ ] Code do AI sinh đã được review tay theo diff; không có bí mật trong repo; mỗi file mới có comment đường dẫn ở dòng 1.

### 8.3 Quy trình làm việc với công cụ AI
1. **Specify / Plan:** dùng chế độ Plan/Architect (không sửa file) để viết và sửa spec, plan, ADR.
2. **Tasks:** mỗi task là một prompt độc lập — dán đoạn FR/AC liên quan, đường dẫn file đích và ràng buộc Constitution; không giao nhiều task một lần.
3. **Implement:** Agent mode, một task mỗi lần, tắt auto-approve. Mô hình nhỏ chạy local chỉ dùng để nháp spec/docstring, không dùng sinh code triển khai.
4. **Verify:** tự chạy `pytest tests/spec -q` và `pytest --collect-only`; không tin báo cáo "pass" của agent khi chưa đọc diff.
5. **Reconcile:** mỗi tuần chạy lại toàn bộ `tests/spec`, cập nhật bảng §8.1 và sổ drift §3.

---

## 9. Đối chiếu checklist V7 → task V8

| Mục checklist V7 | Trạng thái V7 | Task V8 |
|---|---|---|
| Gộp `dlq/` và `storage/` dùng chung | [x] | (xong; kiểm bằng AC-000-02) |
| Sửa lỗi chính tả, gộp `db_config.py` trùng | [x] | (xong) |
| Stub `silver_cleaning_dag.py` | [x] | T-203 (hoàn thiện DAG) |
| Gộp `pipeline/bronze/` còn lại | [ ] | T-101 |
| Viết `pipeline/silver/*` | [ ] (đã ~70%) | T-102…T-105 |
| Viết `pipeline/gold/*` | [ ] (đã ~60%) | T-106…T-108 |
| Sửa `pipeline_storage.py` sang filesystem thuần | [ ] | T-110 |
| Xoá service `minio` + biến `.env` | [ ] | T-201 |
| Dời `superset/` → `analytics/superset/`; `backend/`,`frontend/` → `web/` | [ ] | T-300…T-303, T-600 |
| Tách `docker-compose.web.yml`, tạo `.env.web.example` | [ ] | T-600 (hoãn) |
| Setup Postgres star schema | [ ] | T-310, T-311 (có điều kiện ADR-003) |
| Chạy thử Phase 1–3 trên 1 TSV mẫu | [ ] | T-002, T-003, T-204 |
| Phase 4B embedding có checkpoint resumable | [ ] | T-401…T-403 |
| Superset dashboard local + export | [ ] | T-302, T-303 |

---

## 10. Việc cần bạn quyết trước tiên

1. **Xác nhận sổ drift §3** (đặc biệt D-1…D-6) có đúng với repo hiện tại không — spec V8 được viết theo hiện trạng này.
2. **ADR-003** (Gold có vào Postgres không) — quyết định này có thể loại cả SPEC-005 và đổi nguồn dữ liệu của dashboard.
3. **ADR-006** (phạm vi embedding) — 110M review không thể nằm trong ChromaDB 1GB; cần chốt tập con.
4. Duyệt các ngưỡng "(đề xuất)" trong §5 hoặc thay bằng số của bạn.
