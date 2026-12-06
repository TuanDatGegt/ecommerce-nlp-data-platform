# Review Analytics Platform — Roadmap V8 (Spec-Driven Development)

> **Phiên bản:** V8.3 · 2026-12-05 · cập nhật từ V8.2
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
Audit cập nhật 2026-12-05: `PYTHONPATH=$PWD pytest -q` đạt **64 passed**; `pytest --collect-only -q` thu thập **64 tests**. Có **8/45 AC được xác minh**: AC-000-01, AC-001-02, AC-002-01…05, AC-003-05. Ba test analytical-book/mart mới pass nhưng chưa được ánh xạ thành AC SPEC-006/009; số AC không đổi. Bronze có 37/37 file, 109,822,696 dòng, 0 lỗi. Silver có 37 partition; Gold production hiện có từ lần chạy trước. T-105 xác nhận Wireless là category lớn nhất (9,001,289 rows) và đo trong scratch: N=16 RSS tối đa 4,950.8 MiB, spill tối đa 1.81 GiB; row count + content SHA-256 khớp qua rerun. Analytical marts mới chỉ được build trên fixture scratch; chưa ghi Gold production và chưa có số đo latency/RAM dashboard trên dữ liệu thật.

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
| Bronze ingestion | SPEC-001 | ~70% | User-run Bronze: 37/37 file, 753 part, 109,822,696 dòng, 0 lỗi; partition `category=` | Bảo toàn dòng/DLQ cho malformed TSV; schema đóng băng; đo RAM; tên file cần gắn source_file | 6 |
| Silver cleaning/validation | SPEC-002 | ~70% | T-102–T-105 đã kiểm thử; Silver production hiện có 37 category; Wireless scratch đạt RSS/spill/checksum | Xác nhận Silver production được tạo từ Bronze hiện tại; kiểm soát language-filter và metrics full run | 6 |
| Gold / features / aggregations | SPEC-003 | ~60% | Gold force-run 37/37 category; 296 file theo category, 6 bảng dashboard toàn cục; dimension có 15,300,068 sản phẩm và 109,822,696 review | Chốt metric/`as_of_date`; ánh xạ golden tests/AC và đo peak RSS liên tục | 6 |
| Airflow & triển khai local | SPEC-004 | ~45% | Có DAG và Docker Compose; một số cấu hình lệch roadmap | Diff compose/.env với spec; bỏ MinIO; pin version; chốt ADR-007; phụ thuộc DAG + pool | 5 |
| PostgreSQL warehouse | SPEC-005 | ~10% | Chưa có schema trong `warehouse/sql/` | **Chờ ADR-003** — có thể không cần | 3 (có điều kiện) |
| Dashboard phân tích | SPEC-006 | ~10% | FastAPI analytical book 6 chương và job tạo mart đã có code/test; marts production chưa được tạo | SPEC-006 là Superset: datasets SQL, dashboard export/import và các AC vẫn chưa làm | 4 |
| Embedding / vector store | SPEC-007 | ~5% | Chỉ có ChromaDB trong Compose | Chốt phạm vi embedding (ADR-006); embedder resumable | 5 |
| RAG / recommendation | SPEC-008 | ~5% | Chưa triển khai đáng kể | Chốt LLM (ADR-005); retrieval + trích dẫn + bộ eval | 4 |
| Web cho người dùng | SPEC-009 | — | Dashboard analytics read-only đã có; chatbot/recommendation vẫn chưa triển khai | Dashboard MVP chưa đáp ứng contract đầy đủ/AC SPEC-009; chat/RAG vẫn hoãn | 2 |

### Audit phiên bản mới nhất — 2026-12-05

| Hạng mục đo | Kết quả |
|---|---|
| Thu thập test | `pytest --collect-only -q`: 61 test |
| Test chạy | `PYTHONPATH=$PWD pytest -q`: 61 passed (12 warnings) |
| AC đã xác minh | 8/45: AC-000-01, AC-001-02, AC-002-01…05, AC-003-05; AC-002-04/05 có thêm phép đo scratch Wireless |
| Gold/E2E | Gold force-run từ Silver hiện có: 37/37 category thành công; không chạy lại/ghi Silver trong lần Gold refresh |
| Docker Compose | Cấu hình hợp lệ với env giả để xác minh cú pháp; cần cung cấp `AIRFLOW__CORE__FERNET_KEY` local trước khi chạy |
| Phân vùng | Bronze và Silver dùng `category=`; test kiểm tra đúng partition |
| T-102 / Silver | Đủ 5 reason code; DLQ ghi đủ 1.001/1.001 lỗi; fixture sạch tạo 0 DLQ; metrics kiểm tra `8 = 2 + 5 + 1 + 0` và fail khi mất cân bằng |
| T-103 / Dedup | Mới nhất theo `ingest_time`; cùng timestamp dùng tie-break `batch_id` rồi trường ổn định; đảo thứ tự input và chạy lại giữ nguyên kết quả |
| T-104 / Language detector | Mẫu cố định 100K review_body không null từ `Wireless/part_00000.parquet`; thời gian inference (không gồm đọc mẫu/khởi tạo model): fastText 8.52 s, 11,742 dòng/s, peak RSS tiến trình 1,054.7 MiB; langdetect 148.67 s, 673 dòng/s, peak RSS 991.0 MiB. Bộ kiểm tra độc lập 50 câu (10 ngôn ngữ) đạt 49/50 cho mỗi detector. Ngoại suy 110M: 2.60 giờ CPU vs 45.43 giờ; chưa tính I/O, chạy song song hay phân bố ngôn ngữ thực. ADR-009 chọn fastText; đây chưa phải AC pass. |
| T-105 / RAM-spill, idempotency | Wireless (largest of 37 categories): 61 Bronze parts, 9,001,289 rows, scratch không ghi đè production; `memory_limit=4.5GiB`, `threads=1`, spill cap 50GiB. Unbucketed: peak RSS 8,996.3 MiB, spill 1,508,311,040 B, 221.93 s. N=16: peak RSS 4,950.8 MiB, spill 1,938,522,112 B, 268.99 s. Rerun N=16: peak RSS 4,949.3 MiB, spill 1,946,910,720 B, 271.78 s. N=16 RSS theo phase (MiB): Bronze bucketize 4,950.8; validate ≤586.9; dedup ≤1,160.2; Parquet write ≤1,575.2; language filter chưa áp dụng (0 rows). Cả ba lượt: 9,001,289 in/out, 0 DLQ, 0 dedup; canonical content SHA-256 cùng là `8b9adfca0ced9d4dfdc680fb7db3d15d38af2ec4c6288d924e81f170ef830e7f`. N=16 đạt RSS/spill budget; AC-002-04/05 verified. Pipeline elapsed không gồm tính hash hậu kiểm (107–122 s); không chạy Silver/Gold production. |
| Nền tảng | DLQ theo JSONL, checkpoint ghi temp rồi replace atomic; metrics có `rows_in/out/dlq/deduped/filtered_lang` |
| Bảo mật | `.env` đã bị ignore và không có trong Git history; `.env.example` chỉ có tên biến; rotate credential vẫn cần làm thủ công |
| Embedding/RAG/chat | Chưa triển khai; không nằm trong scope dashboard phiên này |

#### Dashboard read-only — 2026-12-05

Dashboard API/UI ban đầu chỉ đọc snapshot Gold đang có; sau đó Gold được force-run từ Silver hiện có (không chạy lại/ghi Silver). Gold NLP Wireless hiện có **8,620,229 rows** so với Bronze/Silver **9,001,289**; điều kiện “Gold bằng Bronze nếu không lọc/dedup” không áp dụng vì feature pipeline hiện lọc `MIN_BODY_LEN=10`. Bronze Wireless được kiểm độc lập: rating ngoài khoảng 0, `helpful_votes > total_votes` 0, ID null/blank 0, duplicate `review_id` 0; không cần đổi validator dựa trên số liệu này.

| Phần | Bằng chứng |
|---|---|
| API/UI | `/health`, `/categories`, category summary, rating distribution, monthly trend, top products, paginated reviews; static HTML/CSS/JS, category/tháng filter, loading/error/empty states, mobile layout và sortable product table |
| Tính metric | Dùng category-month Gold để tính review count, rating distribution, avg rating và trend; `verified_pct` all-time lấy từ `rating_verified` (với bộ lọc tháng, weighted từ `verified_pct` tháng đã làm tròn); top products lấy bảng Gold hiện có (top 1,000/category), ngưỡng mặc định 10; top products được ghi rõ là toàn kỳ vì Gold không có breakdown thời gian theo product |
| Kiểm tra tay | `Personal_Care_Appliances`: 84,511 reviews; ratings [10,954, 5,310, 6,943, 13,476, 47,828] (tổng khớp); avg rating 3.97; verified 73.35%; top product có 3,795 reviews, avg rating 4.4. API khớp truy vấn Gold độc lập |
| Smoke test | 2 test web bao phủ KPI/ratings/trend/top product, phân trang, lọc tháng, lỗi 4xx; toàn bộ suite hiện 61/61 passed và 61 test collected. AC vẫn 8/45 vì chưa gán/đối chiếu smoke tests web với AC SPEC-006/009 |
| Wireless latency | Cold / cached p50 (ms): health 42.5/24.4; categories 129.2/0.9; summary 53.2/4.5; ratings 28.9/4.8; trend 30.6/4.9; top products 33.1/4.7; reviews 1,901.3/4.6 |
| RAM | Peak RSS native web process 407.8 MiB (<2 GiB), DuckDB `memory_limit=512MiB`, `threads=1`; query được tuần tự hóa để giữ một connection DuckDB hoạt động; cached endpoint p50 đều <3s |
| Triển khai | `docker/docker-compose.web.yml` chỉ còn 1 service, mount `/data` `:ro`, root filesystem read-only, không PostgreSQL/Chroma. Image build thành công; container healthy, đọc 37 category và API trả Wireless 8,620,229 rows. `docker stats` sau smoke: 50.98 MiB |
| Snapshot | Footer API lấy timestamp file Gold mới nhất; lần đo này là `2026-12-05T13:51:21+07:00` |

#### Gold product short names — implementation and scratch evidence

Silver không có `ingest_time`; theo lựa chọn đã xác nhận, `dim_product` chọn
`product_title` từ `review_date` mới nhất, rồi tie-break tất định bằng
`product_title DESC` và `review_id DESC`. Dimension có một dòng mỗi
`(category, product_id)` với `product_title` gốc, `short_name`, `name_rule` và
`review_count`. Chuẩn hóa chỉ chạy một lần trên sản phẩm distinct; tên gọn
được dùng trong top-products, còn title gốc vẫn có cho chi tiết/tooltip.

`GET /word-cloud` gộp theo `(category, short_name)` và cộng
`dim_product.review_count`; các biến thể tên (ví dụ cùng model khác độ dài
cable) vì vậy có thể gộp vào một mục. `product_name.py` dùng bộ noise/kind
terms cấu hình tại module, không gọi mạng/LLM.

Kiểm chứng scratch Wireless, không ghi vào Gold production: 906,527 sản phẩm
distinct; hai lần build lần lượt 20.4 s và 19.9 s, canonical content
SHA-256 giống nhau (`5991b5a9a6e6322131ceae5cc537736ca7a495eff4710d0cb0e1c6c268c737b3`);
peak RSS 1,325.8 MiB. Bảng top 200 lấy từ Gold Wireless hiện có khớp Silver
dimension đủ 200/200 sản phẩm. Phân bố rule: `cut` 130 (65.0%),
`brand_kind` 59 (29.5%), `truncate` 11 (5.5%), `fallback` 0. Sau hai vòng
chỉnh theo mẫu (giữ prefix model gọn cho Anker, thêm `memory card`, xử lý title
bắt đầu bằng loại sản phẩm), không còn short name dưới 8 ký tự hoặc short name
còn dấu phẩy. Có 48 product ID thuộc 21 nhóm tên trùng; chấp nhận được và
được cộng trọng số trong word cloud. CSV top-200 được giữ trong session files
để duyệt.

Sau khi người dùng xác nhận chạy mới Gold, full Gold pipeline chạy `--force`
từ Silver hiện có, không chạy lại/ghi Silver: **37/37 category thành công**,
không có category lỗi. Thời gian wall từ log là 2,973.6 s (~49 phút 34 giây),
cấu hình Gold `memory_limit=4.5GB`, `threads=1`, spill cap 50GB; riêng bước
dimension dùng connection `1GiB`, `1 thread`. RSS được quan sát qua các lần
kiểm tra tiến trình tối đa khoảng 2.6 GiB (không phải phép đo peak liên tục).
Đã xác nhận đủ 296 file theo category (NLP, dim_product và 6 bảng dashboard)
và 6 bảng Dashboard toàn cục.

Post-run kiểm tra toàn bộ dimension: 15,300,068 sản phẩm, tổng
`review_count` 109,822,696 (khớp tổng Silver), 0 tên rỗng, max length 50.
37,000 hàng top-products đều có short_name. Gold NLP có 106,311,784 hàng theo
cấu hình lọc hiện tại; Wireless có 8,620,229 hàng NLP, 906,527 sản phẩm
distinct trong dim_product và 9,001,289 reviews được đếm trong dimension.
API trên Gold mới trả 200 cho health/categories/summary/top-products/word-cloud;
top 20 Wireless đều có short_name. Top-200 ID sau refresh khớp hoàn toàn bảng
CSV đã tạo trước đó. `PYTHONPATH="$PWD" pytest -q` sau thay đổi pipeline đạt
**61 passed** (12 warnings). Các test mới trong `tests/gold/` chưa làm tăng AC
đã xác minh vì chưa được ánh xạ thành AC riêng; tổng AC vẫn **8/45**.

#### Interactive analytical book — Phase A

Đã thêm job offline `pipeline/gold/analytical_marts.py`, API chỉ đọc trong
`web/backend/book_db.py` + `main.py`, và giao diện 6 chương trong
`web/frontend/`. Job nguồn là Silver Parquet đầy đủ, không phải
`nlp_features` đã lọc `MIN_BODY_LEN=10`; các request chart chỉ đọc
`gold/marts/mart_*.parquet`. Chương 4–5 là trang giữ chỗ do chưa có chart
được chỉ định.

| Chương / chart | Mart và cột sử dụng | Định nghĩa / trạng thái |
|---|---|---|
| Ch1 KPI, 1–4 | `mart_overview`, `mart_category_analytics`: `review_count`, `star1..star5`, `verified_count`, `year/month`, `category` | Rating TB tính từ số đếm sao; positive = 4–5 sao; verified = số verified / tổng review. Product count là toàn kỳ. |
| Ch2 KPI, 5–6, 8 | `mart_product_summary`: `short_name`, `review_count`, `star1..star5`, ngày đầu/cuối | Treemap dùng short_name; top 10 và scatter dùng ngưỡng tối thiểu; scatter cap 300 điểm. Ranking sản phẩm toàn kỳ. |
| Ch2 chart 7 | `mart_category_analytics`: `star1..star5`, category/time | 100% stacked rating; áp dụng bộ lọc thời gian. |
| Ch2 chart 9 | `mart_product_names`: `short_name`, `review_count`, `product_count` | Gộp theo `(category, short_name)`, cộng trọng số review_count; toàn kỳ. |
| Ch3 search, 11–15 | `mart_product_summary`, `mart_product_monthly`: product ID/tên, year/month, count và số đếm sao, ngày review | Search ID/short_name; review seasonality theo `review_date`; không diễn giải là ngày mua/doanh số. |
| Ch3 chart 16 | `mart_product_feedback`: `review_date`, `review_headline`, `helpful_votes`, rating/verified | Tối đa 10 review/product, ưu tiên helpful_votes, tie-break date/review_id; timeline là toàn kỳ. |
| Ch6 chart 29–32 | `mart_review_quality`: histogram bin cố định, sums votes, rating theo verified/Vine | Helpfulness = SUM(helpful_votes)/SUM(total_votes), mẫu số 0 trả null; rating group dùng rating_sum/rating_count. |
| Ch4–5 | — | Giữ chỗ; chưa có yêu cầu dữ liệu/charts nên không tạo metric. |

Filter ngày tác động lên KPI/chuỗi thời gian tương ứng; ranking sản phẩm,
word cloud, product count và chart 16 được ghi rõ là toàn kỳ. Category selector
là category đang khám phá; Ch1 vẫn so sánh toàn bộ category. `COPY` ghi file
`.tmp` rồi `os.replace`; test scratch kiểm tra row count, metric sums và nội
dung canonical giống nhau khi chạy lại. Chưa chạy job trên Gold production
hoặc đo latency/RAM thực tế; cần xác nhận riêng trước khi tạo/ghi đè
`gold/marts/`.

**Phase B — văn bản nhẹ (code + fixture đã kiểm; chưa có mart production):**

| Phần | Mart/API | Bằng chứng và giới hạn |
|---|---|---|
| Chart 10, 17 | `mart_word_cloud`, `GET /book/word-cloud` | Tính top K=100/category (có thể đặt `GOLD_MART_WORD_CLOUD_TOP_K` khi build); lowercase, tách token chữ, bỏ stopword tiếng Anh, token <3 ký tự và số; trọng số là số lần xuất hiện. Mart chỉ có `word, weight`, không chứa body. Cả hai chart hiện hiển thị top từ của category đang chọn. |
| Chart 22 | `mart_review_detail`, `GET /book/reviews` | Dữ liệu chi tiết gồm review_id, category/product, date, rating, headline, body, verified, helpful_votes; đây là mart duy nhất giữ body để phục vụ bảng. API chỉ trả `body_excerpt` tối đa 500 ký tự. Filter category/product/rating/start_date/end_date có tham số hóa; phân trang keyset ổn định theo `review_date DESC NULLS LAST, review_id ASC`, page size 1–100. |

Test scratch kiểm tra stopword/token số bị loại, word-cloud mart không có
`review_body`, review-detail giữ `review_id` và body; API kiểm tra filter,
excerpt 500 ký tự, cursor qua ngày đồng hạng/null và tham số sai. Full suite:
`PYTHONPATH="$PWD" pytest -q` **64 passed** (12 warnings), collect **64**;
AC vẫn **8/45** do chưa có AC Phase B được audit/ánh xạ. Người dùng chưa cho
phép ghi production marts; không có dữ liệu hoặc benchmark thật cho Phase B.

**Phase C — bộ lọc, proxy rating và khung NLP (code + fixture; chưa build production mart):**

| Phần | Mart/API/UI | Bằng chứng và giới hạn |
|---|---|---|
| Chart 14, 24 | `mart_rating_proxy`, `GET /book/rating-proxy` | Nhóm positive 4–5 sao, neutral 3 sao, negative 1–2 sao; UI ghi rõ “rating-based, không phải NLP”. |
| Chart 18–21, 23, 25–28 | Trang chương 4–5 | Placeholder “Cần chạy NLP”; không thêm model, embedding hoặc suy luận từ body. |
| Bộ lọc toàn cục | Overview, Category/Product Explorer, quality, proxy, reviews và CSV | Date/month, year/month, product, rating, verified, Vine truyền bằng query params; SQL bind giá trị. `mart_rating_proxy` giữ helpfulness bucket và vote sums để các aggregate facet lọc được. |
| Chart 22 / export | `/book/reviews`, `/book/reviews.csv` | Review có phân trang keyset; CSV giới hạn 10.000 dòng; review body chỉ xuất hiện trong detail mart/API excerpt. |
| Drill-down / slide UI | UI | 8 slide điều hướng Previous/Next; chương 2 tách Review Explorer, chương 3 tách Review Timeline. Click category → sản phẩm → review; bộ lọc giữ nguyên. Toolbar bộ lọc thu gọn; desktop landscape khóa cuộn trang, mobile vẫn cho cuộn. |

`pipeline/gold/pipeline.py` tạo analytical marts sau full Gold run; `--consolidate-only`
cũng rebuild marts từ cấu hình Silver/Gold mà không chạy lại từng category. Sau
khi đổi schema `mart_rating_proxy`, cần chạy một trong hai đường này trước khi
dùng bộ lọc nâng cao; không có production data nào được đọc/ghi trong phiên.
Mặc định DuckDB cho analytical marts là `GOLD_MART_DUCKDB_MEMORY_LIMIT=6GB`,
`GOLD_MART_DUCKDB_THREADS=2` để giảm peak RAM so với cấu hình 5GB/4 threads đã
OOM; biến môi trường truyền trực tiếp sẽ ghi đè các mặc định này.
Chart 9 và word cloud review là số liệu theo category/toàn kỳ. Chart 16 dùng
tối đa 10 ứng viên helpful đã chọn sẵn khi build mart; khi bật filter facet,
API lọc trên tập ứng viên đó, nên đây không phải top-10 chính xác trên toàn bộ
review đã lọc.

Fixture kiểm tra bộ lọc chéo cho overview/category/product/quality/proxy, tổng
mart theo review, UI chương và pipeline hook. `PYTHONPATH="$PWD" pytest -q`:
**66 passed**, 12 warnings; `pytest --collect-only -q`: **66 collected**.
AC vẫn **8/45**; test dashboard này chưa được ánh xạ thành AC chính thức. Chưa
đo latency/RAM hoặc xác nhận số liệu trên production marts; người dùng sẽ tự
chạy bước tạo dữ liệu.

**Đường găng.** SPEC-000 → 001 → 002 → 003 là nền cho mọi thứ còn lại. Dashboard analytics read-only đã được triển khai trên Gold hiện có; Superset export và chatbot/RAG web vẫn hoãn. Embedding (SPEC-007, chỉ cần Silver) và các phần còn lại tiếp tục theo dependency riêng; RAG (SPEC-008) đi sau Embedding.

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
| D-12 | NFR-002-01 của V7: DuckDB `memory_limit=6GB`, `threads=3` | Wireless unbucketed với 4.5GiB/1 đạt 8,996.3 MiB process RSS; N=16 giảm xuống tối đa 4,950.8 MiB | Chốt cấu hình Silver 4.5GiB/1 thread, bucket N=16 cho category lớn | T-105 |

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
| ADR-009 | Công cụ lọc ngôn ngữ | ✅ Accepted (T-104, tạm chốt) | `langdetect` · fastText `lid.176.ftz` · bỏ lọc | Chọn fastText: 100K dòng trong 8.52 s (11,742 dòng/s), so với langdetect 148.67 s (673 dòng/s), nhanh hơn 17.46×. Peak RSS lần lượt 1,054.7/991.0 MiB; cả hai đạt 49/50 (98%) trên 50 câu ngắn có nhãn thủ công thuộc 10 ngôn ngữ. Ngoại suy tuần tự 110M: fastText ~2.60 giờ CPU, langdetect ~45.43 giờ. Accuracy corpus nhỏ/tự soạn, không phải nhãn review thực; benchmark chỉ trên `Wireless` 100K, chưa chạy lọc vào pipeline/full dataset. | SPEC-002 | M1 |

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
| NFR-002-01 | DuckDB `memory_limit='4.5GiB'`, `threads=1`; process RSS ≤ 6 GiB | ✅ (Wireless N=16 peak 4,950.8 MiB) |
| NFR-002-02 | Không OOM ở category lớn nhất | ✅ (Wireless N=16 hoàn tất) |
| NFR-002-03 | Spill đĩa ≤ 50 GiB; temp dir nằm trên ổ còn đủ chỗ | ✅ (N=16 peak spill 1,946,910,720 B; cap 50 GiB) |
| NFR-002-04 | Throughput lọc ngôn ngữ được đo; ngoại suy cho toàn bộ dữ liệu nằm trong ngưỡng chấp nhận (ADR-009) | 🔴 |

| AC | Tiêu chí | Cách kiểm |
|---|---|---|
| AC-002-01 | Fixture chứa từng loại vi phạm → mỗi dòng vào DLQ đúng reason code; fixture sạch → 0 dòng DLQ | Unit/integration test |
| AC-002-02 | Mỗi category: `rows_bronze = rows_silver + rows_dlq + rows_deduped + rows_filtered_lang` | Kiểm bằng metrics |
| AC-002-03 | Không có `review_id` trùng trong Silver của mỗi category; với 2 bản trùng, bản `ingest_time` mới hơn được giữ | Test SQL + fixture |
| AC-002-04 | Category lớn nhất chạy xong không OOM, RAM đỉnh ≤ 6GB, spill ≤ ngân sách | ✅ Scratch Wireless N=16: tối đa 4,950.8 MiB RSS, 1.81 GiB spill (<50 GiB) |
| AC-002-05 | Chạy lại cùng category → kết quả giống hệt (số dòng + checksum nội dung) | ✅ Unbucketed, N=16 và rerun N=16: cùng 9,001,289 rows + canonical content SHA-256 |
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
| T-102 | ✅ Hoàn tất: reason code chuẩn, ghi đủ DLQ và đối soát metrics; test trong `tests/spec/test_ac_002_silver.py` | AC-002-01, 02 | T-003 | M |
| T-103 | ✅ Hoàn tất: dedup theo `ingest_time`, tie-break ổn định; tests khác timestamp, cùng timestamp, input đảo và rerun | AC-002-03, 06 | T-102 | S |
| T-104 | ✅ Hoàn tất: benchmark 100K + bộ nhãn thủ công 50 câu; chốt fastText trong ADR-009 (giới hạn đại diện được ghi nhận) | NFR-002-04 (chưa xác minh trên full dataset) | T-002 | S |
| T-105 | ✅ Hoàn tất: 4.5GiB/1 thread, N=16; Wireless scratch đạt RSS ≤4,950.8 MiB, spill ≤1.81 GiB; unbucketed/N=16/rerun giữ cùng row count + canonical content SHA-256; thêm test resume và Gold multi-part | AC-002-04, 05 | T-102 | M |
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

### M6 — Web *(chatbot/RAG UI hoãn; dashboard analytics read-only đã triển khai theo yêu cầu phiên 2026-12-05)*
| ID | Task | AC | Cỡ |
|---|---|---|---|
| T-600 | Backend FastAPI theo contract, `docker-compose.web.yml`, `.env.web.example` | AC-009-01, 02 | L |
| T-601 | Frontend + Dockerfile | FR-009-02 | L |
| T-602 | Kiểm bảo mật trước khi public | FR-009-03 | M |

---

## 8. Truy vết, tiến độ và Definition of Done

### 8.1 Bảng tiến độ theo AC *(audit mới nhất: 2026-12-05)*

| Spec | Test | Module chính | AC tổng | AC đạt |
|---|---|---|---|---|
| SPEC-000 | AC-000-01 fixture integration; JSONL schema test | `pipeline/storage`, `pipeline/dlq`, `utils/`, `configs/` | 4 | 1 |
| SPEC-001 | AC-001-02: xử lý lại fixture không đổi checksum/nhân file | `pipeline/bronze/` | 6 | 1 |
| SPEC-002 | T-102/T-103/T-105; reason code, DLQ, metrics, dedup fixture; Wireless scratch RSS/spill/checksum | `pipeline/silver/` | 6 | 5 |
| SPEC-003 | AC-003-05: API hiện tại pass và test được collect | `pipeline/gold/` | 6 | 1 |
| SPEC-004 | Chưa có test compose/DAG theo AC | `airflow/`, `docker*`, `.env*` | 5 | 0 |
| SPEC-005 *(có điều kiện)* | Chưa có | `warehouse/sql/` | 3 | 0 |
| SPEC-006 | Chưa có | `analytics/superset/` | 4 | 0 |
| SPEC-007 | Chưa có | `pipeline/embedding/`, `vector_store/` | 5 | 0 |
| SPEC-008 | Chưa có | `web/backend/services/` | 4 | 0 |
| SPEC-009 *(hoãn)* | Chưa có | `web/` | 2 | 0 |
| **Tổng** | **8/45 AC verified** | | **45** | **8** |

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
