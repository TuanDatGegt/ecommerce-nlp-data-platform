<!-- specs/010-nlp-model-training/decisions.md · spec010-managed: v2 -->
# SPEC-010: Quyết định kiến trúc

## ADR-010-01: Đọc Silver bằng DuckDB
Đọc cả category vào pandas từng gây OOM. Mọi truy vấn lấy cột cần thiết và lọc ngay trong SQL; mẫu tất định bằng `ORDER BY hash(...) LIMIT n` (không dùng `USING SAMPLE BERNOULLI` vì chỉ nhận phần trăm).

## ADR-010-02: Một định nghĩa split duy nhất theo `hash(product_id)`
Trước đây có ba định nghĩa khác nhau (split ngẫu nhiên theo sao, md5 trong Python, `HASH` trong DuckDB), dễ gây rò rỉ giữa train và test. Nay chỉ `split.py` định nghĩa (SQL), mọi nơi dùng lại. `hash()` của DuckDB không đảm bảo ổn định giữa các phiên bản, nên split được ghi cố định vào dữ liệu đã build và manifest ghi `duckdb_version`.

## ADR-010-03: Shard theo từng category, chỉ build phần cần dùng
Một lệnh COPY toàn bộ ~110M dòng với PARTITION_BY vừa tốn RAM/đĩa tạm (từng gây lỗi ở Silver), vừa vượt giới hạn số file mở. Chạy từng category, ghi vào thư mục `.building`, resume bằng marker, chỉ build `max_chunks` shard đầu rồi mới đổi tên thành thư mục chính thức.

## ADR-010-04: Mỗi chunk một subprocess
`del` + `gc.collect()` không trả RAM cho hệ điều hành với pandas/pyarrow. Subprocess thoát thì RAM và VRAM được thu hồi hoàn toàn, đồng thời cho resume miễn phí. Orchestrator là nơi duy nhất ghi `chunk_log.jsonl` và `state.json`; worker chỉ trả file kết quả. Lịch LR dùng chung toàn bộ chunk để tránh khởi động lại warmup.

## ADR-010-05: ABSA hoãn
Dữ liệu chỉ có `star_rating`, không có nhãn khía cạnh. Mở lại khi chọn được nguồn nhãn (luật từ khoá, LLM gán, hay tập nhỏ gán tay) và định nghĩa cách đo.

## ADR-010-06: Artifact ngoài repo, một file cấu hình
Model, checkpoint, shard, báo cáo nằm dưới `NLP_ARTIFACT_PATH` (mặc định `<DATA_LAKE_PATH>/nlp`) vì nặng và ổ có hạn. Cấu hình gộp vào `configs/nlp/config.yaml`.

## ADR-010-07: Backbone và tham số cho RTX 3050 4GB
`sentence-transformers/all-MiniLM-L6-v2` (nhỏ, cùng họ model dự kiến cho embedding), `max_seq_length=128`, `batch_size=16`, `grad_accum=2`, fp16, dynamic padding.
