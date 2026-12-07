# Cấu hình PostgreSQL + DBeaver CE trước khi nạp Gold/DASHBOARD

Thứ tự: **(1) cài PG → (2) init role/DB → (3) conf → (4) `.env` → (5) DBeaver → (6) dry-run → (7) nạp → (8) kiểm tra.**

## 1. Cài PostgreSQL (Ubuntu 24.04 → PostgreSQL 16)

```bash
sudo apt update && sudo apt install -y postgresql postgresql-contrib
pg_lsclusters            # cột Status phải là "online"
sudo locale-gen en_US.UTF-8   # để CREATE DATABASE dùng được en_US.UTF-8
```

> **Thư mục dữ liệu PG phải nằm trên ext4** (mặc định `/var/lib/postgresql/16/main`).
> Đừng đặt `PGDATA` trên ổ NTFS (`/mnt/data2`): quyền file/`fsync` của NTFS không phù hợp và dễ hỏng cluster.
> Parquet thì vẫn đọc từ ổ đó bình thường.

## 2. Tạo role + database + schema

```bash
# sửa 2 mật khẩu CHANGE_ME_* trong file trước
sudo -u postgres psql -v ON_ERROR_STOP=1 -f sql/00_init_server.sql
```

Kết quả: DB `ecommerce_db` (UTF8), role `ecommerce_app` (chủ sở hữu, dùng để nạp),
role `ecommerce_ro` (chỉ đọc, dùng cho DBeaver/BI), `search_path = gold, public`.
Schema `gold` và các bảng do `load_gold_to_postgres.py` tự tạo từ `sql/01_schema_gold.sql`.

## 3. Cấu hình server (máy 16 GB RAM, ổ NVMe, dùng chung với DuckDB/VS Code)

Tạo file drop-in (Ubuntu đã bật `include_dir conf.d`), không sửa thẳng `postgresql.conf`:

```bash
sudo tee /etc/postgresql/16/main/conf.d/90-ecommerce.conf >/dev/null <<'EOF'
listen_addresses = 'localhost'      # không mở ra mạng ngoài
max_connections = 30
shared_buffers = 2GB                # ~12% RAM, chừa chỗ cho DuckDB (memory_limit 6GB)
effective_cache_size = 8GB
work_mem = 32MB
maintenance_work_mem = 512MB
max_wal_size = 4GB
min_wal_size = 512MB
checkpoint_completion_target = 0.9
random_page_cost = 1.1              # NVMe
effective_io_concurrency = 200
timezone = 'Asia/Ho_Chi_Minh'
log_timezone = 'Asia/Ho_Chi_Minh'
log_min_duration_statement = 500ms  # log query chậm khi làm dashboard
EOF
sudo systemctl restart postgresql   # shared_buffers cần restart
sudo -u postgres psql -c "SHOW shared_buffers;" -c "SHOW listen_addresses;"
```

Lưu ý thực tế: bộ Dashboard chỉ khoảng **~45 nghìn dòng** (vài MB) nên cấu hình mặc định cũng đã đủ nhanh;
các giá trị trên chủ yếu để không phải chỉnh lại khi bạn đưa thêm dữ liệu lớn hơn vào PG sau này.
`pg_hba.conf` mặc định của Ubuntu đã dùng `scram-sha-256` cho kết nối `127.0.0.1` — giữ nguyên.

## 4. File `.env` (cạnh project)

```dotenv
DB_HOST=localhost
DB_PORT=5432
DB_NAME=ecommerce_db
DB_USER=ecommerce_app
DB_PASSWORD=<mật khẩu đã đặt ở bước 2>
```

Phải thêm `.env` vào `.gitignore`. Cài thư viện: `pip install duckdb "psycopg[binary]" python-dotenv`
(script mới dùng **psycopg 3** + COPY, không cần extension `postgres` của DuckDB nên không phải tải extension lúc chạy).

## 5. DBeaver Community

```bash
sudo snap install dbeaver-ce      # hoặc tải .deb từ dbeaver.io
```

Tạo kết nối: **Database → New Database Connection → PostgreSQL**

| Mục | Giá trị |
|---|---|
| Host / Port | `localhost` / `5432` |
| Database | `ecommerce_db` |
| Authentication | Database Native |
| Username | `ecommerce_ro` để xem dữ liệu (dùng `ecommerce_app` nếu cần sửa/DDL) |
| Save password | bật |
| Tab *PostgreSQL* | bỏ chọn "Show all databases" và "Show template databases" |
| Tab *Initialization* (Connection settings) | Auto-commit: bật; Default schema: `gold` |
| Connection type | Development |

Lần đầu DBeaver hỏi tải driver PostgreSQL JDBC → cho tải (cần Internet). Bấm **Test Connection** trước khi Finish.

Tuỳ chọn dễ đọc số liệu (Window → Preferences → Editors → Data Editor → Data Formats; tên mục có thể khác chút giữa các phiên bản):
tắt định dạng số có dấu phân cách nghìn (để copy số không dính dấu `,`) và bật dùng định dạng ngày giờ gốc của DB.

Mở script bằng **Alt+X** (Execute script) khi chạy file `.sql` nhiều câu lệnh; **Ctrl+Enter** chỉ chạy một câu.

## 6–7. Kiểm tra rồi nạp

```bash
python script/load_gold_to_postgres.py --dry-run   # kiểm tra Parquet, chưa chạm DB
python script/load_gold_to_postgres.py             # nạp (một transaction, lỗi => rollback)
python script/load_gold_to_postgres.py --recreate  # khi bạn đổi cột ở Gold: DROP + tạo lại bảng
```

Nếu trước đây đã chạy script cũ, dọn hai bảng cũ nằm ở schema `public`:

```sql
DROP TABLE IF EXISTS public.gold_category_month_stats, public.gold_category_year_stats;
```

## 8. Kiểm tra trong DBeaver

```sql
SELECT 'category_month_stats' t, count(*) FROM category_month_stats
UNION ALL SELECT 'category_year_stats', count(*) FROM category_year_stats
UNION ALL SELECT 'customer_review_buckets', count(*) FROM customer_review_buckets
UNION ALL SELECT 'helpful_vote_buckets', count(*) FROM helpful_vote_buckets
UNION ALL SELECT 'product_stats', count(*) FROM product_stats
UNION ALL SELECT 'rating_verified_stats', count(*) FROM rating_verified_stats;

-- phải ra cùng một số category ở mọi bảng (kỳ vọng 37)
SELECT count(DISTINCT category) FROM category_year_stats;

-- ví dụ truy vấn cho dashboard
SELECT year, sum(review_count) AS reviews, round(avg(avg_rating)::numeric, 2) AS avg_rating
FROM category_year_stats GROUP BY year ORDER BY year;
```
