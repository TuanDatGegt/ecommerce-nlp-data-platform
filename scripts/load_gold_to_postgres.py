## script/load_gold_to_postgres.py
"""
script/load_gold_to_postgres.py

Nạp dữ liệu Gold/DASHBOARD (Parquet) vào PostgreSQL, schema `gold`.
KHÔNG nạp NLP_FEATURES (5.6M+ dòng/part, chỉ dùng trực tiếp từ Parquet).

Luồng chạy:
  1. Tìm file theo pattern (mỗi category 1 file: cat_month_Apparel.parquet, ...).
  2. Kiểm tra TRƯỚC khi chạm vào DB: đủ cột, trùng khoá chính, NULL ở cột bắt buộc.
  3. Một transaction duy nhất: chạy sql/01_schema_gold.sql -> TRUNCATE -> COPY
     -> đối chiếu số dòng -> ANALYZE -> COMMIT. Lỗi ở bất kỳ bước nào => ROLLBACK,
     dữ liệu cũ trong DB giữ nguyên (bản cũ DELETE rồi INSERT nên có thể mất dữ liệu).

Cách dùng:
  python script/load_gold_to_postgres.py --dry-run     # chỉ kiểm tra file, không kết nối DB
  python script/load_gold_to_postgres.py               # nạp (thay thế toàn bộ dữ liệu bảng)
  python script/load_gold_to_postgres.py --recreate    # DROP + tạo lại bảng (khi đổi cột Gold)
  python script/load_gold_to_postgres.py --only product_stats,category_year_stats

Biến môi trường (.env): PG_HOST, PG_PORT, PG_NAME, PG_USER, PG_PASSWORD
  (tiền tố PG_ để không đụng DB_* của SQL Server trong cùng file .env;
   PG_PASSWORD để trống => libpq tự đọc PGPASSWORD hoặc ~/.pgpass)
"""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass
from pathlib import Path

import duckdb
import psycopg
from dotenv import load_dotenv
from psycopg import sql

load_dotenv()

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:  # `python script/x.py` chỉ thêm script/ vào sys.path
    sys.path.insert(0, str(ROOT))

_SETTINGS_ERR: ImportError | None = None
try:
    from configs.settings import GOLD_DATA_PATH
except ImportError as _exc:  # chạy độc lập ngoài project
    GOLD_DATA_PATH = os.getenv("GOLD_DATA_PATH")
    _SETTINGS_ERR = _exc

SCHEMA_SQL = ROOT / "sql" / "01_schema_gold.sql"
PG_SCHEMA = "gold"
CHUNK = 20_000


# --------------------------------------------------------------------------- #
# Khai báo bảng. "name:TYPE" ; hậu tố "!" = bắt buộc NOT NULL (khớp DDL)
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Col:
    name: str
    duck_type: str
    required: bool


def _cols(spec: str) -> tuple[Col, ...]:
    out = []
    for token in spec.split():
        name, typ = token.split(":")
        required = typ.endswith("!")
        out.append(Col(name, typ.rstrip("!"), required))
    return tuple(out)


@dataclass(frozen=True)
class TableSpec:
    table: str  # tên bảng trong schema gold
    pattern: str  # glob trong gold/dashboard/
    columns: tuple[Col, ...]
    key: tuple[str, ...]


_STATS = (
    "review_count:BIGINT! avg_rating:DOUBLE "
    "star1:BIGINT! star2:BIGINT! star3:BIGINT! star4:BIGINT! star5:BIGINT! "
    "verified_pct:DOUBLE vine_pct:DOUBLE avg_helpful_votes:DOUBLE helpful_ratio:DOUBLE "
    "avg_review_len:DOUBLE avg_headline_len:DOUBLE "
    "unique_customers:BIGINT unique_products:BIGINT"
)

SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        "category_month_stats",
        "cat_month_*.parquet",
        _cols("category:VARCHAR! year:SMALLINT! month:SMALLINT! " + _STATS),
        ("category", "year", "month"),
    ),
    TableSpec(
        "category_year_stats",
        "cat_year_*.parquet",
        _cols("category:VARCHAR! year:SMALLINT! " + _STATS),
        ("category", "year"),
    ),
    TableSpec(
        "customer_review_buckets",
        "customer_*.parquet",
        _cols("category:VARCHAR! review_bucket:VARCHAR! customer_count:BIGINT!"),
        ("category", "review_bucket"),
    ),
    TableSpec(
        "helpful_vote_buckets",
        "helpful_*.parquet",
        _cols("category:VARCHAR! helpful_bucket:VARCHAR! review_count:BIGINT!"),
        ("category", "helpful_bucket"),
    ),
    TableSpec(
        "product_stats",
        "product_*.parquet",
        _cols(
            "category:VARCHAR! product_id:VARCHAR! product_title:VARCHAR "
            "review_count:BIGINT! avg_rating:DOUBLE verified_pct:DOUBLE "
            "first_review_date:DATE last_review_date:DATE"
        ),
        ("category", "product_id"),
    ),
    TableSpec(
        "rating_verified_stats",
        "rating_verified_*.parquet",
        _cols(
            "category:VARCHAR! verified_purchase:BOOLEAN! vine:BOOLEAN! "
            "review_count:BIGINT! avg_rating:DOUBLE"
        ),
        ("category", "verified_purchase", "vine"),
    ),
)


# --------------------------------------------------------------------------- #
# Helpers DuckDB
# --------------------------------------------------------------------------- #
def _q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _source(files: list[Path]) -> str:
    paths = ", ".join(_lit(str(f)) for f in files)
    # hive_partitioning=false: cột `category` đã có trong file, không lấy từ tên thư mục category=...
    return f"read_parquet([{paths}], union_by_name = true, hive_partitioning = false)"


def _select_list(spec: TableSpec) -> str:
    parts = []
    for c in spec.columns:
        if c.duck_type == "VARCHAR":
            # PostgreSQL không chấp nhận ký tự NUL (\x00) trong text
            expr = f"replace(CAST({_q(c.name)} AS VARCHAR), chr(0), '')"
        else:
            expr = f"CAST({_q(c.name)} AS {c.duck_type})"
        parts.append(f"{expr} AS {_q(c.name)}")
    return ", ".join(parts)


def validate(con: duckdb.DuckDBPyConnection, spec: TableSpec, files: list[Path]) -> int:
    """Kiểm tra một bảng; trả về số dòng. Raise ValueError nếu có lỗi chặn."""
    src = _source(files)
    present = [d[0] for d in con.execute(f"SELECT * FROM {src} LIMIT 0").description]
    expected = [c.name for c in spec.columns]

    missing = [c for c in expected if c not in present]
    if missing:
        raise ValueError(f"thiếu cột {missing}; file có: {present}")
    extra = [c for c in present if c not in expected]
    if extra:
        print(f"    ! cột thừa sẽ bị bỏ qua: {extra}")

    n_rows = con.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
    if n_rows == 0:
        raise ValueError("file rỗng (0 dòng)")

    for c in spec.columns:
        if c.required:
            n_null = con.execute(
                f"SELECT count(*) FROM {src} WHERE {_q(c.name)} IS NULL"
            ).fetchone()[0]
            if n_null:
                raise ValueError(f"cột bắt buộc '{c.name}' có {n_null} giá trị NULL")

    key = ", ".join(_q(k) for k in spec.key)
    dups = con.execute(
        f"SELECT {key}, count(*) AS n FROM {src} GROUP BY {key} HAVING count(*) > 1 LIMIT 5"
    ).fetchall()
    if dups:
        raise ValueError(f"trùng khoá chính {spec.key}, ví dụ: {dups}")

    n_cat = con.execute(f"SELECT count(DISTINCT category) FROM {src}").fetchone()[0]
    note = (
        "" if n_cat == len(files) else f"  (! {len(files)} file nhưng {n_cat} category)"
    )
    print(f"    {n_rows:>9,} dòng | {len(files)} file | {n_cat} category{note}")
    return n_rows


# --------------------------------------------------------------------------- #
# PostgreSQL
# --------------------------------------------------------------------------- #
def pg_connect() -> psycopg.Connection:
    return psycopg.connect(
        host=os.getenv("PG_HOST", "localhost"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_NAME", "ecommerce_db"),
        user=os.getenv("PG_USER", "ecommerce_app"),
        password=os.getenv("PG_PASSWORD") or None,
        client_encoding="UTF8",
        connect_timeout=10,
        application_name="load_gold_dashboard",
    )


def load_table(
    cur: psycopg.Cursor,
    con: duckdb.DuckDBPyConnection,
    spec: TableSpec,
    files: list[Path],
    expected_rows: int,
) -> None:
    tbl = sql.Identifier(PG_SCHEMA, spec.table)
    cur.execute(sql.SQL("TRUNCATE {}").format(tbl))

    copy_stmt = sql.SQL("COPY {} ({}) FROM STDIN").format(
        tbl, sql.SQL(", ").join(sql.Identifier(c.name) for c in spec.columns)
    )
    result = con.execute(f"SELECT {_select_list(spec)} FROM {_source(files)}")
    with cur.copy(copy_stmt) as copy:
        while rows := result.fetchmany(CHUNK):
            for row in rows:
                copy.write_row(row)

    got = cur.execute(sql.SQL("SELECT count(*) FROM {}").format(tbl)).fetchone()[0]
    if got != expected_rows:
        raise RuntimeError(
            f"{spec.table}: Parquet {expected_rows:,} dòng nhưng DB {got:,} dòng"
        )
    print(f"    {spec.table:<26} {got:>9,} dòng  OK")


# --------------------------------------------------------------------------- #
def main() -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    ap.add_argument(
        "--dry-run", action="store_true", help="chỉ kiểm tra file, không kết nối DB"
    )
    ap.add_argument(
        "--recreate", action="store_true", help="DROP rồi tạo lại các bảng gold"
    )
    ap.add_argument("--only", help="danh sách bảng, cách nhau bằng dấu phẩy")
    ap.add_argument(
        "--dir", help="thư mục chứa parquet (mặc định GOLD_DATA_PATH/dashboard)"
    )
    args = ap.parse_args()

    if args.dir:
        dash_dir = Path(args.dir)
    elif GOLD_DATA_PATH:
        dash_dir = Path(GOLD_DATA_PATH) / "dashboard"
    else:
        print("Không xác định được GOLD_DATA_PATH.")
        if _SETTINGS_ERR:
            print(f"  import configs.settings thất bại: {_SETTINGS_ERR}")
        print(
            "  Dùng --dir <thư mục gold/dashboard> hoặc đặt biến môi trường GOLD_DATA_PATH."
        )
        return 2
    if not dash_dir.is_dir():
        print(f"Không thấy thư mục: {dash_dir}")
        return 2

    specs = SPECS
    if args.only:
        wanted = {s.strip() for s in args.only.split(",")}
        unknown = wanted - {s.table for s in SPECS}
        if unknown:
            print(
                f"Bảng không hợp lệ: {sorted(unknown)}; hợp lệ: {[s.table for s in SPECS]}"
            )
            return 2
        specs = tuple(s for s in SPECS if s.table in wanted)

    # ---- 1. Kiểm tra file (chưa đụng tới DB) --------------------------------
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '1GB'; SET threads = 2;")

    print(f"[1/3] Kiểm tra Parquet trong {dash_dir}")
    plan: list[tuple[TableSpec, list[Path], int]] = []
    errors = 0
    matched: set[Path] = set()
    for spec in specs:
        files = sorted(dash_dir.rglob(spec.pattern))  # tìm cả trong parts/category=*/
        print(f"  - {spec.table}  <- {spec.pattern}")
        if not files:
            print("    ✗ không có file nào khớp")
            errors += 1
            continue
        matched.update(files)
        print(f"    ví dụ: {files[0]}")
        try:
            plan.append((spec, files, validate(con, spec, files)))
        except (ValueError, duckdb.Error) as exc:
            print(f"    ✗ {exc}")
            errors += 1

    stray = sorted(p.name for p in dash_dir.rglob("*.parquet") if p not in matched)
    if stray and not args.only:
        print(f"  ! {len(stray)} file không thuộc bảng nào (bỏ qua): {stray[:5]}")
    if errors:
        print(f"\nDừng: {errors} lỗi ở bước kiểm tra, chưa ghi gì vào DB.")
        return 1
    if args.dry_run:
        print("\nDry-run xong: dữ liệu hợp lệ, sẵn sàng nạp.")
        return 0

    # ---- 2. Nạp vào PostgreSQL trong MỘT transaction -------------------------
    print("[2/3] Nạp vào PostgreSQL")
    try:
        with pg_connect() as pg:  # thoát khối with: commit nếu OK, rollback nếu lỗi
            with pg.cursor() as cur:
                if args.recreate:
                    for spec in specs:
                        cur.execute(
                            sql.SQL("DROP TABLE IF EXISTS {} CASCADE").format(
                                sql.Identifier(PG_SCHEMA, spec.table)
                            )
                        )
                    print("    đã DROP các bảng gold sẽ nạp")
                cur.execute(SCHEMA_SQL.read_text(encoding="utf-8"))
                for spec, files, n_rows in plan:
                    load_table(cur, con, spec, files, n_rows)
                for spec, _, _ in plan:
                    cur.execute(
                        sql.SQL("ANALYZE {}").format(
                            sql.Identifier(PG_SCHEMA, spec.table)
                        )
                    )
    except (psycopg.Error, RuntimeError) as exc:
        print(
            f"\n✗ Lỗi, không có thay đổi nào được COMMIT (DB giữ nguyên như trước):\n  {exc}"
        )
        return 1
    finally:
        con.close()

    print("[3/3] Hoàn tất: đã COMMIT.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
