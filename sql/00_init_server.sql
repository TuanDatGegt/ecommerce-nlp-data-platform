-- =====================================================================
-- 00_init_server.sql  -- chạy MỘT LẦN bằng superuser `postgres`
--   sudo -u postgres psql -f sql/00_init_server.sql
-- (hoặc mở trong DBeaver, kết nối vào DB `postgres` bằng user postgres,
--  rồi chạy bằng Alt+X "Execute script")
--
-- Đổi 2 mật khẩu 'CHANGE_ME_*' trước khi chạy.
-- =====================================================================

-- 1. Hai role: một role sở hữu + nạp dữ liệu, một role chỉ đọc cho DBeaver/BI
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ecommerce_app') THEN
    CREATE ROLE ecommerce_app LOGIN PASSWORD 'DatGegt@09';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ecommerce_ro') THEN
    CREATE ROLE ecommerce_ro LOGIN PASSWORD 'DatGegt@09';
  END IF;
END
$$;

-- 2. Database UTF8 (CREATE DATABASE không chạy được trong DO block / transaction)
--    Nếu locale en_US.UTF-8 chưa có:  sudo locale-gen en_US.UTF-8
--    hoặc đổi cả hai dòng LC_* thành 'C.UTF-8'.
CREATE DATABASE ecommerce_db
    OWNER ecommerce_app
    TEMPLATE template0
    ENCODING 'UTF8'
    LC_COLLATE 'en_US.UTF-8'
    LC_CTYPE   'en_US.UTF-8';

-- 3. Chỉ 2 role trên được kết nối vào DB
REVOKE ALL ON DATABASE ecommerce_db FROM PUBLIC;
GRANT CONNECT ON DATABASE ecommerce_db TO ecommerce_app, ecommerce_ro;

-- 4. search_path mặc định = gold -> trong DBeaver gõ `SELECT * FROM product_stats` là chạy
ALTER ROLE ecommerce_app IN DATABASE ecommerce_db SET search_path = gold, public;
ALTER ROLE ecommerce_ro  IN DATABASE ecommerce_db SET search_path = gold, public;

-- 5. Timeout an toàn cho role đọc (tránh query dashboard treo vô hạn)
ALTER ROLE ecommerce_ro IN DATABASE ecommerce_db SET statement_timeout = '60s';
