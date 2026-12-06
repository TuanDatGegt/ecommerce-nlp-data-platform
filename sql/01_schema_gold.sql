-- =====================================================================
-- 01_schema_gold.sql -- schema `gold` cho dữ liệu DASHBOARD (không có NLP)
-- Idempotent: chạy lại nhiều lần không lỗi. Script Python tự chạy file này.
-- Nguồn: gold/dashboard/*.parquet (mỗi category 1 file, hậu tố _<Category>)
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS gold;

-- cat_month_<Category>.parquet
CREATE TABLE IF NOT EXISTS gold.category_month_stats (
    category          text             NOT NULL,
    year              smallint         NOT NULL,
    month             smallint         NOT NULL,
    review_count      bigint           NOT NULL,
    avg_rating        double precision,
    star1             bigint           NOT NULL,
    star2             bigint           NOT NULL,
    star3             bigint           NOT NULL,
    star4             bigint           NOT NULL,
    star5             bigint           NOT NULL,
    verified_pct      double precision,
    vine_pct          double precision,
    avg_helpful_votes double precision,
    helpful_ratio     double precision,
    avg_review_len    double precision,
    avg_headline_len  double precision,
    unique_customers  bigint,
    unique_products   bigint,
    PRIMARY KEY (category, year, month)
);
CREATE INDEX IF NOT EXISTS idx_cat_month_year_month
    ON gold.category_month_stats (year, month);

-- cat_year_<Category>.parquet
CREATE TABLE IF NOT EXISTS gold.category_year_stats (
    category          text             NOT NULL,
    year              smallint         NOT NULL,
    review_count      bigint           NOT NULL,
    avg_rating        double precision,
    star1             bigint           NOT NULL,
    star2             bigint           NOT NULL,
    star3             bigint           NOT NULL,
    star4             bigint           NOT NULL,
    star5             bigint           NOT NULL,
    verified_pct      double precision,
    vine_pct          double precision,
    avg_helpful_votes double precision,
    helpful_ratio     double precision,
    avg_review_len    double precision,
    avg_headline_len  double precision,
    unique_customers  bigint,
    unique_products   bigint,
    PRIMARY KEY (category, year)
);
CREATE INDEX IF NOT EXISTS idx_cat_year_year
    ON gold.category_year_stats (year);

-- customer_<Category>.parquet
CREATE TABLE IF NOT EXISTS gold.customer_review_buckets (
    category        text   NOT NULL,
    review_bucket   text   NOT NULL,
    customer_count  bigint NOT NULL,
    PRIMARY KEY (category, review_bucket)
);

-- helpful_<Category>.parquet
CREATE TABLE IF NOT EXISTS gold.helpful_vote_buckets (
    category        text   NOT NULL,
    helpful_bucket  text   NOT NULL,
    review_count    bigint NOT NULL,
    PRIMARY KEY (category, helpful_bucket)
);

-- product_<Category>.parquet (top 1000 sản phẩm / category)
CREATE TABLE IF NOT EXISTS gold.product_stats (
    category          text   NOT NULL,
    product_id        text   NOT NULL,
    product_title     text,
    review_count      bigint NOT NULL,
    avg_rating        double precision,
    verified_pct      double precision,
    first_review_date date,
    last_review_date  date,
    PRIMARY KEY (category, product_id)
);
CREATE INDEX IF NOT EXISTS idx_product_stats_cat_reviews
    ON gold.product_stats (category, review_count DESC);
CREATE INDEX IF NOT EXISTS idx_product_stats_product_id
    ON gold.product_stats (product_id);

-- rating_verified_<Category>.parquet
CREATE TABLE IF NOT EXISTS gold.rating_verified_stats (
    category           text    NOT NULL,
    verified_purchase  boolean NOT NULL,
    vine               boolean NOT NULL,
    review_count       bigint  NOT NULL,
    avg_rating         double precision,
    PRIMARY KEY (category, verified_purchase, vine)
);

-- Quyền đọc cho role chỉ đọc (DBeaver / BI); bỏ qua nếu role chưa tồn tại
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ecommerce_ro') THEN
    GRANT USAGE ON SCHEMA gold TO ecommerce_ro;
    GRANT SELECT ON ALL TABLES IN SCHEMA gold TO ecommerce_ro;
    ALTER DEFAULT PRIVILEGES IN SCHEMA gold GRANT SELECT ON TABLES TO ecommerce_ro;
  END IF;
END
$$;
