## web/backend/main.py
"""FastAPI endpoints for the Gold Parquet dashboard."""

from __future__ import annotations

import copy
import csv
import io
import os
import re
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any, Callable

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from configs import settings
from pipeline.gold.config import WORD_CLOUD_TOP_K
from web.backend import db
from web.backend import book_db

DEFAULT_PAGE_SIZE = int(os.getenv("WEB_REVIEWS_PAGE_SIZE", "20"))
MAX_PAGE_SIZE = int(os.getenv("WEB_REVIEWS_MAX_PAGE_SIZE", "100"))
TOP_PRODUCTS_MIN_REVIEWS = int(os.getenv("WEB_TOP_PRODUCTS_MIN_REVIEWS", "10"))
CACHE_TTL_SECONDS = int(os.getenv("WEB_CACHE_TTL_SECONDS", "60"))
CACHE_MAX_ENTRIES = 256

if not 1 <= DEFAULT_PAGE_SIZE <= MAX_PAGE_SIZE <= 500:
    raise RuntimeError(
        "Review page size settings must satisfy 1 <= default <= max <= 500"
    )
if TOP_PRODUCTS_MIN_REVIEWS < 1:
    raise RuntimeError("WEB_TOP_PRODUCTS_MIN_REVIEWS must be at least 1")
if not 1 <= CACHE_TTL_SECONDS <= 3600:
    raise RuntimeError("WEB_CACHE_TTL_SECONDS must be between 1 and 3600")

_cache: OrderedDict[tuple[Any, ...], tuple[float, Any]] = OrderedDict()
_cache_lock = threading.Lock()

app = FastAPI(title="E-commerce Gold Dashboard", version="1.0.0")


def _cache_key(*parts: Any) -> tuple[Any, ...]:
    return (str(settings.GOLD_DATA_PATH), *parts)


def _cached(key: tuple[Any, ...], loader: Callable[[], Any]) -> Any:
    now = time.monotonic()
    with _cache_lock:
        cached_value = _cache.get(key)
        if cached_value is not None and cached_value[0] > now:
            _cache.move_to_end(key)
            return copy.deepcopy(cached_value[1])
        _cache.pop(key, None)

    value = loader()
    with _cache_lock:
        _cache[key] = (time.monotonic() + CACHE_TTL_SECONDS, copy.deepcopy(value))
        _cache.move_to_end(key)
        while len(_cache) > CACHE_MAX_ENTRIES:
            _cache.popitem(last=False)
    return value


def _validate_months(
    start_month: str | None,
    end_month: str | None,
) -> tuple[str | None, str | None]:
    for label, value in (("start_month", start_month), ("end_month", end_month)):
        if value is not None:
            if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", value):
                raise HTTPException(422, f"{label} must use YYYY-MM")
    if start_month is not None and end_month is not None and start_month > end_month:
        raise HTTPException(422, "start_month must not be after end_month")
    return start_month, end_month


def _validate_dates(
    start_date: str | None,
    end_date: str | None,
) -> tuple[str | None, str | None]:
    for label, value in (("start_date", start_date), ("end_date", end_date)):
        if value is not None and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            raise HTTPException(422, f"{label} must use YYYY-MM-DD")
        if value is not None:
            try:
                time.strptime(value, "%Y-%m-%d")
            except ValueError as exc:
                raise HTTPException(
                    422, f"{label} must be a valid calendar date"
                ) from exc
    if start_date is not None and end_date is not None and start_date > end_date:
        raise HTTPException(422, "start_date must not be after end_date")
    return start_date, end_date


def _ensure_category(category: str) -> None:
    try:
        db.validate_category(category)
    except db.UnknownCategoryError as exc:
        raise HTTPException(404, "Unknown category") from exc


def _ensure_book_category(category: str) -> None:
    if category not in book_db.list_categories():
        raise HTTPException(404, "Unknown category")


@app.exception_handler(db.QueryTimeoutError)
async def query_timeout_handler(
    _request: Any, _exc: db.QueryTimeoutError
) -> JSONResponse:
    return JSONResponse(
        status_code=504,
        content={"detail": "Gold query exceeded its time limit"},
    )


@app.exception_handler(db.DataUnavailableError)
async def data_unavailable_handler(
    _request: Any, exc: db.DataUnavailableError
) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": str(exc)})


@app.get("/health")
def health() -> dict[str, Any]:
    try:
        categories = db.list_categories()
    except db.DataUnavailableError as exc:
        raise HTTPException(503, str(exc)) from exc
    if not categories:
        raise HTTPException(503, "Gold dashboard parts are unavailable")
    return {
        "status": "ok",
        "gold_available": True,
        "categories": len(categories),
        "gold_updated_at": db.gold_updated_at(),
    }


@app.get("/categories")
def categories() -> dict[str, Any]:
    rows = _cached(_cache_key("categories"), db.get_dashboard_kpi_table)
    return {"items": rows, "count": len(rows)}


@app.get("/categories/{category}/summary")
def category_summary(
    category: str,
    start_month: str | None = None,
    end_month: str | None = None,
) -> dict[str, Any]:
    start_month, end_month = _validate_months(start_month, end_month)
    _ensure_category(category)
    return _cached(
        _cache_key("summary", category, start_month, end_month),
        lambda: db.get_category_summary(category, start_month, end_month),
    )


@app.get("/rating-distribution")
def rating_distribution(
    category: str,
    start_month: str | None = None,
    end_month: str | None = None,
) -> dict[str, Any]:
    start_month, end_month = _validate_months(start_month, end_month)
    _ensure_category(category)
    items = _cached(
        _cache_key("ratings", category, start_month, end_month),
        lambda: db.get_rating_distribution(category, start_month, end_month),
    )
    return {"category": category, "items": items}


@app.get("/trend")
def trend(
    category: str,
    start_month: str | None = None,
    end_month: str | None = None,
) -> dict[str, Any]:
    start_month, end_month = _validate_months(start_month, end_month)
    _ensure_category(category)
    items = _cached(
        _cache_key("trend", category, start_month, end_month),
        lambda: db.get_trend(category, start_month, end_month),
    )
    return {"category": category, "items": items}


@app.get("/top-products")
def top_products(
    category: str,
    min_reviews: int = Query(TOP_PRODUCTS_MIN_REVIEWS, ge=1, le=1_000_000),
    limit: int = Query(20, ge=1, le=100),
) -> dict[str, Any]:
    _ensure_category(category)
    items = _cached(
        _cache_key("products", category, min_reviews, limit),
        lambda: db.get_top_products(category, min_reviews, limit),
    )
    return {
        "category": category,
        "min_reviews": min_reviews,
        "items": items,
    }


@app.get("/word-cloud")
def word_cloud(
    category: str,
    limit: int = Query(50, ge=1, le=200),
) -> dict[str, Any]:
    _ensure_category(category)
    items = _cached(
        _cache_key("word-cloud", category, limit),
        lambda: db.get_word_cloud(category, limit),
    )
    return {
        "category": category,
        "weight": "review_count",
        "items": items,
    }


@app.get("/reviews")
def reviews(
    product_id: str = Query(..., min_length=1, max_length=128),
    category: str | None = None,
    page: int = Query(1, ge=1, le=100_000),
    page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
    start_month: str | None = None,
    end_month: str | None = None,
) -> dict[str, Any]:
    start_month, end_month = _validate_months(start_month, end_month)
    if category is not None:
        _ensure_category(category)
    product_id = product_id.strip()
    if not product_id:
        raise HTTPException(422, "product_id must not be blank")
    return _cached(
        _cache_key(
            "reviews",
            product_id,
            category,
            page,
            page_size,
            start_month,
            end_month,
        ),
        lambda: db.get_reviews(
            product_id,
            category,
            page,
            page_size,
            start_month,
            end_month,
        ),
    )


@app.get("/book/health")
def book_health() -> dict[str, Any]:
    categories = book_db.list_categories()
    overview = book_db._mart_glob("mart_overview", partitioned=False)
    if not Path(overview).is_file():
        raise HTTPException(503, "Analytical overview mart is unavailable")
    return {
        "status": "ok",
        "marts_available": True,
        "categories": len(categories),
        "gold_updated_at": db.gold_updated_at(),
    }


@app.get("/book/categories")
def book_categories() -> dict[str, Any]:
    data = _cached(_cache_key("book-categories"), book_db.get_overview)
    items = data["categories"]
    return {"items": items, "count": len(items)}


@app.get("/book/overview")
def book_overview(
    start_month: str | None = None,
    end_month: str | None = None,
    product_id: str | None = Query(default=None, min_length=1, max_length=128),
    start_date: str | None = None,
    end_date: str | None = None,
    year: int | None = Query(default=None, ge=1900, le=2100),
    month: int | None = Query(default=None, ge=1, le=12),
    rating: int | None = Query(default=None, ge=1, le=5),
    verified: bool | None = None,
    vine: bool | None = None,
) -> dict[str, Any]:
    start_month, end_month = _validate_months(start_month, end_month)
    start_date, end_date = _validate_dates(start_date, end_date)
    if product_id is not None:
        product_id = product_id.strip()
        if not product_id:
            raise HTTPException(422, "product_id must not be blank")
        advanced_filters = (
            product_id,
            start_date,
            end_date,
            year,
            month,
            rating,
            verified,
            vine,
        )
    # Chỉ các bộ lọc cần dữ liệu chi tiết mới phải quét mart_rating_proxy
    needs_detail = any(
        value is not None
        for value in (product_id, start_date, end_date, rating, verified, vine)
    )
    if needs_detail:
        return _cached(
            _cache_key(
                "book-overview-filtered", *advanced_filters, start_month, end_month
            ),
            lambda: book_db.get_filtered_overview(
                product_id=product_id,
                start_date=start_date,
                end_date=end_date,
                year=year,
                month=month,
                rating=rating,
                verified_purchase=verified,
                vine=vine,
                start_month=start_month,
                end_month=end_month,
            ),
        )
    return _cached(
        _cache_key("book-overview", start_month, end_month, year, month),
        lambda: book_db.get_overview(start_month, end_month, year, month),
    )


@app.get("/book/category-explorer")
def book_category_explorer(
    category: str,
    min_reviews: int = Query(TOP_PRODUCTS_MIN_REVIEWS, ge=1, le=1_000_000),
    start_month: str | None = None,
    end_month: str | None = None,
    product_id: str | None = Query(default=None, min_length=1, max_length=128),
    start_date: str | None = None,
    end_date: str | None = None,
    year: int | None = Query(default=None, ge=1900, le=2100),
    month: int | None = Query(default=None, ge=1, le=12),
    rating: int | None = Query(default=None, ge=1, le=5),
    verified: bool | None = None,
    vine: bool | None = None,
) -> dict[str, Any]:
    start_month, end_month = _validate_months(start_month, end_month)
    start_date, end_date = _validate_dates(start_date, end_date)
    _ensure_book_category(category)
    if product_id is not None:
        product_id = product_id.strip()
        if not product_id:
            raise HTTPException(422, "product_id must not be blank")
    return _cached(
        _cache_key(
            "book-category",
            category,
            min_reviews,
            start_month,
            end_month,
            product_id,
            start_date,
            end_date,
            year,
            month,
            rating,
            verified,
            vine,
        ),
        lambda: book_db.get_category_explorer(
            category,
            min_reviews,
            start_month,
            end_month,
            product_id,
            start_date,
            end_date,
            year,
            month,
            rating,
            verified,
            vine,
        ),
    )


@app.get("/book/products/search")
def book_product_search(
    category: str,
    q: str = Query(..., min_length=1, max_length=100),
    limit: int = Query(12, ge=1, le=20),
) -> dict[str, Any]:
    _ensure_book_category(category)
    if not q.strip():
        raise HTTPException(422, "q must not be blank")
    items = _cached(
        _cache_key("book-product-search", category, q.strip().lower(), limit),
        lambda: book_db.search_products(category, q, limit),
    )
    return {"category": category, "items": items, "count": len(items)}


@app.get("/book/word-cloud")
def book_word_cloud(
    category: str,
    limit: int = Query(WORD_CLOUD_TOP_K, ge=1, le=WORD_CLOUD_TOP_K),
) -> dict[str, Any]:
    _ensure_book_category(category)
    items = _cached(
        _cache_key("book-word-cloud", category, limit),
        lambda: book_db.get_category_word_cloud(category, limit),
    )
    return {
        "category": category,
        "weight": "token_count",
        "top_k": WORD_CLOUD_TOP_K,
        "items": items,
    }


@app.get("/book/reviews")
def book_reviews(
    category: str,
    product_id: str | None = Query(default=None, min_length=1, max_length=128),
    rating: int | None = Query(default=None, ge=1, le=5),
    start_date: str | None = None,
    end_date: str | None = None,
    start_month: str | None = None,
    end_month: str | None = None,
    year: int | None = Query(default=None, ge=1900, le=2100),
    month: int | None = Query(default=None, ge=1, le=12),
    verified: bool | None = None,
    vine: bool | None = None,
    cursor: str | None = Query(default=None, max_length=512),
    page_size: int = Query(50, ge=1, le=100),
) -> dict[str, Any]:
    start_date, end_date = _validate_dates(start_date, end_date)
    start_month, end_month = _validate_months(start_month, end_month)
    _ensure_book_category(category)
    if product_id is not None:
        product_id = product_id.strip()
        if not product_id:
            raise HTTPException(422, "product_id must not be blank")
    try:
        return _cached(
            _cache_key(
                "book-reviews",
                category,
                product_id,
                rating,
                start_date,
                end_date,
                start_month,
                end_month,
                year,
                month,
                verified,
                vine,
                cursor,
                page_size,
            ),
            lambda: book_db.get_reviews_page(
                category,
                product_id,
                rating,
                start_date,
                end_date,
                cursor,
                page_size,
                year=year,
                month=month,
                verified_purchase=verified,
                vine=vine,
                start_month=start_month,
                end_month=end_month,
            ),
        )
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc


@app.get("/book/reviews.csv")
def book_reviews_export(
    category: str,
    product_id: str | None = Query(default=None, min_length=1, max_length=128),
    rating: int | None = Query(default=None, ge=1, le=5),
    start_date: str | None = None,
    end_date: str | None = None,
    start_month: str | None = None,
    end_month: str | None = None,
    year: int | None = Query(default=None, ge=1900, le=2100),
    month: int | None = Query(default=None, ge=1, le=12),
    verified: bool | None = None,
    vine: bool | None = None,
    limit: int = Query(10_000, ge=1, le=10_000),
) -> StreamingResponse:
    start_date, end_date = _validate_dates(start_date, end_date)
    start_month, end_month = _validate_months(start_month, end_month)
    _ensure_book_category(category)
    if product_id is not None:
        product_id = product_id.strip()
        if not product_id:
            raise HTTPException(422, "product_id must not be blank")
    try:
        result = book_db.get_reviews_page(
            category,
            product_id,
            rating,
            start_date,
            end_date,
            page_size=limit,
            year=year,
            month=month,
            verified_purchase=verified,
            vine=vine,
            start_month=start_month,
            end_month=end_month,
        )
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc

    output = io.StringIO(newline="")
    columns = [
        "review_id",
        "review_date",
        "product_id",
        "short_name",
        "product_title",
        "star_rating",
        "review_headline",
        "body_excerpt",
        "verified_purchase",
        "helpful_votes",
    ]
    writer = csv.DictWriter(output, fieldnames=columns, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(result["items"])
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": 'attachment; filename="filtered-reviews.csv"',
            "X-Export-Limit": str(limit),
            "X-Export-Truncated": str(result["has_more"]).lower(),
        },
    )


@app.get("/book/rating-proxy")
def book_rating_proxy(
    category: str,
    product_id: str | None = Query(default=None, min_length=1, max_length=128),
    start_date: str | None = None,
    end_date: str | None = None,
    start_month: str | None = None,
    end_month: str | None = None,
    year: int | None = Query(default=None, ge=1900, le=2100),
    month: int | None = Query(default=None, ge=1, le=12),
    rating: int | None = Query(default=None, ge=1, le=5),
    verified: bool | None = None,
    vine: bool | None = None,
) -> dict[str, Any]:
    start_date, end_date = _validate_dates(start_date, end_date)
    start_month, end_month = _validate_months(start_month, end_month)
    _ensure_book_category(category)
    if product_id is not None:
        product_id = product_id.strip()
        if not product_id:
            raise HTTPException(422, "product_id must not be blank")
    return _cached(
        _cache_key(
            "book-rating-proxy",
            category,
            product_id,
            start_date,
            end_date,
            year,
            month,
            rating,
            verified,
            vine,
            start_month,
            end_month,
        ),
        lambda: book_db.get_rating_proxy(
            category,
            product_id,
            start_date,
            end_date,
            year,
            month,
            rating,
            verified,
            vine,
            start_month,
            end_month,
        ),
    )


@app.get("/book/product")
def book_product(
    category: str,
    product_id: str = Query(..., min_length=1, max_length=128),
    start_month: str | None = None,
    end_month: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    year: int | None = Query(default=None, ge=1900, le=2100),
    month: int | None = Query(default=None, ge=1, le=12),
    rating: int | None = Query(default=None, ge=1, le=5),
    verified: bool | None = None,
    vine: bool | None = None,
) -> dict[str, Any]:
    start_month, end_month = _validate_months(start_month, end_month)
    start_date, end_date = _validate_dates(start_date, end_date)
    _ensure_book_category(category)
    product_id = product_id.strip()
    if not product_id:
        raise HTTPException(422, "product_id must not be blank")
    try:
        return _cached(
            _cache_key(
                "book-product",
                category,
                product_id,
                start_month,
                end_month,
                start_date,
                end_date,
                year,
                month,
                rating,
                verified,
                vine,
            ),
            lambda: book_db.get_product_analytics(
                category,
                product_id,
                start_month,
                end_month,
                start_date,
                end_date,
                year,
                month,
                rating,
                verified,
                vine,
            ),
        )
    except db.UnknownCategoryError as exc:
        raise HTTPException(404, "Unknown product or category") from exc


@app.get("/book/quality")
def book_quality(
    category: str,
    start_month: str | None = None,
    end_month: str | None = None,
    product_id: str | None = Query(default=None, min_length=1, max_length=128),
    start_date: str | None = None,
    end_date: str | None = None,
    year: int | None = Query(default=None, ge=1900, le=2100),
    month: int | None = Query(default=None, ge=1, le=12),
    rating: int | None = Query(default=None, ge=1, le=5),
    verified: bool | None = None,
    vine: bool | None = None,
) -> dict[str, Any]:
    start_month, end_month = _validate_months(start_month, end_month)
    start_date, end_date = _validate_dates(start_date, end_date)
    _ensure_book_category(category)
    if product_id is not None:
        product_id = product_id.strip()
        if not product_id:
            raise HTTPException(422, "product_id must not be blank")
    return _cached(
        _cache_key(
            "book-quality",
            category,
            start_month,
            end_month,
            product_id,
            start_date,
            end_date,
            year,
            month,
            rating,
            verified,
            vine,
        ),
        lambda: book_db.get_review_quality(
            category,
            start_month,
            end_month,
            product_id,
            start_date,
            end_date,
            year,
            month,
            rating,
            verified,
            vine,
        ),
    )


@app.get("/", include_in_schema=False)
def dashboard() -> FileResponse:
    index = Path(__file__).resolve().parents[1] / "frontend" / "index.html"
    if not index.is_file():
        raise HTTPException(503, "Dashboard frontend is not installed")
    return FileResponse(index)


frontend_dir = Path(__file__).resolve().parents[1] / "frontend"
app.mount("/static", StaticFiles(directory=frontend_dir), name="static")
