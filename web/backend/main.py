"""FastAPI endpoints for the Gold Parquet dashboard."""

from __future__ import annotations

import copy
import os
import re
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any, Callable

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from configs import settings
from web.backend import db


DEFAULT_PAGE_SIZE = int(os.getenv("WEB_REVIEWS_PAGE_SIZE", "20"))
MAX_PAGE_SIZE = int(os.getenv("WEB_REVIEWS_MAX_PAGE_SIZE", "100"))
TOP_PRODUCTS_MIN_REVIEWS = int(os.getenv("WEB_TOP_PRODUCTS_MIN_REVIEWS", "10"))
CACHE_TTL_SECONDS = int(os.getenv("WEB_CACHE_TTL_SECONDS", "60"))
CACHE_MAX_ENTRIES = 256

if not 1 <= DEFAULT_PAGE_SIZE <= MAX_PAGE_SIZE <= 500:
    raise RuntimeError("Review page size settings must satisfy 1 <= default <= max <= 500")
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


def _ensure_category(category: str) -> None:
    try:
        db.validate_category(category)
    except db.UnknownCategoryError as exc:
        raise HTTPException(404, "Unknown category") from exc


@app.exception_handler(db.QueryTimeoutError)
async def query_timeout_handler(_request: Any, _exc: db.QueryTimeoutError) -> JSONResponse:
    return JSONResponse(
        status_code=504,
        content={"detail": "Gold query exceeded its time limit"},
    )


@app.exception_handler(db.DataUnavailableError)
async def data_unavailable_handler(_request: Any, exc: db.DataUnavailableError) -> JSONResponse:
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


@app.get("/", include_in_schema=False)
def dashboard() -> FileResponse:
    index = Path(__file__).resolve().parents[1] / "frontend" / "index.html"
    if not index.is_file():
        raise HTTPException(503, "Dashboard frontend is not installed")
    return FileResponse(index)


frontend_dir = Path(__file__).resolve().parents[1] / "frontend"
app.mount("/static", StaticFiles(directory=frontend_dir), name="static")
