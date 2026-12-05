const categorySelect = document.querySelector("#category");
const startMonthInput = document.querySelector("#start-month");
const endMonthInput = document.querySelector("#end-month");
const minReviewsInput = document.querySelector("#min-reviews");
const errorBox = document.querySelector("#error");
const productsBody = document.querySelector("#products-body");
const reviewsBody = document.querySelector("#reviews-body");

let products = [];
let selectedProduct = null;
let currentPage = 1;
let currentTotalPages = 0;
let sortKey = "review_count";
let sortDirection = -1;

function formatNumber(value) {
  return new Intl.NumberFormat().format(value ?? 0);
}

function formatPercent(value) {
  return value == null ? "—" : `${Number(value).toFixed(2)}%`;
}

function currentFilters() {
  return {
    start_month: startMonthInput.value,
    end_month: endMonthInput.value,
  };
}

function addFilters(params) {
  const filters = currentFilters();
  for (const [key, value] of Object.entries(filters)) {
    if (value) params.set(key, value);
  }
}

async function request(path, params = new URLSearchParams()) {
  const query = params.toString();
  const response = await fetch(query ? `${path}?${query}` : path);
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    throw new Error(body.detail || `HTTP ${response.status}`);
  }
  return response.json();
}

function setLoading(loading) {
  document.querySelector("#status").textContent = loading ? "Đang tải…" : "Đã tải";
  document.querySelector("#apply-filters").disabled = loading;
}

function showError(message) {
  errorBox.textContent = message;
  errorBox.hidden = !message;
}

function renderRatingChart(items) {
  const node = document.querySelector("#rating-chart");
  if (!items.length || items.every((item) => item.review_count === 0)) {
    node.textContent = "Không có dữ liệu trong khoảng thời gian này.";
    return;
  }
  const width = 560;
  const height = 220;
  const max = Math.max(...items.map((item) => item.review_count), 1);
  const barWidth = 58;
  const gap = 34;
  const bars = items.map((item, index) => {
    const x = 38 + index * (barWidth + gap);
    const barHeight = (item.review_count / max) * 145;
    const y = 175 - barHeight;
    return `<g><rect x="${x}" y="${y}" width="${barWidth}" height="${barHeight}" rx="5" fill="#2563eb"></rect><text x="${x + barWidth / 2}" y="198" text-anchor="middle" fill="#475569">${item.rating}★</text><text x="${x + barWidth / 2}" y="${Math.max(y - 7, 12)}" text-anchor="middle" fill="#172033" font-size="11">${formatNumber(item.review_count)}</text></g>`;
  }).join("");
  node.innerHTML = `<svg viewBox="0 0 ${width} ${height}" role="img" aria-label="Số lượng review theo rating">${bars}</svg>`;
}

function renderTrendChart(items) {
  const node = document.querySelector("#trend-chart");
  if (!items.length) {
    node.textContent = "Không có dữ liệu trong khoảng thời gian này.";
    return;
  }
  const width = 700;
  const height = 220;
  const margin = { left: 44, right: 14, top: 16, bottom: 42 };
  const max = Math.max(...items.map((item) => item.review_count), 1);
  const plotWidth = width - margin.left - margin.right;
  const plotHeight = height - margin.top - margin.bottom;
  const points = items.map((item, index) => {
    const x = margin.left + (items.length === 1 ? plotWidth / 2 : (index / (items.length - 1)) * plotWidth);
    const y = margin.top + plotHeight - (item.review_count / max) * plotHeight;
    return { x, y, item };
  });
  const line = points.map((point) => `${point.x},${point.y}`).join(" ");
  const labels = points.filter((_point, index) => index % Math.max(1, Math.ceil(points.length / 6)) === 0 || index === points.length - 1)
    .map((point) => `<text x="${point.x}" y="${height - 12}" text-anchor="middle" fill="#64748b" font-size="10">${point.item.month}</text>`)
    .join("");
  node.innerHTML = `<svg viewBox="0 0 ${width} ${height}" role="img" aria-label="Số review theo tháng"><polyline points="${line}" fill="none" stroke="#2563eb" stroke-width="3"></polyline>${points.map((point) => `<circle cx="${point.x}" cy="${point.y}" r="3" fill="#1d4ed8"></circle>`).join("")}${labels}</svg>`;
}

function renderProducts() {
  const sorted = [...products].sort((a, b) => {
    const first = a[sortKey] ?? "";
    const second = b[sortKey] ?? "";
    return (typeof first === "string" ? first.localeCompare(second) : first - second) * sortDirection;
  });
  productsBody.replaceChildren();
  for (const product of sorted) {
    const row = document.createElement("tr");
    row.className = "product-row";
    row.tabIndex = 0;
    row.addEventListener("click", () => selectProduct(product));
    row.addEventListener("keydown", (event) => {
      if (event.key === "Enter" || event.key === " ") selectProduct(product);
    });
    const values = [
      product.short_name || product.product_title || product.product_id,
      formatNumber(product.review_count),
      Number(product.avg_rating ?? 0).toFixed(2),
      formatPercent(product.verified_pct),
      product.first_review_date || "—",
      product.last_review_date || "—",
    ];
    for (const [index, value] of values.entries()) {
      const cell = document.createElement("td");
      cell.textContent = value;
      if (index === 0 && product.product_title) cell.title = product.product_title;
      row.append(cell);
    }
    productsBody.append(row);
  }
  if (!sorted.length) {
    const row = document.createElement("tr");
    const cell = document.createElement("td");
    cell.colSpan = 6;
    cell.textContent = "Không có sản phẩm phù hợp với ngưỡng review.";
    row.append(cell);
    productsBody.append(row);
  }
  document.querySelector("#product-count").textContent = `${sorted.length} sản phẩm`;
}

async function selectProduct(product) {
  selectedProduct = product;
  currentPage = 1;
  document.querySelector("#review-product").textContent = `${product.product_title || product.product_id} (${product.product_id})`;
  await loadReviews();
}

async function loadReviews() {
  if (!selectedProduct) return;
  reviewsBody.replaceChildren();
  document.querySelector("#page-label").textContent = "Đang tải…";
  try {
    const params = new URLSearchParams({
      product_id: selectedProduct.product_id,
      category: categorySelect.value,
      page: String(currentPage),
      page_size: "20",
    });
    addFilters(params);
    const result = await request("/reviews", params);
    for (const review of result.items) {
      const row = document.createElement("tr");
      const values = [
        review.review_date || "—",
        review.star_rating == null ? "—" : `${review.star_rating}★`,
        review.clean_headline || "—",
        review.clean_body || "—",
        `${formatNumber(review.helpful_votes)} / ${formatNumber(review.total_votes)}`,
        review.verified_purchase ? "Có" : "Không",
      ];
      values.forEach((value, index) => {
        const cell = document.createElement("td");
        cell.textContent = value;
        if (index === 3) cell.className = "review-text";
        row.append(cell);
      });
      reviewsBody.append(row);
    }
    if (!result.items.length) {
      const row = document.createElement("tr");
      const cell = document.createElement("td");
      cell.colSpan = 6;
      cell.textContent = "Không có review phù hợp.";
      row.append(cell);
      reviewsBody.append(row);
    }
    currentTotalPages = result.total_pages;
    document.querySelector("#page-label").textContent = `Trang ${result.page} / ${result.total_pages || 1} · ${formatNumber(result.total)} review`;
    document.querySelector("#previous-page").disabled = currentPage <= 1;
    document.querySelector("#next-page").disabled = currentPage >= currentTotalPages;
  } catch (error) {
    showError(error.message);
    document.querySelector("#page-label").textContent = "Không tải được";
  }
}

async function loadDashboard() {
  if (!categorySelect.value) return;
  setLoading(true);
  showError("");
  try {
    const category = encodeURIComponent(categorySelect.value);
    const summaryParams = new URLSearchParams();
    const ratingParams = new URLSearchParams({ category: categorySelect.value });
    const trendParams = new URLSearchParams({ category: categorySelect.value });
    const productParams = new URLSearchParams({
      category: categorySelect.value,
      min_reviews: minReviewsInput.value || "10",
      limit: "50",
    });
    addFilters(summaryParams);
    addFilters(ratingParams);
    addFilters(trendParams);
    const [summary, ratingData, trendData, productData] = await Promise.all([
      request(`/categories/${category}/summary`, summaryParams),
      request("/rating-distribution", ratingParams),
      request("/trend", trendParams),
      request("/top-products", productParams),
    ]);
    document.querySelector("#kpi-reviews").textContent = formatNumber(summary.review_count);
    document.querySelector("#kpi-rating").textContent = summary.avg_rating == null ? "—" : Number(summary.avg_rating).toFixed(2);
    document.querySelector("#kpi-verified").textContent = formatPercent(summary.verified_pct);
    document.querySelector("#kpi-helpful").textContent = summary.avg_helpful_votes == null ? "—" : Number(summary.avg_helpful_votes).toFixed(2);
    renderRatingChart(ratingData.items);
    renderTrendChart(trendData.items);
    products = productData.items;
    renderProducts();
    selectedProduct = null;
    reviewsBody.replaceChildren();
    document.querySelector("#review-product").textContent = "Chọn một sản phẩm ở bảng trên.";
    document.querySelector("#page-label").textContent = "Trang —";
    document.querySelector("#previous-page").disabled = true;
    document.querySelector("#next-page").disabled = true;
    setLoading(false);
  } catch (error) {
    showError(error.message);
    setLoading(false);
    document.querySelector("#status").textContent = "Có lỗi khi tải dữ liệu";
  }
}

async function initialize() {
  try {
    const [categoryData, health] = await Promise.all([request("/categories"), request("/health")]);
    categorySelect.replaceChildren();
    categoryData.items.forEach((item) => {
      const option = document.createElement("option");
      option.value = item.category;
      option.textContent = `${item.category} (${formatNumber(item.review_count)})`;
      categorySelect.append(option);
    });
    if ([...categorySelect.options].some((option) => option.value === "Wireless")) {
      categorySelect.value = "Wireless";
    }
    document.querySelector("#footer").textContent =
      `Nguồn: Gold Parquet · Snapshot cập nhật: ${health.gold_updated_at || "không xác định"} · Thống kê sản phẩm là toàn kỳ`;
    await loadDashboard();
  } catch (error) {
    showError(error.message);
    document.querySelector("#status").textContent = "Không tải được dữ liệu";
  }
}

document.querySelector("#apply-filters").addEventListener("click", loadDashboard);
categorySelect.addEventListener("change", loadDashboard);
document.querySelector("#previous-page").addEventListener("click", async () => {
  if (currentPage > 1) {
    currentPage -= 1;
    await loadReviews();
  }
});
document.querySelector("#next-page").addEventListener("click", async () => {
  if (currentPage < currentTotalPages) {
    currentPage += 1;
    await loadReviews();
  }
});
document.querySelectorAll(".sort").forEach((button) => {
  button.addEventListener("click", () => {
    const nextKey = button.dataset.sort;
    if (sortKey === nextKey) sortDirection *= -1;
    else {
      sortKey = nextKey;
      sortDirection = nextKey === "product_title" ? 1 : -1;
    }
    renderProducts();
  });
});
initialize();
