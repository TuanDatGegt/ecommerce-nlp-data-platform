const categorySelect = document.querySelector("#category");
const startMonthInput = document.querySelector("#start-month");
const endMonthInput = document.querySelector("#end-month");
const minReviewsInput = document.querySelector("#min-reviews");
const errorBox = document.querySelector("#error");
const chartInstances = new Map();
const slidePanels = [...document.querySelectorAll(".slide-panel")];
const chapterNames = [
  "Toàn cảnh",
  "Category Explorer",
  "Product Explorer",
  "Sentiment · NLP cần chạy",
  "Topics · NLP cần chạy",
  "Chất lượng",
];

let currentSlide = 0;
let currentChapter = 1;
let selectedProduct = null;
let searchTimer = null;
let reviewCursor = null;
let reviewRowsLoaded = 0;

function formatNumber(value) {
  return new Intl.NumberFormat("vi-VN").format(value ?? 0);
}

function addPhaseCFilters(params, includeProduct = true) {
  const filters = {
    start_date: document.querySelector("#filter-start-date").value,
    end_date: document.querySelector("#filter-end-date").value,
    start_month: startMonthInput.value,
    end_month: endMonthInput.value,
    year: document.querySelector("#filter-year").value,
    month: document.querySelector("#filter-month").value,
    product_id: document.querySelector("#filter-product-id").value.trim(),
    rating: document.querySelector("#filter-rating").value,
    verified: document.querySelector("#filter-verified").value,
    vine: document.querySelector("#filter-vine").value,
  };
  for (const [key, value] of Object.entries(filters)) {
    if (key === "product_id" && !includeProduct) continue;
    if (value !== "") params.set(key, value);
  }
}

function formatPercent(value) {
  return value == null ? "—" : `${Number(value).toFixed(2)}%`;
}

function exportReviews() {
  const params = new URLSearchParams({ category: categorySelect.value, limit: "10000" });
  addPhaseCFilters(params);
  window.location.assign(`/book/reviews.csv?${params.toString()}`);
}

function renderRatingProxy(data, distributionElement, monthlyElement) {
  const labels = {
    positive: "Positive · rating 4–5",
    neutral: "Neutral · rating 3",
    negative: "Negative · rating 1–2",
    unrated: "Unrated",
  };
  drawChart(distributionElement, {
    tooltip: { trigger: "item", formatter: "{b}: {c} ({d}%)" },
    legend: { bottom: 0 },
    series: [{
      type: "pie",
      radius: ["40%", "70%"],
      data: data.distribution.map((row) => ({
        name: labels[row.sentiment] || row.sentiment,
        value: row.review_count,
      })),
    }],
  });

  const months = [...new Set(data.monthly.map((row) => `${row.year}-${String(row.month).padStart(2, "0")}`))];
  const sentimentNames = ["positive", "neutral", "negative"];
  drawChart(monthlyElement, {
    tooltip: { trigger: "axis" },
    legend: { bottom: 0, data: sentimentNames.map((name) => labels[name]) },
    grid: { left: 58, right: 20, top: 20, bottom: 46 },
    xAxis: { type: "category", data: months, ...commonAxis() },
    yAxis: { type: "value", ...commonAxis() },
    series: sentimentNames.map((sentiment) => {
      const byMonth = new Map(
        data.monthly
          .filter((row) => row.sentiment === sentiment)
          .map((row) => [
            `${row.year}-${String(row.month).padStart(2, "0")}`,
            row.review_count,
          ]),
      );
      return {
        name: labels[sentiment],
        type: "line",
        data: months.map((month) => byMonth.get(month) || 0),
      };
    }),
  });
}

function formatRating(value) {
  return value == null ? "—" : Number(value).toFixed(2);
}

function filters() {
  return {
    start_month: startMonthInput.value,
    end_month: endMonthInput.value,
  };
}

function addDateFilters(params) {
  for (const [key, value] of Object.entries(filters())) {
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

function setStatus(message) {
  document.querySelector("#status").textContent = message;
}

function showError(message) {
  errorBox.textContent = message;
  errorBox.hidden = !message;
}

function setText(selector, value) {
  document.querySelector(selector).textContent = value;
}

function drawChart(id, option) {
  const element = document.getElementById(id);
  if (!window.echarts) {
    element.textContent = "Không tải được thư viện biểu đồ.";
    return;
  }
  let chart = chartInstances.get(id);
  if (!chart) {
    chart = window.echarts.init(element);
    chartInstances.set(id, chart);
  }
  const hasData = (option.series || []).some(
    (series) => Array.isArray(series.data) && series.data.length > 0,
  );
  chart.setOption({
    ...option,
    graphic: hasData ? [] : [{
      type: "text",
      left: "center",
      top: "middle",
      style: { text: "Không có dữ liệu phù hợp", fill: "#64748b", fontSize: 14 },
    }],
  }, true);
  return chart;
}

function commonAxis() {
  return {
    axisLabel: { color: "#64748b" },
    axisLine: { lineStyle: { color: "#cbd5e1" } },
    splitLine: { lineStyle: { color: "#edf1f7" } },
  };
}

function shortNumber(value) {
  if (value >= 1e6) return (value / 1e6) + "M";
  if (value >= 1e3) return (value / 1e3) + "K";
  return String(value);
}

function renderOverview(data) {
  const kpis = data.kpis;
  setText("#overview-reviews", formatNumber(kpis.review_count));
  setText("#overview-products", formatNumber(kpis.product_count));
  setText("#overview-categories", formatNumber(kpis.category_count));
  setText("#overview-rating", formatRating(kpis.avg_rating));
  setText("#overview-positive", formatPercent(kpis.positive_rate));
  setText("#overview-verified", formatPercent(kpis.verified_rate));

  drawChart("overview-monthly", {
    tooltip: { trigger: "axis" },
    grid: { left: 58, right: 20, top: 24, bottom: 58 },
    xAxis: { 
      type: "category",
      data: data.monthly.map((row) => row.month),
      ...commonAxis(), 
      axisLabel: { rotate: 0, interval: "auto", hideOverlap: true, formatter: (v) => v.slice(0, 4) }
    },
    yAxis: {
      type: "value",
      ...commonAxis(),
      axisLabel: { formatter: shortNumber }
    },
    dataZoom: [{ type: "inside" }, { type: "slider", height: 16, bottom: 4 }],
    series: [{ name: "Review", type: "line", smooth: true, showSymbol: false, data: data.monthly.map((row) => row.review_count), itemStyle: { color: "#2563eb" }, areaStyle: { opacity: 0.1 } }],
  });
  drawChart("overview-ratings", {
    tooltip: { trigger: "axis" },
    grid: { left: 55, right: 18, top: 24, bottom: 36 },
    xAxis: { type: "category", data: data.rating_distribution.map((row) => `${row.rating}★`), ...commonAxis() },
    yAxis: { type: "value", ...commonAxis(), axisLabel: { formatter: shortNumber } },
    series: [{ name: "Review", type: "bar", data: data.rating_distribution.map((row) => row.review_count), itemStyle: { color: "#3674d9", borderRadius: [5, 5, 0, 0] } }],
  });
  // Chart 3: Top 12 category theo số review
  const topCategories = data.categories
    .slice()
    .sort((a, b) => b.review_count - a.review_count)
    .slice(0, 12);

  drawChart("overview-categories-chart", {
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
    grid: { left: 150, right: 30, top: 10, bottom: 25 },
    xAxis: { type: "value", ...commonAxis(), axisLabel: { formatter: shortNumber } },
    yAxis: {
      type: "category",
      inverse: true,
      data: topCategories.map((row) => row.category),
      axisLabel: { width: 135, overflow: "truncate" }
    },
    series: [{
      name: "Review",
      type: "bar",
      data: topCategories.map((row) => row.review_count),
      itemStyle: { color: "#4b8f82" },
      barMaxWidth: 18
    }]
  });
  drawChart("overview-verified-chart", {
    tooltip: { trigger: "item", formatter: "{b}: {c} ({d}%)" },
    legend: { bottom: 0 },
    series: [{ type: "pie", radius: ["42%", "72%"], data: data.verified_distribution, itemStyle: { borderColor: "#fff", borderWidth: 3, borderRadius: 5 }, label: { formatter: "{b}\n{d}%" } }],
  });
}

function renderTextCloud(id, items) {
  const wordCloud = document.getElementById(id);
  wordCloud.replaceChildren();
  if (!items.length) {
    wordCloud.textContent = "Không có token phù hợp.";
    return;
  }
  const maxWeight = Math.max(...items.map((row) => row.weight), 1);
  for (const item of items) {
    const word = document.createElement("span");
    word.textContent = item.word;
    word.title = `${formatNumber(item.weight)} lần xuất hiện`;
    word.style.fontSize = `${12 + (item.weight / maxWeight) * 22}px`;
    wordCloud.append(word);
  }
}

function renderCategory(data, overview, terms) {
  console.log("terms:", terms);
  const summary = data.summary;
  setText("#category-reviews", formatNumber(summary.review_count));
  setText("#category-products", formatNumber(summary.product_count));
  setText("#category-rating", formatRating(summary.avg_rating));
  setText("#category-positive", formatPercent(summary.positive_rate));
  setText("#category-negative", formatPercent(summary.negative_rate));
  setText("#category-scope", `${data.category} · KPI theo khoảng thời gian; ranking sản phẩm/word cloud toàn kỳ.`);

  const cloud = data.word_cloud.map((row) => ({ name: row.short_name, value: row.weight }));
  // Chart 5: Treemap top 20 sản phẩm
  drawChart("category-treemap", {
    tooltip: { formatter: (p) => `${p.name}<br/>${formatNumber(p.value)}` },
    series: [{
      type: "treemap",
      roam: false,
      nodeClick: false,
      breadcrumb: { show: false },
      top: 5, bottom: 5, left: 5, right: 5,
      label: { show: true, overflow: "truncate", fontSize: 11 },
      data: data.word_cloud.slice(0, 20).map((r) => ({ name: r.short_name, value: r.weight }))
    }]
  });
  const topProductsChart = drawChart("category-top-products", {
    tooltip: { trigger: "axis" },
    grid: { left: 145, right: 25, top: 16, bottom: 30 },
    xAxis: { type: "value", ...commonAxis() },
    yAxis: { type: "category", inverse: true, data: data.top_products.map((row) => row.short_name || row.product_id), axisLabel: { width: 125, overflow: "truncate", color: "#475569" } },
    series: [{ name: "Review", type: "bar", data: data.top_products.map((row) => row.review_count), itemStyle: { color: "#3674d9", borderRadius: [0, 5, 5, 0] } }],
  });
  if (topProductsChart) {
    topProductsChart.off("click");
    topProductsChart.on("click", (event) => {
      const product = data.top_products[event.dataIndex];
      if (!product) return;
      selectedProduct = product;
      document.querySelector("#filter-product-id").value = product.product_id;
      document.querySelector("#product-query").value = product.short_name || product.product_id;
      document.querySelector("#view-product-reviews").disabled = false;
      goToSlide(3);
    });
  }

  const categoryRows = overview.categories;
  const ratings = [1, 2, 3, 4, 5];
  drawChart("category-rating-mix", {
    color: ["#ef4444", "#f97316", "#facc15", "#84cc16", "#22c55e"],  // 1★ đỏ → 5★ xanh lá
    grid: { left: 150, right: 20, top: 10, bottom: 40 },
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
    legend: { bottom: 0, data: ratings.map((rating) => `${rating}★`) },
    grid: { left: 110, right: 28, top: 16, bottom: 48 },
    xAxis: { type: "value", max: 100, axisLabel: { formatter: "{value}%", color: "#64748b" }, splitLine: { lineStyle: { color: "#edf1f7" } } },
    yAxis: { type: "category", inverse: true, data: categoryRows.map((row) => row.category), axisLabel: { width: 95, overflow: "truncate", color: "#475569" } },
    series: ratings.map((rating) => ({
      name: `${rating}★`,
      type: "bar",
      stack: "rating",
      data: categoryRows.map((row) => {
        const total = Object.values(row.rating_counts).reduce((sum, count) => sum + count, 0);
        return total ? (100 * row.rating_counts[`star${rating}`]) / total : 0;
      }),
    })),
  });
  // Chart 8: Rating TB vs số review
  drawChart("category-scatter", {
    grid: { left: 55, right: 25, top: 30, bottom: 45 },
    tooltip: {
      formatter: (p) =>
        `${p.value[2]}<br/>Review: ${formatNumber(p.value[0])}<br/>Rating: ${Number(p.value[1]).toFixed(2)}`
    },
    xAxis: { ...commonAxis(), type: "log", name: "Số review", nameLocation: "middle", nameGap: 28 },
    yAxis: { ...commonAxis(), type: "value", name: "Rating TB", min: 1, max: 5, nameGap: 12 },
    series: [{
      type: "scatter",
      symbolSize: 6,
      itemStyle: { opacity: 0.45, color: "#e07b4f" },
      data: data.products.map((r) => [r.review_count, r.avg_rating, r.short_name || r.product_id])
    }]
  });
  renderTextCloud("word-cloud", data.word_cloud.slice(0, 24).map((row) => ({
    word: row.short_name,
    weight: row.weight,
    product_count: row.product_count,
  })));
  renderTextCloud("category-text-cloud", terms);
}

function renderProduct(data, terms) {
  const summary = data.summary;
  setText("#selected-product", `${selectedProduct.short_name || selectedProduct.product_id} · ${selectedProduct.product_id}`);
  setText("#product-reviews", formatNumber(summary.review_count));
  setText("#product-rating", formatRating(summary.avg_rating));
  setText("#product-positive", formatPercent(summary.positive_rate));
  setText("#product-negative", formatPercent(summary.negative_rate));
  setText("#product-dates", `${summary.first_review_date || "—"} / ${summary.last_review_date || "—"}`);
  setText("#product-peak", summary.peak_month == null ? "—" : String(summary.peak_month));

  const seasonality = data.seasonality;
  const months = Array.from({ length: 12 }, (_value, index) => index + 1);
  const seasonByMonth = new Map(seasonality.map((row) => [row.month, row]));
  drawChart("product-seasonality", {
    tooltip: { trigger: "axis" },
    grid: { left: 50, right: 20, top: 22, bottom: 35 },
    xAxis: { type: "category", data: months, ...commonAxis() },
    yAxis: { type: "value", ...commonAxis() },
    series: [{ name: "Review", type: "bar", data: months.map((month) => seasonByMonth.get(month)?.review_count || 0), itemStyle: { color: "#3674d9" } }],
  });
  drawChart("product-rating-seasonality", {
    tooltip: { trigger: "axis" },
    grid: { left: 50, right: 20, top: 22, bottom: 35 },
    xAxis: { type: "category", data: months, ...commonAxis() },
    yAxis: { type: "value", min: 1, max: 5, ...commonAxis() },
    series: [{ name: "Rating TB", type: "line", connectNulls: false, data: months.map((month) => seasonByMonth.get(month)?.avg_rating ?? null), itemStyle: { color: "#b65a3c" } }],
  });
  drawChart("product-rating-stacked", {
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
    legend: { bottom: 0 },
    grid: { left: 48, right: 16, top: 20, bottom: 46 },
    xAxis: { type: "category", data: months, ...commonAxis() },
    yAxis: { type: "value", ...commonAxis() },
    series: [1, 2, 3, 4, 5].map((rating) => ({
      name: `${rating}★`,
      type: "bar",
      stack: "ratings",
      data: months.map((month) => seasonByMonth.get(month)?.[`star${rating}`] || 0),
    })),
  });

  const datedRows = data.monthly.filter((row) => row.year != null && row.month_number != null);
  const years = [...new Set(datedRows.map((row) => row.year))].sort((a, b) => a - b);
  const heat = datedRows.map((row) => [Number(row.month_number) - 1, years.indexOf(row.year), row.review_count]);
  drawChart("product-heatmap", {
    tooltip: { position: "top", formatter: (item) => `${years[item.value[1]]}-${String(item.value[0] + 1).padStart(2, "0")}: ${formatNumber(item.value[2])}` },
    grid: { left: 54, right: 18, top: 18, bottom: 38 },
    xAxis: { type: "category", data: months, ...commonAxis() },
    yAxis: { type: "category", data: years, ...commonAxis() },
    visualMap: { min: 0, max: Math.max(...datedRows.map((row) => row.review_count), 1), calculable: true, orient: "horizontal", left: "center", bottom: 0, inRange: { color: ["#eff6ff", "#2563eb"] } },
    series: [{ type: "heatmap", data: heat, label: { show: false }, emphasis: { itemStyle: { shadowBlur: 8, shadowColor: "rgba(0,0,0,.25)" } } }],
  });

  const feedbackBody = document.querySelector("#feedback-body");
  feedbackBody.replaceChildren();
  if (!data.feedback.length) {
    const row = document.createElement("tr");
    const cell = document.createElement("td");
    cell.colSpan = 5;
    cell.textContent = "Không có review hữu ích trong khoảng lọc.";
    row.append(cell);
    feedbackBody.append(row);
  }
  for (const review of data.feedback) {
    const row = document.createElement("tr");
    for (const value of [
      review.review_date || "—",
      review.review_headline || "—",
      review.star_rating == null ? "—" : `${review.star_rating}★`,
      `${formatNumber(review.helpful_votes)} / ${formatNumber(review.total_votes)}`,
      review.verified_purchase ? "Có" : "Không",
    ]) {
      const cell = document.createElement("td");
      cell.textContent = value;
      row.append(cell);
    }
    feedbackBody.append(row);
  }
  renderTextCloud("product-text-cloud", terms);
}

function appendReviewRows(items) {
  const tableBody = document.querySelector("#review-table-body");
  if (reviewRowsLoaded === 0 && items.length === 0) {
    const row = document.createElement("tr");
    const cell = document.createElement("td");
    cell.colSpan = 8;
    cell.textContent = "Không có review khớp bộ lọc.";
    row.append(cell);
    tableBody.replaceChildren(row);
    return;
  }
  for (const review of items) {
    const row = document.createElement("tr");
    const values = [
      review.review_date || "—",
      review.short_name || review.product_title || review.product_id || "—",
      review.star_rating == null ? "—" : `${review.star_rating}★`,
      review.review_headline || "—",
      review.body_excerpt || "—",
      review.verified_purchase ? "Có" : "Không",
      formatNumber(review.helpful_votes),
      review.review_id || "—",
    ];
    for (const [index, value] of values.entries()) {
      const cell = document.createElement("td");
      cell.textContent = value;
      if (index === 4) cell.className = "review-excerpt";
      if (index === 7) cell.className = "review-id";
      row.append(cell);
    }
    tableBody.append(row);
  }
}

async function loadReviewTable(reset = true) {
  if (reset) {
    reviewCursor = null;
    reviewRowsLoaded = 0;
    document.querySelector("#review-table-body").replaceChildren();
  }
  const params = new URLSearchParams({ category: categorySelect.value, page_size: "50" });
  addPhaseCFilters(params);
  if (!reset && reviewCursor) params.set("cursor", reviewCursor);
  const button = document.querySelector("#review-load-more");
  button.disabled = true;
  setText("#review-page-status", "Đang tải…");
  try {
    const result = await request("/book/reviews", params);
    appendReviewRows(result.items);
    reviewRowsLoaded += result.items.length;
    reviewCursor = result.next_cursor;
    button.disabled = !result.has_more;
    setText("#review-page-status", `${formatNumber(reviewRowsLoaded)} review đã tải`);
  } catch (error) {
    showError(error.message);
    setText("#review-page-status", "Không tải được review");
    button.disabled = false;
  }
}

function renderQuality(data) {
  setText("#quality-helpfulness", data.helpfulness.rate == null ? "—" : formatPercent(data.helpfulness.rate * 100));
  setText("#quality-helpful-votes", formatNumber(data.helpfulness.helpful_votes_sum));
  setText("#quality-total-votes", formatNumber(data.helpfulness.total_votes_sum));
  drawChart("quality-histogram", {
    tooltip: { trigger: "axis" },
    grid: { left: 50, right: 20, top: 22, bottom: 35 },
    xAxis: { type: "category", data: data.helpful_histogram.map((row) => row.bucket), ...commonAxis() },
    yAxis: { type: "value", ...commonAxis() },
    series: [{ name: "Review", type: "bar", data: data.helpful_histogram.map((row) => row.review_count), itemStyle: { color: "#3674d9" } }],
  });
  const rate = data.helpfulness_trend || [];
  drawChart("quality-rate", {
    tooltip: { trigger: "axis", valueFormatter: (value) => formatPercent(value * 100) },
    grid: { left: 58, right: 18, top: 22, bottom: 54 },
    xAxis: { type: "category", data: rate.map((row) => row.month), ...commonAxis(), axisLabel: { rotate: 30 } },
    yAxis: { type: "value", axisLabel: { formatter: "{value}%" }, ...commonAxis() },
    dataZoom: [{ type: "inside" }, { type: "slider", height: 14, bottom: 1 }],
    series: [{ name: "Helpfulness rate", type: "line", connectNulls: false, data: rate.map((row) => row.rate == null ? null : row.rate * 100), itemStyle: { color: "#4b8f82" } }],
  });
  drawChart("quality-verified", {
    tooltip: { trigger: "axis" },
    legend: { bottom: 0, data: ["Review", "Rating TB"] },
    grid: { left: 52, right: 24, top: 20, bottom: 48 },
    xAxis: { type: "category", data: data.rating_by_verified.map((row) => row.group), ...commonAxis() },
    yAxis: [{ type: "value", ...commonAxis() }, { type: "value", min: 1, max: 5, ...commonAxis() }],
    series: [
      { name: "Review", type: "bar", data: data.rating_by_verified.map((row) => row.review_count), itemStyle: { color: "#3674d9" } },
      { name: "Rating TB", type: "line", yAxisIndex: 1, data: data.rating_by_verified.map((row) => row.avg_rating), itemStyle: { color: "#d97742" } },
    ],
  });
  drawChart("quality-vine", {
    tooltip: { trigger: "axis" },
    legend: { bottom: 0, data: ["Review", "Rating TB"] },
    grid: { left: 52, right: 24, top: 20, bottom: 48 },
    xAxis: { type: "category", data: data.vine_comparison.map((row) => row.group), ...commonAxis() },
    yAxis: [{ type: "value", ...commonAxis() }, { type: "value", min: 1, max: 5, ...commonAxis() }],
    series: [
      { name: "Review", type: "bar", data: data.vine_comparison.map((row) => row.review_count), itemStyle: { color: "#3674d9" } },
      { name: "Rating TB", type: "line", yAxisIndex: 1, data: data.vine_comparison.map((row) => row.avg_rating), itemStyle: { color: "#d97742" } },
    ],
  });
}

function currentChapterName() {
  const label = slidePanels[currentSlide]?.dataset.slideLabel;
  return label ? `${chapterNames[currentChapter - 1]} · ${label}` : chapterNames[currentChapter - 1];
}

function updateNavigation() {
  const activeSlide = slidePanels[currentSlide];
  currentChapter = Number(activeSlide.closest(".chapter").dataset.chapter);
  setText("#page-label", `Slide ${currentSlide + 1} / ${slidePanels.length}`);
  setText("#chapter-label", currentChapterName());
  document.querySelector("#progress").style.width = `${((currentSlide + 1) / slidePanels.length) * 100}%`;
  document.querySelector("#previous-chapter").disabled = currentSlide === 0;
  document.querySelector("#next-chapter").disabled = currentSlide === slidePanels.length - 1;
  slidePanels.forEach((panel, index) => {
    panel.hidden = index !== currentSlide;
  });
  document.querySelectorAll(".chapter").forEach((section) => {
    section.hidden = Number(section.dataset.chapter) !== currentChapter;
  });
}

function goToSlide(chapter, slideLabel = null) {
  const targetIndex = slidePanels.findIndex((panel) => (
    Number(panel.closest(".chapter").dataset.chapter) === chapter
    && (slideLabel === null || panel.dataset.slideLabel === slideLabel)
  ));
  if (targetIndex === -1) return;
  currentSlide = targetIndex;
  return loadChapter();
}

async function loadChapter() {
  updateNavigation();
  showError("");
  setStatus("Đang tải marts…");
  try {
    const dateParams = new URLSearchParams();
    addPhaseCFilters(dateParams);
    if (currentChapter === 1) {
      renderOverview(await request("/book/overview", dateParams));
    } else if (currentChapter === 2) {
      const params = new URLSearchParams({
        category: categorySelect.value,
        min_reviews: minReviewsInput.value || "10",
      });
      addPhaseCFilters(params);
      const [categoryData, overview, terms] = await Promise.all([
        request("/book/category-explorer", params),
        request("/book/overview", dateParams),
        request("/book/word-cloud", new URLSearchParams({ category: categorySelect.value })),
      ]);
      renderCategory(categoryData, overview, terms.items);
      if (slidePanels[currentSlide].dataset.slideLabel === "Review Explorer") {
        await loadReviewTable(true);
      }
    } else if (currentChapter === 3) {
      const terms = await request(
        "/book/word-cloud",
        new URLSearchParams({ category: categorySelect.value }),
      );
      if (selectedProduct) {
        const params = new URLSearchParams({
          category: categorySelect.value,
          product_id: selectedProduct.product_id,
        });
        addPhaseCFilters(params, false);
        renderProduct(await request("/book/product", params), terms.items);
      } else {
        renderTextCloud("product-text-cloud", terms.items);
      }
    } else if (currentChapter === 4 || currentChapter === 5) {
      const params = new URLSearchParams({ category: categorySelect.value });
      addPhaseCFilters(params);
      const proxy = await request("/book/rating-proxy", params);
      renderRatingProxy(proxy, "proxy-distribution", "proxy-monthly");
    } else if (currentChapter === 6) {
      const params = new URLSearchParams({ category: categorySelect.value });
      addPhaseCFilters(params);
      renderQuality(await request("/book/quality", params));
    }
    setStatus("Đã tải");
    for (const chart of chartInstances.values()) chart.resize();
  } catch (error) {
    showError(error.message);
    setStatus("Có lỗi khi tải dữ liệu");
  }
}

async function loadSuggestions() {
  const query = document.querySelector("#product-query").value.trim();
  const suggestions = document.querySelector("#product-suggestions");
  suggestions.replaceChildren();
  if (!query || !categorySelect.value) return;
  try {
    const params = new URLSearchParams({ category: categorySelect.value, q: query });
    const result = await request("/book/products/search", params);
    for (const product of result.items) {
      const button = document.createElement("button");
      button.type = "button";
      button.setAttribute("role", "option");
      button.textContent = `${product.short_name || product.product_id} · ${product.product_id} · ${formatNumber(product.review_count)} review`;
      button.addEventListener("click", async () => {
        selectedProduct = product;
        document.querySelector("#filter-product-id").value = product.product_id;
        document.querySelector("#view-product-reviews").disabled = false;
        suggestions.replaceChildren();
        document.querySelector("#product-query").value = product.short_name || product.product_id;
        await goToSlide(3);
      });
      suggestions.append(button);
    }
  } catch (error) {
    showError(error.message);
  }
}

async function initialize() {
  try {
    const [health, categoryData] = await Promise.all([
      request("/book/health"),
      request("/book/categories"),
    ]);
    categorySelect.replaceChildren();
    for (const item of categoryData.items) {
      const option = document.createElement("option");
      option.value = item.category;
      option.textContent = item.category;
      categorySelect.append(option);
    }
    if ([...categorySelect.options].some((option) => option.value === "Wireless")) {
      categorySelect.value = "Wireless";
    }
    setText(
      "#footer",
      `Nguồn: Silver → Gold analytical marts (Parquet) · Marts cập nhật: ${health.gold_updated_at || "không xác định"} · Thống kê sản phẩm toàn kỳ`,
    );
    await loadChapter();
  } catch (error) {
    showError(error.message);
    setStatus("Marts chưa sẵn sàng");
  }
}

document.querySelector("#previous-chapter").addEventListener("click", async () => {
  if (currentSlide > 0) {
    currentSlide -= 1;
    await loadChapter();
  }
});
document.querySelector("#next-chapter").addEventListener("click", async () => {
  if (currentSlide < slidePanels.length - 1) {
    currentSlide += 1;
    await loadChapter();
  }
});
document.querySelector("#apply-filters").addEventListener("click", () => {
  loadChapter();
});
categorySelect.addEventListener("change", async () => {
  selectedProduct = null;
  document.querySelector("#filter-product-id").value = "";
  document.querySelector("#view-product-reviews").disabled = true;
  reviewCursor = null;
  reviewRowsLoaded = 0;
  document.querySelector("#review-table-body").innerHTML =
    '<tr><td colspan="8">Nhấn “Tìm review” để tải dữ liệu.</td></tr>';
  document.querySelector("#review-load-more").disabled = true;
  setText("#review-page-status", "");
  document.querySelector("#selected-product").textContent = "Chọn một sản phẩm từ gợi ý.";
  await loadChapter();
});
document.querySelector("#review-search").addEventListener("click", () => loadReviewTable(true));
document.querySelector("#review-load-more").addEventListener("click", () => loadReviewTable(false));
document.querySelector("#review-export").addEventListener("click", exportReviews);
document.querySelector("#view-product-reviews").addEventListener("click", async () => {
  if (!selectedProduct) return;
  document.querySelector("#filter-product-id").value = selectedProduct.product_id;
  await goToSlide(2, "Review Explorer");
});
document.querySelector("#product-query").addEventListener("input", () => {
  clearTimeout(searchTimer);
  searchTimer = setTimeout(loadSuggestions, 250);
});
window.addEventListener("resize", () => {
  for (const chart of chartInstances.values()) chart.resize();
});
window.addEventListener("keydown", (event) => {
  if (event.altKey || event.ctrlKey || event.metaKey) return;
  if (event.target instanceof HTMLElement && event.target.matches("input, select, textarea, button")) return;
  if (event.key === "ArrowRight" && currentSlide < slidePanels.length - 1) {
    currentSlide += 1;
    loadChapter();
  } else if (event.key === "ArrowLeft" && currentSlide > 0) {
    currentSlide -= 1;
    loadChapter();
  }
});

initialize();
