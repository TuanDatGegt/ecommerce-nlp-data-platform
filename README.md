# 📘 Review Analytical Book

> **Dashboard phân tích hơn 109 triệu review thương mại điện tử, trình bày dưới dạng cuốn sách tương tác 8 slide.**
> Dữ liệu được tổng hợp sẵn thành các analytical mart (Parquet) và truy vấn trực tiếp bằng DuckDB, nên người xem lọc và chuyển slide mà không cần chờ xử lý dữ liệu thô.

---

## 1. Giới thiệu

Hàng trăm triệu review khách hàng rất giá trị nhưng khó đọc ở dạng bảng thô. **Review Analytical Book** biến chúng thành một câu chuyện dữ liệu theo trình tự:

**Toàn cảnh → Ngành hàng → Sản phẩm → Review hữu ích → Chất lượng review**

| Chỉ số quy mô | Giá trị |
| :--- | :--- |
| Tổng review | **109.822.696** |
| Sản phẩm | **15.300.068** |
| Ngành hàng | **37** |
| Giai đoạn dữ liệu | 1995 – 2015 (tăng mạnh từ 2011) |
| Rating trung bình | **4.17 / 5** |

![Intro](assets/images/Intro.png)

---

## 2. Tính năng chính

- **Sách phân tích 6 chương / 8 slide**, điều hướng bằng nút *Slide trước / Slide tiếp* và thanh tiến trình.
- **Bộ lọc toàn cục** (bấm "Bộ lọc toàn cục" để mở): ngành hàng, từ tháng / đến tháng, năm, tháng, sao, Verified, Vine, Product ID và ngưỡng số review mỗi sản phẩm.
- **Khám phá 3 cấp độ:** toàn hệ thống → một ngành hàng → một sản phẩm.
- **Tra cứu review chi tiết** với phân trang *Tải thêm* và **xuất CSV tối đa 10.000 dòng**.
- **Trả lời nhanh nhờ mart tổng hợp sẵn**, có cache và giới hạn thời gian truy vấn.
- **Nhãn minh bạch:** mọi biểu đồ cảm xúc đều ghi rõ là *rating-based* (suy ra từ số sao).

---

## 3. Hành trình các slide

### Slide 1 — Toàn cảnh đánh giá (Chương 1)
![Slide 1](assets/images/Slide1.png)

Phạm vi: **toàn bộ 37 ngành hàng**.

| Biểu đồ | Nội dung |
| :--- | :--- |
| KPI | Tổng review, số sản phẩm, số category, rating TB 4.17, positive rate 78.30%, verified rate 78.89% |
| 1 · Review theo tháng/năm | Lượng review tăng bùng nổ từ 2011, có thanh zoom thời gian |
| 2 · Phân bố rating | 5 sao áp đảo (~67 triệu review) |
| 3 · Review theo category | Top 12 ngành; `Wireless` dẫn đầu (~9 triệu) |
| 4 · Verified / Unverified | 78.89% / 21.11% |

### Slide 2 — Category Explorer (Chương 2)
![Slide 2](assets/images/Slide2.png)

Phạm vi: **một ngành hàng** (ví dụ `Wireless`: 9.001.289 review, 117.114 sản phẩm đạt ngưỡng, rating TB 3.89, positive 70.27%, negative 20.67%).

| Biểu đồ | Nội dung |
| :--- | :--- |
| 5 · Treemap | Sản phẩm nổi bật theo số review |
| 6 · Top 10 sản phẩm | Xếp hạng theo số review |
| 7 · Rating mix theo category | Tỷ lệ 1–5 sao, màu đỏ → xanh lá |
| 8 · Rating TB vs số review | Scatter trục log, phát hiện sản phẩm nhiều review nhưng điểm thấp |
| 9 · Word cloud tên sản phẩm | Các dòng sản phẩm phổ biến |

### Slide 3 — Review Explorer (Chương 2)
![Slide 3](assets/images/Slide3.png)

Bảng review chi tiết theo bộ lọc toàn cục: ngày, sản phẩm, sao, headline, trích đoạn nội dung, Verified, Helpful, Review ID. Có nút **Tìm review**, **Tải thêm** và **Xuất CSV (tối đa 10.000)**.

### Slide 4 — Product Explorer (Chương 3)
![Slide 4](assets/images/Slide4.png)

Phạm vi: **một sản phẩm**, tìm bằng `product_id` hoặc tên ngắn. Ví dụ `iPhone 4 Screen Protector`: 8.866 review, rating TB 3.62, positive 62.03%, negative 26.58%, review từ 2011-01-26 đến 2015-08-31, tháng đỉnh là tháng 7.

| Biểu đồ | Nội dung |
| :--- | :--- |
| 11 · Review theo tháng 1–12 | Mùa vụ theo ngày review |
| 12 · Rating TB theo tháng | Độ ổn định điểm đánh giá |
| 13 · Stacked rating theo tháng | Cơ cấu 1–5 sao từng tháng |
| 15 · Heatmap tháng × năm | Năm 2013 đậm nhất, tăng mạnh từ cuối 2012 |

### Slide 5 — Review hữu ích nhất (Chương 3)
![Slide 5](assets/images/Slide5.png)

Top 10 review có nhiều `helpful_votes` nhất của sản phẩm. Ví dụ: review 5★ *"excellent screen protector"* đạt **1.447 / 1.524** votes; 4 trong 10 review là 1★ cùng phàn nàn sản phẩm không phải màn hình matte/anti-glare, cho thấy một điểm đau lặp lại.

### Slide 6 — Sentiment proxy (Chương 4)
![Slide 6](assets/images/Slide6.png)

Biểu đồ doughnut chia review theo số sao: **Positive (4–5★), Neutral (3★), Negative (1–2★)**. Đây là *proxy theo rating*, không phải phân tích ngôn ngữ.

### Slide 7 — Xu hướng cảm xúc theo thời gian (Chương 5)
![Slide 7](assets/images/Slide7.png)

Đường xu hướng Positive / Neutral / Negative **theo tháng** (2011 – 2015), giúp phát hiện sớm giai đoạn chất lượng hoặc phản hồi thay đổi.

### Slide 8 — Chất lượng và mức hữu ích (Chương 6)
![Slide 8](assets/images/Slide8.png)

Ví dụ với sản phẩm đang chọn: Helpfulness rate **77.30%** (2.557 helpful votes / 3.308 total votes).

| Biểu đồ | Nội dung |
| :--- | :--- |
| 29 · Histogram helpful_votes | Phân bố mức tương tác (0, 1, 2–5, 6–10, 11–20, 21+) |
| 30 · Helpfulness theo thời gian | Tỷ lệ hữu ích từng tháng |
| 31 · Rating theo Verified | Số review và rating TB: verified vs unverified |
| 32 · Vine và non-Vine | So sánh review của chương trình Vine với review thường |

---

## 4. Phạm vi dữ liệu của từng slide

| Slide | Phạm vi |
| :--- | :--- |
| 1 | Toàn bộ 37 ngành hàng (không phụ thuộc ô "Danh mục đang khám phá") |
| 2 – 3 | Ngành hàng đang chọn |
| 4 – 8 | Sản phẩm đang chọn |

Khi trình bày, hãy nói rõ phạm vi này: ví dụ Helpfulness 77.30% là của một sản phẩm, không phải toàn hệ thống.

---

## 5. Kiến trúc

```
Raw reviews ──► Bronze ──► Silver ──► Gold analytical marts (Parquet, chia theo category)
                                              │
                                  DuckDB (đọc Parquet trực tiếp)
                                              │
                               FastAPI  /book/*  (cache + timeout)
                                              │
                         Dashboard HTML/JS + Apache ECharts
```

### Analytical marts chính

| Mart | Cấp hạt | Dùng cho |
| :--- | :--- | :--- |
| `mart_overview` | 1 dòng toàn cục | Số sản phẩm / category toàn kỳ |
| `mart_category_analytics` | category × năm × tháng | Slide 1 (KPI, trend, rating, verified) |
| `mart_product_monthly` | sản phẩm × năm × tháng | Slide 4, 8 |
| `mart_product_summary` | sản phẩm | Slide 2 (ranking, scatter, treemap) |
| `mart_rating_proxy` | sản phẩm × ngày × rating × verified × vine | Slide 6, 7 và các bộ lọc chi tiết |
| `mart_review_quality` | category × tháng × metric | Slide 8 |
| `mart_product_feedback` | review | Slide 3, 5 |

### Thiết kế hiệu năng

- Số liệu tổng hợp sẵn trong mart, backend chỉ đọc và gộp thêm.
- Parquet chia theo `category=<tên>`; slide ngành hàng và sản phẩm chỉ đọc đúng một category.
- Cache kết quả theo bộ tham số; mỗi truy vấn DuckDB có giới hạn **8 giây** (quá hạn trả HTTP 504).
- Cấu hình web mặc định:

| Biến môi trường | Giá trị |
| :--- | :--- |
| `WEB_DUCKDB_THREADS` | `1` |
| `WEB_DUCKDB_MEMORY_LIMIT` | `512MiB` |
| `WEB_QUERY_TIMEOUT_SECONDS` | `8` |

---

## 6. Công nghệ

| Lớp | Công nghệ |
| :--- | :--- |
| Lưu trữ | Parquet (Gold data lake) |
| Truy vấn | DuckDB |
| Backend | Python, FastAPI |
| Frontend | HTML, CSS, JavaScript thuần, Apache ECharts |
| Kiểm thử | pytest (suite `tests/gold`, `tests/web`) |

---

## 7. Chạy local

1. Khởi động backend FastAPI của dự án (cấu hình biến môi trường ở mục 5).
2. Mở trình duyệt tại `http://127.0.0.1:8000`.
3. Mở **Bộ lọc toàn cục** để chọn ngành hàng, năm, tháng…, rồi bấm **Áp dụng**.
4. Chuyển slide bằng nút điều hướng.

<!-- TODO: điền lệnh chạy backend và liên kết demo khi triển khai -->

---

## 8. Giới hạn hiện tại

- **Cảm xúc là proxy theo số sao**, chưa phân tích nội dung văn bản.
- Bộ lọc theo **Sao, Verified, Vine, Product ID** trên slide 1 vẫn quét mart chi tiết nên có thể chậm; lọc theo **năm / tháng** dùng mart tổng hợp nên nhanh.
- Không có lọc theo ngày cụ thể (chỉ theo tháng và năm).
- Nhóm ngành `Unknown` chiếm khoảng 6,9 triệu review; cần làm rõ nguồn gốc khi trình bày.
- Helpfulness theo thời gian dễ dao động ở tháng có ít lượt vote.

---

## 9. Hướng mở rộng

### 9.1. Phân tích ngôn ngữ (NLP)

Giao diện đã dành sẵn vị trí cho các biểu đồ dưới đây; chúng sẽ hiển thị khi mart NLP được tạo.

| Nhóm | Biểu đồ dự kiến | Cần thêm |
| :--- | :--- | :--- |
| Từ khóa | 10 · Từ thường gặp trong review (category), 17 · Từ phổ biến trong category | Mart token từ nội dung review (đã lọc stopword, token ngắn) |
| Aspect | 18 · Aspect summary, 19 · Aspect frequency, 20 · Aspect sentiment, 21 · Sentiment trends | Trích xuất khía cạnh (giá, pin, độ bền, giao hàng…) và cảm xúc theo khía cạnh |
| Chủ đề | 23 · Topic groups, 25 · Topic summary, 26 · Topic trends, 27 · Topic sentiment, 28 · Topic examples | Mô hình hóa chủ đề và gán review mẫu cho từng chủ đề |

Khi có kết quả NLP, chart cảm xúc rating-based hiện tại sẽ được đặt cạnh cảm xúc từ văn bản để so sánh.

### 9.2. Hiệu năng

- Thêm mart tổng hợp theo category × tháng × sao × verified × vine (không có `product_id`) để các bộ lọc chi tiết cũng trả lời trong dưới 1 giây.
- Tính sẵn số sản phẩm theo năm / tháng, tránh `COUNT(DISTINCT)` trên dữ liệu chi tiết.

### 9.3. Sản phẩm

- Chatbot hỏi đáp dựa trên các mart và kết quả NLP.
- Chia sẻ trạng thái bộ lọc qua liên kết, xuất biểu đồ thành ảnh/PDF.
- Làm rõ hoặc tách nhóm ngành `Unknown`.