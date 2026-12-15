# 🗺️ Lộ trình: từ bản demo sang chạy thật

> Lập ngày 2026-12-15. Diễn biến từng bước ghi ở [journal.md](journal.md).
> Quy ước: khi một việc xong, đánh dấu `[x]` ở đây, cập nhật bảng trạng thái và thêm một mục nhật ký.

## Vì sao cần lộ trình này

Dự án đã có đủ các khối (crawler, lakehouse, streaming, DWH, dashboard) và 36 test, nhưng phần lớn
mới được chứng minh bằng test và một lần chạy duy nhất:

- Mới có **một ngày crawl**, 2.000 sản phẩm (giá tới 1,3 triệu đồng), nên chưa có lịch sử giá và mọi sản phẩm ở SCD2 phiên bản 1.
- Spark chạy `local[*]`; cụm Spark, MinIO và Airflow trong docker-compose chưa được job nào dùng.
- Sự kiện đổi giá là giả lập; nguồn Kafka của stream chưa được đo.
- Power BI đọc file Excel xuất tay, không nối PostgreSQL.

Mục tiêu: pipeline tự chạy mỗi ngày trên dữ liệu thật, tích lũy lịch sử, và mọi con số trên dashboard truy được về dữ liệu đó.

## Trạng thái

| Giai đoạn | Nội dung | Trạng thái | Phụ thuộc |
|:---|:---|:---|:---|
| 1 | Crawl hằng ngày chạy thật | ✅ Xong (2026-12-15) | — |
| 2 | Hạ nguồn đúng với dữ liệu nhiều ngày | ✅ Xong (2026-12-15), trừ bước mở lại báo cáo trong Power BI Desktop | 1 (cần ngày thứ hai để kiểm chứng) |
| 3 | Chạy tự động trên hạ tầng thật | ⬜ Chưa bắt đầu | 1 |
| 4 | Streaming dùng dữ liệu thật | ⬜ Chưa bắt đầu | 1, 3 |
| 5 | Mở rộng (tùy chọn) | ⬜ Chưa bắt đầu | 3 |

Ký hiệu: ⬜ chưa bắt đầu · 🟡 đang làm · ✅ xong (đạt tiêu chí) · ⏸️ tạm hoãn.

Giai đoạn 2 và 3 có thể làm song song trong lúc chờ dữ liệu của giai đoạn 1 tích lũy.

---

## Giai đoạn 1: Crawl hằng ngày chạy thật

Nền móng: lịch sử giá, SCD2 và cảnh báo giá thật đều cần dữ liệu nhiều ngày.

**Vấn đề lúc bắt đầu** (đã xử lý)
- `data_collection/crawl_product_detail.py` bỏ qua mọi ID đã có trong `products_raw.jsonl`, nên chạy lại ngày hôm sau không lấy giá mới.
- `crawl_product_ids.py` nạp lại ID cũ, với `--max-products 2000` thì dừng ngay ở sản phẩm đầu tiên.
- `run.bat crawl` giới hạn 2.000 sản phẩm, chỉ phủ phần giá thấp của ngành hàng.

**Việc cần làm**
- [x] Ghi kết quả crawl ra file theo ngày (ví dụ `products_YYYYMMDD.jsonl`); việc "bỏ qua ID đã có" chỉ áp dụng trong cùng một ngày để vẫn tiếp tục được khi bị ngắt giữa chừng.
- [x] Làm tương tự cho review (chỉ lấy review mới so với các ngày trước).
- [x] Ghi lại số request lỗi sau mỗi lần crawl (`data/raw/crawl_summaries/`); dừng khi Tiki trả 403 liên tiếp.
- [x] Giới hạn 2.000 thành tùy chọn (`run.bat crawl 2000`); mặc định là cả ngành hàng.
- [ ] Chạy thử một lần crawl cả ngành hàng (chưa làm, ước tính vài giờ).
- [x] Cho `ingest_to_bronze.py` đọc mọi file theo ngày chưa nạp.
- [x] Test: hai file của hai ngày cho cùng sản phẩm, giá khác nhau.

**Xong khi:** chạy hai ngày liên tiếp thì `fact_product_snapshot` có 2 `date_key`, và sản phẩm đổi giá niêm yết có phiên bản 2 trong `dim_product`.

**Kết quả đo ngày 2026-12-15:** 2 `date_key` (2.000 + 2.172 dòng), 172 sản phẩm lên phiên bản 2. Chi tiết ở [journal.md](journal.md).

**Tài liệu cập nhật cùng lúc:** README (Quick start, Known limitations), `data_collection_report.md`, `data_model.md` (mục Bronze).

**Phát sinh, chuyển sang giai đoạn sau**
- Pipeline phải chạy mỗi ngày crawl một lần; dồn hai ngày vào một lần chạy thì chỉ ngày mới có snapshot (giai đoạn 3 lên lịch tự động sẽ che được, nhưng nạp bù ngày bị lỡ thì chưa hỗ trợ).
- Review lấy theo điểm cao nhất, 20 cái mỗi sản phẩm, nên có thể sót review mới.
- `quantity_sold` của Tiki không tăng đều (giảm ở 104 sản phẩm), chưa dùng được để tính doanh số theo ngày.

---

## Giai đoạn 2: Hạ nguồn đúng với dữ liệu nhiều ngày

Các lỗi này ẩn khi mới có một ngày dữ liệu, và lộ ra ngay khi có ngày thứ hai.

**Việc cần làm**
- [x] Tính lại số liệu BQ1–BQ6 trong README và `insights_and_recommendations.md` theo ngày 15/12, làm mới file nguồn của dashboard.
- [x] Bảng tổng hợp Gold (`silver_to_gold_aggregations.py`): chỉ lấy ngày crawl mới nhất, không lấy "bản mới nhất của từng sản phẩm" (kẻo sản phẩm đã rời danh sách vẫn được tính).
- [x] `data_warehouse/sql/views.sql`: một file dùng chung cho PostgreSQL và SQLite, mọi view "hiện tại" đi qua `vw_latest_snapshot`. Thêm `vw_price_changes`.
- [x] Thống nhất ranh giới khung giảm giá `< 50` và quy tắc điểm trung bình (bỏ sản phẩm chưa có review) ở Spark, view và DAX.
- [x] `schema.sql`: viết lại đủ cột, khóa chính, 7 khóa ngoại; loader áp dụng file này trên PostgreSQL.
- [x] Loader nạp lại toàn bộ trong một giao dịch (bỏ view, dựng lại bảng, nạp, dựng lại view); đã chạy hai lần liên tiếp trên PostgreSQL thật.
- [x] `dim_date` phủ từ năm của review cũ nhất (2015) tới hết năm sau, để khóa ngoại ngày của review không bị hụt.
- [x] Power BI: nối fact với `dim_product` qua `product_sk`; các measure "hiện tại" lọc theo ngày crawl mới nhất.
- [x] Test view và fact với dữ liệu hai ngày.
- [ ] Mở lại báo cáo trong Power BI Desktop để kiểm tra quan hệ và measure mới (cần làm tay, chưa làm).

**Xong khi:** thêm ngày thứ hai của cùng tập sản phẩm thì KPI "hiện tại" trên dashboard không bị cộng dồn, và loader chạy lại nhiều lần trên PostgreSQL không lỗi.

**Kết quả đo ngày 2026-12-15:** view tổng quan trả 82,46 tỷ đồng doanh thu ước tính cho ngày 15/12 (cộng cả hai ngày sẽ ra 165,33 tỷ); loader chạy hai lần liên tiếp trên PostgreSQL 15 không lỗi, 7 khóa ngoại và 9 view đều có. Phần Power BI mới kiểm bằng test đọc file, chưa mở trong Power BI Desktop. Chi tiết ở [journal.md](journal.md).

**Tài liệu cập nhật cùng lúc:** `data_model.md` (mục 3), `dashboard_design.md` (quan hệ, DAX), README, `insights_and_recommendations.md`.

**Phát sinh, chuyển sang giai đoạn sau**
- Power BI vẫn đọc file Excel/CSV xuất ra; nối thẳng PostgreSQL thuộc giai đoạn 3.
- Loader nạp lại toàn bộ mỗi lần. Với vài nghìn dòng thì nhanh; khi dữ liệu lớn cần nạp tăng dần.

---

## Giai đoạn 3: Chạy tự động trên hạ tầng thật

**Việc cần làm**
- [ ] Image Airflow riêng có Java 17, PySpark và `requirements.txt`.
- [ ] docker-compose: mount thêm `data_collection`, `kafka_pipeline`, `data_warehouse`; tách cơ sở dữ liệu metadata của Airflow khỏi `tiki_dwh`.
- [ ] Thêm bước nạp DWH vào DAG ETL (hiện DAG dừng ở xuất Parquet).
- [ ] Báo lỗi DAG qua Telegram.
- [ ] Power BI đọc trực tiếp từ PostgreSQL.

**Xong khi:** hai DAG tự chạy 7 ngày liên tiếp không cần can thiệp tay, và một lần cố tình làm hỏng dữ liệu thì cổng chất lượng chặn lại và có thông báo.

**Tài liệu cập nhật cùng lúc:** `system_design.md` (mục 4b, cổng), README (Quick start, Known limitations).

---

## Giai đoạn 4: Streaming dùng dữ liệu thật

**Việc cần làm**
- [ ] Sinh sự kiện đổi giá bằng cách so sánh hai snapshot liên tiếp, thay cho `simulate_price_events.py`.
- [ ] Đẩy sự kiện qua Kafka, chạy stream với `--source kafka`, đo lại độ trễ.
- [ ] Quyết định số phận topic `raw-products` và `raw-reviews`: cho Bronze đọc từ Kafka, hoặc bỏ. Đề xuất: bỏ, vì crawl theo lô mỗi ngày không cần Kafka.

**Xong khi:** cảnh báo trên dashboard là các lần giảm giá có thật trên Tiki, và README ghi độ trễ đo bằng nguồn Kafka.

**Tài liệu cập nhật cùng lúc:** `system_design.md` (sơ đồ kiến trúc), README (bảng số đo).

---

## Giai đoạn 5: Mở rộng (tùy chọn)

- [ ] Lưu trữ trên MinIO (thêm jar `hadoop-aws`).
- [ ] Chạy job trên cụm Spark trong docker-compose.
- [ ] Thay luật từ khóa bằng bộ phân loại khiếu nại tiếng Việt (hiện phần lớn review tiêu cực không khớp từ khóa nào).
- [ ] Mở rộng sang ngành hàng khác.

---

## Việc nhỏ chưa xếp giai đoạn

- `dags/dag_medallion_etl.py` dùng `provide_context=True`, tham số đã lỗi thời ở Airflow 2.
- Repo đang chứa file nhị phân: `hadoop/bin/*`, `data/tiki_dwh.db`, `dashboard/.../cache.abf`.
- `.env.example` có `TIKI_API_BASE_URL` nhưng mã không đọc biến này.
