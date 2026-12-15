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
| 1 | Crawl hằng ngày chạy thật | ⬜ Chưa bắt đầu | — |
| 2 | Hạ nguồn đúng với dữ liệu nhiều ngày | ⬜ Chưa bắt đầu | 1 (cần ngày thứ hai để kiểm chứng) |
| 3 | Chạy tự động trên hạ tầng thật | ⬜ Chưa bắt đầu | 1 |
| 4 | Streaming dùng dữ liệu thật | ⬜ Chưa bắt đầu | 1, 3 |
| 5 | Mở rộng (tùy chọn) | ⬜ Chưa bắt đầu | 3 |

Ký hiệu: ⬜ chưa bắt đầu · 🟡 đang làm · ✅ xong (đạt tiêu chí) · ⏸️ tạm hoãn.

Giai đoạn 2 và 3 có thể làm song song trong lúc chờ dữ liệu của giai đoạn 1 tích lũy.

---

## Giai đoạn 1: Crawl hằng ngày chạy thật

Nền móng: lịch sử giá, SCD2 và cảnh báo giá thật đều cần dữ liệu nhiều ngày.

**Vấn đề hiện tại**
- `data_collection/crawl_product_detail.py` bỏ qua mọi ID đã có trong `products_raw.jsonl`, nên chạy lại ngày hôm sau không lấy giá mới.
- `crawl_product_ids.py` nạp lại ID cũ, với `--max-products 2000` thì dừng ngay ở sản phẩm đầu tiên.
- `run.bat crawl` giới hạn 2.000 sản phẩm, chỉ phủ phần giá thấp của ngành hàng.

**Việc cần làm**
- [ ] Ghi kết quả crawl ra file theo ngày (ví dụ `products_YYYYMMDD.jsonl`); việc "bỏ qua ID đã có" chỉ áp dụng trong cùng một ngày để vẫn tiếp tục được khi bị ngắt giữa chừng.
- [ ] Làm tương tự cho review (chỉ lấy review mới so với các ngày trước).
- [ ] Bỏ giới hạn 2.000 sản phẩm; ghi lại số request lỗi và sản phẩm bị bỏ sót sau mỗi lần crawl.
- [ ] Cho `ingest_to_bronze.py` đọc mọi file theo ngày chưa nạp.
- [ ] Test: hai file của hai ngày cho cùng sản phẩm, giá khác nhau.

**Xong khi:** chạy hai ngày liên tiếp thì `fact_product_snapshot` có 2 `date_key`, và sản phẩm đổi giá niêm yết có phiên bản 2 trong `dim_product`.

**Tài liệu cập nhật cùng lúc:** README (Quick start, Known limitations), `data_collection_report.md`, `data_model.md` (mục Bronze).

---

## Giai đoạn 2: Hạ nguồn đúng với dữ liệu nhiều ngày

Các lỗi này đang ẩn vì mới có một ngày dữ liệu.

**Việc cần làm**
- [ ] `data_warehouse/sql/views.sql`: lọc snapshot mới nhất (bản SQLite đã lọc, bản PostgreSQL thì chưa).
- [ ] Thống nhất ranh giới khung giảm giá: Spark dùng `< 50`, view PostgreSQL dùng `<= 50`.
- [ ] `schema.sql`: bổ sung cột còn thiếu và cho loader áp dụng, hoặc xóa file nếu không dùng.
- [ ] Kiểm tra loader trên PostgreSQL khi chạy lần hai (`to_sql(if_exists="replace")` có thể vướng view đang phụ thuộc bảng).
- [ ] Power BI: nối fact với `dim_product` qua `product_sk` thay cho `product_id`.
- [ ] Test view và fact với dữ liệu hai ngày.

**Xong khi:** thêm ngày thứ hai của cùng tập sản phẩm thì KPI "hiện tại" trên dashboard không bị cộng dồn, và loader chạy lại nhiều lần trên PostgreSQL không lỗi.

**Tài liệu cập nhật cùng lúc:** `data_model.md` (mục 3), `dashboard_design.md` (quan hệ, DAX).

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
