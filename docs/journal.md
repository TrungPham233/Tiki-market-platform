# 📓 Nhật ký dự án

> Ghi lại **đã làm gì, vì sao, kết quả ra sao** theo thời gian, để đọc lại là nắm được dự án đang ở đâu.
> Kế hoạch phía trước nằm ở [roadmap.md](roadmap.md); file này chỉ ghi việc đã xảy ra.

## Đang ở đâu (cập nhật mỗi lần thêm mục)

| | |
|:---|:---|
| Cập nhật lần cuối | 2026-12-26 |
| Giai đoạn hiện tại | Giai đoạn 1 đến 4 xong; giai đoạn 3 xong theo tiêu chí đã nới (7 lượt tự chạy trong 10 ngày, thiếu 20, 22, 25/12) |
| Dữ liệu đang có | 10 ngày crawl (16/11, 15/12 đến 19/12, 21/12, 23/12, 24/12, 26/12): 2.321 sản phẩm, 22.471 snapshot giá, 9.614 review |
| Lần chạy pipeline gần nhất | 2026-12-26, Airflow tự chạy: crawl 20 phút, ETL 12/12 task trong 9 phút 9 giây |
| Việc kế tiếp | Các việc bắt buộc đã xong; giai đoạn 5 là tùy chọn |

## Cách viết một mục

Mục mới thêm **ở cuối file**. Mỗi mục trả lời bốn câu:

```markdown
## YYYY-MM-DD · Giai đoạn N · Tiêu đề ngắn

**Đã làm:** thay đổi gì, ở file nào.
**Vì sao:** vấn đề cần giải quyết.
**Kết quả:** kiểm chứng bằng gì (lệnh đã chạy, con số đo được). Chưa kiểm chứng thì ghi rõ là chưa.
**Còn lại / phát sinh:** việc dở dang, điều mới phát hiện.
```

Ghi cả những thứ thử mà không được và quyết định đã chọn kèm lý do; đó là phần đọc lại có giá trị nhất.

---

## 2026-11-10 → 2026-11-16 · Trước lộ trình · Dựng bản đầu tiên

> Mục này dựng lại từ lịch sử git (20 commit), không phải ghi tại thời điểm làm.

**Đã làm**
- 2026-11-10: dựng khung dự án và docker-compose, rồi lần lượt crawler và bộ giả lập giá, Kafka (schema, producer, consumer), lakehouse Medallion, DAG Airflow và cổng chất lượng, DWH (DDL, view, loader), CI và `run.bat`.
- 2026-11-10 → 11: báo cáo Power BI dạng PBIP, 7 trang, sinh bằng `dashboard/generate_pbip_dashboards.py`; nhiều commit sửa lỗi hiển thị (trục scatter, vai trò dữ liệu của visual, quan hệ mơ hồ).
- 2026-11-11: sửa hai test để CI trên Linux chạy được (`test_dashboard_pbip`, `test_serving_layer`).
- 2026-11-16: viết lại toàn bộ pipeline trên PySpark + Delta Lake (commit `97703b5`). Bản pandas cũ còn nằm ở `data/_old_pandas_lakehouse/` (không theo dõi bằng git).

**Kết quả**
- Một lần crawl thật: 2.000 sản phẩm, 7.772 review, 281 thương hiệu, 206 nhà bán.
- Pipeline chạy lại trên dữ liệu không đổi: 0 dòng Bronze mới, SCD2 không thay đổi gì.
- Độ trễ stream với nguồn file: p50 2,3 giây, p95 8,8 giây (78/78 cảnh báo).
- 36 test.

---

## 2026-12-15 · Chuẩn bị · Rà soát toàn bộ và lập lộ trình

**Đã làm**
- Đọc toàn bộ mã, tài liệu, cấu hình, test và dashboard. Không chạy pipeline hay test trong lần này.
- Lập [roadmap.md](roadmap.md) gồm 5 giai đoạn, mỗi giai đoạn có tiêu chí "xong".
- Sửa các tài liệu lệch với mã hiện tại:
  - `data_model.md`: viết lại theo đúng cột và cách nạp trong `spark/jobs/` (bản cũ ghi partition `event_date`, cột `_source_topic`, `_offset`, `country_origin`... không tồn tại trong mã).
  - `system_design.md`: ghi rõ sơ đồ là kiến trúc đích; thêm vào bảng trạng thái các mục Kafka, crawl hằng ngày, Telegram, nguồn Power BI.
  - `dashboard_design.md`: bỏ câu nói khiếu nại "chủ yếu do hậu mãi", vì số liệu thật là 10,5% hậu mãi và 13,9% lỗi sản phẩm.

**Vì sao**
Phần lớn dự án mới được chứng minh bằng test và một lần chạy. Muốn chạy chính thức thì cần biết chỗ nào thật, chỗ nào còn là khung, và sửa theo thứ tự nào.

**Phát hiện chính** (nhận định từ việc đọc mã, chưa kiểm chứng bằng chạy thực tế)
1. Crawl ngày thứ hai không lấy giá mới: `crawl_product_detail.py` bỏ qua ID đã có trong `products_raw.jsonl`. Đây là lý do giai đoạn 1 đứng đầu.
2. Kafka không nằm trên đường batch: `raw-products` và `raw-reviews` có producer nhưng không có consumer.
3. Power BI nối fact với `dim_product` qua `product_id`, sẽ hỏng khi có SCD2 phiên bản 2.
4. View PostgreSQL không lọc ngày mới nhất và lệch ranh giới khung giảm giá so với Spark; `schema.sql` không được loader áp dụng.
5. Airflow trong Docker chưa chạy được DAG: thiếu Java trong image và thiếu mount ba thư mục mã.

**Quyết định**
- Thứ tự: crawl hằng ngày → hạ nguồn nhiều ngày → tự động hóa → streaming thật → mở rộng. Lý do: dữ liệu cần thời gian tích lũy, nên việc tạo ra dữ liệu phải đi trước.
- Tài liệu cập nhật ngay trong từng giai đoạn; mỗi giai đoạn trong lộ trình đã liệt kê file cần sửa.

**Còn lại**
- Chưa sửa mã nào. Các thay đổi tài liệu hôm nay chưa commit.
- Ghi chú: file `pipeline_run_summary.json` của lần chạy 2026-11-16 không có bước stream và mất 80 giây, trong khi README ghi 93 giây cho lần chạy đầy đủ. Khi chạy lại đầy đủ thì cập nhật con số trong README.
- Cập nhật sau đó: các thay đổi tài liệu của mục này đã commit (`3d375bd`) và push lên GitHub cùng ngày.

---

## 2026-12-15 · Giai đoạn 1 · Crawl theo ngày, chạy thật lần thứ hai

**Đã làm**
- `data_collection/config.py`: bố cục file theo ngày (`data/raw/products/products_YYYYMMDD.jsonl`, tương tự cho `reviews` và `product_ids`), ngày crawl tính theo giờ Việt Nam. File cũ `products_raw.jsonl`, `reviews_raw.jsonl` vẫn được đọc như ngày đầu tiên, không phải di chuyển gì.
- `data_collection/http_client.py` (mới): một hàm gọi API dùng chung, có thử lại, đếm request thành công / lỗi / bị từ chối, và dừng crawl sau 5 lần 403 liên tiếp.
- `crawl_product_detail.py`: mỗi ngày lấy lại mọi sản phẩm (danh sách hôm nay + sản phẩm còn hoạt động của ngày trước); chỉ bỏ qua sản phẩm đã có trong file *của hôm nay* để chạy tiếp được khi bị ngắt. Mỗi bản ghi có thêm `crawl_date`.
- `crawl_reviews.py`: chỉ gọi API cho sản phẩm chưa từng lấy review hoặc có `review_count` tăng; chỉ ghi review chưa có ở các ngày trước.
- `ingest_to_bronze.py`: `ingest_raw_dataset()` nạp các file Bronze chưa thấy, cộng file mới nhất (có thể đã dài thêm).
- Silver thêm cột `crawl_date`; `fact_product_snapshot.date_key` lấy từ cột này.
- `run.bat crawl [số_sản_phẩm]`: dừng nếu một bước lỗi. Các script đọc file sản phẩm (giả lập giá, Kafka producer, đo độ trễ, audit) chuyển sang lấy file mới nhất.
- 8 test mới, trong đó `test_second_crawl_day_adds_snapshot_and_scd2_version` là tiêu chí "xong" của giai đoạn viết thành test.

**Vì sao**
Crawler cũ bỏ qua mọi sản phẩm đã có trong `products_raw.jsonl`, nên ngày thứ hai không thu được giá mới; không có ngày thứ hai thì không có lịch sử giá lẫn SCD2.

**Sự cố giữa chừng: Tiki trả 403**
- Crawler cũ gửi bộ header giả làm trình duyệt Chrome. Hôm nay cả ba API đều trả 403 cho kiểu request đó, trong khi request thường không giả dạng thì nhận 200. Lần crawl 16/11 chưa bị như vậy.
- Cách xử lý: bỏ hẳn header giả, crawler tự nhận là một script (`market-data-crawler/1.0`), giữ nhịp 0,3 giây mỗi request. Không dò tìm cách lách bộ lọc.
- Crawler cũ khi bị chặn sẽ lặng lẽ ghi ra file rỗng; giờ nó dừng với mã lỗi và ghi `status: blocked` vào bản tóm tắt.

**Kết quả** (đo trên dữ liệu thật, crawl 10:32–10:51 giờ Việt Nam, pipeline 10:52–10:54)
- Crawl: 2.000 ID từ danh sách + 172 sản phẩm của ngày 16/11 không còn trong danh sách = 2.172 sản phẩm, 2.172/2.172 request thành công, 0 lỗi, 0 bị từ chối, khoảng 17 phút. Review: 940 sản phẩm có review, chỉ 81 cần gọi API, thu 403 review mới trong hơn 1 phút.
- Bronze: chỉ đọc 1 file mới mỗi loại (2.172 và 403 dòng mới), không đọc lại file cũ.
- Cổng chất lượng: 12/12 đạt.
- `fact_product_snapshot`: 4.172 dòng, 2 `date_key` (20261116: 2.000; 20261215: 2.172); 2.000 sản phẩm có đủ hai ngày, không dòng nào thiếu `product_sk`.
- `dim_product`: 2.344 dòng, 172 sản phẩm lên phiên bản 2 (đổi giá niêm yết 75, người bán 130, ngành hàng phụ 114, tên 17; một sản phẩm có thể đổi nhiều thuộc tính), 172 sản phẩm mới ở phiên bản 1. `valid_to` của phiên bản 1 khớp `valid_from` của phiên bản 2 ở mọi sản phẩm.
- Giá bán: 268/2.000 sản phẩm đổi giá sau 29 ngày (133 giảm, 135 tăng, 5 giảm từ 30% trở lên).
- Pipeline đầy đủ: 153 giây. Toàn bộ test: 44 đạt.
- **Tiêu chí của giai đoạn 1 đạt.**

**Còn lại / phát sinh**
- Hai con số 172 (đổi phiên bản và sản phẩm mới) là trùng hợp: hai tập không giao nhau, và trong 172 sản phẩm đổi phiên bản có 94 cái đã rời danh sách, 78 cái vẫn còn.
- `quantity_sold` giảm ở 104 sản phẩm (tổng thay đổi âm 14.087), 102 trong số đó là sản phẩm đổi người bán hoặc ngành hàng. Có vẻ con số Tiki hiển thị gắn với người bán hiện tại; đây là suy đoán, chưa kiểm chứng. Hệ quả: chưa tính được doanh số theo ngày từ cột này.
- Hai ngày crawl cách nhau 29 ngày và đều chạy tay. Chưa thử hai ngày liên tiếp, chưa thử crawl cả ngành hàng, chưa thử chạy lại giữa chừng trên dữ liệu thật (mới có test).
- Review vẫn lấy theo điểm cao nhất nên có thể sót review mới; chưa thử kiểu sắp xếp khác của API.
- Chưa chạy `run.bat dwh` và `run.bat dashboard`: DWH và file nguồn Power BI vẫn là dữ liệu ngày 16/11. Các số BQ1–BQ6 trong README và `insights_and_recommendations.md` cũng vậy (đã ghi chú trong README, đưa vào giai đoạn 2).
- Độ trễ stream trong lần chạy này (p50 114 giây) là của các sự kiện giả lập cũ từ 16/11, không phải số đo mới.
- Các thay đổi mã và tài liệu của mục này chưa commit.

## 2026-12-15 · Giai đoạn 2 · Hạ nguồn đúng với dữ liệu hai ngày

**Đã làm**
- `spark/jobs/silver_to_gold_aggregations.py`: các bảng tổng hợp chỉ lấy dòng của ngày crawl mới nhất (`date_key` lớn nhất). Trước đó lấy bản mới nhất của từng sản phẩm, nên sản phẩm đã biến mất vẫn được tính.
- `spark/jobs/silver_to_gold_dimensions.py`: `dim_date` chạy từ năm của review cũ nhất tới hết năm sau (hiện là 2015-01-01 đến 2027-12-31, 4.748 dòng). Trước đó bắt đầu từ 2025, trong khi review có từ 2015.
- `data_warehouse/sql/schema.sql`: viết lại, đủ cột (`dim_product.version`, `row_hash`; `alerts.event_id`, `event_ts`, `latency_sec`, `stream_batch_id`), khóa chính, 7 khóa ngoại, ràng buộc duy nhất `(product_id, version)` và `(product_id, date_key)`.
- `data_warehouse/sql/views.sql`: một file cho cả PostgreSQL và SQLite (trước là hai bộ view viết riêng, lệch nhau). 9 view; mọi view "hiện tại" đi qua `vw_latest_snapshot`. Thêm `vw_price_changes` (so giá với ngày crawl liền trước).
- `data_warehouse/load_gold_to_postgres.py`: nạp lại toàn bộ trong một giao dịch: bỏ view, dựng lại bảng theo `schema.sql`, nạp dữ liệu, dựng lại view. Lỗi giữa chừng thì cơ sở dữ liệu giữ nguyên trạng thái cũ.
- `dashboard/generate_pbip_dashboards.py`: hai fact nối `dim_product` qua `product_sk`; 6 measure "hiện tại" (doanh thu, số lượng bán, điểm trung bình, số SKU, tỷ lệ giảm giá, số review trung bình) lọc theo ngày crawl mới nhất.
- Một quy tắc chung cho Spark, view SQL và DAX: chỉ ngày mới nhất; điểm trung bình bỏ sản phẩm chưa có review; khung giảm giá 30–50% là `>= 30 và < 50`.
- Test: `test_views_use_latest_crawl_day_and_shared_rules`, `test_sqlite_dwh_sync_on_versioned_sample`, `test_snapshot_measures_use_latest_crawl_day`; mở rộng test hai ngày của Spark (sản phẩm chỉ có ở ngày đầu, review từ 2019).
- Chạy lại pipeline, nạp PostgreSQL và SQLite, xuất lại file nguồn dashboard, sinh lại PBIP, tính lại BQ1–BQ6.

**Vì sao**
Với hai ngày dữ liệu, mọi phép cộng trên `fact_product_snapshot` đếm mỗi sản phẩm hai lần, và `dim_product.product_id` hết duy nhất (172 sản phẩm có hai phiên bản) nên quan hệ cũ của Power BI không còn hợp lệ.

**Sự cố giữa chừng: Docker Desktop**
- Docker Desktop đã cài nhưng chưa mở. Khởi động nó từ bên trong phiên làm việc này thì gặp lỗi "dockerInference: The file cannot be accessed by the system". Thoát ra rồi mở lại từ Start menu thì chạy bình thường. Không dùng "Reset to factory defaults".
- Bài học: khi cần Docker, mở Docker Desktop bằng tay trước, sau đó mới chạy `docker compose up -d postgres`.

**Kết quả** (đo trên dữ liệu thật)
- Pipeline chạy lại (bỏ qua stream): 133 giây, 0 dòng Bronze mới, SCD2 không đổi, cổng chất lượng 12/12. Đây cũng là lần đầu đo tính lặp lại được trên dữ liệu hai ngày.
- PostgreSQL 15 (container `tiki-postgres`): nạp hai lần liên tiếp không lỗi; 8 bảng, 7 khóa ngoại, 9 view. Số dòng: `dim_product` 2.344, `fact_product_snapshot` 4.172, `fact_reviews` 8.175, `dim_date` 4.748, `alerts` 172.
- View tổng quan (ngày 20261215): 2.172 SKU, 203.250 sản phẩm đã bán, doanh thu ước tính 82,46 tỷ đồng, điểm trung bình 4,49. Cộng cả hai ngày sẽ ra 165,33 tỷ, tức view đã tránh được việc đếm đôi.
- `vw_price_changes`: 268 sản phẩm đổi giá (133 giảm, 5 giảm từ 30% trở lên), khớp số đo ở giai đoạn 1.
- SQLite (`data/tiki_dwh.db`) cho cùng kết quả ở view tổng quan.
- BQ mới: CR5 71,1% trên 291 thương hiệu; Tiki Trading 67,5% doanh thu ước tính; 70 SKU trong danh sách theo dõi chất lượng; 61/165 ô ngành hàng phụ × phân khúc giá còn trống (ba phân khúc dưới 1,5 triệu); 731 review tiêu cực, 10,7% hậu mãi, 13,7% lỗi sản phẩm.
- Toàn bộ test: 46 đạt.
- **Tiêu chí của giai đoạn 2 đạt**, trừ phần dưới đây.

**Còn lại / phát sinh**
- Chưa mở báo cáo trong Power BI Desktop sau khi đổi quan hệ và measure. Test hiện chỉ kiểm nội dung file `.tmdl`, không chạy DAX. Việc này phải làm tay.
- Measure lấy "ngày mới nhất" trong ngữ cảnh lọc hiện tại: nếu người xem chọn một ngày cũ trên slicer thì KPI hiện số của ngày đó. Đây là chủ ý, nhưng chưa kiểm trên báo cáo thật.
- Power BI vẫn đọc file Excel/CSV, chưa nối PostgreSQL (giai đoạn 3).
- Số ô trống ở BQ4 đổi cách đếm: phân khúc 1,5–3 triệu chỉ có 1 SKU do giới hạn crawl nên bị loại khỏi phép đếm (nếu tính cả thì là 115/220).
- So với ngày 16/11, CR5 giảm từ 74,1% xuống 71,1% và thị phần Philips từ 16,5% xuống 9,6%. Một phần có thể do `quantity_sold` không ổn định (xem giai đoạn 1), nên chưa nên đọc đây là biến động thị trường.
- Container PostgreSQL và volume `tiki-market-platform_postgres_data` đang còn chạy trên máy.
- Các thay đổi mã và tài liệu của giai đoạn 1 và 2 chưa commit.

## 2026-12-15 · Giai đoạn 3 · Airflow chạy thật trong Docker

**Đã làm**
- `docker/airflow/Dockerfile`: image Airflow 2.8.3 thêm Java 17 và một virtualenv riêng (`/opt/project-venv`) cài từ `requirements.txt`. Jar Delta Lake được tải sẵn lúc build. `.dockerignore` để lúc build không phải gửi thư mục dữ liệu.
- `docker-compose.yml`: dịch vụ `airflow` build từ image trên, chạy scheduler và webserver, mount đủ các thư mục mã; metadata nằm ở cơ sở dữ liệu `airflow` do dịch vụ một lần `airflow-db-init` tạo. Giới hạn bộ nhớ 4 GB. DAG mới ở trạng thái tạm dừng cho tới khi bật trong giao diện.
- `dags/pipeline_tasks.py`: danh sách task dùng chung (mỗi task là "chạy module này của dự án"), không phụ thuộc Airflow nên test được.
- `dags/dag_daily_market_crawl.py`: 3 bước crawl rồi kích hoạt DAG ETL. Bỏ bước giả lập giá và đẩy Kafka khỏi DAG hằng ngày (giai đoạn 4 sẽ quyết định số phận của chúng).
- `dags/dag_medallion_etl.py`: không còn lịch riêng; 9 task Spark chạy nối tiếp, sau đó nạp PostgreSQL và làm mới file nguồn dashboard. Cổng chất lượng thành một lệnh chạy được (`python -m dags.data_quality`), lỗi thì không thử lại.
- `dags/alerting.py`: `on_failure_callback` ghi log và gửi Telegram nếu có cấu hình; không bao giờ làm task lỗi thêm, không ghi token ra log.
- Loader: `DWH_REQUIRE_POSTGRES=true` thì báo lỗi thay vì lặng lẽ chuyển sang SQLite.
- `run.bat airflow`; `.env.example` thêm `CRAWL_MAX_PRODUCTS` (mặc định 2.000 trong Airflow, 0 là cả ngành hàng).
- `tests/test_orchestration.py`: 16 test.

**Vì sao**
- Hai DAG cũ chạy theo hai giờ cố định (02:00 và 04:00 UTC): crawl kéo dài hơn 2 giờ thì ETL đọc file đang ghi dở. Cho crawl kích hoạt ETL thì pipeline chạy đúng một lần cho mỗi ngày crawl, đúng ràng buộc đã ghi ở giai đoạn 1.
- Virtualenv riêng: Airflow 2.8 buộc SQLAlchemy dưới 2, còn loader của dự án cần SQLAlchemy 2. Tách ra thì trong container, trên máy và trên CI dùng cùng một bộ thư viện.

**Sự cố giữa chừng**
- Build image lỗi lần đầu: image Airflow đặt `PIP_USER=true`, pip từ chối chế độ này trong virtualenv. Sửa bằng `PIP_USER=false` cho bước cài.
- Task stream lỗi trong container: `Wrong basePath /opt/airflow/data/raw/price_events for the root path: file:/E:/...`. Checkpoint của nguồn file lưu đường dẫn tuyệt đối của từng file đã đọc, nên checkpoint tạo trên Windows không dùng được trong container. Sửa: tên checkpoint gắn với vị trí thư mục sự kiện (`checkpoint_path()`); đọc lại cùng sự kiện từ hai nơi không tạo cảnh báo trùng vì ghi bằng MERGE theo `alert_id`.
- Phát hiện README ở commit `6ffc2d2` còn sót bảng số liệu ngày 16/11 nằm dưới bảng mới (lỗi của lệnh thay thế văn bản ở giai đoạn 2). Đã xóa phần sót.

**Kết quả** (đo trong container, Docker Desktop cấp 7,9 GB RAM)
- Image `tiki-airflow:2.8.3-spark3.5`: 3,7 GB. Hai DAG nạp không lỗi (`airflow dags list-import-errors` trống).
- Lần ETL thứ nhất (kích hoạt tay): 7 task đầu thành công, cổng chất lượng 12/12, dừng ở task stream vì lỗi checkpoint nói trên. Lần lỗi này cũng là lần thử thật của phần thông báo: log có dòng `Tiki pipeline: task FAILED` và `Telegram is not configured ... message not sent`. Sau khi sửa, chạy tiếp từ task lỗi, 11/11 thành công.
- Chuỗi tự động: bật DAG crawl, Airflow tự tạo lần chạy theo lịch; vì ngày 15/12 đã crawl xong nên cả ba bước chỉ tiếp tục từ file có sẵn (0 request tới Tiki, 82 giây), rồi tự kích hoạt ETL. ETL lần hai: 11/11 task, 8 phút 33 giây.
- Sau hai lần ETL trong Airflow, PostgreSQL vẫn 4.172 snapshot, 2.344 dòng `dim_product`, 8.175 review, 172 cảnh báo (172 `alert_id` khác nhau): không nhân đôi. View tổng quan vẫn 82,46 tỷ đồng cho ngày 15/12.
- Metadata Airflow: 42 bảng trong cơ sở dữ liệu `airflow`, 0 bảng trong schema `public` của `tiki_dwh`.
- Toàn bộ test: 62 đạt.

**Còn lại / phát sinh**
- **Tiêu chí của giai đoạn 3 chưa đạt:** chưa có 7 ngày tự chạy, và chưa thử làm hỏng dữ liệu trong Airflow.
- Chưa có lần crawl thật nào chạy trong container (lần hôm nay không gửi request). Lần đầu sẽ là 09:00 ngày 16/12 nếu máy bật và Docker Desktop đang mở.
- Chưa gửi tin Telegram thật: cần chủ dự án tạo bot và điền `.env`, sau đó khởi động lại dịch vụ `airflow`.
- Power BI nối thẳng PostgreSQL chưa làm.
- Hai DAG đang bật; container `tiki-postgres` và `tiki-airflow` đang chạy trên máy, tự khởi động lại cùng Docker Desktop.
- Lần chạy lại hôm nay đã ghi đè ba file tóm tắt crawl của ngày 15/12 bằng số liệu của lần chạy tiếp (0 request). Số liệu lần crawl thật vẫn còn trong mục nhật ký giai đoạn 1.
- Bản sao lưu lakehouse trước khi chạy Airflow nằm ở `data/_backups/lakehouse_before_airflow_20261215` (không vào git), xóa được khi không cần.
- Checkpoint cũ `data/lakehouse/_checkpoints/price_alerts_files` không còn được dùng.
- Các thay đổi của mục này chưa commit.

## 2026-12-15 · Giai đoạn 3 · Thử thông báo Telegram

**Đã làm**
- Chủ dự án tạo bot và điền token, chat ID. Hai giá trị ban đầu được điền nhầm vào `.env.example` (file có trong git); đã chuyển sang `.env` (không vào git) và trả `.env.example` về giá trị mẫu trước khi có commit nào chứa token.
- Khởi động lại dịch vụ `airflow`, gọi `notify_failure()` trong container với một ngữ cảnh giả ghi rõ là tin thử.

**Kết quả**
- Hàm trả `True`, tức Telegram trả HTTP 200. Chủ dự án xác nhận tin đã hiện trong Telegram.

**Còn lại / phát sinh**
- Tin thử được gửi bằng cách gọi hàm trực tiếp, chưa phải do một task lỗi thật trong Airflow gửi đi (đường đó mới được kiểm tới bước gọi hàm, lúc chưa có token).
- Dễ nhầm `.env.example` với `.env`: nên ghi rõ trong README rằng giá trị thật chỉ điền vào `.env`.

## 2026-12-15 · Giai đoạn 4 · Sự kiện đổi giá thật qua Kafka

**Đã làm**
- `data_collection/detect_price_changes.py` (mới): so sánh file sản phẩm của hai ngày crawl gần nhất, mỗi sản phẩm đổi giá bán thành một sự kiện (`event_source = snapshot_diff`). `event_id` tính từ mã sản phẩm và hai ngày crawl nên chạy lại cho cùng ID. Ghi file vào `data/raw/price_events/`, và với `--publish-kafka` thì đẩy lên topic `raw-price-events`; mỗi cặp ngày chỉ đẩy một lần (biên bản ở `data/raw/price_events_published/`).
- `BaseProducer`: thêm `require_broker` (không lặng lẽ chuyển sang chạy khô) và đếm số tin broker xác nhận. Bước phát hiện báo lỗi nếu số xác nhận khác số sự kiện.
- Stream: thêm cột `event_source` vào cảnh báo; bỏ trùng trong từng micro-batch (cùng một sự kiện có thể tới hai lần). `export_serving` chỉ xuất cảnh báo `snapshot_diff`.
- DAG ETL: thêm task `detect_price_changes`, task stream chuyển sang `--source kafka`. docker-compose: Airflow chờ Kafka sẵn sàng, Kafka lưu dữ liệu trên volume. Image tải sẵn bộ nối Spark-Kafka.
- Bỏ `product_producer.py`, `review_producer.py`, hai schema và topic tương ứng.
- `measure_latency --source kafka`; `run.bat crawl` gọi bước phát hiện thay cho bộ giả lập.
- Test: viết lại `tests/test_kafka.py`, thêm 3 test cho bước phát hiện, mở rộng test stream (sự kiện tới hai lần, chỉ xuất cảnh báo thật).

**Vì sao**
- Trước đây mọi cảnh báo trên dashboard đều từ sự kiện bịa ra. Tiki không có nguồn phát sự kiện đổi giá, nên tín hiệu thật duy nhất là chênh lệch giữa hai lần crawl.
- Giữ bộ giả lập cho việc đo tải, nhưng đánh dấu nguồn để số liệu giả không bao giờ lên dashboard.
- Kafka phải lưu trên volume: checkpoint của stream nhớ vị trí đã đọc trong topic; nếu broker mất dữ liệu khi khởi động lại thì vị trí cũ lớn hơn vị trí mới và sự kiện mới có thể bị bỏ qua.

**Sự cố giữa chừng**
- Trên máy Windows, Spark không tải được `slf4j-api 2.0.7` khi lấy bộ nối Kafka: thư mục Maven cục bộ có file `.pom` mà thiếu `.jar`. Sửa bằng `spark.jars.excludes` (Spark đã kèm sẵn slf4j). Lần đo đầu vì thế hỏng, để lại 85 cảnh báo giả lập có độ trễ lớn trong `gold/price_alerts` (không ảnh hưởng dashboard).

**Kết quả** (đo trên dữ liệu thật)
- Phát hiện: 16/11 so với 15/12, 2.000 sản phẩm có ở cả hai ngày, 268 đổi giá (133 giảm, 5 giảm từ 30% trở lên). Khớp `vw_price_changes` đã đo ở giai đoạn 2.
- Trong Airflow: 12/12 task thành công, 7 phút 35 giây. 268 sự kiện được broker xác nhận đủ; stream đọc Kafka tạo 5 cảnh báo.
- DWH `dwh.alerts` và `dashboard/data/alerts.csv`: 5 dòng, đều là giảm giá thật (57,6%; 51,0%; 36,0%; 33,4%; 33,4%). Trước đó là 172 dòng giả lập.
- Độ trễ của 5 cảnh báo thật: 24,3 giây từ lúc phát hiện tới lúc ghi (chủ yếu là thời gian khởi động Spark của task chạy theo lô).
- Độ trễ khi stream chạy liên tục với nguồn Kafka (tải giả lập, micro-batch 2 giây): 73/73 cảnh báo, p50 6,1 giây, p95 19,9 giây. Lúc đo máy đang build image Docker nên con số có thể cao hơn bình thường. Nguồn file đo trước đây: p50 2,3 giây, p95 8,8 giây.
- Toàn bộ test: 64 đạt.
- **Tiêu chí của giai đoạn 4 đạt.**

**Còn lại / phát sinh**
- "Độ trễ" là từ lúc phát hiện tới lúc có cảnh báo. Thời điểm Tiki thật sự đổi giá nằm đâu đó giữa hai lần crawl và không biết được.
- Lần crawl kế tiếp (09:00 ngày 16/12) sẽ là lần đầu bước phát hiện chạy trên hai ngày liên tiếp.
- Chưa mở Power BI Desktop để xem trang cảnh báo với 5 dòng thật.
- Một lần chạy toàn bộ test bị treo hơn 10 phút ngay khi Spark khởi động (tiến trình Java gần như không dùng CPU); dừng đi và chạy lại thì 64 test đều qua. Chưa tìm được nguyên nhân, chưa lặp lại được.
- Các thay đổi của mục này chưa commit.

## 2026-12-15 · Giai đoạn 2 (bổ sung) · Kiểm tra CI và Power BI Desktop

**Đã làm**
- CI trên GitHub: xem kết quả của các commit hôm nay.
- Power BI: kiểm tra tĩnh (cột của mô hình so với file Excel, khóa của 10 quan hệ), rồi mở `tiki_market_analytics.pbip` trong Power BI Desktop 2.160 và truy vấn thẳng engine của nó (ADOMD) để xem trạng thái quan hệ, lỗi measure và giá trị measure.
- `dashboard/export_dashboard_data.py`: `integer_keys()` ghi `brand_id`, `seller_id`, `subcategory_id` thành số nguyên, khóa thiếu hoặc không phải số thành thành viên "Unknown" có khóa `-1`.
- 2 test mới: quy tắc khóa, và file dashboard đã commit không có khóa trống hay dòng mồ côi.

**Vì sao**
Các thay đổi mô hình ở giai đoạn 2 mới được kiểm bằng test đọc file `.tmdl`, chưa chạy trên engine thật.

**Sự cố giữa chừng**
- Power BI từ chối làm mới: "Column 'seller_id' in Table 'dim_seller' contains blank values". 115 sản phẩm của ngày 15/12 không có người bán và ngành hàng phụ; lakehouse dùng khóa chữ `unknown` (và chuỗi rỗng cho ngành hàng phụ), còn mô hình Power BI khai báo các cột này là số nguyên, nên giá trị chữ thành trống. Kiểm tra tĩnh bằng pandas không thấy vì với pandas đó vẫn là giá trị hợp lệ.
- Lần đầu nối nhầm vào một dịch vụ Analysis Services khác có sẵn trên máy (cơ sở dữ liệu `SSAS_Accident`). Chỉ có truy vấn đọc được gửi và đều bị từ chối; lệnh làm mới chưa chạy ở đó. Script sau đó chỉ nối tới engine là tiến trình con của Power BI Desktop.

**Kết quả**
- CI: 5 commit hôm nay (`3d375bd`, `6ffc2d2`, `fdfc0f9`, `01eb3bd`, `0925fc3`) đều thành công.
- Power BI Desktop sau khi làm mới: 4.172 dòng snapshot, 2 ngày crawl, 2.344 dòng `dim_product`, 8.175 review, 5 cảnh báo, 4.748 ngày. 10 quan hệ sẵn sàng, không measure nào lỗi.
- Measure (ngày 20261215): doanh thu ước tính 82.455.188.154; số lượng bán 203.250; điểm trung bình 4,4869; 2.172 SKU; số review trung bình 19,24. Khớp view SQL và số tính bằng pandas.
- Không cộng dồn: tổng không lọc là 165,33 tỷ, measure trả 82,46 tỷ; chọn ngày 16/11 thì trả 82,88 tỷ.
- Quan hệ qua `product_sk`: 4.172/4.172 snapshot và 8.175/8.175 review nối được với `dim_product`; 172 sản phẩm có hai phiên bản.
- Trang cảnh báo: 5 dòng giảm giá thật.
- Toàn bộ test: 66 đạt.

**Còn lại / phát sinh**
- Chưa xem từng trang, từng biểu đồ (bố cục, định dạng); mới kiểm ở tầng mô hình.
- Báo cáo đang mở trong Power BI Desktop với dữ liệu đã làm mới nhưng chưa lưu. Lưu thì `cache.abf` thay đổi.
- Gốc của vấn đề nằm ở Silver: sản phẩm thiếu ngành hàng phụ có khóa là chuỗi rỗng thay vì `unknown`. DWH vẫn nạp được vì khóa rỗng có trong `dim_subcategory`, nhưng nên chuẩn hóa ở Silver.
- 115 sản phẩm không có người bán là các sản phẩm của ngày 15/12; chưa kiểm tra có phải đều là sản phẩm đã rời danh sách hay không.
- Các thay đổi của mục này chưa commit.

## 2026-12-15 · Dọn lỗi nhỏ và chuẩn bị diễn tập dữ liệu hỏng

**Đã làm**
- Silver: khóa hãng, người bán, ngành hàng phụ bị thiếu hoặc rỗng đều thành `unknown`; tên ngành hàng phụ rỗng thành "Chưa phân loại".
- Dữ liệu đang có: chuyển 115 dòng khóa rỗng ở `silver/products`, `gold/dim_product` (kèm tính lại `row_hash`), `gold/fact_product_snapshot` và 1 dòng ở `gold/dim_subcategory`. Bản sao lưu: `data/_backups/lakehouse_before_unknown_key_20261215`.
- Crawl review: đổi `sort=score|desc` thành `sort=id|desc` (mới nhất trước).
- `LAKEHOUSE_DIR` đặt được bằng biến môi trường, để chạy job trên một bản sao.
- DAG `tiki_quality_gate_drill` và `dags/gate_drill_data.py`: chép Silver sang `/tmp/tiki_gate_drill`, thêm 5 sản phẩm trùng có điểm 9,9, rồi chạy đúng lệnh cổng chất lượng và hàm thông báo của DAG thật. Task Gold đứng sau cổng phải không được chạy.
- Bỏ `TIKI_API_BASE_URL` khỏi `.env.example`; sửa dòng Telegram đã cũ trong README.

**Vì sao**
- Không chuyển dữ liệu cũ thì lần crawl sau sẽ thấy khóa đổi từ rỗng sang `unknown` và tạo 115 phiên bản SCD2 giả.
- Thứ tự `score` xếp theo độ hữu ích, không phải theo số sao. Với giới hạn 20 review mỗi sản phẩm, ngày nào cũng gặp lại review cũ và sót review mới. Đã thử cả hai kiểu trên một sản phẩm: `id|desc` trả đúng thứ tự ngày giảm dần.

**Kết quả**
- Sau khi chuyển: 0 khóa rỗng, 0 hash lệch giữa Silver và `dim_product`. Chạy lại Silver → Gold → DWH SQLite → dashboard: `dim_product` vẫn 2.344 dòng, 2.172 SKU, 203.250 lượt bán, 82.455.188.154 VND.
- Toàn bộ test: 70 đạt (4 test mới).

**Còn lại / phát sinh**
- DAG diễn tập chưa chạy: Docker Desktop đang tắt.
- PostgreSQL còn khóa rỗng cũ cho tới lần ETL tới (bước nạp xây lại toàn bộ).
- Review đã thu trước hôm nay vẫn theo thứ tự hữu ích, nên tỷ lệ khiếu nại hiện tại không đại diện cho review mới nhất.
- API review báo tổng 858 cho sản phẩm được thử, trong khi `review_count` là 74; chưa rõ vì sao.

## 2026-12-16 · Giai đoạn 3 · Diễn tập dữ liệu hỏng và lần crawl thật đầu tiên trong Airflow

**Đã làm**
- Chạy DAG `tiki_quality_gate_drill` trong Airflow.
- Chạy crawl ngày 16/12 và ETL trong Airflow.
- `docker-compose.yml`: PostgreSQL và Kafka thêm `restart: unless-stopped`; Airflow thêm `BASE_URL` cổng 8085.
- `dags/alerting.py`: ghi đúng số lần thử đã hỏng.

**Vì sao**
- Lượt 09:00 không chạy vì Docker tắt. Khi mở lại, chỉ Airflow tự lên; không có cơ sở dữ liệu thì nó không làm được gì.
- Tin Telegram thật cho thấy link log trỏ cổng 8080 (cổng trong container) và ghi "Try: 2" cho lần chạy đầu: Airflow 2.8 trả về số của lần thử kế tiếp khi task đã dừng.

**Kết quả**
- Diễn tập: cổng hỏng đúng 2 luật (5 khóa trùng, 5 điểm ngoài khoảng), Gold ở trạng thái `upstream_failed`, checksum lakehouse thật trước và sau giống nhau, người dùng đã nhận tin Telegram.
- Crawl: 2.381 request, 0 lỗi, 0 bị chặn; 2.241 sản phẩm, 578 review mới. Airflow tự tạo lượt này (chạy bù) lúc 14:51 sau khi các container được bật bằng tay.
- ETL: 12/12 task. DWH: 6.413 snapshot, 2.500 dòng `dim_product` (2.241 hiện hành), 8.753 review, 0 khóa rỗng.
- Thay đổi giá 15/12 → 16/12: 82 sự kiện, 14 cảnh báo giảm từ 30%.

**Còn lại / phát sinh**
- **Cảnh báo giá sai:** 72 sản phẩm mất người bán trong một ngày. Tiki khi đó trả về một mức giá khác và số đã bán bằng 0. 61/82 sự kiện thuộc sản phẩm không còn người bán, gồm 7/14 cảnh báo; thêm 1 cảnh báo so với mức giá của ngày chưa có người bán. Chỉ còn 6 cảnh báo có người bán ở cả hai ngày. Chưa sửa.
- **Doanh thu ước tính tăng từ 82,46 lên 97,15 tỷ không phải tăng trưởng:** 69 sản phẩm mới vào danh sách mang theo 19,18 tỷ (riêng sản phẩm 4701559 là 12,42 tỷ), còn 2.172 sản phẩm có ở cả hai ngày giảm 4,49 tỷ, chủ yếu do mất người bán. Không so doanh thu giữa các ngày khi danh sách sản phẩm thay đổi.
- Lượt này có người bật container, nên chưa tính vào 7 ngày tự chạy.

## 2026-12-16 · Giai đoạn 4 (bổ sung) · Không tính thay đổi giá khi sản phẩm không có người bán

**Đã làm**
- `detect_price_changes.py`: chỉ so sản phẩm có người bán ở cả hai ngày crawl; thống kê thêm `products_compared`.
- `vw_price_changes`: bỏ qua ngày không có người bán, so với ngày gần nhất có người bán.
- Dọn dữ liệu cũ: lọc lại hai file sự kiện, xóa 8 cảnh báo sai khỏi `gold/price_alerts`, xuất lại và nạp lại PostgreSQL, SQLite, file dashboard. Bản sao lưu: `data/_backups/alerts_before_seller_rule_20261216`.

**Vì sao**
Khi mất người bán, Tiki vẫn hiện một mức giá, thường khác giá cũ, nhưng không ai mua được. So với mức đó tạo ra cảnh báo giảm giá không có thật.

**Kết quả**
- 16/11 → 15/12: 268 còn 217 thay đổi (125 giảm), vẫn 5 cảnh báo.
- 15/12 → 16/12: 82 còn 19 thay đổi (14 giảm), 14 còn 6 cảnh báo. Cả 6 là lõi lọc Karofi của cùng một người bán.
- DWH: 11 cảnh báo. Toàn bộ test: 72 đạt.

**Còn lại / phát sinh**
- Con số 268 và 82 ở các mục trước là theo quy tắc cũ.
- Topic Kafka vẫn giữ các sự kiện cũ. Checkpoint đã đi qua chúng; nếu xóa checkpoint và đọc lại từ đầu thì 8 cảnh báo sai sẽ quay lại.

## 2026-12-17 · Giai đoạn 3 · Ngày tự chạy thứ nhất

**Đã làm**
- Kiểm tra lượt crawl theo lịch và ETL của ngày 17/12, đối chiếu dữ liệu trong PostgreSQL.

**Kết quả**
- Không có thao tác tay nào vào container hay DAG. Các container lên khoảng 11:21, Airflow chạy bù lượt 09:00 lúc 11:22, xong toàn bộ lúc 11:51.
- Crawl: 2.354 request, 0 lỗi, 0 bị chặn; 2.259 sản phẩm, 222 review mới.
- ETL: 12/12 task, cổng chất lượng đạt. DWH: 8.672 snapshot, 2.534 dòng `dim_product` (2.259 hiện hành), 8.975 review.
- Giá 16/12 → 17/12: 117 thay đổi trên 2.050 sản phẩm so được, 114 tăng và 3 giảm, 0 cảnh báo mới. Các lần tăng dồn theo từng cửa hàng và trước đó đều đang giảm giá, khớp với việc cửa hàng kết thúc khuyến mãi.

**Còn lại / phát sinh**
- Lượt chạy trễ hơn 2 giờ vì lúc 09:00 container chưa chạy (máy ngủ hoặc Docker chưa mở, chưa xác định). Tính là ngày 1/7 vì dữ liệu vẫn đúng ngày và không cần can thiệp.
- Doanh thu ước tính tăng 13,87 tỷ lên 111,02 tỷ, trong đó 13,36 tỷ do 18 sản phẩm mới vào danh sách. Sản phẩm đã vào danh sách thì được theo dõi tiếp, nên tổng này chỉ có xu hướng phình ra; chưa có chỉ số so sánh trên cùng một nhóm sản phẩm.

## 2026-12-18 · Giai đoạn 3 · Ngày tự chạy thứ hai

**Đã làm**
- Kiểm tra lượt crawl theo lịch và ETL của ngày 18/12, đối chiếu dữ liệu trong PostgreSQL.

**Kết quả**
- Không có thao tác tay nào vào container hay DAG. Các container lên khoảng 17:19, Airflow chạy bù ngay, xong toàn bộ lúc 17:48.
- Crawl: 2.373 request, 0 lỗi, 0 bị chặn; 2.280 sản phẩm, 194 review mới.
- ETL: 12/12 task, cổng chất lượng đạt. DWH: 10.952 snapshot, 2.592 dòng `dim_product` (2.280 hiện hành), 9.169 review.
- Giá 17/12 → 18/12: 51 thay đổi trên 2.067 sản phẩm so được (7 giảm), 0 cảnh báo mới; DWH vẫn 11 cảnh báo.

**Còn lại / phát sinh**
- Lượt chạy trễ hơn 8 giờ so với 09:00, vì máy hoặc Docker mở muộn. Giờ crawl lệch nhau giữa các ngày (14:51, 11:22, 17:19), nên "thay đổi trong một ngày" thực ra là trong 21 đến 30 giờ.
- Doanh thu ước tính tăng 5,51 tỷ lên 116,53 tỷ: 1,85 tỷ từ 21 sản phẩm mới; 2,44 tỷ từ 2.224 sản phẩm giữ nguyên người bán mà tổng số đã bán chỉ tăng 31. Lý do: chỉ số này là giá hiện tại nhân số đã bán từ trước tới nay, nên tăng giá làm nó tăng dù không bán thêm.

## 2026-12-19 · Giai đoạn 3 · Ngày tự chạy thứ ba

**Đã làm**
- Kiểm tra lượt crawl theo lịch và ETL của ngày 19/12, đối chiếu dữ liệu trong PostgreSQL.
- Đặt `credential.https://github.com.username=TrungPham233` cho repo (git config cục bộ), để push không hỏi chọn tài khoản. Từ hôm nay, lượt crawl hằng ngày thành công thì tự commit và push, theo yêu cầu của người dùng.

**Kết quả**
- Không có thao tác tay nào vào container hay DAG. Các container lên khoảng 17:32, Airflow chạy bù ngay, xong toàn bộ lúc 18:00.
- Crawl: 2.359 request, 0 lỗi, 0 bị chặn; 2.282 sản phẩm, 55 review mới.
- ETL: 12/12 task. DWH: 13.234 snapshot, 2.601 dòng `dim_product` (2.282 hiện hành), 9.224 review.
- Giá 18/12 → 19/12: 19 thay đổi trên 2.111 sản phẩm so được (14 giảm), 5 cảnh báo mới giảm 36% đến 49%, đều do Tiki Trading bán. DWH có 16 cảnh báo.

**Còn lại / phát sinh**
- Doanh thu ước tính giảm 2,29 tỷ còn 114,24 tỷ: 5 sản phẩm mất người bán làm mất 1,52 tỷ; 2.274 sản phẩm giữ nguyên người bán giảm 0,94 tỷ dù bán thêm 389 đơn vị, do giá giảm.

## 2026-12-21 · Giai đoạn 3 · Ngày chạy thứ tư, sau một ngày hở

**Đã làm**
- Kiểm tra lượt crawl theo lịch và ETL của ngày 21/12, đối chiếu dữ liệu trong PostgreSQL.

**Kết quả**
- Không có thao tác tay nào vào container hay DAG. Các container lên khoảng 11:40, Airflow chạy bù ngay, xong toàn bộ lúc 12:10.
- Crawl: 2.362 request, 0 lỗi, 0 bị chặn; 2.286 sản phẩm, 31 review mới.
- ETL: 12/12 task. DWH: 15.520 snapshot, 2.619 dòng `dim_product` (2.286 hiện hành), 9.255 review.
- Giá 19/12 → 21/12 (hai ngày): 29 thay đổi trên 2.104 sản phẩm so được (6 giảm), 1 cảnh báo mới: máy xay thịt BlueStone CHB-5151 giảm 53,3% (Tiki Trading). DWH có 17 cảnh báo.

**Còn lại / phát sinh**
- **Thiếu ngày 20/12:** Docker Desktop không được mở trong ngày đó. Hệ thống không hỏng, nhưng giá của ngày này không lấy lại được. Airflow không tạo lại lượt đã lỡ (`catchup=False`), chỉ chạy lượt mới nhất.
- Người dùng quyết định đếm tiếp: hôm nay là ngày chạy thứ 4. Tiêu chí "7 ngày liên tiếp" ban đầu vì thế không đạt theo nghĩa chặt; ghi là 7 ngày tự chạy có một ngày hở.
- 2.269 sản phẩm giữ nguyên người bán chỉ tăng tổng cộng 4 đơn vị đã bán trong hai ngày (ngày 19/12 là 389). Chưa rõ vì sao số này dao động mạnh như vậy.

## 2026-12-23 · Giai đoạn 3 · Ngày chạy thứ năm, sau ngày hở thứ hai

**Đã làm**
- Kiểm tra lượt crawl theo lịch và ETL của ngày 23/12, đối chiếu dữ liệu trong PostgreSQL.

**Kết quả**
- Không có thao tác tay nào vào container hay DAG. Các container lên khoảng 11:18, Airflow chạy bù ngay, xong toàn bộ lúc 11:48.
- Crawl: 2.423 request, 0 lỗi, 0 bị chặn; 2.312 sản phẩm, 283 review mới.
- ETL: 12/12 task. DWH: 17.832 snapshot, 2.752 dòng `dim_product` (2.312 hiện hành, không trùng), 9.538 review.
- Giá 21/12 → 23/12 (hai ngày): 42 thay đổi trên 2.085 sản phẩm so được (27 giảm), 7 cảnh báo mới giảm 37% đến 52%, 6 trong số đó do Tiki Trading bán. DWH có 24 cảnh báo.
- `dim_product` thêm 107 phiên bản cho sản phẩm đã có, nhiều hơn các ngày trước: 89 đổi giá niêm yết, 44 đổi người bán, 30 đổi ngành hàng phụ (một sản phẩm có thể đổi nhiều thứ).

**Còn lại / phát sinh**
- **Thiếu ngày 22/12:** không có lượt chạy nào trong ngày đó, giá của ngày này không lấy lại được. Đây là ngày hở thứ hai sau 20/12; tiếp tục đếm theo ngày chạy như người dùng đã quyết định.
- Doanh thu ước tính tăng 13,21 tỷ lên 127,40 tỷ, chủ yếu không phải do bán thêm: 14 sản phẩm đổi người bán cộng 7,74 tỷ (số đã bán hiển thị nhảy 13.448), 26 sản phẩm mới cộng 7,44 tỷ, 24 sản phẩm mất người bán trừ 3,18 tỷ. 2.242 sản phẩm giữ nguyên người bán chỉ cộng 1,17 tỷ.
- Số đã bán do Tiki hiển thị gắn với người bán hiện tại, nên đổi người bán làm nó nhảy bậc.

## 2026-12-24 · Giai đoạn 3 · Ngày chạy thứ sáu

**Đã làm**
- Kiểm tra lượt crawl theo lịch và ETL của ngày 24/12, đối chiếu dữ liệu trong PostgreSQL.
- Kiểm tra xem bao nhiêu cảnh báo giảm giá trùng với việc sản phẩm đổi người bán.

**Kết quả**
- Không có thao tác tay nào vào container hay DAG. Các container lên khoảng 19:41, Airflow chạy bù ngay, xong toàn bộ lúc 20:10.
- Crawl: 2.398 request, 0 lỗi, 0 bị chặn; 2.318 sản phẩm, 55 review mới.
- ETL: 12/12 task. DWH: 20.150 snapshot, 2.798 dòng `dim_product` (2.318 hiện hành, không trùng), 9.593 review.
- Giá 23/12 → 24/12: 133 thay đổi trên 2.108 sản phẩm so được, 112 giảm. Phần lớn giảm vài phần trăm và dồn theo cửa hàng (Điện Máy Vymart 24, Tiki Trading 16, DAMAS 16, SMARTWATCH 15).
- 3 cảnh báo mới, đều là hàng Elmich do Tiki Trading bán, giảm 33% đến 40%. DWH có 27 cảnh báo.

**Còn lại / phát sinh**
- **5/27 cảnh báo là so giá của hai người bán khác nhau** (2 của ngày 15/12, 3 của ngày 23/12). Ví dụ máy vắt cam Philips HR2738: AM MART 999.000 → Tiki Trading 610.000, hôm sau quay lại AM MART 999.000. Người mua đúng là thấy giá hạ, nhưng không cửa hàng nào giảm giá. Chưa sửa, cần quyết định nên bỏ hay gắn nhãn riêng.
- Doanh thu ước tính giảm 4,67 tỷ còn 122,73 tỷ: 4 sản phẩm đổi người bán trừ 6,90 tỷ, riêng Philips HR2738 có số đã bán hiển thị từ 13.493 xuống 134.

## 2026-12-24 · Giai đoạn 4 (bổ sung) · Nhãn riêng cho cảnh báo do đổi người bán

**Đã làm**
- Sự kiện giá có thêm `seller_changed` và `previous_seller_name` (so theo mã người bán).
- Stream gắn `alert_type = SELLER_CHANGE` khi giá giảm từ 30% vì người bán khác tiếp quản trang sản phẩm; `STEEP_PRICE_DROP` giờ chỉ còn nghĩa là chính cửa hàng đó giảm giá.
- `vw_price_changes` có thêm cột `seller_changed`.
- Gắn nhãn lại 5 cảnh báo cũ và các file sự kiện, nạp lại PostgreSQL, SQLite, file dashboard. Bản sao lưu: `data/_backups/alerts_before_seller_label_20261224`.

**Vì sao**
Người mua đúng là thấy giá thấp hơn nên không bỏ cảnh báo, nhưng tính nó là khuyến mãi của cửa hàng thì sai. Người dùng chọn gắn nhãn riêng.

**Kết quả**
- 27 cảnh báo: 22 `STEEP_PRICE_DROP`, 5 `SELLER_CHANGE`, giống nhau ở PostgreSQL, SQLite và file dashboard.
- 644 thay đổi giá trong view, 48 là do đổi người bán.
- Toàn bộ test: 73 đạt.

**Còn lại / phát sinh**
- Đã chạy lại stream Kafka trong container với checkpoint cũ: không lỗi. Chưa có sự kiện mới nào mang nhãn đi qua Kafka; lượt ngày 25/12 sẽ là lần đầu.
- Sự kiện cũ trong Kafka không có cờ này; nếu xóa checkpoint và đọc lại từ đầu thì 5 cảnh báo sẽ mang nhãn cũ.
- Cột `alert_type` đã có trong mô hình Power BI nhưng chưa biểu đồ nào dùng; trang cảnh báo chưa hiện nhãn.

## 2026-12-26 · Giai đoạn 3 · Ngày chạy thứ bảy, kết thúc theo dõi

**Đã làm**
- Kiểm tra lượt crawl theo lịch và ETL của ngày 26/12, đối chiếu dữ liệu trong PostgreSQL.
- Tổng kết đợt theo dõi và cập nhật trạng thái giai đoạn 3.

**Kết quả**
- Không có thao tác tay nào vào container hay DAG. Các container lên khoảng 11:23, Airflow chạy bù ngay, xong toàn bộ lúc 11:52.
- Crawl: 2.405 request, 0 lỗi, 0 bị chặn; 2.321 sản phẩm, 21 review mới.
- ETL: 12/12 task. DWH: 22.471 snapshot, 2.823 dòng `dim_product` (2.321 hiện hành, không trùng), 9.614 review.
- Giá 24/12 → 26/12 (hai ngày): 112 thay đổi trên 2.107 sản phẩm so được (73 giảm), 4 cảnh báo mới giảm 31% đến 40%. DWH có 31 cảnh báo: 26 giảm giá, 5 đổi người bán.
- Doanh thu ước tính 122,39 tỷ, giảm 0,35 tỷ.

**Tổng kết đợt theo dõi (17/12 đến 26/12)**
- 7 lượt tự chạy, cả 7 thành công ngay lần đầu: 16.674 request không lỗi, không bị chặn; ETL 7 lần 12/12 task.
- Thiếu 3 ngày trong 10 ngày (20, 22, 25/12), đều vì hệ thống không được bật. Không lượt nào chạy đúng 09:00; giờ bắt đầu từ 11:18 đến 19:41.
- Kết luận: phần mềm chạy ổn định, điểm yếu là máy cá nhân không luôn bật.

**Còn lại / phát sinh**
- Tiêu chí "7 ngày liên tiếp" không đạt theo nghĩa chặt; người dùng chấp nhận 7 lượt không liên tiếp.
- Cờ `seller_changed` đã đi qua Kafka trong 112 sự kiện (2 sự kiện mang giá trị đúng), nhưng cả 2 giảm dưới 30% nên chưa có cảnh báo `SELLER_CHANGE` nào do stream tự tạo từ dữ liệu thật; quy tắc này mới được kiểm bằng test.
- Power BI đọc thẳng PostgreSQL vẫn chưa làm (không thuộc tiêu chí).

## 2026-12-26 · Giai đoạn 2 và 4 (bổ sung) · Tính lại BQ1–BQ6, chốt README

**Đã làm**
- Tính lại BQ1–BQ6 trên dữ liệu ngày 26/12, cập nhật README, `insights_and_recommendations.md` và báo cáo dữ liệu thô.
- Thêm so sánh cùng nhóm sản phẩm và chỉ số giá; câu truy vấn lưu ở `data_warehouse/sql/insight_queries.sql`.

**Vì sao**
Thị phần Lock&Lock thô tăng từ 23,7% lên 35,3% trong 11 ngày. Nếu ghi thẳng con số này thì người đọc sẽ hiểu nhầm là thị trường đổi.

**Kết quả**
- Phần tăng đến từ 149 sản phẩm mới vào danh sách crawl, mang theo số bán tích lũy (44,6 tỷ). Trên 1.926 sản phẩm giữ nguyên người bán: Lock&Lock 26,9% → 27,0%, 5 hãng đầu 73,9% → 74,3%.
- Giá gần như đứng yên: chỉ số 100,6 (15/12 = 100) trên 1.913 sản phẩm.
- Bỏ kết luận cũ "giảm trên 50% không lợi hơn": nhóm này chỉ còn 26 sản phẩm, không đủ để kết luận.
- BQ4 không còn tính nhóm "không rõ danh mục": 69/177 ô trống.

**Còn lại / phát sinh**
- Thị phần hiện tại vẫn phụ thuộc giới hạn 2.000 sản phẩm; muốn chắc hơn thì phải crawl cả danh mục.
- Chưa xem lại các trang Power BI bằng mắt.
- Test: 73 đạt. Lần chạy đầu, một trong hai nhóm test Spark chạy song song bị treo (JVM thoát, pytest chờ mãi); chạy lại riêng thì đạt trong 51 giây. Chưa rõ nguyên nhân; nên chạy các test Spark lần lượt.

## 2026-12-26 · Giai đoạn 4 (bổ sung) · Xem 7 trang Power BI bằng mắt và sửa lỗi

**Đã làm**
- Mở báo cáo, Refresh, xem từng trang; sửa `generate_pbip_dashboards.py` và các file báo cáo.
- Trang 4 và 6: hai bảng không bao giờ tải xong vì dùng cột giá thô cạnh cột của nhiều dimension; thay bằng measure `Current Price`. Thêm bộ lọc đúng theo thiết kế (`Is Quality Risk`, `Is Star`, `Strategy`).
- Trang 3: biểu đồ gian hàng chính hãng dùng `is_official_seller`, cờ này luôn sai trong dữ liệu crawl; thay bằng Tiki Trading so với người bán khác.
- Trang 1: cảnh báo mới nhất lên đầu, có `alert_type`. Trang 2: bộ lọc giá hiện lựa chọn. Trang 3: xếp hạng theo doanh thu. Trang 5: bảng khoảng trống liệt kê đúng các ô trống.

**Vì sao**
Trước đây chỉ kiểm bằng truy vấn: số tổng đúng nên không thấy các bảng trống.

**Kết quả**
- Sau Refresh, khớp PostgreSQL: 84 sản phẩm rủi ro, 4 nhóm chiến lược (166 Promote, 209 Nurture, 16 Audit, 68 Delist, 1.862 chưa đủ đánh giá), Tiki Trading 80,1%. Hai bảng bị treo giờ tải dưới 1 giây.
- Thêm 3 test: visual chỉ dùng trường có thật, bảng không trộn cột fact thô với nhiều dimension, bảng hành động có lọc và sắp xếp. Toàn bộ test: 76 đạt.

**Còn lại / phát sinh**
- Ngưỡng "bán nhiều" là 100 sản phẩm, do mình chọn; cần người dùng xác nhận.
- Muốn có cờ chính hãng đúng thì phải tìm trường khác trong API của Tiki.
- Bộ lọc giá ở trang 2 chỉ tác động biểu đồ phân tán.
