# 📓 Nhật ký dự án

> Ghi lại **đã làm gì, vì sao, kết quả ra sao** theo thời gian, để đọc lại là nắm được dự án đang ở đâu.
> Kế hoạch phía trước nằm ở [roadmap.md](roadmap.md); file này chỉ ghi việc đã xảy ra.

## Đang ở đâu (cập nhật mỗi lần thêm mục)

| | |
|:---|:---|
| Cập nhật lần cuối | 2026-12-15 |
| Giai đoạn hiện tại | Chuẩn bị bắt đầu giai đoạn 1 (crawl hằng ngày) |
| Dữ liệu đang có | 1 ngày crawl: 2.000 sản phẩm, 7.772 review |
| Lần chạy pipeline gần nhất | 2026-11-16, 12/12 kiểm tra chất lượng đạt, 80 giây |
| Việc kế tiếp | Sửa crawler ghi file theo ngày và lấy lại toàn bộ sản phẩm mỗi ngày |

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
