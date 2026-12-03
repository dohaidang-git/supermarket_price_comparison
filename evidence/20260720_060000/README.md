# Bằng chứng chạy pipeline so sánh giá ngày 20/07/2026

Run `20260720_060000` xử lý dữ liệu từ 5 nhà bán lẻ. Để xem **lần chạy có hoàn thành không**, đọc manifest. Để xem **crawler đã làm gì** và **thu được dữ liệu như thế nào**, mở cặp log và mẫu của từng nguồn dưới đây.

## 1. Đọc kết quả toàn pipeline

Trong [pipeline_manifest.json](pipeline_manifest.json), kiểm tra các trường cùng nhau:

| Câu hỏi | Trường cần đọc | Kết quả của run này |
|---|---|---|
| Đúng lần chạy không? | `run_id`, `run_date` | `20260720_060000`, ngày `2026-07-20` |
| Có nguồn nào bị bỏ sót không? | `retailers_requested`, `retailers_completed`, `retailers_missing` | Cả 5 nguồn được yêu cầu đều hoàn thành; danh sách thiếu rỗng. |
| Có bước nào báo lỗi không? | `status`, `failures`, `failure_details` | `success`, 0 lỗi, không có chi tiết lỗi. |
| Pipeline ghi kết quả theo định dạng nào? | `spark_output_format`, `hudi_dimensions_materialized`, `hudi_facts_materialized` | Định dạng `hudi`; pipeline báo đã ghi cả bảng chiều và bảng sự kiện. |

Các đường dẫn `warehouse/…` trong manifest trỏ đến đầu ra tại môi trường chạy, không phải file đính kèm trong thư mục này. Manifest không tự chứng minh dữ liệu đã đồng bộ lên MinIO.

## 2. Đọc log crawl theo nguồn

| Nhà bán lẻ | Log crawl | Dữ liệu mẫu | Cách đọc log |
|---|---|---|---|
| Bách Hóa Xanh | [Log](bachhoaxanh/crawler_stdout_excerpt.log) | [10 dòng mẫu](bachhoaxanh/products_sample.jsonl) | Theo khung giờ khuyến mãi. Phân biệt số mục đã tải, số mục trích từ trang và số bản ghi JSON hợp lệ. |
| GO! | [Log](go/crawler_stdout_excerpt.log) | [10 dòng mẫu](go/products_sample.jsonl) | Dòng đầu ghi nhận 54 danh mục; các dòng tiếp theo báo số sản phẩm khuyến mãi theo danh mục, không phải tổng toàn trang. |
| Lotte Mart | [Log](lottemart/crawler_stdout_excerpt.log) | [10 dòng mẫu](lottemart/products_sample.jsonl) | “Trang 1/16: 100 sản phẩm” là kết quả của trang đầu, không phải 100 sản phẩm cho toàn bộ run. |
| MM Mega Market | [Log](mmvietnam/crawler_stdout_excerpt.log) | [10 dòng mẫu](mmvietnam/products_sample.jsonl) | “Trang 1/36: 18 sản phẩm” cũng là kết quả theo trang. |
| WinMart | [Log sự kiện](winmart_scraper_events.jsonl) | [10 dòng mẫu](winmart_products_sample.jsonl) | Đọc theo thứ tự dòng: `timestamp` là thời điểm, `event` là việc crawler ghi nhận. Sự kiện đầu tiên là `pipeline_start`. |

Bốn file `crawler_stdout_excerpt.log` chỉ trích **5 dòng đầu** từ stdout của từng crawler. Không thấy dòng kết thúc trong đoạn trích không có nghĩa là crawler thất bại. Log WinMart có **395 sự kiện**, không phải 395 sản phẩm.

## 3. Đọc dữ liệu mẫu

Mỗi dòng JSONL là một bản ghi độc lập. Mỗi nguồn có **10 dòng đầu lấy từ đầu ra raw**, chỉ giữ một số trường: tổng cộng 50 dòng để xem cấu trúc và giá trị thật, không phải toàn bộ danh mục hay mẫu đại diện để tính giá trung bình.

- `product_name_raw` là tên từ nguồn; `source_product_id` là mã của nguồn, có thể là `null`. Không dùng mã này để kết luận hai retailer bán cùng một sản phẩm.
- `store_code` cho biết ngữ cảnh cửa hàng. Chẳng hạn, `online_default` trong mẫu Bách Hóa Xanh không xác nhận một chi nhánh vật lý cụ thể.
- `current_price` là giá ghi nhận, `listed_price` là giá niêm yết khi có, `currency` là đơn vị tiền. Ví dụ, dòng đầu của GO! ghi **Ba chỉ bò Argentina 300g - 23115** với giá **79.000 VND**, so với giá niêm yết **99.000 VND**.
- Bốn nguồn dùng `observed_at`; mẫu WinMart dùng `crawl_timestamp`. Khi đối chiếu thời điểm, chú ý độ lệch múi giờ (`+00:00` hoặc `+07:00`). Mẫu WinMart không xuất trường `listed_price`, nên không thể tính mức giảm chỉ từ mẫu đó.
