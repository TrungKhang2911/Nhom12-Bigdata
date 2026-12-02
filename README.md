# Hướng dẫn Crawl Dữ liệu Đa Nền Tảng

Công cụ thu thập đánh giá người dùng từ **Tiki**, **Google Play** và **App Store** theo cơ chế **Hàng đợi (Queue)**, lưu cục bộ thành **đúng 1 file Parquet chuẩn hóa duy nhất cho mỗi nền tảng** (`tiki.parquet`, `google_play.parquet`, `app_store.parquet`), sẵn sàng để đưa lên **HDFS / PySpark / NLP / MongoDB** của dự án.

---

## 1. Tính năng chính

- **Hàng đợi Crawl (Queue) bền vững**: thêm từng URL vào hàng đợi, chạy tuần tự; link nào xong tự động rời khỏi hàng đợi sang mục **✅ Đã crawl** (có nút đưa lại vào hàng đợi để crawl tiếp).
- **1 file duy nhất cho mỗi nền tảng**: mỗi lần crawl đều tự gộp vào file `<nền_tảng>.parquet` hiện có, không sinh nhiều file lẻ.
- **Chống trùng lặp tuyệt đối**: dùng khóa chính `record_id` (`SHA-256` của `[source_domain, country, item_id, source_review_id]`).
- **Checkpoint 2 chế độ**:
  - **⏩ Resume**: tiếp tục cào phần **comment cũ hơn** từ đúng `page` / `continuation_token` đã dừng trước đó.
  - **⚡ Cập nhật mới nhất (Early-Stop)**: quét từ trang 1 để lấy **comment mới phát sinh**, tự dừng khi gặp *N* trang liên tiếp trùng 100% và **giữ nguyên điểm dừng phần lịch sử cũ**.
- **Tự động sắp xếp lại sau mỗi lần cập nhật**: toàn bộ dữ liệu (kể cả dữ liệu mới thêm sau) luôn được sắp xếp chuẩn theo **`(item_id ASC, review_time DESC, record_id ASC)`**.
- **File thống kê riêng (`catalog_summary.json`)**: lưu sẵn số sản phẩm, dung lượng file và số lượng comment từng sản phẩm để hiển thị tức thì trên giao diện.

---

## 2. Cài đặt môi trường (PowerShell — làm 1 lần đầu)

Yêu cầu **Python 3.10**.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install requests==2.31.0 google-play-scraper==1.2.4 pandas==2.2.1 pyarrow>=14.0.0 streamlit==1.32.2
```

---

## 3. Hướng dẫn sử dụng Giao diện Crawl (Streamlit)

Khởi chạy giao diện:
```powershell
.\.venv\Scripts\streamlit.exe run src/ui/app.py
```
Trình duyệt sẽ mở tại `http://localhost:8501`.

### Tab 1 — `🚀 Hàng đợi Crawl`
1. **Chọn nền tảng**: `Tiki`, `Google Play` hoặc `App Store`.
2. **Thêm link vào hàng đợi**: dán 1 URL sản phẩm/ứng dụng (hoặc ID) rồi bấm **➕ Thêm vào hàng đợi** (lặp lại cho các link khác):
   - **Tiki**: `https://tiki.vn/sach-nha-gia-kim-p52789367.html` (hoặc `52789367`)
   - **Google Play**: `https://play.google.com/store/apps/details?id=com.facebook.katana&hl=vi&gl=VN` (hoặc `com.facebook.katana`)
   - **App Store**: `https://apps.apple.com/vn/app/facebook/id284882215` (hoặc `284882215`)
3. **Chọn chế độ Checkpoint**:
   - **⏩ Resume** để cào tiếp phần comment cũ hơn chưa crawl.
   - **⚡ Cập nhật mới nhất (Early-Stop)** để hút comment mới phát sinh (mặc định tự dừng sau `2` trang trùng liên tiếp).
4. **Chọn điều kiện dừng cho mỗi link**: theo **số lượng bình luận**, theo **dung lượng (MB)**, hoặc **♾️ Không giới hạn**.
5. Điều chỉnh **độ trễ giữa các trang** (khuyên dùng `0.5 – 1.0` giây để tránh bị chặn IP) rồi bấm **🚀 Chạy hàng đợi**.
6. Link crawl xong tự động chuyển xuống mục **✅ Các link đã crawl** kèm kết quả (`+mới | trùng`). Khi muốn crawl tiếp/cập nhật thêm cho link đó, bấm **🔁 Crawl lại**.

### Tab 2 — `📂 Quản lý File & Thống kê`
- Hiển thị tức thì thông tin đọc từ `data/crawled/catalog_summary.json`: tổng số comment, tổng sản phẩm/app, dung lượng từng file `.parquet`, **bảng số lượng comment chi tiết từng sản phẩm**, bảng **Checkpoint** và xem trước dữ liệu đã sắp xếp.

---

## 4. Cấu trúc thư mục đầu ra (`data/crawled/`)

```text
data/crawled/
├── tiki.parquet               # File dữ liệu chuẩn hóa duy nhất của Tiki
├── google_play.parquet        # File dữ liệu chuẩn hóa duy nhất của Google Play
├── app_store.parquet          # File dữ liệu chuẩn hóa duy nhất của App Store
├── catalog_summary.json       # File thống kê riêng (số sản phẩm, dung lượng, số comment/sản phẩm)
└── .state/
    └── checkpoint.sqlite3     # Trạng thái nội bộ: hàng đợi, checkpoint cursor & chống trùng
```

> **Lưu ý khi chia nhóm & gộp dữ liệu**: Nên phân công mỗi thành viên phụ trách **1 nền tảng** (`tiki.parquet`, `google_play.parquet`, `app_store.parquet`). Khi đưa lên **HDFS / Spark / MongoDB**, chỉ cần gom 3 file `.parquet` (không cần copy thư mục `.state/`) vào chung 1 thư mục là Spark đọc gộp tự động.

---

## 5. Cấu trúc dữ liệu chung (Unified Schema — 17 cột)

Cả 3 file `.parquet` đều có chung đúng **17 cột** sau, khớp sẵn để tách sang các collection `sources`, `entities`, `reviews` của MongoDB và chạy NLP:

| Nhóm | Tên cột | Ý nghĩa |
| :--- | :--- | :--- |
| **Định danh & Nguồn** | `record_id` | Khóa duy nhất (`SHA-256` của `[source_domain, country, item_id, source_review_id]`) |
| | `entity_key` | Khóa đối tượng (`SHA-256` của `[source_domain, country, item_id]`) |
| | `source_domain` | Nguồn dữ liệu (`tiki`, `google_play`, `app_store`) |
| | `domain_type` | Phân loại (`e-commerce`, `mobile_app`) |
| | `country`, `language` | Thị trường (VD: `vn`) và ngôn ngữ (VD: `vi`) |
| **Đối tượng** | `item_id`, `item_name` | Mã sản phẩm/app và tên hiển thị |
| | `category`, `brand_or_developer` | Ngành hàng/thể loại và thương hiệu/nhà phát triển |
| **Đánh giá** | `source_review_id` | Mã bình luận gốc trên nền tảng |
| | `user_name` | Tên người đánh giá |
| | `rating` | Điểm sao (`0.0 – 5.0`) |
| | `review_time` | Thời gian đánh giá (ISO-8601 UTC) |
| | `helpful_votes` | Số lượt thích / hữu ích |
| | `raw_text` | Nội dung bình luận nguyên gốc |
| | `collected_at` | Thời điểm thu thập (ISO-8601 UTC) |

---

## 6. Lưu ý & Giới hạn từng nền tảng

- **Thứ tự crawl của cả 3 API**: **Mới nhất → Cũ nhất**.
- **Tiki**: API công khai (20 review/trang), hỗ trợ tải đến hết `last_page`, resume theo số trang (`page`).
- **Google Play**: Không giới hạn cứng, resume theo `continuation_token`; nên đặt giới hạn hợp lý (VD: `1.000 – 3.000` review/app) với các app rất lớn.
- **App Store**: Apple RSS công khai giới hạn tối đa **~500 review / ứng dụng** (10 trang).
- **Shopee**: Chưa hỗ trợ do bị chặn anti-bot (HTTP 403), xem chi tiết tại [docs/crawlers.md](docs/crawlers.md).

---

## 7. Chạy kiểm thử (không gọi API thật)

```powershell
.\.venv\Scripts\python.exe -m unittest tests/test_platform_crawler.py tests/test_tiki.py tests/test_collection.py -v
```
