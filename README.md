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

## 8. Google Play: crawl nhieu app tren may Windows

Lenh duoi day dung schema 17 cot va checkpoint cua nhom. Lay tron tung trang
truoc khi chuyen app de khong bo sot phan cuoi trang khi resume.

```powershell
# Chay nen toi da 8 gio; 135 app ung vien ban dau, tim them toi da 250 app.
.\start_google_play_crawl.ps1 -Hours 8 -MaxApps 250

# Theo doi tien do (Ctrl+C chi dong lenh xem log).
Get-Content .\data\crawled\google_play_crawl.log -Tail 20 -Wait

# Dung an toan sau trang hien tai. Chay lai lenh start de tiep tuc.
.\stop_google_play_crawl.ps1
```

Khong chay dong thoi crawler UI va lenh nay tren cung thu muc dau ra.
May can con bat va ket noi Internet; sleep/tat may lam dung viec crawl.
135/250 la so app ung vien, khong phai cam ket so app lay duoc review.
App khong kha dung, loi va nguon tra het duoc ghi trong `data/crawled/google_play_run.json`.
Cac moc theo tung app: 199, 995, 4.975, 19.900 review phan biet; co the vuot moc
nho do luon luu het trang. Tu dung khi het 8 gio, het cac moc hoac con duoi 5 GB dia.
Ngon ngu/khu vuc yeu cau la vi/vn, khong phai ket qua nhan dien ngon ngu tung review.

File ban giao: `data/crawled/google_play.parquet`.
Bao cao thong ke: `data/crawled/catalog_summary.json`.
Giu `data/crawled/.state/` de resume; khong can dua checkpoint len Kaggle.
Cac file du lieu nam trong thu muc da duoc gitignore.
Script start uu tien Python 3.11 da co tai `../.venv311/Scripts/python.exe`,
neu khong co thi dung `.venv/Scripts/python.exe` cua repo nay.

### Chay den khi Parquet dat it nhat 1 GiB

```powershell
.\start_google_play_crawl.ps1 -Hours 0 -TargetGB 1 -MaxApps 250 -SyncEvery 25000
```

`Hours 0` trong che do nay bo gioi han thoi gian. Chi tieu review/app tu tang
qua cac moc ban dau cho den khi file `google_play.parquet` dat 1.073.741.824 byte.
Tu dong dong bo sau moi 25.000 review moi trong mot app va khi ket thuc app.
Co the dung an toan bang `stop_google_play_crawl.ps1`; checkpoint van duoc giu.
Trang thai `size_target_reached` moi xac nhan da du kich thuoc file thuc te.
Neu cac nguon tra het/loi truoc moc nay, bao cao ghi ro chua dat muc tieu.

### Che do tang toc Google Play

```powershell
.\start_google_play_crawl.ps1 -Hours 0 -TargetGB 1 -MaxApps 250 -SyncEvery 25000 -Fast -Delay 0.5 -Targets 19900
```

`Fast` tai su dung worker rieng cho moi app thay vi tao process moi tren tung trang.
Moi request van co timeout; worker loi timeout duoc huy va tao lai khi retry.
Do tre 0,5 giay, van 199 review/trang, checkpoint tung trang va giu nguyen schema.
`Targets 19900` bo cac moc nho da hoan thanh; cac vong sau tu tang khi chua dat 1 GiB.
Cac app loi metadata ma chua luu du lieu khong lam ghi lai toan bo file Parquet.

### Tai song song 3 app (tu 05/12)

```powershell
.\start_google_play_crawl.ps1 -Hours 0 -TargetGB 1 -MaxApps 250 -SyncEvery 100000 -Fast -Delay 0.5 -Targets 79600 -Workers 3
```

Moi app co worker tai rieng; viec ghi checkpoint va xuat Parquet dung chung mot khoa,
khong cho phep xoa staging trong khi app khac dang ghi. Checkpoint van luu tron tung
trang. Parquet dong bo khi tong staging dat 100.000 review moi, ket thuc vong, hoac
dung an toan; khong nhat thiet cap nhat sau tung app nhu che do tuan tu.
Dung bang `stop_google_play_crawl.ps1`; job cho cac trang dang tai xong roi dong bo file.
`Workers 1` quay ve che do tuan tu. Dau ra van 1 file Parquet voi 17 cot va chong trung ID.


### Ưu tiên đa dạng app, không giới hạn tổng review/app (06/12)

Chế độ mới tìm app bằng nhiều nhóm từ khóa trong khi 3 worker tải review.
App chưa có dữ liệu được lấy trang đầu trước; các lượt tiếp theo tải tiếp từ
checkpoint. PagesPerTurn chỉ là số trang trong một lượt luân phiên, không phải
trần review/app. Dữ liệu cũ tiếp tục được giữ trong cùng Parquet và checkpoint.

    # Máy Sơn: chạy tối đa 8 giờ, không đặt trần số app ứng viên.
    .\start_google_play_diverse.ps1 -Hours 8 -Worker son

    # Máy teammate: cùng mã nguồn và cùng assignments.json, dữ liệu lưu trên máy riêng.
    .\start_google_play_diverse.ps1 -Hours 8 -Worker teammate

    # Theo dõi và dừng an toàn như trước.
    Get-Content .\data\crawled\google_play_crawl.log -Tail 20 -Wait
    .\stop_google_play_crawl.ps1

Cấu hình phân công: data/handoff/google-play-diverse-2026-12-06/assignments.json.
250 app cũ giữ cho Sơn, 30 app đã giao giữ cho teammate. App mới được giao bằng
SHA-256 của app_id, chia theo số người trong cùng cấu hình; hai máy không cần
liên lạc trực tiếp. Giữ nguyên cấu hình và dùng đúng Worker khi resume.
Không chạy crawler UI, runner cũ và runner mới đồng thời trên cùng thư mục.

Tìm kiếm có checkpoint riêng google_play_diverse_state.json; từ khóa thành công
không bị lặp lại khi khởi động lại, từ khóa lỗi có thể thử lại vào lần chạy sau.
Bộ từ khóa hữu hạn không bảo đảm tìm được toàn bộ Google Play; có thể bổ sung bằng
python -m src.ingestion.google_play_diverse --queries-file ...
MaxApps 0 bỏ trần ứng viên; Hours 0 chạy đến khi dừng hoặc nguồn đã hết.
Tham số review vẫn là country=vn, language=vi, không đổi thị trường để tăng số.

Gói gửi teammate mới: data/handoff/google-play-diverse-2026-12-06.zip.
Gộp Parquet bằng unionByName và dropDuplicates(["record_id"]); không ghi đè
file của nhau hoặc gộp checkpoint giữa hai máy.

Runner diverse now requests Windows to stay awake while it runs; the screen may turn off normally. Use -Hours 0 for no time limit. Keep AC power connected and the laptop lid open. Stopping the runner releases its keep-awake request.


### Khôi phục khi crawler thoát do lỗi

Runner diverse hiện được tiến trình giám sát quản lý mặc định. Nếu crawler
thoát bất thường, tiến trình giám sát thử chạy lại sau 10 giây và tăng khoảng
chờ khi lỗi lặp lại (tối đa 5 phút). Dữ liệu tiếp tục từ checkpoint hiện có.
Yêu cầu chống ngủ được giữ cả trong khoảng chờ khởi động lại.

    .\start_google_play_diverse.ps1 -Hours 0 -Worker son

STOP chủ động, nguồn đã hết, dung lượng đĩa còn dưới 5 GB hoặc hết ngân sách giờ
vẫn được tôn trọng. Xung đột writer/cấu hình không được tự động bỏ qua.
Chế độ này không tự chạy lại sau khi Windows khởi động lại.

Theo dõi thêm data/crawled/google_play_supervisor.json và
data/crawled/google_play_supervisor.log. Lỗi khóa file tạm thời của Windows
được thử lại khi công bố JSON/Parquet; JSON cũ được giữ đến khi thay thế thành công.
Dùng -NoWatchdog chỉ khi cần chạy runner trực tiếp để chẩn đoán.
