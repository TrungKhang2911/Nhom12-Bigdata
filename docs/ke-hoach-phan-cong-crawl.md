# Kế hoạch phân công crawl dữ liệu cho 5 thành viên

Ngày lập: 01/12/2026. Căn cứ: README và mã nguồn nhánh `crawl-data`, commit `92d11c96`.

Đây là kế hoạch triển khai. Các file cấu hình và lệnh bên dưới chưa được tạo/chạy hàng loạt; chưa nạp dữ liệu lên database. Đã thử các trang mẫu bằng adapter hiện có để xác minh nguồn. Môi trường thử dùng Python 3.11 với `requests==2.31.0`, `google-play-scraper==1.2.4`; khi triển khai dùng Python 3.10 theo README.

## 1. Phạm vi và mục tiêu

Yêu cầu của nhóm:

- Thu thập nhiều sản phẩm, ưu tiên Facebook, TikTok, Shopee, MoMo, kết hợp sách, thiết bị điện tử và gia dụng.
- Giữ Facebook Google Play làm đối tượng kiểm thử tải lớn.
- Ưu tiên review có văn bản và đa dạng mức đánh giá, phục vụ NLP.
- Chia cho 5 thành viên và sử dụng chương trình crawl sẵn có.
- Database cloud dùng chung có giới hạn 512 MB.

Đề xuất triển khai: 7 sản phẩm/ứng dụng, 8 job, 3 nền tảng; mục tiêu ban đầu **14.350 review**. Dùng `country="vn"`, chỉ Google Play đặt `language="vi"`. Các chỉ tiêu, mốc tải và ngưỡng dự phòng 400 MB là đề xuất, không phải yêu cầu cứng của nhóm.

Số lượng mục tiêu là review có ID phân biệt, bao gồm cả review chỉ chấm sao; không đồng nghĩa số văn bản hợp lệ cho NLP. Không ép cân bằng nhãn, tự đổi quốc gia hoặc tạo dữ liệu để bù thiếu hụt.

## 2. Phân công

| Thành viên | Sản phẩm và đường dẫn | Nguồn | App ID / Product ID | Mục tiêu ban đầu | Trách nhiệm và lý do lựa chọn |
|---|---|---|---|---:|---|
| TV1 | [Facebook](https://play.google.com/store/apps/details?id=com.facebook.katana&hl=vi&gl=VN) | Google Play | `com.facebook.katana` | 3.000 | Nguồn lớn, mẫu đủ mức 1–5 sao; phụ trách tăng tải và ghi thời gian, số mới/trùng/lỗi. |
| TV2 | [TikTok](https://play.google.com/store/apps/details?id=com.ss.android.ugc.trill&hl=vi&gl=VN) | Google Play | `com.ss.android.ugc.trill` | 3.000 | Bổ sung miền video/giải trí; kiểm tra chất lượng văn bản và phân bố sao. |
| TV3 | [Shopee](https://play.google.com/store/apps/details?id=com.shopee.vn&hl=vi&gl=VN) | Google Play | `com.shopee.vn` | 3.000 | Mẫu nhiều văn bản dài; bổ sung trải nghiệm mua sắm và sử dụng ứng dụng. Đây là review ứng dụng, không phải review hàng hóa trên shopee.vn. |
| TV4 | [MoMo](https://play.google.com/store/apps/details?id=com.mservice.momotransfer&hl=vi&gl=VN) | Google Play | `com.mservice.momotransfer` | 3.000 | Bổ sung lĩnh vực tài chính/thanh toán; đối chiếu cùng ứng dụng giữa hai nguồn. |
| TV4 | [MoMo](https://apps.apple.com/vn/app/momo-tr%E1%BB%A3-th%E1%BB%A7-t%C3%A0i-ch%C3%ADnh-v%E1%BB%9Bi-ai/id918751511) | App Store | `918751511` | 50 | Bổ sung nguồn Apple; chỉ tiêu theo khả năng đã quan sát, chưa cam kết 500 review. |
| TV5 | [Đắc Nhân Tâm](https://tiki.vn/sach-dac-nhan-tam-bia-mem-tai-ban-p111285062.html?spid=112170322) | Tiki | `111285062` | 1.000 | Bổ sung sách; thống kê riêng review có chữ/chỉ chấm sao. |
| TV5 | [Chuột HXSJ M103](https://tiki.vn/chuot-khong-day-sac-dien-hxsj-m103-hang-chinh-hang-p56859344.html?spid=56859348) | Tiki | `56859344` | 1.000 | Bổ sung điện tử; tỷ lệ có chữ trong mẫu cao hơn sách. |
| TV5 | [Bình Elmich EL-8013OL](https://tiki.vn/binh-giu-nhiet-inox-304-elmich-el-8013ol-dung-tich-480ml-p120552065.html) | Tiki | `120552065` | 300 | Bổ sung gia dụng; mục tiêu phù hợp nguồn hiện có 348 review. TV5 tổng hợp dung lượng chung. |
| **Tổng** | **7 sản phẩm/ứng dụng, 8 job** | **3 nền tảng** | | **14.350** | |

Mức 3.000/app nằm ở đầu trên khoảng 1.000–3.000 README khuyến nghị, đủ nhiều trang để quan sát chất lượng và hiệu năng. TV5 có ít review hơn nhưng phụ trách ba sản phẩm và tổng hợp dung lượng; TV4 có thêm nhiệm vụ đối chiếu nguồn; TV1 phụ trách đợt tải lớn.

## 3. Bằng chứng kiểm tra nguồn

Số lượng dưới đây là kết quả truy vấn khi lập kế hoạch, có thể thay đổi. Google Play trả riêng trường `reviews` và `ratings`; không coi các số này là lượng review tiếng Việt chắc chắn lấy được. App Store trả tổng lượt đánh giá, không phải tổng review văn bản truy cập được qua RSS.

| Nguồn/sản phẩm | Số lượng nguồn trả về | Kết quả mẫu |
|---|---|---|
| Facebook Google Play | `reviews`: 1.333.480; `ratings`: 187.966.956 | 199/199 có nội dung; 142 từ 5 từ trở lên; đủ 1–5 sao. Thử thêm hai trang liên tiếp: 398 ID phân biệt, không trùng. |
| TikTok Google Play | `reviews`: 1.590.456; `ratings`: 24.099.898 | 199/199 có nội dung; 136 từ 5 từ trở lên; đủ 1–5 sao. |
| Shopee Google Play | `reviews`: 842.640; `ratings`: 2.463.057 | 199/199 có nội dung; 193 từ 5 từ trở lên; đủ 1–5 sao. |
| MoMo Google Play | `reviews`: 226.134; `ratings`: 704.220 | 199/199 có nội dung; 195 từ 5 từ trở lên; đủ 1–5 sao. |
| MoMo App Store | 392.449 lượt đánh giá | Trang 1: 50 review có chữ, 18 từ 5 từ trở lên. Trang 2 rỗng; chưa xác định tổng review văn bản có thể lấy. |
| Đắc Nhân Tâm | API `paging.total`: 1.336; metadata sản phẩm: 208 | Mẫu 56 review đầu/giữa/cuối: 17 có chữ, 13 từ 5 từ trở lên; chỉ thấy 4–5 sao. |
| Chuột HXSJ M103 | API `paging.total`: 1.307; metadata: 1.245 | Mẫu 47: 19 có chữ, 13 từ 5 từ trở lên; có 1, 4, 5 sao. |
| Bình Elmich | API `paging.total` và metadata: 348 | Mẫu 48: 19 có chữ, 15 từ 5 từ trở lên; có 1, 3, 4, 5 sao. |

“Có chữ” chỉ nghĩa là nội dung không rỗng. Mốc 5 từ là chỉ báo độ dài tham khảo, không phải điều kiện lọc mới hay kết quả kiểm định NLP. Các mẫu không đại diện thống kê cho toàn bộ nguồn.

- Tiki dùng tổng của endpoint review mà crawler đang đọc; vẫn cần kiểm tra số ID phân biệt thực thu. Dữ liệu Tiki lệch mạnh về 5 sao; các ứng dụng đóng góp phần lớn văn bản có mức đánh giá đa dạng.
- TikTok `com.zhiliaoapp.musically` cũng crawl được nhưng mẫu chỉ có 104/199 review từ 5 từ, thấp hơn package đã chọn (136/199).
- Shopee App Store `959841449`: hai trang đầu đã thử đều rỗng. TikTok App Store `1235601864`: trang đầu đã thử rỗng. Chưa giao chỉ tiêu chính, không kết luận toàn bộ RSS hết dữ liệu.
- Nhà Giả Kim `52789367` là dự phòng: API báo 7.206 review, mẫu 46 có 12 review có chữ và 43 review 5 sao. Không ưu tiên hơn Đắc Nhân Tâm trong đợt này.

## 4. Cấu hình và lệnh crawl

Chuẩn bị Python 3.10, `.venv` và thư viện theo [README](../README.md). Dùng `src.ingestion.collect` để có checkpoint, file giao nhận và báo cáo thiếu hụt. Mỗi người dùng config/output riêng; không chạy hai collector vào cùng thư mục checkpoint.

Các file cấu hình dưới đây là nội dung đề xuất để tạo khi triển khai; việc lập tài liệu này không tạo các file đó.

### TV1 — `config/crawl_jobs.tv1.json`

```json
{
  "delay": 1.0,
  "attempts": 3,
  "timeout": 45,
  "max_batches": 1000,
  "jobs": [
    {"source":"google_play","app_id":"com.facebook.katana","country":"vn","language":"vi","limit":3000}
  ]
}
```

```powershell
.\.venv\Scripts\python.exe -m src.ingestion.collect --config config/crawl_jobs.tv1.json --output-dir data/raw/tv1
```

### TV2 — `config/crawl_jobs.tv2.json`

```json
{
  "delay": 1.0,
  "attempts": 3,
  "timeout": 45,
  "max_batches": 1000,
  "jobs": [
    {"source":"google_play","app_id":"com.ss.android.ugc.trill","country":"vn","language":"vi","limit":3000}
  ]
}
```

```powershell
.\.venv\Scripts\python.exe -m src.ingestion.collect --config config/crawl_jobs.tv2.json --output-dir data/raw/tv2
```

### TV3 — `config/crawl_jobs.tv3.json`

```json
{
  "delay": 1.0,
  "attempts": 3,
  "timeout": 45,
  "max_batches": 1000,
  "jobs": [
    {"source":"google_play","app_id":"com.shopee.vn","country":"vn","language":"vi","limit":3000}
  ]
}
```

```powershell
.\.venv\Scripts\python.exe -m src.ingestion.collect --config config/crawl_jobs.tv3.json --output-dir data/raw/tv3
```

### TV4 — `config/crawl_jobs.tv4.json`

```json
{
  "delay": 1.0,
  "attempts": 3,
  "timeout": 45,
  "max_batches": 1000,
  "jobs": [
    {"source":"google_play","app_id":"com.mservice.momotransfer","country":"vn","language":"vi","limit":3000},
    {"source":"app_store","app_id":"918751511","country":"vn","limit":50}
  ]
}
```

```powershell
.\.venv\Scripts\python.exe -m src.ingestion.collect --config config/crawl_jobs.tv4.json --output-dir data/raw/tv4
```

### TV5 — `config/crawl_jobs.tv5.json`

```json
{
  "delay": 1.0,
  "attempts": 3,
  "timeout": 45,
  "max_batches": 1000,
  "jobs": [
    {"source":"tiki","app_id":"111285062","country":"vn","limit":1000},
    {"source":"tiki","app_id":"56859344","country":"vn","limit":1000},
    {"source":"tiki","app_id":"120552065","country":"vn","limit":300}
  ]
}
```

```powershell
.\.venv\Scripts\python.exe -m src.ingestion.collect --config config/crawl_jobs.tv5.json --output-dir data/raw/tv5
```

Với Tiki, `app_id` là Product ID sau `-p`, không dùng `spid`. Giữ nguyên output khi chạy tiếp. Tăng `limit` rồi chạy lại cùng lệnh để collector dùng checkpoint và lấy thêm; nếu con trỏ hết hạn, dùng `--restart-cursors` theo hướng dẫn tại [docs/crawlers.md](crawlers.md).

Đầu ra mỗi người gồm `checkpoint.sqlite3`, các file JSON/JSONL/CSV theo nguồn và `report.json`. Khi bàn giao, ghi rõ số thực thu, ID phân biệt, số thiếu, lỗi và tỷ lệ nội dung không rỗng. Không báo đạt chỉ tiêu chỉ dựa trên số lượng cấu hình.

## 5. Nạp cloud và kiểm thử NLP

Collector chỉ ghi local. Sau khi kiểm tra ngân sách dung lượng, dùng importer sẵn có. Ví dụ TV4:

```powershell
.\.venv\Scripts\python.exe -m src.ingestion.import_to_mongo --input-dir data/raw/tv4 --sources google_play app_store --batch-size 200
```

TV1–TV3 dùng nguồn `google_play`; TV5 dùng `tiki`, thay đường dẫn theo người tương ứng.

**Importer không tự chạy NLP, không tự dừng theo quota và không giới hạn tổng số dòng nạp.** `--batch-size 200` chỉ đổi kích thước từng lô. Cần dự toán toàn bộ file trước khi nạp.

Để kiểm thử toàn luồng crawl → MongoDB → NLP → thống kê, dùng giao diện sẵn có:

```powershell
.\.venv\Scripts\streamlit.exe run src/ui/app.py
```

Nhập URL/ID trong bảng, chọn số lượng theo mốc, lô 200, delay 1 giây và bật NLP. UI không có checkpoint như collector; chạy mốc lớn hơn sẽ đọc lại các review đầu và có thể xử lý NLP lại. MongoDB chống trùng raw theo nguồn + quốc gia + sản phẩm + ID review, nhưng không loại trùng theo nội dung.

Không coi import raw từ CLI là kết quả kiểm thử toàn pipeline có NLP. Nếu dùng UI sau khi đã import cùng tập dữ liệu, cần tách số review mới với số được xử lý lại trong báo cáo.

## 6. Các mốc tăng tải Facebook

Các mốc là **tổng review Facebook**, không phải số cộng thêm. Tổng toàn nhóm giả định các job khác đạt đủ chỉ tiêu (11.350 review ngoài Facebook).

| Tổng Facebook | Tổng toàn nhóm | Mục đích |
|---:|---:|---|
| 200 | Chưa yêu cầu hoàn thành cả nhóm | Đo thử toàn pipeline và dung lượng |
| 3.000 | 14.350 | Hoàn thành bộ dữ liệu đa dạng ban đầu |
| 5.000 | 16.350 | Kiểm tra tăng số lô, thời gian, chạy tiếp |
| 10.000 | 21.350 | Quan sát ghi database, NLP và mở thống kê |
| 20.000 | 31.350 | Mốc tải lớn chính, có điều kiện theo dung lượng |
| 30.000 | 41.350 | Chỉ tăng nếu còn ngân sách |
| 50.000 | 61.350 | Mốc mở rộng; chưa cam kết nạp cloud |

TV1 tăng `limit` trong config rồi chạy lại cùng lệnh/output để thử collector. Nếu thử toàn pipeline trên UI, đặt số lượng theo cùng mốc nhưng ghi rõ hành vi đọc lại dữ liệu cũ.

Ở mỗi mốc, ghi:

- Số ID phân biệt, số mới, số trùng, thiếu hụt và lỗi.
- Thời gian crawl hoặc thời gian toàn pipeline; không gọi tốc độ toàn pipeline là tốc độ MongoDB.
- Dung lượng cluster trước–sau, thời gian mở thống kê, CPU/RAM máy xử lý.
- Tỷ lệ có chữ, phân bố sao, `quality_status` và cảm xúc nếu đã chạy NLP.

Mã hiện tại đọc mới nhất, chưa có cấu hình lấy cân bằng từng mức sao. Đủ 1–5 sao trong mẫu không bảo đảm tỷ lệ cân bằng trong bộ dữ liệu cuối.

## 7. Kiểm soát giới hạn 512 MB

Atlas tính quota bằng BSON chưa nén cộng index trên toàn cluster. UI hiện dùng `storageSize + indexSize` và kiểm tra sau khi ghi từng lô; con số còn lại trên UI không bảo đảm tránh đầy quota. Metadata sản phẩm đã được rút gọn khi lưu MongoDB, nên dung lượng JSON/CSV local không thể dùng trực tiếp để dự toán cloud.

Quy trình đề xuất:

1. Đo dung lượng hiện có của cluster, gọi là `D0`, qua lệnh đọc `db.runCommand({atlasSize: 1})` trong mongosh/Compass.
2. Nạp thử tối đa 200 review/job; riêng MoMo Apple 50. Các review thử nằm trong chỉ tiêu, không cộng thêm.
3. Hoàn tất NLP nếu đích cuối cần NLP, rồi đo mức tăng/review theo từng nguồn, tính raw, processed, index và dữ liệu phụ trợ.
4. Dự toán `D0 + tổng(số review mới từng nguồn × dung lượng tăng/review)`. Chỉ nạp mốc tiếp theo khi dự toán dưới **400 MB**.
5. Phối hợp lịch ghi trong đợt đo và tăng tải lớn để tránh nhiều người cùng sử dụng phần dung lượng đã dự toán. Có thể crawl local đồng thời với output riêng.

400 MB là ngưỡng tạm dừng đánh giá lại được đề xuất, để lại khoảng 112 MB dự phòng; không phải hạn mức mới của nhóm. Chưa đọc database hiện tại nên chưa thể cam kết số lượng tối đa vừa cloud.

Ví dụ giả định **8 KiB/review cho toàn bộ chi phí lưu trữ**, chưa phải số đo:

| Số review toàn nhóm | Dung lượng tăng, chưa cộng `D0` |
|---:|---:|
| 14.350 | Khoảng 112 MiB |
| 31.350 | Khoảng 245 MiB |
| 61.350 | Khoảng 479 MiB |

Mốc Facebook 20.000 cần được xác nhận bằng số đo. Mốc 50.000 có thể giữ local; chỉ nạp cloud khi dự toán chứng minh đủ chỗ. Dừng tăng tải nếu vượt ngân sách, nguồn hết dữ liệu, lỗi lặp lại hoặc hiệu năng suy giảm rõ rệt. Nếu hết ngân sách trước khi hệ thống suy giảm, báo cáo “đã chạy ổn đến N review trong giới hạn 512 MB”, không kết luận đã tìm được tải tối đa.

Tài liệu đối chiếu:

- [README dự án](../README.md)
- [Hướng dẫn crawler](crawlers.md)
- [Adapter phân trang](../src/ingestion/source_pages.py)
- [Collector và kiểm tra cấu hình](../src/ingestion/collect.py)
- [Pipeline UI](../src/ingestion/url_pipeline.py)
- [Importer MongoDB](../src/ingestion/import_to_mongo.py)
- [Giới hạn Atlas Free](https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/)
- [Lệnh atlasSize](https://www.mongodb.com/docs/atlas/free-tier-commands/)
