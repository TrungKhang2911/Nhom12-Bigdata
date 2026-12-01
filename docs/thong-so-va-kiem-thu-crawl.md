# Nguồn dữ liệu, chỉ tiêu và kiểm thử tải

Phân công công việc: [Kế hoạch nhóm](ke-hoach-phan-cong-crawl.md). Cập nhật: 01/12/2026. Thực hiện trên giao diện có sẵn theo [README](../README.md): **crawl → MongoDB dùng chung → NLP → thống kê**. Không cần tạo JSON cấu hình hay chạy lệnh import riêng.

## 1. Danh sách nguồn và thông số mục tiêu

| Người | Sản phẩm / đường dẫn | Chọn nền tảng | ID nhập trên giao diện | Số lượng tối đa đề xuất |
|---|---|---|---|---:|
| TV1 | [Facebook](https://play.google.com/store/apps/details?id=com.facebook.katana&hl=vi&gl=VN) | Google Play | `com.facebook.katana` | 3.000 |
| TV2 | [TikTok](https://play.google.com/store/apps/details?id=com.ss.android.ugc.trill&hl=vi&gl=VN) | Google Play | `com.ss.android.ugc.trill` | 3.000 |
| TV3 | [Shopee](https://play.google.com/store/apps/details?id=com.shopee.vn&hl=vi&gl=VN) | Google Play | `com.shopee.vn` | 3.000 |
| TV4 | [MoMo](https://play.google.com/store/apps/details?id=com.mservice.momotransfer&hl=vi&gl=VN) | Google Play | `com.mservice.momotransfer` | 3.000 |
| TV4 | [MoMo iOS](https://apps.apple.com/vn/app/momo-tr%E1%BB%A3-th%E1%BB%A7-t%C3%A0i-ch%C3%ADnh-v%E1%BB%9Bi-ai/id918751511) | App Store | `918751511` | 50 |
| TV5 | [Sách Đắc Nhân Tâm](https://tiki.vn/sach-dac-nhan-tam-bia-mem-tai-ban-p111285062.html?spid=112170322) | Tiki | `111285062` | 1.000 |
| TV5 | [Chuột HXSJ M103](https://tiki.vn/chuot-khong-day-sac-dien-hxsj-m103-hang-chinh-hang-p56859344.html?spid=56859348) | Tiki | `56859344` | 1.000 |
| TV5 | [Bình giữ nhiệt Elmich](https://tiki.vn/binh-giu-nhiet-inox-304-elmich-el-8013ol-dung-tich-480ml-p120552065.html) | Tiki | `120552065` | 300 |
| **Tổng ban đầu** | **7 sản phẩm/ứng dụng, 3 nền tảng** | | | **14.350** |

**Căn cứ chọn:** Bốn ứng dụng Google Play đều đã thử lấy được review có chữ và đủ mức 1–5 sao; Shopee và MoMo có nhiều bình luận dài trong mẫu. Mức 3.000/app theo khoảng khuyến nghị của README. Shopee ở đây là đánh giá ứng dụng, không phải hàng hóa trên shopee.vn.

Tiki bổ sung sách, điện tử và gia dụng; API review lúc kiểm tra lần lượt báo 1.336, 1.307 và 348 review. Chỉ khoảng 30–40% mẫu có chữ, phần lớn chấm 5 sao. MoMo iOS giao 50 vì trang đầu trả 50 review, trang thứ hai rỗng. Các nguồn đã được thử qua adapter; chưa xác minh toàn luồng UI với database chung.

Các số trong bảng là mục tiêu đề xuất, tính cả review chỉ chấm sao. Ô “Số lượng tối đa” giới hạn số review đọc trong lần chạy, không bảo đảm thêm mới đủ số đó vào database. Ghi nhận số thực tế nếu nguồn trả thiếu.

## 2. Tăng tải Facebook và kiểm soát 512 MB

TV1 phụ trách tăng tải Facebook; TV5 tổng hợp dung lượng chung. Đo dung lượng trước và sau đợt crawl theo phân công để dự toán các mốc tăng tải tiếp theo.

| Số lượng tối đa nhập cho Facebook | Tổng nhóm dự kiến nếu đủ ID phân biệt | Hành động |
|---:|---:|---|
| 3.000 | 14.350 | Hoàn thành đợt đầu |
| 5.000 | 16.350 | Đo thời gian và dung lượng sau khi tăng |
| 10.000 | 21.350 | Kiểm tra tốc độ xử lý và mở thống kê |
| 20.000 | 31.350 | Mốc tải lớn chính, chỉ chạy nếu còn dung lượng |
| 30.000 → 50.000 | 41.350 → 61.350 | Tùy chọn, chỉ tăng khi số đo cho phép |

Streamlit chưa có checkpoint; mỗi mốc chạy lại từ đầu, không phải lượng thêm mới. MongoDB chống trùng ID nhưng NLP có thể xử lý lại. Theo dõi thời gian, số thêm mới, lỗi và dung lượng trước–sau; thời gian này gồm cả crawl, NLP và ghi database.

**Không dựa riêng vào số “CSDL còn lại” trên UI:** mã hiện tính `storageSize + indexSize`, còn Atlas giới hạn dữ liệu chưa nén cộng index của cả cluster. Trước khi tăng tải, đối chiếu dung lượng thực của cluster trên Atlas. Chốt tự dừng của UI kiểm tra sau mỗi lô nên không bảo đảm tuyệt đối tránh đầy quota.

Đề xuất tạm dừng tăng tải khi dung lượng thực đạt **400 MB** để còn dự phòng; đây là ngưỡng đề xuất, không phải hạn mức mới. Dùng mức tăng dung lượng/review đã đo để dự toán mốc tiếp theo và phối hợp lịch ghi giữa các thành viên. Chưa đo database nên không cam kết 20.000–50.000 review Facebook chắc chắn vừa 512 MB. Nếu hết ngân sách trước khi có lỗi hiệu năng, báo cáo mức đã thử thành công, không coi đó là tải tối đa của hệ thống.

## 3. Trạng thái và kết quả bàn giao

TV1 đã có **3.000 review Facebook phân biệt ở local**, thu bằng CLI; chưa nạp cloud hoặc chạy NLP. Các file đó không tự xuất hiện trong database khi mở Streamlit. Kế hoạch này dùng UI cho đợt nạp và kiểm thử chung.

Mỗi người bàn giao một dòng tổng hợp: **sản phẩm – mã đợt chạy – số đã crawl – số thêm mới – số đã NLP – thời gian – dung lượng trước/sau – lỗi hoặc thiếu hụt**. Phân biệt review có chữ với review chỉ chấm sao khi nhận xét dữ liệu NLP.

Tham chiếu: [README](../README.md), [giao diện](../src/ui/app.py), [pipeline](../src/ingestion/url_pipeline.py), [giới hạn Atlas](https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/), [atlasSize](https://www.mongodb.com/docs/atlas/free-tier-commands/).
