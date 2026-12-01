# Phân công crawl dữ liệu

Cả nhóm sử dụng giao diện **Streamlit có sẵn**, cùng database cloud 512 MB.

## Công việc hiện tại

Trước khi crawl theo bảng:

- **Người phụ trách database của nhóm:** chuẩn bị kết nối, quyền truy cập và khởi tạo database nếu chưa có.
- **Mỗi thành viên:** cài môi trường theo README, cấu hình `.env` trỏ đến database chung và mở Streamlit. Khi kết nối thành công, chạy theo chỉ tiêu bên dưới.

| Thành viên | Công việc |
|---|---|
| TV1 | Crawl Facebook trên Google Play, mục tiêu 3.000 review. |
| TV2 | Crawl TikTok trên Google Play, mục tiêu 3.000 review. |
| TV3 | Crawl đánh giá ứng dụng Shopee trên Google Play, mục tiêu 3.000 review. |
| TV4 | Crawl MoMo: 3.000 review Google Play và 50 review App Store. |
| TV5 | Crawl Tiki: Đắc Nhân Tâm 1.000, chuột HXSJ M103 1.000, bình giữ nhiệt Elmich 300 review. |

Mỗi người báo số thực thu, kết quả NLP và lỗi/thiếu hụt.

URL/ID sản phẩm, chỉ tiêu và mốc kiểm thử nằm trong [tài liệu chi tiết](thong-so-va-kiem-thu-crawl.md).
