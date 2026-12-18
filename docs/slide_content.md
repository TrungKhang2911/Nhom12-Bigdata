# NỘI DUNG SLIDE THUYẾT TRÌNH — NHÓM 12 BIG DATA (IT4931)

> **Hệ thống:** **ReviewPulse** — Thu thập, Lưu trữ Phân tán, Phân tích Cảm xúc & Khai phá Dữ liệu Đánh giá Đa nền tảng  
> **Quy mô:** **18 slides** (5 phần tuyến tính, chuẩn văn phong học thuật — không trùng lặp, thời lượng ~15–18 phút)  
> **Ghi chú:** Mục *[Gợi ý hình ảnh]* chỉ dẫn sơ đồ hoặc ảnh chụp màn hình nên bố trí trên từng slide.

---

## SLIDE 1 — TRANG BÌA
- **Trường:** Đại học Bách khoa Hà Nội — Trường Công nghệ Thông tin và Truyền thông (SoICT)
- **Học phần:** IT4931 — Lưu trữ và Xử lý Dữ liệu lớn
- **Tên đề tài:** **REVIEWPULSE** — *Hệ thống Big Data Phân tích Cảm xúc Tiếng Việt, Khai phá Dữ liệu & Đánh giá Độ tin cậy Ứng dụng / Sản phẩm*
- **Nhóm thực hiện:** Nhóm 12 *(Điền danh sách thành viên + MSSV)*
- **Giảng viên hướng dẫn:** TS. Nguyễn Thị Trang

---

## SLIDE 2 — MỤC LỤC
1. **Phần 1:** Đặt vấn đề & Quy mô Dữ liệu *(Slides 3–4)*
2. **Phần 2:** Kiến trúc Lambda & Triển khai Phân tán *(Slides 5–9)*
3. **Phần 3:** Phân tích Cảm xúc (NLP) & Khai phá Dữ liệu *(Slides 10–13)*
4. **Phần 4:** Thực nghiệm & Đánh giá Hệ thống *(Slides 14–16)*
5. **Phần 5:** Sản phẩm, Hướng Phát triển & Kết luận *(Slides 17–18)*

---

# PHẦN 1: ĐẶT VẤN ĐỀ & QUY MÔ DỮ LIỆU

## SLIDE 3 — BÀI TOÁN THỰC TẾ & MỤC TIÊU HỆ THỐNG
### Đặt vấn đề
- **Sai lệch từ điểm sao trung bình:** Nhiều ứng dụng/sản phẩm có điểm đánh giá cao nhưng nội dung phản hồi thực tế tồn tại nhiều phàn nàn nghiêm trọng (lỗi cập nhật, giật lag, khóa tài khoản, chất lượng sản phẩm kém).
- **Dữ liệu đa nguồn & nhiễu ngôn ngữ:** Đánh giá phân tán trên nhiều nền tảng (**Google Play, App Store, Tiki**) với lược đồ không đồng nhất và tỷ lệ nhiễu tiếng Việt cao (viết tắt teencode, ký tự biểu cảm, đánh giá rỗng, spam).
- **Thách thức quy mô lớn:** Khối lượng hàng chục triệu bản ghi vượt quá giới hạn bộ nhớ và năng lực xử lý của công cụ đơn nút, đòi hỏi kiến trúc lưu trữ và tính toán phân tán.

### Mục tiêu hệ thống
- **Tích hợp & chuẩn hóa dữ liệu lớn:** Tự động thu thập, chuẩn hóa lược đồ và lọc nhiễu hàng chục triệu đánh giá đa nền tảng, kết hợp cập nhật liên tục dữ liệu mới.
- **Phân tích cảm xúc & khai phá tri thức:** Đánh giá cảm xúc tiếng Việt theo khía cạnh, định lượng độ tin cậy, phân cụm hành vi ứng dụng và cảnh báo sớm các đợt phản hồi tiêu cực bất thường.
- **Triển khai phân tán & phục vụ trực tuyến:** Vận hành ổn định trên cụm 3 nút có khả năng chịu lỗi, cung cấp giao diện tra cứu cho người dùng cuối và bảng giám sát vận hành cho quản trị viên.

---

## SLIDE 4 — QUY MÔ & PHÂN BỔ DỮ LIỆU THỰC TẾ
### Chỉ số tổng quan (nửa trên)
| **35,39 triệu** | **11.142** | **26,94 triệu (76,1%)** | **1,06 triệu** |
| :---: | :---: | :---: | :---: |
| Tổng lượt đánh giá | Ứng dụng & sản phẩm | Bình luận hợp lệ cho NLP | Bình luận mẫu phục vụ tra cứu |

### Phân bổ theo 3 nguồn dữ liệu (nửa dưới)
| Nguồn dữ liệu | Loại thực thể | Số thực thể | Số lượt đánh giá | Tỷ trọng |
| :--- | :--- | :---: | :---: | :---: |
| **Google Play** | Ứng dụng Android | `8.174` | `32.660.199` | `92,3%` |
| **App Store** | Ứng dụng iOS | `1.433` | `2.011.818` | `5,7%` |
| **Tiki** | Sản phẩm TMĐT | `1.535` | `715.323` | `2,0%` |
| **Tổng cộng** | **Đa nền tảng** | **`11.142`** | **`35.387.340`** | **`100%`** |

- **Phân bố nhãn cảm xúc (trên `26,94M` bình luận hợp lệ):** **68,1% Tích cực** (`18,33M`) • **25,5% Tiêu cực** (`6,87M`) • **6,4% Trung tính** (`1,73M`). *(Minh họa bằng thanh tỷ lệ ngang 3 màu ở cuối slide)*

---

# PHẦN 2: KIẾN TRÚC LAMBDA & TRIỂN KHAI PHÂN TÁN

## SLIDE 5 — KIẾN TRÚC TỔNG THỂ: LAMBDA ARCHITECTURE + MEDALLION
- **Mô hình kiến trúc:** Kết hợp **Lambda Architecture** (3 nhánh xử lý song song) với kho dữ liệu **Medallion** (`Bronze → Silver → Gold`), triển khai phân tán trên **3 nút qua mạng riêng ảo Tailscale Mesh VPN**:
  1. **Batch Layer (Tầng xử lý lô):** Lưu trữ toàn bộ `35,39 triệu` bản ghi lịch sử trên **HDFS (3 DataNodes, `rep = 2`)** và xử lý tổng hợp chính xác bằng **PySpark Batch (3 Workers)**.
  2. **Speed Layer (Tầng xử lý luồng):** Thu thập dữ liệu mới qua **Adaptive Crawler → Kafka KRaft (3 Broker) → Spark Structured Streaming** (micro-batch 30s) để cập nhật cận thời gian thực.
  3. **Serving Layer (Tầng phục vụ):** Hợp nhất kết quả từ cả hai nhánh Batch & Speed vào **MongoDB Replica Set (3 nút)** → **FastAPI → Web Vercel & Streamlit**.

- *[Gợi ý hình ảnh: Sơ đồ kiến trúc tổng thể từ `docs/system_report.md` Mục 2, đóng khung rõ 3 vùng Batch Layer / Speed Layer / Serving Layer]*

---

## SLIDE 6 — BATCH LAYER: KHO DỮ LIỆU HDFS MEDALLION & PYSPARK BATCH
### 1. Tổ chức Data Lake 3 lớp trên HDFS (hệ số nhân bản `rep = 2`)
- **Lớp Bronze (Dữ liệu thô):** Lưu trữ nguyên bản dữ liệu đa nguồn theo chuẩn chung 17 thuộc tính, đảm bảo khả năng tái xử lý toàn bộ khi nâng cấp mô hình AI.
- **Lớp Silver (Dữ liệu sạch & làm giàu):** Đã khử trùng lặp, chuẩn hóa ngôn ngữ, gắn nhãn cảm xúc và 8 khía cạnh; phân vùng vật lý theo nền tảng và tháng để tối ưu truy xuất.
- **Lớp Gold (Dữ liệu tổng hợp):** Tập hợp 3 bảng phân tích sẵn gồm Hồ sơ ứng dụng, Điểm theo 8 khía cạnh và Chuỗi thời gian theo ngày (`4,18 triệu` bản ghi).

### 2. Các cơ chế tối ưu vận hành cho PySpark Batch
- **Xử lý tăng trưởng (Incremental Processing):** Đối chiếu mã định danh để loại bỏ bản ghi đã tồn tại, chỉ thực thi mô hình NLP trên dữ liệu mới phát sinh.
- **Khóa phân tán (Distributed Lock):** Đồng bộ quyền ghi HDFS giữa luồng Batch và Streaming thông qua cơ chế khóa tập trung trên MongoDB, ngăn ngừa xung đột ghi đồng thời.
- **Gom tệp nhỏ nguyên tử (Atomic Swap Compaction):** Hợp nhất hàng chục nghìn tệp Parquet kích thước nhỏ thành các tệp chuẩn, đối chiếu khớp 100% số dòng trước khi hoán đổi để giảm tải cho NameNode.

---

## SLIDE 7 — SPEED LAYER: THU THẬP THÍCH ỨNG & XỬ LÝ LUỒNG
### 1. Cơ chế lập lịch thích ứng (Adaptive Velocity Scheduling)
- Tự động điều chỉnh chu kỳ thu thập cho từng thực thể dựa trên **mật độ bình luận 30 ngày gần nhất** và cơ chế **giãn chu kỳ (Backoff)**:
  - Thực thể có mật độ tương tác cao: quét liên tục **10–30 phút/lượt**.
  - Thực thể ít biến động: tự động giãn chu kỳ lên tối đa **7 ngày/lượt**.
- **Hiệu quả phân tầng trên `11.142` thực thể:** chỉ `2` thực thể siêu nóng và `61` thực thể hoạt động mạnh cần quét dày, `10.914` thực thể ngủ đông được giãn lịch → **giảm trên 98% lượng yêu cầu dư thừa**.

### 2. Hàng đợi Kafka KRaft & Spark Structured Streaming
- **Cụm Kafka 3 Broker (KRaft):** Tích hợp đồng thuận nội bộ (không cần Zookeeper), sao lưu dữ liệu trên cả 3 nút (`RF = 3`), đảm bảo không mất gói tin khi 1 nút ngừng hoạt động.
- **Xử lý vi lô (Micro-batch 30 giây):** Giới hạn ngưỡng tối đa **5.000 bản ghi/đợt** nhằm kiểm soát áp lực ngược (backpressure) khi khởi động lại sau thời gian gián đoạn; ghi đồng thời (Dual-Sink) xuống HDFS và MongoDB.

---

## SLIDE 8 — SERVING LAYER: MONGODB REPLICA SET & FASTAPI
### 1. Cơ sở dữ liệu MongoDB Replica Set (3 nút — Quorum 2/3)
- Cấu trúc gồm **1 nút chính (Primary)** và **2 nút dự phòng (Secondary)** xác thực nội bộ bằng khóa bảo mật; tự động bầu chọn nút chính mới khi xảy ra sự cố đơn nút.
- **Chiến lược tối ưu truy vấn và bộ nhớ:**
  - Thiết lập **chỉ mục tổ hợp (Compound Index)** trên bảng chuỗi thời gian `4,18 triệu` bản ghi và trường văn bản không dấu phục vụ tìm kiếm tiếng Việt.
  - Áp dụng **chính sách cắt gọn dữ liệu phục vụ**: lưu tối đa **200 bình luận tiêu biểu** cho mỗi thực thể trên MongoDB (tiết kiệm **`703,5 MB`** dung lượng lưu trữ), toàn bộ `35,39 triệu` bản ghi lịch sử được bảo toàn trên HDFS.

### 2. Dịch vụ REST API (FastAPI) & Bảo mật
- Cung cấp **11 giao diện API** phục vụ kiến trúc tách biệt Frontend – Backend (giao diện triển khai trên **Vercel**, kết nối bảo mật HTTPS qua **Cloudflare Tunnel**).
- Tích hợp cơ chế **giới hạn tần suất truy cập (Rate Limiting)** chống quá tải (`20 yêu cầu/phút` cho tác vụ chạy mô hình AI trực tiếp), kiểm soát truy cập chéo miền (CORS) và các tiêu đề bảo mật chuẩn HTTP.

---

## SLIDE 9 — TRIỂN KHAI CỤM PHÂN TÁN 4 TẦNG TRÊN 3 NÚT (TAILSCALE — \$0)
| Nút tính toán (IP Tailscale) | Lưu trữ HDFS (`rep = 2`) | Tính toán Spark | CSDL MongoDB (`rs0`) | Truyền tin Kafka |
| :--- | :--- | :--- | :--- | :--- |
| **Nút 1 (`100.84.230.46`)** | NameNode + DataNode 1 (`1.300` blocks) | Master + Worker 1 (`4 cores / 4 GB`) | **Primary** (`priority: 2`) | Broker 1 (Follower) |
| **Nút 2 (`100.65.251.16`)** | DataNode 2 (`635` blocks) | Worker 2 (`4 cores / 4 GB`) | **Secondary** (`health: 1`) | Broker 2 (**Leader**) |
| **Nút 3 (`100.94.158.70`)** | DataNode 3 (`665` blocks) | Worker 3 (`4 cores / 2 GB`) | **Secondary** (`health: 1`) | Broker 3 (Follower) |

- **Tổng tài nguyên cụm:** `3 DataNodes` (`1,72 TB`, `0` block thiếu, phân bổ `635 + 665 = 1.300` khớp tuyệt đối) • `3 Spark Workers` (`12 Cores / 10 GB RAM`) • `3 MongoDB Voting Nodes` • `3 Kafka Brokers` (`Lag = 0`).
- *[Gợi ý hình ảnh: Ảnh chụp Spark Master UI (3 Workers ALIVE) và HDFS UI (3 Live DataNodes)]*

---

# PHẦN 3: PHÂN TÍCH CẢM XÚC (NLP) & KHAI PHÁ DỮ LIỆU

## SLIDE 10 — QUY TRÌNH NLP TIẾNG VIỆT & PHÂN TÍCH 8 KHÍA CẠNH
1. **Tiền xử lý & Lọc nhiễu ngôn ngữ:**
   - Chuẩn hóa từ viết tắt teencode (`ko → không`, `dc → được`, `bt → bình thường`) kết hợp từ điển 70.000 từ tiếng Việt và bảo toàn cấu trúc phủ định (`không lỗi`, `chẳng lag`).
   - Tự động phân loại và loại bỏ dữ liệu nhiễu: bình luận rỗng (`474k`), chỉ chứa biểu tượng cảm xúc (`197k`) và spam → giữ lại **`26.938.619` (`76,13%`)** bình luận có giá trị phân tích.
2. **Phân loại cảm xúc 3 lớp (Mô hình SVM):**
   - Thực thi phân tán trên PySpark kết hợp bộ đệm **Apache Arrow** giúp giảm chi phí tuần tự hóa dữ liệu giữa JVM và Python, phân loại thành **Tích cực / Trung tính / Tiêu cực**.
3. **Phân tích cảm xúc theo 8 khía cạnh (Aspect-Based Sentiment Analysis):**
   - Tự động tách riêng đánh giá khen/chê theo 8 nhóm: *Hiệu năng/Lag • Giao diện/UX • Tính năng • Thanh toán/Giá • Hỗ trợ KH • Cập nhật/Lỗi • Bảo mật/Tài khoản • Quảng cáo*.

---

## SLIDE 11 — CHỈ SỐ ĐỘ TIN CẬY (TRUST SCORE) & PHÁT HIỆN LỆCH SAO–LỜI
- **Điểm Tin Cậy (Trust Score, thang `0 – 100`):** Chỉ số tổng hợp từ tỷ lệ cảm xúc tích cực/tiêu cực, điểm sao trung bình và kích thước mẫu hợp lệ; sử dụng kỹ thuật **làm mượt thống kê Bayesian** nhằm tránh sai lệch điểm tuyệt đối ở các ứng dụng có ít đánh giá.
- **Độ lệch Sao–Lời (Rating–Sentiment Gap):** Định lượng khoảng cách giữa điểm sao hiển thị và mức độ hài lòng thực tế rút ra từ văn bản → nhận diện các ứng dụng có dấu hiệu **điểm sao cao nhưng phản hồi thực tế tiêu cực**.
- **Phân hạng kết luận trực quan:**
  - **Đáng tin cậy** (`≥ 75 điểm`) • **Cân nhắc** (`50 – 74 điểm`) • **Cảnh báo nhiều phàn nàn** (`< 50 điểm`).

---

## SLIDE 12 — KHAI PHÁ 1: PHÂN CỤM CHÂN DUNG ỨNG DỤNG (K-MEANS)
- **Phương pháp:** Lựa chọn **`5.938`** thực thể đạt ngưỡng tin cậy thống kê (`≥ 50` bình luận hợp lệ), chuẩn hóa 7 đặc trưng hành vi (điểm sao, Trust Score, tỷ lệ khen/chê, độ lệch sao–lời, quy mô đánh giá) chống ảnh hưởng ngoại lai và phân cụm bằng **K-Means (k = 5)**.
- **Kết quả thực nghiệm (`1,82 giây`, chỉ số tách cụm `Silhouette Score = 0,2491`):**

| Cụm chân dung (Persona) | Số thực thể | Sao TB | Trust Score | % Tích cực | % Tiêu cực |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Ứng dụng uy tín & ổn định** | `1.980` | `4,36★` | `84,5` | `82,8%` | `12,5%` |
| **Trải nghiệm trung bình** | `1.270` | `3,54★` | `64,0` | `61,0%` | `31,7%` |
| **Ứng dụng phổ biến quy mô lớn** | `1.230` | `4,38★` | `84,1` | `83,9%` | `11,5%` |
| **Lệch Sao–Lời / Cần kiểm chứng** | `893` | `4,68★` | `79,1` | `80,7%` | `12,9%` |
| **Cảnh báo nhiều phàn nàn** | `565` | `2,35★` | `38,3` | `34,5%` | `57,0%` |

---

## SLIDE 13 — KHAI PHÁ 2: PHÁT HIỆN BẤT THƯỜNG (ANOMALY) & CỤM TỪ N-GRAM
- **Phát hiện bất thường chuỗi thời gian (`93,6s`):** Ứng dụng thống kê **Z-score** trên `4,18 triệu` bản ghi theo ngày → xác định **`576`** thực thể từng xuất hiện đột biến tiêu cực (**`7.131` ngày bất thường**).
- **Khai thác cụm từ đặc trưng N-gram (`41,09s`):** Tự động trích xuất các cụm từ phản hồi tích cực/tiêu cực tiêu biểu cho **`5.615`** thực thể.

### Kiểm chứng thực tế: Tương khớp sự cố công nghệ toàn cầu
1. **Google (`google_play`):** Ghi nhận đỉnh bất thường ngày **`22/06/2021`** (`11.443` đánh giá, `6.753` tiêu cực, **`Z-score = 2.003`**) kèm cụm từ **`"sửa lỗi"`, `"cập nhật xong"`, `"liên tục dừng"`** → *Tương khớp chính xác sự cố ngừng hoạt động toàn cầu của ứng dụng Google.*
2. **Facebook (`google_play`):** Ghi nhận đỉnh bất thường ngày **`05/03/2024`** (`10.060` đánh giá, `7.511` tiêu cực, **`Z-score = 1.139`**) kèm cụm từ **`"tài khoản"`, `"xác nhận danh tính"`, `"khóa tài"`** → *Tương khớp chính xác sự cố gián đoạn và đăng xuất diện rộng của Meta toàn cầu.*

---

# PHẦN 4: THỰC NGHIỆM & ĐÁNH GIÁ HỆ THỐNG

## SLIDE 14 — THỰC NGHIỆM 1: HIỆU NĂNG DỮ LIỆU LỚN (HDFS, SPARK & STREAMING)
| Kịch bản kiểm thử Big Data | Kết quả đo thực tế | Đánh giá |
| :--- | :--- | :---: |
| **Tối ưu tệp nhỏ (HDFS Compaction)** | Giảm `30.575 → 398` tệp (**`-98,7%`**); bảo toàn `100%` **`34.656.014`** dòng | ✅ Đạt |
| **Mở rộng ngang Spark (`34,65M` dòng)** | `1 Worker (4c)`: `24,46s` → **`3 Workers (12c)`: `16,39s` (`2,11M dòng/s`, `1,49×`)** | ✅ Đạt |
| **Thông lượng NLP thuần (100% có chữ)** | `30.000` BL tiếng Việt (TB `89` ký tự, `96,1%` hợp lệ) trong **`15,45s` (`1.941 BL/s`)** | ✅ Đạt |
| **Stress Test Streaming (`5.000` BL/đợt)** | Kafka Produce `2,06s` (`2.426` tin/s) → Spark NLP + Dual-Sink **`31,28s` (khớp `100%`)** | ✅ Đạt |
| **Lưu lượng thực tế & Khóa phân tán** | Phát sinh `285–390 BL/giờ` (quét bù `50.374 BL/giờ ≈ 8,4%` trần); Lock chặn **`3,59s`** | ✅ Đạt |

- **Nhận xét kỹ thuật:** Với tác vụ nhỏ (`2,02M` dòng, `7,49s`), chi phí mạng VPN vượt lợi ích song song (`2W: 8,72s`); mở rộng ngang chỉ phát huy rõ trên kho dữ liệu lớn (`34,65M` dòng → tăng tốc `1,49×`).

---

## SLIDE 15 — THỰC NGHIỆM 2: TỐI ƯU MONGODB & CHỊU TẢI API
### Hiệu quả Compound Index trên `4,19 triệu` dòng `daily_metrics` (365 ngày)
- **Không có Index (`COLLSCAN`):** `2.082,2 ms` (`2,08 giây`) → **Có Compound Index `(entity_key, date)`:** **`7,86 ms`** (**nhanh hơn gấp `265 lần`!**)
- **Các truy vấn MongoDB khác:** Cảnh báo bất thường **`8,2 ms`** • Tìm kiếm không dấu **`44,0 ms`** • Cụm K-Means **`57,5 ms`** • Thống kê tổng quan **`58,9 ms`**.

### Kiểm thử chịu tải đồng thời FastAPI (`10` luồng đồng thời × `50` yêu cầu / endpoint, `0%` lỗi)
| Nhóm API | Trung vị (P50) | Phân vị 95 (P95) | Thông lượng (RPS) |
| :--- | :---: | :---: | :---: |
| Truy vấn 5 cụm K-Means | `34,4 ms` | `40,4 ms` | **`268,8 req/s`** |
| Truy vấn cảnh báo bất thường | `39,1 ms` | `46,4 ms` | **`233,3 req/s`** |
| Truy vấn thống kê tổng quan | `41,5 ms` | `51,3 ms` | **`220,1 req/s`** |
| Tìm kiếm ứng dụng (`"lien quan"`) | `103,7 ms` | `163,2 ms` | **`83,1 req/s`** |
| Truy xuất chuỗi thời gian 365 ngày | `153,3 ms` | `265,8 ms` | **`56,8 req/s`** |

- **Kiểm chứng cơ chế bảo vệ (Rate Limiting):** Gửi liên tiếp `21` yêu cầu phân tích NLP → `20` yêu cầu đầu thành công (`HTTP 200`), yêu cầu thứ **`21`** bị chặn đúng ngưỡng thiết kế (`HTTP 429`).

---

## SLIDE 16 — THỰC NGHIỆM 3: KIỂM THỬ CHỊU LỖI 4 TẦNG (CHAOS TESTING)
*(Giả lập ngừng đột ngột từng thành phần trên Nút 1 trong điều kiện cụm 3 nút đang vận hành)*

| Thành phần giả lập sự cố | Khả năng tự phục hồi & Toàn vẹn dữ liệu | Thời gian hòa cụm lại |
| :--- | :--- | :---: |
| **1. MongoDB Primary** | Nút 3 tự động bầu lên **Primary mới sau `3,80s`**, truy vấn trực tuyến thành công sau **`3,83s`** (đủ `11.142` thực thể) | **`3,05 giây`** |
| **2. Kafka Broker 1** | 2 Broker còn lại duy trì Quorum `2/3`, gửi/nhận đủ **`50/50` bản ghi (`0` mất gói)** trong `0,22s / 1,16s` | **`10,95 giây`** (`Lag = 0`) |
| **3. HDFS DataNode 1** | Đọc trực tiếp **`233.170` dòng** từ 2 DataNode còn lại (**`0` gián đoạn**, `11,50s`), `fsck` xác nhận **`0` block thiếu** | **`7,23 giây`** |
| **4. Spark Worker 1** | Ngừng giữa tác vụ → Master tự động tái lập lịch sang 2 Worker còn lại, hoàn tất đủ **`2.011.818` dòng (`0` lỗi)** | **`6,15 giây`** |

---

# PHẦN 5: SẢN PHẨM, HƯỚNG PHÁT TRIỂN & KẾT LUẬN

## SLIDE 17 — GIAO DIỆN SẢN PHẨM (WEB NGƯỜI DÙNG & GIÁM SÁT VẬN HÀNH)
- **Cổng thông tin Người dùng cuối (Frontend trên Vercel):**
  - Tìm kiếm tiếng Việt không dấu, bộ lọc đa tiêu chí theo Nền tảng, Thể loại và 5 cụm K-Means.
  - Hồ sơ phân tích chuyên sâu: Điểm Trust Score, biểu đồ 8 khía cạnh, cụm từ N-gram nổi bật, biểu đồ diễn biến theo ngày đánh dấu các điểm bão Anomaly, đối sánh 2–4 ứng dụng và công cụ thử nghiệm NLP trực tuyến.
- **Bảng điều khiển Giám sát Vận hành (Streamlit — 4 phân hệ):**
  - Giám sát sức khỏe cụm 3 nút (HDFS / Kafka / MongoDB), theo dõi luồng Streaming cận thời gian thực, hỗ trợ nạp tệp dữ liệu lớn (tới 4 GB) và kích hoạt quy trình Batch NLP / Data Mining tập trung.
- *[Gợi ý hình ảnh: 2 ảnh chụp màn hình — Hồ sơ phân tích ứng dụng và Bảng giám sát hạ tầng → dẫn trực tiếp sang phần Demo sống]*

---

## SLIDE 18 — HƯỚNG PHÁT TRIỂN & KẾT LUẬN
| Hạng mục | Hiện trạng hệ thống | Hướng mở rộng tiếp theo |
| :--- | :--- | :--- |
| **Sẵn sàng cao cho tầng điều phối** | Dự phòng 3 nút ở tầng lưu trữ/xử lý/CSDL/Kafka; đơn nút ở NameNode & Spark Master | Triển khai **HDFS NameNode HA** và **Spark Master HA (Active/Standby)** |
| **Kiến trúc lưu trữ mở rộng** | Apache Parquet kết hợp Khóa phân tán và Gom tệp nguyên tử | Nâng cấp sang định dạng bảng **Delta Lake / Apache Iceberg** hỗ trợ giao dịch ACID |
| **Mô hình ngôn ngữ sâu** | Mô hình SVM tối ưu tốc độ trên CPU (`~2.100 BL/s`) | Chuyển dịch sang mô hình **PhoBERT / Transformer** trên hạ tầng GPU |
| **Vận hành & Giám sát tự động** | FastAPI đơn nút + Cloudflare Tunnel + bảng giám sát Streamlit | Triển khai FastAPI đa nút cân bằng tải và hệ thống cảnh báo **Prometheus / Grafana** |

- **Kết luận:** Đề tài đã xây dựng và kiểm chứng hoàn chỉnh hệ thống **ReviewPulse** xử lý **35,39 triệu đánh giá / 11.142 thực thể** trên cụm **3 nút phân tán trọn vẹn 4 tầng** với chi phí hạ tầng **\$0**, tích hợp đầy đủ NLP tiếng Việt, 3 bài toán khai phá dữ liệu và kiểm thử chịu lỗi định lượng.
- **Demo trực tiếp & Thảo luận (Q&A)** — *Trân trọng cảm ơn Quý Thầy/Cô và các bạn đã lắng nghe!*
