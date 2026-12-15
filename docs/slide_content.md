# NỘI DUNG SLIDE THUYẾT TRÌNH — NHÓM 12 BIG DATA (IT4931)

> **Hệ thống:** **ReviewPulse** — Thu thập, Lưu trữ Phân tán, Phân tích Cảm xúc NLP & Khai phá Dữ liệu Bình luận Ứng dụng / Sản phẩm  
> **Quy mô:** ~**26 slides** (4 phần rõ ràng, thời lượng thuyết trình ~15–20 phút)  
> **Ghi chú:** Mục *[Gợi ý hình ảnh]* chỉ ra ảnh chụp màn hình/sơ đồ nên dán vào từng slide khi làm PowerPoint/Canva.

---

## SLIDE 1 — TRANG BÌA
- **Trường:** Đại học Bách khoa Hà Nội — Trường Công nghệ Thông tin và Truyền thông (SoICT)
- **Học phần:** IT4931 — Lưu trữ và Xử lý Dữ liệu lớn
- **Tên đề tài:** **REVIEWPULSE** — *Hệ thống Big Data Phân tích Cảm xúc Tiếng Việt, Khai phá Dữ liệu & Đánh giá Độ tin cậy Ứng dụng / Sản phẩm*
- **Nhóm thực hiện:** Nhóm 12 *(Điền danh sách thành viên + MSSV)*
- **Giảng viên hướng dẫn:** TS. Nguyễn Thị Trang

---

## SLIDE 2 — MỤC LỤC
1. **Phần 1:** Giới thiệu bài toán & Quy mô dữ liệu
2. **Phần 2:** Kiến trúc Hệ thống & Pipeline Xử lý (Lambda + Medallion 4 tầng)
3. **Phần 3:** Tính năng, Mô hình NLP Tiếng Việt & Khai phá Dữ liệu (Data Mining)
4. **Phần 4:** Triển khai Cụm 3 Máy, Kiểm thử Định lượng & Hướng phát triển

---

# PHẦN 1: GIỚI THIỆU BÀI TOÁN & QUY MÔ DỮ LIỆU

## SLIDE 3 — BÀI TOÁN & MỤC TIÊU
### Vấn đề thực tế
- Người dùng thường chỉ nhìn **điểm sao trung bình**, nhưng thực tế nhiều app/sản phẩm có **sao cao nhưng bình luận phàn nàn nặng** (lỗi cập nhật, lag, khóa tài khoản, hàng kém chất lượng).
- Dữ liệu bình luận phân tán trên nhiều nền tảng (**Google Play, App Store, Tiki**) với cấu trúc khác nhau, chứa nhiều **nhiễu tiếng Việt** (teencode, chỉ thả emoji, chấm sao không chữ, spam).
- Quy mô hàng chục triệu bình luận không thể xử lý bằng công cụ đơn máy (Pandas/Excel) mà đòi hỏi hạ tầng Big Data phân tán.

### Mục tiêu hệ thống
- Xây dựng pipeline **Batch + Near Real-Time Streaming** thu thập và xử lý tự động đa nền tảng.
- Chạy **NLP tiếng Việt phân tán** (SVM 3 lớp + 8 khía cạnh) và **Data Mining** (K-Means, Anomaly Detection, N-gram) trên toàn bộ kho dữ liệu.
- Triển khai **phân tán thật cả 4 tầng trên 3 máy qua Tailscale (chi phí \$0)**, kèm Web người dùng cuối & bảng điều khiển Data Ops.

---

## SLIDE 4 — QUY MÔ DỮ LIỆU THỰC TẾ ĐÃ XỬ LÝ
*(Trình bày dạng 4–5 thẻ KPI lớn)*
- **35.387.340** tổng lượt đánh giá (3 nền tảng):
  - Google Play: `32.660.199` đánh giá (`8.174` app)
  - App Store: `2.011.818` đánh giá (`1.433` app)
  - Tiki: `715.323` đánh giá (`1.535` sản phẩm)
- **26.938.619 (76,13%)** bình luận có chữ hợp lệ chạy NLP (`18,33M` Tích cực • `1,73M` Trung tính • `6,87M` Tiêu cực).
- **11.142** ứng dụng & sản phẩm đã chấm điểm (`entities`).
- **4.181.778** bản ghi chuỗi thời gian theo ngày (`daily_metrics`).
- **1.058.239** bình luận mẫu nổi bật phục vụ tra cứu nhanh (`≤ 200`/app).

---

# PHẦN 2: KIẾN TRÚC HỆ THỐNG & PIPELINE XỬ LÝ

## SLIDE 5 — KIẾN TRÚC TỔNG THỂ (LAMBDA + MEDALLION 4 TẦNG PHÂN TÁN)
- **Mô hình:** Kết hợp **Lambda Architecture** (Batch Layer + Speed Layer + Serving Layer) và **Medallion Data Lake** (`Bronze → Silver → Gold`).
- **Phân tán trọn vẹn 4 tầng trên 3 laptop qua Tailscale Mesh VPN:**
  1. **Thu thập:** Crawler đa nền tảng + Adaptive Velocity Scheduler → **Kafka 7.6.1 KRaft (3 Broker, `RF=3`)**.
  2. **Lưu trữ:** **Hadoop HDFS 3.3.6 (`1 NameNode + 3 DataNodes`, `rep=2`)** chia 3 tầng Bronze / Silver / Gold.
  3. **Xử lý & AI:** **PySpark 3.5.1 Standalone (`1 Master + 3 Workers`, `12 Cores / 10 GB RAM`)** chạy Batch NLP, Structured Streaming & Data Mining.
  4. **Phục vụ:** **MongoDB 7.0 Replica Set (`rs0` — 3 Nodes)** → **FastAPI (`:8000`) + Cloudflare Tunnel → Frontend Vercel** & **Streamlit Data Ops (`:8501`)**.
- *[Gợi ý hình ảnh: Chèn sơ đồ kiến trúc Mermaid từ `docs/system_report.md` Mục 2]*

---

## SLIDE 6 — SO SÁNH KIẾN TRÚC ĐỀ XUẤT VỚI LAMBDA THAM CHIẾU TRÊN LỚP
*(Trình bày dạng bảng 3 cột — rất ăn điểm học thuật)*

| Tiêu chí | Lambda lý thuyết trên lớp | Kiến trúc ReviewPulse (Nhóm 12) | Lợi ích đạt được |
| :--- | :--- | :--- | :--- |
| **Thu thập** | CronJob cố định theo giờ | **Adaptive Velocity Scheduler** (`10p → 7 ngày`, backoff `1.5×`) | Tiết kiệm >98% request quét app ít biến động |
| **Xử lý lô** | Hadoop MapReduce | **PySpark Incremental Batch** (`LEFT ANTI JOIN` + `mapInPandas` Arrow) | Nhanh hơn trên RAM; không chạy lại NLP cho dòng cũ |
| **Lưu trữ Data Lake** | 1 lớp Raw duy nhất | **Medallion 3 tầng** (`Bronze → Silver → Gold`) + **Compaction Atomic Swap** | Dễ chạy lại khi đổi model AI; trị triệt để Small Files |
| **Đồng bộ ghi** | Tách rời 2 nhánh Batch/Speed | **Dual-Sink + MongoDB Distributed Lock (`system_locks`)** | Chống xung đột xóa `_temporary/` giữa Batch & Streaming |
| **Phục vụ** | Tự gộp Batch View & Realtime View lúc query | **MongoDB Replica Set `rs0`** (Upsert Idempotent + Compound Index) | Truy vấn `10 ms` trên `4,18M` dòng, tự failover khi 1 máy tắt |

---

## SLIDE 7 — TECH STACK TOÀN HỆ THỐNG
| Tầng | Công nghệ sử dụng | Vai trò chính |
| :--- | :--- | :--- |
| **Thu thập & Truyền tin** | Python, WebHDFS, **Apache Kafka 7.6.1 (KRaft)** | Crawl đa nền tảng, đẩy file lớn lên Bronze, đệm luồng sự kiện (`3 Broker, RF=3`) |
| **Lưu trữ phân tán** | **Hadoop HDFS 3.3.6**, Parquet (Snappy) | Data Lake 3 tầng Medallion (`3 DataNodes, rep=2`), lưu checkpoint Streaming |
| **Xử lý & AI / Mining** | **PySpark 3.5.1**, Apache Arrow, **Scikit-learn (SVM, K-Means)**, PyVi | Làm sạch, lọc trùng, NLP 3 lớp + 8 khía cạnh, K-Means, Anomaly Z-score, N-gram |
| **Cơ sở dữ liệu phục vụ** | **MongoDB 7.0 Replica Set (`rs0`)** | 3 node (`1 Primary + 2 Secondary`), Compound Index, Aggregation |
| **Backend & Giao diện** | **FastAPI**, Uvicorn, **Cloudflare Tunnel**, **Vercel**, **Streamlit** | 11 REST API (Rate Limit, CORS, Security Headers), Web End-User & DevOps UI |
| **Mạng & Vận hành** | **Tailscale Mesh VPN**, Docker Compose, PowerShell | Nối trực tiếp P2P 3 máy sinh viên, bật/tắt 1 lệnh (`start_project.ps1 -Cluster`) |

---

## SLIDE 8 — TẦNG THU THẬP: KAFKA KRAFT 3 BROKER & ADAPTIVE STREAMING
### Cụm Kafka KRaft (bỏ Zookeeper)
- **3 Broker** trên 3 máy Tailscale (`100.84.230.46`, `100.65.251.16`, `100.94.158.70`).
- `replication.factor = 3`, `min.insync.replicas = 2`, topic `raw_reviews`, **`Lag = 0`**.
### Bộ lập lịch Adaptive Velocity (`periodic_producer.py`)
- Tự tính chu kỳ quét từng app theo **vận tốc bình luận 30 ngày (`reviews_per_day`) + độ mới + backoff `1.5^k`**, biên `10 phút → 7 ngày`, quota `15 app/nền tảng/lượt`.
- **Phân bố thực tế trên `11.142` thực thể:** `hot_realtime (≤30p)`: **`2`** • `active`: **`61`** • `moderate`: **`165`** • `dormant (>1 ngày)`: **`10.914`**.

---

## SLIDE 9 — TẦNG LƯU TRỮ: HDFS MEDALLION & GIẢI QUYẾT SMALL FILES
### Cấu trúc 3 tầng trên `/nhom12` (`3 DataNodes`, `dfs.replication = 2`)
- **Bronze (`/nhom12/bronze/reviews`):** Lưu nguyên bản Parquet 17 cột + micro-batch Streaming (`--compact` gộp `part-*`).
- **Silver (`/nhom12/silver/reviews`):** Đã làm sạch, khử trùng `record_id`, gắn nhãn NLP & 8 khía cạnh, phân vùng `(source_domain, year_month)`.
- **Gold (`/nhom12/gold/*`):** 3 bảng tổng hợp `app_scorecards`, `app_aspect_metrics`, `daily_metrics`.
### Bài toán thực tế đã giải quyết: Small Files Compaction (`--compact-silver`)
- Do nhiều đợt Batch & Streaming tạo ra **`30.575` file Parquet nhỏ** trên Silver làm chậm NameNode và nhân bản HDFS.
- Xây dựng cơ chế **Atomic Swap** (`repartition + sortWithinPartitions` → đối chiếu `count()` 100% → `rename` tức thì): giảm **`30.575 → 398` file (`-98,7%`)**, bảo toàn **`34.656.014`** dòng.
- *[Gợi ý hình ảnh: Ảnh chụp HDFS NameNode UI `:9870` tab Datanodes đủ 3 node]*

---

## SLIDE 10 — TẦNG XỬ LÝ: PYSPARK BATCH & STRUCTURED STREAMING
### Luồng Incremental Batch (`spark_batch_job.py`)
- Đọc đa nguồn an toàn (`_read_bronze_safely`): tự ép kiểu thống nhất giữa Google Play, App Store, Tiki (tránh lỗi lệch schema `language` / `helpful_votes`).
- Lọc trùng **`LEFT ANTI JOIN`** theo `record_id` → chỉ chạy NLP cho bình luận mới.
- Tối ưu phần cứng hạn chế: `D:\spark-temp`, `sortWithinPartitions` (chống OOM 120 Parquet writers), `.toLocalIterator()` chia lô 5.000 dòng, chỉ đồng bộ các App thay đổi lên MongoDB.
### Luồng Structured Streaming (`spark_streaming_job.py`)
- Micro-batch **30 giây**, giới hạn trần **`maxOffsetsPerTrigger = 5.000`** (chống dồn ứ khi bật lại sau nhiều ngày tắt).
- **Dual-Sink** ghi đồng thời HDFS (`coalesce(1)`) & MongoDB, có **Distributed Lock (`system_locks`)** chờ Batch để không xung đột `_temporary/`.

---

## SLIDE 11 — TẦNG PHỤC VỤ: MONGODB REPLICA SET (`rs0`) & FASTAPI
### MongoDB 7.0 Replica Set (3 Voting Nodes — Quorum 2/3)
- `1 PRIMARY` (`100.84.230.46`) + `2 SECONDARY` (`100.65.251.16`, `100.94.158.70`), xác thực nội bộ bằng `mongo-keyfile`.
- Tối ưu hóa truy vấn & dung lượng:
  - Compound Index `(entity_key ASC, date DESC)` trên `4,18M` `daily_metrics` → **`10,15 ms`**.
  - Chuẩn hóa trường `search_text` không dấu tiếng Việt → tìm `"lien quan"` chỉ **`44,01 ms`**.
  - Cắt gọn Top **`≤ 200` bình luận hữu ích/mới nhất** mỗi app → giảm **`703,5 MB`** đĩa & index.
### FastAPI REST Server (`:8000`)
- **11 REST Endpoints** phục vụ Frontend tách biệt (Vercel) qua Cloudflare HTTPS Tunnel.
- Bảo mật tích hợp: **Sliding-Window Rate Limit** (`100/phút` chung, `20/phút` NLP → `HTTP 429`), **CORS**, **Security Headers**, `maxTimeMS = 5000`.

---

## SLIDE 12 — TRUY VẾT 1 BẢN GHI THẬT XUYÊN SUỐT HỆ THỐNG (END-TO-END TRACE)
*(Học theo cách trình bày cực trực quan của Slide 18–21 Nhóm 1)*
- **Chọn 1 bình luận thật** (VD: 1 bình luận của *Garena Liên Quân Mobile* hoặc *Google*):
  1. **Đầu vào Raw (Kafka / HDFS Bronze):** JSON/Parquet 17 cột gốc (`record_id`, `raw_text`: *"App giao diện đẹp nhưng cập nhật xong hay bị lag..."*, `rating: 3`, `review_time`).
  2. **Qua Spark NLP (HDFS Silver Parquet):** Chuẩn hóa teencode → `quality_status: VALID_TEXT` → `sentiment_label: Neutral` (`score: 0.48`) → `aspects: [Giao diện (+), Hiệu năng/Lag (-), Cập nhật (-)]`.
  3. **Lưu kho Phục vụ (MongoDB `reviews` & `entities`):** Cập nhật `trust_score`, `aspects`, `daily_metrics`, gắn nhãn K-Means & N-gram.
  4. **Hiển thị trực quan (Web UI):** Xuất hiện trong hồ sơ App, biểu đồ 8 khía cạnh và trình duyệt bình luận.
- *[Gợi ý hình ảnh: 4 khung nhỏ chụp JSON/Parquet/MongoDB/Web UI nối bằng mũi tên]*

---

# PHẦN 3: TÍNH NĂNG, MÔ HÌNH NLP & KHAI PHÁ DỮ LIỆU

## SLIDE 13 — PIPELINE NLP TIẾNG VIỆT ĐA NGÀNH (`SentimentNLPPipeline`)
1. **Tiền xử lý & Lọc nhiễu (từ điển 70.000 từ):**
   - Chuẩn hóa teencode (`ko → không`, `dc → được`, `bt → bình thường`), giữ từ phủ định (`không lỗi`, `chẳng lag`).
   - Phân loại & lọc nhiễu tự động: `EMPTY` (`474k`), `EMOJI_ONLY` (`197k`), `SPAM / GIBBERISH / OFF_TOPIC` → giữ lại **`26.938.619` (`76,13%`)** bình luận chất lượng cao.
2. **Phân loại Cảm xúc 3 lớp (SVM — `3_Max_Single_F1_SVM.pkl`):**
   - Chạy phân tán qua Spark **`mapInPandas` + Apache Arrow** đạt thông lượng **`~2.100 bình luận/giây`** (`local[4]`).
   - Gán nhãn `Positive` (`18,33M`), `Neutral` (`1,73M`), `Negative` (`6,87M`).
3. **Trích xuất 8 Khía cạnh (Aspect-Based Sentiment):**
   - *Hiệu năng/Lag • Giao diện/UX • Tính năng • Thanh toán/Giá • Hỗ trợ KH • Cập nhật/Lỗi • Bảo mật/Tài khoản • Quảng cáo*.

---

## SLIDE 14 — CHỈ SỐ ĐỘ TIN CẬY (TRUST SCORE) & ĐỘ LỆCH SAO–LỜI
- **Điểm Tin Cậy NLP (`trust_score`, thang `0 – 100`):** Tổng hợp từ tỷ lệ bình luận tích cực, tiêu cực, số lượng mẫu hợp lệ (Bayesian smoothing) và điểm sao.
- **Độ lệch Sao–Lời (`rating_sentiment_gap`):** So sánh điểm sao chuẩn hóa với tỷ lệ hài lòng thực tế từ nội dung bình luận → phát hiện ngay các app **sao cao ảo nhưng bình luận phàn nàn nhiều** (hoặc ngược lại).
- **Nhãn kết luận nhanh (`verdict_label`):** `Đáng tin cậy` (`≥ 75`), `Cân nhắc` (`50–74`), `Cảnh báo nhiều phàn nàn` (`< 50`).

---

## SLIDE 15 — KHAI PHÁ DỮ LIỆU 1: PHÂN CỤM CHÂN DUNG ỨNG DỤNG (K-MEANS)
- **Đầu vào:** `5.938` ứng dụng/sản phẩm đủ điều kiện (`valid_reviews ≥ 50`), chuẩn hóa 7 đặc trưng bằng `log1p` + `RobustScaler` (chống lệch quy mô từ `50` đến `800.000` bình luận).
- **Kết quả (`1,82 giây`, `Silhouette Score = 0,2491`):**

| Cụm K-Means (Persona) | Số App | Sao TB | Trust Score | % Khen | % Chê |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Ứng dụng uy tín & ổn định** | `1.980` | `4,36★` | `84,5` | `82,8%` | `12,5%` |
| **Trải nghiệm trung bình** | `1.270` | `3,54★` | `64,0` | `61,0%` | `31,7%` |
| **Ứng dụng phổ biến quy mô lớn** | `1.230` | `4,38★` | `84,1` | `83,9%` | `11,5%` |
| **Lệch Sao–Lời / Cần kiểm chứng** | `893` | `4,68★` | `79,1` | `80,7%` | `12,9%` |
| **Cảnh báo nhiều phàn nàn** | `565` | `2,35★` | `38,3` | `34,5%` | `57,0%` |

---

## SLIDE 16 — KHAI PHÁ DỮ LIỆU 2: PHÁT HIỆN BÃO TIÊU CỰC (ANOMALY) & N-GRAM
- **Daily Anomaly Detection (`93,6s`):** Dùng thống kê **Z-score** trên `4,18M` dòng `daily_metrics` → phát hiện **`576` app/sản phẩm** có bão tiêu cực (**`7.131` ngày bất thường** gắn cờ `is_anomaly: true`).
- **N-gram Pros/Cons (`41,09s`):** Trích xuất cụm từ khen/chê nổi bật cho **`5.615` app/sản phẩm**.

### Case Study kiểm chứng khớp sự cố thực tế ngoài đời:
1. **Google (`google_play`):** Đỉnh bão **`22/06/2021`** (`11.443` BL, `6.753` chê, **`Z-score = 2.003,17`**) • N-gram: **`"sửa lỗi"`, `"cập_nhật xong"`, `"google liên_tục"`, `"liên_tục dừng"`** → *Khớp chính xác sự cố sập app Google toàn cầu ngày 22/06/2021!*
2. **Facebook (`google_play`):** Đỉnh bão **`05/03/2024`** (`10.060` BL, `7.511` chê, **`Z-score = 1.139,56`**) • N-gram: **`"tài khoản"`, `"xác_nhận danh tính"`, `"khóa tài"`** → *Khớp chính xác sự cố sập & đăng xuất hàng loạt Meta toàn cầu ngày 05/03/2024!*

---

## SLIDE 17 — GIAO DIỆN NGƯỜI DÙNG CUỐI (FRONTEND) & DATA OPS (STREAMLIT)
- **Web Người dùng cuối (Frontend tách biệt trên Vercel qua FastAPI):**
  - Tìm kiếm không dấu + đề xuất nhanh (autocomplete), lọc theo Nền tảng / Thể loại / Cụm K-Means.
  - Hồ sơ App chuyên sâu: Trust Score, 8 Khía cạnh, cụm từ Khen/Chê N-gram, biểu đồ Xu hướng tích lũy & chấm đỏ ngày bão Anomaly, so sánh 2–4 App, kiểm thử NLP trực tiếp.
- **Trung tâm Giám sát Data Ops (`Streamlit` 4 Tab):**
  - Giám sát sống HDFS / Kafka / MongoDB, dung lượng 3 tầng, luồng Streaming realtime, nạp file Parquet ngoài luồng (tới 4 GB), chạy Batch NLP / Data Mining / Cắt gọn MongoDB 1 chạm.
- *[Gợi ý hình ảnh: Chụp 2 ảnh giao diện đẹp nhất — Trang Hồ sơ App (có K-Means + N-gram + Biểu đồ) và Tab Hạ tầng Data Ops]*

---

# PHẦN 4: TRIỂN KHAI CỤM 3 MÁY, KIỂM THỬ & HƯỚNG PHÁT TRIỂN

## SLIDE 18 — TRIỂN KHAI CỤM PHÂN TÁN 4 TẦNG TRÊN 3 MÁY (TAILSCALE — \$0)
| Máy (IP Tailscale) | HDFS | Spark Standalone | MongoDB `rs0` | Kafka KRaft |
| :--- | :--- | :--- | :--- | :--- |
| **Máy 1 (`100.84.230.46`)** | NameNode + DataNode 1 (`1.300` blocks) | Master (`:7077`) + Worker 1 (`4c/4GB`) | **PRIMARY** (`priority: 2`) | Node 1 (Follower) |
| **Máy 2 (`100.65.251.16`)** | DataNode 2 (`635` blocks) | Worker 2 (`4c/4GB`) | **SECONDARY** (`health: 1`) | Node 2 (**Leader**) |
| **Máy 3 (`100.94.158.70`)** | DataNode 3 (`665` blocks) | Worker 3 (`4c/2GB`) | **SECONDARY** (`health: 1`) | Node 3 (Follower) |

- **Tổng tài nguyên cụm:** `3 DataNodes` (`1,72 TB` capacity, `0` block thiếu, `635 + 665 = 1.300` khớp tuyệt đối) • `3 Spark Workers` (`12 Cores / 10 GB RAM`) • `3 MongoDB Voting Nodes` • `3 Kafka Brokers` (`Lag = 0`).
- *[Gợi ý hình ảnh: Chụp ghép Spark Master UI `:8080` (3 Workers ALIVE) + HDFS UI `:9870` (3 DataNodes)]*

---

## SLIDE 19 — KIỂM THỬ 1: TỐI ƯU SMALL FILES & TOÀN VẸN KHỬ TRÙNG LẶP
### Tối ưu HDFS Small Files (`--compact-silver` Atomic Swap)
| Chỉ số | Trước Compaction | Sau Compaction | Cải thiện |
| :--- | :---: | :---: | :---: |
| **Số file Parquet Silver** | `30.575` files | **`398` files** | **Giảm `98,7%`** |
| **Số block DataNode Máy 1** | `31.352` blocks | **`1.300` blocks** | **Giảm `95,9%`** |
| **Số bản ghi bảo toàn** | `34.656.014` | **`34.656.014`** | **Khớp 100%** |

### Kiểm chứng Toàn vẹn Khử trùng lặp & Unit Tests
- **Deduplication trên cụm Spark 3 Worker:** `1.000` bản ghi đầu vào (chèn `50` bản ghi trùng `record_id`) → đầu ra chính xác **`950` bản ghi duy nhất (`PASS`)**.
- **Bộ Kiểm thử Tự động:** **24/24 PASS** (`test_mongo` 6/6 • `test_hdfs_spark_system` 4/4 • `test_data_mining` 3/3 • `test_nlp_pipeline` 11/11).

---

## SLIDE 20 — KIỂM THỬ 2: MỞ RỘNG NGANG SPARK (HORIZONTAL SCALING)
- **Bài toán đo:** Quét và tổng hợp (`groupBy("source_domain", "sentiment_label")`) trên **toàn bộ `34.656.014` bản ghi HDFS Silver** qua mạng Tailscale.

| Cấu hình cụm Spark | Tổng dòng quét | Thời gian | Thông lượng | Tăng tốc |
| :--- | :---: | :---: | :---: | :---: |
| **1 Worker (`4 cores`)** | `34.656.014` | `24,46 giây` | `1.416.844 dòng/giây` | `1,00×` |
| **3 Workers (`12 cores`)** | `34.656.014` | **`16,39 giây`** | **`2.114.461 dòng/giây`** | **`1,49×` (+49%)** |

- **Thông lượng NLP phân tán (`mapInPandas` + Arrow, `local[4]`):** `30.000` bình luận Tiki trong **`13,62 – 14,96 giây`** (**`~2.100 BL/giây`**).
- **Streaming End-to-End & Distributed Lock:** Khóa phân tán MongoDB chặn xung đột ghi HDFS chính xác (`3,59s`); luồng `50` bình luận qua Kafka 3-Node (`0,13s` produce / `0,74s` consume) → Spark NLP → HDFS + MongoDB `rs0` đạt khớp **`100%` (`50/50`)**.
- **Nhận xét kỹ thuật:** Trên mạng VPN gia đình (Tailscale WAN), băng thông truyền chéo block giữa các laptop (ví dụ `2W` đọc `35,39M` dòng mất `152,79s` khi mạng relay/chậm) là yếu tố giới hạn tốc độ chính — không phải CPU.

---

## SLIDE 21 — KIỂM THỬ 3: HIỆU NĂNG PHỤC VỤ MONGODB & CHỊU TẢI FASTAPI
### Độ trễ truy vấn MongoDB `rs0` (sau khi tối ưu Compound Index & Aggregation)
- Anomaly Alerts: **`8,23 ms`** • Timeline `365 ngày` (trên **`4,18M` docs**): **`10,15 ms`** • Tìm kiếm không dấu: **`44,01 ms`** • K-Means Clusters: **`57,51 ms`** • Tổng quan `$group`: **`58,85 ms`**.

### Chịu tải đồng thời FastAPI (`10` luồng × `50` request / endpoint, `0%` lỗi)
| Endpoint | P50 (ms) | P95 (ms) | Thông lượng (RPS) |
| :--- | :---: | :---: | :---: |
| `GET /api/insights/clusters` | `34,43` | `40,40` | **`268,8 req/s`** |
| `GET /api/insights/anomalies` | `39,08` | `46,43` | **`233,3 req/s`** |
| `GET /api/overview` | `41,48` | `51,26` | **`220,1 req/s`** |
| `GET /api/apps?q=lien+quan` | `103,66` | `163,23` | **`83,1 req/s`** |
| `GET /api/apps/{id}/timeline` | `153,28` | `265,82` | **`56,8 req/s`** |

- **Bảo mật API:** Rate Limit `POST /api/nlp/analyze` (`20/20` đầu `HTTP 200`, request `#21` → **`HTTP 429 PASS`**) + đầy đủ 3 **Security Headers**.

---

## SLIDE 22 — KIỂM THỬ 4: KHẢ NĂNG CHỊU LỖI CỤM 4 TẦNG (CHAOS TEST — ĐÃ BẤM GIỜ THỰC TẾ)
| Thành phần giả lập sập | Hành động thử nghiệm | Kết quả phục hồi & Thời gian đo thực tế |
| :--- | :--- | :--- |
| **MongoDB Primary (Máy 1)** | `docker stop nhom12-mongo-rs` | **Máy 3 (`100.94.158.70`) tự bầu lên `PRIMARY` sau `3,80s`**, truy vấn sống OK sau **`3,83s`** (đủ **`11.142` thực thể**); bật lại rejoin sau **`3,05s`** |
| **Kafka Broker 1 (Máy 1)** | `docker stop nhom12-kafka-rs` | 2 Broker còn lại giữ Quorum `2/3`, gửi/nhận **`50/50` tin nhắn (`acks=all`, `0` mất gói)** trong `0,22s / 1,16s`; bật lại bắt kịp **`Lag = 0` sau `10,95s`** |
| **HDFS DataNode 1** | Tắt riêng `DataNode` (giữ `NameNode`) | Đọc ngay **`233.170` dòng** từ 2 DataNode còn lại (**`0` gián đoạn**, `11,50s`), `fsck HEALTHY` / **`Missing = 0`** (`9.352/9.352` blocks); bật lại rejoin sau **`7,23s`** |
| **Spark Worker 1** | Tắt nóng `Worker + Executor` ở giây `+4s` giữa job | Master tự bắt `Lost executor 2`, dồn task sang 2 Worker còn lại, job **`SUCCEEDED` đủ `2.011.818` dòng (`0` lỗi)**; bật lại rejoin sau **`6,15s`** |

---

## SLIDE 23 — HƯỚNG PHÁT TRIỂN & CẢI TIẾN
*(Trình bày dạng bảng 3 cột minh bạch & chuyên nghiệp)*

| Hạng mục | Cơ sở hiện tại | Hướng mở rộng tiếp theo |
| :--- | :--- | :--- |
| **Độ sẵn sàng Master (HA)** | 3 node cho DataNode/Worker/Mongo/Kafka; 1 NameNode & 1 Spark Master | Triển khai **HDFS HA NameNode** (JournalNode) & **Spark HA Master** |
| **Định dạng Data Lake** | Parquet thuần + Distributed Lock + Atomic Swap Compaction | Chuyển sang **Delta Lake / Apache Iceberg** hỗ trợ ACID & `MERGE INTO` |
| **Mô hình AI / NLP** | SVM 3 lớp (`~2.100 BL/s` trên CPU laptop) + 8 khía cạnh | Nâng cấp lên **PhoBERT / Transformer** trên cụm GPU để tăng hiểu ngữ cảnh sâu |
| **Tầng Web Public (24/7)** | FastAPI trên Máy 1 + Cloudflare Quick Tunnel | Chạy FastAPI trên ≥2 máy + **Cloudflare Named Tunnel** (tên miền cố định, HA tự chuyển tải) |
| **Giám sát (Observability)** | Streamlit DevOps Dashboard + `pipeline_runs` | Tích hợp **Prometheus + Grafana** cảnh báo tự động Kafka Lag, RAM/Disk & P95 API |

---

## SLIDE 24 — KẾT LUẬN & CẢM ƠN
- **Tóm tắt thành tựu:** Hoàn thiện hệ thống **ReviewPulse** xử lý **35,38 triệu+ đánh giá / 11.142 ứng dụng & sản phẩm** trên cụm **phân tán đủ 4 tầng (HDFS + Spark + Kafka KRaft + MongoDB `rs0`)** với chi phí **\$0**, tích hợp trọn bộ **NLP tiếng Việt + 3 bài toán Data Mining** đã kiểm chứng bằng số liệu định lượng & sự cố thực tế.
- **Demo trực tiếp & Q&A** — *Cảm ơn Thầy/Cô và các bạn đã lắng nghe!*
