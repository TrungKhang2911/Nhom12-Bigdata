# BÁO CÁO HỆ THỐNG HIỆN TẠI — NHÓM 12 BIG DATA (IT4931)

**Hệ thống Tra cứu, Đánh giá Ứng dụng bằng NLP & Trực quan hóa Dữ liệu Lớn**  
*Nhánh phát triển: `feature/hdfs-spark-app-system` • Cập nhật: 2026-12-09*

---

## 1. Tổng quan & Quy mô Dữ liệu Thực tế

Hệ thống thu thập, lưu trữ phân tán, phân tích cảm xúc tiếng Việt bằng học máy (NLP SVM 3 lớp + trích xuất 8 khía cạnh) và phục vụ tra cứu trực quan cho hàng nghìn ứng dụng di động & thương mại điện tử (Google Play, App Store, Tiki).

### Quy mô đã xử lý và kiểm chứng thực tế trên cụm
| Chỉ số | Quy mô hiện tại | Ghi chú |
|---|---:|---|
| **Tổng bình luận đã chạy NLP (HDFS Silver)** | **31,513,469** | `29,526,941` Google Play + `1,986,528` App Store |
| **Tổng ứng dụng được chấm điểm (`entities`)** | **9,213** | `7,780` Google Play + `1,433` App Store |
| **Chuỗi thời gian theo ngày (`daily_metrics`)** | **3,454,225** | Phục vụ biểu đồ xu hướng điểm sao & cảm xúc |
| **Bình luận mẫu hiển thị (`reviews`)** | **894,929** | Đã tối ưu giới hạn `≤ 200` bình luận hữu ích/mới nhất mỗi App |
| **Dung lượng MongoDB Serving (Đĩa + Index)** | **1,155.97 MB** | `845.94 MB` dữ liệu nén + `310.03 MB` index |
| **Lịch sử vận hành (`pipeline_runs`)** | **84 đợt** | Ghi nhận đầy đủ cả luồng Batch ETL lẫn Streaming Micro-batch |

---

## 2. Kiến trúc Tổng thể Hệ thống (Lambda / Medallion)

Hệ thống kết hợp **Batch Processing** (xử lý hàng triệu bình luận nạp theo lô Parquet) và **Near Real-Time Streaming** (tự động cập nhật bình luận mới qua Kafka → Spark Structured Streaming), đặt trên nền tảng lưu trữ phân tán **Hadoop HDFS 3.3.6 (3 tầng Bronze / Silver / Gold)** và tầng phục vụ tốc độ cao **MongoDB Local**.

```mermaid
flowchart LR
    subgraph Sources["1. Nguồn Dữ liệu"]
        GP["Google Play"]
        AS["App Store"]
        TK["Tiki"]
        EXT["File Parquet ngoài luồng<br/>(data/incoming)"]
    end

    subgraph Ingest["2. Thu thập & Đẩy dữ liệu"]
        PROD["Adaptive Periodic Producer<br/>(periodic_producer.py)"]
        UP["WebHDFS Uploader<br/>(hdfs_uploader.py)"]
        KAFKA["Apache Kafka<br/>topic: raw_reviews"]
    end

    subgraph Process["3. Xử lý Phân tán (PySpark 3.5.1 + NLP SVM)"]
        BATCH["Spark Incremental Batch<br/>(spark_batch_job.py)<br/>+ .batch_running.lock"]
        STREAM["Spark Structured Streaming<br/>(spark_streaming_job.py)<br/>trigger 30s + coalesce(1)"]
    end

    subgraph Lake["4. Lưu trữ Phân tán HDFS 3.3.6 (Tailscale Cluster)"]
        BRONZE["Bronze Zone<br/>/nhom12/bronze/reviews"]
        SILVER["Silver Zone (NLP)<br/>/nhom12/silver/reviews<br/>partition: source_domain, year_month"]
        GOLD["Gold Zone (Aggregated)<br/>/nhom12/gold/*"]
    end

    subgraph Serving["5. Phục vụ & Trực quan hóa"]
        MONGO["MongoDB 7.0 Local<br/>entities • daily_metrics<br/>reviews (<=200/app) • bronze_manifest"]
        UI["Streamlit DevOps & Analytics UI<br/>(src/ui/app.py — 4 Tabs)"]
    end

    GP & AS & TK --> PROD --> KAFKA --> STREAM
    EXT --> UP --> BRONZE
    BRONZE --> BATCH --> SILVER --> GOLD
    STREAM --> BRONZE
    STREAM --> SILVER
    GOLD --> MONGO
    SILVER --> MONGO
    STREAM --> MONGO
    MONGO --> UI
    BRONZE -.-> UI
```

---

## 3. Cấu trúc Thư mục Dự án

```text
Nhom12-Bigdata/
├── start_project.ps1              # Khởi động toàn bộ hệ thống bằng 1 lệnh (Docker, HDFS, Producer, Streaming, UI)
├── stop_project.ps1               # Tắt an toàn toàn bộ tiến trình, HDFS & Docker (không mất dữ liệu)
├── docker-compose.yml             # MongoDB 7.0 Local, Zookeeper, Apache Kafka
├── requirements.txt               # Thư viện Python chính (PySpark, Kafka, MongoDB, Streamlit, NLP)
├── requirements-crawler.txt       # Thư viện bổ sung cho crawler
├── .env.example                   # Mẫu cấu hình môi trường (HDFS, Spark, MongoDB, Adaptive Streaming)
├── .streamlit/config.toml         # Hỗ trợ upload file Parquet lớn tới 4 GB trên UI
├── config/
│   └── settings.py                # Quản lý cấu hình & thuật toán Adaptive Velocity Streaming
├── models/
│   └── 3_Max_Single_F1_SVM.pkl    # Mô hình NLP SVM 3 lớp (Tích cực / Trung tính / Tiêu cực)
├── src/
│   ├── ingestion/
│   │   ├── hdfs_uploader.py       # Đẩy/kiểm tra/chuẩn hóa Parquet lên HDFS qua WebHDFS REST API
│   │   ├── platform_crawler.py    # Crawler đa luồng (ThreadPoolExecutor + SQLite staging)
│   │   └── source_pages.py        # Adapter phân trang Google Play, App Store (RSS), Tiki
│   ├── processing/
│   │   ├── spark_session.py       # Khởi tạo SparkSession (D:\spark-temp, local[4], Arrow, HDFS)
│   │   ├── data_cleaner.py        # Chuẩn hóa 17 cột Unified, lọc trùng record_id, tạo year_month
│   │   ├── nlp_pipeline.py        # Tiền xử lý tiếng Việt + SVM 3 lớp + trích xuất 8 khía cạnh
│   │   ├── spark_batch_job.py     # Incremental Batch ETL, đọc Parquet lệch schema an toàn, Manifest, Lock
│   │   └── spark_streaming_job.py # Structured Streaming Kafka -> NLP -> Dual-Sink HDFS & MongoDB
│   ├── streaming/
│   │   ├── kafka_producer.py      # Gửi JSON bình luận vào Kafka (chuẩn hóa IPv4 127.0.0.1:9092)
│   │   └── periodic_producer.py   # Bộ lập lịch Adaptive Streaming theo Vận tốc + Độ mới + Backoff
│   ├── serving/
│   │   ├── mongo_client.py        # Upsert Gold/Silver, bronze_manifest, cắt gọn reviews (<=200/app)
│   │   └── query_service.py       # Truy vấn tra cứu App, biểu đồ ngày, nhật ký pipeline cho Web UI
│   └── ui/
│       ├── app.py                 # Giao diện chính 4 Tab (DevOps/HDFS, Explorer, Hồ sơ App, NLP Lab)
│       └── crawler_ui.py          # Giao diện điều khiển crawler đa luồng
├── docs/
│   ├── system_report.md           # Báo cáo hệ thống hiện tại (tài liệu này)
│   ├── hadoop_commands.txt        # Sổ tay lệnh vận hành Hadoop HDFS & Tailscale
│   └── crawlers.md                # Tài liệu hướng dẫn crawler
└── tests/                         # Bộ kiểm thử tự động (HDFS/Spark, NLP, MongoDB, Crawler)
```

---

## 4. Kiến trúc Lưu trữ Phân tán HDFS Multi-Node (Tailscale)

### 4.1. Cấu hình cụm phân tán
- **Nền tảng:** Apache Hadoop `3.3.6` + Eclipse Temurin JDK 8 (`64-bit`), chạy trên Windows kèm `winutils.exe` & `hadoop.dll`.
- **Mạng kết nối đa máy:** **Tailscale Mesh VPN** — cho phép các máy thành viên ở nhiều mạng/địa điểm khác nhau kết nối trực tiếp bằng IP cố định (`100.x.x.x`) mà không cần mở port router.
  - **Máy 1 (`100.84.230.46`):** NameNode (quản lý metadata, cổng RPC `9000`, Web UI `9870`) + DataNode 1 (cổng `9866`).
  - **Máy 2, Máy 3:** Chạy `hdfs datanode`, tự động kết nối vào NameNode qua Tailscale để lưu bản sao phân tán.
- **Chính sách nhân bản (`dfs.replication = 2`):**
  - Theo quy tắc **Local-first Block Placement** của HDFS, khi nạp/xử lý từ Máy 1, bản sao số 1 luôn nằm ở Máy 1 (giúp Máy 1 luôn tự chạy độc lập được kể cả khi Máy 2/3 tắt), bản sao số 2 tự động nhân bản theo pipeline TCP sang Máy 2/3 qua Tailscale.
  - Khi máy thành viên tắt rồi bật lại sau đó, NameNode tự phát hiện **Under-Replicated Blocks** và ra lệnh đồng bộ bổ sung tự động mà không cần upload lại.

### 4.2. Tổ chức 3 tầng Medallion trên HDFS (`/nhom12`)
| Tầng | Đường dẫn HDFS | Vai trò |
|---|---|---|
| **Bronze (Raw)** | `/nhom12/bronze/reviews/` | Lưu nguyên bản các file Parquet nạp vào + phần nối tiếp từ Streaming (`coalesce(1)`). Cho phép chạy lại toàn bộ NLP nếu đổi model AI. |
| **Silver (Clean + NLP)** | `/nhom12/silver/reviews/` | Dữ liệu đã làm sạch, khử trùng `record_id`, gắn nhãn cảm xúc + 8 khía cạnh, phân vùng theo `source_domain` và `year_month`. |
| **Gold (Aggregated)** | `/nhom12/gold/` | 3 bảng tổng hợp: `app_scorecards`, `app_aspect_metrics`, `daily_metrics`. |
| **Checkpoints** | `/nhom12/checkpoints/spark_streaming` | Lưu trạng thái Kafka offset của Spark Structured Streaming để tắt/bật lại không bị đọc trùng hoặc mất tin. |

---

## 5. Luồng Xử lý Dữ liệu, NLP & Streaming

### 5.1. Pipeline Batch / Incremental ETL (`spark_batch_job.py`)
1. **Đọc đa nguồn an toàn (`_read_bronze_safely`):** Đọc từng file Parquet riêng lẻ và ép kiểu thống nhất (`language` → `string`, `helpful_votes` → `bigint`, `rating` → `double`) trước khi `unionByName`, loại bỏ hoàn toàn lỗi lệch schema giữa App Store và Google Play.
2. **Xử lý tăng dần (Incremental):** Dùng `LEFT ANTI JOIN` theo `record_id` giữa Bronze và Silver — chỉ chạy NLP trên các bình luận mới.
3. **NLP tiếng Việt phân tán (`mapInPandas` + Apache Arrow):**
   - Tiền xử lý Teencode, chuẩn hóa dấu, lọc spam/rác/gõ phím vô nghĩa.
   - Phân loại cảm xúc **3 lớp** (`Positive`, `Neutral`, `Negative`) bằng mô hình SVM (`3_Max_Single_F1_SVM.pkl`) và tính điểm tin cậy tổng hợp **Trust Score (0–100)** cùng độ lệch Sao–Lời (`rating_sentiment_gap`).
   - Trích xuất **8 khía cạnh**: *Hiệu năng/Lag, Giao diện/UX, Tính năng, Thanh toán/Giá, Hỗ trợ KH, Cập nhật/Lỗi, Bảo mật/Tài khoản, Quảng cáo*.
4. **Tối ưu bộ nhớ & chống xung đột:**
   - Chuyển đĩa tạm Spark sang `D:\spark-temp` (tránh đầy ổ `C:`), giới hạn `local[4]`, `maxPartitionBytes = 64 MB`, và gọi `.sortWithinPartitions("source_domain", "year_month")` trước khi ghi Silver (giảm >20x RAM lúc ghi).
   - Tạo khóa `.batch_running.lock` trong suốt thời gian ghi Silver/Gold để Streaming tự tạm chờ, chống lỗi xóa nhầm `_temporary/`.
   - Tự ghi nhận file đã xử lý vào `bronze_manifest` và hỗ trợ cờ `--all-unprocessed` để chạy lần lượt từng file chưa NLP.

### 5.2. Luồng Adaptive Velocity Streaming (`periodic_producer.py` → Kafka → `spark_streaming_job.py`)
- **Tự động điều chỉnh chu kỳ quét theo từng App:** Tính dựa trên vận tốc bình luận thực tế (`reviews_per_day`), độ mới (`days_since_last_review`) và backoff khi quét rỗng (`1.5x`), trong biên `10 phút → 7 ngày`, giới hạn quota `15` app/nền tảng/lượt để tránh bị chặn API.
- **Dual-Sink Micro-batch (30 giây/lượt):** Chạy NLP trên các bình luận mới → ghi `coalesce(1)` vào HDFS Bronze & Silver → tính lại Gold riêng cho các App có biến động → cập nhật tức thì sang MongoDB Serving.

---

## 6. Tầng Phục vụ MongoDB & Giao diện Streamlit

### 6.1. Thiết kế MongoDB Serving (`sentiment`)
- `entities` (`9,213` docs): Hồ sơ tổng hợp từng App (điểm sao, Trust Score, phân bố 3 cảm xúc, 8 khía cạnh, lịch Adaptive Streaming).
- `daily_metrics` (`3,454,225` docs): Thống kê theo ngày phục vụ vẽ biểu đồ lịch sử tức thì.
- `reviews` (`894,929` docs): Bình luận mẫu có chữ để người dùng đọc trên UI, giới hạn mặc định **`SERVING_REVIEWS_PER_APP=200`** (ưu tiên `helpful_votes` cao nhất & mới nhất) kèm hàm `trim_serving_reviews_per_app()` và nút cắt gọn trực tiếp trên giao diện.
- `bronze_manifest` & `pipeline_runs`: Theo dõi trạng thái NLP của từng file Bronze và nhật ký mọi đợt chạy.

### 6.2. Giao diện Web (`src/ui/app.py` — 4 phân hệ)
1. **⚡ Hạ tầng & Vận hành (DevOps):** Theo dõi trạng thái HDFS/Kafka/MongoDB, so sánh dung lượng 3 tầng, luồng Streaming trực tiếp (giờ VN UTC+7), bảng lịch Adaptive, nạp file Parquet (kéo-thả tới 4 GB hoặc Browse Windows), bảng trạng thái file Bronze (`✅ Đã chạy NLP` / `⏳ Chưa chạy NLP`), và chạy PySpark Batch qua **`subprocess` độc lập**.
2. **🔍 Khám phá & Xếp hạng App:** Tìm kiếm, lọc theo nền tảng/thể loại, bản đồ tương quan Điểm sao vs. % Tích cực NLP.
3. **📊 Hồ sơ Đánh giá Chuyên sâu 1 App:** Scorecard tổng hợp, biểu đồ Radar/Bar 8 khía cạnh, biểu đồ xu hướng theo ngày và trình duyệt bình luận lọc theo cảm xúc/khía cạnh.
4. **🧪 Phòng Thử Nghiệm NLP:** Nhập bất kỳ câu tiếng Việt nào để kiểm chứng trực tiếp tiền xử lý, nhãn SVM và bóc tách khía cạnh.

---

## 7. Vận hành & Kiểm thử

- **Khởi động toàn bộ hệ thống (1 lệnh):** `.\start_project.ps1`
- **Tắt an toàn toàn bộ hệ thống (1 lệnh):** `.\stop_project.ps1`
- **Chạy NLP riêng 1 file hoặc lần lượt các file chưa xử lý:**
  ```powershell
  # Chạy lần lượt tất cả file chưa NLP trên HDFS Bronze
  .\.venv\Scripts\python.exe -m src.processing.spark_batch_job --all-unprocessed --max-serving-reviews-per-app 200
  ```
- **Kiểm thử tự động:** `tests/test_hdfs_spark_system.py` (**4/4 PASS**), `tests/test_nlp_pipeline.py` (**25/25 PASS**), `tests/test_mongo.py`, `tests/test_platform_crawler.py`.

---

## 8. Đánh giá & Hướng Phát triển Tiếp theo

- **Ưu điểm đạt được:** Xử lý thành công **>31.5 triệu bình luận / 9,213 app** trên phần cứng laptop + cụm HDFS Tailscale; kiến trúc đầy đủ Batch + Streaming + Medallion 3 tầng + NLP tiếng Việt; vận hành gọn bằng 1 lệnh và đã giải quyết triệt để các lỗi tràn đĩa `C:`, OOM 16 luồng, xung đột `_temporary/`, lệch schema Parquet và chết Py4J trên Streamlit.
- **Hướng mở rộng tương lai:**
  1. Bổ sung job **Compaction** định kỳ gộp các file `part-*` nhỏ của Streaming trên HDFS Bronze/Silver.
  2. Tách giao diện người dùng cuối (End-User Web App bằng FastAPI + React/Next.js) riêng khỏi bảng điều khiển DevOps.
  3. Nâng cấp mô hình NLP từ SVM sang PhoBERT / Transformer trên GPU khi mở rộng cụm tính toán.
