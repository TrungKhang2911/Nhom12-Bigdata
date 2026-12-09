# Hệ Thống Tra Cứu & Đánh Giá Ứng Dụng Dựa Trên Bình Luận Khách Hàng (Nhóm 12 – IT4931)

Đồ án môn học **IT4931 – Lưu trữ và Xử lý Dữ liệu lớn (HUST)**: Xây dựng hệ thống thu thập, lưu trữ phân tán trên **Hadoop HDFS 3.3.6**, xử lý phân tán & phân tích cảm xúc tiếng Việt bằng **PySpark + NLP SVM 3 lớp**, tự động cập nhật luồng đánh giá mới qua **Apache Kafka (Adaptive Streaming)** và phục vụ tra cứu/trực quan hóa tốc độ cao trên **MongoDB 7.0 Local + Streamlit**.

---

## 1. Kiến trúc Hệ thống (Lambda + Medallion trên HDFS)

```text
  [Crawler Đa Luồng / File Parquet Thành Viên]        [Adaptive Streaming Producer]
       (google_play.parquet - 1.8M+ dòng)              (Chu kỳ 10p / 30p / 120p tùy quy mô App)
                       │                                               │
            hdfs_uploader.py (-put)                         chỉ gửi bình luận mới
                       ▼                                               ▼
┌─────────────────────────────────────────────┐          ┌───────────────────────────┐
│     Hadoop HDFS 3.3.6 (1 máy -> Tailscale)  │          │ Apache Kafka (raw_reviews)│
│                                             │          └─────────────┬─────────────┘
│  • /nhom12/bronze/reviews/ (Parquet 17 cột) │◄── append ─────────────┤
│  • /nhom12/silver/reviews/ (Đã gán nhãn NLP)│◄── append ─────┐       │
│  • /nhom12/gold/*          (Bảng tổng hợp)  │◄── overwrite ──┤       ▼
└──────────────────────┬──────────────────────┘                │  [PySpark Structured]
                       │                                       │  [  Streaming Job   ]
                       ▼                                       │       │
        [PySpark Incremental Batch Job]                        │       │
        (LEFT ANTI JOIN record_id + mapInPandas SVM NLP)───────┴───────┼───────┐
                       │                                                       │
                       ▼                                                       ▼
┌────────────────────────────────────────────────────────────────────────────────────┐
│                    MongoDB 7.0 Local — Serving Layer (Database: sentiment)         │
│  • entities      : Hồ sơ App + Điểm Tin Cậy NLP + 8 Khía cạnh + Lịch Adaptive      │
│  • daily_metrics : Chuỗi thời gian cảm xúc & điểm sao theo từng ngày               │
│  • reviews       : Kho bình luận có nội dung đã gán nhãn cảm xúc & khía cạnh       │
│  • pipeline_runs & rejected_records : Nhật ký giám sát các đợt Batch & Streaming   │
└──────────────────────────────────────────┬─────────────────────────────────────────┘
                                           │
                                           ▼
              [Giao diện Web Streamlit: src/ui/app.py (4 phân hệ)]
   (1. Tra cứu & Xếp hạng • 2. Hồ sơ 1 App • 3. Quản trị HDFS/Streaming • 4. Live NLP)
```

### Điểm nổi bật của kiến trúc
1. **HDFS Medallion Data Lake (`Bronze → Silver → Gold`):** Lưu trữ bền vững toàn bộ hàng triệu bản ghi đánh giá theo các Block `128 MB`, sẵn sàng mở rộng từ **1 máy đơn** sang **cụm nhiều máy qua Tailscale** chỉ bằng việc đổi biến `HDFS_NAMENODE_URI` trong `.env`.
2. **Nạp dữ liệu Parquet ngoài luồng (Incremental `LEFT ANTI JOIN`):** Khi nạp thêm file `.parquet` mới (tự crawl hoặc gộp từ máy thành viên khác), Spark tự đối chiếu khóa `record_id` với tầng Silver trên HDFS để **chỉ chạy NLP trên những dòng mới**, không tốn thời gian xử lý lại hàng triệu dòng cũ.
3. **Adaptive Streaming phụ thuộc quy mô bình luận:** Hệ thống tự phân tầng tần suất quét Kafka cho từng sản phẩm dựa trên tổng số đánh giá:
   - **App lớn (`>= 100.000` bình luận):** quét mỗi **10 phút**.
   - **App vừa (`10.000 – 99.999` bình luận):** quét mỗi **30 phút**.
   - **App nhỏ (`< 10.000` bình luận):** quét mỗi **120 phút**.
4. **NLP Tiếng Việt Đa Ngành (`SentimentNLPPipeline`):** Chuẩn hóa teencode, lọc bình luận rỗng/spam/gõ phím rác trên từ điển 70.000 từ, phân loại **SVM 3 lớp** (`Positive`, `Neutral`, `Negative`) qua `mapInPandas` và bóc tách **8 nhóm khía cạnh** (`hiệu năng & ổn định`, `tính năng & giao diện`, `chất lượng`, `dịch vụ`, `giá cả`...).

---

## 2. Cấu trúc Thư mục Chính

```text
Nhom12-Bigdata/
├── config/
│   └── settings.py                        # Cấu hình tập trung HDFS, Spark, Kafka, MongoDB, Adaptive Streaming
├── models/
│   └── 3_Max_Single_F1_SVM.pkl            # Mô hình phân loại cảm xúc SVM 3 lớp
├── src/
│   ├── ingestion/
│   │   ├── platform_crawler.py            # Crawler đa nền tảng đa luồng xuất Parquet chuẩn 17 cột
│   │   ├── hdfs_uploader.py               # Kiểm tra HDFS, chuẩn hóa schema & đẩy Parquet lên HDFS Bronze
│   │   └── ...                            # Các adapter nguồn (Google Play, App Store, Tiki)
│   ├── streaming/
│   │   ├── kafka_producer.py              # Producer gửi sự kiện vào Kafka
│   │   └── periodic_producer.py           # Bộ điều phối quét định kỳ thích ứng theo quy mô bình luận
│   ├── processing/
│   │   ├── spark_session.py               # Khởi tạo SparkSession tối ưu cho HDFS + Arrow + Kafka
│   │   ├── schema_mappers/unified_schema.py
│   │   ├── data_cleaner.py                # Làm sạch, chuẩn hóa kiểu dữ liệu & tách ngày/tháng
│   │   ├── vn_text_preprocessor.py        # Chuẩn hóa văn bản & teencode tiếng Việt
│   │   ├── nlp_pipeline.py                # Pipeline NLP SVM 3 lớp + 8 khía cạnh + wrapper mapInPandas
│   │   ├── spark_batch_job.py             # Luồng Batch & Incremental ETL (HDFS Bronze -> Silver/Gold -> Mongo)
│   │   └── spark_streaming_job.py         # Luồng Structured Streaming (Kafka -> HDFS & Mongo)
│   ├── serving/
│   │   ├── mongo_client.py                # Upsert idempotent & kiểm tra kết nối MongoDB
│   │   └── query_service.py               # Truy vấn tốc độ cao phục vụ tìm kiếm, xếp hạng & biểu đồ
│   └── ui/
│       ├── app.py                         # Hệ thống Web chính: Tra cứu, Chấm điểm NLP & Quản trị HDFS
│       └── crawler_ui.py                  # Giao diện quản lý hàng đợi Crawl đa luồng (Pause/Resume)
├── scripts/
│   ├── run_batch_pipeline.ps1             # Script 1 chạm chạy trọn luồng HDFS + Batch Spark NLP + MongoDB
│   └── run_streaming_pipeline.ps1         # Script 1 chạm chạy luồng Kafka + Adaptive Streaming
├── docs/
│   └── hadoop_commands.txt                # Sổ tay câu lệnh vận hành Hadoop HDFS & cụm Tailscale
├── docker-compose.yml                     # Hạ tầng cục bộ: MongoDB 7.0, Apache Kafka, Zookeeper
└── init_mongo.py                          # Khởi tạo 7 collections, ESR index & JSON Schema Validation
```

---

## 3. Hướng dẫn Chạy & Tắt Hệ thống (Windows PowerShell)

### Chạy & Tắt toàn bộ hệ thống chỉ bằng 1 lệnh duy nhất (Khuyên dùng)b
> Hệ thống tự động mở Docker Desktop (nếu chưa bật), khởi động MongoDB + Kafka, bật Hadoop HDFS và chờ thoát SafeMode, bật Adaptive Producer + Spark Structured Streaming, và mở giao diện Web tại `http://localhost:8501`. Dữ liệu cũ luôn được giữ nguyên, **không cần nạp lại từ đầu**.

```powershell
# Bật trọn gói toàn bộ dự án (Docker + HDFS + Adaptive Streaming + Web UI):
.\start_project.ps1

# (Tùy chọn) Chỉ bật MongoDB + HDFS + Web UI (không bật Streaming):
.\start_project.ps1 -NoStreaming

# (Tùy chọn) Bật kèm giao diện Crawl dữ liệu đa luồng tại http://localhost:8502:
.\start_project.ps1 -WithCrawlerUI

# Tắt an toàn toàn bộ hệ thống (Web + Streaming + HDFS + Docker, GIỮ NGUYÊN 100% dữ liệu):
.\stop_project.ps1
```

### Yêu cầu môi trường
- **Python 3.10.x** (sử dụng `.venv` trong thư mục dự án).
- **Java JDK 8** (`D:\Java\jdk8`) & **Apache Hadoop 3.3.6** (`D:\hadoop-3.3.6` kèm `winutils.exe` / `hadoop.dll`).
- **Docker Desktop** (chạy MongoDB 7.0, Kafka và Zookeeper cục bộ).

### Các lệnh nâng cao (chỉ dùng khi nạp dữ liệu lần đầu hoặc chạy lẻ từng phần)
```powershell
# 1. Nạp dữ liệu lần đầu tiên (đẩy toàn bộ Parquet local lên HDFS Bronze -> chạy PySpark Batch NLP -> MongoDB):
.\scripts\run_batch_pipeline.ps1

# 2. Chạy thử 1 chu kỳ Streaming ngay lập tức (bỏ qua thời gian chờ lịch hẹn):
.\scripts\run_streaming_pipeline.ps1 -Once -ForceAll

# 3. Chỉ đồng bộ lại MongoDB từ tầng HDFS Silver có sẵn (không chạy lại NLP):
.\.venv\Scripts\python.exe -m src.processing.spark_batch_job --sync-mongo-only --max-serving-reviews-per-app 3000
```

---

## 4. Hướng dẫn Mở rộng Dữ liệu & Thêm Máy Mới vào Cụm

### 4.1. Nạp thêm file Parquet ngoài luồng (tự crawl thêm hoặc gộp từ thành viên khác)
- **Cách 1 (Trên Web UI):** Mở **Tab 1 (`🛠️ 1. Giám sát Hạ tầng, 3 Tầng Dữ liệu & Streaming`)** → mục **📥 5. Nạp Thêm Dữ Liệu Parquet Ngoài Luồng**, chọn file `.parquet` (hoặc chép file vào `data/incoming/`) → bấm **1️⃣ Đẩy Parquet lên HDFS Bronze** → bấm **2️⃣ Chạy PySpark Incremental NLP**.
- **Cách 2 (Bằng dòng lệnh):**
  ```powershell
  .\.venv\Scripts\python.exe -m src.ingestion.hdfs_uploader --file D:\path\to\google_play_son.parquet
  .\.venv\Scripts\python.exe -m src.processing.spark_batch_job
  ```
  *(Spark chỉ chạy NLP cho các bản ghi mới chưa có trong tầng Silver và tự động đăng ký các App mới vào lịch Adaptive Streaming).*

### 4.2. Kết nối thêm máy thành viên mới vào cụm HDFS qua Tailscale
Không cần sửa bất kỳ dòng code nào:
1. Cài Tailscale trên các máy vào chung mạng Tailnet, mở Firewall các cổng `9000, 9870, 9864, 9866, 9867` (xem chi tiết trong [docs/hadoop_commands.txt](docs/hadoop_commands.txt)).
2. Đổi 1 dòng trong `.env`:
   ```env
   HDFS_NAMENODE_URI=hdfs://<IP-Tailscale-May-Master>:9000
   ```
3. Trên máy thành viên mới: trỏ `core-site.xml` về IP Master và chạy `D:\hadoop-3.3.6\bin\hdfs.cmd datanode`.

---

## 5. Chạy Kiểm thử Tự động (Unit & Integration Tests)
```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```
