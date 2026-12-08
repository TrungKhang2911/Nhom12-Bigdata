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

## 3. Hướng dẫn Chạy Hệ thống (Windows PowerShell)

### Yêu cầu môi trường
- **Python 3.10.x** (sử dụng `.venv` trong thư mục dự án).
- **Java JDK 8** (`D:\Java\jdk8`) & **Apache Hadoop 3.3.6** (`D:\hadoop-3.3.6` kèm `winutils.exe` / `hadoop.dll`).
- **Docker Desktop** (chạy MongoDB 7.0, Kafka và Zookeeper cục bộ).

### Bước 1: Khởi chạy trọn gói dữ liệu Parquet lên HDFS → PySpark NLP → MongoDB
```powershell
# Cách tự động bằng 1 lệnh (bật MongoDB + bật HDFS + đẩy Parquet + chạy Spark Incremental NLP):
.\scripts\run_batch_pipeline.ps1

# (Tùy chọn) Nếu muốn chạy kiểm thử nhanh trên 20.000 dòng đầu tiên trước khi chạy toàn bộ 1,8 triệu dòng:
.\scripts\run_batch_pipeline.ps1 -SampleLimit 20000
```

### Bước 2: Mở Giao diện Web Tra cứu & Đánh giá Ứng dụng
```powershell
.\.venv\Scripts\streamlit.exe run src\ui\app.py
```

### Bước 3: Bật cơ chế Adaptive Streaming tự cập nhật qua Kafka
```powershell
# Chạy liên tục ở chế độ nền (tự động quét các App đến hạn 10p / 30p / 120p):
.\scripts\run_streaming_pipeline.ps1

# Hoặc chạy kiểm thử 1 chu kỳ Streaming duy nhất rồi tự dừng:
.\scripts\run_streaming_pipeline.ps1 -Once -ForceAll
```

### Mở lại hệ thống ở các lần sau (KHÔNG cần nạp lại dữ liệu)
```powershell
# 1. Bật MongoDB Local (dữ liệu cũ trong volume vẫn còn nguyên)
docker compose up -d mongodb

# 2. (Tùy chọn) Bật lại HDFS nếu muốn xem Web UI 9870 / nạp thêm file / chạy Streaming
D:\hadoop-3.3.6\sbin\start-dfs.cmd

# 3. Mở giao diện Web Tra cứu & Đánh giá App
.\.venv\Scripts\streamlit.exe run src\ui\app.py

# (Tùy chọn) Mở giao diện Crawl dữ liệu đa luồng riêng
.\.venv\Scripts\streamlit.exe run src\ui\crawler_ui.py
```

### Tắt toàn bộ hệ thống an toàn (GIỮ NGUYÊN 100% dữ liệu & NameNode)
1. Ở các cửa sổ đang chạy `streamlit`, `periodic_producer.py` hoặc `spark_streaming_job.py`: bấm **`Ctrl + C`** để dừng êm.
2. Chạy script tắt nhanh cả Hadoop HDFS và Docker:
   ```powershell
   .\scripts\stop_all.ps1
   ```
   *(Hoặc chạy thủ công từng lệnh theo thứ tự)*:
   ```powershell
   # Tắt Hadoop HDFS an toàn (không làm mất NameNode / dữ liệu)
   D:\hadoop-3.3.6\sbin\stop-dfs.cmd

   # Tắt MongoDB, Kafka, Zookeeper (KHÔNG dùng cờ -v kẻo xóa sạch volume DB!)
   docker compose stop

   # Kiểm tra lại không còn NameNode/DataNode đang chạy
   D:\Java\jdk8\bin\jps.exe -l
   ```

---

## 4. Hướng dẫn Mở rộng Dữ liệu & Thêm Máy Mới vào Cụm

### 4.1. Nạp thêm file Parquet ngoài luồng (tự crawl thêm hoặc gộp từ thành viên khác)
- **Cách 1 (Trên Web UI):** Mở tab **⚡ 3. Hạ tầng HDFS, Streaming & Nạp Dữ liệu**, chọn file `.parquet` (hoặc chép file vào `data/incoming/`) → bấm **Đẩy lên HDFS Bronze** → bấm **Chạy PySpark Incremental NLP**.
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
