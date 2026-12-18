# BÁO CÁO HỆ THỐNG HIỆN TẠI & KẾT QUẢ THỰC NGHIỆM — NHÓM 12 BIG DATA (IT4931)

**Hệ thống Tra cứu, Đánh giá Ứng dụng bằng NLP, Khai phá Dữ liệu & Trực quan hóa Dữ liệu Lớn**  
*Nhánh phát triển: `feature/hdfs-spark-app-system` • Cập nhật: 2026-12-10*

---

## 1. Tổng quan & Quy mô Dữ liệu Thực tế

Hệ thống thu thập, lưu trữ phân tán, phân tích cảm xúc tiếng Việt bằng học máy (**NLP SVM 3 lớp + trích xuất 8 khía cạnh**), khai phá dữ liệu (**K-Means App Personas + Anomaly Detection + N-gram Khen/Chê**) và phục vụ tra cứu trực quan qua **FastAPI REST Server + Streamlit + Frontend** trên cụm phân tán **4 tầng / 3 máy qua Tailscale Mesh VPN** với chi phí hạ tầng **\$0**.

### Quy mô đã xử lý và kiểm chứng thực tế trên cụm
| Chỉ số | Quy mô hiện tại | Ghi chú |
|---|---:|---|
| **Tổng đánh giá toàn kho (3 nền tảng)** | **35,387,340** | `32,660,199` Google Play • `2,011,818` App Store • `715,323` Tiki |
| **Bình luận hợp lệ đã phân tích NLP (`VALID_TEXT`)** | **26,938,619 (76.13%)** | `18,332,935` Tích cực • `1,731,994` Trung tính • `6,873,690` Tiêu cực |
| **Tổng ứng dụng & sản phẩm (`entities`)** | **11,142** | `8,174` Google Play • `1,433` App Store • `1,535` Tiki |
| **Chuỗi thời gian theo ngày (`daily_metrics`)** | **4,181,778** | Đã gắn cờ bất thường cho **`7,131` ngày bão tiêu cực** (`576` app/sản phẩm) |
| **Bình luận mẫu hiển thị (`reviews`)** | **1,058,239** | Giới hạn tối ưu `≤ 200` bình luận hữu ích/mới nhất mỗi App/Sản phẩm |
| **Dung lượng MongoDB Serving (Đĩa + Index)** | **~1.25 GB** | Đồng bộ tự động sang cả 3 node trong Replica Set `rs0` |
| **Tổng dung lượng HDFS cụm 3 DataNode (`rep=2`)** | **22.04 GB+** | Đã gom HDFS Silver từ `30,575` file nhỏ xuống **`398` file Parquet** (`-98.7%`) |

---

## 2. Kiến trúc Phân tán 4 Tầng (Lambda + Medallion trên 3 Máy Tailscale)

Toàn bộ 4 tầng cốt lõi đều đã được triển khai phân tán thực tế trên 3 máy tính sinh viên kết nối trực tiếp P2P qua **Tailscale Mesh VPN**:
- **Máy 1 (Lead / Master — `100.84.230.46`):** HDFS NameNode + DataNode 1, Spark Master + Worker 1 (`4 cores / 4 GB`), MongoDB `rs0` Primary, Kafka KRaft Node 1, FastAPI + Streamlit.
- **Máy 2 (`LapcuaSon` — `100.65.251.16`):** HDFS DataNode 2, Spark Worker 2 (`4 cores / 4 GB`), MongoDB `rs0` Secondary, Kafka KRaft Node 2 (Leader).
- **Máy 3 (`desktop-g0s67fh` — `100.94.158.70`):** HDFS DataNode 3, Spark Worker 3 (`4 cores / 2 GB`), MongoDB `rs0` Secondary, Kafka KRaft Node 3.

```mermaid
flowchart LR
    subgraph Sources["1. Nguồn Dữ liệu"]
        GP["Google Play"]
        AS["App Store"]
        TK["Tiki"]
        EXT["File Parquet ngoài luồng<br/>(data/incoming)"]
    end

    subgraph Ingest["2. Tầng Thu thập (Kafka KRaft 3 Broker)"]
        PROD["Adaptive Periodic Producer<br/>(periodic_producer.py)"]
        UP["WebHDFS Uploader<br/>(hdfs_uploader.py)"]
        KAFKA["Apache Kafka 7.6.1 KRaft<br/>3 Brokers (RF=3, Lag=0)<br/>topic: raw_reviews"]
    end

    subgraph Process["3. Tầng Xử lý (Spark Standalone 1 Master + 3 Workers)"]
        BATCH["Spark Incremental Batch<br/>(spark_batch_job.py)<br/>MongoDB Distributed Lock"]
        STREAM["Spark Structured Streaming<br/>(spark_streaming_job.py)<br/>trigger 30s + coalesce(1)"]
        DM["Data Mining Job<br/>(data_mining_job.py)<br/>K-Means • Anomaly • N-gram"]
    end

    subgraph Lake["4. Tầng Lưu trữ (HDFS 3.3.6 — 3 DataNodes, rep=2)"]
        BRONZE["Bronze Zone<br/>/nhom12/bronze/reviews"]
        SILVER["Silver Zone (NLP, 398 files)<br/>/nhom12/silver/reviews<br/>partition: source_domain, year_month"]
        GOLD["Gold Zone (Aggregated)<br/>/nhom12/gold/*"]
    end

    subgraph Serving["5. Tầng Phục vụ (MongoDB rs0 3 Nodes + API / UI)"]
        MONGO["MongoDB 7.0 Replica Set (rs0)<br/>1 Primary + 2 Secondary<br/>entities • daily_metrics • reviews"]
        API["FastAPI Server (:8000)<br/>Rate Limit • CORS • Security Headers<br/>(Cloudflare Tunnel -> Frontend Vercel)"]
        UI["Streamlit Admin & Analytics UI<br/>(src/ui/app.py — 4 Tabs)"]
    end

    GP & AS & TK --> PROD --> KAFKA --> STREAM
    EXT --> UP --> BRONZE
    BRONZE --> BATCH --> SILVER --> GOLD
    STREAM --> BRONZE
    STREAM --> SILVER
    GOLD --> MONGO
    SILVER --> MONGO
    STREAM --> MONGO
    MONGO --> DM --> MONGO
    MONGO --> API
    MONGO --> UI
    BRONZE -.-> UI
```

---

## 3. Cấu trúc Thư mục Dự án

```text
Nhom12-Bigdata/
├── start_project.ps1                  # Bật nhanh chế độ 1 máy (Docker, HDFS, Streaming, UI)
├── stop_project.ps1                   # Tắt an toàn chế độ 1 máy
├── docker-compose.yml                 # Docker đơn máy (MongoDB 7.0, Zookeeper, Kafka)
├── docker-compose.cluster.yml         # Docker cụm 3 máy (MongoDB Replica Set rs0 + Kafka KRaft)
├── docker-compose.cluster.node1.yml   # Override giữ nguyên volume MongoDB cũ trên Máy 1
├── init_mongo.py                      # Khởi tạo 7 collections, ESR/Data Mining indexes & JSON Schema
├── config/settings.py                 # Cấu hình tập trung HDFS, Spark, Kafka, MongoDB, Adaptive Streaming
├── models/3_Max_Single_F1_SVM.pkl     # Mô hình NLP SVM 3 lớp tiếng Việt
├── scripts/
│   ├── start_spark_master.ps1         # Bật Spark Standalone Master (:7077, UI :8080)
│   ├── start_spark_worker.ps1         # Bật Spark Standalone Worker (tự nhận IP Tailscale)
│   ├── start_cluster_docker.ps1       # Bật MongoDB rs0 + Kafka KRaft theo NODE_ID từng máy
│   └── init_mongo_rs.ps1              # Khởi tạo Replica Set rs0 lần đầu
├── src/
│   ├── ingestion/                     # WebHDFS uploader & crawler đa nền tảng
│   ├── processing/
│   │   ├── spark_session.py           # SparkSession hỗ trợ local[4] & spark:// cluster, dfs.replication=2
│   │   ├── data_cleaner.py            # Chuẩn hóa 17 cột Unified, lọc trùng record_id
│   │   ├── nlp_pipeline.py            # Tiền xử lý tiếng Việt + SVM 3 lớp + 8 khía cạnh
│   │   ├── spark_batch_job.py         # Incremental Batch, Distributed Lock, --compact & --compact-silver
│   │   ├── spark_streaming_job.py     # Structured Streaming Kafka -> NLP -> Dual-Sink HDFS & MongoDB
│   │   └── data_mining_job.py         # K-Means App Personas, Daily Anomaly Detection, N-gram Pros/Cons
│   ├── streaming/                     # Kafka Producer & Adaptive Velocity Scheduler
│   ├── serving/                       # MongoDB Client (upsert/trim/lock) & Query Service (Aggregation/Index)
│   ├── api/server.py                  # FastAPI REST API (11 endpoints, Rate Limit, CORS, Security Headers)
│   └── ui/app.py                      # Giao diện Streamlit 4 Tab (Explorer + K-Means, App Detail, DevOps, NLP Lab)
├── docs/
│   ├── system_report.md               # Báo cáo hệ thống, Data Mining & Kết quả thực nghiệm (tài liệu này)
│   ├── cluster_operations_guide.md    # Sổ tay bật/tắt cụm 3 máy, chế độ 1 máy & bảo trì định kỳ
│   ├── frontend_guide.md              # Tài liệu tích hợp API & triển khai Frontend (Vercel / Cloudflare)
│   └── demo_commands.md               # Sổ tay câu lệnh copy-paste cho buổi demo & bảo vệ
└── tests/                             # Bộ kiểm thử tự động (24/24 PASS)
```

---

## 4. Kiến trúc Lưu trữ, Xử lý, NLP & Streaming

### 4.1. Lưu trữ Phân tán HDFS 3.3.6 (`3 DataNodes`, `dfs.replication = 2`)
- **3 tầng Medallion (`/nhom12`):**
  - `bronze/reviews/`: Dữ liệu thô Parquet + file micro-batch Streaming (`--compact` gộp `part-*`).
  - `silver/reviews/`: Dữ liệu đã làm sạch, khử trùng `record_id`, gắn nhãn NLP & 8 khía cạnh, phân vùng `(source_domain, year_month)` — đã tối ưu Compaction bằng **Atomic Swap** (`--compact-silver`) giảm từ **`30,575` → `398` file**.
  - `gold/`: 3 bảng tổng hợp `app_scorecards`, `app_aspect_metrics`, `daily_metrics`.
- **Tối ưu nhân bản NameNode:** Cấu hình `dfs.namenode.replication.max-streams = 40`, `hard-limit = 60`, `work.multiplier.per.iteration = 20`, `interval = 1s` trong `hdfs-site.xml` và khóa `spark.hadoop.dfs.replication = 2` trong `spark_session.py`.

### 4.2. Xử lý Phân tán & NLP (`spark_batch_job.py` + `spark_streaming_job.py`)
- **Incremental Batch:** Đọc Parquet đa nguồn an toàn (`_read_bronze_safely`), lọc trùng `LEFT ANTI JOIN` theo `record_id`, phân tán NLP SVM 3 lớp + 8 khía cạnh qua `mapInPandas` + Apache Arrow, ghi Silver với `.sortWithinPartitions("source_domain", "year_month")` để chống tràn RAM JVM, đồng bộ `daily_metrics` qua `.toLocalIterator()` (chia lô `5,000` dòng).
- **Chống xung đột ghi đa máy:** Sử dụng **MongoDB Distributed Lock (`db.system_locks`, TTL 2 giờ)** kết hợp fallback `.batch_running.lock` để Batch và Streaming không bao giờ xóa nhầm `_temporary/` của nhau.
- **Adaptive Velocity Streaming:** Tự điều chỉnh chu kỳ quét Kafka (`10 phút → 7 ngày`) theo vận tốc bình luận, độ mới và backoff `1.5x`, giới hạn `maxOffsetsPerTrigger = 5,000`.

### 4.3. Tầng Phục vụ MongoDB Replica Set (`rs0`) & FastAPI / Streamlit
- **MongoDB 7.0 Replica Set (`rs0`):** 3 node (`1 Primary + 2 Secondary`, `votes=1` cả 3 máy, Quorum `2/3`, xác thực nội bộ bằng `mongo-keyfile`), Compound Index `daily_metrics_by_entity_date (entity_key ASC, date DESC)`, `entities_search_text` không dấu tiếng Việt, `entities_by_persona_cluster`, `entities_by_anomaly_days`.
- **FastAPI REST Server (`src/api/server.py`):** 11 endpoint phục vụ Frontend tách biệt (`/api/health`, `/api/overview`, `/api/highlights`, `/api/apps`, `/api/apps/{id}`, `/api/apps/{id}/timeline` có chuỗi tích lũy `cum_*` & cờ `is_anomaly`, `/api/apps/{id}/reviews`, `/api/compare`, `/api/insights/clusters`, `/api/insights/anomalies`, `POST /api/nlp/analyze`), tích hợp Sliding-Window Rate Limit (`100/phút` chung, `20/phút` NLP), CORS cấu hình qua `.env`, Security Headers và `maxTimeMS=5000`.

---

## 5. Phân hệ Khai phá Dữ liệu (Data Mining — K-Means, Anomaly Detection & N-gram)

Phân hệ `src/processing/data_mining_job.py` bổ sung 3 thuật toán khai phá dữ liệu trực tiếp trên kho `9,213` ứng dụng & `3.45M` chuỗi thời gian **mà không cần chạy lại NLP SVM hay ghi đè toàn bộ `daily_metrics`**.

### 5.1. Hướng dẫn vận hành & thời gian thực thi
```powershell
# Bước 1: Đảm bảo các index MongoDB mới đã được tạo (~5-20 giây)
.\.venv\Scripts\python.exe init_mongo.py

# Bước 2: Chạy trọn bộ Backfill search_text + K-Means + Anomaly Detection + N-gram:
# Cách 1 — Siêu nhanh qua MongoDB (~1-2 phút, khuyên dùng):
.\.venv\Scripts\python.exe -m src.processing.data_mining_job --all --ngram-source mongo

# Cách 2 — N-gram lọc 12 tháng gần nhất trên HDFS Silver (~2-4 phút):
.\.venv\Scripts\python.exe -m src.processing.data_mining_job --all --ngram-source hdfs --ngram-months 12

# Cách 3 — N-gram quét FULL toàn bộ HDFS Silver (~4-9 phút):
.\.venv\Scripts\python.exe -m src.processing.data_mining_job --all --ngram-source hdfs --ngram-months 0
```
*(Hỗ trợ chạy lẻ từng tác vụ: `--backfill-search-text`, `--kmeans`, `--anomaly`, `--ngrams`, và chạy 1 chạm ngay trên Tab Quản trị của Streamlit).*

### 5.2. Kết quả thực đo trên `9,213` ứng dụng (Tổng thời gian: `96.64 giây`)

| Thành phần Data Mining | Quy mô xử lý | Kết quả thu được | Thời gian thực đo |
|---|---|---|---:|
| **Backfill `search_text`** | `9,213` entities | Chuẩn hóa tìm kiếm tiếng Việt không dấu | `0.48s` |
| **K-Means App Personas** | `4,682` app đủ điều kiện (`valid_reviews >= 50`) | Phân thành **5 cụm chân dung** (+ 1 nhóm chưa đủ dữ liệu `4,531` app) | `1.79s` |
| **Daily Anomaly Detection** | `4,286` app (`daily_metrics`) | Phát hiện **`528` app** có bão tiêu cực (**`6,639` ngày bất thường**) | `68.78s` |
| **N-gram Khen / Chê** | `8,863` app (`reviews` MongoDB) | Trích xuất cụm từ khen/chê nổi bật cho **`4,489` app** | `23.72s` |
| **TỔNG CỘNG** | **`9,213` entities enriched** | **Tích hợp đầy đủ lên API & Streamlit UI** | **`96.64s`** |

#### Bảng phân bổ 5 cụm K-Means App Personas (Bayesian smoothing + `log1p` + RobustScaler)
| Cụm K-Means (`cluster_code`) | Nhãn hiển thị | Số App | Sao TB | Trust Score | % Khen | % Chê | Độ lệch Sao–Lời |
|---|---|---:|---:|---:|---:|---:|---:|
| `popular_mainstream` | Ứng dụng phổ biến quy mô lớn | **1,758** | `4.47★` | `87.1` | `85.3%` | `10.6%` | `-0.9` |
| `trusted_stable` | Ứng dụng uy tín & ổn định | **1,049** | `4.10★` | `79.3` | `79.8%` | `15.0%` | `-5.7` |
| `moderate_mixed` | Trải nghiệm trung bình | **761** | `3.29★` | `60.3` | `56.9%` | `35.9%` | `-3.1` |
| `rating_text_mismatch` | Lệch Sao–Lời / Cần kiểm chứng | **682** | `3.97★` | `70.2` | `65.6%` | `26.6%` | `+5.7` |
| `high_complaint_risk` | Cảnh báo nhiều phàn nàn | **432** | `2.19★` | `35.2` | `31.5%` | `59.9%` | `-5.5` |
| `insufficient_data` | Chưa đủ dữ liệu (`< 50` BL có chữ) | *4,531* | — | — | — | — | — |

---

## 6. Kết quả Kiểm thử & Đo đạc Định lượng (Chương 4 — Benchmarks)

Tất cả các phép đo dưới đây được thực hiện trực tiếp trên cụm phân tán **3 máy Tailscale đang vận hành thật** ngày `10/12/2026`.

### 6.1. Kiểm thử Tự động (Unit & Integration Tests)
| Bộ kiểm thử | Số test case | Kết quả | Phạm vi kiểm chứng |
|---|---:| :---: |---|
| `tests/test_mongo.py` | 6 | **6/6 PASS** | Schema validation, dedup entity, upsert review/daily_metrics, rejected_records |
| `tests/test_hdfs_spark_system.py` | 4 | **4/4 PASS** | End-to-end Spark Batch & Incremental NLP, chuẩn hóa Parquet, Adaptive Streaming |
| `tests/test_data_mining.py` | 3 | **3/3 PASS** | K-Means lệch quy mô 0→800k, Anomaly Detection Z-score, N-gram pros/cons |
| `tests/test_nlp_pipeline.py` | 11 | **11/11 PASS** | Tiền xử lý Teencode, lọc spam/rác, phân loại SVM 3 lớp đa ngành |
| **Tổng cộng** | **24** | **24/24 PASS** | **100% đạt yêu cầu** |

### 6.2. Kiểm chứng Trạng thái Phân tán 4 Tầng (Live Cluster Health)
| Tầng | Số Node Online | Trạng thái kiểm chứng thực tế |
|---| :---: |---|
| **HDFS 3.3.6** | **3 / 3 DataNode** | `Under replicated blocks: 0` • Phân bổ block khớp tuyệt đối: Máy 1 `1,300` blocks (`10.99 GB`), LapcuaSon `635` blocks (`8.09 GB`), desktop-g0s67fh `665` blocks (`2.96 GB`) (`635 + 665 = 1,300`) |
| **Spark Standalone 3.5.1** | **3 / 3 Worker** | `12 Cores`, `10 GB RAM` (`ALIVE` trên `spark://100.84.230.46:7077`) |
| **MongoDB 7.0 (`rs0`)** | **3 / 3 Voting Node** | `1 PRIMARY` (`100.84.230.46`) + `2 SECONDARY` (`100.65.251.16`, `100.94.158.70`), `health: 1`, đồng bộ hoàn tất 100% |
| **Kafka 7.6.1 KRaft** | **3 / 3 Broker** | `Node 2 = Leader`, `Node 1 & 3 = Follower`, cùng `LogEndOffset: 6290`, **`Lag = 0`** trên cả 3 broker; ghi thử `200` bản ghi với `RF=3, acks=all` không mất gói |

### 6.3. Tối ưu Small Files Problem trên HDFS Silver (`--compact-silver`)
| Chỉ số | Trước Compaction | Sau Compaction (Atomic Swap) | Mức cải thiện |
|---|---:|---:|---:|
| **Số file Parquet trong `/nhom12/silver/reviews`** | `30,575` files | **`398` files** | **Giảm `98.7%`** |
| **Số block trên DataNode Máy 1** | `31,352` blocks | **`1,300` blocks** | **Giảm `95.9%`** |
| **Toàn vẹn số bản ghi (`count`)** | `34,656,014` dòng | **`34,656,014` dòng** | **Khớp 100% (0 mất mát)** |

### 6.4. Thử nghiệm Mở rộng Ngang Spark (Horizontal Scaling) & Khử Trùng lặp
Quét và tổng hợp (`groupBy("source_domain", "sentiment_label")`) trên **toàn bộ `34,656,014` bản ghi HDFS Silver** qua cụm Spark Standalone Tailscale:

| Cấu hình cụm Spark | Tổng số dòng quét | Thời gian thực thi | Thông lượng xử lý | Hệ số tăng tốc |
|---|---:|---:|---:|---:|
| **1 Worker (`4 cores`)** | `34,656,014` | `24.46 giây` | `1,416,844 dòng/giây` | `1.00×` |
| **3 Workers (`12 cores`)** | `34,656,014` | **`16.39 giây`** | **`2,114,461 dòng/giây`** | **`1.49×`** |

* **Kiểm chứng toàn vẹn khử trùng lặp (Deduplication Integrity):** Đưa `1,000` bản ghi (cố tình chèn `50` bản ghi trùng `record_id`) qua `dropDuplicates(["record_id"])` trên cụm Spark 3 Worker → kết quả đầu ra chính xác **`950` bản ghi duy nhất (`PASS`)**.
* **Kiểm chứng bổ sung sau khi nạp `tiki.parquet` (`35,387,340` dòng, `2 Workers / 8 cores` qua Tailscale WAN):** Hoàn thành quét toàn kho `35,387,340` dòng (3 nguồn: `32,660,199` Google Play, `2,011,818` App Store, `715,323` Tiki) trong `152.79 giây` (`231,609 dòng/giây`, `0` lỗi) — cho thấy khi các Worker đọc chéo block qua mạng VPN gia đình (Tailscale WAN), băng thông mạng trở thành nút cổ chai chính thay vì CPU.

### 6.5. Đo độ trễ Truy vấn Tầng Phục vụ MongoDB Replica Set (`rs0` — trung bình 5 lần chạy)
| Truy vấn / API Endpoint | Quy mô tập dữ liệu truy vấn | Độ trễ trung bình | Kỹ thuật tối ưu áp dụng |
|---|---|---:|---|
| `get_recent_anomaly_alerts(30)` | `11,142` entities | **`8.23 ms`** | Index `entities_by_anomaly_days` |
| `get_app_daily_timeline()` (365 ngày) | **`4,181,778` docs** `daily_metrics` | **`10.15 ms`** | Compound Index `(entity_key ASC, date DESC)` |
| `search_apps("lien quan")` (không dấu) | `11,142` entities | **`44.01 ms`** | Trường chuẩn hóa `search_text` + Index |
| `get_persona_cluster_summary()` | `11,142` entities | **`57.51 ms`** | Index `entities_by_persona_cluster` |
| `get_system_overview()` | `11,142` entities | **`58.85 ms`** | MongoDB `$group` Aggregation |

### 6.6. Kiểm thử Chịu tải Đồng thời & Bảo mật FastAPI (`10` luồng đồng thời, `50` request / endpoint, `0%` lỗi)
| Endpoint FastAPI | P50 (ms) | P95 (ms) | Max (ms) | Thông lượng (RPS) | Lỗi |
|---|---:|---:|---:|---:|---:|
| `GET /api/insights/clusters` | `34.43` | `40.40` | `43.78` | **`268.8 req/s`** | `0` |
| `GET /api/insights/anomalies?limit=30` | `39.08` | `46.43` | `60.79` | **`233.3 req/s`** | `0` |
| `GET /api/overview` | `41.48` | `51.26` | `53.08` | **`220.1 req/s`** | `0` |
| `GET /api/apps?q=lien+quan&limit=20` | `103.66` | `163.23` | `197.95` | **`83.1 req/s`** | `0` |
| `GET /api/apps/{id}/timeline?limit_days=365` | `153.28` | `265.82` | `303.29` | **`56.8 req/s`** | `0` |

* **Kiểm chứng Rate Limit (`POST /api/nlp/analyze`, giới hạn `20 req/phút`):** `20/20` request đầu trả `HTTP 200 OK`; request thứ **`21`** bị chặn với **`HTTP 429 Too Many Requests` (`PASS`)**.
* **Kiểm chứng Security Headers:** Đầy đủ `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: strict-origin-when-cross-origin` (**`PASS`**).

### 6.7. Hiệu năng NLP Phân tán, Phân bố Adaptive Streaming & Case Study Thực tế (Data Mining)
* **Thông lượng NLP SVM thuần (`mapInPandas` + Apache Arrow, `local[4]`):** Xử lý `30,000` bình luận tiếng Việt **100% có nội dung** (`≥ 10` ký tự, độ dài trung bình `89` ký tự, `96.1%` `VALID_TEXT`) qua đầy đủ tiền xử lý Teencode + lọc nhiễu + SVM 3 lớp + 8 khía cạnh trong **`15.45 giây`** (**`1,941 bình luận/giây`**, không tràn RAM). *(Trên tập thô lẫn rỗng Tiki đạt `13.62 – 14.96s`, `~2,100 BL/giây`.)*
* **Phân bố Adaptive Velocity Streaming trên `11,142` thực thể:** `hot_realtime (<=30p)`: **`2`** • `active (30p–6h)`: **`61`** • `moderate (6h–24h)`: **`165`** • `dormant (>1 ngày)`: **`10,914`** (giúp tiết kiệm >98% tài nguyên quét so với quét đều mọi app).
* **Chất lượng phân cụm K-Means (`5,938` app đủ điều kiện, 5 cụm, `RobustScaler`):** Chỉ số **`Silhouette Score = 0.2491`** (tách biệt tốt trên dữ liệu hành vi thực tế 7 chiều).
* **Case Study Kiểm chứng Anomaly Detection + N-gram khớp sự cố thực tế ngoài đời:**
  * **Google (`google_play`):** Phát hiện đỉnh bão ngày **`2021-06-22`** (`11,443` lượt đánh giá, `6,753` tiêu cực, `Z-score = 2,003.17`) kèm cụm từ N-gram **`"sửa lỗi"`, `"cập_nhật xong"`, `"google liên_tục"`, `"liên_tục dừng"`** — khớp chính xác sự cố sập ứng dụng Google toàn cầu ngày 22/06/2021.
  * **Facebook (`google_play`):** Phát hiện đỉnh bão ngày **`2024-03-05`** (`10,060` lượt đánh giá, `7,511` tiêu cực, `Z-score = 1,139.56`) kèm cụm từ N-gram **`"tài khoản"`, `"xác_nhận danh tính"`, `"khóa tài"`** — khớp chính xác sự cố sập & đăng xuất hàng loạt Meta/Facebook toàn cầu ngày 05/03/2024.
  * **Zalo (`google_play`):** Phát hiện đỉnh bão ngày **`2018-09-23`** (`10,022` lượt đánh giá, `7,247` tiêu cực, `Z-score = 823.95`) kèm cụm từ N-gram **`"tài khoản"`, `"mã xác_thực"`, `"đăng xuất"`**.

### 6.8. Kiểm thử End-to-End Streaming & Khóa Phân tán (Distributed Lock)
* **Kiểm chứng Distributed Lock (`system_locks` trên MongoDB `rs0`):** Tiến trình Batch giữ khóa `hdfs_silver_write_lock` trong `3.5s` → tiến trình Streaming tự phát hiện khóa và tạm dừng đúng **`3.59 giây`**, chỉ tiếp tục chạy ngay khi Batch nhả khóa (`cross_process_blocked = True`, `lock_cleaned = True`, **`PASS`**).
* **Kiểm chứng Stress Test Streaming chạm trần `5,000` bình luận 100% có chữ (`maxOffsetsPerTrigger = 5000`, TB `84.6` ký tự, `96.1%` `VALID_TEXT`):**
  * Kafka Produce (`5,000` msgs, `acks=all`): **`2.06 giây`** (**`2,426` tin/giây**).
  * Kafka Consume (`5,000/5,000` msgs): **`0.74 giây`**.
  * Spark Clean + NLP SVM + 8 khía cạnh + Dual-Sink (HDFS & MongoDB `rs0`): **`30.54 giây`** → tổng 1 micro-batch chạm trần **`31.28 giây`** (**`~160` BL/giây ≈ `575,000` BL/giờ**), khớp **`5,000 / 5,000` (`100.0%`)**, `0` OOM.
* **Lưu lượng Streaming thực tế đo từ hệ thống:** Toàn hệ thống phát sinh trung bình **`285 – 390` BL/giờ** (ngày cao điểm `03/07/2026`: `51,031` BL/ngày ≈ `2,126` BL/giờ); nhật ký thực tế `pipeline_runs` (`141` micro-batch, `83,115` BL) ghi nhận **`2,932` BL/giờ** khi chạy ổn định và **`50,374` BL/giờ** khi quét bù cao điểm (chỉ chiếm **`~8.4%`** công suất trần `600,000` BL/giờ).
* **So sánh MongoDB Trước vs Sau Compound Index (`4,191,809` docs `daily_metrics`, Messenger 365 ngày):** Không có Index (`COLLSCAN`): **`2,082.21 ms` (`2.08 giây`)** → Có Compound Index `(entity_key ASC, date DESC)`: **`7.86 ms`** (**nhanh hơn gấp `265.0×`**).

### 6.9. Kiểm thử Chịu lỗi Bấm giờ trên cả 4 Tầng Phân tán (Chaos Testing — 3 Máy Tailscale)
| Tầng giả lập sập | Thao tác tắt nóng (trên Máy 1) | Thời gian chuyển dự phòng / phục vụ | Kiểm chứng toàn vẹn dữ liệu | Thời gian bật lại & Rejoin |
|---|---|---:|---|---:|
| **1. MongoDB Primary (`rs0`)** | `docker stop nhom12-mongo-rs` | Bầu **`PRIMARY` mới (`100.94.158.70`) trong `3.80s`**; truy vấn sống OK sau **`3.83s`** | Đủ **`11,142` entities**, `0` mất dữ liệu | **`3.05s`** (`SECONDARY`, `health=1`) |
| **2. Kafka Broker 1 (KRaft)** | `docker stop nhom12-kafka-rs` | 2 Broker còn lại giữ Quorum `2/3`; gửi `50` gói (`acks=all`) trong **`0.22s`**, nhận trong **`1.16s`** | Khớp **`50/50` tin nhắn (`0` mất gói)** | **`10.95s`** (cả 3 node **`Lag = 0`**) |
| **3. HDFS DataNode 1** | Tắt riêng tiến trình `DataNode` (giữ `NameNode`) | Đọc ngay phân vùng `google_play/2025-01` (**`233,170` dòng**) từ 2 DataNode còn lại trong **`11.50s` (`0` gián đoạn)** | `hdfs fsck`: **`Status: HEALTHY`**, **`9,352/9,352` blocks (`100%`)**, **`Missing = 0`** | **`7.23s`** (`Live datanodes (3)`) |
| **4. Spark Worker 1** | Tắt nóng `Worker + Executor` ở giây thứ `+4.0s` giữa job | Spark Master tự bắt `Lost executor 2`, hạ từ `12 → 8 cores` và chạy lại task bị mất trên Worker 2 & 3 | Job kết thúc **`SUCCEEDED`**, khớp chính xác **`2,011,818 / 2,011,818` dòng** (`0` lỗi) | **`6.15s`** (`3/3` Workers `ALIVE`) |

---

## 7. Đánh giá & Hướng Phát triển Tiếp theo

- **Thành tựu nổi bật:**
  1. Xử lý và lưu trữ thành công **34,65 triệu bình luận / 9,213 ứng dụng** với NLP SVM tiếng Việt + 8 khía cạnh + 3 thuật toán Data Mining trên cụm **phân tán đủ cả 4 tầng (HDFS + Spark + MongoDB `rs0` + Kafka KRaft)** bằng 3 laptop sinh viên qua Tailscale (chi phí **\$0**).
  2. Giải quyết triệt để các bài toán Big Data thực tế: **Small Files Problem** (`30,575 → 398` files), tràn đĩa `C:`, OOM Parquet writers, xung đột `_temporary/` (Distributed Lock), COLLSCAN 3,45M docs (`→ 10.15 ms`), và bảo mật REST API (Rate Limit, CORS, Security Headers).
- **Hướng mở rộng tương lai:**
  1. Nâng cấp **HDFS NameNode & Spark Master** từ Single-Master sang chế độ High Availability (HA Active/Standby) khi triển khai trên cụm server sản xuất.
  2. Thay Parquet thuần bằng **Delta Lake / Apache Iceberg** để hỗ trợ giao dịch ACID và `MERGE INTO` tự động.
  3. Nâng cấp mô hình phân loại cảm xúc từ SVM sang **PhoBERT / Transformer** trên cụm GPU.
