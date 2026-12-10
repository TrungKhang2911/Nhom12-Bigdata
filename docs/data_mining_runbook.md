# Hướng Dẫn Triển Khai & Chạy 3 Chức Năng Data Mining (Trên Máy Chứa Data)

Tài liệu này dành riêng cho máy đang lưu trữ **MongoDB Local (`sentiment`)** và **Hadoop HDFS (31,5M+ bản ghi)**.  
**Quan trọng:** Toàn bộ quy trình bên dưới **KHÔNG cần chạy lại NLP SVM**, **KHÔNG cần chạy `--sync-mongo-only`** và **KHÔNG ghi đè toàn bộ 3,45M dòng `daily_metrics`**.

---

## 1. Bảng Dự Tính Thời Gian Chạy Thực Tế (Kiểm chứng < 5 phút, dưới xa ngưỡng 1 giờ)

| Bước | Lệnh thực thi | Phạm vi dữ liệu tác động | Thời gian dự tính |
|---|---|---|---:|
| **1. Tạo index MongoDB mới** | `python init_mongo.py` | Index `(entity_key, date DESC)` trên `daily_metrics` (3,45M docs) + 5 index nhỏ trên `entities` (9,2K docs) | **~10 – 25 giây** |
| **2. Backfill `search_text`** | Tự động trong `data_mining_job --all` | 9.213 docs `entities` (chia lô 2.000) | **~1 – 3 giây** |
| **3. K-Means phân cụm App** | Tự động trong `data_mining_job --all` | 9.213 docs `entities` (lọc `valid_reviews >= 50`, Bayesian smoothing, `log1p`, RobustScaler) | **~1 – 3 giây** |
| **4. Anomaly Detection** | Tự động trong `data_mining_job --all` | Đọc `daily_metrics` theo index mới cho app đủ lưu lượng; **chỉ ghi thưa các ngày bất thường** (`is_anomaly: true`) | **~15 – 45 giây** |
| **5a. N-gram Khen/Chê (`--ngram-source mongo`)** *(Khuyên dùng)* | Tự động trong `data_mining_job --all` | 894.929 review mẫu trong MongoDB `reviews` (đã cân bằng `≤ 200/app`) | **~20 – 45 giây** |
| **5b. N-gram Khen/Chê (`--ngram-source hdfs --ngram-months 12`)** | Lọc 12 tháng gần nhất trên HDFS Silver | Partition pruning theo `year_month` | **~1 – 3 phút** |
| **5c. N-gram Khen/Chê (`--ngram-source hdfs --ngram-months 0`)** | Quét FULL toàn bộ HDFS Silver | Toàn bộ 31,51M dòng `VALID_TEXT` | **~3 – 8 phút** |
| **TỔNG CỘNG (Chế độ mặc định `mongo`)** | | | **~1 – 2 phút** |
| **TỔNG CỘNG (Chế độ `hdfs` 12 tháng)** | | | **~2 – 4 phút** |
| **TỔNG CỘNG (Chế độ `hdfs` FULL 31,5M)** | | | **~4 – 9 phút** |

---

## 2. Các Bước Thực Thi Trên Máy Chứa Data (PowerShell)

### Bước 1 — Cập nhật mã nguồn mới nhất
```powershell
git pull
```

### Bước 2 — Chạy `init_mongo.py` để tạo các index mới trên MongoDB đang chạy
> **Bắt buộc chạy trước Bước 3** để `daily_metrics_by_entity_date` có hiệu lực (tránh quét 3,45M docs khi chạy Anomaly Detection và khi mở trang Timeline).
```powershell
.\.venv\Scripts\python.exe init_mongo.py
```

### Bước 3 — Chạy trọn bộ Backfill `search_text` + 3 chức năng Data Mining
- **Cách 1 — Siêu nhanh (~1–2 phút, không cần bật Spark/HDFS):**
  ```powershell
  .\.venv\Scripts\python.exe -m src.processing.data_mining_job --all --ngram-source mongo
  ```
- **Cách 2 — Lọc 12 tháng gần nhất trên HDFS Silver (~2–4 phút, cần HDFS đang bật):**
  ```powershell
  .\.venv\Scripts\python.exe -m src.processing.data_mining_job --all --ngram-source hdfs --ngram-months 12
  ```
- **Cách 3 — Quét FULL toàn bộ 31,5M+ dòng HDFS Silver (~4–9 phút, đặt `--ngram-months 0`):**
  ```powershell
  .\.venv\Scripts\python.exe -m src.processing.data_mining_job --all --ngram-source hdfs --ngram-months 0
  ```

*(Có thể chạy lẻ từng phần nếu muốn: `--backfill-search-text`, `--kmeans`, `--anomaly`, `--ngrams`.)*

### Bước 4 — Khởi động lại FastAPI Server & kiểm chứng kết quả
```powershell
.\.venv\Scripts\python.exe -m src.api.server --host 0.0.0.0 --port 8000
```

Kiểm tra nhanh các endpoint mới trên trình duyệt hoặc PowerShell:
- `GET /api/insights/clusters` → Danh sách các cụm K-Means chân dung ứng dụng & số lượng app mỗi cụm.
- `GET /api/insights/anomalies?limit=30` → Top ứng dụng có cảnh báo bão đánh giá tiêu cực mới nhất.
- `GET /api/apps?cluster_code=high_complaint_risk` → Lọc danh sách ứng dụng theo cụm K-Means.
- `GET /api/apps/{entity_key}` → Có thêm các trường `persona`, `anomaly_summary`, `top_pos_phrases`, `top_neg_phrases`.
- `GET /api/apps/{entity_key}/timeline` → Mỗi ngày có thêm cờ `is_anomaly` (và `anomaly_zscore`, `anomaly_baseline_neg` nếu ngày đó bất thường).

---

## 3. Chạy Unit Test Kiểm Tra (Không Cần MongoDB/HDFS)
```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_data_mining.py -v
```
