# Sổ Tay Vận Hành Cụm Phân Tán 4 Tầng (Nhóm 12 – IT4931)

Tài liệu này tổng hợp ngắn gọn quy trình **bật lại cụm**, **tắt máy an toàn**, **chuyển chế độ chạy 1 máy**, **kiểm tra sức khỏe 4 tầng** và **bảo trì định kỳ** sau khi cụm 3 máy đã được thiết lập xong lần đầu.

---

## Thông Số Cố Định Của Cụm 3 Máy (Tailscale)

| Vai trò | Tên máy | IP Tailscale | `NODE_ID` |
| :--- | :--- | :--- | :---: |
| **Máy 1 (Master / Lead)** | `DESKTOP-AUV3F47` | `100.84.230.46` | `1` |
| **Máy 2 (Worker 2)** | `LapcuaSon` | `100.65.251.16` | `2` |
| **Máy 3 (Worker 3)** | `desktop-g0s67fh` | `100.94.158.70` | `3` |

### Cổng giao diện Web UI giám sát (mở trên bất kỳ máy nào trong Tailscale)
* **HDFS NameNode UI:** `http://100.84.230.46:9870`
* **Spark Master UI:** `http://100.84.230.46:8080`
* **Streamlit Web UI (Máy 1):** `http://localhost:8501`
* **FastAPI REST Server (Máy 1):** `http://localhost:8000/docs`

---

## 1. Khởi Động & Kết Nối Lại Cụm 3 Máy (Từ Lần 2 Trở Đi — ~30 Giây)

> **Điều kiện trước khi gõ lệnh:** Cả 3 máy đều đã bật **Tailscale** (`Connected`) và mở **Docker Desktop**.

### Bước A — Trên Máy 1 (`100.84.230.46`, bật trước)
1. **Bật HDFS (NameNode + DataNode 1):**
   ```powershell
   D:\hadoop-3.3.6\sbin\start-dfs.cmd
   ```
2. **Bật Spark Master & Spark Worker 1** *(mở 2 cửa sổ PowerShell riêng)*:
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\scripts\start_spark_master.ps1
   ```
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\scripts\start_spark_worker.ps1
   ```
3. **Bật MongoDB Replica Set (`rs0`) + Kafka KRaft (Node 1):**
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\scripts\start_cluster_docker.ps1
   ```
4. *(Tùy chọn mở giao diện / API)*:
   ```powershell
   # Giao diện quản trị Streamlit:
   .\.venv\Scripts\streamlit.exe run src\ui\app.py

   # API Server cho Frontend (Vercel / Cloudflare Tunnel):
   .\.venv\Scripts\python.exe -m src.api.server --host 0.0.0.0 --port 8000
   ```

### Bước B — Trên Máy 2 (`LapcuaSon`) & Máy 3 (`desktop-g0s67fh`)
1. **Bật HDFS DataNode** *(cửa sổ 1)*:
   ```powershell
   D:\hadoop-3.3.6\bin\hdfs.cmd datanode
   ```
2. **Bật Spark Worker** *(cửa sổ 2 — riêng máy `100.94.158.70` dùng `-Memory 2g`)*:
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\scripts\start_spark_worker.ps1
   ```
3. **Bật MongoDB Replica Set (`rs0`) + Kafka KRaft (Node 2 / Node 3):**
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\scripts\start_cluster_docker.ps1
   ```

👉 Đợi **5–10 giây**, cả 4 tầng sẽ tự động ghép lại hoàn chỉnh (MongoDB & Kafka tự bầu lại `PRIMARY` / `Leader` khi có tối thiểu **2/3 máy** bật).

---

## 2. Tắt Cụm & Tắt Máy An Toàn (4 Bước Từ Ngoài Vào Trong)

Thực hiện đúng thứ tự sau trước khi bấm **Shut down Windows** để không hỏng block HDFS hay lỗi ghi dở MongoDB:

1. **Tắt Web / API / Streaming** (nếu đang chạy): bấm `Ctrl + C` ở cửa sổ Streamlit (`:8501`), FastAPI (`:8000`), Streaming.
2. **Tắt Spark (Worker & Master):** bấm `Ctrl + C` ở các cửa sổ `start_spark_worker.ps1` và `start_spark_master.ps1` trên cả 3 máy.
3. **Tắt Docker cụm (MongoDB `rs0` + Kafka KRaft)** trên cả 3 máy *(chỉ dùng `stop`, tuyệt đối không dùng `down -v`)*:
   ```powershell
   docker compose -f docker-compose.cluster.yml stop
   ```
4. **Tắt Hadoop HDFS sau cùng:**
   * Trên **Máy 2 & Máy 3:** bấm `Ctrl + C` ở cửa sổ `hdfs datanode`.
   * Trên **Máy 1:** chạy:
     ```powershell
     D:\hadoop-3.3.6\sbin\stop-dfs.cmd
     ```

---

## 3. Chế Độ Chạy 1 Máy Độc Lập Trên Máy 1 (Khi 2 Bạn Kia Tắt Máy)

Do **MongoDB Replica Set (`rs0`)** và **Kafka KRaft (3 node)** yêu cầu tối thiểu **2/3 máy bật** để duy trì Quorum ghi dữ liệu, khi chỉ có 1 mình Máy 1 làm việc/dev ở nhà, chuyển sang bản Docker đơn máy như sau:

```powershell
# Dừng 2 container chế độ cụm:
docker compose -f docker-compose.cluster.yml stop

# Bật lại bản 1 máy (dùng chung volume nhom12-bigdata_mongo_data nên giữ nguyên 100% dữ liệu):
docker compose up -d mongodb kafka zookeeper
```

*(Khi cả 3 máy bật lại cùng nhau, chỉ cần chạy lại `.\scripts\start_cluster_docker.ps1` — script tự động tắt bản 1 máy và bật lại bản cụm 3 máy).*

---

## 4. Lệnh Kiểm Tra Sức Khỏe Cả 4 Tầng (Chạy Trên Máy 1)

```powershell
# 1. HDFS (phải thấy Live datanodes (3), Under replicated blocks: 0)
D:\hadoop-3.3.6\bin\hdfs.cmd dfsadmin -report

# 2. Spark Standalone (phải thấy aliveworkers: 3, cores: 12)
Invoke-RestMethod http://100.84.230.46:8080/json/ | Select-Object status,aliveworkers,cores,memory

# 3. MongoDB Replica Set rs0 (phải thấy 1 PRIMARY + 2 SECONDARY, health: 1)
docker exec nhom12-mongo-rs mongosh -u admin -p changeme --authenticationDatabase admin --eval "rs.status().members.map(m => ({name: m.name, state: m.stateStr, health: m.health}))"

# 4. Kafka KRaft 3 Broker (phải thấy 1 Leader + 2 Follower, Lag = 0)
docker exec nhom12-kafka-rs kafka-metadata-quorum --bootstrap-server 100.84.230.46:9092 describe --replication
```

---

## 5. Các Lệnh Bảo Trì Định Kỳ (Khi Có Thêm Dữ Liệu Mới)

```powershell
# Gom file nhỏ part-* do Streaming tạo ra ở HDFS Bronze (~30 giây):
.\.venv\Scripts\python.exe -m src.processing.spark_batch_job --compact

# Gom file nhỏ ở HDFS Silver bằng Atomic Swap an toàn (chạy thưa, 1 lần/tháng hoặc sau đợt Batch lớn):
.\.venv\Scripts\python.exe -m src.processing.spark_batch_job --compact-silver --skip-mongo

# Cập nhật Data Mining (K-Means + Anomaly Detection + N-gram Khen/Chê, ~1-2 phút):
.\.venv\Scripts\python.exe -m src.processing.data_mining_job --all --ngram-source mongo
```

---

## 6. ⚠️ 4 Điều TUYỆT ĐỐI KHÔNG ĐƯỢC LÀM

1. **KHÔNG chạy `hdfs namenode -format`** — lệnh này xóa trắng toàn bộ dữ liệu 34,6 triệu bản ghi trên HDFS.
2. **KHÔNG xóa thư mục `D:\hadoop-3.3.6\data\datanode`** trên các máy đã ghép cụm thành công.
3. **KHÔNG chạy lại `.\scripts\init_mongo_rs.ps1` hay `rs.initiate()`** sau khi cụm `rs0` đã được khởi tạo lần đầu.
4. **KHÔNG chạy `docker compose down -v`** — cờ `-v` sẽ xóa mất volume chứa dữ liệu MongoDB & Kafka.
