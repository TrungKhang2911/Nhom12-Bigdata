# Sổ Tay Câu Lệnh Chạy Demo & Bảo Vệ — Nhóm 12 (IT4931)

> **Dùng trực tiếp trong buổi bảo vệ:** Copy-paste từng khối lệnh theo đúng thứ tự từ trên xuống.

---

## 1. Bật Toàn Bộ Cụm 4 Tầng (Trước Giờ Bảo Vệ 5 Phút)

*(Cả 3 máy bật sẵn **Tailscale** + **Docker Desktop**)*

### Máy 1 (`100.84.230.46` — Master / Lead)
```powershell
# 1. Bật HDFS (NameNode + DataNode 1)
D:\hadoop-3.3.6\sbin\start-dfs.cmd

# 2. Bật Spark Master (mở cửa sổ PowerShell riêng)
powershell -ExecutionPolicy Bypass -File .\scripts\start_spark_master.ps1

# 3. Bật Spark Worker 1 (mở cửa sổ PowerShell riêng)
powershell -ExecutionPolicy Bypass -File .\scripts\start_spark_worker.ps1

# 4. Bật MongoDB Replica Set (rs0) + Kafka KRaft (Node 1)
powershell -ExecutionPolicy Bypass -File .\scripts\start_cluster_docker.ps1

# 5. Bật Web Streamlit (http://localhost:8501)
.\.venv\Scripts\streamlit.exe run src\ui\app.py

# 6. (Nếu demo Frontend Vercel) Bật FastAPI (:8000) & Cloudflare Tunnel (2 cửa sổ riêng)
.\.venv\Scripts\python.exe -m src.api.server --host 0.0.0.0 --port 8000
cloudflared tunnel --url http://localhost:8000
```

### Máy 2 (`LapcuaSon` — `100.65.251.16`) & Máy 3 (`desktop-g0s67fh` — `100.94.158.70`)
```powershell
# Cửa sổ 1 — HDFS DataNode
D:\hadoop-3.3.6\bin\hdfs.cmd datanode

# Cửa sổ 2 — Spark Worker (Máy 3 dùng -Memory 2g)
powershell -ExecutionPolicy Bypass -File .\scripts\start_spark_worker.ps1

# Cửa sổ 3 — MongoDB rs0 + Kafka KRaft
powershell -ExecutionPolicy Bypass -File .\scripts\start_cluster_docker.ps1
```

---

## 2. Lệnh & Link "Show Hàng" Chứng Minh Phân Tán 4 Tầng

### Mở sẵn 4 tab trên trình duyệt Máy 1
1. **HDFS NameNode UI (3 DataNode):** `http://100.84.230.46:9870`
2. **Spark Master UI (3 Worker / 12 Cores):** `http://100.84.230.46:8080`
3. **Streamlit Analytics & DevOps UI:** `http://localhost:8501`
4. **FastAPI Swagger Docs:** `http://localhost:8000/docs`

### Lệnh kiểm chứng trực tiếp trên Terminal Máy 1
```powershell
# 1. HDFS: 3/3 DataNode sống, 0 block thiếu, phân bổ 1.300 blocks (635 + 665)
D:\hadoop-3.3.6\bin\hdfs.cmd dfsadmin -report

# Xem cây thư mục Medallion 3 tầng (Bronze / Silver 398 file / Gold)
D:\hadoop-3.3.6\bin\hdfs.cmd dfs -count -h /nhom12/bronze /nhom12/silver /nhom12/gold

# Xem vị trí nhân bản 2 bản (rep=2) của các block trên 3 máy
D:\hadoop-3.3.6\bin\hdfs.cmd fsck /nhom12/gold/app_scorecards -files -blocks -locations

# 2. Spark Standalone: 3/3 Worker ALIVE (12 cores, 10 GB RAM)
Invoke-RestMethod http://100.84.230.46:8080/json/ | Select-Object status,aliveworkers,cores,memory

# 3. MongoDB Replica Set rs0: 1 PRIMARY + 2 SECONDARY (health: 1)
docker exec nhom12-mongo-rs mongosh -u admin -p changeme --authenticationDatabase admin --eval "rs.status().members.map(m => ({name: m.name, state: m.stateStr, health: m.health}))"

# 4. Kafka KRaft 3 Broker: 1 Leader + 2 Follower, Lag = 0
docker exec nhom12-kafka-rs kafka-metadata-quorum --bootstrap-server 100.84.230.46:9092 describe --replication
```

---

## 3. Demo Trực Tiếp Tính Năng Khi Hội Đồng Yêu Cầu

```powershell
# Demo 1 — Chạy 1 chu kỳ Adaptive Streaming (crawl mới -> Kafka -> Spark NLP -> HDFS + MongoDB)
.\scripts\run_streaming_pipeline.ps1 -Once -ForceAll

# Demo 2 — Chạy Data Mining (K-Means + Anomaly Detection + N-gram, ~96 giây)
.\.venv\Scripts\python.exe -m src.processing.data_mining_job --all --ngram-source mongo

# Demo 3 — Kiểm thử tự động toàn hệ thống (24/24 PASS)
.\.venv\Scripts\python.exe -m unittest tests.test_mongo tests.test_hdfs_spark_system tests.test_data_mining tests.test_nlp_pipeline -v

# Demo 4 — Chaos Test Chịu Lỗi (Giả lập tắt nóng từng tầng để chứng minh HA)

## 4A. Giả lập sập 1 MongoDB Primary (tự bầu Primary mới sau ~10s)
docker stop nhom12-mongo-rs
# Kiểm tra từ Máy 2 hoặc Máy 3 (sẽ thấy 1 trong 2 máy kia tự lên PRIMARY):
# docker exec nhom12-mongo-rs mongosh -u admin -p changeme --authenticationDatabase admin --eval "rs.status().members.map(m => ({name: m.name, state: m.stateStr, health: m.health}))"
# Bật lại Máy 1 (tự đồng bộ & gia nhập lại cụm):
docker start nhom12-mongo-rs

## 4B. Giả lập sập 1 Kafka Leader (tự bầu Leader mới, không mất tin)
# Trên máy đang làm Kafka Leader (VD: Máy 2 LapcuaSon):
docker stop nhom12-kafka-rs
# Trên Máy 1 kiểm tra Quorum mới (thấy Leader chuyển sang Node 1 hoặc Node 3):
docker exec nhom12-kafka-rs kafka-metadata-quorum --bootstrap-server 100.84.230.46:9092 describe --replication
# Bật lại Kafka trên máy vừa tắt:
docker start nhom12-kafka-rs

## 4C. Giả lập sập 1 HDFS DataNode (dữ liệu vẫn đọc bình thường nhờ rep=2)
# Trên Máy 2 hoặc Máy 3: bấm Ctrl + C ở cửa sổ `hdfs datanode`
# Trên Máy 1 kiểm tra vẫn đọc được file bình thường (0 lỗi, không mất block):
D:\hadoop-3.3.6\bin\hdfs.cmd dfs -ls -h /nhom12/silver/reviews | Select-Object -First 10
D:\hadoop-3.3.6\bin\hdfs.cmd dfsadmin -report | Select-String -Pattern "Live datanodes|Missing blocks"
# Bật lại DataNode trên máy vừa tắt (tự nối lại sau 3s):
# D:\hadoop-3.3.6\bin\hdfs.cmd datanode

## 4D. Giả lập sập 1 Spark Worker (Master tự giao task sang 2 Worker còn lại)
# Trên Máy 2 hoặc Máy 3: bấm Ctrl + C ở cửa sổ `start_spark_worker.ps1`
# Mở http://100.84.230.46:8080 thấy chuyển sang 2 Alive Workers (8 cores) -> cụm vẫn nhận job bình thường!
# Bật lại Worker trên máy vừa tắt:
# powershell -ExecutionPolicy Bypass -File .\scripts\start_spark_worker.ps1
```

---

## 4. Phương Án Dự Phòng (Nếu Phòng Bảo Vệ Mất Mạng / Chỉ Còn Máy 1)

```powershell
# Chuyển nhanh sang MongoDB + Kafka đơn máy trong 5 giây (giữ nguyên 100% dữ liệu)
docker compose -f docker-compose.cluster.yml stop
docker compose up -d mongodb kafka zookeeper
```

---

## 5. Tắt An Toàn Sau Khi Bảo Vệ Xong

```powershell
# 1. Bấm Ctrl + C ở các cửa sổ Streamlit, FastAPI, Spark Master/Worker, hdfs datanode (Máy 2 & 3)
# 2. Tắt Docker cụm trên cả 3 máy (KHÔNG dùng down -v!)
docker compose -f docker-compose.cluster.yml stop

# 3. Tắt HDFS trên Máy 1 sau cùng
D:\hadoop-3.3.6\sbin\stop-dfs.cmd
```
