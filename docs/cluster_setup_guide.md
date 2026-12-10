# Hướng Dẫn Thiết Lập Cụm Phân Tán 3 Máy (Dành Cho AI & Thành Viên Nhóm 12)

> **Mục đích tài liệu:** Cho phép **AI Assistant trên cả 3 máy** đọc và tự động cấu hình song song để mở rộng hệ thống `Nhom12-Bigdata` từ **1 máy đơn** thành **cụm phân tán 3 máy qua Tailscale**:
> - **Tầng Lưu trữ (đã có):** HDFS 1 NameNode + 3 DataNode (`replication=2`)
> - **Tầng Xử lý:** Spark Standalone (1 Master + 3 Worker dùng `pyspark==3.5.1` sẵn trong `.venv`)
> - **Tầng Phục vụ:** MongoDB 7.0 Replica Set `rs0` (1 Primary + 2 Secondary)
> - **Tầng Thu thập (tùy chọn):** Kafka 7.6.1 KRaft (3 Broker, không cần Zookeeper)

---

## 0. Quy Tắc An Toàn Bắt Buộc (AI PHẢI ĐỌC TRƯỚC KHI CHẠY LỆNH)

1. **TUYỆT ĐỐI KHÔNG** chạy `hdfs namenode -format` trên bất kỳ máy nào (sẽ xóa sạch 31,5 triệu bản ghi hiện có).
2. **KHÔNG xóa** `D:\hadoop-3.3.6\data\datanode` nếu máy đó đã kết nối HDFS thành công.
3. **KHÔNG bật đồng bộ MongoDB Replica Set** khi HDFS đang truyền hàng GB qua `setrep` / `balancer` (đợi HDFS truyền xong để tránh nghẽn băng thông mạng).
4. **Giữ nguyên `docker-compose.yml` gốc** để Máy 1 vẫn chạy độc lập 1 máy được khi 2 máy kia tắt (tránh kẹt quy tắc Quorum 2/3 của MongoDB & Kafka).
5. **Chỉ thực hiện đúng phần dành cho máy mình** (Máy 1 / Máy 2 / Máy 3).

---

## Bảng Thông Số Cụm (Điền IP Tailscale thực tế)

| Vai trò | Tên máy | IP Tailscale (`tailscale ip -4`) | `NODE_ID` |
| :--- | :--- | :--- | :---: |
| **Máy 1 (Lead / Master)** | Máy chủ chính | `100.84.230.46` | `1` |
| **Máy 2 (Worker 2)** | Laptop thành viên 2 | `<IP_MAY_2>` | `2` |
| **Máy 3 (Worker 3)** | Laptop thành viên 3 | `<IP_MAY_3>` | `3` |

> **Lệnh lấy IP cho AI trên từng máy:** `tailscale ip -4`

---

## GIAI ĐOẠN 1: Chuẩn Bị Song Song Trên Cả 3 Máy (Làm ngay được)

### Trên Máy 2 & Máy 3 (AI trên 2 máy chạy song song)

1. **Đồng bộ code mới nhất (nhánh `feature/hdfs-spark-app-system`):**
   ```powershell
   git fetch origin
   git checkout feature/hdfs-spark-app-system
   git pull origin feature/hdfs-spark-app-system
   ```

2. **Tạo `.venv` Python 3.10 & cài đúng thư viện khớp Máy 1** *(để chạy Spark Worker + NLP SVM)*:
   ```powershell
   py -3.10 -m venv .venv
   .\.venv\Scripts\python.exe -m pip install --upgrade pip
   .\.venv\Scripts\pip.exe install -r requirements.txt
   ```
   Kiểm tra các thư viện bắt buộc và file model NLP đều sẵn sàng:
   ```powershell
   .\.venv\Scripts\python.exe -c "import pyspark, pandas, pyarrow, sklearn, joblib, underthesea, pyvi; print('OK:', pyspark.__version__)"
   Test-Path .\models\3_Max_Single_F1_SVM.pkl
   ```
   *(Phải in `OK: 3.5.1` và `True`).*

3. **Tạo thư mục scratch cho Spark Worker:**
   ```powershell
   if (Test-Path D:\) { New-Item -ItemType Directory -Force -Path D:\spark-temp | Out-Null }
   ```

4. **Mở Windows Firewall cho toàn bộ dải IP Tailscale (`100.64.0.0/10`)** *(chạy PowerShell Run as Administrator)*:
   ```powershell
   New-NetFirewallRule -DisplayName "Tailscale BigData Cluster" -Direction Inbound -RemoteAddress 100.64.0.0/10 -Action Allow
   ```

5. **Kiểm tra Docker Desktop đã chạy** *(cần cho MongoDB & Kafka)*:
   ```powershell
   docker info --format "{{.ServerVersion}}"
   ```

### Trên Máy 1 (Lead)
1. Chạy lệnh mở Firewall cho Tailscale (nếu chưa có rule `100.64.0.0/10`):
   ```powershell
   New-NetFirewallRule -DisplayName "Tailscale BigData Cluster" -Direction Inbound -RemoteAddress 100.64.0.0/10 -Action Allow
   ```
2. Kiểm tra kết nối thông 2 máy kia:
   ```powershell
   tailscale ping <IP_MAY_2>
   tailscale ping <IP_MAY_3>
   ```

---

## GIAI ĐOẠN 2: Dựng Tầng Xử Lý — Spark Standalone (1 Master + 3 Worker)

Không cần tải riêng bộ cài Spark; tận dụng trực tiếp `spark-class.cmd` có sẵn trong `.venv\Lib\site-packages\pyspark\bin\`.

### Bước 2.1 — Máy 1 bật Spark Master + Worker 1
Mở 2 cửa sổ PowerShell riêng (hoặc chạy background):

**Cửa sổ 1 (Spark Master):**
```powershell
$env:JAVA_HOME = "D:\Java\jdk8"
$env:HADOOP_HOME = "D:\hadoop-3.3.6"
$env:SPARK_HOME = "$PWD\.venv\Lib\site-packages\pyspark"
$env:SPARK_LOCAL_IP = "100.84.230.46"
.\.venv\Lib\site-packages\pyspark\bin\spark-class.cmd org.apache.spark.deploy.master.Master --host 100.84.230.46 --port 7077 --webui-port 8080
```

**Cửa sổ 2 (Spark Worker 1 trên Máy 1):**
```powershell
$env:JAVA_HOME = "D:\Java\jdk8"
$env:HADOOP_HOME = "D:\hadoop-3.3.6"
$env:SPARK_HOME = "$PWD\.venv\Lib\site-packages\pyspark"
$env:SPARK_LOCAL_IP = "100.84.230.46"
$env:PYSPARK_PYTHON = "$PWD\.venv\Scripts\python.exe"
.\.venv\Lib\site-packages\pyspark\bin\spark-class.cmd org.apache.spark.deploy.worker.Worker spark://100.84.230.46:7077 --host 100.84.230.46 --cores 4 --memory 4g
```

### Bước 2.2 — Máy 2 & Máy 3 bật Spark Worker (thay `<IP_MAY_NAY>` bằng IP Tailscale của máy đó)
```powershell
$env:JAVA_HOME = "D:\Java\jdk8"
$env:HADOOP_HOME = "D:\hadoop-3.3.6"
$env:SPARK_HOME = "$PWD\.venv\Lib\site-packages\pyspark"
$env:SPARK_LOCAL_IP = "<IP_MAY_NAY>"
$env:PYSPARK_PYTHON = "$PWD\.venv\Scripts\python.exe"
.\.venv\Lib\site-packages\pyspark\bin\spark-class.cmd org.apache.spark.deploy.worker.Worker spark://100.84.230.46:7077 --host <IP_MAY_NAY> --cores 4 --memory 4g
```

### Bước 2.3 — Kiểm tra & chạy thử phân tán
1. Mở trình duyệt: `http://100.84.230.46:8080` → mục **Workers** phải hiện **3 máy `ALIVE`**.
2. Trên Máy 1, muốn chạy PySpark qua cụm thay vì `local[4]`, đổi trong `.env`:
   ```env
   SPARK_MASTER=spark://100.84.230.46:7077
   ```
   *(Lưu ý: Khi chạy Driver trên Máy 1 nối tới cụm Tailscale, đảm bảo trong `src/processing/spark_session.py` có thêm `.config("spark.driver.host", "100.84.230.46")` và `.config("spark.driver.bindAddress", "0.0.0.0")` để Worker 2 & 3 trả kết quả về đúng Máy 1).*

---

## GIAI ĐOẠN 3: Dựng Tầng Phục Vụ — MongoDB Replica Set (`rs0` — 3 Node)

> **Lưu ý:** Chỉ chạy giai đoạn này **sau khi HDFS `setrep 2` đã truyền xong** để không bị nghẽn mạng.

Vì MongoDB hiện tại bật xác thực (`admin` / `changeme`), Replica Set 3 node bắt buộc phải dùng chung 1 file **keyfile** nội bộ.

### Bước 3.1 — Tạo & đồng bộ `mongo-keyfile`
* **Trên Máy 1:** Tạo 1 keyfile ngẫu nhiên:
  ```powershell
  .\.venv\Scripts\python.exe -c "import secrets, base64; open('mongo-keyfile', 'w').write(base64.b64encode(secrets.token_bytes(512)).decode())"
  ```
* Gửi file `mongo-keyfile` này cho Máy 2 & Máy 3 đặt cùng thư mục gốc dự án (tuyệt đối **không commit `mongo-keyfile` lên GitHub công khai**).

### Bước 3.2 — Chạy container MongoDB Replica Set trên cả 3 máy
* **Máy 1:** Tạm dừng container MongoDB đơn hiện tại (dữ liệu trong volume cũ vẫn còn nguyên, **không dùng `down -v`**):
  ```powershell
  docker compose stop mongodb
  ```
* Tạo file `docker-compose.cluster.yml` trên cả 3 máy (dùng chung, mỗi máy chỉ truyền `NODE_IP` của chính mình):
  ```yaml
  services:
    mongodb-rs:
      image: mongo:7.0
      container_name: nhom12-mongo-rs
      restart: unless-stopped
      ports:
        - "27017:27017"
      environment:
        MONGO_INITDB_ROOT_USERNAME: ${MONGO_INITDB_ROOT_USERNAME:-admin}
        MONGO_INITDB_ROOT_PASSWORD: ${MONGO_INITDB_ROOT_PASSWORD:-changeme}
      volumes:
        - mongo_data:/data/db
        - ./mongo-keyfile:/etc/mongo-keyfile-src:ro
      entrypoint:
        - bash
        - -c
        - cp /etc/mongo-keyfile-src /tmp/mongo-keyfile && chmod 400 /tmp/mongo-keyfile && chown 999:999 /tmp/mongo-keyfile && exec docker-entrypoint.sh mongod --replSet rs0 --bind_ip_all --keyFile /tmp/mongo-keyfile

  volumes:
    mongo_data:
      external: true
      name: nhom12-bigdata_mongo_data
  ```
  *(Lưu ý cho AI trên Máy 2 & Máy 3: nếu chưa có sẵn volume `nhom12-bigdata_mongo_data`, bỏ 2 dòng `external: true` / `name:` để Docker tự tạo volume mới rỗng; Máy 1 giữ `external: true` để tái sử dụng nguyên 1,15 GB dữ liệu hiện có).*

* Chạy trên cả 3 máy:
  ```powershell
  docker compose -f docker-compose.cluster.yml up -d
  ```

### Bước 3.3 — Khởi tạo Replica Set (chỉ chạy 1 lần trên Máy 1)
```powershell
docker exec -it nhom12-mongo-rs mongosh -u admin -p changeme --authenticationDatabase admin --eval '
rs.initiate({
  _id: "rs0",
  members: [
    { _id: 0, host: "100.84.230.46:27017", priority: 2 },
    { _id: 1, host: "<IP_MAY_2>:27017", priority: 1 },
    { _id: 2, host: "<IP_MAY_3>:27017", priority: 1 }
  ]
})
'
```
Đợi 1–2 phút để Máy 2 & Máy 3 đồng bộ dữ liệu từ Máy 1, rồi kiểm tra:
```powershell
docker exec -it nhom12-mongo-rs mongosh -u admin -p changeme --authenticationDatabase admin --eval "rs.status().members.map(m => ({name: m.name, stateStr: m.stateStr}))"
```
Phải thấy **1 `PRIMARY`** (Máy 1) và **2 `SECONDARY`** (Máy 2, Máy 3).

### Bước 3.4 — Cập nhật `.env` khi chạy chế độ cụm
```env
MONGO_URI=mongodb://admin:changeme@100.84.230.46:27017,<IP_MAY_2>:27017,<IP_MAY_3>:27017/?authSource=admin&replicaSet=rs0&readPreference=secondaryPreferred
```

---

## GIAI ĐOẠN 4 (Tùy Chọn): Dựng Tầng Thu Thập — Kafka KRaft (3 Broker)

Nếu muốn phân tán nốt tầng Kafka (thay `zookeeper` + 1 `kafka` bằng 3 Broker KRaft), thêm service `kafka-cluster` vào `docker-compose.cluster.yml` trên cả 3 máy (dùng chung `CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk`), mỗi máy đặt trong `.env`:
```env
NODE_ID=1          # Máy 1 = 1, Máy 2 = 2, Máy 3 = 3
NODE_IP=100.x.x.x  # IP Tailscale của máy hiện tại
```
Cấu hình mẫu cho `kafka-cluster` (`confluentinc/cp-kafka:7.6.1`):
```yaml
  kafka-cluster:
    image: confluentinc/cp-kafka:7.6.1
    container_name: nhom12-kafka-rs
    ports:
      - "9092:9092"
      - "9093:9093"
    environment:
      KAFKA_NODE_ID: ${NODE_ID}
      KAFKA_PROCESS_ROLES: "broker,controller"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@100.84.230.46:9093,2@<IP_MAY_2>:9093,3@<IP_MAY_3>:9093"
      KAFKA_LISTENERS: "PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://${NODE_IP}:9092"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"
    volumes:
      - kafka_kraft_data:/var/lib/kafka/data
```
Sau khi `up -d` trên cả 3 máy, tạo topic nhân bản 3 bản và đổi `.env`:
```env
KAFKA_BOOTSTRAP_SERVERS=100.84.230.46:9092,<IP_MAY_2>:9092,<IP_MAY_3>:9092
```

---

## GIAI ĐOẠN 5: Checklist Thực Nghiệm Lấy Số Liệu Cho Báo Cáo (Chương 4)

Sau khi cả cụm lên xanh, chạy 4 bài test sau và chụp ảnh màn hình:
1. **Chụp ảnh trạng thái cụm:** HDFS UI (`:9870` đủ 3 DataNode), Spark Master UI (`:8080` đủ 3 Worker ALIVE), MongoDB `rs.status()` (1 Primary + 2 Secondary).
2. **Đo mở rộng ngang Spark:** Chạy cùng 1 file test (~200k–500k dòng) ở 3 cấu hình **1 Worker vs 2 Worker vs 3 Worker**, ghi lại thời gian hoàn thành.
3. **Chaos Test chịu lỗi:**
   - Tắt nóng 1 DataNode → chứng minh đọc/ghi HDFS vẫn chạy.
   - Tắt nóng 1 Spark Worker giữa lúc chạy job → chứng minh Master tự giao lại task cho 2 Worker còn lại.
   - Tắt nóng MongoDB Primary (`docker stop nhom12-mongo-rs` trên Máy 1) → đo số giây Máy 2/3 tự bầu làm Primary mới và API Web vẫn truy vấn bình thường.
4. **Kiểm chứng khử trùng lặp:** Gửi 1.000 dòng có chèn 50 dòng trùng `record_id` → chứng minh Bronze lưu đủ 1.000, Silver & MongoDB chỉ lưu 950.
