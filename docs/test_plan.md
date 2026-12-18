# Kế Hoạch Kiểm Thử & Thực Nghiệm Báo Cáo (Chương 4) — Nhóm 12 (IT4931)

Tài liệu này tổng hợp toàn bộ **12 bài kiểm thử (6 nhóm)** bám sát kiến trúc thực tế của hệ thống **ReviewPulse (Nhóm 12)**, phân tách rõ:
- **✅ Đã có số đo thực tế** (lấy thẳng từ [system_report.md](system_report.md) đưa vào báo cáo).
- **🟡 Chạy bổ sung trên 1 máy** (chỉ cần Máy 1, ~3–5 phút).
- **🔴 Chạy bổ sung khi mở 3 máy** (2 máy kia chỉ cần nối cụm xong rồi giữ nguyên, **100% lệnh test & tắt nóng chạy ngay trên Máy 1**, ~10 phút).

---

## 1. Bảng Tổng Hợp 12 Bài Kiểm Thử Theo 6 Nhóm

| Nhóm | Mã | Tên bài kiểm thử | Chỉ số cần thu thập | Yêu cầu máy | Trạng thái |
| :--- | :---: | :--- | :--- | :---: | :---: |
| **1. HDFS Data Lake** | **T1.1** | Phân bổ Block & Nhân bản (`rep=2`) trên 3 DataNode | Số block/máy, `Under replicated = 0`, `Missing = 0` | 3 máy | ✅ Đã có số đo |
| | **T1.2** | Tối ưu Small Files (`--compact-silver` Atomic Swap) | Số file trước/sau (`30.575 → 398`, `-98,7%`), khớp 100% `34,65M` dòng | 1–3 máy | ✅ Đã có số đo |
| | **T1.3** | Chuẩn hóa Schema đa nguồn & Khử trùng lặp (`LEFT ANTI JOIN`) | Gộp 3 nguồn không lỗi; `1.000` dòng (50 trùng) → `950`; chạy lại = `0` dòng mới | 1–3 máy | ✅ Đã có số đo |
| **2. PySpark Batch** | **T2.1** | Mở rộng ngang Spark (`1` vs `2` vs `3` Workers trên `34,65M–35,39M` dòng) | `1W: 24,46s` → `3W: 16,39s (1,49×)` trên `34,65M` dòng; `2W (8c)` chạy đủ `35,39M` dòng (`152,79s` qua Tailscale WAN) | 3 máy | ✅ Đã có số đo |
| | **T2.2** | Hiệu năng NLP phân tán (`mapInPandas` + Apache Arrow) | **`~2.100 BL/giây`** (`13,62–14,96s` / `30.000` BL Tiki, `local[4]`, 0 OOM) | 1 máy | ✅ Đã có số đo |
| **3. AI / NLP & Data Mining** | **T3.1** | Chất lượng Mô hình SVM 3 lớp & Bộ lọc nhiễu Tiếng Việt | `26,94M` hợp lệ (`76,13%`) trên `35,39M` tổng; 11/11 ca biên PASS | 1 máy | ✅ Đã có số đo |
| | **T3.2** | Chất lượng Khai phá Dữ liệu (`11.142` app/sản phẩm) | **Silhouette Score = `0,2491`**; Case Study khớp sự cố thật (Google `22/06/2021`, Facebook `05/03/2024`) | 1 máy | ✅ Đã có số đo |
| **4. Streaming & Lock** | **T4.1** | Thuật toán Lập lịch Adaptive Velocity + Backoff | `hot: 2` • `active: 61` • `moderate: 165` • `dormant: 10.914` | 1 máy | ✅ Đã có số đo |
| | **T4.2** | Độ trễ End-to-End Streaming & Distributed Lock | Lock chặn & tự nhả sau `3,59s`; `50/50` BL qua Kafka 3-Node (`0,13s` produce / `0,74s` consume) → Spark NLP → HDFS + MongoDB `rs0` khớp **`100%`** (`33,84s`) | 3 máy | ✅ Đã có số đo |
| **5. Serving & API** | **T5.1** | Tối ưu Truy vấn MongoDB (Before vs After) | Timeline `4,18M` docs (`10,15 ms`), Overview (`58,85 ms`), Search (`44 ms`), cắt gọn `-703,5 MB` | 1–3 máy | ✅ Đã có số đo |
| | **T5.2** | Chịu tải đồng thời (`P50 / P95 / RPS`) & Bảo mật FastAPI | `56,8 – 268,8 req/s` (`0` lỗi), `P95` `40–266 ms`; Rate Limit `429` + Security Headers **PASS** | 1 máy | ✅ Đã có số đo |
| **6. Chịu lỗi (Chaos Test)** | **T6.1** | Bấm giờ Failover tự động trên cả 4 tầng phân tán | MongoDB Primary **`3,80s`** (rejoin `3,05s`) • Kafka Broker **`0` mất gói** (rejoin `10,95s`) • HDFS DataNode **`0` gián đoạn / `0` Missing** (rejoin `7,23s`) • Spark Worker **`SUCCEEDED 2,01M` dòng** (rejoin `6,15s`) | **3 máy** | ✅ Đã có số đo |

---

## 2. Chi Tiết Các Bài Test Bổ Sung — CHỈ CẦN 1 MÁY (Mất ~3–5 phút)

Toàn bộ các bài dưới đây chạy trực tiếp trên **Máy 1** (không cần 2 bạn kia bật máy):

1. **Thống kê thực tế từ MongoDB (T3.1, T3.2, T4.1):**
   - Tỷ lệ phân bố chất lượng bình luận trên toàn kho (`VALID_TEXT` vs `EMPTY` vs `EMOJI_ONLY` vs `SPAM/OFF_TOPIC`).
   - Phân bố `11.142` thực thể vào 4 tầng Adaptive Streaming (`hot_realtime`, `active`, `moderate`, `dormant`).
   - Tính **Silhouette Score** cho 5 cụm K-Means (`5.938` app đủ điều kiện) để chứng minh chất lượng phân cụm.
   - Trích **1 Case Study thật** về một ứng dụng có ngày Z-score bão tiêu cực cao nhất kèm danh sách cụm từ phàn nàn N-gram tương ứng.
2. **So sánh Apache Arrow Bật vs Tắt cho NLP SVM (T2.2):**
   - Chạy cùng tập mẫu `50.000` bình luận qua `apply_spark_nlp_pipeline` với `arrow.pyspark.enabled = true` vs `false`, ghi lại thời gian (s) và thông lượng (`bình luận/giây`).
3. **Đo End-to-End Streaming & Distributed Lock (T4.2):**
   - Bắn 1 lô sự kiện test (ví dụ `50` / `100` bình luận) vào Kafka → đo thời gian từ lúc gửi đến khi xuất hiện trong HDFS & MongoDB và kiểm chứng tỷ lệ khớp `100%`.
   - Giả lập giữ khóa `hdfs_silver_write_lock` và chứng minh Streaming tự tạm chờ đến khi nhả khóa mới ghi tiếp.
4. **Đo tải đồng thời FastAPI `P50 / P95 / RPS` & Bảo mật (T5.2):**
   - Bắn `50` request đồng thời vào `/api/overview`, `/api/apps?q=lien+quan`, `/api/apps/{id}/timeline`, `/api/insights/clusters` → ghi bảng `P50`, `P95`, `Max (ms)`, tỷ lệ lỗi `0%`.
   - Ghi nhận kết quả bắn `21` request liên tiếp vào `/api/nlp/analyze` → `20 × HTTP 200` và request thứ `21` trả `HTTP 429 Too Many Requests`.

---

## 3. Chi Tiết Các Bài Test Bổ Sung — CẦN MỞ 3 MÁY (Mất ~10 phút)

> **Lưu ý phối hợp nhóm:** 2 bạn kia (`LapcuaSon` & `desktop-g0s67fh`) **chỉ cần bật cụm nối vào Máy 1 rồi không cần đụng phím nữa**. Toàn bộ 5 kịch bản tắt nóng & bấm giờ đều chạy **ngay trên Máy 1**:

1. **Mốc `2 Workers (8 cores)` của Spark (T2.1):**
   - Chạy lại phép quét tổng hợp `34.656.014` dòng HDFS Silver với `spark.cores.max = 8` → hoàn thiện bảng 3 mốc **`1 Worker (4 cores)` → `2 Workers (8 cores)` → `3 Workers (12 cores)`**.
2. **Chaos Test 1 — Sập MongoDB Primary (`nhom12-mongo-rs` trên Máy 1):**
   - Đang chạy 3 node `rs0`, tắt `docker stop nhom12-mongo-rs` trên Máy 1 → script tự bấm giờ chính xác số giây Máy 2/3 bầu lên **`PRIMARY` mới** và FastAPI trả `200 OK` đủ `11.142` entities → `docker start nhom12-mongo-rs` đo thời gian đồng bộ lại.
3. **Chaos Test 2 — Sập Kafka Broker (`nhom12-kafka-rs` trên Máy 1):**
   - Tắt `docker stop nhom12-kafka-rs` trên Máy 1 → đo số giây 2 Broker còn lại giữ Quorum `2/3`, gửi/nhận thử `50` tin nhắn không mất gói → `docker start nhom12-kafka-rs` kiểm tra `Lag = 0`.
4. **Chaos Test 3 — Sập 1 HDFS DataNode (tắt riêng DataNode 1 trên Máy 1, giữ nguyên NameNode):**
   - Tắt tiến trình `DataNode` trên Máy 1 → đo tốc độ đọc file từ HDFS Silver (chứng minh **0 giây gián đoạn**, `Missing blocks = 0` nhờ `rep = 2` nằm trên Máy 2 & 3) → bật lại DataNode 1 và đo thời gian đăng ký lại `In Service`.
5. **Chaos Test 4 — Sập 1 Spark Worker giữa lúc đang chạy job (tắt riêng Worker 1 trên Máy 1, giữ nguyên Master):**
   - Khởi chạy job quét `34,65M` dòng trên cả 3 Worker → sau 5 giây tắt ngang tiến trình `Worker` trên Máy 1 → chứng minh Spark Master tự động chạy lại các task bị mất trên Worker 2 & 3 và job vẫn kết thúc **`SUCCEEDED` (0 lỗi)** → bật lại Worker 1.

---

## 4. Tóm Tắt Các Số Liệu Đã Có Sẵn (Không Cần Đo Lại)

- **Unit & Integration Tests:** **24/24 PASS** (`test_mongo` 6/6, `test_hdfs_spark_system` 4/4, `test_data_mining` 3/3, `test_nlp_pipeline` 11/11).
- **HDFS 3 DataNode (`rep=2`):** `Under replicated blocks = 0`, `Missing blocks = 0`; phân bổ `1.300` blocks Máy 1 = `635` (LapcuaSon) + `665` (desktop-g0s67fh).
- **HDFS Silver Compaction:** `30.575 → 398` files (**`-98,7%`**), bảo toàn `34.656.014` dòng (`100%`).
- **Spark Horizontal Scaling (`34,65M` dòng):** `1 Worker (4 cores)` `24,46s` (`1,42M dòng/s`) → `3 Workers (12 cores)` **`16,39s` (`2,11M dòng/s`, tăng tốc `1,49×`)**.
- **Deduplication Integrity:** `1.000` đầu vào (50 trùng) → **`950` duy nhất (`PASS`)**.
- **Data Mining (`11.142` thực thể, `139,59s`):** K-Means `5` cụm (`1,82s`, `5.938` app), Anomaly Detection (`93,6s`, `576` app / `7.131` ngày), N-gram (`41,09s`, `5.615` app).
- **MongoDB Serving Latency:** Anomaly Alerts **`8,23 ms`**, Timeline `3,45M+` docs **`10,15 ms`**, Search không dấu **`44,01 ms`**, Clusters **`57,51 ms`**, Overview `$group` **`58,85 ms`**.
- **Pure NLP Throughput (`30.000` bình luận 100% có chữ `≥ 10` ký tự, TB `89` ký tự, `local[4]`):** **`15,45 giây`** (**`1.941 bình luận/giây`**, `96,1%` `VALID_TEXT`).

---

## 5. Kết Quả Các Thử Nghiệm Bổ Sung Chuyên Sâu (Đã Hoàn Tất 100%)

1. **[x] Mở rộng ngang Spark (`1` vs `2` Workers) trên mẫu ngẫu nhiên đồng nhất (`2.020.023` dòng, `16` phân vùng đều, `rep = 2`):**
   - `1 Worker (4c)`: **`7,49s`** (`269.623 dòng/s`) vs `2 Workers (8c)`: **`8,72s`** (`231.631 dòng/s`) → chứng minh với tác vụ nhỏ trên mạng Tailscale VPN, chi phí mạng vượt lợi ích song song; mở rộng ngang chỉ phát huy rõ ở quy mô lớn (`34,65M` dòng: `24,46s → 16,39s`, `1,49×`).
2. **[x] Stress Test Streaming chạm trần `5.000` bình luận 100% có chữ (`maxOffsetsPerTrigger = 5000`, TB `84,6` ký tự):**
   - Kafka Produce (`acks=all`): **`2,06s`** (`2.426 tin/s`) • Kafka Consume: **`0,74s`** • Spark Clean + NLP SVM + 8 khía cạnh + Dual-Sink (HDFS & MongoDB): **`30,54s`** → tổng **`31,28s`** (`~160 BL/s ≈ 575.000 BL/giờ`), khớp **`5.000 / 5.000` (`100%`)**, `96,1%` `VALID_TEXT`, `0` OOM.
3. **[x] Thống kê thực tế lượng bình luận đưa vào mỗi giờ (`daily_metrics` & `pipeline_runs`):**
   - Thực tế phát sinh toàn hệ thống: **`285 – 390 BL/giờ`** (30 ngày gần nhất `6.850 BL/ngày`, giai đoạn 2024–2026 `9.360 BL/ngày`, ngày đỉnh `03/07/2026` đạt `51.031 BL/ngày ≈ 2.126 BL/giờ`).
   - Nhật ký Streaming thực tế (`141` micro-batch, `83.115` BL): chạy liên tục ổn định **`2.932 BL/giờ`**; pha quét bù cao điểm **`50.374 BL/giờ`** (~`8,4%` công suất trần `600.000 BL/giờ`).
4. **[x] So sánh MongoDB Trước vs Sau Compound Index (`4,19 triệu` dòng `daily_metrics`, Messenger 365 ngày):**
   - Không Index (`COLLSCAN`): **`2.082,21 ms` (`2,08s`)** → Có Compound Index `(entity_key ASC, date DESC)`: **`7,86 ms`** (**nhanh gấp `265,0×`**).
