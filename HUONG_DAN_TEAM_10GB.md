# Kế Hoạch Crawl Google Play Đa Máy — Mục Tiêu ≥ 10 GB Parquet (Nhóm 12)

Để cả nhóm nhanh chóng chạm mốc **≥ 10 GB file Parquet** (`~70+ triệu reviews`, chuẩn **17 cột**, `country=vn`, `language=vi`) mà **không bị trùng với Sơn và không bị trùng giữa các thành viên**, cả nhóm chỉ cần dùng **1 lệnh duy nhất** từ script `start_team_crawl.ps1`.

---

## 1. Cơ Chế Chống Trùng & Tăng Tốc Tối Đa (Chạy Là Lên Vài GB/Máy)

- **Chống trùng tuyệt đối 2 lớp (SHA-256)**:
  1. **Lớp 1 (`assignments.json`)**: Tự động lấy đúng **50% kho Google Play VN** thuộc quyền `teammate` → **0% trùng** với toàn bộ dữ liệu trên máy Sơn (hiện đã có ~2,6 GB và vẫn đang cào tiếp).
  2. **Lớp 2 (`-Member X -TotalMembers N`)**: Tự động băm `SHA-256` chia đều nửa `teammate` thành **N phần hoàn toàn tách biệt** cho từng người → **0% trùng nhau** kể cả khi tự động tìm thêm hàng nghìn app mới!
- **Nguồn app không bao giờ cạn**: Nạp sẵn **684 mega-app** ngay giây đầu (`config/teammate_mega_seeds.txt`) **kèm chạy nền 1.668 từ khóa** (`config/google_play_queries_expanded.txt`) để tự động tìm thêm **5.000 – 10.000+ app** nữa.
- **Chế độ `--high-review-first` + 6 workers + 100 trang/lượt**: Ưu tiên khóa chặt vào các app nhiều review thật để bơm dung lượng Parquet cực nhanh (**~250 MB Parquet/giờ/máy**).
- **Bài toán 10 GB**:
  - Máy Sơn đã có **~2,6 GB** và đang chạy **~0,25 GB/giờ**.
  - **3 đồng đội** chạy song song = **+0,75 GB/giờ** → Tổng tốc độ cả nhóm **~1 GB Parquet mỗi giờ** → chỉ cần **~7–8 tiếng** chạy song song là cả nhóm **vượt 10 GB Parquet**!

---

## 2. Hướng Dẫn Chạy Cho Từng Đồng Đội (Chỉ 2 Bước)

### Bước 1 — Cài môi trường (chỉ làm 1 lần đầu trên máy mới)
```powershell
git pull
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install requests==2.31.0 google-play-scraper==1.2.4 pandas==2.2.1 pyarrow>=14.0.0
```

### Bước 2 — Chọn đúng số thứ tự của mình và chạy (VD nhóm có 3 đồng đội chạy cùng Sơn)

- **Đồng đội 1**:
  ```powershell
  .\start_team_crawl.ps1 -Member 1 -TotalMembers 3
  ```
- **Đồng đội 2**:
  ```powershell
  .\start_team_crawl.ps1 -Member 2 -TotalMembers 3
  ```
- **Đồng đội 3**:
  ```powershell
  .\start_team_crawl.ps1 -Member 3 -TotalMembers 3
  ```

*(Nếu có **2 đồng đội** thì đổi `-TotalMembers 2` và chạy `-Member 1`, `-Member 2`. Nếu có **4 đồng đội** thì đổi `-TotalMembers 4` và chạy `-Member 1..4`. **Quan trọng**: tất cả phải dùng cùng 1 con số `-TotalMembers` và không đổi số `-Member` giữa chừng khi resume!)*

---

## 3. Chống Ngủ Khi Treo Máy (Bắt Buộc Trên Laptop Windows 11/10)

Laptop Windows dùng chuẩn *Modern Standby* sẽ tự ngắt Wi-Fi và đóng băng crawler nếu màn hình tự tắt. Chạy 2 lệnh sau trong PowerShell trước khi treo máy (và **giữ cắm sạc, không gập nắp, không bấm `Win + L`**):

```powershell
powercfg /change standby-timeout-ac 0
powercfg /change monitor-timeout-ac 0
```
*(Hạ độ sáng màn hình xuống mức thấp nhất. Sau khi crawl xong muốn bật lại tắt màn hình 15 phút thì chạy `powercfg /change monitor-timeout-ac 15`.)*

---

## 4. Theo Dõi, Dừng An Toàn & Nộp File Gộp 10 GB

- **Xem log chạy trực tiếp**:
  ```powershell
  Get-Content .\data\crawled\google_play_crawl.log -Tail 20 -Wait
  ```
- **Dừng an toàn** (chờ vài phút cho crawler đồng bộ nốt ra file Parquet rồi thoát hẳn):
  ```powershell
  .\stop_google_play_crawl.ps1
  ```
- **Nộp file**:
  1. Copy **bản sao** `data/crawled/google_play.parquet` ra ngoài và đổi tên thành:
     `google_play_member1.parquet`, `google_play_member2.parquet`, `google_play_member3.parquet`, ...
  2. **Không gửi / không gộp thư mục `.state/`**.
  3. Gộp toàn bộ file của Sơn + các đồng đội bằng PySpark:
     ```python
     df = spark.read.parquet("path/to/all_parquet_files/").dropDuplicates(["record_id"])
     ```
