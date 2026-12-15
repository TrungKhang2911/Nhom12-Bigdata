# HƯỚNG DẪN XÂY DỰNG FRONTEND NGƯỜI DÙNG CUỐI (END-USER)

Tài liệu này dành cho thành viên phát triển **Giao diện Người dùng Cuối (Frontend)** kết nối vào **Backend API Server** của Nhóm 12 Big Data.  
Bạn **không cần cài Hadoop, Spark, Kafka hay MongoDB** — chỉ cần dựng Frontend (React, Next.js, Vue, hoặc HTML/CSS/JS) và gọi REST API lấy dữ liệu thật (**11,142 ứng dụng/sản phẩm** & **35.3+ triệu bình luận đã chạy NLP + Data Mining**).

---

## 1. Cách khởi động & Địa chỉ API Server

### Trên máy Server (Máy 1 — chủ CSDL)
Chỉ cần đảm bảo MongoDB đang chạy (`docker compose up -d mongodb`) và bật API Server:
```powershell
.\.venv\Scripts\python.exe -m src.api.server --host 0.0.0.0 --port 8000
```

### Địa chỉ `API_BASE_URL` cho máy Frontend
| Môi trường kết nối | `API_BASE_URL` | Tài liệu Swagger thử trực tiếp |
|---|---|---|
| Chạy cùng máy Server | `http://localhost:8000` | `http://localhost:8000/docs` |
| Cùng Wi-Fi (phòng học / bảo vệ) | `http://<IP_LAN_MAY_1>:8000` | `http://<IP_LAN_MAY_1>:8000/docs` |
| Khác nhà (qua **Tailscale**) | `http://100.84.230.46:8000` | `http://100.84.230.46:8000/docs` |
| Public Internet (Cloudflare Tunnel) | `https://<ten-mien>.trycloudflare.com` | `https://<ten-mien>.trycloudflare.com/docs` |

> **CORS:** API đã mở sẵn `Access-Control-Allow-Origin: *`, Frontend ở mọi cổng (`localhost:3000`, `localhost:5173`, ...) gọi trực tiếp không bị lỗi CORS.  
> **Firewall máy Server (nếu máy khác không truy cập được cổng 8000):** chạy 1 lần bằng PowerShell Admin:
> ```powershell
> New-NetFirewallRule -DisplayName "Nhom12 FastAPI 8000" -Direction Inbound -LocalPort 8000 -Protocol TCP -Action Allow
> ```

---

## 2. Danh sách REST API Endpoints

### 2.1. Kiểm tra kết nối & Tổng quan hệ thống
- **`GET /api/health`** — Kiểm tra API & MongoDB online.
- **`GET /api/overview`** — Lấy KPI trang chủ *(cache 60s)*:
  ```json
  {
    "total_apps": 9213,
    "total_reviews": 31513469,
    "valid_reviews": 24800000,
    "overall_avg_rating": 4.18,
    "overall_pos_pct": 68.4,
    "platforms": ["app_store", "google_play"],
    "categories": ["Games", "Finance", "Shopping", "..."]
  }
  ```

### 2.2. Bảng nổi bật Trang chủ (Leaderboards)
- **`GET /api/highlights?min_reviews=1000&limit=10`**
  - Trả về 3 danh sách sẵn sàng render 3 thẻ/carousel trên Trang chủ:
    - `top_trusted`: Top ứng dụng có **Điểm Tin Cậy AI (`trust_score`)** cao nhất.
    - `most_reviewed`: Ứng dụng có nhiều lượt đánh giá nhất.
    - `warning_gap`: Ứng dụng có **Độ lệch Sao–Lời (`rating_sentiment_gap`)** lớn nhất *(cảnh báo sao cao nhưng bình luận chê nhiều)*.

### 2.3. Tìm kiếm, Lọc & Phân trang Ứng dụng
- **`GET /api/apps`**
  - Query params:
    - `q`: từ khóa tìm theo tên app, package ID, nhà phát triển, thể loại (VD: `lien quan`, `shopee`, `facebook`).
    - `source_domain`: `all` | `google_play` | `app_store` | `tiki`.
    - `category`: `all` hoặc tên thể loại từ `/api/overview`.
    - `cluster_code`: `all` hoặc mã cụm K-Means từ `/api/insights/clusters` (VD: `popular_mainstream`, `trusted_stable`, `moderate_mixed`, `rating_text_mismatch`, `high_complaint_risk`).
    - `min_reviews`: số bình luận tối thiểu (VD: `100`).
    - `sort_by`: `total_reviews` | `trust_score` | `pos_pct` | `neg_pct` | `avg_rating` | `gap`.
    - `page` (mặc định `1`), `page_size` (mặc định `20`, tối đa `100`).
  - Response:
    ```json
    {
      "total": 9213,
      "page": 1,
      "page_size": 20,
      "total_pages": 461,
      "items": [
        {
          "entity_key": "11d1fdf64b97a8756e2f4a9187ba9f952ccbd2a7d26bc54cc607c0a00ce087ee",
          "source_domain": "app_store",
          "item_id": "1150288115",
          "item_name": "Garena Liên Quân Mobile",
          "category": "Games",
          "brand_or_developer": "GARENA GAMES PRIVATE LIMITED",
          "verdict": "consider",
          "verdict_label": "Cân nhắc",
          "scorecard": {
            "total_reviews": 246861,
            "valid_reviews": 210400,
            "recent_30d_reviews": 1520,
            "avg_rating": 3.45,
            "trust_score": 58.2,
            "pos_pct": 42.1,
            "neu_pct": 14.3,
            "neg_pct": 43.6,
            "rating_sentiment_gap": 12.4
          }
        }
      ]
    }
    ```

### 2.4. Hồ sơ Chi tiết 1 Ứng dụng
- **`GET /api/apps/{entity_key}`**
  - Trả về đầy đủ `scorecard`, `verdict`, `persona` (chân dung K-Means), `anomaly_summary` (số ngày bão tiêu cực & `max_zscore`), `aspects` (8 khía cạnh), và 4 mảng tóm tắt tự động:
    - `pros`: tối đa 4 điểm mạnh nổi bật nhất (theo khía cạnh).
    - `cons`: tối đa 4 điểm yếu bị phàn nàn nhiều nhất (theo khía cạnh).
    - `top_pos_phrases`: Top cụm từ người dùng hay khen (N-gram Data Mining, gồm `phrase`, `count`).
    - `top_neg_phrases`: Top cụm từ người dùng hay phàn nàn (N-gram Data Mining, gồm `phrase`, `count`).

### 2.5. Biểu đồ Xu hướng Tích lũy & theo Ngày
- **`GET /api/apps/{entity_key}/timeline?limit_days=365`**
  - Trả về mảng `items` gồm cả chỉ số theo ngày (`date`, `review_count`, `avg_rating`, `pos_count`, `neu_count`, `neg_count`, `is_anomaly`, `anomaly_zscore`) **và bộ chỉ số tích lũy mượt (`cum_review_count`, `cum_pos_count`, `cum_neu_count`, `cum_neg_count`, `cum_pos_pct`, `cum_neg_pct`, `cum_avg_rating`)** để vẽ biểu đồ Stacked Area / Line tích lũy cực mượt (và gắn chấm đỏ cảnh báo cho các ngày có `is_anomaly: true`).

### 2.6. Danh sách Bình luận Chi tiết (có lọc Cảm xúc & Khía cạnh)
- **`GET /api/apps/{entity_key}/reviews`**
  - Query params:
    - `sentiment_label`: `all` | `Positive` | `Neutral` | `Negative`
    - `aspect`: `all` hoặc tên 1 trong 8 khía cạnh
    - `keyword`: từ khóa tìm trong nội dung bình luận
    - `sort_by`: `helpful_votes` | `newest` | `highest_score` | `lowest_score`
    - `page`, `page_size`

### 2.7. So sánh 2–4 Ứng dụng Song song
- **`GET /api/compare?keys={entity_key_1},{entity_key_2}`**
  - Trả về mảng `apps` gồm đầy đủ `scorecard`, `aspects`, `pros`, `cons` của từng app để vẽ bảng so sánh & biểu đồ Radar chồng nhau.

### 2.8. Phân tích NLP Trực tiếp 1 Câu Bình luận
- **`POST /api/nlp/analyze`**
  - Body JSON:
    ```json
    {
      "text": "App giao diện đẹp nhưng bản cập nhật mới hay bị lag và văng game quá!",
      "rating": 3
    }
    ```
  - Response trả về `quality_status`, `cleaned_text`, `sentiment_label`, `sentiment_score` và danh sách `aspects` bóc tách được.

### 2.9. Khai phá Dữ liệu — Data Mining Insights (K-Means & Anomaly Detection)
- **`GET /api/insights/clusters`** *(cache 60s)* — Thống kê các cụm chân dung ứng dụng từ thuật toán **K-Means Clustering**:
  ```json
  {
    "count": 6,
    "clusters": [
      {
        "cluster_id": 0,
        "cluster_code": "trusted_stable",
        "cluster_label": "Ứng dụng uy tín & ổn định",
        "app_count": 1980,
        "avg_rating": 4.36,
        "avg_trust_score": 84.5,
        "avg_pos_pct": 82.8,
        "avg_neg_pct": 12.5
      }
    ]
  }
  ```
  *(Khi người dùng bấm vào 1 cụm, gọi `GET /api/apps?cluster_code=<cluster_code>` để lọc danh sách ứng dụng thuộc cụm đó).*

- **`GET /api/insights/anomalies?limit=30`** *(cache 60s, tối đa `100`)* — Top ứng dụng/sản phẩm phát hiện **bão bình luận tiêu cực** gần nhất (Z-score Anomaly Detection):
  ```json
  {
    "count": 30,
    "items": [
      {
        "entity_key": "...",
        "item_name": "Facebook",
        "source_domain": "google_play",
        "persona": { "cluster_code": "moderate_mixed", "cluster_label": "Trải nghiệm trung bình" },
        "anomaly_summary": {
          "anomaly_days_count": 111,
          "latest_anomaly_date": "2026-...",
          "max_zscore": 1139.56
        },
        "scorecard": { "total_reviews": 676767, "avg_rating": 2.95, "trust_score": 53.1 }
      }
    ]
  }
  ```

---

## 3. Gợi ý Thiết kế 5 Màn hình Frontend (UX cho Người dùng Cuối)

1. **Trang chủ (`/`):**
   - Hero section với **Thanh tìm kiếm lớn** (debounce 300ms gọi `/api/apps?q=...`) + bộ lọc nhanh Nền tảng (`Google Play`, `App Store`, `Tiki`), Thể loại và **Cụm K-Means (`cluster_code`)**.
   - KPI tổng quan từ `/api/overview` (VD: *"35.3 triệu bình luận • 11,142 ứng dụng & sản phẩm phân tích bởi AI"*).
   - 3 hàng thẻ từ `/api/highlights`: *Top Uy tín AI*, *Phổ biến nhất*, *Cảnh báo lệch Sao–Lời*.
2. **Trang Khai phá Dữ liệu — Data Mining Insights (`/insights`):**
   - **Khối Phân cụm Chân dung K-Means (`/api/insights/clusters`):** Hiển thị 5 thẻ/biểu đồ cột nhóm app (*Ứng dụng phổ biến quy mô lớn*, *Uy tín & ổn định*, *Trải nghiệm trung bình*, *Lệch Sao–Lời*, *Cảnh báo nhiều phàn nàn*) kèm số lượng app, Sao TB, Trust Score TB. Khi bấm vào 1 cụm → lọc danh sách app bằng `GET /api/apps?cluster_code=<cluster_code>`.
   - **Khối Cảnh báo Bão Tiêu cực (`/api/insights/anomalies?limit=30`):** Bảng/thẻ cảnh báo các ứng dụng có lượng chê tăng đột biến (hiển thị tên app, ngày bão gần nhất `latest_anomaly_date`, số ngày bão `anomaly_days_count`, `max_zscore`), bấm vào mở thẳng trang Chi tiết App.
3. **Trang Chi tiết App (`/app/:entity_key`):**
   - Header: Tên App, Nền tảng badge (`Google Play` / `App Store` / `Tiki`), Thể loại, **Điểm Tin Cậy AI (0–100)**, badge `verdict_label`, **Huy hiệu Chân dung K-Means (`persona.cluster_label`)** và **Badge cảnh báo đỏ** nếu `anomaly_summary.anomaly_days_count > 0`.
   - Khối **Ưu điểm (`pros`) vs. Nhược điểm (`cons`)** theo khía cạnh + **Tag cụm từ Khen/Chê N-gram (`top_pos_phrases` màu xanh, `top_neg_phrases` màu đỏ kèm số lần xuất hiện)** — bấm vào tag sẽ lọc danh sách bình luận bên dưới theo từ khóa đó.
   - Biểu đồ **8 Khía cạnh** (Horizontal Bar / Radar) + Biểu đồ **Xu hướng theo thời gian (`/timeline`)**: mặc định hiển thị đường tích lũy (`cum_*`), có nút chuyển sang chế độ theo ngày và **đánh dấu chấm đỏ/hình thoi** ở các ngày có `is_anomaly: true` (kèm tooltip `anomaly_zscore`).
   - Trình duyệt bình luận (`/reviews`) có tab lọc `Tất cả / Tích cực / Trung tính / Tiêu cực` + phân trang.
4. **Trang So sánh App (`/compare`):**
   - Cho người dùng chọn 2–3 ứng dụng bất kỳ → gọi `/api/compare?keys=...` hiển thị cột so sánh Trust Score, Cụm K-Means, % Tích cực, % Tiêu cực và Radar Chart 8 khía cạnh.
5. **Trang Thử nghiệm AI (`/nlp-check`):**
   - Ô nhập bình luận tiếng Việt + chọn số sao → gọi `POST /api/nlp/analyze` hiển thị nhãn cảm xúc & khía cạnh realtime.

---

## 4. Ví dụ Gọi API nhanh (JavaScript / React / Next.js)

```javascript
const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://100.84.230.46:8000";

// 1. Tìm kiếm ứng dụng có phân trang
export async function searchApps({ q = "", domain = "all", sortBy = "total_reviews", page = 1 } = {}) {
  const params = new URLSearchParams({ q, source_domain: domain, sort_by: sortBy, page, page_size: 20 });
  const res = await fetch(`${API_BASE}/api/apps?${params}`);
  if (!res.ok) throw new Error(`API error: ${res.status}`);
  return res.json();
}

// 2. Lấy chi tiết 1 ứng dụng
export async function getAppDetail(entityKey) {
  const res = await fetch(`${API_BASE}/api/apps/${entityKey}`);
  if (!res.ok) throw new Error(`App not found`);
  return res.json();
}

// 3. Phân tích cảm xúc 1 câu bình luận
export async function analyzeReview(text, rating = 5) {
  const res = await fetch(`${API_BASE}/api/nlp/analyze`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ text, rating }),
  });
  return res.json();
}

// 4. Autocomplete / Đề xuất nhanh khi gõ ô tìm kiếm (debounce 300ms, gọi thẳng /api/apps)
export async function suggestApps(keyword, limit = 5) {
  const q = (keyword || "").trim();
  if (q.length < 2) return [];
  const params = new URLSearchParams({
    q,
    page: 1,
    page_size: limit,
    sort_by: "total_reviews",
  });
  const res = await fetch(`${API_BASE}/api/apps?${params}`);
  if (!res.ok) return [];
  const data = await res.json();
  return data.items || [];
}

// 5. Lấy thống kê các cụm K-Means (App Personas) & Cảnh báo bão tiêu cực (Anomaly)
export async function getPersonaClusters() {
  const res = await fetch(`${API_BASE}/api/insights/clusters`);
  if (!res.ok) throw new Error(`API error: ${res.status}`);
  return res.json();
}

export async function getAnomalyAlerts(limit = 30) {
  const res = await fetch(`${API_BASE}/api/insights/anomalies?limit=${limit}`);
  if (!res.ok) throw new Error(`API error: ${res.status}`);
  return res.json();
}
```

---

## 5. Khuyến nghị Tech Stack Frontend
- **Khuyên dùng:** **Next.js (App Router) hoặc Vite + React + TypeScript + Tailwind CSS + Recharts** *(hoặc Apache ECharts cho biểu đồ Radar/Timeline đẹp mắt)*.
- **Lưu cấu hình URL trong `.env.local` của Frontend:**
  ```env
  NEXT_PUBLIC_API_URL=http://100.84.230.46:8000
  ```
  *(Khi đổi từ Tailscale sang Wi-Fi LAN hoặc Cloudflare Tunnel chỉ cần đổi đúng 1 dòng này).*

---

## 6. Hướng dẫn Deploy & Public để Người dùng Cuối Truy cập

Tùy bối cảnh sử dụng (demo trên lớp, test trong nhóm hay gửi link public qua Internet), chọn 1 trong 3 cách dưới đây:

### Cách 1 — Public ra Internet miễn phí bằng Cloudflare Tunnel *(Nhanh nhất, tự có HTTPS)*
Phù hợp để gửi link cho **bất kỳ ai (giảng viên, bạn bè)** mở trực tiếp trên điện thoại/máy tính mà không cần cùng Wi-Fi hay cài Tailscale.

1. **Cài `cloudflared` (1 lần duy nhất trên máy Server):**
   ```powershell
   winget install --id Cloudflare.cloudflared
   ```
2. **Bật Backend API (`8000`)** trên máy Server:
   ```powershell
   .\.venv\Scripts\python.exe -m src.api.server --host 0.0.0.0 --port 8000
   ```
3. **Tạo link HTTPS công khai cho API:**
   ```powershell
   cloudflared tunnel --url http://localhost:8000
   ```
   Cloudflare sẽ in ra 1 link dạng `https://xxxx-yyyy.trycloudflare.com` (dùng làm `NEXT_PUBLIC_API_URL`).
4. **Mẹo chỉ cần 1 link duy nhất (nếu Frontend dùng Next.js):**
   Cấu hình `rewrites` trong `next.config.js` để chuyển tiếp `/api/:path*` → `http://localhost:8000/api/:path*`, rồi chỉ cần chạy 1 lệnh `cloudflared tunnel --url http://localhost:3000` là cả Web + API đều đi qua chung 1 link HTTPS!

---

### Cách 2 — Deploy Frontend lên Vercel (miễn phí) + Nối API về Máy Server
Phù hợp khi bạn làm Frontend dùng **Next.js / React** và muốn có tên miền gọn đẹp (`https://nhom12-app.vercel.app`):

1. Push code Frontend lên 1 repository GitHub (hoặc chọn Root Directory = `frontend` nếu để chung repo).
2. Vào [vercel.com](https://vercel.com) → **Add New Project** → chọn repo Frontend.
3. Trong mục **Environment Variables**, thêm:
   - `NEXT_PUBLIC_API_URL` = `https://xxxx-yyyy.trycloudflare.com` *(link Cloudflare Tunnel của bước 3 ở Cách 1 — lưu ý bắt buộc dùng `https://` để không bị trình duyệt chặn Mixed Content)*.
4. Bấm **Deploy** → gửi link `.vercel.app` cho người dùng cuối truy cập!

---

### Cách 3 — Chạy nội bộ khi Thuyết trình (Cùng Wi-Fi hoặc Tailscale)
Không cần phụ thuộc Tunnel bên ngoài, độ trễ gần như bằng 0:
1. Mở Firewall cổng `8000` (API) và `3000` (Frontend) trên máy Server (PowerShell Admin):
   ```powershell
   New-NetFirewallRule -DisplayName "Nhom12 Web 3000-8000" -Direction Inbound -LocalPort 3000,8000 -Protocol TCP -Action Allow
   ```
2. Bật API (`--host 0.0.0.0 --port 8000`) và Frontend (`npm run dev -- -H 0.0.0.0 -p 3000`).
3. Người dùng truy cập:
   - **Cùng Wi-Fi phòng học:** `http://<IP_LAN_MAY_1>:3000`
   - **Cùng mạng Tailscale:** `http://100.84.230.46:3000`

---

### Checklist Bảo mật trước khi Public cho Người dùng
- ✅ **Chỉ public** cổng Web (`3000`) và REST API (`8000`).
- ✅ **Rate Limit tích hợp sẵn trên API:** tối đa **`100` req/phút/IP** cho các API đọc (`GET /api/*`) và **`20` req/phút/IP** cho `POST /api/nlp/analyze` (vượt ngưỡng trả HTTP `429 Too Many Requests` kèm header `Retry-After`). Frontend nên debounce ô tìm kiếm (~300ms) và hiển thị thông báo nhẹ nếu nhận mã `429`.
- ✅ **Khóa CORS khi lên Production:** trên máy Server đặt biến môi trường `API_ALLOWED_ORIGINS=https://ten-app.vercel.app` trước khi chạy `src.api.server` để chỉ cho phép đúng domain Frontend gọi API.
- ❌ **Tuyệt đối KHÔNG public** ra Internet các cổng hạ tầng: MongoDB (`27017`), HDFS (`9000`, `9870`), Kafka (`9092`) và trang Admin DevOps (`8501`).
- ℹ️ Vì CSDL & API chạy trên máy Server cá nhân, nhớ giữ máy Server bật (MongoDB + `src.api.server` đang chạy) trong thời gian người dùng truy cập.
