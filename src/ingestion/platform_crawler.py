"""Crawler đa nền tảng (Tiki, Google Play, App Store) lưu đúng 1 file Parquet chuẩn hóa/nền tảng.

Đặc điểm:
- Unified Schema gồm 17 cột chung (khớp HDFS/Spark/MongoDB).
- Chống trùng lặp tuyệt đối bằng `record_id` (SHA-256).
- Checkpoint SQLite WAL (`page` / `continuation_token`) hỗ trợ Resume & Early-Stop cập nhật mới.
- Mỗi nền tảng xuất đúng 1 file duy nhất (`tiki.parquet`, `google_play.parquet`, `app_store.parquet`),
  luôn được sắp xếp theo `(item_id ASC, review_time DESC, record_id ASC)` sau mỗi lần cập nhật.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
import shutil
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

import pandas as pd

DEFAULT_OUTPUT_DIR = Path("data/crawled")

PLATFORM_LABELS = {
    "tiki": "Tiki",
    "google_play": "Google Play",
    "app_store": "App Store",
}

PLATFORM_EXAMPLES = {
    "tiki": "https://tiki.vn/sach-nha-gia-kim-p52789367.html",
    "google_play": "https://play.google.com/store/apps/details?id=com.facebook.katana&hl=vi&gl=VN",
    "app_store": "https://apps.apple.com/vn/app/facebook/id284882215",
}

UNIFIED_COLUMNS = [
    "record_id",
    "entity_key",
    "source_domain",
    "domain_type",
    "country",
    "language",
    "item_id",
    "item_name",
    "category",
    "brand_or_developer",
    "source_review_id",
    "user_name",
    "rating",
    "review_time",
    "helpful_votes",
    "raw_text",
    "collected_at",
]

_DOMAIN_TYPES = {
    "tiki": "e-commerce",
    "google_play": "mobile_app",
    "app_store": "mobile_app",
}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _stable_hash(value: Any) -> str:
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _as_iso_datetime(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if not math.isfinite(value):
            return None
        seconds = float(value)
        if abs(seconds) >= 1e14:
            seconds /= 1_000_000.0
        elif abs(seconds) >= 1e11:
            seconds /= 1_000.0
        try:
            return datetime.fromtimestamp(seconds, tz=timezone.utc).isoformat()
        except (OverflowError, OSError, ValueError):
            return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
            dt = parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc).isoformat()
        except ValueError:
            return None
    return None


def _safe_rating(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num) or num < 0.0 or num > 5.0:
        return None
    return num


def _safe_int(value: Any) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def parse_target_url(source: str, url_or_id: str) -> Tuple[str, Dict[str, str]]:
    """Trích xuất `item_id` (và `country`/`language` nếu có) từ URL hoặc ID trực tiếp."""
    raw = (url_or_id or "").strip()
    if not raw:
        raise ValueError("URL hoặc mã sản phẩm/ứng dụng không được để trống.")

    extra: Dict[str, str] = {}

    if source == "tiki":
        if re.fullmatch(r"\d+", raw):
            return raw, extra
        match = re.search(r"-p(\d+)\.html", raw)
        if not match:
            match = re.search(r"(?:^|[/-])p(\d+)(?:\.html|[/?#]|$)", raw)
        if not match:
            parsed = urlparse(raw)
            qs = parse_qs(parsed.query)
            if "product_id" in qs and qs["product_id"][0].isdigit():
                return qs["product_id"][0], extra
            raise ValueError(f"URL Tiki không hợp lệ: {raw}")
        return match.group(1), extra

    if source == "google_play":
        if re.fullmatch(r"[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)+", raw):
            return raw, extra
        parsed = urlparse(raw)
        qs = parse_qs(parsed.query)
        app_id = (qs.get("id") or [""])[0].strip()
        if not re.fullmatch(r"[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)+", app_id):
            raise ValueError(f"URL Google Play không hợp lệ (thiếu ?id=...): {raw}")
        gl = (qs.get("gl") or [""])[0].strip().lower()
        hl = (qs.get("hl") or [""])[0].strip().lower()
        if len(gl) == 2 and gl.isalpha():
            extra["country"] = gl
        if hl:
            extra["language"] = hl.split("-")[0]
        return app_id, extra

    if source == "app_store":
        if re.fullmatch(r"\d+", raw):
            return raw, extra
        match = re.search(r"/id(\d+)", raw)
        if not match:
            match = re.search(r"\bid=(\d+)", raw)
        if not match:
            raise ValueError(f"URL App Store không hợp lệ (thiếu /id...): {raw}")
        country_match = re.search(r"apps\.apple\.com/([a-zA-Z]{2})/", raw)
        if country_match:
            extra["country"] = country_match.group(1).lower()
        return match.group(1), extra

    raise ValueError(f"Nền tảng không được hỗ trợ: {source}")


def parse_url_list(source: str, multiline_text: str) -> Tuple[List[Dict[str, Any]], List[Dict[str, str]]]:
    """Phân tích danh sách nhiều URL (mỗi dòng 1 link), bỏ dòng trống và trùng lặp trong danh sách."""
    valid: List[Dict[str, Any]] = []
    errors: List[Dict[str, str]] = []
    seen_ids = set()

    for line_no, raw_line in enumerate((multiline_text or "").splitlines(), start=1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        try:
            item_id, extra = parse_target_url(source, line)
            if item_id in seen_ids:
                continue
            seen_ids.add(item_id)
            valid.append({"url": line, "item_id": item_id, "extra": extra})
        except ValueError as exc:
            errors.append({"line": str(line_no), "input": line, "error": str(exc)})

    return valid, errors


def make_job_key(source: str, item_id: str, country: str, language: Optional[str]) -> str:
    lang = (language or "").lower() if source == "google_play" else ""
    return f"{source}:{country.lower()}:{lang}:{item_id}"


def normalize_event(event: Dict[str, Any]) -> Dict[str, Any]:
    """Chuẩn hóa 1 raw event từ Tiki / Google Play / App Store về đúng Unified Schema (17 cột)."""
    source = str(event["source_domain"])
    country = str(event.get("country") or "vn").lower()
    language = event.get("language")
    item_id = str(event["item_id"])
    app = event.get("app") if isinstance(event.get("app"), dict) else {}
    raw = event.get("review") if isinstance(event.get("review"), dict) else {}

    item_name = app.get("title") or app.get("trackName") or app.get("name")
    category = None
    brand_or_developer = None
    source_review_id = None
    user_name = None
    rating = None
    review_time = None
    helpful_votes = None
    raw_text = None

    if source == "tiki":
        cat_obj = app.get("categories")
        if isinstance(cat_obj, dict):
            category = cat_obj.get("name")
        elif isinstance(cat_obj, str):
            category = cat_obj
        brand_obj = app.get("brand")
        seller_obj = app.get("current_seller")
        if isinstance(brand_obj, dict):
            brand_or_developer = brand_obj.get("name")
        if not brand_or_developer and isinstance(seller_obj, dict):
            brand_or_developer = seller_obj.get("name")

        source_review_id = raw.get("id")
        created_by = raw.get("created_by")
        if isinstance(created_by, dict):
            user_name = created_by.get("name") or created_by.get("full_name")
        rating = _safe_rating(raw.get("rating"))
        review_time = _as_iso_datetime(raw.get("created_at"))
        helpful_votes = _safe_int(raw.get("thank_count"))
        raw_text = raw.get("content") if isinstance(raw.get("content"), str) else None

    elif source == "google_play":
        category = app.get("genre")
        brand_or_developer = app.get("developer")
        source_review_id = raw.get("reviewId")
        user_name = raw.get("userName")
        rating = _safe_rating(raw.get("score"))
        review_time = _as_iso_datetime(raw.get("at"))
        helpful_votes = _safe_int(raw.get("thumbsUpCount"))
        raw_text = raw.get("content") if isinstance(raw.get("content"), str) else None

    elif source == "app_store":
        category = app.get("primaryGenreName")
        if not category and isinstance(app.get("genres"), list) and app["genres"]:
            category = str(app["genres"][0])
        brand_or_developer = app.get("sellerName") or app.get("artistName")
        source_review_id = (raw.get("id") or {}).get("label") if isinstance(raw.get("id"), dict) else None
        author = raw.get("author")
        if isinstance(author, dict) and isinstance(author.get("name"), dict):
            user_name = author["name"].get("label")
        rating_obj = raw.get("im:rating")
        rating = _safe_rating(rating_obj.get("label") if isinstance(rating_obj, dict) else None)
        upd_obj = raw.get("updated")
        review_time = _as_iso_datetime(upd_obj.get("label") if isinstance(upd_obj, dict) else None)
        vote_obj = raw.get("im:voteSum")
        helpful_votes = _safe_int(vote_obj.get("label") if isinstance(vote_obj, dict) else None)
        content_obj = raw.get("content")
        raw_text = (
            content_obj.get("label")
            if isinstance(content_obj, dict) and isinstance(content_obj.get("label"), str)
            else None
        )

    src_rev_id_str = str(source_review_id) if source_review_id is not None else _stable_hash(raw)
    entity_key = _stable_hash([source, country, item_id])
    record_id = _stable_hash([source, country, item_id, src_rev_id_str])

    return {
        "record_id": record_id,
        "entity_key": entity_key,
        "source_domain": source,
        "domain_type": _DOMAIN_TYPES.get(source, "unknown"),
        "country": country,
        "language": str(language) if language else None,
        "item_id": item_id,
        "item_name": str(item_name) if item_name else None,
        "category": str(category) if category else None,
        "brand_or_developer": str(brand_or_developer) if brand_or_developer else None,
        "source_review_id": src_rev_id_str,
        "user_name": str(user_name) if user_name else None,
        "rating": rating,
        "review_time": review_time,
        "helpful_votes": helpful_votes,
        "raw_text": raw_text,
        "collected_at": _as_iso_datetime(event.get("collected_at")) or _now_iso(),
    }


def _estimate_record_bytes(record: Dict[str, Any]) -> int:
    try:
        return len(json.dumps(record, ensure_ascii=False, default=str).encode("utf-8"))
    except Exception:
        return 0


class PlatformParquetStore:
    """Quản lý checkpoint SQLite + xuất đúng 1 file `<platform>.parquet` đã sắp xếp cho từng nền tảng."""

    def __init__(self, output_dir: str | Path = DEFAULT_OUTPUT_DIR):
        self.output_dir = Path(output_dir)
        self.state_dir = self.output_dir / ".state"
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.state_dir / "checkpoint.sqlite3"
        self._init_db()

    def parquet_path(self, source: str) -> Path:
        return self.output_dir / f"{source}.parquet"

    @property
    def summary_path(self) -> Path:
        return self.output_dir / "catalog_summary.json"

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _init_db(self):
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS reviews (
                    record_id TEXT PRIMARY KEY,
                    entity_key TEXT NOT NULL,
                    source_domain TEXT NOT NULL,
                    domain_type TEXT NOT NULL,
                    country TEXT NOT NULL,
                    language TEXT,
                    item_id TEXT NOT NULL,
                    item_name TEXT,
                    category TEXT,
                    brand_or_developer TEXT,
                    source_review_id TEXT NOT NULL,
                    user_name TEXT,
                    rating REAL,
                    review_time TEXT,
                    helpful_votes INTEGER,
                    raw_text TEXT,
                    collected_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_reviews_sort
                    ON reviews(source_domain, item_id ASC, review_time DESC, record_id ASC);

                CREATE TABLE IF NOT EXISTS checkpoints (
                    job_key TEXT PRIMARY KEY,
                    source_domain TEXT NOT NULL,
                    country TEXT NOT NULL,
                    language TEXT,
                    item_id TEXT NOT NULL,
                    item_name TEXT,
                    cursor_json TEXT NOT NULL DEFAULT '{}',
                    exhausted INTEGER NOT NULL DEFAULT 0,
                    total_saved INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS crawl_queue (
                    queue_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source_domain TEXT NOT NULL,
                    url TEXT NOT NULL,
                    item_id TEXT NOT NULL,
                    item_name TEXT,
                    country TEXT NOT NULL,
                    language TEXT,
                    status TEXT NOT NULL DEFAULT 'pending',
                    last_result TEXT,
                    added_at TEXT NOT NULL,
                    finished_at TEXT
                );

                CREATE INDEX IF NOT EXISTS idx_queue_source_status
                    ON crawl_queue(source_domain, status, queue_id ASC);
                """
            )

    def get_checkpoint(self, job_key: str) -> Optional[Dict[str, Any]]:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM checkpoints WHERE job_key = ?", (job_key,)).fetchone()
            if not row:
                return None
            return {
                "job_key": row["job_key"],
                "source_domain": row["source_domain"],
                "country": row["country"],
                "language": row["language"],
                "item_id": row["item_id"],
                "item_name": row["item_name"],
                "cursor": json.loads(row["cursor_json"] or "{}"),
                "exhausted": bool(row["exhausted"]),
                "total_saved": int(row["total_saved"] or 0),
                "updated_at": row["updated_at"],
            }

    def list_checkpoints(self, source: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._connect() as conn:
            if source:
                rows = conn.execute(
                    "SELECT * FROM checkpoints WHERE source_domain = ? ORDER BY updated_at DESC",
                    (source,),
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM checkpoints ORDER BY updated_at DESC").fetchall()
            return [
                {
                    "Nền tảng": PLATFORM_LABELS.get(r["source_domain"], r["source_domain"]),
                    "Mã sản phẩm / App": r["item_id"],
                    "Tên": r["item_name"] or "",
                    "Đã lưu": int(r["total_saved"] or 0),
                    "Điểm dừng (cursor)": r["cursor_json"],
                    "Đã hết": bool(r["exhausted"]),
                    "Cập nhật lúc": r["updated_at"],
                }
                for r in rows
            ]

    def existing_record_ids(self, record_ids: List[str]) -> set[str]:
        if not record_ids:
            return set()
        unique_ids = list(set(record_ids))
        found: set[str] = set()
        with self._connect() as conn:
            for i in range(0, len(unique_ids), 500):
                chunk = unique_ids[i : i + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = conn.execute(
                    f"SELECT record_id FROM reviews WHERE record_id IN ({placeholders})",
                    chunk,
                ).fetchall()
                found.update(r["record_id"] for r in rows)
        return found

    def save_batch(
        self,
        *,
        job_key: str,
        source: str,
        country: str,
        language: Optional[str],
        item_id: str,
        records: List[Dict[str, Any]],
        cursor: Dict[str, Any],
        exhausted: bool,
        preserve_checkpoint_cursor: bool = False,
    ) -> Dict[str, int]:
        """Lưu 1 lô bản ghi đã chuẩn hóa + checkpoint trong cùng transaction."""
        now = _now_iso()
        inserted = 0
        already_existed = 0
        item_name: Optional[str] = None

        with self._connect() as conn:
            for rec in records:
                if rec.get("item_name"):
                    item_name = rec["item_name"]
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO reviews (
                        record_id, entity_key, source_domain, domain_type,
                        country, language, item_id, item_name,
                        category, brand_or_developer, source_review_id,
                        user_name, rating, review_time, helpful_votes,
                        raw_text, collected_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    tuple(rec[col] for col in UNIFIED_COLUMNS),
                )
                if cur.rowcount == 1:
                    inserted += 1
                else:
                    already_existed += 1

            total_for_item = conn.execute(
                "SELECT COUNT(*) FROM reviews WHERE source_domain = ? AND country = ? AND item_id = ?",
                (source, country.lower(), str(item_id)),
            ).fetchone()[0]

            if preserve_checkpoint_cursor:
                conn.execute(
                    """
                    INSERT INTO checkpoints (
                        job_key, source_domain, country, language, item_id, item_name,
                        cursor_json, exhausted, total_saved, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(job_key) DO UPDATE SET
                        item_name = COALESCE(excluded.item_name, checkpoints.item_name),
                        total_saved = excluded.total_saved,
                        updated_at = excluded.updated_at
                    """,
                    (
                        job_key,
                        source,
                        country.lower(),
                        language,
                        str(item_id),
                        item_name,
                        json.dumps(cursor or {}, ensure_ascii=False),
                        1 if exhausted else 0,
                        int(total_for_item),
                        now,
                    ),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO checkpoints (
                        job_key, source_domain, country, language, item_id, item_name,
                        cursor_json, exhausted, total_saved, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(job_key) DO UPDATE SET
                        item_name = COALESCE(excluded.item_name, checkpoints.item_name),
                        cursor_json = excluded.cursor_json,
                        exhausted = excluded.exhausted,
                        total_saved = excluded.total_saved,
                        updated_at = excluded.updated_at
                    """,
                    (
                        job_key,
                        source,
                        country.lower(),
                        language,
                        str(item_id),
                        item_name,
                        json.dumps(cursor or {}, ensure_ascii=False),
                        1 if exhausted else 0,
                        int(total_for_item),
                        now,
                    ),
                )

        return {"inserted": inserted, "already_existed": already_existed}

    def sync_platform_parquet(self, source: str) -> Dict[str, Any]:
        """Xuất/cập nhật đúng 1 file `<source>.parquet` đã lọc trùng và sắp xếp (item_id ASC, review_time DESC)."""
        cols_sql = ", ".join(UNIFIED_COLUMNS)
        with self._connect() as conn:
            df = pd.read_sql_query(
                f"""
                SELECT {cols_sql}
                FROM reviews
                WHERE source_domain = ?
                ORDER BY item_id ASC,
                         CASE WHEN review_time IS NULL THEN 1 ELSE 0 END ASC,
                         review_time DESC,
                         record_id ASC
                """,
                conn,
                params=[source],
            )

        target = self.parquet_path(source)
        tmp_path = target.with_suffix(".parquet.tmp")
        df.to_parquet(tmp_path, index=False, compression="snappy")
        tmp_path.replace(target)

        size_mb = round(target.stat().st_size / (1024 * 1024), 3) if target.exists() else 0.0
        self.update_catalog_summary()
        return {
            "source_domain": source,
            "path": str(target),
            "row_count": int(len(df)),
            "item_count": int(df["item_id"].nunique()) if not df.empty else 0,
            "size_mb": size_mb,
        }

    def update_catalog_summary(self) -> Dict[str, Any]:
        """Tổng hợp thông tin các file (số sản phẩm, dung lượng, số comment từng sản phẩm) và lưu vào `catalog_summary.json`."""
        with self._connect() as conn:
            item_rows = conn.execute(
                """
                SELECT
                    source_domain,
                    item_id,
                    MAX(item_name) AS item_name,
                    MAX(category) AS category,
                    MAX(brand_or_developer) AS brand_or_developer,
                    COUNT(*) AS comment_count,
                    AVG(rating) AS avg_rating,
                    MIN(review_time) AS min_review_time,
                    MAX(review_time) AS max_review_time
                FROM reviews
                GROUP BY source_domain, item_id
                ORDER BY source_domain ASC, comment_count DESC, item_id ASC
                """
            ).fetchall()

        items_by_source: Dict[str, List[Dict[str, Any]]] = {src: [] for src in PLATFORM_LABELS}
        for r in item_rows:
            src = r["source_domain"]
            items_by_source.setdefault(src, []).append(
                {
                    "item_id": r["item_id"],
                    "item_name": r["item_name"],
                    "category": r["category"],
                    "brand_or_developer": r["brand_or_developer"],
                    "comment_count": int(r["comment_count"] or 0),
                    "avg_rating": round(float(r["avg_rating"]), 2) if r["avg_rating"] is not None else None,
                    "min_review_time": r["min_review_time"],
                    "max_review_time": r["max_review_time"],
                }
            )

        platforms: Dict[str, Dict[str, Any]] = {}
        total_rows = 0
        total_items = 0
        total_size_mb = 0.0

        for src, label in PLATFORM_LABELS.items():
            path = self.parquet_path(src)
            items = items_by_source.get(src, [])
            row_count = sum(i["comment_count"] for i in items)
            item_count = len(items)
            size_mb = round(path.stat().st_size / (1024 * 1024), 3) if path.exists() else 0.0

            platforms[src] = {
                "source_domain": src,
                "platform_name": label,
                "file_name": path.name,
                "file_path": str(path),
                "exists": path.exists(),
                "item_count": item_count,
                "row_count": row_count,
                "size_mb": size_mb,
                "items": items,
            }
            total_rows += row_count
            total_items += item_count
            total_size_mb += size_mb

        summary = {
            "updated_at": _now_iso(),
            "total_rows": total_rows,
            "total_items": total_items,
            "total_size_mb": round(total_size_mb, 3),
            "platforms": platforms,
        }

        tmp = self.summary_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self.summary_path)
        return summary

    def load_catalog_summary(self) -> Dict[str, Any]:
        """Đọc nhanh file thống kê `catalog_summary.json` (tự tạo nếu chưa có)."""
        if self.summary_path.exists():
            try:
                return json.loads(self.summary_path.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError):
                pass
        return self.update_catalog_summary()

    def get_platform_files_summary(self) -> List[Dict[str, Any]]:
        """Trả về danh sách thông tin từng nền tảng đọc trực tiếp từ `catalog_summary.json`."""
        summary = self.load_catalog_summary()
        return list(summary.get("platforms", {}).values())

    def get_disk_free_gb(self) -> float:
        return round(shutil.disk_usage(self.output_dir).free / (1024 * 1024 * 1024), 2)

    def preview_platform_parquet(self, source: str, limit: int = 100) -> pd.DataFrame:
        path = self.parquet_path(source)
        if not path.exists():
            return pd.DataFrame(columns=UNIFIED_COLUMNS)
        df = pd.read_parquet(path)
        return df.head(int(limit))

    # ------------------------------------------------------------------
    # QUẢN LÝ HÀNG ĐỢI CRAWL (QUEUE)
    # ------------------------------------------------------------------
    def enqueue_url(
        self,
        source: str,
        url_or_id: str,
        *,
        country: str = "vn",
        language: str = "vi",
    ) -> Dict[str, Any]:
        """Thêm 1 link vào hàng đợi `pending` (chống thêm trùng trong hàng đợi)."""
        item_id, extra = parse_target_url(source, url_or_id)
        eff_country = extra.get("country", country).lower()
        eff_lang = extra.get("language", language).lower() if source == "google_play" else None

        with self._connect() as conn:
            existing = conn.execute(
                """
                SELECT queue_id FROM crawl_queue
                WHERE source_domain = ? AND item_id = ? AND status = 'pending'
                """,
                (source, item_id),
            ).fetchone()
            if existing:
                raise ValueError(f"Sản phẩm/ứng dụng `{item_id}` đã có sẵn trong hàng đợi.")

            cp = self.get_checkpoint(make_job_key(source, item_id, eff_country, eff_lang))
            known_name = cp.get("item_name") if cp else None

            cur = conn.execute(
                """
                INSERT INTO crawl_queue (
                    source_domain, url, item_id, item_name, country, language,
                    status, last_result, added_at, finished_at
                )
                VALUES (?, ?, ?, ?, ?, ?, 'pending', NULL, ?, NULL)
                """,
                (source, url_or_id.strip(), item_id, known_name, eff_country, eff_lang, _now_iso()),
            )
            queue_id = cur.lastrowid

        return {
            "queue_id": queue_id,
            "source_domain": source,
            "url": url_or_id.strip(),
            "item_id": item_id,
            "item_name": known_name,
            "country": eff_country,
            "language": eff_lang,
            "status": "pending",
        }

    def list_queue(self, source: str, status: str = "pending") -> List[Dict[str, Any]]:
        order_sql = "queue_id ASC" if status == "pending" else "finished_at DESC, queue_id DESC"
        with self._connect() as conn:
            if status == "completed":
                rows = conn.execute(
                    f"""
                    SELECT * FROM crawl_queue
                    WHERE source_domain = ? AND status IN ('done', 'error')
                    ORDER BY {order_sql}
                    """,
                    (source,),
                ).fetchall()
            else:
                rows = conn.execute(
                    f"""
                    SELECT * FROM crawl_queue
                    WHERE source_domain = ? AND status = ?
                    ORDER BY {order_sql}
                    """,
                    (source, status),
                ).fetchall()
            return [dict(r) for r in rows]

    def remove_queue_item(self, queue_id: int):
        with self._connect() as conn:
            conn.execute("DELETE FROM crawl_queue WHERE queue_id = ?", (int(queue_id),))

    def requeue_item(self, queue_id: int):
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE crawl_queue
                SET status = 'pending', last_result = NULL, finished_at = NULL
                WHERE queue_id = ?
                """,
                (int(queue_id),),
            )

    def clear_queue(self, source: str, status: str = "pending"):
        with self._connect() as conn:
            if status == "completed":
                conn.execute(
                    "DELETE FROM crawl_queue WHERE source_domain = ? AND status IN ('done', 'error')",
                    (source,),
                )
            else:
                conn.execute(
                    "DELETE FROM crawl_queue WHERE source_domain = ? AND status = ?",
                    (source, status),
                )

    def mark_queue_item(
        self,
        queue_id: int,
        status: str,
        *,
        item_name: Optional[str] = None,
        last_result: Optional[str] = None,
    ):
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE crawl_queue
                SET status = ?,
                    item_name = COALESCE(?, item_name),
                    last_result = ?,
                    finished_at = ?
                WHERE queue_id = ?
                """,
                (status, item_name, last_result, _now_iso(), int(queue_id)),
            )


def crawl_single_target(
    store: PlatformParquetStore,
    source: str,
    item_id: str,
    *,
    country: str = "vn",
    language: str = "vi",
    limit: Optional[int] = 200,
    max_mb: Optional[float] = None,
    batch_size: int = 200,
    delay: float = 0.5,
    attempts: int = 3,
    timeout: float = 30.0,
    resume: bool = True,
    early_stop_duplicate_pages: int = 2,
    sync_file: bool = True,
    progress_callback: Optional[Callable[[str], None]] = None,
) -> Dict[str, Any]:
    """Crawl 1 sản phẩm/ứng dụng có checkpoint + chống trùng + Early-Stop, rồi cập nhật file `<source>.parquet`."""
    from src.ingestion import source_pages

    if max_mb is not None and max_mb <= 0:
        raise ValueError("max_mb phải lớn hơn 0.")
    max_bytes = int(max_mb * 1024 * 1024) if max_mb is not None else None

    eff_country = country.lower()
    eff_lang = language.lower() if source == "google_play" else None
    job_key = make_job_key(source, item_id, eff_country, eff_lang)
    checkpoint = store.get_checkpoint(job_key)

    early_stop_active = (not resume) and (early_stop_duplicate_pages > 0) and (checkpoint is not None)
    preserve_old_cursor = early_stop_active

    if resume and checkpoint:
        cursor = dict(checkpoint["cursor"])
        if checkpoint["exhausted"]:
            return {
                "item_id": item_id,
                "item_name": checkpoint.get("item_name"),
                "status": "already_exhausted",
                "crawled": 0,
                "inserted": 0,
                "already_existed": 0,
                "downloaded_mb": 0.0,
                "stopped_early": False,
                "stopped_by_size_limit": False,
            }
    else:
        cursor = {}

    job = {
        "source": source,
        "app_id": str(item_id),
        "country": eff_country,
        "language": eff_lang,
    }

    total_crawled = 0
    total_inserted = 0
    total_existing = 0
    downloaded_bytes = 0
    exhausted_flag = False
    stopped_early = False
    reached_limit = False
    reached_size_limit = False
    consecutive_dup_pages = 0
    item_name: Optional[str] = checkpoint.get("item_name") if checkpoint else None
    seen_in_run: set[str] = set()
    pending_records: List[Dict[str, Any]] = []
    last_cursor = cursor

    def _flush(flush_cursor: Dict[str, Any], flush_exhausted: bool):
        nonlocal total_inserted, total_existing
        if not pending_records and not flush_exhausted:
            return
        res = store.save_batch(
            job_key=job_key,
            source=source,
            country=eff_country,
            language=eff_lang,
            item_id=item_id,
            records=pending_records,
            cursor=flush_cursor,
            exhausted=flush_exhausted,
            preserve_checkpoint_cursor=preserve_old_cursor,
        )
        total_inserted += res["inserted"]
        total_existing += res["already_existed"]
        pending_records.clear()

    for page_rows, next_cursor, page_exhausted in source_pages.pages(
        job, cursor, delay=delay, attempts=attempts, timeout=timeout
    ):
        last_cursor = next_cursor
        exhausted_flag = bool(page_exhausted)

        normalized_page = [normalize_event(ev) for ev in page_rows]
        page_ids = [rec["record_id"] for rec in normalized_page]
        already_in_db = store.existing_record_ids(page_ids)

        new_on_page = 0
        for rec in normalized_page:
            if item_name is None and rec.get("item_name"):
                item_name = rec["item_name"]

            total_crawled += 1
            rec_id = rec["record_id"]
            if rec_id in already_in_db or rec_id in seen_in_run:
                total_existing += 1
            else:
                seen_in_run.add(rec_id)
                downloaded_bytes += _estimate_record_bytes(rec)
                pending_records.append(rec)
                new_on_page += 1

            if limit is not None and total_crawled >= limit:
                reached_limit = True
                break
            if max_bytes is not None and downloaded_bytes >= max_bytes:
                reached_size_limit = True
                break

        if early_stop_active and normalized_page and not reached_limit and not reached_size_limit:
            if new_on_page == 0:
                consecutive_dup_pages += 1
                if consecutive_dup_pages >= early_stop_duplicate_pages:
                    stopped_early = True
            else:
                consecutive_dup_pages = 0

        stopped_by_cap = reached_limit or reached_size_limit
        if len(pending_records) >= batch_size or stopped_by_cap or exhausted_flag or stopped_early:
            _flush(last_cursor, exhausted_flag and not stopped_by_cap and not stopped_early)
            if progress_callback:
                progress_callback(
                    f"`{item_name or item_id}`: quét {total_crawled:,} | thêm mới {total_inserted:,} | trùng {total_existing:,}"
                )

        if stopped_by_cap or exhausted_flag or stopped_early:
            break

    file_info = store.sync_platform_parquet(source) if sync_file else None
    status = (
        "stopped_early"
        if stopped_early
        else ("stopped_by_size" if reached_size_limit else "succeeded")
    )
    return {
        "item_id": item_id,
        "item_name": item_name,
        "status": status,
        "crawled": total_crawled,
        "inserted": total_inserted,
        "already_existed": total_existing,
        "downloaded_mb": round(downloaded_bytes / (1024 * 1024), 3),
        "stopped_early": stopped_early,
        "stopped_by_size_limit": reached_size_limit,
        "file_info": file_info,
    }


def crawl_url_batch(
    store: PlatformParquetStore,
    source: str,
    targets: List[Dict[str, Any]],
    *,
    country: str = "vn",
    language: str = "vi",
    limit: Optional[int] = 200,
    max_mb: Optional[float] = None,
    batch_size: int = 200,
    delay: float = 0.5,
    resume: bool = True,
    early_stop_duplicate_pages: int = 2,
    status_callback: Optional[Callable[[str, float], None]] = None,
) -> Dict[str, Any]:
    """Crawl lần lượt danh sách nhiều URL cho 1 nền tảng, cập nhật & sắp xếp đúng 1 file `<source>.parquet`."""
    results: List[Dict[str, Any]] = []
    total_targets = len(targets)

    for idx, target in enumerate(targets, start=1):
        item_id = target["item_id"]
        extra = target.get("extra") or {}
        eff_country = extra.get("country", country)
        eff_lang = extra.get("language", language)

        if status_callback:
            status_callback(
                f"[{idx}/{total_targets}] Đang crawl `{item_id}` ({PLATFORM_LABELS.get(source, source)})...",
                (idx - 1) / max(total_targets, 1),
            )

        try:
            res = crawl_single_target(
                store,
                source,
                item_id,
                country=eff_country,
                language=eff_lang,
                limit=limit,
                max_mb=max_mb,
                batch_size=batch_size,
                delay=delay,
                resume=resume,
                early_stop_duplicate_pages=early_stop_duplicate_pages,
                sync_file=True,
                progress_callback=(
                    (lambda msg, i=idx: status_callback(f"[{i}/{total_targets}] {msg}", (i - 0.3) / max(total_targets, 1)))
                    if status_callback
                    else None
                ),
            )
            results.append(res)
        except Exception as exc:
            results.append(
                {
                    "item_id": item_id,
                    "item_name": None,
                    "status": "error",
                    "error": str(exc),
                    "crawled": 0,
                    "inserted": 0,
                    "already_existed": 0,
                    "downloaded_mb": 0.0,
                }
            )

    file_info = store.sync_platform_parquet(source)
    if status_callback:
        status_callback(
            f"Hoàn tất {total_targets} link! Đã cập nhật & sắp xếp file `{file_info['path']}` ({file_info['row_count']:,} dòng, {file_info['size_mb']:.2f} MB).",
            1.0,
        )

    return {
        "source_domain": source,
        "results": results,
        "total_inserted": sum(r.get("inserted", 0) for r in results),
        "total_already_existed": sum(r.get("already_existed", 0) for r in results),
        "total_crawled": sum(r.get("crawled", 0) for r in results),
        "file_info": file_info,
    }


def run_platform_queue(
    store: PlatformParquetStore,
    source: str,
    *,
    limit: Optional[int] = 200,
    max_mb: Optional[float] = None,
    batch_size: int = 200,
    delay: float = 0.5,
    resume: bool = True,
    early_stop_duplicate_pages: int = 2,
    status_callback: Optional[Callable[[str, float], None]] = None,
) -> Dict[str, Any]:
    """Chạy lần lượt các link đang chờ (`pending`) của nền tảng `source`; xong link nào chuyển sang `done` ngay."""
    pending = store.list_queue(source, status="pending")
    results: List[Dict[str, Any]] = []
    total = len(pending)

    for idx, item in enumerate(pending, start=1):
        qid = item["queue_id"]
        item_id = item["item_id"]
        if status_callback:
            status_callback(
                f"[{idx}/{total}] Đang crawl `{item.get('item_name') or item_id}`...",
                (idx - 1) / max(total, 1),
            )
        try:
            res = crawl_single_target(
                store,
                source,
                item_id,
                country=item["country"],
                language=item.get("language") or "vi",
                limit=limit,
                max_mb=max_mb,
                batch_size=batch_size,
                delay=delay,
                resume=resume,
                early_stop_duplicate_pages=early_stop_duplicate_pages,
                sync_file=True,
                progress_callback=(
                    (lambda msg, i=idx: status_callback(f"[{i}/{total}] {msg}", (i - 0.3) / max(total, 1)))
                    if status_callback
                    else None
                ),
            )
            if res["status"] == "already_exhausted":
                summary_txt = "Đã cào hết từ trước (bỏ qua)"
            elif res.get("stopped_early"):
                summary_txt = f"Early-Stop: +{res['inserted']:,} mới (trùng {res['already_existed']:,})"
            elif res.get("stopped_by_size_limit"):
                summary_txt = f"Đạt giới hạn MB: +{res['inserted']:,} mới ({res['downloaded_mb']:.2f} MB)"
            else:
                summary_txt = f"+{res['inserted']:,} mới | trùng {res['already_existed']:,}"

            store.mark_queue_item(
                qid,
                "done",
                item_name=res.get("item_name"),
                last_result=summary_txt,
            )
            results.append(res)
        except Exception as exc:
            store.mark_queue_item(qid, "error", last_result=f"Lỗi: {exc}")
            results.append(
                {
                    "item_id": item_id,
                    "item_name": item.get("item_name"),
                    "status": "error",
                    "error": str(exc),
                    "crawled": 0,
                    "inserted": 0,
                    "already_existed": 0,
                    "downloaded_mb": 0.0,
                }
            )

    file_info = store.sync_platform_parquet(source) if pending else None
    if status_callback:
        status_callback(f"Hoàn tất hàng đợi ({total} link)!", 1.0)

    return {
        "source_domain": source,
        "processed_links": total,
        "results": results,
        "total_inserted": sum(r.get("inserted", 0) for r in results),
        "total_already_existed": sum(r.get("already_existed", 0) for r in results),
        "total_crawled": sum(r.get("crawled", 0) for r in results),
        "file_info": file_info,
    }
