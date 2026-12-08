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
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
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


def format_duration(seconds: float) -> str:
    secs = max(0.0, float(seconds))
    if secs < 60:
        return f"{secs:.1f}s"
    total_int = int(round(secs))
    hours, rem = divmod(total_int, 3600)
    mins, sec = divmod(rem, 60)
    if hours > 0:
        return f"{hours}h {mins:02d}m {sec:02d}s"
    return f"{mins}m {sec:02d}s"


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
        self._db_lock = threading.RLock()
        self._sync_lock = threading.RLock()
        self._init_db()

    def parquet_path(self, source: str) -> Path:
        return self.output_dir / f"{source}.parquet"

    @property
    def summary_path(self) -> Path:
        return self.output_dir / "catalog_summary.json"

    @contextmanager
    def _connect(self):
        with self._db_lock:
            conn = sqlite3.connect(self.db_path, timeout=60)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            try:
                with conn:
                    yield conn
            finally:
                conn.close()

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

                CREATE TABLE IF NOT EXISTS seen_ids (
                    record_id TEXT PRIMARY KEY,
                    source_domain TEXT NOT NULL,
                    item_id TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_seen_source_item
                    ON seen_ids(source_domain, item_id);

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
                    f"""
                    SELECT record_id FROM seen_ids WHERE record_id IN ({placeholders})
                    UNION
                    SELECT record_id FROM reviews WHERE record_id IN ({placeholders})
                    """,
                    chunk + chunk,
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
                seen_cur = conn.execute(
                    "INSERT OR IGNORE INTO seen_ids (record_id, source_domain, item_id) VALUES (?, ?, ?)",
                    (rec["record_id"], rec["source_domain"], rec["item_id"]),
                )
                if seen_cur.rowcount == 1:
                    conn.execute(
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
                    inserted += 1
                else:
                    already_existed += 1

            total_for_item = conn.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT record_id FROM seen_ids WHERE source_domain = ? AND item_id = ?
                    UNION
                    SELECT record_id FROM reviews WHERE source_domain = ? AND item_id = ?
                )
                """,
                (source, str(item_id), source, str(item_id)),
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

    def sync_platform_parquet(self, source: str, *, cleanup_staging: bool = True) -> Dict[str, Any]:
        """Gộp staging SQLite + `<source>.parquet` cũ -> lọc trùng -> sắp xếp -> ghi file mới & dọn staging SQLite."""
        with self._sync_lock:
            cols_sql = ", ".join(UNIFIED_COLUMNS)
            with self._connect() as conn:
                df_staging = pd.read_sql_query(
                    f"SELECT {cols_sql} FROM reviews WHERE source_domain = ?",
                    conn,
                    params=[source],
                )

            target = self.parquet_path(source)
            frames: List[pd.DataFrame] = []
            if target.exists():
                try:
                    df_existing = pd.read_parquet(target)
                    if not df_existing.empty:
                        for col in UNIFIED_COLUMNS:
                            if col not in df_existing.columns:
                                df_existing[col] = None
                        frames.append(df_existing[UNIFIED_COLUMNS])
                except Exception:
                    pass
            if not df_staging.empty:
                frames.append(df_staging[UNIFIED_COLUMNS])

            if frames:
                df = pd.concat(frames, ignore_index=True)
                df = df.drop_duplicates(subset=["record_id"], keep="last")
                df = df.sort_values(
                    by=["item_id", "review_time", "record_id"],
                    ascending=[True, False, True],
                    na_position="last",
                ).reset_index(drop=True)
            else:
                df = pd.DataFrame(columns=UNIFIED_COLUMNS)

            tmp_path = target.with_suffix(".parquet.tmp")
            df.to_parquet(tmp_path, index=False, compression="snappy")
            tmp_path.replace(target)

            if cleanup_staging and not df_staging.empty:
                synced_ids = df_staging["record_id"].astype(str).tolist()
                with self._connect() as conn:
                    conn.executemany(
                        "INSERT OR IGNORE INTO seen_ids (record_id, source_domain, item_id) VALUES (?, ?, ?)",
                        list(zip(df_staging["record_id"], df_staging["source_domain"], df_staging["item_id"])),
                    )
                    for start in range(0, len(synced_ids), 500):
                        chunk = synced_ids[start : start + 500]
                        placeholders = ",".join(["?"] * len(chunk))
                        conn.execute(
                            f"DELETE FROM reviews WHERE source_domain = ? AND record_id IN ({placeholders})",
                            [source, *chunk],
                        )

            size_mb = round(target.stat().st_size / (1024 * 1024), 3) if target.exists() else 0.0
            self.update_catalog_summary()
            return {
                "source_domain": source,
                "path": str(target),
                "row_count": int(len(df)),
                "item_count": int(df["item_id"].nunique()) if not df.empty else 0,
                "size_mb": size_mb,
            }

    def vacuum_checkpoint(self) -> float:
        """Thu hồi dung lượng trống trong `checkpoint.sqlite3` sau khi dọn staging và trả về dung lượng mới (MB)."""
        with self._sync_lock, self._db_lock:
            conn = sqlite3.connect(self.db_path, timeout=60)
            try:
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                conn.execute("VACUUM")
            finally:
                conn.close()
        return round(self.db_path.stat().st_size / (1024 * 1024), 3) if self.db_path.exists() else 0.0

    def get_checkpoint_size_mb(self) -> float:
        total = self.db_path.stat().st_size if self.db_path.exists() else 0
        for ext in ("-wal", "-shm"):
            p = Path(str(self.db_path) + ext)
            if p.exists():
                total += p.stat().st_size
        return round(total / (1024 * 1024), 3)

    def update_catalog_summary(self) -> Dict[str, Any]:
        """Tổng hợp thông tin trực tiếp từ các file `.parquet` (cộng staging chưa sync nếu có) vào `catalog_summary.json`."""
        platforms: Dict[str, Dict[str, Any]] = {}
        total_rows = 0
        total_items = 0
        total_size_mb = 0.0

        with self._connect() as conn:
            staging_counts = {
                r["source_domain"]: int(r["cnt"])
                for r in conn.execute(
                    "SELECT source_domain, COUNT(*) AS cnt FROM reviews GROUP BY source_domain"
                ).fetchall()
            }

        for src, label in PLATFORM_LABELS.items():
            path = self.parquet_path(src)
            items: List[Dict[str, Any]] = []
            row_count = 0
            size_mb = round(path.stat().st_size / (1024 * 1024), 3) if path.exists() else 0.0

            if path.exists():
                try:
                    df = pd.read_parquet(
                        path,
                        columns=[
                            "item_id",
                            "item_name",
                            "category",
                            "brand_or_developer",
                            "rating",
                            "review_time",
                        ],
                    )
                    row_count = int(len(df))
                    if not df.empty:
                        grouped = (
                            df.groupby("item_id", dropna=False)
                            .agg(
                                item_name=("item_name", "first"),
                                category=("category", "first"),
                                brand_or_developer=("brand_or_developer", "first"),
                                comment_count=("item_id", "size"),
                                avg_rating=("rating", "mean"),
                                min_review_time=("review_time", "min"),
                                max_review_time=("review_time", "max"),
                            )
                            .reset_index()
                            .sort_values(["comment_count", "item_id"], ascending=[False, True])
                        )
                        for row in grouped.to_dict(orient="records"):
                            avg_r = row.get("avg_rating")
                            items.append(
                                {
                                    "item_id": str(row["item_id"]),
                                    "item_name": None if pd.isna(row.get("item_name")) else str(row["item_name"]),
                                    "category": None if pd.isna(row.get("category")) else str(row["category"]),
                                    "brand_or_developer": (
                                        None
                                        if pd.isna(row.get("brand_or_developer"))
                                        else str(row["brand_or_developer"])
                                    ),
                                    "comment_count": int(row["comment_count"]),
                                    "avg_rating": round(float(avg_r), 2) if avg_r is not None and not pd.isna(avg_r) else None,
                                    "min_review_time": None if pd.isna(row.get("min_review_time")) else str(row["min_review_time"]),
                                    "max_review_time": None if pd.isna(row.get("max_review_time")) else str(row["max_review_time"]),
                                }
                            )
                except Exception:
                    pass

            item_count = len(items)
            platforms[src] = {
                "source_domain": src,
                "platform_name": label,
                "file_name": path.name,
                "file_path": str(path),
                "exists": path.exists(),
                "item_count": item_count,
                "row_count": row_count,
                "pending_sync_rows": staging_counts.get(src, 0),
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
            "checkpoint_mb": self.get_checkpoint_size_mb(),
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

    def sync_all_platforms(self, *, vacuum: bool = True) -> Dict[str, Any]:
        """Đồng bộ toàn bộ dữ liệu từ SQLite checkpoint ra `.parquet`, dọn staging & thu gọn file checkpoint."""
        with self._connect() as conn:
            sources = [
                r["source_domain"]
                for r in conn.execute("SELECT DISTINCT source_domain FROM reviews").fetchall()
            ]
        synced = {}
        for src in sources:
            synced[src] = self.sync_platform_parquet(src, cleanup_staging=True)
        if vacuum:
            self.vacuum_checkpoint()
        summary = self.update_catalog_summary()
        return {"synced": synced, "summary": summary}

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

    def enqueue_urls_bulk(
        self,
        source: str,
        multiline_text: str,
        *,
        country: str = "vn",
        language: str = "vi",
    ) -> Dict[str, Any]:
        """Thêm hàng loạt nhiều link (mỗi dòng 1 link hoặc ID) vào hàng đợi `pending`."""
        valid_targets, parse_errors = parse_url_list(source, multiline_text)
        added = 0
        skipped_duplicate = 0

        for target in valid_targets:
            extra = target.get("extra") or {}
            eff_country = extra.get("country", country)
            eff_lang = extra.get("language", language)
            try:
                self.enqueue_url(
                    source,
                    target["url"],
                    country=eff_country,
                    language=eff_lang,
                )
                added += 1
            except ValueError:
                skipped_duplicate += 1

        return {
            "added": added,
            "skipped_duplicate": skipped_duplicate,
            "errors": parse_errors,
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
    sync_every: int = 5000,
    delay: float = 0.5,
    attempts: int = 3,
    timeout: float = 30.0,
    resume: bool = True,
    early_stop_duplicate_pages: int = 2,
    sync_file: bool = True,
    progress_callback: Optional[Callable[[str], None]] = None,
    pause_check: Optional[Callable[[], bool]] = None,
) -> Dict[str, Any]:
    """Crawl 1 sản phẩm/ứng dụng có checkpoint + chống trùng + Early-Stop + tự động đồng bộ Parquet định kỳ."""
    from src.ingestion import source_pages

    t0 = time.perf_counter()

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
            elapsed = time.perf_counter() - t0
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
                "elapsed_seconds": round(elapsed, 2),
                "elapsed_text": format_duration(elapsed),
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
    inserted_since_sync = 0
    downloaded_bytes = 0
    exhausted_flag = False
    stopped_early = False
    reached_limit = False
    reached_size_limit = False
    paused_flag = False
    consecutive_dup_pages = 0
    item_name: Optional[str] = checkpoint.get("item_name") if checkpoint else None
    seen_in_run: set[str] = set()
    pending_records: List[Dict[str, Any]] = []
    last_cursor = cursor

    def _flush(flush_cursor: Dict[str, Any], flush_exhausted: bool):
        nonlocal total_inserted, total_existing, inserted_since_sync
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
        inserted_since_sync += res["inserted"]
        pending_records.clear()

        if sync_file and sync_every > 0 and inserted_since_sync >= sync_every:
            store.sync_platform_parquet(source)
            inserted_since_sync = 0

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

        if pause_check and pause_check():
            paused_flag = True

        if early_stop_active and normalized_page and not reached_limit and not reached_size_limit and not paused_flag:
            if new_on_page == 0:
                consecutive_dup_pages += 1
                if consecutive_dup_pages >= early_stop_duplicate_pages:
                    stopped_early = True
            else:
                consecutive_dup_pages = 0

        stopped_by_cap = reached_limit or reached_size_limit or paused_flag
        if len(pending_records) >= batch_size or stopped_by_cap or exhausted_flag or stopped_early:
            _flush(last_cursor, exhausted_flag and not stopped_by_cap and not stopped_early)
            if progress_callback:
                elapsed_now = format_duration(time.perf_counter() - t0)
                progress_callback(
                    f"⏱️ {elapsed_now} | `{item_name or item_id}`: quét {total_crawled:,} | "
                    f"thêm mới {total_inserted:,} | trùng {total_existing:,}"
                )

        if stopped_by_cap or exhausted_flag or stopped_early:
            break

    file_info = store.sync_platform_parquet(source) if sync_file else None
    elapsed = time.perf_counter() - t0
    status = (
        "paused"
        if paused_flag
        else (
            "stopped_early"
            if stopped_early
            else ("stopped_by_size" if reached_size_limit else "succeeded")
        )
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
        "paused": paused_flag,
        "elapsed_seconds": round(elapsed, 2),
        "elapsed_text": format_duration(elapsed),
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
    sync_every: int = 5000,
    delay: float = 0.5,
    max_workers: int = 1,
    resume: bool = True,
    early_stop_duplicate_pages: int = 2,
    status_callback: Optional[Callable[[str, float], None]] = None,
    pause_check: Optional[Callable[[], bool]] = None,
) -> Dict[str, Any]:
    """Chạy các link đang chờ (`pending`) tuần tự hoặc song song (`max_workers > 1`); hỗ trợ Pause/Resume & tự dọn staging."""
    t_queue = time.perf_counter()
    pending = store.list_queue(source, status="pending")
    results: List[Dict[str, Any]] = []
    total = len(pending)
    was_paused = False
    workers = max(1, int(max_workers or 1))

    if workers <= 1 or total <= 1:
        for idx, item in enumerate(pending, start=1):
            if pause_check and pause_check():
                was_paused = True
                break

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
                    sync_every=sync_every,
                    delay=delay,
                    resume=resume,
                    early_stop_duplicate_pages=early_stop_duplicate_pages,
                    sync_file=True,
                    progress_callback=(
                        (lambda msg, i=idx: status_callback(f"[{i}/{total}] {msg}", (i - 0.3) / max(total, 1)))
                        if status_callback
                        else None
                    ),
                    pause_check=pause_check,
                )
                dur = res.get("elapsed_text", "0.0s")
                if res.get("paused"):
                    was_paused = True
                    # Giữ nguyên link ở trạng thái `pending` để lần sau bấm Chạy tiếp tục Resume!
                    store.mark_queue_item(
                        qid,
                        "pending",
                        item_name=res.get("item_name"),
                        last_result=f"⏸️ Đã tạm dừng (+{res['inserted']:,} mới | ⏱️ {dur})",
                    )
                    results.append(res)
                    break

                if res["status"] == "already_exhausted":
                    summary_txt = f"Đã cào hết từ trước | ⏱️ {dur}"
                elif res.get("stopped_early"):
                    summary_txt = f"Early-Stop: +{res['inserted']:,} mới (trùng {res['already_existed']:,}) | ⏱️ {dur}"
                elif res.get("stopped_by_size_limit"):
                    summary_txt = f"Đạt giới hạn MB: +{res['inserted']:,} mới ({res['downloaded_mb']:.2f} MB) | ⏱️ {dur}"
                else:
                    summary_txt = f"+{res['inserted']:,} mới | trùng {res['already_existed']:,} | ⏱️ {dur}"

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
    else:
        progress_lock = threading.Lock()
        completed_count = 0
        active_labels: Dict[int, str] = {}
        last_msg_by_qid: Dict[int, str] = {}

        def _emit_parallel_status(latest_note: str = ""):
            if not status_callback:
                return
            running_names = list(active_labels.values())
            running_txt = ", ".join(running_names[:4])
            if len(running_names) > 4:
                running_txt += f" (+{len(running_names) - 4})"
            frac = completed_count / max(total, 1)
            if running_txt:
                msg = f"⚡ [{workers} luồng | xong {completed_count}/{total}] Đang chạy: {running_txt}"
                if latest_note:
                    msg += f" — {latest_note}"
            else:
                msg = f"⚡ [{workers} luồng | xong {completed_count}/{total}] {latest_note or 'Đang đồng bộ...'}"
            status_callback(msg, min(frac, 0.99))

        def _run_one(item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
            nonlocal completed_count, was_paused
            if pause_check and pause_check():
                with progress_lock:
                    was_paused = True
                return None

            qid = item["queue_id"]
            item_id = item["item_id"]
            label = item.get("item_name") or item_id

            with progress_lock:
                active_labels[qid] = label
                _emit_parallel_status()

            def _item_progress(msg: str):
                with progress_lock:
                    last_msg_by_qid[qid] = msg
                    _emit_parallel_status(f"`{label}`: {msg}")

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
                    sync_every=sync_every,
                    delay=delay,
                    resume=resume,
                    early_stop_duplicate_pages=early_stop_duplicate_pages,
                    sync_file=False,
                    progress_callback=_item_progress if status_callback else None,
                    pause_check=pause_check,
                )
                dur = res.get("elapsed_text", "0.0s")
                if res.get("paused"):
                    store.mark_queue_item(
                        qid,
                        "pending",
                        item_name=res.get("item_name"),
                        last_result=f"⏸️ Đã tạm dừng (+{res['inserted']:,} mới | ⏱️ {dur})",
                    )
                    with progress_lock:
                        was_paused = True
                        active_labels.pop(qid, None)
                        _emit_parallel_status(f"⏸️ Tạm dừng `{label}`")
                    return res

                if res["status"] == "already_exhausted":
                    summary_txt = f"Đã cào hết từ trước | ⏱️ {dur}"
                elif res.get("stopped_early"):
                    summary_txt = f"Early-Stop: +{res['inserted']:,} mới (trùng {res['already_existed']:,}) | ⏱️ {dur}"
                elif res.get("stopped_by_size_limit"):
                    summary_txt = f"Đạt giới hạn MB: +{res['inserted']:,} mới ({res['downloaded_mb']:.2f} MB) | ⏱️ {dur}"
                else:
                    summary_txt = f"+{res['inserted']:,} mới | trùng {res['already_existed']:,} | ⏱️ {dur}"

                store.mark_queue_item(
                    qid,
                    "done",
                    item_name=res.get("item_name"),
                    last_result=summary_txt,
                )
                with progress_lock:
                    completed_count += 1
                    active_labels.pop(qid, None)
                    _emit_parallel_status(f"Xong `{res.get('item_name') or label}` (+{res['inserted']:,})")
                return res
            except Exception as exc:
                store.mark_queue_item(qid, "error", last_result=f"Lỗi: {exc}")
                with progress_lock:
                    completed_count += 1
                    active_labels.pop(qid, None)
                    _emit_parallel_status(f"Lỗi `{label}`")
                return {
                    "item_id": item_id,
                    "item_name": item.get("item_name"),
                    "status": "error",
                    "error": str(exc),
                    "crawled": 0,
                    "inserted": 0,
                    "already_existed": 0,
                    "downloaded_mb": 0.0,
                }

        with ThreadPoolExecutor(max_workers=min(workers, total)) as pool:
            futures = [pool.submit(_run_one, item) for item in pending]
            for fut in as_completed(futures):
                r = fut.result()
                if r is not None:
                    results.append(r)

    file_info = store.sync_platform_parquet(source, cleanup_staging=True) if pending else None
    if pending:
        store.vacuum_checkpoint()
    total_elapsed = time.perf_counter() - t_queue
    if status_callback:
        if was_paused:
            status_callback(
                f"⏸️ Đã tạm dừng an toàn sau {format_duration(total_elapsed)}! "
                "Dữ liệu đã lưu vào Parquet & checkpoint; bấm Chạy hàng đợi để tiếp tục.",
                1.0,
            )
        else:
            status_callback(f"Hoàn tất hàng đợi ({total} link) trong {format_duration(total_elapsed)}!", 1.0)

    return {
        "source_domain": source,
        "processed_links": len(results),
        "max_workers": workers,
        "paused": was_paused,
        "results": results,
        "total_inserted": sum(r.get("inserted", 0) for r in results),
        "total_already_existed": sum(r.get("already_existed", 0) for r in results),
        "total_crawled": sum(r.get("crawled", 0) for r in results),
        "elapsed_seconds": round(total_elapsed, 2),
        "elapsed_text": format_duration(total_elapsed),
        "file_info": file_info,
    }
