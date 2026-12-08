"""Adaptive Streaming Producer: Tự động quét bình luận mới định kỳ theo quy mô từng App -> đẩy vào Kafka.

Quy tắc chu kỳ thích ứng (Adaptive Polling Interval):
- App quy mô lớn (`total_reviews >= STREAM_HIGH_VOLUME_THRESHOLD`, mặc định >= 100.000): quét dày mỗi `10 phút`.
- App quy mô vừa (`10.000 <= total_reviews < 100.000`): quét mỗi `30 phút`.
- App quy mô nhỏ (`total_reviews < 10.000`): quét thưa mỗi `120 phút`.
- Mọi App mới được nạp bổ sung qua file Parquet ngoài luồng vào MongoDB `entities` sẽ TỰ ĐỘNG được đưa vào lịch quét!
- Hỗ trợ thêm `--simulate-parquet` để phát luồng dữ liệu thật qua Kafka phục vụ demo trực tiếp khi bảo vệ đồ án.
"""
from __future__ import annotations

import argparse
import json
import signal
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from config.settings import Settings, load_settings
from src.ingestion import source_pages
from src.ingestion.platform_crawler import UNIFIED_COLUMNS, normalize_event
from src.serving.mongo_client import _get_db
from src.streaming.kafka_producer import RawReviewProducer


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _parse_iso(val: Any) -> Optional[datetime]:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
    if isinstance(val, str) and val.strip():
        try:
            dt = datetime.fromisoformat(val.strip().replace("Z", "+00:00"))
            return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            return None
    return None


def get_due_entities(
    *,
    settings: Optional[Settings] = None,
    force_all: bool = False,
    max_per_platform: Optional[int] = None,
    db=None,
) -> List[Dict[str, Any]]:
    """Lấy danh sách sản phẩm/ứng dụng đến hạn quét theo Vận tốc bình luận + Độ mới + Quota an toàn từng nền tảng."""
    cfg = settings or load_settings()
    db = db if db is not None else _get_db()
    now = _now_utc()

    docs = list(db.entities.find({}))
    due_by_platform: Dict[str, List[Dict[str, Any]]] = {}

    for doc in docs:
        source = str(doc.get("source_domain") or "google_play").lower()
        if source not in ("google_play", "app_store", "tiki"):
            continue
        sc = doc.get("scorecard") or {}
        total_reviews = int(sc.get("total_reviews", 0))
        recent_30d = int(sc.get("recent_30d_reviews", 0))
        streaming_meta = doc.get("streaming") or {}
        empty_streak = int(streaming_meta.get("consecutive_empty_polls", 0))
        next_poll = _parse_iso(streaming_meta.get("next_poll_at"))

        sched = cfg.compute_velocity_adaptive_schedule(
            total_reviews=total_reviews,
            recent_30d_reviews=recent_30d,
            first_review_time=sc.get("first_review_time"),
            last_review_time=sc.get("last_review_time"),
            consecutive_empty_polls=empty_streak,
            now_utc=now,
        )

        if force_all or next_poll is None or next_poll <= now:
            due_by_platform.setdefault(source, []).append(
                {
                    "entity_key": doc["_id"],
                    "source_domain": source,
                    "country": doc.get("country", "vn"),
                    "language": "vi" if source == "google_play" else None,
                    "item_id": doc["item_id"],
                    "item_name": doc.get("item_name") or doc["item_id"],
                    "total_reviews": total_reviews,
                    "recent_30d_reviews": recent_30d,
                    "first_review_time": sc.get("first_review_time"),
                    "last_review_time": sc.get("last_review_time"),
                    "consecutive_empty_polls": empty_streak,
                    "interval_minutes": sched["interval_minutes"],
                    "reviews_per_day": sched["reviews_per_day"],
                    "days_since_last_review": sched["days_since_last_review"],
                    "tier": sched["tier"],
                }
            )

    quota = max_per_platform if max_per_platform is not None else cfg.stream_max_polls_per_platform_per_cycle
    selected: List[Dict[str, Any]] = []
    for source, items in due_by_platform.items():
        # Ưu tiên sản phẩm có vận tốc bình luận cao nhất (đang nóng nhất) trong mỗi nền tảng
        items.sort(key=lambda x: (x["reviews_per_day"], x["total_reviews"]), reverse=True)
        selected.extend(items[:quota] if quota and quota > 0 else items)

    selected.sort(key=lambda x: (x["reviews_per_day"], x["total_reviews"]), reverse=True)
    return selected


def _build_crawler_job(ent: Dict[str, Any], page_size: Optional[int] = None) -> Dict[str, Any]:
    source = str(ent["source_domain"]).lower()
    item_id = str(ent["item_id"])
    eff_page_size = page_size or (50 if source == "app_store" else (20 if source == "tiki" else 100))
    job: Dict[str, Any] = {
        "source": source,
        "country": ent.get("country", "vn"),
        "language": ent.get("language") or "vi",
        "lang": ent.get("language") or "vi",
        "page_size": eff_page_size,
    }
    if source == "tiki":
        parts = item_id.split(":spid:")
        job["product_id"] = int(parts[0]) if parts[0].isdigit() else parts[0]
        if len(parts) > 1 and parts[1].isdigit():
            job["spid"] = int(parts[1])
    else:
        job["app_id"] = item_id
    return job


def poll_entity_and_publish(
    ent: Dict[str, Any],
    *,
    producer: RawReviewProducer,
    max_pages_per_poll: int = 2,
    settings: Optional[Settings] = None,
    db=None,
) -> Dict[str, Any]:
    """Quét trang mới nhất của 1 sản phẩm/app (Google Play / App Store / Tiki), lọc bình luận mới và đẩy vào Kafka."""
    cfg = settings or load_settings()
    db = db if db is not None else _get_db()
    now = _now_utc()

    source = str(ent["source_domain"]).lower()
    req_delay = 0.5 if source in ("tiki", "app_store") else 0.25
    job = _build_crawler_job(ent)
    sent_count = 0
    checked_count = 0
    error_msg = None

    try:
        page_iter = source_pages.pages(job, cursor={}, delay=req_delay, attempts=2, timeout=20)
        for page_idx, (events, _next_cursor, exhausted) in enumerate(page_iter, start=1):
            if not events:
                break
            normalized = [normalize_event(ev) for ev in events]
            checked_count += len(normalized)

            rec_ids = [r["record_id"] for r in normalized]
            existing_docs = db.reviews.find({"_id": {"$in": rec_ids}}, {"_id": 1})
            existing_set = {d["_id"] for d in existing_docs}

            new_on_page = 0
            for rec in normalized:
                if rec["record_id"] in existing_set:
                    continue
                if ent.get("last_review_time") and rec.get("review_time"):
                    if str(rec["review_time"]) <= str(ent["last_review_time"]):
                        continue
                producer.send(rec)
                sent_count += 1
                new_on_page += 1

            # Early-stop: nếu cả trang mới nhất không có review mới nào thì dừng ngay để tiết kiệm request
            if new_on_page == 0 or exhausted or page_idx >= max_pages_per_poll:
                break
    except Exception as exc:
        error_msg = str(exc)

    # Tự điều chỉnh Backoff: nếu không có review mới -> tăng chuỗi rỗng (giãn 1.5x); có review mới -> reset về 0
    prev_streak = int(ent.get("consecutive_empty_polls", 0))
    new_streak = 0 if sent_count > 0 else (prev_streak + 1)
    updated_sched = cfg.compute_velocity_adaptive_schedule(
        total_reviews=int(ent.get("total_reviews", 0)) + sent_count,
        recent_30d_reviews=int(ent.get("recent_30d_reviews", 0)) + sent_count,
        first_review_time=ent.get("first_review_time"),
        last_review_time=now.isoformat() if sent_count > 0 else ent.get("last_review_time"),
        consecutive_empty_polls=new_streak,
        now_utc=now,
    )
    next_interval = int(updated_sched["interval_minutes"])
    next_poll_at = now + timedelta(minutes=next_interval)

    db.entities.update_one(
        {"_id": ent["entity_key"]},
        {
            "$set": {
                "streaming.adaptive_interval_minutes": next_interval,
                "streaming.reviews_per_day": updated_sched["reviews_per_day"],
                "streaming.days_since_last_review": updated_sched["days_since_last_review"],
                "streaming.tier": updated_sched["tier"],
                "streaming.consecutive_empty_polls": new_streak,
                "streaming.last_polled_at": now,
                "streaming.next_poll_at": next_poll_at,
                "streaming.last_new_reviews": sent_count,
                "streaming.last_error": error_msg,
            }
        },
    )

    return {
        "entity_key": ent["entity_key"],
        "source_domain": source,
        "item_id": ent["item_id"],
        "item_name": ent["item_name"],
        "reviews_per_day": updated_sched["reviews_per_day"],
        "tier": updated_sched["tier"],
        "interval_minutes": next_interval,
        "checked": checked_count,
        "sent_to_kafka": sent_count,
        "next_poll_at": next_poll_at.isoformat(),
        "error": error_msg,
    }


def run_adaptive_poll_cycle(
    *,
    force_all: bool = False,
    max_entities: int = 50,
    max_pages_per_poll: int = 2,
    settings: Optional[Settings] = None,
    db=None,
) -> Dict[str, Any]:
    """Chạy 1 vòng kiểm tra lịch thích ứng và đẩy các bình luận mới phát sinh vào Kafka."""
    cfg = settings or load_settings()
    due_list = get_due_entities(settings=cfg, force_all=force_all, db=db)
    if max_entities > 0:
        due_list = due_list[:max_entities]

    if not due_list:
        return {"due_entities": 0, "total_sent_to_kafka": 0, "details": []}

    producer = RawReviewProducer(cfg.kafka_bootstrap_servers, cfg.kafka_topic)
    details: List[Dict[str, Any]] = []
    try:
        for ent in due_list:
            res = poll_entity_and_publish(
                ent,
                producer=producer,
                max_pages_per_poll=max_pages_per_poll,
                settings=cfg,
                db=db,
            )
            details.append(res)
    finally:
        producer.close()

    return {
        "due_entities": len(details),
        "total_sent_to_kafka": sum(d["sent_to_kafka"] for d in details),
        "details": details,
    }


def simulate_stream_from_parquet(
    parquet_path: str | Path,
    *,
    batch_size: int = 50,
    batches: int = 1,
    sleep_seconds: float = 2.0,
    settings: Optional[Settings] = None,
) -> Dict[str, Any]:
    """Phát các bản ghi từ file Parquet vào Kafka theo từng lô nhỏ (dùng để demo/kiểm thử luồng Streaming)."""
    cfg = settings or load_settings()
    df = pd.read_parquet(parquet_path)
    for col in UNIFIED_COLUMNS:
        if col not in df.columns:
            df[col] = None
    df = df[UNIFIED_COLUMNS].head(batch_size * batches)

    producer = RawReviewProducer(cfg.kafka_bootstrap_servers, cfg.kafka_topic)
    sent = 0
    try:
        records = df.where(pd.notna(df), None).to_dict(orient="records")
        for b_idx in range(batches):
            chunk = records[b_idx * batch_size : (b_idx + 1) * batch_size]
            if not chunk:
                break
            for rec in chunk:
                producer.send(rec)
                sent += 1
            if b_idx + 1 < batches and sleep_seconds > 0:
                time.sleep(sleep_seconds)
    finally:
        producer.close()

    return {
        "source_file": str(parquet_path),
        "sent_to_kafka": sent,
        "topic": cfg.kafka_topic,
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Adaptive Streaming Producer: Tự động quét review mới theo quy mô bình luận của từng App."
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Chạy đúng 1 đợt quét các App đến hạn rồi thoát (thay vì chạy lặp vô hạn).",
    )
    parser.add_argument(
        "--force-all",
        action="store_true",
        help="Bỏ qua thời gian chờ next_poll_at, quét ngay lập tức tất cả App đang theo dõi.",
    )
    parser.add_argument(
        "--tick-seconds",
        type=int,
        default=60,
        help="Khoảng nghỉ giữa các lần kiểm tra lịch đến hạn ở chế độ chạy nền (mặc định: 60s).",
    )
    parser.add_argument(
        "--simulate-parquet",
        type=Path,
        default=None,
        help="Đường dẫn file Parquet để bắn thử dữ liệu vào Kafka phục vụ demo trực tiếp.",
    )
    parser.add_argument("--sim-batch-size", type=int, default=50, help="Số dòng mỗi lô khi simulate.")
    parser.add_argument("--sim-batches", type=int, default=1, help="Số lô phát khi simulate.")
    args = parser.parse_args(argv)
    cfg = load_settings()

    if args.simulate_parquet:
        res = simulate_stream_from_parquet(
            args.simulate_parquet,
            batch_size=args.sim_batch_size,
            batches=args.sim_batches,
            settings=cfg,
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    if args.once:
        res = run_adaptive_poll_cycle(force_all=args.force_all, settings=cfg)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    stop = False

    def _on_sig(signum, frame):
        nonlocal stop
        stop = True
        print("\n[Adaptive Producer] Đang dừng an toàn...")

    signal.signal(signal.SIGINT, _on_sig)
    print(
        f"[Adaptive Producer] Đang chạy nền (mục tiêu ~{cfg.stream_target_new_reviews_per_poll:.0f} BL mới/lượt | "
        f"biên {cfg.stream_min_interval_minutes}p -> {cfg.stream_max_interval_minutes // 1440} ngày | "
        f"quota tối đa {cfg.stream_max_polls_per_platform_per_cycle}/nền tảng/lượt)..."
    )
    first_loop = True
    while not stop:
        try:
            cycle = run_adaptive_poll_cycle(force_all=(args.force_all and first_loop), settings=cfg)
            first_loop = False
            if cycle["due_entities"] > 0:
                print(
                    f"[{_now_utc().isoformat()}] Đã quét {cycle['due_entities']} app đến hạn -> "
                    f"đẩy {cycle['total_sent_to_kafka']} review mới vào Kafka `{cfg.kafka_topic}`."
                )
        except Exception as exc:
            print(f"[{_now_utc().isoformat()}] [Cảnh báo] Tạm thời chưa kết nối được Kafka/Mongo ({exc}) — sẽ thử lại sau {args.tick_seconds}s...")
        for _ in range(max(1, args.tick_seconds)):
            if stop:
                break
            time.sleep(1.0)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
