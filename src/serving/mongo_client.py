import hashlib
import json
import math
import unicodedata
from datetime import datetime, timezone
from typing import Any, Dict

from pymongo import MongoClient, UpdateOne

from config.settings import load_settings


_client = None
_client_uri = None

KNOWN_SOURCES = {
    "tiki": ("Tiki", "e-commerce"),
    "shopee": ("Shopee", "e-commerce"),
    "google_play": ("Google Play", "mobile_app"),
    "app_store": ("App Store", "mobile_app"),
}


def _now():
    return datetime.now(timezone.utc)


def _get_db():
    global _client, _client_uri

    settings = load_settings()
    if _client is None or _client_uri != settings.mongo_uri:
        close_client()
        _client = MongoClient(
            settings.mongo_uri,
            serverSelectionTimeoutMS=10000,
        )
        _client.admin.command("ping")
        _client_uri = settings.mongo_uri

    return _client[settings.mongo_database]


def close_client():
    global _client, _client_uri

    if _client is not None:
        _client.close()
        _client = None
        _client_uri = None


def _stable_hash(value):
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _source_defaults(source):
    display_name, domain_type = KNOWN_SOURCES.get(
        source,
        (source.replace("_", " ").title(), "unknown"),
    )
    return {
        "display_name": display_name,
        "domain_type": domain_type,
        "enabled": True,
    }


def _review_id(source, review):
    if source == "google_play":
        value = review.get("reviewId")
    elif source == "app_store":
        value = (review.get("id") or {}).get("label")
    elif source == "tiki":
        value = review.get("id")
    elif source == "shopee":
        value = review.get("cmtid")
    else:
        value = None

    return str(value) if value is not None else _stable_hash(review)


def _as_datetime(value):
    if value is None:
        return None

    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)

    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if not math.isfinite(value):
            return None
        seconds = float(value)
        # Tự động chuẩn hóa timestamp dạng micro-giây (16 chữ số) hoặc mili-giây (13 chữ số).
        if abs(seconds) >= 1e14:
            seconds /= 1_000_000.0
        elif abs(seconds) >= 1e11:
            seconds /= 1_000.0
        try:
            return datetime.fromtimestamp(seconds, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None

    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        except ValueError:
            return None

    return None


def _review_time(source, review):
    if source == "google_play":
        value = review.get("at")
    elif source == "app_store":
        value = (review.get("updated") or {}).get("label")
    elif source == "tiki":
        value = review.get("created_at")
    elif source == "shopee":
        value = review.get("ctime")
    else:
        value = None

    return _as_datetime(value)


def _review_text(source, review):
    if source == "google_play":
        value = review.get("content")
    elif source == "app_store":
        value = (review.get("content") or {}).get("label")
    elif source == "tiki":
        value = review.get("content")
    elif source == "shopee":
        value = review.get("comment")
    else:
        value = None

    return value if isinstance(value, str) else None


def _rating(source, review):
    if source == "google_play":
        value = review.get("score")
    elif source == "app_store":
        value = (review.get("im:rating") or {}).get("label")
    elif source == "tiki":
        value = review.get("rating")
    elif source == "shopee":
        value = review.get("rating_star")
    else:
        value = None

    if value is None or isinstance(value, bool):
        return None

    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None

    if not math.isfinite(numeric) or numeric < 0.0 or numeric > 5.0:
        return None

    return numeric


def start_pipeline_run(run_id, stage, metadata=None, db=None):
    db = db if db is not None else _get_db()
    now = _now()
    doc = {
        "_id": run_id,
        "stage": stage,
        "status": "running",
        "started_at": now,
        "finished_at": None,
        "metadata": metadata or {},
        "stats": {},
    }
    db.pipeline_runs.update_one(
        {"_id": run_id},
        {"$setOnInsert": doc},
        upsert=True,
    )
    return doc


def finish_pipeline_run(run_id, status, stats=None, error=None, db=None):
    db = db if db is not None else _get_db()
    update = {
        "status": status,
        "finished_at": _now(),
        "stats": stats or {},
    }
    if error is not None:
        update["error"] = str(error)

    db.pipeline_runs.update_one(
        {"_id": run_id},
        {"$set": update},
    )


def record_rejected_records(run_id, records, db=None):
    if not records:
        return 0

    db = db if db is not None else _get_db()
    now = _now()
    docs = []
    for item in records:
        docs.append(
            {
                "run_id": run_id,
                "source_domain": item.get("source_domain"),
                "reason": item.get("reason") or "invalid_record",
                "raw_payload": item.get("raw_payload"),
                "file_path": item.get("file_path"),
                "line_number": item.get("line_number"),
                "created_at": now,
            }
        )

    db.rejected_records.insert_many(docs, ordered=False)
    return len(docs)


def ingest_raw_events(events, run_id, db=None):
    db = db if db is not None else _get_db()
    entities_by_key = {}
    review_ops = []
    rejected = []
    sources = set()
    now = _now()

    for event in events:
        if not isinstance(event, dict):
            rejected.append(
                {
                    "source_domain": None,
                    "reason": "event_not_object",
                    "raw_payload": event,
                }
            )
            continue

        source = event.get("source_domain")
        raw_item_id = event.get("item_id")
        if not source or raw_item_id is None or str(raw_item_id).strip() == "":
            rejected.append(
                {
                    "source_domain": source if isinstance(source, str) else None,
                    "reason": "missing_source_or_item_id",
                    "raw_payload": event,
                }
            )
            continue

        source = str(source)
        country = str(event.get("country") or "unknown")
        item_id = str(raw_item_id)
        app_metadata = event.get("app") if isinstance(event.get("app"), dict) else {}
        raw_review = event.get("review") if isinstance(event.get("review"), dict) else {}

        entity_key = _stable_hash([source, country, item_id])
        source_review_id = _review_id(source, raw_review)
        record_id = _stable_hash(
            [source, country, item_id, source_review_id]
        )

        item_name = (
            app_metadata.get("title")
            or app_metadata.get("trackName")
            or app_metadata.get("name")
        )

        # Gom trùng entity trong cùng một batch để giảm số thao tác ghi lên MongoDB.
        existing_entity = entities_by_key.get(entity_key)
        if existing_entity is None:
            entities_by_key[entity_key] = {
                "source_domain": source,
                "country": country,
                "item_id": item_id,
                "item_name": item_name,
                "raw_metadata": app_metadata,
            }
        else:
            if item_name:
                existing_entity["item_name"] = item_name
            if app_metadata:
                existing_entity["raw_metadata"] = app_metadata

        raw_document = {
            "_id": record_id,
            "schema_version": 1,
            "source_domain": source,
            "country": country,
            "language": event.get("language"),
            "item_id": item_id,
            "entity_key": entity_key,
            "source_review_id": source_review_id,
            "collected_at": _as_datetime(event.get("collected_at")),
            "review_time": _review_time(source, raw_review),
            "review_text": _review_text(source, raw_review),
            "rating": _rating(source, raw_review),
            "raw_review": raw_review,
            "ingest": {
                "run_id": run_id,
                "status": "pending",
                "received_at": now,
            },
        }
        review_ops.append(
            UpdateOne(
                {"_id": record_id},
                {"$setOnInsert": raw_document},
                upsert=True,
            )
        )
        sources.add(source)

    entity_ops = []
    for entity_key, info in entities_by_key.items():
        set_fields = {"last_seen_at": now}
        set_on_insert = {
            "_id": entity_key,
            "source_domain": info["source_domain"],
            "country": info["country"],
            "item_id": info["item_id"],
            "first_seen_at": now,
        }
        # Cho phép cập nhật tên & metadata mới khi có dữ liệu, không ghi đè bằng rỗng.
        if info["item_name"]:
            set_fields["item_name"] = info["item_name"]
        else:
            set_on_insert["item_name"] = None

        if info["raw_metadata"]:
            set_fields["raw_metadata"] = info["raw_metadata"]
        else:
            set_on_insert["raw_metadata"] = {}

        entity_ops.append(
            UpdateOne(
                {"_id": entity_key},
                {
                    "$setOnInsert": set_on_insert,
                    "$set": set_fields,
                },
                upsert=True,
            )
        )

    if entity_ops:
        db.entities.bulk_write(entity_ops, ordered=False)

    result = (
        db.raw_reviews.bulk_write(review_ops, ordered=False)
        if review_ops
        else None
    )

    if rejected:
        record_rejected_records(run_id, rejected, db=db)

    for source in sources:
        defaults = _source_defaults(source)
        db.sources.update_one(
            {"_id": source},
            {
                "$setOnInsert": {
                    **defaults,
                    "created_at": now,
                },
                "$set": {"last_seen_at": now},
            },
            upsert=True,
        )

    valid_count = len(review_ops)
    inserted = result.upserted_count if result else 0
    return {
        "received": len(events),
        "inserted": inserted,
        "already_existed": valid_count - inserted,
        "rejected": len(rejected),
    }


def upsert_processed_reviews(reviews, run_id=None, db=None):
    """Ghi hàng loạt review đã xử lý NLP vào collection `reviews` và đánh dấu `done` ở `raw_reviews`."""
    if not reviews:
        return {"processed": 0, "upserted": 0, "modified": 0}

    db = db if db is not None else _get_db()
    now = _now()
    review_ops = []
    processed_ids = []

    for doc in reviews:
        record_id = doc["_id"]
        processed_ids.append(record_id)
        payload = {
            **doc,
            "processed_at": doc.get("processed_at") or now,
        }
        if run_id is not None:
            payload["processing_run_id"] = run_id

        review_ops.append(
            UpdateOne(
                {"_id": record_id},
                {"$set": payload},
                upsert=True,
            )
        )

    result = db.reviews.bulk_write(review_ops, ordered=False)
    db.raw_reviews.update_many(
        {"_id": {"$in": processed_ids}},
        {
            "$set": {
                "ingest.status": "done",
                "ingest.processed_at": now,
            }
        },
    )
    return {
        "processed": len(processed_ids),
        "upserted": result.upserted_count,
        "modified": result.modified_count,
    }


def strip_vietnamese_accents(text: str) -> str:
    """Chuyển chuỗi tiếng Việt về chữ thường không dấu (VD: 'Garena Liên Quân' -> 'garena lien quan')."""
    if not text:
        return ""
    s = str(text).replace("đ", "d").replace("Đ", "D")
    nfd = unicodedata.normalize("NFD", s)
    return "".join(ch for ch in nfd if unicodedata.category(ch) != "Mn").lower().strip()


def build_entity_search_text(doc: Dict[str, Any]) -> str:
    """Gộp các trường tìm kiếm của 1 App về chuỗi không dấu viết thường."""
    parts = [
        doc.get("item_name") or "",
        doc.get("item_id") or "",
        doc.get("brand_or_developer") or "",
        doc.get("category") or "",
    ]
    return strip_vietnamese_accents(" ".join(str(p) for p in parts if p))


def upsert_daily_metrics(metrics, batch_size=5000, db=None):
    """Ghi hàng loạt số liệu tổng hợp theo ngày vào `daily_metrics` theo từng lô (tránh OOM / timeout)."""
    if not metrics:
        return {"total": 0, "upserted": 0, "modified": 0}

    db = db if db is not None else _get_db()
    now = _now()
    total_ops = 0
    total_upserted = 0
    total_modified = 0
    ops = []

    def _flush():
        nonlocal total_ops, total_upserted, total_modified
        if not ops:
            return
        res = db.daily_metrics.bulk_write(ops, ordered=False)
        total_ops += len(ops)
        total_upserted += res.upserted_count
        total_modified += res.modified_count
        ops.clear()

    for metric in metrics:
        key = {
            "source_domain": metric["source_domain"],
            "entity_key": metric["entity_key"],
            "date": metric["date"],
        }
        payload = {
            **metric,
            "updated_at": now,
        }
        ops.append(UpdateOne(key, {"$set": payload}, upsert=True))
        if len(ops) >= batch_size:
            _flush()

    _flush()
    return {
        "total": total_ops,
        "upserted": total_upserted,
        "modified": total_modified,
    }


def check_kafka_status(bootstrap_servers=None, timeout=1.5):
    """Kiểm tra nhanh kết nối TCP tới Kafka Broker mà không làm treo giao diện."""
    import socket

    cfg = load_settings()
    raw = bootstrap_servers or cfg.kafka_bootstrap_servers
    first = raw.split(",")[0].strip()
    if ":" in first:
        host, port_s = first.rsplit(":", 1)
        port = int(port_s)
    else:
        host, port = first, 9092

    status = {"online": False, "broker": f"{host}:{port}", "topic": cfg.kafka_topic, "error": None}
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect((host, port))
        status["online"] = True
    except Exception as exc:
        status["error"] = str(exc)
    finally:
        sock.close()
    return status


def check_mongo_status(timeout_ms=2000):
    """Kiểm tra nhanh kết nối MongoDB, dung lượng đĩa/index và thống kê từng collection."""
    cfg = load_settings()
    status = {
        "online": False,
        "uri_masked": cfg.mongo_uri.split("@")[-1] if "@" in cfg.mongo_uri else cfg.mongo_uri,
        "database": cfg.mongo_database,
        "counts": {},
        "storage": {},
        "collections": [],
        "error": None,
    }
    client = None
    try:
        client = MongoClient(cfg.mongo_uri, serverSelectionTimeoutMS=timeout_ms)
        client.admin.command("ping")
        db = client[cfg.mongo_database]
        status["online"] = True
        db_stats = db.command("dbStats", scale=1024 * 1024)
        status["storage"] = {
            "data_mb": round(float(db_stats.get("dataSize", 0)), 2),
            "disk_mb": round(float(db_stats.get("storageSize", 0)), 2),
            "index_mb": round(float(db_stats.get("indexSize", 0)), 2),
            "total_disk_mb": round(
                float(db_stats.get("storageSize", 0)) + float(db_stats.get("indexSize", 0)), 2
            ),
            "objects": int(db_stats.get("objects", 0)),
        }
        for col in ("entities", "reviews", "daily_metrics", "pipeline_runs", "rejected_records"):
            cnt = int(db[col].estimated_document_count())
            status["counts"][col] = cnt
            try:
                cs = db.command("collStats", col, scale=1024 * 1024)
                status["collections"].append(
                    {
                        "Collection": col,
                        "Số bản ghi": int(cs.get("count", cnt)),
                        "Dữ liệu logic (MB)": round(float(cs.get("size", 0)), 2),
                        "Chiếm đĩa nén (MB)": round(float(cs.get("storageSize", 0)), 2),
                        "Index (MB)": round(float(cs.get("totalIndexSize", 0)), 2),
                    }
                )
            except Exception:
                status["collections"].append(
                    {
                        "Collection": col,
                        "Số bản ghi": cnt,
                        "Dữ liệu logic (MB)": 0.0,
                        "Chiếm đĩa nén (MB)": 0.0,
                        "Index (MB)": 0.0,
                    }
                )
    except Exception as exc:
        status["error"] = str(exc)
    finally:
        if client is not None:
            client.close()
    return status


def upsert_entity_scorecards(scorecards, aspect_map=None, settings=None, db=None):
    """Cập nhật hồ sơ đánh giá toàn diện (NLP Scorecard + 8 Khía cạnh + Chu kỳ Adaptive Streaming) vào `entities`."""
    if not scorecards:
        return {"total": 0, "upserted": 0, "modified": 0}

    cfg = settings or load_settings()
    db = db if db is not None else _get_db()
    now = _now()
    aspect_map = aspect_map or {}
    ops = []

    for sc in scorecards:
        entity_key = sc["entity_key"]
        total_reviews = int(sc.get("total_reviews") or 0)
        recent_30d = int(sc.get("recent_30d_reviews") or 0)
        sched = cfg.compute_velocity_adaptive_schedule(
            total_reviews=total_reviews,
            recent_30d_reviews=recent_30d,
            first_review_time=sc.get("first_review_time"),
            last_review_time=sc.get("last_review_time"),
            now_utc=now,
        )

        set_fields = {
            "source_domain": sc["source_domain"],
            "country": sc.get("country") or "vn",
            "item_id": sc["item_id"],
            "domain_type": sc.get("domain_type") or "mobile_app",
            "scorecard": {
                "total_reviews": total_reviews,
                "recent_30d_reviews": recent_30d,
                "valid_reviews": int(sc.get("valid_reviews") or 0),
                "noise_reviews": int(sc.get("noise_reviews") or 0),
                "empty_reviews": int(sc.get("empty_reviews") or 0),
                "emoji_reviews": int(sc.get("emoji_reviews") or 0),
                "spam_reviews": int(sc.get("spam_reviews") or 0),
                "off_topic_reviews": int(sc.get("off_topic_reviews") or 0),
                "avg_rating": round(float(sc.get("avg_rating") or 0.0), 2),
                "avg_sentiment_score": round(float(sc.get("avg_sentiment_score") or 0.5), 4),
                "pos_count": int(sc.get("pos_count") or 0),
                "neu_count": int(sc.get("neu_count") or 0),
                "neg_count": int(sc.get("neg_count") or 0),
                "pos_pct": round(float(sc.get("pos_pct") or 0.0), 2),
                "neu_pct": round(float(sc.get("neu_pct") or 0.0), 2),
                "neg_pct": round(float(sc.get("neg_pct") or 0.0), 2),
                "rating_sentiment_gap": round(float(sc.get("rating_sentiment_gap") or 0.0), 2),
                "trust_score": round(float(sc.get("trust_score") or 0.0), 1),
                "first_review_time": sc.get("first_review_time"),
                "last_review_time": sc.get("last_review_time"),
            },
            "aspects": aspect_map.get(entity_key, []),
            "streaming.adaptive_interval_minutes": sched["interval_minutes"],
            "streaming.reviews_per_day": sched["reviews_per_day"],
            "streaming.days_since_last_review": sched["days_since_last_review"],
            "streaming.tier": sched["tier"],
            "last_seen_at": now,
        }
        if sc.get("item_name"):
            set_fields["item_name"] = sc["item_name"]
        if sc.get("category"):
            set_fields["category"] = sc["category"]
        if sc.get("brand_or_developer"):
            set_fields["brand_or_developer"] = sc["brand_or_developer"]
        set_fields["search_text"] = build_entity_search_text(sc)

        ops.append(
            UpdateOne(
                {"_id": entity_key},
                {
                    "$set": set_fields,
                    "$setOnInsert": {"first_seen_at": now},
                },
                upsert=True,
            )
        )

    result = db.entities.bulk_write(ops, ordered=False)
    return {
        "total": len(ops),
        "upserted": result.upserted_count,
        "modified": result.modified_count,
    }


def bulk_upsert_silver_reviews(review_docs, batch_size=2500, run_id=None, db=None):
    """Upsert theo lô lớn các bình luận từ tầng Silver vào MongoDB `reviews` (tối ưu tốc độ cao)."""
    if not review_docs:
        return {"processed": 0, "upserted": 0, "modified": 0}

    db = db if db is not None else _get_db()
    now = _now()
    total_processed = 0
    total_upserted = 0
    total_modified = 0

    for start in range(0, len(review_docs), batch_size):
        chunk = review_docs[start : start + batch_size]
        ops = []
        for doc in chunk:
            rec_id = doc.get("_id") or doc.get("record_id")
            if not rec_id:
                continue
            payload = {k: v for k, v in doc.items() if k != "record_id"}
            payload["_id"] = rec_id
            payload["processed_at"] = now
            if run_id:
                payload["processing_run_id"] = run_id
            ops.append(UpdateOne({"_id": rec_id}, {"$set": payload}, upsert=True))

        if ops:
            res = db.reviews.bulk_write(ops, ordered=False)
            total_processed += len(ops)
            total_upserted += res.upserted_count
            total_modified += res.modified_count

    return {
        "processed": total_processed,
        "upserted": total_upserted,
        "modified": total_modified,
    }


def record_bronze_file_processed(
    file_name: str,
    *,
    hdfs_path: str = "",
    size_mb: float = 0.0,
    new_rows: int = 0,
    run_id: str = "",
    db=None,
) -> None:
    """Đánh dấu 1 file Parquet trên HDFS Bronze đã chạy NLP thành công."""
    if not file_name:
        return
    db = db if db is not None else _get_db()
    now = _now()
    db.bronze_manifest.update_one(
        {"_id": file_name},
        {
            "$set": {
                "file_name": file_name,
                "hdfs_path": hdfs_path,
                "size_mb": float(size_mb or 0.0),
                "last_new_rows": int(new_rows or 0),
                "last_run_id": run_id,
                "processed_at": now,
                "status": "processed",
            }
        },
        upsert=True,
    )


def get_bronze_file_manifest(db=None) -> Dict[str, Dict[str, Any]]:
    """Trả về map {file_name: info} các file Bronze đã chạy NLP thành công (gộp cả lịch sử pipeline_runs)."""
    db = db if db is not None else _get_db()
    manifest: Dict[str, Dict[str, Any]] = {}
    try:
        for doc in db.bronze_manifest.find({}):
            manifest[str(doc["_id"])] = doc
    except Exception:
        pass

    # Suy luận thêm từ lịch sử pipeline_runs cũ đã succeeded với --bronze-uri trỏ vào 1 file cụ thể
    try:
        for r in db.pipeline_runs.find(
            {"stage": "spark_batch_etl_nlp", "status": "succeeded"},
            {"_id": 1, "metadata": 1, "stats": 1, "finished_at": 1, "started_at": 1},
        ):
            b_uri = (r.get("metadata") or {}).get("bronze_uri") or (r.get("stats") or {}).get("bronze_uri") or ""
            if isinstance(b_uri, str) and b_uri.endswith(".parquet"):
                fname = b_uri.rstrip("/").split("/")[-1]
                if fname and fname not in manifest:
                    manifest[fname] = {
                        "_id": fname,
                        "file_name": fname,
                        "hdfs_path": b_uri,
                        "last_new_rows": int((r.get("stats") or {}).get("new_rows_processed_by_nlp", 0)),
                        "last_run_id": r.get("_id"),
                        "processed_at": r.get("finished_at") or r.get("started_at"),
                        "status": "processed",
                    }
    except Exception:
        pass
    return manifest


def trim_serving_reviews_per_app(max_per_app: int = 200, db=None) -> Dict[str, int]:
    """Cắt gọn collection `reviews` trong MongoDB để mỗi App chỉ giữ tối đa `max_per_app` bình luận tiêu biểu nhất.

    Ưu tiên giữ các bình luận có `helpful_votes` cao nhất và `review_time` mới nhất.
    Không ảnh hưởng đến bảng điểm `entities` hay biểu đồ `daily_metrics`.
    """
    cap = max(1, int(max_per_app))
    db = db if db is not None else _get_db()

    over_apps = list(
        db.reviews.aggregate(
            [
                {"$group": {"_id": "$entity_key", "cnt": {"$sum": 1}}},
                {"$match": {"cnt": {"$gt": cap}}},
            ],
            allowDiskUse=True,
        )
    )

    apps_trimmed = 0
    deleted_total = 0
    for row in over_apps:
        ek = row["_id"]
        # Lấy danh sách _id cần XÓA (bỏ qua top `cap` theo helpful_votes giảm dần, review_time giảm dần)
        excess_cursor = (
            db.reviews.find({"entity_key": ek}, {"_id": 1})
            .sort([("helpful_votes", -1), ("review_time", -1)])
            .skip(cap)
        )
        excess_ids = [doc["_id"] for doc in excess_cursor]
        if not excess_ids:
            continue
        for start in range(0, len(excess_ids), 5000):
            chunk = excess_ids[start : start + 5000]
            res = db.reviews.delete_many({"_id": {"$in": chunk}})
            deleted_total += int(res.deleted_count)
        apps_trimmed += 1

    remaining = int(db.reviews.estimated_document_count())
    return {
        "max_per_app": cap,
        "apps_trimmed": apps_trimmed,
        "deleted_reviews": deleted_total,
        "remaining_reviews": remaining,
    }

