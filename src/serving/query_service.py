"""Dịch vụ truy vấn tốc độ cao phục vụ Hệ thống Web Tra cứu, Đánh giá NLP & Trực quan hóa App."""
from __future__ import annotations

import re
from typing import Any, Dict, List, Optional

from pymongo import DESCENDING

from src.serving.mongo_client import _get_db, strip_vietnamese_accents


def get_system_overview(db=None) -> Dict[str, Any]:
    """Lấy các chỉ số KPI tổng quan toàn hệ thống trực tiếp bằng MongoDB Aggregation ($group)."""
    db = db if db is not None else _get_db()
    if hasattr(db.entities, "aggregate"):
        agg = list(
            db.entities.aggregate(
                [
                    {"$match": {"scorecard": {"$exists": True}}},
                    {
                        "$group": {
                            "_id": None,
                            "total_apps": {"$sum": 1},
                            "total_reviews": {"$sum": {"$ifNull": ["$scorecard.total_reviews", 0]}},
                            "valid_reviews": {"$sum": {"$ifNull": ["$scorecard.valid_reviews", 0]}},
                            "noise_reviews": {"$sum": {"$ifNull": ["$scorecard.noise_reviews", 0]}},
                            "pos_count": {"$sum": {"$ifNull": ["$scorecard.pos_count", 0]}},
                            "neu_count": {"$sum": {"$ifNull": ["$scorecard.neu_count", 0]}},
                            "neg_count": {"$sum": {"$ifNull": ["$scorecard.neg_count", 0]}},
                            "weighted_rating_sum": {
                                "$sum": {
                                    "$multiply": [
                                        {"$ifNull": ["$scorecard.avg_rating", 0.0]},
                                        {"$ifNull": ["$scorecard.total_reviews", 0]},
                                    ]
                                }
                            },
                            "categories": {"$addToSet": "$category"},
                            "platforms": {"$addToSet": "$source_domain"},
                        }
                    },
                ]
            )
        )
        row = agg[0] if agg else {}
        total_apps = int(row.get("total_apps", 0))
        total_reviews = int(row.get("total_reviews", 0))
        valid_reviews = int(row.get("valid_reviews", 0))
        noise_reviews = int(row.get("noise_reviews", 0))
        pos_total = int(row.get("pos_count", 0))
        neu_total = int(row.get("neu_count", 0))
        neg_total = int(row.get("neg_count", 0))
        weighted_rating_num = float(row.get("weighted_rating_sum", 0.0))
        categories = sorted(str(c) for c in (row.get("categories") or []) if c)
        platforms = sorted(str(p) for p in (row.get("platforms") or []) if p)
    else:
        entities = list(db.entities.find({"scorecard": {"$exists": True}}))
        total_apps = len(entities)
        total_reviews = sum(int(e.get("scorecard", {}).get("total_reviews", 0)) for e in entities)
        valid_reviews = sum(int(e.get("scorecard", {}).get("valid_reviews", 0)) for e in entities)
        noise_reviews = sum(int(e.get("scorecard", {}).get("noise_reviews", 0)) for e in entities)
        pos_total = sum(int(e.get("scorecard", {}).get("pos_count", 0)) for e in entities)
        neu_total = sum(int(e.get("scorecard", {}).get("neu_count", 0)) for e in entities)
        neg_total = sum(int(e.get("scorecard", {}).get("neg_count", 0)) for e in entities)
        weighted_rating_num = sum(
            float(e.get("scorecard", {}).get("avg_rating", 0.0)) * int(e.get("scorecard", {}).get("total_reviews", 0))
            for e in entities
        )
        categories = sorted({str(e.get("category")) for e in entities if e.get("category")})
        platforms = sorted({str(e.get("source_domain")) for e in entities if e.get("source_domain")})

    avg_rating = round(weighted_rating_num / max(total_reviews, 1), 2) if total_reviews else 0.0
    pos_pct = round(pos_total * 100.0 / max(valid_reviews, 1), 2) if valid_reviews else 0.0

    last_run = db.pipeline_runs.find_one(sort=[("started_at", DESCENDING)])

    return {
        "total_apps": total_apps,
        "total_reviews": total_reviews,
        "valid_reviews": valid_reviews,
        "noise_reviews": noise_reviews,
        "pos_count": pos_total,
        "neu_count": neu_total,
        "neg_count": neg_total,
        "overall_avg_rating": avg_rating,
        "overall_pos_pct": pos_pct,
        "categories": categories,
        "platforms": platforms,
        "last_run": last_run,
    }


def search_apps(
    *,
    query: str = "",
    source_domain: Optional[str] = None,
    category: Optional[str] = None,
    cluster_code: Optional[str] = None,
    min_reviews: int = 0,
    sort_by: str = "total_reviews",
    limit: int = 200,
    db=None,
) -> List[Dict[str, Any]]:
    """Tìm kiếm, lọc và xếp hạng ứng dụng/sản phẩm theo nhiều tiêu chí NLP & số lượng đánh giá."""
    db = db if db is not None else _get_db()
    flt: Dict[str, Any] = {"scorecard": {"$exists": True}}

    if source_domain and source_domain != "all":
        flt["source_domain"] = source_domain
    if category and category != "all":
        flt["category"] = category
    if cluster_code and cluster_code != "all":
        flt["data_mining.persona.cluster_code"] = cluster_code
    if min_reviews > 0:
        flt["scorecard.total_reviews"] = {"$gte": int(min_reviews)}

    q = (query or "").strip()
    if q:
        safe_regex = re.escape(q)
        norm_q = strip_vietnamese_accents(q)
        or_clauses = [
            {"item_name": {"$regex": safe_regex, "$options": "i"}},
            {"item_id": {"$regex": safe_regex, "$options": "i"}},
            {"brand_or_developer": {"$regex": safe_regex, "$options": "i"}},
            {"category": {"$regex": safe_regex, "$options": "i"}},
        ]
        if norm_q:
            or_clauses.insert(0, {"search_text": {"$regex": re.escape(norm_q)}})
        flt["$or"] = or_clauses

    sort_map = {
        "total_reviews": ("scorecard.total_reviews", DESCENDING),
        "trust_score": ("scorecard.trust_score", DESCENDING),
        "pos_pct": ("scorecard.pos_pct", DESCENDING),
        "neg_pct": ("scorecard.neg_pct", DESCENDING),
        "avg_rating": ("scorecard.avg_rating", DESCENDING),
        "gap": ("scorecard.rating_sentiment_gap", DESCENDING),
    }
    sort_field, sort_dir = sort_map.get(sort_by, ("scorecard.total_reviews", DESCENDING))

    cursor = db.entities.find(flt).sort(sort_field, sort_dir).limit(int(limit))
    return list(cursor)


def get_app_detail(entity_key: str, db=None) -> Optional[Dict[str, Any]]:
    """Lấy toàn bộ hồ sơ đánh giá + bảng phân tích 8 khía cạnh + cấu hình streaming của 1 App."""
    db = db if db is not None else _get_db()
    return db.entities.find_one({"_id": entity_key})


def get_app_daily_timeline(entity_key: str, limit_days: int = 365, db=None) -> List[Dict[str, Any]]:
    """Lấy chuỗi thời gian diễn biến cảm xúc & điểm sao theo ngày từ `daily_metrics`."""
    db = db if db is not None else _get_db()
    rows = list(
        db.daily_metrics.find(
            {"entity_key": entity_key, "date": {"$ne": "unknown"}},
            {"_id": 0},
        )
        .sort("date", DESCENDING)
        .limit(int(limit_days))
    )
    rows.reverse()
    return rows


def query_app_reviews(
    entity_key: str,
    *,
    sentiment_label: Optional[str] = None,
    aspect: Optional[str] = None,
    quality_only: bool = True,
    keyword: str = "",
    sort_by: str = "helpful_votes",
    limit: int = 100,
    db=None,
) -> List[Dict[str, Any]]:
    """Lọc xem bình luận thực tế của 1 App theo nhãn cảm xúc, khía cạnh, từ khóa và độ hữu ích."""
    db = db if db is not None else _get_db()
    flt: Dict[str, Any] = {"entity_key": entity_key}

    if quality_only:
        flt["quality_status"] = "VALID_TEXT"
    if sentiment_label and sentiment_label != "all":
        flt["sentiment_label"] = sentiment_label
    if aspect and aspect != "all":
        flt["aspects.aspect"] = aspect

    kw = (keyword or "").strip()
    if kw:
        flt["raw_text"] = {"$regex": re.escape(kw), "$options": "i"}

    if sort_by == "newest":
        sort_spec = [("review_time", DESCENDING)]
    elif sort_by == "lowest_score":
        sort_spec = [("sentiment_score", 1), ("helpful_votes", DESCENDING)]
    elif sort_by == "highest_score":
        sort_spec = [("sentiment_score", DESCENDING), ("helpful_votes", DESCENDING)]
    else:
        sort_spec = [("helpful_votes", DESCENDING), ("review_time", DESCENDING)]

    return list(db.reviews.find(flt).sort(sort_spec).limit(int(limit)))


def list_recent_pipeline_runs(limit: int = 30, stage: Optional[str] = None, db=None) -> List[Dict[str, Any]]:
    """Lấy nhật ký các đợt chạy Batch & Streaming gần nhất từ `pipeline_runs`."""
    db = db if db is not None else _get_db()
    flt: Dict[str, Any] = {}
    if stage and stage != "all":
        flt["stage"] = stage
    return list(db.pipeline_runs.find(flt).sort("started_at", DESCENDING).limit(int(limit)))


def get_streaming_activity_summary(limit_reviews: int = 30, db=None) -> Dict[str, Any]:
    """Tổng hợp thống kê luồng Streaming (số micro-batch, số review mới nạp, danh sách review mới nhất vừa vào)."""
    db = db if db is not None else _get_db()
    stream_runs = list(
        db.pipeline_runs.find({"stage": "spark_streaming_microbatch"}).sort("started_at", DESCENDING).limit(100)
    )
    batch_runs = list(
        db.pipeline_runs.find({"stage": "spark_batch_etl_nlp"}).sort("started_at", DESCENDING).limit(50)
    )

    total_stream_new = sum(int((r.get("stats") or {}).get("new_reviews_ingested", 0)) for r in stream_runs)
    succeeded_stream = sum(1 for r in stream_runs if r.get("status") == "succeeded")
    failed_stream = sum(1 for r in stream_runs if r.get("status") == "failed")

    recent_stream_reviews = list(
        db.reviews.find({"processing_run_id": {"$regex": "^stream_"}})
        .sort("processed_at", DESCENDING)
        .limit(int(limit_reviews))
    )

    return {
        "total_stream_batches": len(stream_runs),
        "succeeded_stream_batches": succeeded_stream,
        "failed_stream_batches": failed_stream,
        "total_stream_reviews_ingested": total_stream_new,
        "last_stream_run": stream_runs[0] if stream_runs else None,
        "total_batch_runs": len(batch_runs),
        "last_batch_run": batch_runs[0] if batch_runs else None,
        "recent_stream_reviews": recent_stream_reviews,
    }


def get_persona_cluster_summary(db=None) -> List[Dict[str, Any]]:
    """Tổng hợp thống kê các cụm chân dung ứng dụng (K-Means) từ `entities.data_mining.persona`."""
    db = db if db is not None else _get_db()
    if hasattr(db.entities, "aggregate"):
        rows = list(
            db.entities.aggregate(
                [
                    {"$match": {"data_mining.persona.cluster_code": {"$exists": True}}},
                    {
                        "$group": {
                            "_id": "$data_mining.persona.cluster_code",
                            "cluster_id": {"$first": "$data_mining.persona.cluster_id"},
                            "cluster_label": {"$first": "$data_mining.persona.cluster_label"},
                            "app_count": {"$sum": 1},
                            "avg_rating": {"$avg": {"$ifNull": ["$scorecard.avg_rating", 0.0]}},
                            "avg_trust_score": {"$avg": {"$ifNull": ["$scorecard.trust_score", 0.0]}},
                            "avg_pos_pct": {"$avg": {"$ifNull": ["$scorecard.pos_pct", 0.0]}},
                            "avg_neg_pct": {"$avg": {"$ifNull": ["$scorecard.neg_pct", 0.0]}},
                        }
                    },
                    {"$sort": {"app_count": -1}},
                ]
            )
        )
        return [
            {
                "cluster_id": int(r.get("cluster_id", -1)),
                "cluster_code": str(r.get("_id") or ""),
                "cluster_label": str(r.get("cluster_label") or ""),
                "app_count": int(r.get("app_count", 0)),
                "avg_rating": round(float(r.get("avg_rating") or 0.0), 2),
                "avg_trust_score": round(float(r.get("avg_trust_score") or 0.0), 1),
                "avg_pos_pct": round(float(r.get("avg_pos_pct") or 0.0), 1),
                "avg_neg_pct": round(float(r.get("avg_neg_pct") or 0.0), 1),
            }
            for r in rows
        ]

    # Fallback cho mock DB trong unit test
    buckets: Dict[str, List[Dict[str, Any]]] = {}
    for doc in db.entities.find({"data_mining.persona.cluster_code": {"$exists": True}}):
        p = (doc.get("data_mining") or {}).get("persona") or {}
        code = str(p.get("cluster_code") or "")
        if code:
            buckets.setdefault(code, []).append(doc)

    summary = []
    for code, docs in buckets.items():
        first_p = (docs[0].get("data_mining") or {}).get("persona") or {}
        cnt = max(len(docs), 1)
        summary.append(
            {
                "cluster_id": int(first_p.get("cluster_id", -1)),
                "cluster_code": code,
                "cluster_label": str(first_p.get("cluster_label") or ""),
                "app_count": len(docs),
                "avg_rating": round(sum(float((d.get("scorecard") or {}).get("avg_rating") or 0.0) for d in docs) / cnt, 2),
                "avg_trust_score": round(sum(float((d.get("scorecard") or {}).get("trust_score") or 0.0) for d in docs) / cnt, 1),
                "avg_pos_pct": round(sum(float((d.get("scorecard") or {}).get("pos_pct") or 0.0) for d in docs) / cnt, 1),
                "avg_neg_pct": round(sum(float((d.get("scorecard") or {}).get("neg_pct") or 0.0) for d in docs) / cnt, 1),
            }
        )
    summary.sort(key=lambda x: x["app_count"], reverse=True)
    return summary


def get_recent_anomaly_alerts(limit: int = 30, db=None) -> List[Dict[str, Any]]:
    """Lấy danh sách các ứng dụng phát hiện bão bình luận tiêu cực (Anomaly Detection)."""
    db = db if db is not None else _get_db()
    docs = list(
        db.entities.find({"data_mining.anomaly_summary.anomaly_days_count": {"$gt": 0}})
        .sort(
            [
                ("data_mining.anomaly_summary.latest_anomaly_date", DESCENDING),
                ("data_mining.anomaly_summary.max_zscore", DESCENDING),
            ]
        )
        .limit(int(limit))
    )
    return docs
