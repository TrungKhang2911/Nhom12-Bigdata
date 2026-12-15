"""FastAPI REST API Server (Độc lập, chỉ đọc MongoDB Serving & NLP Model).

Chạy server cho Frontend kết nối (mở cổng 8000 trên mọi card mạng LAN/Tailscale):
    .\\.venv\\Scripts\\python.exe -m src.api.server

Tài liệu Swagger tương tác tự động:
    http://localhost:8000/docs
    http://100.84.230.46:8000/docs   (qua Tailscale)
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from collections import defaultdict, deque
from datetime import datetime
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from pymongo import DESCENDING

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from config.settings import load_settings
from src.processing.nlp_pipeline import SentimentNLPPipeline
from src.serving.mongo_client import _get_db, check_mongo_status, strip_vietnamese_accents
from src.serving.query_service import (
    get_app_daily_timeline,
    get_app_detail,
    get_persona_cluster_summary,
    get_recent_anomaly_alerts,
    get_system_overview,
)

app = FastAPI(
    title="Nhom 12 Big Data — App Evaluation & NLP API",
    description=(
        "REST API phục vụ Giao diện Người dùng Cuối tra cứu, chấm điểm tin cậy AI (Trust Score), "
        "phân tích 8 khía cạnh và trực quan hóa hơn 31.5 triệu bình luận trên 9,200+ ứng dụng."
    ),
    version="1.0.0",
)

# Cấu hình CORS linh hoạt qua biến môi trường API_ALLOWED_ORIGINS (mặc định "*" cho dev;
# khi deploy production đặt VD: API_ALLOWED_ORIGINS=https://nhom12-app.vercel.app,http://localhost:3000)
_RAW_ORIGINS = os.getenv("API_ALLOWED_ORIGINS", "*").strip()
_ALLOWED_ORIGINS = ["*"] if _RAW_ORIGINS == "*" else [o.strip() for o in _RAW_ORIGINS.split(",") if o.strip()]

app.add_middleware(
    CORSMiddleware,
    allow_origins=_ALLOWED_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)

# Rate Limit theo IP (cửa sổ trượt 60 giây, hỗ trợ lấy IP thật sau Cloudflare Tunnel / Proxy)
_RATE_WINDOW_SECONDS = 60.0
_GENERAL_RATE_LIMIT = max(10, int(os.getenv("API_RATE_LIMIT_PER_MIN", "100")))
_NLP_RATE_LIMIT = max(5, int(os.getenv("API_NLP_RATE_LIMIT_PER_MIN", "20")))
_RATE_BUCKETS: Dict[str, Deque[float]] = defaultdict(deque)


def _extract_client_ip(request: Request) -> str:
    cf_ip = request.headers.get("cf-connecting-ip")
    if cf_ip:
        return cf_ip.strip()
    xff = request.headers.get("x-forwarded-for")
    if xff:
        return xff.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


@app.middleware("http")
async def security_and_rate_limit_middleware(request: Request, call_next):
    path = request.url.path
    limit_val = None
    remaining_val = None

    if path.startswith("/api/"):
        client_ip = _extract_client_ip(request)
        is_nlp = path.startswith("/api/nlp/")
        limit_val = _NLP_RATE_LIMIT if is_nlp else _GENERAL_RATE_LIMIT
        bucket_key = f"{client_ip}:{'nlp' if is_nlp else 'gen'}"

        now = time.monotonic()
        dq = _RATE_BUCKETS[bucket_key]
        while dq and (now - dq[0]) > _RATE_WINDOW_SECONDS:
            dq.popleft()

        if len(dq) >= limit_val:
            retry_after = max(1, int(_RATE_WINDOW_SECONDS - (now - dq[0])))
            return JSONResponse(
                status_code=429,
                content={
                    "detail": f"Quá nhiều yêu cầu ({limit_val} req/phút). Vui lòng thử lại sau {retry_after} giây.",
                    "retry_after_seconds": retry_after,
                },
                headers={
                    "Retry-After": str(retry_after),
                    "X-RateLimit-Limit": str(limit_val),
                    "X-RateLimit-Remaining": "0",
                    "X-Content-Type-Options": "nosniff",
                    "X-Frame-Options": "DENY",
                    "Referrer-Policy": "strict-origin-when-cross-origin",
                },
            )

        dq.append(now)
        remaining_val = max(0, limit_val - len(dq))

    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    if limit_val is not None and remaining_val is not None:
        response.headers["X-RateLimit-Limit"] = str(limit_val)
        response.headers["X-RateLimit-Remaining"] = str(remaining_val)
    return response

# Cache nhẹ trong RAM (TTL 60 giây) cho các truy vấn tổng hợp toàn cục
_CACHE: Dict[str, tuple[float, Any]] = {}
_CACHE_TTL_SECONDS = 60.0
_NLP_PIPELINE: Optional[SentimentNLPPipeline] = None


def _cache_get(key: str) -> Any:
    entry = _CACHE.get(key)
    if entry and (time.monotonic() - entry[0]) < _CACHE_TTL_SECONDS:
        return entry[1]
    return None


def _cache_set(key: str, value: Any) -> Any:
    _CACHE[key] = (time.monotonic(), value)
    return value


def _get_nlp_pipeline() -> SentimentNLPPipeline:
    global _NLP_PIPELINE
    if _NLP_PIPELINE is None:
        cfg = load_settings()
        _NLP_PIPELINE = SentimentNLPPipeline(model_path=str(cfg.nlp_model_path))
    return _NLP_PIPELINE


def _serialize(obj: Any) -> Any:
    """Chuyển đổi datetime / MongoDB types sang JSON thuần."""
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, dict):
        return {str(k): _serialize(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_serialize(v) for v in obj]
    return obj


def _format_app_card(doc: Dict[str, Any]) -> Dict[str, Any]:
    """Chuẩn hóa 1 document `entities` thành JSON gọn đẹp cho Frontend."""
    sc = doc.get("scorecard") or {}
    trust = float(sc.get("trust_score", 0.0))
    gap = float(sc.get("rating_sentiment_gap", 0.0))
    neg_pct = float(sc.get("neg_pct", 0.0))

    if trust >= 70 and neg_pct < 25:
        verdict = "recommended"
        verdict_label = "Đáng tin cậy"
    elif trust >= 50 and gap < 25:
        verdict = "consider"
        verdict_label = "Cân nhắc"
    else:
        verdict = "warning"
        verdict_label = "Cảnh báo nhiều phàn nàn"

    dm = doc.get("data_mining") or {}
    persona = _serialize(dm.get("persona")) if dm.get("persona") else None
    anomaly_summary = _serialize(dm.get("anomaly_summary")) if dm.get("anomaly_summary") else None

    return {
        "entity_key": str(doc.get("_id", "")),
        "source_domain": doc.get("source_domain", "google_play"),
        "item_id": doc.get("item_id", ""),
        "item_name": doc.get("item_name") or doc.get("item_id", ""),
        "category": doc.get("category") or "Khác",
        "brand_or_developer": doc.get("brand_or_developer") or "",
        "country": doc.get("country") or "vn",
        "verdict": verdict,
        "verdict_label": verdict_label,
        "persona": persona,
        "anomaly_summary": anomaly_summary,
        "scorecard": {
            "total_reviews": int(sc.get("total_reviews", 0)),
            "valid_reviews": int(sc.get("valid_reviews", 0)),
            "recent_30d_reviews": int(sc.get("recent_30d_reviews", 0)),
            "avg_rating": round(float(sc.get("avg_rating", 0.0)), 2),
            "trust_score": round(trust, 1),
            "pos_pct": round(float(sc.get("pos_pct", 0.0)), 1),
            "neu_pct": round(float(sc.get("neu_pct", 0.0)), 1),
            "neg_pct": round(neg_pct, 1),
            "rating_sentiment_gap": round(gap, 1),
        },
        "last_seen_at": _serialize(doc.get("last_seen_at")),
    }


def _extract_pros_cons(aspects: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """Tự động rút ra điểm mạnh (pros) và điểm yếu (cons) nổi bật từ 8 khía cạnh."""
    pros: List[Dict[str, Any]] = []
    cons: List[Dict[str, Any]] = []
    for a in aspects or []:
        mentions = int(a.get("mention_count") or a.get("mentions") or 0)
        if mentions < 5:
            continue
        pos_pct = float(a.get("pos_pct", 0.0))
        neg_pct = float(a.get("neg_pct", 0.0))
        item = {
            "aspect": a.get("aspect"),
            "mention_count": mentions,
            "pos_pct": round(pos_pct, 1),
            "neg_pct": round(neg_pct, 1),
        }
        if pos_pct >= neg_pct:
            pros.append(item)
        else:
            cons.append(item)
    pros.sort(key=lambda x: (x["pos_pct"], x["mention_count"]), reverse=True)
    cons.sort(key=lambda x: (x["neg_pct"], x["mention_count"]), reverse=True)
    return {"pros": pros[:4], "cons": cons[:4]}


# =====================================================================
# 1. HEALTH & SYSTEM OVERVIEW
# =====================================================================
@app.get("/api/health", tags=["System"])
def api_health() -> Dict[str, Any]:
    """Kiểm tra trạng thái API Server và kết nối MongoDB."""
    mongo = check_mongo_status()
    return {
        "status": "ok" if mongo.get("online") else "degraded",
        "mongo_online": bool(mongo.get("online")),
        "counts": mongo.get("counts") or {},
        "error": mongo.get("error"),
    }


@app.get("/api/overview", tags=["System"])
def api_overview() -> Dict[str, Any]:
    """Lấy KPI tổng quan toàn hệ thống (cached 60s)."""
    cached = _cache_get("overview")
    if cached is not None:
        return cached
    data = _serialize(get_system_overview())
    data.pop("last_run", None)
    return _cache_set("overview", data)


@app.get("/api/highlights", tags=["Apps"])
def api_highlights(
    min_reviews: int = Query(1000, ge=0, description="Số bình luận tối thiểu để lọt bảng xếp hạng nổi bật"),
    limit: int = Query(10, ge=1, le=50),
) -> Dict[str, Any]:
    """Trả về 3 bảng nổi bật cho Trang chủ: Uy tín nhất, Nhiều đánh giá nhất, và Cảnh báo lệch Sao-Lời."""
    cache_key = f"highlights:{min_reviews}:{limit}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    db = _get_db()
    base_flt = {"scorecard.total_reviews": {"$gte": int(min_reviews)}}

    top_trusted = [
        _format_app_card(d)
        for d in db.entities.find(base_flt).sort("scorecard.trust_score", DESCENDING).limit(limit)
    ]
    most_reviewed = [
        _format_app_card(d)
        for d in db.entities.find({"scorecard": {"$exists": True}})
        .sort("scorecard.total_reviews", DESCENDING)
        .limit(limit)
    ]
    warning_gap = [
        _format_app_card(d)
        for d in db.entities.find(base_flt).sort("scorecard.rating_sentiment_gap", DESCENDING).limit(limit)
    ]

    result = {
        "top_trusted": top_trusted,
        "most_reviewed": most_reviewed,
        "warning_gap": warning_gap,
    }
    return _cache_set(cache_key, result)


# =====================================================================
# 2. APP SEARCH, DETAIL, TIMELINE, REVIEWS & COMPARE
# =====================================================================
@app.get("/api/apps", tags=["Apps"])
def api_list_apps(
    q: str = Query("", max_length=100, description="Từ khóa tìm tên app, package ID, nhà phát triển hoặc thể loại"),
    source_domain: str = Query("all", description="google_play | app_store | tiki | all"),
    category: str = Query("all", description="Tên thể loại hoặc all"),
    cluster_code: str = Query("all", description="Mã cụm K-Means (VD: trusted_stable, high_complaint_risk) hoặc all"),
    min_reviews: int = Query(0, ge=0),
    sort_by: str = Query("total_reviews", description="total_reviews | trust_score | pos_pct | neg_pct | avg_rating | gap"),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
) -> Dict[str, Any]:
    """Tìm kiếm, lọc và phân trang danh sách ứng dụng."""
    db = _get_db()
    flt: Dict[str, Any] = {"scorecard": {"$exists": True}}
    if source_domain and source_domain != "all":
        flt["source_domain"] = source_domain
    if category and category != "all":
        flt["category"] = category
    if cluster_code and cluster_code != "all":
        flt["data_mining.persona.cluster_code"] = cluster_code
    if min_reviews > 0:
        flt["scorecard.total_reviews"] = {"$gte": int(min_reviews)}

    kw = (q or "").strip()
    if kw:
        safe_regex = re.escape(kw)
        norm_kw = strip_vietnamese_accents(kw)
        or_clauses = [
            {"item_name": {"$regex": safe_regex, "$options": "i"}},
            {"item_id": {"$regex": safe_regex, "$options": "i"}},
            {"brand_or_developer": {"$regex": safe_regex, "$options": "i"}},
            {"category": {"$regex": safe_regex, "$options": "i"}},
        ]
        if norm_kw:
            or_clauses.insert(0, {"search_text": {"$regex": re.escape(norm_kw)}})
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

    total = int(db.entities.count_documents(flt, maxTimeMS=5000))
    skip = (page - 1) * page_size
    docs = list(db.entities.find(flt).sort(sort_field, sort_dir).skip(skip).limit(page_size).max_time_ms(5000))
    total_pages = max(1, (total + page_size - 1) // page_size)

    return {
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
        "items": [_format_app_card(d) for d in docs],
    }


@app.get("/api/apps/{entity_key}", tags=["Apps"])
def api_app_detail(entity_key: str) -> Dict[str, Any]:
    """Lấy hồ sơ chi tiết 1 ứng dụng: Scorecard, 8 khía cạnh, điểm mạnh/điểm yếu tự động."""
    doc = get_app_detail(entity_key)
    if not doc:
        raise HTTPException(status_code=404, detail=f"Không tìm thấy ứng dụng với entity_key={entity_key}")

    card = _format_app_card(doc)
    aspects = _serialize(doc.get("aspects") or [])
    pros_cons = _extract_pros_cons(aspects)
    dm = doc.get("data_mining") or {}
    return {
        **card,
        "aspects": aspects,
        "pros": pros_cons["pros"],
        "cons": pros_cons["cons"],
        "top_pos_phrases": _serialize(dm.get("top_pos_phrases") or []),
        "top_neg_phrases": _serialize(dm.get("top_neg_phrases") or []),
    }


@app.get("/api/apps/{entity_key}/timeline", tags=["Apps"])
def api_app_timeline(
    entity_key: str,
    limit_days: int = Query(365, ge=7, le=3650, description="Số ngày gần nhất (30, 180, 365, 3650...)"),
) -> Dict[str, Any]:
    """Lấy chuỗi thời gian diễn biến điểm sao & cảm xúc (kèm đầy đủ chỉ số tích lũy mượt `cum_*`)."""
    rows = get_app_daily_timeline(entity_key, limit_days=limit_days)
    cum_reviews = 0
    cum_valid = 0
    cum_pos = 0
    cum_neu = 0
    cum_neg = 0
    cum_rating_sum = 0.0

    enriched: List[Dict[str, Any]] = []
    for raw in rows:
        r = _serialize(raw)
        rev_cnt = int(r.get("review_count") or 0)
        val_cnt = int(r.get("valid_count") or 0)
        pos_cnt = int(r.get("pos_count") or 0)
        neu_cnt = int(r.get("neu_count") or 0)
        neg_cnt = int(r.get("neg_count") or 0)
        avg_rat = float(r.get("avg_rating") or 0.0)

        cum_reviews += rev_cnt
        cum_valid += val_cnt
        cum_pos += pos_cnt
        cum_neu += neu_cnt
        cum_neg += neg_cnt
        cum_rating_sum += avg_rat * rev_cnt

        denom = max(cum_valid, 1)
        r["cum_review_count"] = cum_reviews
        r["cum_valid_count"] = cum_valid
        r["cum_pos_count"] = cum_pos
        r["cum_neu_count"] = cum_neu
        r["cum_neg_count"] = cum_neg
        r["cum_pos_pct"] = round(cum_pos * 100.0 / denom, 1)
        r["cum_neg_pct"] = round(cum_neg * 100.0 / denom, 1)
        r["cum_avg_rating"] = round(cum_rating_sum / max(cum_reviews, 1), 2)
        r["is_anomaly"] = bool(r.get("is_anomaly", False))
        enriched.append(r)

    return {
        "entity_key": entity_key,
        "days": len(enriched),
        "items": enriched,
    }


@app.get("/api/apps/{entity_key}/reviews", tags=["Apps"])
def api_app_reviews(
    entity_key: str,
    sentiment_label: str = Query("all", description="all | Positive | Neutral | Negative"),
    aspect: str = Query("all", description="all hoặc tên khía cạnh cụ thể"),
    keyword: str = Query("", max_length=100, description="Từ khóa lọc nội dung bình luận"),
    sort_by: str = Query("helpful_votes", description="helpful_votes | newest | highest_score | lowest_score"),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
) -> Dict[str, Any]:
    """Lấy danh sách bình luận mẫu (đã gắn nhãn NLP & khía cạnh) có phân trang và bộ lọc."""
    db = _get_db()
    flt: Dict[str, Any] = {"entity_key": entity_key, "quality_status": "VALID_TEXT"}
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

    total = int(db.reviews.count_documents(flt, maxTimeMS=5000))
    skip = (page - 1) * page_size
    docs = list(db.reviews.find(flt).sort(sort_spec).skip(skip).limit(page_size).max_time_ms(5000))
    total_pages = max(1, (total + page_size - 1) // page_size)

    items = [
        {
            "id": str(r.get("_id", "")),
            "user_name": r.get("user_name") or "Ẩn danh",
            "rating": float(r.get("rating") or 0.0),
            "review_time": _serialize(r.get("review_time")),
            "helpful_votes": int(r.get("helpful_votes") or 0),
            "raw_text": r.get("raw_text") or "",
            "sentiment_label": r.get("sentiment_label") or "Neutral",
            "sentiment_score": round(float(r.get("sentiment_score") or 0.0), 4),
            "aspects": _serialize(r.get("aspects") or []),
        }
        for r in docs
    ]

    return {
        "entity_key": entity_key,
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
        "items": items,
    }


@app.get("/api/compare", tags=["Apps"])
def api_compare_apps(
    keys: str = Query(..., description="Danh sách 2 đến 4 entity_key cách nhau bởi dấu phẩy, VD: key1,key2"),
) -> Dict[str, Any]:
    """So sánh song song 2 đến 4 ứng dụng (Scorecard + 8 khía cạnh)."""
    key_list = [k.strip() for k in keys.split(",") if k.strip()][:4]
    if len(key_list) < 2:
        raise HTTPException(status_code=400, detail="Cần truyền ít nhất 2 entity_key cách nhau bởi dấu phẩy.")

    compared = []
    for ek in key_list:
        doc = get_app_detail(ek)
        if not doc:
            continue
        card = _format_app_card(doc)
        aspects = _serialize(doc.get("aspects") or [])
        pros_cons = _extract_pros_cons(aspects)
        compared.append({**card, "aspects": aspects, "pros": pros_cons["pros"], "cons": pros_cons["cons"]})

    return {"count": len(compared), "apps": compared}


# =====================================================================
# 2B. DATA MINING INSIGHTS (K-MEANS CLUSTERS & ANOMALY ALERTS)
# =====================================================================
@app.get("/api/insights/clusters", tags=["Data Mining"])
def api_persona_clusters() -> Dict[str, Any]:
    """Trả về thống kê các cụm chân dung ứng dụng (K-Means App Persona Clustering)."""
    cached = _cache_get("insights:clusters")
    if cached is not None:
        return cached
    clusters = _serialize(get_persona_cluster_summary())
    return _cache_set("insights:clusters", {"count": len(clusters), "clusters": clusters})


@app.get("/api/insights/anomalies", tags=["Data Mining"])
def api_anomaly_alerts(
    limit: int = Query(30, ge=1, le=100, description="Số ứng dụng có cảnh báo bão tiêu cực mới nhất"),
) -> Dict[str, Any]:
    """Trả về danh sách ứng dụng phát hiện bão bình luận tiêu cực (Anomaly Detection)."""
    cache_key = f"insights:anomalies:{limit}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached
    docs = get_recent_anomaly_alerts(limit=limit)
    items = [_format_app_card(d) for d in docs]
    return _cache_set(cache_key, {"count": len(items), "items": items})


# =====================================================================
# 3. LIVE VIETNAMESE NLP ANALYZE
# =====================================================================
class NLPAnalyzeRequest(BaseModel):
    text: str = Field(..., min_length=1, max_length=3000, description="Nội dung bình luận tiếng Việt cần phân tích")
    rating: int = Field(5, ge=1, le=5, description="Số sao đi kèm (1-5)")


@app.post("/api/nlp/analyze", tags=["NLP"])
def api_nlp_analyze(payload: NLPAnalyzeRequest) -> Dict[str, Any]:
    """Chạy trực tiếp mô hình NLP SVM 3 lớp + trích xuất 8 khía cạnh trên 1 câu bình luận."""
    pipe = _get_nlp_pipeline()
    cleaned_text, word_count, sentiment_score, sentiment_label, aspects_json, quality_status = pipe.analyze_review(
        payload.text, rating=payload.rating
    )
    try:
        aspects = json.loads(aspects_json) if isinstance(aspects_json, str) else (aspects_json or [])
    except Exception:
        aspects = []
    return {
        "raw_text": payload.text,
        "rating": payload.rating,
        "cleaned_text": cleaned_text,
        "word_count": int(word_count),
        "quality_status": quality_status,
        "sentiment_label": sentiment_label,
        "sentiment_score": round(float(sentiment_score), 4),
        "aspects": aspects,
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Chạy FastAPI REST Server cho Frontend Người dùng Cuối.")
    parser.add_argument("--host", default="0.0.0.0", help="Địa chỉ lắng nghe (mặc định 0.0.0.0 cho LAN/Tailscale).")
    parser.add_argument("--port", type=int, default=8000, help="Cổng HTTP API (mặc định 8000).")
    parser.add_argument("--reload", action="store_true", help="Tự động reload khi sửa code (chế độ dev).")
    args = parser.parse_args(argv)

    import uvicorn

    uvicorn.run("src.api.server:app", host=args.host, port=args.port, reload=args.reload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
