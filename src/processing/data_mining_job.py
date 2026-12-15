"""Module Data Mining bổ sung (không cần train offline, chịu lệch phân bố 0 -> 800K review/app).

Bao gồm 3 chức năng khai phá dữ liệu thực chiến + 1 bước backfill nhanh:
1. Backfill `search_text` tiếng Việt không dấu cho bảng `entities` (~1-3 giây trên 9.2K app).
2. K-Means phân cụm chân dung ứng dụng (App Persona Clustering) trên tầng Gold (`entities`):
   - Tách riêng nhóm ít dữ liệu (`valid_reviews < 50`).
   - Bayesian smoothing (m=30) cho `avg_rating`, `pos_pct`, `neg_pct`.
   - Biến đổi `log1p(total_reviews)` + RobustScaler (median/IQR) để không bị mega-app 800K bóp méo.
   - Gán nhãn ngữ nghĩa tự động cho từng cụm (ổn định giữa các lần chạy).
3. Anomaly Detection ("Bão đánh giá tiêu cực") trên chuỗi thời gian `daily_metrics`:
   - Rolling Z-Score trên cửa sổ trượt 14 ngày hoạt động gần nhất.
   - Chỉ kích hoạt với app đủ lưu lượng (`recent_30d_reviews >= 30` hoặc `total_reviews >= 100`).
   - Yêu cầu đồng thời `z_score >= 3.0` VÀ `neg_count >= 15` trong ngày đó để tránh cảnh báo giả.
   - Chỉ ghi thưa (sparse upsert) các ngày bất thường vào `daily_metrics` + tóm tắt vào `entities.data_mining`.
4. Trích xuất Cụm từ Khen/Chê đặc trưng (N-gram Bigram/Trigram + Log-Odds Ratio với Dirichlet prior):
   - Bỏ qua app `< 30` bình luận hợp lệ; lọc `min_doc_freq >= 3`.
   - Hỗ trợ chạy siêu nhanh trực tiếp trên MongoDB `reviews` (`--ngram-source mongo`, ~20-45 giây)
     hoặc đọc có chọn lọc 12 tháng gần nhất từ HDFS Silver (`--ngram-source hdfs`, ~1-3 phút).

Chạy độc lập trên máy chứa data (tổng thời gian < 5 phút, KHÔNG cần chạy lại NLP SVM):
    python -m src.processing.data_mining_job --all --ngram-source mongo
"""
from __future__ import annotations

import argparse
import json
import math
import random
import re
import time
import uuid
from collections import Counter, defaultdict
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Optional, Sequence, Tuple

if TYPE_CHECKING:
    from config.settings import Settings

# Stopwords tiếng Việt cơ bản để lọc nhiễu khi trích xuất cụm từ 2-3 từ
VI_NGRAM_STOPWORDS = frozenset(
    {
        "và", "của", "là", "có", "cho", "với", "được", "không", "này", "đó", "nhưng",
        "thì", "mà", "cũng", "rất", "quá", "lắm", "nhiều", "ít", "khi", "nếu", "vì",
        "nên", "để", "từ", "trong", "ngoài", "trên", "dưới", "vào", "ra", "lại", "đi",
        "về", "đến", "bị", "do", "bởi", "như", "đã", "đang", "sẽ", "vẫn", "còn", "chỉ",
        "mới", "rồi", "luôn", "hết", "nhất", "hơn", "bằng", "một", "hai", "ba", "các",
        "những", "mọi", "tất", "cả", "ai", "gì", "nào", "sao", "thế", "vậy", "nhé",
        "nha", "ạ", "ơi", "luôn", "thôi", "chứ", "hay", "hoặc", "tôi", "mình", "em",
        "anh", "chị", "bạn", "họ", "nó", "app", "ứng", "dụng", "game", "sản", "phẩm",
        "the", "and", "for", "this", "that", "with", "very", "good", "bad", "not",
    }
)

_TOKEN_RE = re.compile(r"[a-zA-ZÀ-ỹ0-9_]+")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _bayesian_smooth(value: float, count: int, prior_mean: float, prior_weight: float = 30.0) -> float:
    """Làm mịn Bayesian (giống IMDb) để app ít review không bị cực đoan 0% / 100%."""
    c = max(0.0, float(count))
    return (c * float(value) + prior_weight * float(prior_mean)) / (c + prior_weight)


def _robust_scale_matrix(matrix: List[List[float]]) -> List[List[float]]:
    """Chuẩn hóa RobustScaler (median & IQR) thuần Python, chống ảnh hưởng outlier 800K."""
    if not matrix:
        return []
    n_cols = len(matrix[0])
    medians: List[float] = []
    iqrs: List[float] = []

    for col in range(n_cols):
        vals = sorted(row[col] for row in matrix)
        n = len(vals)
        med = vals[n // 2] if n % 2 == 1 else 0.5 * (vals[n // 2 - 1] + vals[n // 2])
        q1 = vals[int(0.25 * (n - 1))]
        q3 = vals[int(0.75 * (n - 1))]
        iqr = q3 - q1
        if iqr <= 1e-9:
            mean = sum(vals) / max(n, 1)
            std = math.sqrt(sum((v - mean) ** 2 for v in vals) / max(n, 1))
            iqr = std if std > 1e-9 else 1.0
        medians.append(med)
        iqrs.append(iqr)

    return [
        [(row[c] - medians[c]) / iqrs[c] for c in range(n_cols)]
        for row in matrix
    ]


def _sq_dist(a: Sequence[float], b: Sequence[float]) -> float:
    return sum((x - y) ** 2 for x, y in zip(a, b))


def _kmeans_fit_predict(
    scaled_rows: List[List[float]],
    k: int,
    *,
    seed: int = 42,
    max_iter: int = 50,
) -> Tuple[List[int], List[List[float]]]:
    """Chạy K-Means (dùng scikit-learn nếu có, tự động fallback về K-Means++ thuần Python)."""
    n = len(scaled_rows)
    if n == 0:
        return [], []
    eff_k = max(1, min(int(k), n))

    try:
        import numpy as np
        from sklearn.cluster import KMeans

        arr = np.asarray(scaled_rows, dtype=np.float64)
        model = KMeans(n_clusters=eff_k, random_state=seed, n_init=10, max_iter=max_iter)
        labels = [int(x) for x in model.fit_predict(arr)]
        centers = [[float(v) for v in row] for row in model.cluster_centers_]
        return labels, centers
    except Exception:
        pass

    # Fallback K-Means++ thuần Python (ổn định theo seed, không phụ thuộc sklearn)
    rng = random.Random(seed)
    centers = [list(scaled_rows[rng.randrange(n)])]
    for _ in range(1, eff_k):
        dists = [min(_sq_dist(p, c) for c in centers) for p in scaled_rows]
        total_d = sum(dists)
        if total_d <= 1e-12:
            centers.append(list(scaled_rows[rng.randrange(n)]))
            continue
        r = rng.random() * total_d
        acc = 0.0
        chosen = scaled_rows[-1]
        for p, d in zip(scaled_rows, dists):
            acc += d
            if acc >= r:
                chosen = p
                break
        centers.append(list(chosen))

    labels = [0] * n
    dim = len(scaled_rows[0])
    for _ in range(max_iter):
        changed = False
        for i, p in enumerate(scaled_rows):
            best_c = min(range(eff_k), key=lambda c: _sq_dist(p, centers[c]))
            if best_c != labels[i]:
                labels[i] = best_c
                changed = True

        sums = [[0.0] * dim for _ in range(eff_k)]
        counts = [0] * eff_k
        for p, lbl in zip(scaled_rows, labels):
            counts[lbl] += 1
            for d in range(dim):
                sums[lbl][d] += p[d]
        for c in range(eff_k):
            if counts[c] > 0:
                centers[c] = [sums[c][d] / counts[c] for d in range(dim)]
        if not changed:
            break

    return labels, centers


def _assign_semantic_cluster_labels(
    cluster_stats: Dict[int, Dict[str, float]],
) -> Dict[int, Tuple[str, str]]:
    """Gán mã & tên ngữ nghĩa tiếng Việt ổn định cho từng cụm dựa trên đặc trưng tâm cụm."""
    if not cluster_stats:
        return {}

    assigned: Dict[int, Tuple[str, str]] = {}
    remaining = set(cluster_stats.keys())

    # 1. Cụm cảnh báo phàn nàn cao nhất (neg_pct cao nhất & trust thấp)
    if remaining:
        worst_neg = max(remaining, key=lambda c: (cluster_stats[c]["avg_neg_pct"], -cluster_stats[c]["avg_trust"]))
        if cluster_stats[worst_neg]["avg_neg_pct"] >= 35.0 or len(remaining) >= 3:
            assigned[worst_neg] = ("high_complaint_risk", "Cảnh báo nhiều phàn nàn")
            remaining.remove(worst_neg)

    # 2. Cụm nghi vấn lệch Sao-Lời / Seeding (rating_sentiment_gap cao nhất hoặc noise cao)
    if remaining:
        max_gap = max(
            remaining,
            key=lambda c: (cluster_stats[c]["avg_gap"], cluster_stats[c]["avg_noise_ratio"]),
        )
        if cluster_stats[max_gap]["avg_gap"] >= 15.0 or len(remaining) >= 3:
            assigned[max_gap] = ("rating_text_mismatch", "Lệch Sao–Lời / Cần kiểm chứng")
            remaining.remove(max_gap)

    # 3. Cụm Siêu ứng dụng phổ biến (quy mô review trung bình lớn nhất trong các cụm còn lại)
    if remaining and len(remaining) >= 2:
        mega = max(remaining, key=lambda c: cluster_stats[c]["avg_log_reviews"])
        assigned[mega] = ("popular_mainstream", "Ứng dụng phổ biến quy mô lớn")
        remaining.remove(mega)

    # 4. Cụm Uy tín & ổn định nhất (trust_score cao nhất)
    if remaining:
        best_trust = max(remaining, key=lambda c: (cluster_stats[c]["avg_trust"], cluster_stats[c]["avg_pos_pct"]))
        assigned[best_trust] = ("trusted_stable", "Ứng dụng uy tín & ổn định")
        remaining.remove(best_trust)

    # 5. Các cụm còn lại (trung bình / cân nhắc)
    for idx, cid in enumerate(sorted(remaining), start=1):
        suffix = "" if idx == 1 else f" #{idx}"
        assigned[cid] = (f"moderate_mixed_{idx}" if idx > 1 else "moderate_mixed", f"Trải nghiệm trung bình{suffix}")

    return assigned


# =====================================================================
# 1. K-MEANS PHÂN CỤM CHÂN DUNG ỨNG DỤNG (APP PERSONA CLUSTERING)
# =====================================================================
def compute_app_persona_clusters(
    entities: Sequence[Dict[str, Any]],
    *,
    n_clusters: int = 5,
    min_valid_reviews: int = 50,
    prior_weight: float = 30.0,
    seed: int = 42,
) -> Dict[str, Any]:
    """Phân cụm chân dung ứng dụng trên tầng Gold, xử lý an toàn độ lệch 0 -> 800K review."""
    eligible: List[Dict[str, Any]] = []
    insufficient: List[Dict[str, Any]] = []

    for doc in entities:
        sc = doc.get("scorecard") or {}
        valid_reviews = int(sc.get("valid_reviews") or 0)
        if valid_reviews >= min_valid_reviews:
            eligible.append(doc)
        else:
            insufficient.append(doc)

    # Tính trung bình toàn cục để làm mịn Bayesian
    if eligible:
        global_rating = sum(float((d.get("scorecard") or {}).get("avg_rating") or 3.5) for d in eligible) / len(eligible)
        global_pos = sum(float((d.get("scorecard") or {}).get("pos_pct") or 50.0) for d in eligible) / len(eligible)
        global_neg = sum(float((d.get("scorecard") or {}).get("neg_pct") or 25.0) for d in eligible) / len(eligible)
    else:
        global_rating, global_pos, global_neg = 3.5, 50.0, 25.0

    raw_features: List[List[float]] = []
    meta_rows: List[Dict[str, float]] = []

    for doc in eligible:
        sc = doc.get("scorecard") or {}
        total_rev = max(0, int(sc.get("total_reviews") or 0))
        valid_rev = max(1, int(sc.get("valid_reviews") or 0))
        noise_rev = max(0, int(sc.get("noise_reviews") or 0))

        avg_rating = _bayesian_smooth(float(sc.get("avg_rating") or global_rating), total_rev, global_rating, prior_weight)
        pos_pct = _bayesian_smooth(float(sc.get("pos_pct") or global_pos), valid_rev, global_pos, prior_weight)
        neg_pct = _bayesian_smooth(float(sc.get("neg_pct") or global_neg), valid_rev, global_neg, prior_weight)
        gap = float(sc.get("rating_sentiment_gap") or 0.0)
        trust = float(sc.get("trust_score") or 50.0)
        noise_ratio = (noise_rev * 100.0) / max(total_rev, 1)
        log_rev = math.log1p(total_rev)

        raw_features.append([avg_rating, pos_pct, neg_pct, gap, trust, noise_ratio, log_rev])
        meta_rows.append(
            {
                "avg_rating": avg_rating,
                "pos_pct": pos_pct,
                "neg_pct": neg_pct,
                "gap": gap,
                "trust": trust,
                "noise_ratio": noise_ratio,
                "log_reviews": log_rev,
            }
        )

    assignments: Dict[str, Dict[str, Any]] = {}
    cluster_summary: List[Dict[str, Any]] = []

    if eligible:
        scaled = _robust_scale_matrix(raw_features)
        eff_k = min(max(2, int(n_clusters)), len(eligible)) if len(eligible) >= 2 else 1
        labels, _ = _kmeans_fit_predict(scaled, eff_k, seed=seed)

        grouped: Dict[int, List[Dict[str, float]]] = defaultdict(list)
        for lbl, m in zip(labels, meta_rows):
            grouped[lbl].append(m)

        cluster_stats: Dict[int, Dict[str, float]] = {}
        for cid, rows in grouped.items():
            cnt = max(len(rows), 1)
            cluster_stats[cid] = {
                "count": float(len(rows)),
                "avg_rating": sum(r["avg_rating"] for r in rows) / cnt,
                "avg_pos_pct": sum(r["pos_pct"] for r in rows) / cnt,
                "avg_neg_pct": sum(r["neg_pct"] for r in rows) / cnt,
                "avg_gap": sum(r["gap"] for r in rows) / cnt,
                "avg_trust": sum(r["trust"] for r in rows) / cnt,
                "avg_noise_ratio": sum(r["noise_ratio"] for r in rows) / cnt,
                "avg_log_reviews": sum(r["log_reviews"] for r in rows) / cnt,
            }

        semantic_map = _assign_semantic_cluster_labels(cluster_stats)
        for doc, lbl in zip(eligible, labels):
            ek = str(doc.get("_id") or doc.get("entity_key") or "")
            code, label_vi = semantic_map[lbl]
            assignments[ek] = {
                "cluster_id": int(lbl),
                "cluster_code": code,
                "cluster_label": label_vi,
                "confidence": "high" if int((doc.get("scorecard") or {}).get("valid_reviews") or 0) >= 200 else "medium",
            }

        for cid, st in sorted(cluster_stats.items()):
            code, label_vi = semantic_map[cid]
            cluster_summary.append(
                {
                    "cluster_id": int(cid),
                    "cluster_code": code,
                    "cluster_label": label_vi,
                    "app_count": int(st["count"]),
                    "avg_rating": round(st["avg_rating"], 2),
                    "avg_trust_score": round(st["avg_trust"], 1),
                    "avg_pos_pct": round(st["avg_pos_pct"], 1),
                    "avg_neg_pct": round(st["avg_neg_pct"], 1),
                    "avg_gap": round(st["avg_gap"], 1),
                }
            )

    for doc in insufficient:
        ek = str(doc.get("_id") or doc.get("entity_key") or "")
        assignments[ek] = {
            "cluster_id": -1,
            "cluster_code": "insufficient_data",
            "cluster_label": "Chưa đủ dữ liệu đánh giá",
            "confidence": "low",
        }

    if insufficient:
        cluster_summary.append(
            {
                "cluster_id": -1,
                "cluster_code": "insufficient_data",
                "cluster_label": "Chưa đủ dữ liệu đánh giá",
                "app_count": len(insufficient),
            }
        )

    return {
        "eligible_apps": len(eligible),
        "insufficient_apps": len(insufficient),
        "assignments": assignments,
        "clusters": cluster_summary,
    }


# =====================================================================
# 2. ANOMALY DETECTION ("BÃO ĐÁNH GIÁ TIÊU CỰC" TRÊN DAILY_METRICS)
# =====================================================================
def detect_anomalies_for_series(
    daily_rows: Sequence[Dict[str, Any]],
    *,
    window_days: int = 14,
    min_history_days: int = 7,
    zscore_threshold: float = 3.0,
    min_neg_count: int = 15,
) -> List[Dict[str, Any]]:
    """Phát hiện các ngày có bão bình luận tiêu cực bằng Rolling Z-Score + ngưỡng tuyệt đối.

    `daily_rows` phải được sắp xếp tăng dần theo `date`.
    Chỉ trả về danh sách các ngày bất thường (thưa) để tối ưu ghi MongoDB.
    """
    anomalies: List[Dict[str, Any]] = []
    history_neg: List[float] = []

    for row in daily_rows:
        date_str = str(row.get("date") or "")
        if not date_str or date_str == "unknown":
            continue
        neg_cnt = int(row.get("neg_count") or 0)
        val_cnt = int(row.get("valid_count") or row.get("review_count") or 0)
        neg_pct = round((neg_cnt * 100.0) / max(val_cnt, 1), 1)

        if len(history_neg) >= min_history_days:
            recent = history_neg[-window_days:]
            mean = sum(recent) / len(recent)
            var = sum((x - mean) ** 2 for x in recent) / len(recent)
            std = math.sqrt(var)
            # Sàn độ lệch chuẩn theo Poisson sqrt(max(mean, 1)) để tránh chia 0 khi chuỗi phẳng
            eff_std = max(std, math.sqrt(max(mean, 1.0)), 1.0)
            z_score = (neg_cnt - mean) / eff_std

            if neg_cnt >= min_neg_count and z_score >= zscore_threshold and neg_cnt > mean * 1.5:
                anomalies.append(
                    {
                        "source_domain": row.get("source_domain"),
                        "entity_key": row.get("entity_key"),
                        "date": date_str,
                        "neg_count": neg_cnt,
                        "review_count": int(row.get("review_count") or val_cnt),
                        "neg_pct": neg_pct,
                        "baseline_neg": round(mean, 2),
                        "z_score": round(z_score, 2),
                        "reason": "negative_spike",
                    }
                )

        history_neg.append(float(neg_cnt))

    return anomalies


# =====================================================================
# 3. TRÍCH XUẤT CỤM TỪ KHEN / CHÊ ĐẶC TRƯNG (N-GRAM LOG-ODDS RATIO)
# =====================================================================
def extract_ngrams_from_text(text: str, *, min_n: int = 2, max_n: int = 3) -> List[str]:
    """Tách bigram/trigram có nghĩa từ văn bản tiếng Việt đã làm sạch (mỗi review đếm 1 lần/cụm)."""
    if not text:
        return []
    raw_tokens = [t.lower() for t in _TOKEN_RE.findall(str(text))]
    tokens = [t for t in raw_tokens if len(t) >= 2 and not t.isdigit()]
    if len(tokens) < min_n:
        return []

    seen = set()
    phrases: List[str] = []
    n_tok = len(tokens)
    for n in range(min_n, max_n + 1):
        for i in range(0, n_tok - n + 1):
            gram = tokens[i : i + n]
            # Bỏ cụm nếu toàn bộ là stopword hoặc bắt đầu/kết thúc bằng stopword yếu
            if gram[0] in VI_NGRAM_STOPWORDS or gram[-1] in VI_NGRAM_STOPWORDS:
                continue
            if all(w in VI_NGRAM_STOPWORDS for w in gram):
                continue
            phrase = " ".join(gram)
            if phrase not in seen:
                seen.add(phrase)
                phrases.append(phrase)
    return phrases


def compute_app_pros_cons_phrases(
    reviews: Iterable[Dict[str, Any]],
    *,
    min_reviews_per_app: int = 30,
    min_doc_freq: int = 3,
    top_k: int = 8,
    alpha_prior: float = 1.0,
) -> Dict[str, Dict[str, List[Dict[str, Any]]]]:
    """Tính top cụm từ Khen (Positive) & Chê (Negative) đặc trưng theo từng App bằng Log-Odds Ratio."""
    pos_counts: Dict[str, Counter] = defaultdict(Counter)
    neg_counts: Dict[str, Counter] = defaultdict(Counter)
    app_review_totals: Counter = Counter()
    pos_totals: Counter = Counter()
    neg_totals: Counter = Counter()

    for rev in reviews:
        ek = str(rev.get("entity_key") or "")
        if not ek:
            continue
        label = str(rev.get("sentiment_label") or "")
        if label not in ("Positive", "Negative"):
            continue
        text = rev.get("cleaned_text") or rev.get("raw_text") or ""
        ngrams = extract_ngrams_from_text(text)
        app_review_totals[ek] += 1
        if not ngrams:
            continue
        if label == "Positive":
            pos_counts[ek].update(ngrams)
            pos_totals[ek] += len(ngrams)
        else:
            neg_counts[ek].update(ngrams)
            neg_totals[ek] += len(ngrams)

    results: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
    for ek, total_cnt in app_review_totals.items():
        if total_cnt < min_reviews_per_app:
            results[ek] = {"top_pos_phrases": [], "top_neg_phrases": []}
            continue

        pc = pos_counts[ek]
        nc = neg_counts[ek]
        vocab = set(pc.keys()) | set(nc.keys())
        v_size = max(len(vocab), 1)
        n_pos = float(pos_totals[ek])
        n_neg = float(neg_totals[ek])

        pos_scored: List[Dict[str, Any]] = []
        neg_scored: List[Dict[str, Any]] = []

        for phrase in vocab:
            c_p = int(pc.get(phrase, 0))
            c_n = int(nc.get(phrase, 0))
            if c_p < min_doc_freq and c_n < min_doc_freq:
                continue

            # Log-Odds Ratio với Dirichlet prior đối xứng (Monroe et al., 2008)
            p_pos = (c_p + alpha_prior) / (n_pos + alpha_prior * v_size)
            p_neg = (c_n + alpha_prior) / (n_neg + alpha_prior * v_size)
            log_odds = math.log((p_pos / max(1.0 - p_pos, 1e-9)) / (p_neg / max(1.0 - p_neg, 1e-9)))
            # Nhân nhẹ log1p(freq) để ưu tiên cụm vừa đặc trưng vừa có tần suất thực tế
            if c_p >= min_doc_freq and log_odds > 0.15:
                pos_scored.append(
                    {
                        "phrase": phrase,
                        "count": c_p,
                        "score": round(log_odds * math.log1p(c_p), 3),
                    }
                )
            if c_n >= min_doc_freq and log_odds < -0.15:
                neg_scored.append(
                    {
                        "phrase": phrase,
                        "count": c_n,
                        "score": round(abs(log_odds) * math.log1p(c_n), 3),
                    }
                )

        pos_scored.sort(key=lambda x: (x["score"], x["count"]), reverse=True)
        neg_scored.sort(key=lambda x: (x["score"], x["count"]), reverse=True)
        results[ek] = {
            "top_pos_phrases": pos_scored[:top_k],
            "top_neg_phrases": neg_scored[:top_k],
        }

    return results


# =====================================================================
# 4. ĐIỀU PHỐI CHẠY TRỰC TIẾP TRÊN MONGODB / HDFS (KHÔNG CẦN RE-RUN SVM)
# =====================================================================
def backfill_entity_search_text(db=None, batch_size: int = 2000) -> Dict[str, int]:
    """Điền nhanh `search_text` tiếng Việt không dấu cho tất cả `entities` hiện có (~1-3 giây)."""
    from pymongo import UpdateOne
    from src.serving.mongo_client import _get_db, build_entity_search_text

    eff_db = db if db is not None else _get_db()
    cursor = eff_db.entities.find(
        {},
        {"_id": 1, "item_name": 1, "item_id": 1, "brand_or_developer": 1, "category": 1},
    )
    ops = []
    updated = 0
    for doc in cursor:
        st = build_entity_search_text(doc)
        ops.append(UpdateOne({"_id": doc["_id"]}, {"$set": {"search_text": st}}))
        if len(ops) >= batch_size:
            eff_db.entities.bulk_write(ops, ordered=False)
            updated += len(ops)
            ops.clear()
    if ops:
        eff_db.entities.bulk_write(ops, ordered=False)
        updated += len(ops)
    return {"entities_updated": updated}


def run_data_mining_enrichment(
    *,
    run_backfill: bool = True,
    run_kmeans: bool = True,
    run_anomaly: bool = True,
    run_ngrams: bool = True,
    ngram_source: str = "mongo",
    ngram_months: int = 12,
    n_clusters: int = 5,
    min_valid_reviews: int = 50,
    anomaly_min_total_reviews: int = 100,
    anomaly_min_recent_30d: int = 30,
    anomaly_zscore: float = 3.0,
    anomaly_min_neg: int = 15,
    settings: Optional["Settings"] = None,
    db=None,
) -> Dict[str, Any]:
    """Chạy trọn bộ 3 chức năng Data Mining + backfill `search_text` và ghi kết quả vào MongoDB."""
    from pymongo import ASCENDING, UpdateOne
    from config.settings import load_settings
    from src.serving.mongo_client import _get_db, finish_pipeline_run, start_pipeline_run

    cfg = settings or load_settings()
    eff_db = db if db is not None else _get_db()
    t0 = time.perf_counter()
    run_id = f"datamining_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"
    now = _now()

    try:
        start_pipeline_run(
            run_id,
            stage="data_mining_enrichment",
            metadata={
                "run_backfill": run_backfill,
                "run_kmeans": run_kmeans,
                "run_anomaly": run_anomaly,
                "run_ngrams": run_ngrams,
                "ngram_source": ngram_source,
            },
            db=eff_db,
        )
    except Exception:
        pass

    summary: Dict[str, Any] = {"run_id": run_id}
    entity_updates: Dict[str, Dict[str, Any]] = defaultdict(dict)

    try:
        # 0. Backfill search_text
        if run_backfill:
            t_bf = time.perf_counter()
            bf_res = backfill_entity_search_text(db=eff_db)
            bf_res["elapsed_seconds"] = round(time.perf_counter() - t_bf, 2)
            summary["backfill_search_text"] = bf_res

        # Tải danh sách entities (chỉ lấy trường cần thiết — 9.2K docs rất nhẹ)
        entities = list(
            eff_db.entities.find(
                {"scorecard": {"$exists": True}},
                {"_id": 1, "source_domain": 1, "scorecard": 1},
            )
        )

        # 1. K-Means App Persona Clustering
        if run_kmeans:
            t_km = time.perf_counter()
            km_res = compute_app_persona_clusters(
                entities,
                n_clusters=n_clusters,
                min_valid_reviews=min_valid_reviews,
            )
            for ek, persona in km_res["assignments"].items():
                entity_updates[ek]["data_mining.persona"] = {**persona, "updated_at": now}
            summary["kmeans_persona"] = {
                "eligible_apps": km_res["eligible_apps"],
                "insufficient_apps": km_res["insufficient_apps"],
                "clusters": km_res["clusters"],
                "elapsed_seconds": round(time.perf_counter() - t_km, 2),
            }

        # 2. Anomaly Detection trên daily_metrics (dùng index daily_metrics_by_entity_date)
        if run_anomaly:
            t_an = time.perf_counter()
            eligible_anomaly_apps = [
                e
                for e in entities
                if int((e.get("scorecard") or {}).get("total_reviews") or 0) >= anomaly_min_total_reviews
                or int((e.get("scorecard") or {}).get("recent_30d_reviews") or 0) >= anomaly_min_recent_30d
            ]
            daily_ops = []
            total_anomaly_days = 0
            apps_with_anomalies = 0

            for e in eligible_anomaly_apps:
                ek = str(e["_id"])
                rows = list(
                    eff_db.daily_metrics.find(
                        {"entity_key": ek, "date": {"$ne": "unknown"}},
                        {
                            "_id": 0,
                            "source_domain": 1,
                            "entity_key": 1,
                            "date": 1,
                            "neg_count": 1,
                            "valid_count": 1,
                            "review_count": 1,
                        },
                    ).sort("date", ASCENDING)
                )
                anomalies = detect_anomalies_for_series(
                    rows,
                    zscore_threshold=anomaly_zscore,
                    min_neg_count=anomaly_min_neg,
                )
                if anomalies:
                    apps_with_anomalies += 1
                    total_anomaly_days += len(anomalies)
                    for a in anomalies:
                        daily_ops.append(
                            UpdateOne(
                                {
                                    "source_domain": a["source_domain"],
                                    "entity_key": a["entity_key"],
                                    "date": a["date"],
                                },
                                {
                                    "$set": {
                                        "is_anomaly": True,
                                        "anomaly_zscore": a["z_score"],
                                        "anomaly_baseline_neg": a["baseline_neg"],
                                        "anomaly_reason": a["reason"],
                                    }
                                },
                            )
                        )
                        if len(daily_ops) >= 3000:
                            eff_db.daily_metrics.bulk_write(daily_ops, ordered=False)
                            daily_ops.clear()

                    recent_top = sorted(anomalies, key=lambda x: x["date"], reverse=True)[:5]
                    max_z = max(a["z_score"] for a in anomalies)
                    entity_updates[ek]["data_mining.anomaly_summary"] = {
                        "anomaly_days_count": len(anomalies),
                        "latest_anomaly_date": recent_top[0]["date"],
                        "max_zscore": round(float(max_z), 2),
                        "recent_anomalies": [
                            {
                                "date": a["date"],
                                "neg_count": a["neg_count"],
                                "baseline_neg": a["baseline_neg"],
                                "z_score": a["z_score"],
                                "neg_pct": a["neg_pct"],
                            }
                            for a in recent_top
                        ],
                    }
                else:
                    entity_updates[ek]["data_mining.anomaly_summary"] = {
                        "anomaly_days_count": 0,
                        "latest_anomaly_date": None,
                        "max_zscore": 0.0,
                        "recent_anomalies": [],
                    }

            if daily_ops:
                eff_db.daily_metrics.bulk_write(daily_ops, ordered=False)
                daily_ops.clear()

            summary["anomaly_detection"] = {
                "checked_apps": len(eligible_anomaly_apps),
                "apps_with_anomalies": apps_with_anomalies,
                "total_anomaly_days": total_anomaly_days,
                "elapsed_seconds": round(time.perf_counter() - t_an, 2),
            }

        # 3. N-gram Khen/Chê đặc trưng
        if run_ngrams:
            t_ng = time.perf_counter()
            if ngram_source == "hdfs":
                review_iter = _iter_recent_hdfs_silver_reviews(cfg, months=ngram_months)
            else:
                review_iter = eff_db.reviews.find(
                    {"quality_status": "VALID_TEXT", "sentiment_label": {"$in": ["Positive", "Negative"]}},
                    {"_id": 0, "entity_key": 1, "sentiment_label": 1, "cleaned_text": 1, "raw_text": 1},
                )

            ngram_map = compute_app_pros_cons_phrases(
                review_iter,
                min_reviews_per_app=30,
                min_doc_freq=3,
                top_k=8,
            )
            apps_with_phrases = 0
            for ek, payload in ngram_map.items():
                if payload["top_pos_phrases"] or payload["top_neg_phrases"]:
                    apps_with_phrases += 1
                entity_updates[ek]["data_mining.top_pos_phrases"] = payload["top_pos_phrases"]
                entity_updates[ek]["data_mining.top_neg_phrases"] = payload["top_neg_phrases"]

            summary["ngram_phrases"] = {
                "source": ngram_source,
                "apps_analyzed": len(ngram_map),
                "apps_with_phrases": apps_with_phrases,
                "elapsed_seconds": round(time.perf_counter() - t_ng, 2),
            }

        # Ghi gộp tất cả cập nhật `data_mining.*` vào `entities` theo lô
        ent_ops = []
        entities_synced = 0
        for ek, fields in entity_updates.items():
            if not ek or not fields:
                continue
            fields["data_mining.updated_at"] = now
            ent_ops.append(UpdateOne({"_id": ek}, {"$set": fields}))
            if len(ent_ops) >= 2000:
                eff_db.entities.bulk_write(ent_ops, ordered=False)
                entities_synced += len(ent_ops)
                ent_ops.clear()
        if ent_ops:
            eff_db.entities.bulk_write(ent_ops, ordered=False)
            entities_synced += len(ent_ops)

        summary["entities_enriched"] = entities_synced
        summary["total_elapsed_seconds"] = round(time.perf_counter() - t0, 2)

        try:
            finish_pipeline_run(run_id, status="succeeded", stats=summary, db=eff_db)
        except Exception:
            pass
        return summary
    except Exception as exc:
        try:
            finish_pipeline_run(run_id, status="failed", error=str(exc), db=eff_db)
        except Exception:
            pass
        raise


def _iter_recent_hdfs_silver_reviews(settings: "Settings", months: int = 12) -> Iterable[Dict[str, Any]]:
    """Đọc các review hợp lệ từ HDFS Silver: `months > 0` lọc N tháng gần nhất, `months <= 0` quét FULL toàn bộ."""
    from pyspark.sql import functions as F
    from src.processing.spark_session import create_spark_session

    silver_uri = settings.hdfs_silver_uri
    spark = create_spark_session(
        "Nhom12-DataMining-Ngrams",
        settings=settings,
        use_hdfs_default_fs=silver_uri.startswith("hdfs://"),
    )
    try:
        cond = (F.col("quality_status") == F.lit("VALID_TEXT")) & (
            F.col("sentiment_label").isin("Positive", "Negative")
        )
        if months and months > 0:
            now_dt = datetime.now(timezone.utc)
            cutoff_year = now_dt.year - (months // 12)
            cutoff_month = now_dt.month - (months % 12)
            if cutoff_month <= 0:
                cutoff_year -= 1
                cutoff_month += 12
            cutoff_ym = f"{cutoff_year:04d}-{cutoff_month:02d}"
            cond = cond & (F.col("year_month") >= F.lit(cutoff_ym))

        df = spark.read.parquet(silver_uri).filter(cond).select("entity_key", "sentiment_label", "cleaned_text")
        for row in df.toLocalIterator():
            yield {
                "entity_key": row["entity_key"],
                "sentiment_label": row["sentiment_label"],
                "cleaned_text": row["cleaned_text"],
            }
    finally:
        try:
            spark.stop()
        except Exception:
            pass


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Chạy 3 chức năng Data Mining (K-Means Persona, Anomaly Detection, N-gram Khen/Chê) + Backfill search_text."
    )
    parser.add_argument("--all", action="store_true", help="Chạy đủ cả Backfill + 3 chức năng Data Mining.")
    parser.add_argument("--backfill-search-text", action="store_true", help="Chỉ điền nhanh search_text cho entities.")
    parser.add_argument("--kmeans", action="store_true", help="Chạy K-Means phân cụm chân dung ứng dụng.")
    parser.add_argument("--anomaly", action="store_true", help="Chạy Anomaly Detection phát hiện bão tiêu cực.")
    parser.add_argument("--ngrams", action="store_true", help="Chạy trích xuất cụm từ Khen/Chê đặc trưng.")
    parser.add_argument(
        "--ngram-source",
        default="mongo",
        choices=["mongo", "hdfs"],
        help="Nguồn chạy N-gram: `mongo` (~20-45s trên 895K review mẫu) hoặc `hdfs` (~1-3 phút trên 12 tháng gần nhất).",
    )
    parser.add_argument(
        "--ngram-months",
        type=int,
        default=12,
        help="Số tháng gần nhất khi chạy --ngram-source hdfs (mặc định: 12; đặt 0 để quét FULL toàn bộ HDFS Silver).",
    )
    parser.add_argument("--clusters", type=int, default=5, help="Số cụm K-Means (mặc định: 5).")
    parser.add_argument("--min-valid-reviews", type=int, default=50, help="Ngưỡng review hợp lệ tối thiểu cho K-Means.")
    args = parser.parse_args(argv)

    run_any = args.all or args.backfill_search_text or args.kmeans or args.anomaly or args.ngrams
    run_all = args.all or (not run_any)

    res = run_data_mining_enrichment(
        run_backfill=run_all or args.backfill_search_text,
        run_kmeans=run_all or args.kmeans,
        run_anomaly=run_all or args.anomaly,
        run_ngrams=run_all or args.ngrams,
        ngram_source=args.ngram_source,
        ngram_months=args.ngram_months,
        n_clusters=args.clusters,
        min_valid_reviews=args.min_valid_reviews,
    )
    print(json.dumps(res, ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
