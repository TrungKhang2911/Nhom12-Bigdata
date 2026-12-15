"""Unit tests cho 3 chức năng Data Mining (K-Means Persona, Anomaly Detection, N-gram Khen/Chê)
trên dữ liệu lệch phân bố mạnh 0 -> 800.000 bình luận/app.
"""
import unittest

from src.processing.data_mining_job import (
    compute_app_persona_clusters,
    compute_app_pros_cons_phrases,
    detect_anomalies_for_series,
    extract_ngrams_from_text,
)


class TestDataMiningSuite(unittest.TestCase):
    def test_kmeans_handles_zero_to_800k_skew_and_insufficient_data(self):
        entities = [
            # Nhóm ít dữ liệu (0 và 12 review) -> phải bị tách riêng thành insufficient_data
            {"_id": "app_zero", "scorecard": {"total_reviews": 0, "valid_reviews": 0, "avg_rating": 0.0, "pos_pct": 0.0, "neg_pct": 0.0, "trust_score": 0.0}},
            {"_id": "app_tiny", "scorecard": {"total_reviews": 12, "valid_reviews": 10, "avg_rating": 1.0, "pos_pct": 0.0, "neg_pct": 100.0, "trust_score": 10.0}},
            # Nhóm uy tín ổn định
            {"_id": "app_good_1", "scorecard": {"total_reviews": 2000, "valid_reviews": 1500, "noise_reviews": 100, "avg_rating": 4.8, "pos_pct": 88.0, "neg_pct": 6.0, "rating_sentiment_gap": 4.0, "trust_score": 89.0}},
            {"_id": "app_good_2", "scorecard": {"total_reviews": 3500, "valid_reviews": 2800, "noise_reviews": 150, "avg_rating": 4.7, "pos_pct": 85.0, "neg_pct": 8.0, "rating_sentiment_gap": 5.0, "trust_score": 86.0}},
            # Siêu ứng dụng 800K review
            {"_id": "app_mega_800k", "scorecard": {"total_reviews": 800000, "valid_reviews": 620000, "noise_reviews": 40000, "avg_rating": 4.3, "pos_pct": 68.0, "neg_pct": 22.0, "rating_sentiment_gap": 10.0, "trust_score": 74.0}},
            {"_id": "app_mega_500k", "scorecard": {"total_reviews": 500000, "valid_reviews": 400000, "noise_reviews": 30000, "avg_rating": 4.2, "pos_pct": 66.0, "neg_pct": 24.0, "rating_sentiment_gap": 11.0, "trust_score": 72.0}},
            # Nhóm lệch Sao-Lời / nghi vấn seeding
            {"_id": "app_gap_1", "scorecard": {"total_reviews": 1200, "valid_reviews": 800, "noise_reviews": 350, "avg_rating": 4.7, "pos_pct": 42.0, "neg_pct": 38.0, "rating_sentiment_gap": 45.0, "trust_score": 48.0}},
            {"_id": "app_gap_2", "scorecard": {"total_reviews": 900, "valid_reviews": 600, "noise_reviews": 250, "avg_rating": 4.6, "pos_pct": 45.0, "neg_pct": 35.0, "rating_sentiment_gap": 41.0, "trust_score": 51.0}},
            # Nhóm khủng hoảng nhiều phàn nàn
            {"_id": "app_bad_1", "scorecard": {"total_reviews": 5000, "valid_reviews": 4100, "noise_reviews": 200, "avg_rating": 2.1, "pos_pct": 18.0, "neg_pct": 72.0, "rating_sentiment_gap": 12.0, "trust_score": 28.0}},
            {"_id": "app_bad_2", "scorecard": {"total_reviews": 4200, "valid_reviews": 3600, "noise_reviews": 180, "avg_rating": 2.3, "pos_pct": 20.0, "neg_pct": 68.0, "rating_sentiment_gap": 10.0, "trust_score": 31.0}},
        ]

        res = compute_app_persona_clusters(entities, n_clusters=4, min_valid_reviews=50)
        self.assertEqual(res["eligible_apps"], 8)
        self.assertEqual(res["insufficient_apps"], 2)
        self.assertEqual(res["assignments"]["app_zero"]["cluster_code"], "insufficient_data")
        self.assertEqual(res["assignments"]["app_tiny"]["cluster_code"], "insufficient_data")
        self.assertEqual(res["assignments"]["app_bad_1"]["cluster_code"], "high_complaint_risk")
        self.assertEqual(res["assignments"]["app_mega_800k"]["confidence"], "high")
        self.assertTrue(len(res["clusters"]) >= 4)

    def test_anomaly_detection_ignores_low_volume_and_catches_real_spike(self):
        # 1. App ít review: 0-2 neg/ngày, đột nhiên 4 neg -> KHÔNG được báo giả
        low_rows = [
            {"source_domain": "google_play", "entity_key": "small_app", "date": f"2026-11-{d:02d}", "neg_count": 1, "valid_count": 5, "review_count": 5}
            for d in range(1, 16)
        ]
        low_rows.append(
            {"source_domain": "google_play", "entity_key": "small_app", "date": "2026-11-16", "neg_count": 4, "valid_count": 6, "review_count": 6}
        )
        self.assertEqual(detect_anomalies_for_series(low_rows, zscore_threshold=3.0, min_neg_count=15), [])

        # 2. App lưu lượng lớn: nền ~8-10 neg/ngày, ngày 16 vọt lên 65 neg -> PHẢI bắt được
        big_rows = [
            {"source_domain": "google_play", "entity_key": "big_app", "date": f"2026-11-{d:02d}", "neg_count": 8 + (d % 3), "valid_count": 50, "review_count": 60}
            for d in range(1, 16)
        ]
        big_rows.append(
            {"source_domain": "google_play", "entity_key": "big_app", "date": "2026-11-16", "neg_count": 65, "valid_count": 90, "review_count": 100}
        )
        anomalies = detect_anomalies_for_series(big_rows, zscore_threshold=3.0, min_neg_count=15)
        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0]["date"], "2026-11-16")
        self.assertGreaterEqual(anomalies[0]["z_score"], 3.0)
        self.assertEqual(anomalies[0]["reason"], "negative_spike")

    def test_ngram_extraction_and_pros_cons_separation(self):
        ngrams = extract_ngrams_from_text("giao diện mượt mà và quảng cáo nhiều 123")
        self.assertIn("giao diện", ngrams)
        self.assertIn("quảng cáo", ngrams)

        reviews = []
        # App đủ review (>= 30)
        for _ in range(20):
            reviews.append({"entity_key": "app_ok", "sentiment_label": "Positive", "cleaned_text": "giao diện mượt chuyển tiền nhanh tiện lợi"})
        for _ in range(20):
            reviews.append({"entity_key": "app_ok", "sentiment_label": "Negative", "cleaned_text": "quảng cáo nhiều hay bị văng lỗi đăng nhập"})
        # App ít review (< 30) -> trả rỗng
        for _ in range(5):
            reviews.append({"entity_key": "app_small", "sentiment_label": "Positive", "cleaned_text": "giao diện mượt"})

        res = compute_app_pros_cons_phrases(reviews, min_reviews_per_app=30, min_doc_freq=3, top_k=5)
        self.assertEqual(res["app_small"]["top_pos_phrases"], [])
        self.assertEqual(res["app_small"]["top_neg_phrases"], [])

        pos_phrases = [p["phrase"] for p in res["app_ok"]["top_pos_phrases"]]
        neg_phrases = [p["phrase"] for p in res["app_ok"]["top_neg_phrases"]]
        self.assertTrue(any("giao diện" in p or "chuyển tiền" in p for p in pos_phrases))
        self.assertTrue(any("quảng cáo" in p or "lỗi đăng nhập" in p for p in neg_phrases))


if __name__ == "__main__":
    unittest.main()
