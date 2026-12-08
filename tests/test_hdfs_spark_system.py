"""Kiểm thử tích hợp cho kiến trúc HDFS/Parquet + PySpark Batch/Incremental NLP + Adaptive Streaming + Query Service."""
from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd

from config.settings import Settings
from src.ingestion.hdfs_uploader import inspect_parquet_file, normalize_parquet_to_unified
from src.ingestion.platform_crawler import normalize_event
from src.processing.spark_batch_job import run_batch_pipeline
from src.processing.spark_session import create_spark_session
from src.serving.query_service import (
    get_app_daily_timeline,
    get_app_detail,
    get_system_overview,
    query_app_reviews,
    search_apps,
)
from src.streaming.periodic_producer import get_due_entities


class InMemoryCursor:
    def __init__(self, docs: List[Dict[str, Any]]):
        self._docs = list(docs)

    def sort(self, key_or_list, direction=None):
        if isinstance(key_or_list, list):
            for field, dir_val in reversed(key_or_list):
                self._sort_single(field, dir_val)
        else:
            self._sort_single(key_or_list, direction or 1)
        return self

    def _sort_single(self, field: str, dir_val: int):
        def _extract(doc):
            cur = doc
            for part in field.split("."):
                cur = cur.get(part) if isinstance(cur, dict) else None
            return (cur is None, cur)

        rev = dir_val == -1
        self._docs.sort(key=lambda d: _extract(d)[1] if _extract(d)[1] is not None else -1e18, reverse=rev)

    def limit(self, n: int):
        self._docs = self._docs[: int(n)]
        return self

    def __iter__(self):
        return iter(self._docs)


class InMemoryCollection:
    def __init__(self):
        self.docs: List[Dict[str, Any]] = []

    def _matches(self, doc: Dict[str, Any], flt: Dict[str, Any]) -> bool:
        if not flt:
            return True
        for k, v in flt.items():
            if k == "$or":
                if not any(self._matches(doc, sub) for sub in v):
                    return False
                continue
            # Hỗ trợ truy cập trường lồng nhau (bao gồm cả list of dicts như aspects.aspect)
            parts = k.split(".")
            cur: Any = doc
            matched_list = False
            for idx, p in enumerate(parts):
                if isinstance(cur, dict):
                    cur = cur.get(p)
                elif isinstance(cur, list):
                    rem = ".".join(parts[idx:])
                    matched_list = any(self._matches(el, {rem: v}) for el in cur if isinstance(el, dict))
                    break
                else:
                    cur = None
                    break
            if matched_list:
                continue
            if isinstance(v, dict):
                if "$exists" in v and ((cur is not None) != bool(v["$exists"])):
                    return False
                if "$ne" in v and cur == v["$ne"]:
                    return False
                if "$gte" in v and (cur is None or cur < v["$gte"]):
                    return False
                if "$in" in v and cur not in v["$in"]:
                    return False
                if "$regex" in v:
                    import re

                    flags = re.IGNORECASE if "i" in v.get("$options", "") else 0
                    if not cur or not re.search(v["$regex"], str(cur), flags):
                        return False
            else:
                if cur != v:
                    return False
        return True

    def find(self, flt: Dict[str, Any] | None = None, proj: Dict[str, Any] | None = None):
        matched = [dict(d) for d in self.docs if self._matches(d, flt or {})]
        return InMemoryCursor(matched)

    def find_one(self, flt: Dict[str, Any] | None = None, sort=None):
        cur = self.find(flt)
        if sort:
            cur.sort(sort)
        items = list(cur)
        return items[0] if items else None

    def update_one(self, flt: Dict[str, Any], update: Dict[str, Any], upsert: bool = False):
        for d in self.docs:
            if self._matches(d, flt):
                self._apply_update(d, update, is_insert=False)
                return True
        if upsert:
            new_doc = dict(flt)
            self._apply_update(new_doc, update, is_insert=True)
            self.docs.append(new_doc)
            return True
        return False

    def _apply_update(self, target: Dict[str, Any], update: Dict[str, Any], is_insert: bool):
        if is_insert and "$setOnInsert" in update:
            for k, v in update["$setOnInsert"].items():
                self._set_dotted(target, k, v)
        if "$set" in update:
            for k, v in update["$set"].items():
                self._set_dotted(target, k, v)

    @staticmethod
    def _set_dotted(target: Dict[str, Any], dotted_key: str, val: Any):
        parts = dotted_key.split(".")
        cur = target
        for p in parts[:-1]:
            if p not in cur or not isinstance(cur[p], dict):
                cur[p] = {}
            cur = cur[p]
        cur[parts[-1]] = val

    def bulk_write(self, ops, ordered: bool = False):
        upserted = 0
        modified = 0
        for op in ops:
            existed = self.find_one(op._filter) is not None
            self.update_one(op._filter, op._doc, upsert=op._upsert)
            if existed:
                modified += 1
            else:
                upserted += 1

        class _Res:
            upserted_count = upserted
            modified_count = modified

        return _Res()


class InMemoryDB:
    def __init__(self):
        self.entities = InMemoryCollection()
        self.reviews = InMemoryCollection()
        self.daily_metrics = InMemoryCollection()
        self.pipeline_runs = InMemoryCollection()


class TestHdfsSparkSystem(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.settings = Settings(
            kafka_bootstrap_servers="localhost:9092",
            kafka_topic="raw_reviews",
            mongo_uri="mongodb://localhost:27017",
            mongo_database="sentiment_test",
            raw_data_dir=Path("data/raw"),
            log_level="WARN",
            spark_master="local[2]",
            spark_driver_memory="2g",
            spark_shuffle_partitions=2,
            stream_high_volume_threshold=100000,
            stream_mid_volume_threshold=10000,
            stream_high_interval_minutes=10,
            stream_mid_interval_minutes=30,
            stream_low_interval_minutes=120,
        )
        cls.spark = create_spark_session(
            "Nhom12-UnitTest-Spark",
            settings=cls.settings,
            use_hdfs_default_fs=False,
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_adaptive_streaming_interval_tiers(self):
        self.assertEqual(self.settings.compute_adaptive_interval_minutes(250000), 10)
        self.assertEqual(self.settings.compute_adaptive_interval_minutes(100000), 10)
        self.assertEqual(self.settings.compute_adaptive_interval_minutes(35000), 30)
        self.assertEqual(self.settings.compute_adaptive_interval_minutes(950), 120)

    def test_velocity_and_recency_adaptive_schedule_and_multiplatform_quota(self):
        from src.streaming.periodic_producer import _build_crawler_job

        now = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)
        # 1. App siêu hot: 15.000 review trong 30 ngày gần nhất (~500 BL/ngày) -> ép về min 10 phút
        hot = self.settings.compute_velocity_adaptive_schedule(
            total_reviews=200000,
            recent_30d_reviews=15000,
            first_review_time="2024-01-01T00:00:00Z",
            last_review_time="2026-12-07T11:00:00Z",
            now_utc=now,
        )
        self.assertLessEqual(hot["interval_minutes"], 15)
        self.assertEqual(hot["tier"], "hot_realtime")

        # 2. App Store / Tiki ít comment & im ắng 45 ngày -> tự động ngủ đông dài ngày (dormant)
        cold = self.settings.compute_velocity_adaptive_schedule(
            total_reviews=60,
            recent_30d_reviews=0,
            first_review_time="2025-01-01T00:00:00Z",
            last_review_time="2026-10-20T00:00:00Z",
            now_utc=now,
        )
        self.assertEqual(cold["tier"], "dormant")
        self.assertGreaterEqual(cold["interval_minutes"], 1440)

        # 3. Backoff: quét liên tiếp ra 0 bình luận mới -> giãn 1.5x nhưng không vượt quá 7 ngày (10080p)
        mid0 = self.settings.compute_velocity_adaptive_schedule(
            total_reviews=5000,
            recent_30d_reviews=300,
            first_review_time="2025-01-01T00:00:00Z",
            last_review_time="2026-12-06T00:00:00Z",
            consecutive_empty_polls=0,
            now_utc=now,
        )
        mid2 = self.settings.compute_velocity_adaptive_schedule(
            total_reviews=5000,
            recent_30d_reviews=300,
            first_review_time="2025-01-01T00:00:00Z",
            last_review_time="2026-12-06T00:00:00Z",
            consecutive_empty_polls=2,
            now_utc=now,
        )
        self.assertGreater(mid2["interval_minutes"], mid0["interval_minutes"])
        self.assertLessEqual(mid2["interval_minutes"], 10080)

        # 4. Kiểm tra dựng job cho cả App Store & Tiki + quota per platform
        as_job = _build_crawler_job({"source_domain": "app_store", "country": "vn", "item_id": "284882215"})
        self.assertEqual(as_job["source"], "app_store")
        self.assertEqual(as_job["app_id"], "284882215")
        self.assertEqual(as_job["page_size"], 50)

        tk_job = _build_crawler_job({"source_domain": "tiki", "country": "vn", "item_id": "52789367:spid:52789368"})
        self.assertEqual(tk_job["source"], "tiki")
        self.assertEqual(tk_job["product_id"], 52789367)
        self.assertEqual(tk_job["spid"], 52789368)

        mem_db = InMemoryDB()
        for i in range(5):
            mem_db.entities.docs.append(
                {
                    "_id": f"as_{i}",
                    "source_domain": "app_store",
                    "country": "vn",
                    "item_id": str(1000 + i),
                    "scorecard": {"total_reviews": 50 + i * 10, "recent_30d_reviews": i},
                }
            )
            mem_db.entities.docs.append(
                {
                    "_id": f"tk_{i}",
                    "source_domain": "tiki",
                    "country": "vn",
                    "item_id": str(2000 + i),
                    "scorecard": {"total_reviews": 30 + i * 10, "recent_30d_reviews": i},
                }
            )
        due = get_due_entities(settings=self.settings, max_per_platform=2, db=mem_db)
        self.assertEqual(len(due), 4)
        self.assertEqual(sum(1 for d in due if d["source_domain"] == "app_store"), 2)
        self.assertEqual(sum(1 for d in due if d["source_domain"] == "tiki"), 2)

    def test_external_parquet_normalization_fills_missing_columns(self):
        with tempfile.TemporaryDirectory() as td:
            raw_p = Path(td) / "external_reviews.parquet"
            pd.DataFrame(
                [
                    {"item_id": "com.demo.app", "item_name": "Demo App", "rating": 5, "review_text": "Ứng dụng rất tốt!"},
                    {"item_id": "com.demo.app", "item_name": "Demo App", "rating": 1, "review_text": "App hay bị lỗi văng ra ngoài"},
                ]
            ).to_parquet(raw_p, index=False)

            info = inspect_parquet_file(raw_p)
            self.assertEqual(info["row_count"], 2)
            self.assertFalse(info["is_exact_unified_schema"])

            norm_p = normalize_parquet_to_unified(raw_p)
            norm_info = inspect_parquet_file(norm_p)
            self.assertTrue(norm_info["is_exact_unified_schema"])

    def test_end_to_end_spark_batch_and_incremental_nlp_and_query_service(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            bronze_dir = base / "bronze"
            silver_dir = base / "silver"
            gold_dir = base / "gold"
            bronze_dir.mkdir()

            rows_batch1 = [
                normalize_event(
                    {
                        "source_domain": "google_play",
                        "country": "vn",
                        "language": "vi",
                        "item_id": "us.nobarriers.elsa",
                        "app": {"title": "ELSA Speak", "genre": "Education", "developer": "ELSA Corp"},
                        "review": {
                            "reviewId": "r1",
                            "userName": "Lan",
                            "score": 5,
                            "at": "2026-12-01T09:00:00Z",
                            "thumbsUpCount": 12,
                            "content": "Ứng dụng giao diện đẹp, học phát âm tiếng Anh rất chuẩn và mượt mà!",
                        },
                    }
                ),
                normalize_event(
                    {
                        "source_domain": "google_play",
                        "country": "vn",
                        "language": "vi",
                        "item_id": "us.nobarriers.elsa",
                        "app": {"title": "ELSA Speak", "genre": "Education", "developer": "ELSA Corp"},
                        "review": {
                            "reviewId": "r2",
                            "userName": "Minh",
                            "score": 1,
                            "at": "2026-12-02T10:00:00Z",
                            "thumbsUpCount": 8,
                            "content": "Bản cập nhật mới lỗi đăng nhập liên tục, ứng dụng bị văng và lag quá tệ!",
                        },
                    }
                ),
                normalize_event(
                    {
                        "source_domain": "google_play",
                        "country": "vn",
                        "language": "vi",
                        "item_id": "us.nobarriers.elsa",
                        "app": {"title": "ELSA Speak", "genre": "Education", "developer": "ELSA Corp"},
                        "review": {
                            "reviewId": "r3",
                            "userName": "EmptyUser",
                            "score": 5,
                            "at": "2026-12-02T11:00:00Z",
                            "thumbsUpCount": 0,
                            "content": "",
                        },
                    }
                ),
            ]
            pd.DataFrame(rows_batch1).to_parquet(bronze_dir / "part1.parquet", index=False)

            mem_db = InMemoryDB()

            # Đợt 1: Xử lý 3 dòng đầu tiên
            res1 = run_batch_pipeline(
                bronze_uri=str(bronze_dir),
                silver_uri=str(silver_dir),
                gold_uri=str(gold_dir),
                settings=self.settings,
                spark=self.spark,
                db=mem_db,
            )
            self.assertEqual(res1["new_rows_processed_by_nlp"], 3)
            self.assertEqual(res1["total_silver_rows"], 3)

            # Đợt 2: Nạp thêm 1 file Parquet ngoài luồng (chứa 1 dòng trùng r1 + 1 dòng mới của App mới)
            rows_batch2 = [
                rows_batch1[0],  # Trùng r1 -> Incremental phải bỏ qua!
                normalize_event(
                    {
                        "source_domain": "google_play",
                        "country": "vn",
                        "language": "vi",
                        "item_id": "org.videolan.vlc",
                        "app": {"title": "VLC for Android", "genre": "Video Players", "developer": "Videolabs"},
                        "review": {
                            "reviewId": "vlc_1",
                            "userName": "Hùng",
                            "score": 5,
                            "at": "2026-12-03T15:00:00Z",
                            "thumbsUpCount": 5,
                            "content": "Trình xem video miễn phí rất mượt, không có quảng cáo, chất lượng tuyệt vời.",
                        },
                    }
                ),
            ]
            pd.DataFrame(rows_batch2).to_parquet(bronze_dir / "external_teammate.parquet", index=False)

            res2 = run_batch_pipeline(
                bronze_uri=str(bronze_dir),
                silver_uri=str(silver_dir),
                gold_uri=str(gold_dir),
                settings=self.settings,
                spark=self.spark,
                db=mem_db,
            )
            self.assertEqual(res2["mode"], "incremental")
            self.assertEqual(res2["new_rows_processed_by_nlp"], 1)
            self.assertEqual(res2["total_silver_rows"], 4)

            # Kiểm tra Query Service phục vụ Web UI
            overview = get_system_overview(db=mem_db)
            self.assertEqual(overview["total_apps"], 2)
            self.assertEqual(overview["total_reviews"], 4)
            self.assertEqual(overview["valid_reviews"], 3)

            elsa_hits = search_apps(query="ELSA", db=mem_db)
            self.assertEqual(len(elsa_hits), 1)
            elsa_key = elsa_hits[0]["_id"]

            detail = get_app_detail(elsa_key, db=mem_db)
            self.assertIsNotNone(detail)
            self.assertEqual(detail["scorecard"]["pos_count"], 1)
            self.assertEqual(detail["scorecard"]["neg_count"], 1)
            self.assertEqual(detail["scorecard"]["empty_reviews"], 1)
            self.assertTrue(len(detail["aspects"]) >= 1)

            timeline = get_app_daily_timeline(elsa_key, db=mem_db)
            self.assertEqual(len(timeline), 2)

            neg_revs = query_app_reviews(elsa_key, sentiment_label="Negative", db=mem_db)
            self.assertEqual(len(neg_revs), 1)
            self.assertIn("lag", neg_revs[0]["raw_text"])

            # Kiểm tra Adaptive Streaming tự động phát hiện cả 2 App chưa từng quét (due ngay)
            due = get_due_entities(settings=self.settings, db=mem_db)
            self.assertEqual(len(due), 2)

            # Giả lập 1 App vừa quét xong và next_poll_at ở tương lai -> không còn nằm trong due
            future = datetime.now(timezone.utc) + timedelta(minutes=60)
            mem_db.entities.update_one(
                {"_id": elsa_key},
                {"$set": {"streaming.next_poll_at": future}},
            )
            due_after = get_due_entities(settings=self.settings, db=mem_db)
            self.assertEqual(len(due_after), 1)
            self.assertEqual(due_after[0]["item_id"], "org.videolan.vlc")


if __name__ == "__main__":
    unittest.main()
