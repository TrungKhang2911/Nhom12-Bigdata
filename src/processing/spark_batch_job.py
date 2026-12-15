"""Pipeline PySpark Batch & Incremental ETL: HDFS Bronze -> NLP SVM Phân tán -> HDFS Silver/Gold -> MongoDB.

Đặc điểm nổi bật:
- Đọc trực tiếp tất cả file Parquet từ tầng HDFS Bronze (`/nhom12/bronze/reviews/`) hoặc thư mục local (`--local-input`).
- Chế độ Incremental mặc định (`--incremental`): Dùng `LEFT ANTI JOIN` theo `record_id` với tầng Silver đã có,
  chỉ chạy mô hình NLP SVM trên những bình luận MỚI nạp vào (không phải xử lý lại hàng triệu dòng cũ!).
- Tính toán phân tán 3 bảng Gold trên HDFS (`app_scorecards`, `app_aspect_metrics`, `daily_metrics`).
- Đồng bộ kết quả sang MongoDB Local (`entities`, `daily_metrics`, `reviews`, `pipeline_runs`) phục vụ Web UI.
"""
from __future__ import annotations

import argparse
import ctypes
import json
import os
import socket
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType
from pyspark.sql.window import Window

from config.settings import Settings, load_settings
from src.ingestion.platform_crawler import UNIFIED_COLUMNS
from src.processing.data_cleaner import clean_bronze_dataframe
from src.processing.nlp_pipeline import apply_spark_nlp_pipeline
from src.processing.spark_session import create_spark_session
from src.serving.mongo_client import (
    bulk_upsert_silver_reviews,
    finish_pipeline_run,
    get_bronze_file_manifest,
    record_bronze_file_processed,
    start_pipeline_run,
    upsert_daily_metrics,
    upsert_entity_scorecards,
)

ASPECT_ARRAY_SCHEMA = ArrayType(
    StructType(
        [
            StructField("aspect", StringType(), True),
            StructField("sentiment", StringType(), True),
        ]
    )
)

BATCH_LOCK_FILE = Path(".batch_running.lock")
DISTRIBUTED_LOCK_ID = "hdfs_silver_write_lock"
DISTRIBUTED_LOCK_TTL_SECONDS = 7200  # 2 giờ tự hết hạn nếu máy giữ khóa bị sập nguồn


def _is_pid_alive(pid: int) -> bool:
    """Kiểm tra tiến trình PID có còn đang chạy không (hỗ trợ chuẩn Windows + POSIX)."""
    if pid <= 0:
        return False
    if sys.platform == "win32":
        try:
            PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
            STILL_ACTIVE = 259
            handle = ctypes.windll.kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
            if not handle:
                return False
            try:
                exit_code = ctypes.c_ulong()
                if ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                    return int(exit_code.value) == STILL_ACTIVE
                return False
            finally:
                ctypes.windll.kernel32.CloseHandle(handle)
        except Exception:
            return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def acquire_batch_lock(run_id: str, lock_path: Path = BATCH_LOCK_FILE, db=None, use_mongo: bool = True) -> None:
    """Tạo khóa phân tán (MongoDB `system_locks` + fallback file local) báo hiệu Batch đang ghi HDFS."""
    host = socket.gethostname()
    pid = os.getpid()
    now = datetime.now(timezone.utc)
    if use_mongo:
        try:
            from src.serving.mongo_client import _get_db

            eff_db = db if db is not None else _get_db()
            eff_db.system_locks.update_one(
                {"_id": DISTRIBUTED_LOCK_ID},
                {
                    "$set": {
                        "owner_host": host,
                        "owner_pid": pid,
                        "run_id": run_id,
                        "acquired_at": now,
                        "expires_at": now + timedelta(seconds=DISTRIBUTED_LOCK_TTL_SECONDS),
                    }
                },
                upsert=True,
            )
        except Exception:
            pass
    try:
        payload = {
            "host": host,
            "pid": pid,
            "run_id": run_id,
            "started_at": now.isoformat(),
        }
        lock_path.write_text(json.dumps(payload), encoding="utf-8")
    except Exception:
        pass


def release_batch_lock(lock_path: Path = BATCH_LOCK_FILE, db=None, use_mongo: bool = True) -> None:
    """Gỡ bỏ khóa phân tán trên MongoDB và file local sau khi Batch hoàn tất hoặc dừng."""
    host = socket.gethostname()
    pid = os.getpid()
    if use_mongo:
        try:
            from src.serving.mongo_client import _get_db

            eff_db = db if db is not None else _get_db()
            eff_db.system_locks.delete_one(
                {"_id": DISTRIBUTED_LOCK_ID, "owner_host": host, "owner_pid": pid}
            )
        except Exception:
            pass
    try:
        if lock_path.exists():
            data = json.loads(lock_path.read_text(encoding="utf-8"))
            if int(data.get("pid", -1)) == pid:
                lock_path.unlink(missing_ok=True)
    except Exception:
        try:
            lock_path.unlink(missing_ok=True)
        except Exception:
            pass


def is_batch_lock_active(lock_path: Path = BATCH_LOCK_FILE, db=None, use_mongo: bool = True) -> bool:
    """Kiểm tra khóa phân tán (đa máy qua MongoDB `system_locks` + cục bộ qua `.batch_running.lock`)."""
    host = socket.gethostname()
    pid = os.getpid()
    if use_mongo:
        try:
            from src.serving.mongo_client import _get_db

            eff_db = db if db is not None else _get_db()
            doc = eff_db.system_locks.find_one({"_id": DISTRIBUTED_LOCK_ID})
            if doc:
                exp = doc.get("expires_at")
                now_naive = datetime.now(timezone.utc).replace(tzinfo=None)
                if exp is not None:
                    exp_cmp = exp.replace(tzinfo=None) if getattr(exp, "tzinfo", None) else exp
                    if exp_cmp < now_naive:
                        eff_db.system_locks.delete_one({"_id": DISTRIBUTED_LOCK_ID})
                    else:
                        owner_host = str(doc.get("owner_host") or "")
                        owner_pid = int(doc.get("owner_pid") or 0)
                        if owner_host == host:
                            if owner_pid == pid:
                                return False
                            if _is_pid_alive(owner_pid):
                                return True
                            eff_db.system_locks.delete_one({"_id": DISTRIBUTED_LOCK_ID})
                        else:
                            # Khóa thuộc 1 máy khác trong cụm Tailscale và chưa hết hạn TTL
                            return True
        except Exception:
            pass

    if not lock_path.exists():
        return False
    try:
        data = json.loads(lock_path.read_text(encoding="utf-8"))
        file_pid = int(data.get("pid", 0))
        if file_pid == pid:
            return False
        if _is_pid_alive(file_pid):
            return True
        lock_path.unlink(missing_ok=True)
        return False
    except Exception:
        return False


def wait_for_batch_lock(
    lock_path: Path = BATCH_LOCK_FILE,
    poll_seconds: float = 5.0,
    max_wait_seconds: float = 3600.0,
    db=None,
    use_mongo: bool = True,
) -> None:
    """Chờ Batch (trên cùng máy hoặc máy khác trong cụm) ghi xong HDFS trước khi Streaming append."""
    waited = 0.0
    announced = False
    while is_batch_lock_active(lock_path, db=db, use_mongo=use_mongo) and waited < max_wait_seconds:
        if not announced:
            print("[Spark Streaming] Phát hiện PySpark Batch đang giữ khóa ghi HDFS -> tạm chờ để tránh xung đột _temporary/...")
            announced = True
        time.sleep(poll_seconds)
        waited += poll_seconds


def _spark_path_exists(spark: SparkSession, uri: str) -> bool:
    """Kiểm tra đường dẫn HDFS hoặc Local có tồn tại và có dữ liệu Parquet hay không."""
    try:
        jvm = spark._jvm
        jsc = spark._jsc
        path = jvm.org.apache.hadoop.fs.Path(uri)
        fs = path.getFileSystem(jsc.hadoopConfiguration())
        if not fs.exists(path):
            return False
        statuses = fs.listStatus(path)
        return len(statuses) > 0
    except Exception:
        return False


def _align_bronze_schema(df: DataFrame) -> DataFrame:
    """Ép tất cả các cột về đúng kiểu Unified chuẩn trước khi union nhiều file Parquet khác nguồn."""
    exprs = []
    existing = set(df.columns)
    for col_name in UNIFIED_COLUMNS:
        if col_name not in existing:
            target_type = "double" if col_name == "rating" else ("bigint" if col_name == "helpful_votes" else "string")
            exprs.append(F.lit(None).cast(target_type).alias(col_name))
        elif col_name == "rating":
            exprs.append(F.col(col_name).cast("double").alias(col_name))
        elif col_name == "helpful_votes":
            exprs.append(F.col(col_name).cast("double").cast("bigint").alias(col_name))
        else:
            exprs.append(F.col(col_name).cast("string").alias(col_name))
    return df.select(*exprs)


def _read_bronze_safely(spark: SparkSession, uri: str) -> DataFrame:
    """Đọc Parquet từ HDFS/Local an toàn khi các file khác nhau về kiểu cột (vd: language=null/int vs string, helpful_votes=double vs int64).

    Mỗi file batch riêng lẻ được đọc và ép kiểu về Unified Schema trước khi unionByName,
    tránh lỗi Spark ParquetVectorUpdaterFactory: Expected int, Found BINARY.
    """
    try:
        jvm = spark._jvm
        jsc = spark._jsc
        path = jvm.org.apache.hadoop.fs.Path(uri)
        fs = path.getFileSystem(jsc.hadoopConfiguration())
        if not fs.exists(path):
            return spark.read.parquet(uri)
        status = fs.getFileStatus(path)
        if not status.isDirectory():
            return _align_bronze_schema(spark.read.parquet(uri))

        statuses = fs.listStatus(path)
        named_files: List[str] = []
        part_files: List[str] = []
        sub_dirs: List[str] = []
        for st in statuses:
            name = st.getPath().getName()
            if name.startswith("_") or name.startswith("."):
                continue
            full_uri = st.getPath().toString()
            if st.isDirectory():
                sub_dirs.append(full_uri)
            elif name.endswith(".parquet"):
                if name.startswith("part-"):
                    part_files.append(full_uri)
                else:
                    named_files.append(full_uri)

        dfs: List[DataFrame] = []
        for f_uri in named_files:
            dfs.append(_align_bronze_schema(spark.read.parquet(f_uri)))
        if part_files:
            dfs.append(_align_bronze_schema(spark.read.parquet(*part_files)))
        for d_uri in sub_dirs:
            dfs.append(_align_bronze_schema(spark.read.parquet(d_uri)))

        if not dfs:
            return spark.read.parquet(uri)

        combined = dfs[0]
        for nxt in dfs[1:]:
            combined = combined.unionByName(nxt)
        return combined
    except Exception:
        return spark.read.parquet(uri)


def compute_gold_tables(silver_df: DataFrame) -> Dict[str, DataFrame]:
    """Từ toàn bộ DataFrame tầng Silver, tổng hợp 3 bảng Gold bằng Spark SQL."""
    is_valid = F.col("quality_status") == F.lit("VALID_TEXT")
    is_empty = F.col("quality_status") == F.lit("EMPTY_COMMENT")
    is_emoji = F.col("quality_status") == F.lit("EMOJI_ONLY")
    is_spam = F.col("quality_status").isin("FILTERED_SPAM", "FILTERED_KEYBOARD_MASH", "FILTERED_IRRELEVANT")
    is_off_topic = F.col("quality_status") == F.lit("FILTERED_OFF_TOPIC")
    cutoff_30d = F.date_format(F.date_sub(F.current_date(), 30), "yyyy-MM-dd")
    is_recent_30d = (F.col("review_date") != F.lit("unknown")) & (F.col("review_date") >= cutoff_30d)

    # 1. Bảng điểm tổng hợp từng App (app_scorecards)
    scorecards_df = (
        silver_df.groupBy("entity_key", "source_domain", "domain_type", "country", "item_id")
        .agg(
            F.first("item_name", ignorenulls=True).alias("item_name"),
            F.first("category", ignorenulls=True).alias("category"),
            F.first("brand_or_developer", ignorenulls=True).alias("brand_or_developer"),
            F.count("*").alias("total_reviews"),
            F.sum(F.when(is_recent_30d, 1).otherwise(0)).alias("recent_30d_reviews"),
            F.sum(F.when(is_valid, 1).otherwise(0)).alias("valid_reviews"),
            F.sum(F.when(~is_valid, 1).otherwise(0)).alias("noise_reviews"),
            F.sum(F.when(is_empty, 1).otherwise(0)).alias("empty_reviews"),
            F.sum(F.when(is_emoji, 1).otherwise(0)).alias("emoji_reviews"),
            F.sum(F.when(is_spam, 1).otherwise(0)).alias("spam_reviews"),
            F.sum(F.when(is_off_topic, 1).otherwise(0)).alias("off_topic_reviews"),
            F.avg("rating").alias("avg_rating"),
            F.avg(F.when(is_valid, F.col("sentiment_score"))).alias("avg_sentiment_score"),
            F.sum(F.when(is_valid & (F.col("sentiment_label") == "Positive"), 1).otherwise(0)).alias("pos_count"),
            F.sum(F.when(is_valid & (F.col("sentiment_label") == "Neutral"), 1).otherwise(0)).alias("neu_count"),
            F.sum(F.when(is_valid & (F.col("sentiment_label") == "Negative"), 1).otherwise(0)).alias("neg_count"),
            F.min("review_time").alias("first_review_time"),
            F.max("review_time").alias("last_review_time"),
        )
        .withColumn("valid_denom", F.greatest(F.col("valid_reviews"), F.lit(1)))
        .withColumn("pos_pct", F.round(F.col("pos_count") * 100.0 / F.col("valid_denom"), 2))
        .withColumn("neu_pct", F.round(F.col("neu_count") * 100.0 / F.col("valid_denom"), 2))
        .withColumn("neg_pct", F.round(F.col("neg_count") * 100.0 / F.col("valid_denom"), 2))
        .withColumn(
            "star_norm_100",
            F.when(F.col("avg_rating").isNotNull(), ((F.col("avg_rating") - 1.0) / 4.0) * 100.0).otherwise(50.0),
        )
        .withColumn("nlp_satisfaction_100", F.col("pos_pct") + 0.5 * F.col("neu_pct"))
        .withColumn("rating_sentiment_gap", F.round(F.col("star_norm_100") - F.col("nlp_satisfaction_100"), 2))
        .withColumn(
            "valid_ratio",
            F.col("valid_reviews").cast("double") / F.greatest(F.col("total_reviews"), F.lit(1)),
        )
        .withColumn(
            "trust_score",
            F.round(
                F.greatest(
                    F.lit(0.0),
                    F.least(
                        F.lit(100.0),
                        0.60 * F.col("nlp_satisfaction_100")
                        + 0.25 * F.col("star_norm_100")
                        + 15.0 * F.col("valid_ratio")
                        - 0.15 * F.abs(F.col("rating_sentiment_gap")),
                    ),
                ),
                1,
            ),
        )
        .drop("valid_denom", "star_norm_100", "nlp_satisfaction_100", "valid_ratio")
    )

    # 2. Bảng phân tích 8 khía cạnh từng App (app_aspect_metrics)
    exploded_aspects = (
        silver_df.filter(is_valid & F.col("aspects").isNotNull())
        .withColumn("aspect_items", F.from_json(F.col("aspects"), ASPECT_ARRAY_SCHEMA))
        .withColumn("asp", F.explode_outer("aspect_items"))
        .filter(F.col("asp.aspect").isNotNull() & (F.col("asp.aspect") != "chung"))
    )
    aspect_metrics_df = (
        exploded_aspects.groupBy("entity_key", "source_domain", "item_id", F.col("asp.aspect").alias("aspect"))
        .agg(
            F.count("*").alias("mention_count"),
            F.sum(F.when(F.col("asp.sentiment") == "positive", 1).otherwise(0)).alias("pos_count"),
            F.sum(F.when(F.col("asp.sentiment") == "neutral", 1).otherwise(0)).alias("neu_count"),
            F.sum(F.when(F.col("asp.sentiment") == "negative", 1).otherwise(0)).alias("neg_count"),
        )
        .withColumn("pos_pct", F.round(F.col("pos_count") * 100.0 / F.greatest(F.col("mention_count"), F.lit(1)), 2))
        .withColumn("neg_pct", F.round(F.col("neg_count") * 100.0 / F.greatest(F.col("mention_count"), F.lit(1)), 2))
    )

    # 3. Bảng chuỗi thời gian theo ngày (daily_metrics)
    daily_metrics_df = (
        silver_df.filter(F.col("review_date").isNotNull() & (F.col("review_date") != "unknown"))
        .groupBy("source_domain", "entity_key", "item_id", F.col("review_date").alias("date"))
        .agg(
            F.count("*").alias("review_count"),
            F.sum(F.when(is_valid, 1).otherwise(0)).alias("valid_count"),
            F.round(F.avg("rating"), 2).alias("avg_rating"),
            F.round(F.avg(F.when(is_valid, F.col("sentiment_score"))), 4).alias("avg_sentiment_score"),
            F.sum(F.when(is_valid & (F.col("sentiment_label") == "Positive"), 1).otherwise(0)).alias("pos_count"),
            F.sum(F.when(is_valid & (F.col("sentiment_label") == "Neutral"), 1).otherwise(0)).alias("neu_count"),
            F.sum(F.when(is_valid & (F.col("sentiment_label") == "Negative"), 1).otherwise(0)).alias("neg_count"),
        )
    )

    return {
        "app_scorecards": scorecards_df,
        "app_aspect_metrics": aspect_metrics_df,
        "daily_metrics": daily_metrics_df,
    }


def sync_spark_outputs_to_mongo(
    *,
    gold_tables: Dict[str, DataFrame],
    new_silver_df: Optional[DataFrame],
    run_id: str,
    settings: Settings,
    max_reviews_per_app: Optional[int] = None,
    db=None,
) -> Dict[str, Any]:
    """Đẩy các bảng Gold và các bình luận có nội dung ở tầng Silver vào MongoDB Serving Layer."""
    scorecard_rows = [r.asDict(recursive=True) for r in gold_tables["app_scorecards"].collect()]
    aspect_rows = [r.asDict(recursive=True) for r in gold_tables["app_aspect_metrics"].collect()]

    aspect_map: Dict[str, List[Dict[str, Any]]] = {}
    for row in aspect_rows:
        ek = row["entity_key"]
        aspect_map.setdefault(ek, []).append(
            {
                "aspect": row["aspect"],
                "mention_count": int(row["mention_count"] or 0),
                "pos_count": int(row["pos_count"] or 0),
                "neu_count": int(row["neu_count"] or 0),
                "neg_count": int(row["neg_count"] or 0),
                "pos_pct": float(row["pos_pct"] or 0.0),
                "neg_pct": float(row["neg_pct"] or 0.0),
            }
        )
    for ek in aspect_map:
        aspect_map[ek].sort(key=lambda x: x["mention_count"], reverse=True)

    ent_stats = upsert_entity_scorecards(scorecard_rows, aspect_map=aspect_map, settings=settings, db=db)

    # Stream `daily_metrics` theo từng lô 5,000 dòng bằng toLocalIterator() thay vì .collect() 3.45M dòng về RAM
    daily_stats = {"total": 0, "upserted": 0, "modified": 0}
    daily_buffer: List[Dict[str, Any]] = []
    for row in gold_tables["daily_metrics"].toLocalIterator():
        daily_buffer.append(row.asDict(recursive=True))
        if len(daily_buffer) >= 5000:
            part = upsert_daily_metrics(daily_buffer, batch_size=5000, db=db)
            daily_stats["total"] += part["total"]
            daily_stats["upserted"] += part["upserted"]
            daily_stats["modified"] += part["modified"]
            daily_buffer.clear()
    if daily_buffer:
        part = upsert_daily_metrics(daily_buffer, batch_size=5000, db=db)
        daily_stats["total"] += part["total"]
        daily_stats["upserted"] += part["upserted"]
        daily_stats["modified"] += part["modified"]
        daily_buffer.clear()

    rev_stats = {"processed": 0, "upserted": 0, "modified": 0}
    if new_silver_df is not None:
        # Chỉ đồng bộ các bình luận có chữ (raw_text khác rỗng) sang collection `reviews` để tra cứu trên UI;
        # toàn bộ bình luận rỗng chỉ chấm sao vẫn được giữ 100% trên HDFS Silver và thống kê đủ trong Scorecard.
        serving_df = new_silver_df.filter(
            F.col("raw_text").isNotNull() & (F.length(F.trim(F.col("raw_text"))) > 0)
        )
        eff_cap = max_reviews_per_app if max_reviews_per_app is not None else settings.serving_reviews_per_app
        if eff_cap and eff_cap > 0:
            w = Window.partitionBy("entity_key").orderBy(
                F.col("helpful_votes").desc_nulls_last(),
                F.col("review_time").desc_nulls_last(),
            )
            serving_df = serving_df.withColumn("_rk", F.row_number().over(w)).filter(F.col("_rk") <= int(eff_cap)).drop("_rk")

        selected_cols = [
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
            "user_name",
            "rating",
            "review_time",
            "review_date",
            "helpful_votes",
            "raw_text",
            "cleaned_text",
            "word_count",
            "quality_status",
            "sentiment_label",
            "sentiment_score",
            "aspects",
        ]
        batch_buffer: List[Dict[str, Any]] = []
        for row in serving_df.select(*selected_cols).toLocalIterator():
            d = row.asDict()
            raw_asp = d.get("aspects")
            if isinstance(raw_asp, str):
                try:
                    d["aspects"] = json.loads(raw_asp)
                except Exception:
                    d["aspects"] = []
            batch_buffer.append(d)
            if len(batch_buffer) >= 3000:
                part = bulk_upsert_silver_reviews(batch_buffer, batch_size=3000, run_id=run_id, db=db)
                rev_stats["processed"] += part["processed"]
                rev_stats["upserted"] += part["upserted"]
                rev_stats["modified"] += part["modified"]
                batch_buffer.clear()

        if batch_buffer:
            part = bulk_upsert_silver_reviews(batch_buffer, batch_size=3000, run_id=run_id, db=db)
            rev_stats["processed"] += part["processed"]
            rev_stats["upserted"] += part["upserted"]
            rev_stats["modified"] += part["modified"]

    return {
        "entities": ent_stats,
        "daily_metrics": daily_stats,
        "reviews": rev_stats,
    }


def run_batch_pipeline(
    *,
    bronze_uri: Optional[str] = None,
    silver_uri: Optional[str] = None,
    gold_uri: Optional[str] = None,
    full_refresh: bool = False,
    sync_mongo_only: bool = False,
    skip_mongo: bool = False,
    sample_limit: int = 0,
    max_serving_reviews_per_app: Optional[int] = None,
    source_domain_filter: Optional[str] = None,
    settings: Optional[Settings] = None,
    spark: Optional[SparkSession] = None,
    db=None,
) -> Dict[str, Any]:
    """Thực thi trọn vẹn luồng Batch / Incremental Batch từ Bronze -> NLP Silver -> Gold -> MongoDB."""
    cfg = settings or load_settings()
    t0 = time.perf_counter()
    run_id = f"batch_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"

    eff_bronze = bronze_uri or cfg.hdfs_bronze_uri
    eff_silver = silver_uri or cfg.hdfs_silver_uri
    eff_gold = (gold_uri or cfg.hdfs_gold_uri).rstrip("/")

    use_hdfs = eff_bronze.startswith("hdfs://") or eff_silver.startswith("hdfs://")
    own_spark = spark is None
    spark_sess = spark or create_spark_session(
        "Nhom12-Batch-ETL-NLP", settings=cfg, use_hdfs_default_fs=use_hdfs
    )

    if not skip_mongo:
        try:
            start_pipeline_run(
                run_id,
                stage="spark_batch_etl_nlp",
                metadata={
                    "bronze_uri": eff_bronze,
                    "silver_uri": eff_silver,
                    "full_refresh": full_refresh,
                    "sample_limit": sample_limit,
                },
                db=db,
            )
        except Exception:
            pass

    lock_acquired = False
    try:
        if not sync_mongo_only:
            acquire_batch_lock(run_id, db=db, use_mongo=not skip_mongo)
            lock_acquired = True
        delta_count = 0
        affected_entity_keys: List[str] = []
        new_silver_written = False
        silver_exists = _spark_path_exists(spark_sess, eff_silver)

        if not sync_mongo_only:
            bronze_raw = _read_bronze_safely(spark_sess, eff_bronze)
            if sample_limit and sample_limit > 0:
                bronze_raw = bronze_raw.limit(int(sample_limit))

            cleaned_bronze = clean_bronze_dataframe(bronze_raw)
            use_existing_silver = (not full_refresh) and silver_exists

            if use_existing_silver:
                existing_ids = spark_sess.read.parquet(eff_silver).select("record_id").distinct()
                delta_bronze = cleaned_bronze.join(existing_ids, on="record_id", how="left_anti")
            else:
                delta_bronze = cleaned_bronze

            # Gom count + danh sách entity_key trong 1 lần scan duy nhất TRƯỚC khi ghi Silver
            # để tránh Spark lazy re-evaluate left_anti (ra 0 dòng) sau khi đã append vào Silver.
            agg_rows = (
                delta_bronze.groupBy("entity_key")
                .agg(F.count("*").alias("cnt"))
                .collect()
            )
            delta_count = int(sum(int(r["cnt"]) for r in agg_rows))
            affected_entity_keys = [str(r["entity_key"]) for r in agg_rows if r["entity_key"]]

            if delta_count > 0:
                nlp_delta = apply_spark_nlp_pipeline(delta_bronze, model_path=cfg.nlp_model_path)
                write_mode = "overwrite" if (full_refresh or not use_existing_silver) else "append"
                (
                    nlp_delta.sortWithinPartitions("source_domain", "year_month")
                    .write.mode(write_mode)
                    .partitionBy("source_domain", "year_month")
                    .parquet(eff_silver)
                )
                new_silver_written = True

        full_silver = spark_sess.read.parquet(eff_silver)
        if sync_mongo_only and source_domain_filter:
            full_silver = full_silver.filter(F.col("source_domain") == str(source_domain_filter))
        total_silver_rows = int(full_silver.count())

        gold_tables = compute_gold_tables(full_silver)
        if not sync_mongo_only:
            for tbl_name, tbl_df in gold_tables.items():
                tbl_df.write.mode("overwrite").parquet(f"{eff_gold}/{tbl_name}")

        mongo_stats = None
        if not skip_mongo:
            if sync_mongo_only or full_refresh or not silver_exists:
                silver_for_mongo = full_silver
                gold_for_mongo = gold_tables
            elif new_silver_written and affected_entity_keys:
                silver_for_mongo = full_silver.filter(F.col("entity_key").isin(affected_entity_keys))
                # Chỉ đồng bộ các App/ngày bị ảnh hưởng thay vì ghi đè lại toàn bộ 3.45M dòng cũ trên MongoDB
                gold_for_mongo = {
                    tbl_name: tbl_df.filter(F.col("entity_key").isin(affected_entity_keys))
                    for tbl_name, tbl_df in gold_tables.items()
                }
            elif new_silver_written:
                silver_for_mongo = full_silver
                gold_for_mongo = gold_tables
            else:
                silver_for_mongo = None
                gold_for_mongo = None

            if gold_for_mongo is not None:
                mongo_stats = sync_spark_outputs_to_mongo(
                    gold_tables=gold_for_mongo,
                    new_silver_df=silver_for_mongo,
                    run_id=run_id,
                    settings=cfg,
                    max_reviews_per_app=max_serving_reviews_per_app,
                    db=db,
                )

        elapsed = round(time.perf_counter() - t0, 2)
        summary = {
            "run_id": run_id,
            "mode": "sync_mongo_only" if sync_mongo_only else ("full_refresh" if (full_refresh or not silver_exists) else "incremental"),
            "new_rows_processed_by_nlp": delta_count,
            "total_silver_rows": total_silver_rows,
            "bronze_uri": eff_bronze,
            "silver_uri": eff_silver,
            "gold_uri": eff_gold,
            "mongo_sync": mongo_stats,
            "elapsed_seconds": elapsed,
        }
        if not skip_mongo:
            try:
                finish_pipeline_run(run_id, status="succeeded", stats=summary, db=db)
                if not sync_mongo_only:
                    if eff_bronze.endswith(".parquet"):
                        fname = eff_bronze.rstrip("/").split("/")[-1]
                        record_bronze_file_processed(
                            fname,
                            hdfs_path=eff_bronze,
                            new_rows=delta_count,
                            run_id=run_id,
                            db=db,
                        )
                    elif eff_bronze.startswith("hdfs://"):
                        from src.ingestion.hdfs_uploader import list_hdfs_bronze_files

                        for bf in list_hdfs_bronze_files(cfg):
                            if not bf["file_name"].startswith("part-"):
                                record_bronze_file_processed(
                                    bf["file_name"],
                                    hdfs_path=f"{cfg.hdfs_namenode_uri.rstrip('/')}{bf['hdfs_path']}",
                                    size_mb=bf.get("size_mb", 0.0),
                                    new_rows=delta_count,
                                    run_id=run_id,
                                    db=db,
                                )
            except Exception:
                pass
        return summary
    except Exception as exc:
        if not skip_mongo:
            try:
                finish_pipeline_run(run_id, status="failed", error=str(exc), db=db)
            except Exception:
                pass
        raise
    finally:
        if lock_acquired:
            release_batch_lock(db=db, use_mongo=not skip_mongo)
        if own_spark:
            try:
                spark_sess.stop()
            except Exception:
                pass


def compact_bronze_streaming_files(
    *,
    bronze_uri: Optional[str] = None,
    settings: Optional[Settings] = None,
) -> Dict[str, Any]:
    """Gộp tất cả file nhỏ `part-*.parquet` do Streaming tạo ra trong HDFS Bronze thành 1 file gọn duy nhất."""
    cfg = settings or load_settings()
    eff_bronze = bronze_uri or cfg.hdfs_bronze_uri
    use_hdfs = eff_bronze.startswith("hdfs://")
    run_id = f"compact_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"
    acquire_batch_lock(run_id, use_mongo=True)
    spark_sess = create_spark_session("Nhom12-Bronze-Compaction", settings=cfg, use_hdfs_default_fs=use_hdfs)
    try:
        jvm = spark_sess._jvm
        jsc = spark_sess._jsc
        path = jvm.org.apache.hadoop.fs.Path(eff_bronze)
        fs = path.getFileSystem(jsc.hadoopConfiguration())
        if not fs.exists(path):
            return {"compacted_files": 0, "output_file": None}

        part_paths = [
            st.getPath()
            for st in fs.listStatus(path)
            if (not st.isDirectory()) and st.getPath().getName().startswith("part-") and st.getPath().getName().endswith(".parquet")
        ]
        if len(part_paths) <= 1:
            return {"compacted_files": 0, "message": "Không có nhiều file nhỏ part-* để gộp."}

        part_uris = [p.toString() for p in part_paths]
        df = _align_bronze_schema(spark_sess.read.parquet(*part_uris)).dropDuplicates(["record_id"])
        row_count = int(df.count())

        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        tmp_dir = f"{eff_bronze.rstrip('/')}/_compact_tmp_{stamp}"
        df.coalesce(1).write.mode("overwrite").parquet(tmp_dir)

        tmp_path = jvm.org.apache.hadoop.fs.Path(tmp_dir)
        out_name = f"streaming_compacted_{stamp}.parquet"
        dest_path = jvm.org.apache.hadoop.fs.Path(f"{eff_bronze.rstrip('/')}/{out_name}")
        moved = False
        for st in fs.listStatus(tmp_path):
            if st.getPath().getName().endswith(".parquet"):
                fs.rename(st.getPath(), dest_path)
                moved = True
                break
        fs.delete(tmp_path, True)

        if moved:
            for p in part_paths:
                fs.delete(p, False)

        return {
            "compacted_files": len(part_paths),
            "rows_retained": row_count,
            "output_file": dest_path.toString() if moved else None,
        }
    finally:
        release_batch_lock(use_mongo=True)
        try:
            spark_sess.stop()
        except Exception:
            pass


def _count_parquet_files_recursive(fs, root_path) -> int:
    """Đếm tổng số file .parquet đệ quy trong một thư mục HDFS."""
    count = 0
    it = fs.listFiles(root_path, True)
    while it.hasNext():
        st = it.next()
        if st.getPath().getName().endswith(".parquet"):
            count += 1
    return count


def compact_silver_files(
    *,
    silver_uri: Optional[str] = None,
    keep_backup: bool = False,
    skip_mongo: bool = False,
    settings: Optional[Settings] = None,
) -> Dict[str, Any]:
    """Gom hàng chục nghìn file nhỏ trong HDFS Silver về ~1 file/phân vùng bằng Atomic Swap an toàn.

    Quy trình an toàn tuyệt đối (không bao giờ mất dữ liệu nếu crash giữa chừng):
    1. Đọc toàn bộ Silver, đếm `before_rows` & `before_files`.
    2. `repartition("source_domain", "year_month").sortWithinPartitions(...)` ghi sang thư mục tạm `_compacted_<ts>`.
    3. Đọc lại thư mục tạm, đối chiếu `after_rows == before_rows` (khớp 100% mới cho đổi tên).
    4. Atomic Swap trên HDFS: `reviews` -> `reviews_backup_<ts>`, `_compacted_<ts>` -> `reviews`.
    5. Xóa thư mục backup cũ để giải phóng dung lượng & block NameNode.
    """
    cfg = settings or load_settings()
    eff_silver = (silver_uri or cfg.hdfs_silver_uri).rstrip("/")
    use_hdfs = eff_silver.startswith("hdfs://")
    t0 = time.perf_counter()
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    run_id = f"compact_silver_{stamp}"

    spark_sess = create_spark_session(
        "Nhom12-Silver-Compaction", settings=cfg, use_hdfs_default_fs=use_hdfs
    )
    lock_acquired = False
    try:
        acquire_batch_lock(run_id, use_mongo=not skip_mongo)
        lock_acquired = True

        jvm = spark_sess._jvm
        jsc = spark_sess._jsc
        silver_path = jvm.org.apache.hadoop.fs.Path(eff_silver)
        fs = silver_path.getFileSystem(jsc.hadoopConfiguration())
        if not fs.exists(silver_path):
            return {"status": "skipped", "message": f"Không tìm thấy {eff_silver}"}

        before_files = _count_parquet_files_recursive(fs, silver_path)
        silver_df = spark_sess.read.parquet(eff_silver)
        before_rows = int(silver_df.count())

        tmp_uri = f"{eff_silver}_compacted_{stamp}"
        tmp_path = jvm.org.apache.hadoop.fs.Path(tmp_uri)
        backup_path = jvm.org.apache.hadoop.fs.Path(f"{eff_silver}_backup_{stamp}")

        print(
            f"[Silver Compaction] Bắt đầu gom {before_files:,} files ({before_rows:,} rows) -> {tmp_uri} (ghi rep=1 cục bộ cho nhanh, swap xong mới nhân bản rep=2)...",
            flush=True,
        )
        # Ghi bản tạm bằng rep=1 cục bộ trên Máy 1 để không nghẽn mạng Tailscale khi Spark ghi 6.9 GB
        spark_sess.conf.set("spark.hadoop.dfs.replication", "1")
        jsc.hadoopConfiguration().set("dfs.replication", "1")
        (
            silver_df.repartition("source_domain", "year_month")
            .sortWithinPartitions("source_domain", "year_month")
            .write.mode("overwrite")
            .partitionBy("source_domain", "year_month")
            .parquet(tmp_uri)
        )

        after_rows = int(spark_sess.read.parquet(tmp_uri).count())
        after_files = _count_parquet_files_recursive(fs, tmp_path)
        if after_rows != before_rows:
            fs.delete(tmp_path, True)
            raise RuntimeError(
                f"Hủy swap vì lệch số dòng! before_rows={before_rows}, after_rows={after_rows}"
            )

        if not fs.rename(silver_path, backup_path):
            fs.delete(tmp_path, True)
            raise RuntimeError(f"Không thể đổi tên {eff_silver} sang backup.")

        if not fs.rename(tmp_path, silver_path):
            fs.rename(backup_path, silver_path)
            raise RuntimeError(f"Không thể đổi tên {tmp_uri} sang {eff_silver}; đã rollback về bản cũ.")

        if not keep_backup:
            fs.delete(backup_path, True)

        # Đặt lại hệ số nhân bản chuẩn cụm (mặc định 2) cho ~400 file mới gọn gàng (HDFS tự chia 50/50 sang 2 máy kia)
        target_rep = int(os.getenv("HDFS_REPLICATION", "2"))
        if use_hdfs and target_rep > 1:
            it_rep = fs.listFiles(silver_path, True)
            while it_rep.hasNext():
                st_rep = it_rep.next()
                if st_rep.getPath().getName().endswith(".parquet"):
                    fs.setReplication(st_rep.getPath(), target_rep)

        elapsed = round(time.perf_counter() - t0, 2)
        reduced_pct = round((1.0 - (after_files / max(1, before_files))) * 100.0, 2)
        return {
            "status": "succeeded",
            "silver_uri": eff_silver,
            "before_files": before_files,
            "after_files": after_files,
            "files_reduced_pct": reduced_pct,
            "before_rows": before_rows,
            "after_rows": after_rows,
            "target_replication": target_rep,
            "backup_retained": backup_path.toString() if keep_backup else None,
            "elapsed_seconds": elapsed,
        }
    finally:
        if lock_acquired:
            release_batch_lock(use_mongo=not skip_mongo)
        try:
            spark_sess.stop()
        except Exception:
            pass


def main(argv: Optional[List[str]] = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    parser = argparse.ArgumentParser(
        description="Chạy PySpark Batch / Incremental Batch ETL + NLP SVM trên HDFS và đồng bộ MongoDB."
    )
    parser.add_argument("--bronze-uri", default=None, help="Đường dẫn đọc Bronze Parquet (mặc định: HDFS Bronze).")
    parser.add_argument("--silver-uri", default=None, help="Đường dẫn ghi Silver Parquet (mặc định: HDFS Silver).")
    parser.add_argument("--gold-uri", default=None, help="Đường dẫn ghi Gold Parquet (mặc định: HDFS Gold).")
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Xử lý lại toàn bộ dữ liệu từ đầu thay vì chỉ chạy Incremental phần dòng mới.",
    )
    parser.add_argument(
        "--sync-mongo-only",
        action="store_true",
        help="Bỏ qua chạy NLP, chỉ đọc thẳng tầng HDFS Silver có sẵn để đồng bộ lại sang MongoDB.",
    )
    parser.add_argument(
        "--source-domain",
        default=None,
        help="Chỉ đồng bộ riêng 1 nền tảng khi chạy --sync-mongo-only (VD: tiki, google_play, app_store).",
    )
    parser.add_argument("--skip-mongo", action="store_true", help="Chỉ ghi HDFS Silver/Gold, bỏ qua đồng bộ MongoDB.")
    parser.add_argument("--sample-limit", type=int, default=0, help="Giới hạn số dòng để test nhanh (0 = toàn bộ).")
    parser.add_argument(
        "--max-serving-reviews-per-app",
        type=int,
        default=None,
        help="Giới hạn số bình luận có chữ lưu trên mỗi App trong MongoDB (mặc định lấy từ .env).",
    )
    parser.add_argument(
        "--all-unprocessed",
        action="store_true",
        help="Tự động kiểm tra danh sách file trên HDFS Bronze và chạy NLP lần lượt từng file chưa xử lý.",
    )
    parser.add_argument(
        "--compact",
        action="store_true",
        help="Gộp tất cả file nhỏ `part-*.parquet` từ Streaming trên HDFS Bronze thành 1 file gọn duy nhất.",
    )
    parser.add_argument(
        "--compact-silver",
        action="store_true",
        help="Gom hàng nghìn file nhỏ trong HDFS Silver về ~1 file/phân vùng (source_domain, year_month) bằng Atomic Swap an toàn.",
    )
    args = parser.parse_args(argv)

    if args.compact:
        res = compact_bronze_streaming_files(bronze_uri=args.bronze_uri)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    if args.compact_silver:
        res = compact_silver_files(silver_uri=args.silver_uri, skip_mongo=args.skip_mongo)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    if args.all_unprocessed:
        from src.ingestion.hdfs_uploader import list_hdfs_bronze_files

        cfg = load_settings()
        manifest = get_bronze_file_manifest()
        bronze_files = [f for f in list_hdfs_bronze_files(cfg) if not f["file_name"].startswith("part-")]
        pending = [f for f in bronze_files if f["file_name"] not in manifest]
        results = []
        for f in pending:
            uri = f"{cfg.hdfs_namenode_uri.rstrip('/')}{f['hdfs_path']}"
            print(f"[Batch Queue] Đang xử lý file chưa chạy NLP: {f['file_name']} ({f['size_mb']} MB)...")
            res = run_batch_pipeline(
                bronze_uri=uri,
                silver_uri=args.silver_uri,
                gold_uri=args.gold_uri,
                full_refresh=False,
                sync_mongo_only=False,
                skip_mongo=args.skip_mongo,
                sample_limit=args.sample_limit,
                max_serving_reviews_per_app=args.max_serving_reviews_per_app,
                settings=cfg,
            )
            results.append({"file_name": f["file_name"], **res})
        print(
            json.dumps(
                {
                    "mode": "all_unprocessed",
                    "processed_files": len(results),
                    "results": results,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    result = run_batch_pipeline(
        bronze_uri=args.bronze_uri,
        silver_uri=args.silver_uri,
        gold_uri=args.gold_uri,
        full_refresh=args.full_refresh,
        sync_mongo_only=args.sync_mongo_only,
        skip_mongo=args.skip_mongo,
        sample_limit=args.sample_limit,
        max_serving_reviews_per_app=args.max_serving_reviews_per_app,
        source_domain_filter=args.source_domain,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
