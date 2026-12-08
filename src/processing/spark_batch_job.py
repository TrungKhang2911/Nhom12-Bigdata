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
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType
from pyspark.sql.window import Window

from config.settings import Settings, load_settings
from src.processing.data_cleaner import clean_bronze_dataframe
from src.processing.nlp_pipeline import apply_spark_nlp_pipeline
from src.processing.spark_session import create_spark_session
from src.serving.mongo_client import (
    bulk_upsert_silver_reviews,
    finish_pipeline_run,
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
    daily_rows = [r.asDict(recursive=True) for r in gold_tables["daily_metrics"].collect()]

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
    daily_stats = upsert_daily_metrics(daily_rows, db=db)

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

    try:
        delta_count = 0
        new_silver_written = False
        silver_exists = _spark_path_exists(spark_sess, eff_silver)

        if not sync_mongo_only:
            bronze_raw = spark_sess.read.parquet(eff_bronze)
            if sample_limit and sample_limit > 0:
                bronze_raw = bronze_raw.limit(int(sample_limit))

            cleaned_bronze = clean_bronze_dataframe(bronze_raw)
            use_existing_silver = (not full_refresh) and silver_exists

            if use_existing_silver:
                existing_ids = spark_sess.read.parquet(eff_silver).select("record_id").distinct()
                delta_bronze = cleaned_bronze.join(existing_ids, on="record_id", how="left_anti")
            else:
                delta_bronze = cleaned_bronze

            delta_count = int(delta_bronze.count())

            if delta_count > 0:
                nlp_delta = apply_spark_nlp_pipeline(delta_bronze, model_path=cfg.nlp_model_path)
                write_mode = "overwrite" if (full_refresh or not use_existing_silver) else "append"
                (
                    nlp_delta.write.mode(write_mode)
                    .partitionBy("source_domain", "year_month")
                    .parquet(eff_silver)
                )
                new_silver_written = True

        full_silver = spark_sess.read.parquet(eff_silver)
        total_silver_rows = int(full_silver.count())

        gold_tables = compute_gold_tables(full_silver)
        if not sync_mongo_only:
            for tbl_name, tbl_df in gold_tables.items():
                tbl_df.write.mode("overwrite").parquet(f"{eff_gold}/{tbl_name}")

        mongo_stats = None
        if not skip_mongo:
            if sync_mongo_only or full_refresh or not silver_exists:
                silver_for_mongo = full_silver
            elif new_silver_written:
                silver_for_mongo = spark_sess.read.parquet(eff_silver).join(
                    delta_bronze.select("record_id"), on="record_id", how="inner"
                )
            else:
                silver_for_mongo = None
            mongo_stats = sync_spark_outputs_to_mongo(
                gold_tables=gold_tables,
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
        if own_spark:
            spark_sess.stop()


def main(argv: Optional[List[str]] = None) -> int:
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
    parser.add_argument("--skip-mongo", action="store_true", help="Chỉ ghi HDFS Silver/Gold, bỏ qua đồng bộ MongoDB.")
    parser.add_argument("--sample-limit", type=int, default=0, help="Giới hạn số dòng để test nhanh (0 = toàn bộ).")
    parser.add_argument(
        "--max-serving-reviews-per-app",
        type=int,
        default=None,
        help="Giới hạn số bình luận có chữ lưu trên mỗi App trong MongoDB (mặc định lấy từ .env).",
    )
    args = parser.parse_args(argv)

    result = run_batch_pipeline(
        bronze_uri=args.bronze_uri,
        silver_uri=args.silver_uri,
        gold_uri=args.gold_uri,
        full_refresh=args.full_refresh,
        sync_mongo_only=args.sync_mongo_only,
        skip_mongo=args.skip_mongo,
        sample_limit=args.sample_limit,
        max_serving_reviews_per_app=args.max_serving_reviews_per_app,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
