"""Nhạc trưởng PySpark Structured Streaming: Đọc Kafka -> Làm sạch -> NLP SVM -> Ghi kép HDFS & MongoDB.

Luồng xử lý mỗi micro-batch (`foreachBatch`):
1. Đọc JSON từ Kafka topic `raw_reviews` và ánh xạ về chuẩn 17 cột Bronze (`map_kafka_json_to_bronze`).
2. Làm sạch, lọc trùng `record_id` (`clean_bronze_dataframe`) và loại bỏ các bản ghi đã tồn tại trong HDFS Silver.
3. Chạy phân tán mô hình NLP SVM 3 lớp + trích xuất 8 khía cạnh (`apply_spark_nlp_pipeline`).
4. Ghi kép (Dual-Sink):
   - Append dữ liệu mới vào **HDFS Bronze** (`/nhom12/bronze/reviews`) và **HDFS Silver** (`/nhom12/silver/reviews`).
   - Tính lại chính xác bảng điểm Gold cho các App vừa có biến động từ HDFS Silver, cập nhật bảng Gold và
     upsert tức thì vào **MongoDB Local** (`entities`, `daily_metrics`, `reviews`, `pipeline_runs`).
"""
from __future__ import annotations

import argparse
import time
import uuid
from datetime import datetime, timezone
from typing import List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.settings import Settings, load_settings
from src.ingestion.platform_crawler import UNIFIED_COLUMNS
from src.processing.data_cleaner import clean_bronze_dataframe
from src.processing.nlp_pipeline import apply_spark_nlp_pipeline
from src.processing.schema_mappers.unified_schema import map_kafka_json_to_bronze
from src.processing.spark_batch_job import (
    _spark_path_exists,
    compute_gold_tables,
    sync_spark_outputs_to_mongo,
    wait_for_batch_lock,
)
from src.processing.spark_session import create_spark_session
from src.serving.mongo_client import finish_pipeline_run, start_pipeline_run


def process_streaming_micro_batch(
    kafka_batch_df: DataFrame,
    batch_id: int,
    *,
    spark: SparkSession,
    settings: Settings,
    bronze_uri: str,
    silver_uri: str,
    gold_uri: str,
    skip_mongo: bool = False,
    db=None,
) -> None:
    """Xử lý trọn vẹn 1 micro-batch từ Kafka Structured Streaming."""
    if kafka_batch_df.rdd.isEmpty():
        return

    t0 = time.perf_counter()
    run_id = f"stream_b{batch_id}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:4]}"

    bronze_mapped = map_kafka_json_to_bronze(kafka_batch_df)
    cleaned_batch = clean_bronze_dataframe(bronze_mapped).cache()

    # Tối ưu lọc trùng (Partition Pruning): chỉ đọc đúng phân vùng (source_domain, year_month) có mặt trong micro-batch
    # thay vì quét toàn bộ 31.5M+ dòng (1,963 phân vùng) mỗi 30 giây!
    batch_partitions = [
        (str(r["source_domain"]), str(r["year_month"]))
        for r in cleaned_batch.select("source_domain", "year_month").distinct().collect()
        if r["source_domain"] and r["year_month"]
    ]
    existing_part_uris = [
        f"{silver_uri.rstrip('/')}/source_domain={dom}/year_month={ym}"
        for dom, ym in batch_partitions
        if _spark_path_exists(spark, f"{silver_uri.rstrip('/')}/source_domain={dom}/year_month={ym}")
    ]

    if existing_part_uris:
        existing_ids = spark.read.parquet(*existing_part_uris).select("record_id").distinct()
        delta_df = cleaned_batch.join(existing_ids, on="record_id", how="left_anti")
    else:
        delta_df = cleaned_batch

    delta_pdf = delta_df.toPandas()
    cleaned_batch.unpersist()
    new_count = int(len(delta_pdf))
    if new_count == 0:
        return

    # Tách hẳn lineage khỏi silver_uri để tránh Spark tính lại LEFT ANTI JOIN sau khi append vào HDFS Silver
    materialized_delta = spark.createDataFrame(delta_pdf, schema=delta_df.schema).cache()
    materialized_delta.count()

    if not skip_mongo:
        try:
            start_pipeline_run(
                run_id,
                stage="spark_streaming_microbatch",
                metadata={"batch_id": int(batch_id), "incoming_new_rows": new_count},
                db=db,
            )
        except Exception:
            pass

    try:
        # Chờ nếu PySpark Batch (trên cùng máy hoặc máy khác trong cụm) đang giữ khóa ghi HDFS
        wait_for_batch_lock(db=db, use_mongo=not skip_mongo)

        # 1. Lưu nối tiếp bản ghi thô 17 cột vào HDFS Bronze (coalesce(1) để tránh đẻ 16 file nhỏ mỗi đợt)
        materialized_delta.select(*UNIFIED_COLUMNS).coalesce(1).write.mode("append").parquet(bronze_uri)

        # 2. Chạy NLP SVM phân tán, materialize trước rồi mới ghi nối tiếp vào HDFS Silver
        nlp_df = apply_spark_nlp_pipeline(materialized_delta, model_path=settings.nlp_model_path).cache()
        nlp_df.count()
        affected_meta = nlp_df.select("entity_key", "source_domain").distinct().collect()
        affected_keys = [r["entity_key"] for r in affected_meta if r["entity_key"]]
        affected_domains = sorted({str(r["source_domain"]) for r in affected_meta if r["source_domain"]})
        nlp_df.coalesce(1).write.mode("append").partitionBy("source_domain", "year_month").parquet(silver_uri)

        # 3. Tính lại Gold metrics CHỈ cho các App vừa có bình luận mới (lọc theo source_domain trước để cắt phân vùng)
        full_silver = spark.read.parquet(silver_uri)
        affected_silver = full_silver.filter(
            F.col("source_domain").isin(affected_domains) & F.col("entity_key").isin(affected_keys)
        )
        affected_gold = compute_gold_tables(affected_silver)

        # Chỉ khởi tạo HDFS Gold lần đầu nếu chưa tồn tại (cập nhật Gold toàn cục do Batch đảm nhiệm)
        if not _spark_path_exists(spark, f"{gold_uri.rstrip('/')}/app_scorecards"):
            full_gold = compute_gold_tables(full_silver)
            for tbl_name, tbl_df in full_gold.items():
                tbl_df.write.mode("overwrite").parquet(f"{gold_uri.rstrip('/')}/{tbl_name}")

        mongo_stats = None
        if not skip_mongo:
            mongo_stats = sync_spark_outputs_to_mongo(
                gold_tables=affected_gold,
                new_silver_df=nlp_df,
                run_id=run_id,
                settings=settings,
                db=db,
            )

        elapsed = round(time.perf_counter() - t0, 2)
        stats = {
            "batch_id": int(batch_id),
            "new_reviews_ingested": new_count,
            "affected_apps": len(affected_keys),
            "mongo_sync": mongo_stats,
            "elapsed_seconds": elapsed,
        }
        if not skip_mongo:
            try:
                finish_pipeline_run(run_id, status="succeeded", stats=stats, db=db)
            except Exception:
                pass
        print(
            f"[Spark Streaming] Batch #{batch_id} hoàn tất trong {elapsed}s: "
            f"+{new_count} bình luận mới cho {len(affected_keys)} app."
        )
        nlp_df.unpersist()
    except Exception as exc:
        if not skip_mongo:
            try:
                finish_pipeline_run(run_id, status="failed", error=str(exc), db=db)
            except Exception:
                pass
        raise
    finally:
        materialized_delta.unpersist()


def run_streaming_job(
    *,
    once: bool = False,
    starting_offsets: str = "latest",
    bronze_uri: Optional[str] = None,
    silver_uri: Optional[str] = None,
    gold_uri: Optional[str] = None,
    checkpoint_uri: Optional[str] = None,
    skip_mongo: bool = False,
    settings: Optional[Settings] = None,
) -> None:
    """Khởi chạy luồng PySpark Structured Streaming kết nối Kafka -> HDFS + MongoDB."""
    cfg = settings or load_settings()
    eff_bronze = bronze_uri or cfg.hdfs_bronze_uri
    eff_silver = silver_uri or cfg.hdfs_silver_uri
    eff_gold = gold_uri or cfg.hdfs_gold_uri
    eff_ckpt = checkpoint_uri or cfg.hdfs_checkpoint_uri

    use_hdfs = any(u.startswith("hdfs://") for u in (eff_bronze, eff_silver, eff_ckpt))
    spark = create_spark_session(
        "Nhom12-Spark-Structured-Streaming",
        settings=cfg,
        include_kafka=True,
        use_hdfs_default_fs=use_hdfs,
    )

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap_servers)
        .option("subscribe", cfg.kafka_topic)
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", 5000)
        .option("failOnDataLoss", "false")
        .load()
    )

    def _on_batch(batch_df: DataFrame, batch_id: int) -> None:
        process_streaming_micro_batch(
            batch_df,
            batch_id,
            spark=spark,
            settings=cfg,
            bronze_uri=eff_bronze,
            silver_uri=eff_silver,
            gold_uri=eff_gold,
            skip_mongo=skip_mongo,
        )

    writer = (
        kafka_stream.writeStream.foreachBatch(_on_batch)
        .option("checkpointLocation", eff_ckpt)
    )

    if once:
        query = writer.trigger(availableNow=True).start()
    else:
        query = writer.trigger(processingTime=f"{max(5, cfg.stream_trigger_seconds)} seconds").start()

    print(
        f"[Spark Streaming] Đang lắng nghe Kafka `{cfg.kafka_bootstrap_servers}` topic `{cfg.kafka_topic}` "
        f"(mode={'availableNow' if once else f'{cfg.stream_trigger_seconds}s'}) -> HDFS `{eff_silver}` & MongoDB..."
    )
    try:
        query.awaitTermination()
    finally:
        spark.stop()


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Chạy PySpark Structured Streaming tiêu thụ Kafka raw_reviews -> NLP -> HDFS & MongoDB."
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Xử lý hết toàn bộ tin nhắn đang chờ trên Kafka (availableNow) rồi tự dừng.",
    )
    parser.add_argument(
        "--starting-offsets",
        default="latest",
        choices=["earliest", "latest"],
        help="Vị trí đọc Kafka khi tạo checkpoint mới (mặc định: latest; chọn earliest để đọc cả tin nhắn cũ).",
    )
    parser.add_argument("--bronze-uri", default=None)
    parser.add_argument("--silver-uri", default=None)
    parser.add_argument("--gold-uri", default=None)
    parser.add_argument("--checkpoint-uri", default=None)
    parser.add_argument("--skip-mongo", action="store_true")
    args = parser.parse_args(argv)

    run_streaming_job(
        once=args.once,
        starting_offsets=args.starting_offsets,
        bronze_uri=args.bronze_uri,
        silver_uri=args.silver_uri,
        gold_uri=args.gold_uri,
        checkpoint_uri=args.checkpoint_uri,
        skip_mongo=args.skip_mongo,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
