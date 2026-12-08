"""Làm sạch & chuẩn hóa Unified DataFrame trên PySpark trước khi chạy NLP (Bước 3 & 4)."""
from __future__ import annotations

from typing import Any

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.ingestion.platform_crawler import UNIFIED_COLUMNS


def clean_bronze_dataframe(df: Any) -> Any:
    """Chuẩn hóa kiểu dữ liệu, lọc bản ghi thiếu khóa, khử trùng `record_id` và trích xuất `review_date` / `year_month`."""
    for col_name in UNIFIED_COLUMNS:
        if col_name not in df.columns:
            df = df.withColumn(col_name, F.lit(None).cast("string"))

    cleaned = (
        df.filter(
            F.col("record_id").isNotNull()
            & (F.length(F.trim(F.col("record_id"))) > 0)
            & F.col("item_id").isNotNull()
            & (F.length(F.trim(F.col("item_id"))) > 0)
        )
        .withColumn("source_domain", F.lower(F.coalesce(F.trim(F.col("source_domain")), F.lit("google_play"))))
        .withColumn(
            "domain_type",
            F.coalesce(
                F.col("domain_type"),
                F.when(F.col("source_domain") == "tiki", F.lit("e-commerce")).otherwise(F.lit("mobile_app")),
            ),
        )
        .withColumn("country", F.lower(F.coalesce(F.trim(F.col("country")), F.lit("vn"))))
        .withColumn("language", F.lower(F.coalesce(F.trim(F.col("language")), F.lit("vi"))))
        .withColumn("rating_raw", F.col("rating").cast("double"))
        .withColumn(
            "rating",
            F.when((F.col("rating_raw") >= 1.0) & (F.col("rating_raw") <= 5.0), F.col("rating_raw")).otherwise(
                F.lit(None).cast("double")
            ),
        )
        .drop("rating_raw")
        .withColumn(
            "helpful_votes",
            F.when(F.col("helpful_votes").cast("long") >= 0, F.col("helpful_votes").cast("long")).otherwise(
                F.lit(0).cast("long")
            ),
        )
        .withColumn("raw_text", F.when(F.col("raw_text").isNull(), F.lit(None).cast("string")).otherwise(F.trim(F.col("raw_text"))))
    )

    # Giữ bản ghi thu thập mới nhất nếu trùng record_id trong cùng lô
    w = Window.partitionBy("record_id").orderBy(F.col("collected_at").desc_nulls_last())
    deduped = (
        cleaned.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # Tách ngày YYYY-MM-DD và tháng YYYY-MM từ chuỗi ISO-8601 review_time (hoặc collected_at)
    ts_str = F.coalesce(F.col("review_time"), F.col("collected_at"))
    parsed_ts = F.to_timestamp(ts_str)
    with_dates = (
        deduped.withColumn(
            "review_date",
            F.coalesce(
                F.date_format(parsed_ts, "yyyy-MM-dd"),
                F.when(F.col("review_time").rlike(r"^\d{4}-\d{2}-\d{2}"), F.substring(F.col("review_time"), 1, 10)),
                F.lit("unknown"),
            ),
        )
        .withColumn(
            "year_month",
            F.when(F.col("review_date") != "unknown", F.substring(F.col("review_date"), 1, 7)).otherwise(
                F.lit("unknown")
            ),
        )
    )

    ordered_cols = [*UNIFIED_COLUMNS, "review_date", "year_month"]
    return with_dates.select(*ordered_cols)
