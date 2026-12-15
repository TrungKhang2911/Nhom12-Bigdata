"""Định nghĩa Unified Schema cho tầng Bronze (17 cột), tầng Silver (sau NLP) và hàm ánh xạ sự kiện Kafka."""
from __future__ import annotations

import json
from typing import Any, Dict, Iterable

import pandas as pd
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

from src.ingestion.platform_crawler import UNIFIED_COLUMNS, normalize_event

BRONZE_STRUCT = StructType(
    [
        StructField("record_id", StringType(), False),
        StructField("entity_key", StringType(), False),
        StructField("source_domain", StringType(), False),
        StructField("domain_type", StringType(), True),
        StructField("country", StringType(), True),
        StructField("language", StringType(), True),
        StructField("item_id", StringType(), False),
        StructField("item_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("brand_or_developer", StringType(), True),
        StructField("source_review_id", StringType(), True),
        StructField("user_name", StringType(), True),
        StructField("rating", DoubleType(), True),
        StructField("review_time", StringType(), True),
        StructField("helpful_votes", LongType(), True),
        StructField("raw_text", StringType(), True),
        StructField("collected_at", StringType(), True),
    ]
)

SILVER_STRUCT = StructType(
    [
        *BRONZE_STRUCT.fields,
        StructField("review_date", StringType(), True),
        StructField("year_month", StringType(), True),
        StructField("cleaned_text", StringType(), True),
        StructField("word_count", IntegerType(), True),
        StructField("sentiment_score", DoubleType(), True),
        StructField("sentiment_label", StringType(), True),
        StructField("aspects", StringType(), True),
        StructField("quality_status", StringType(), True),
    ]
)


def map_kafka_json_to_bronze(kafka_df: Any) -> Any:
    """Chuyển đổi DataFrame sự kiện Kafka (`value` chứa JSON thô hoặc JSON đã chuẩn hóa) về 17 cột Bronze."""
    def _parse_partition(iterator: Iterable[pd.DataFrame]) -> Iterable[pd.DataFrame]:
        for pdf in iterator:
            rows = []
            for raw_val in pdf["json_str"]:
                if not raw_val:
                    continue
                try:
                    payload: Dict[str, Any] = json.loads(raw_val)
                except Exception:
                    continue
                if not isinstance(payload, dict):
                    continue
                # Hỗ trợ cả 2 định dạng: bản ghi đã chuẩn hóa 17 cột HOẶC raw event từ crawler
                if "record_id" in payload and "entity_key" in payload and "item_id" in payload:
                    rec = {col: payload.get(col) for col in UNIFIED_COLUMNS}
                elif "source_domain" in payload and ("item_id" in payload or "app_id" in payload):
                    if "item_id" not in payload and "app_id" in payload:
                        payload["item_id"] = payload["app_id"]
                    try:
                        rec = normalize_event(payload)
                    except Exception:
                        continue
                else:
                    continue

                if rec.get("rating") is not None:
                    try:
                        rec["rating"] = float(rec["rating"])
                    except Exception:
                        rec["rating"] = None
                if rec.get("helpful_votes") is not None:
                    try:
                        rec["helpful_votes"] = int(rec["helpful_votes"])
                    except Exception:
                        rec["helpful_votes"] = 0
                rows.append(rec)

            if rows:
                out = pd.DataFrame(rows)
                for col in UNIFIED_COLUMNS:
                    if col not in out.columns:
                        out[col] = None
                yield out[UNIFIED_COLUMNS]
            else:
                yield pd.DataFrame(columns=UNIFIED_COLUMNS)

    str_df = kafka_df.selectExpr("CAST(value AS STRING) AS json_str")
    return str_df.mapInPandas(_parse_partition, schema=BRONZE_STRUCT)
