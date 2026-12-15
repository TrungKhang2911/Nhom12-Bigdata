"""Khởi tạo SparkSession chuẩn hóa cho Windows / Cluster (HDFS + Arrow + Kafka Streaming).

Tự động cấu hình:
- `JAVA_HOME` (JDK 8), `HADOOP_HOME` (Hadoop 3.3.6 + winutils.exe)
- `PYSPARK_PYTHON` & `PYSPARK_DRIVER_PYTHON` trỏ đúng vào `.venv` hiện tại để tránh lỗi crash worker trên Windows.
- `fs.defaultFS` kết nối thẳng tới cụm HDFS (`hdfs://localhost:9000` hoặc IP Tailscale khi mở rộng nhiều máy).
- Bật Apache Arrow (`spark.sql.execution.arrow.pyspark.enabled=true`) tăng tốc `mapInPandas` cho NLP SVM.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Optional

from config.settings import Settings, load_settings

KAFKA_SPARK_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"


def configure_pyspark_env(settings: Optional[Settings] = None) -> Settings:
    """Thiết lập biến môi trường runtime trước khi gọi JVM của PySpark."""
    cfg = settings or load_settings()

    if cfg.java_home and Path(cfg.java_home).exists():
        os.environ["JAVA_HOME"] = cfg.java_home
    if cfg.hadoop_home and Path(cfg.hadoop_home).exists():
        os.environ["HADOOP_HOME"] = cfg.hadoop_home
        hadoop_bin = str(Path(cfg.hadoop_home) / "bin")
        if hadoop_bin.lower() not in os.environ.get("PATH", "").lower():
            os.environ["PATH"] = f"{hadoop_bin};{os.environ.get('PATH', '')}"

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    if "SPARK_HOME" not in os.environ:
        try:
            import pyspark

            os.environ["SPARK_HOME"] = str(Path(pyspark.__file__).resolve().parent)
        except Exception:
            pass
    return cfg


def create_spark_session(
    app_name: str = "Nhom12-AppEvaluation-BigData",
    *,
    settings: Optional[Settings] = None,
    include_kafka: bool = False,
    use_hdfs_default_fs: bool = True,
):
    """Tạo hoặc lấy `SparkSession` với cấu hình tối ưu cho HDFS + NLP `mapInPandas`."""
    cfg = configure_pyspark_env(settings)
    from pyspark.sql import SparkSession

    spark_local_dir = Path(r"D:\spark-temp") if Path(r"D:\\").exists() else Path.home() / "spark-temp"
    spark_local_dir.mkdir(parents=True, exist_ok=True)
    eff_partitions = max(64, int(cfg.spark_shuffle_partitions or 64))
    eff_master = "local[4]" if cfg.spark_master == "local[*]" else cfg.spark_master

    builder = (
        SparkSession.builder.appName(app_name)
        .master(eff_master)
        .config("spark.driver.memory", cfg.spark_driver_memory)
        .config("spark.local.dir", str(spark_local_dir))
        .config("spark.sql.shuffle.partitions", str(eff_partitions))
        .config("spark.sql.files.maxPartitionBytes", "67108864")
        .config("spark.memory.fraction", "0.5")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.execution.arrow.maxRecordsPerBatch", "2000")
        .config("spark.sql.parquet.MergeSchema", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.python.worker.reuse", "true")
    )

    if eff_master.startswith("spark://"):
        driver_host = os.getenv("SPARK_DRIVER_HOST") or cfg.hdfs_host
        if driver_host and driver_host not in ("localhost", "127.0.0.1"):
            builder = (
                builder.config("spark.driver.host", driver_host)
                .config("spark.driver.bindAddress", "0.0.0.0")
            )
        builder = builder.config(
            "spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "3g")
        )

    if use_hdfs_default_fs and cfg.hdfs_namenode_uri:
        builder = builder.config("spark.hadoop.fs.defaultFS", cfg.hdfs_namenode_uri)
        # Bỏ kiểm tra hostname reverse DNS khi kết nối DataNode từ xa qua Tailscale
        builder = builder.config("spark.hadoop.dfs.client.use.datanode.hostname", "false")
        # Đồng bộ hệ số nhân bản HDFS với cụm Tailscale (mặc định 2 thay vì 3 của Hadoop client)
        builder = builder.config("spark.hadoop.dfs.replication", os.getenv("HDFS_REPLICATION", "2"))

    if include_kafka:
        builder = builder.config("spark.jars.packages", KAFKA_SPARK_PACKAGE)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
