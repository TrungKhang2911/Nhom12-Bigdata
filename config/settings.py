"""Shared environment configuration (loaded lazily by entry points)."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _default_java_home() -> str:
    env_val = os.getenv("JAVA_HOME", "")
    if Path(r"D:\Java\jdk8").exists():
        return r"D:\Java\jdk8"
    return env_val


def _default_hadoop_home() -> str:
    env_val = os.getenv("HADOOP_HOME", "")
    if Path(r"D:\hadoop-3.3.6").exists():
        return r"D:\hadoop-3.3.6"
    return env_val


@dataclass(frozen=True)
class Settings:
    # Core Kafka & MongoDB (giữ tương thích ngược 100%)
    kafka_bootstrap_servers: str
    kafka_topic: str
    mongo_uri: str
    mongo_database: str
    raw_data_dir: Path
    log_level: str

    # Hadoop HDFS & Spark Distributed Cluster (đổi 1 dòng .env khi thêm máy mới qua Tailscale)
    java_home: str = ""
    hadoop_home: str = ""
    hdfs_namenode_uri: str = "hdfs://localhost:9000"
    hdfs_web_port: int = 9870
    hdfs_base_dir: str = "/nhom12"
    spark_master: str = "local[*]"
    spark_driver_memory: str = "4g"
    spark_shuffle_partitions: int = 8

    # Dữ liệu & Mô hình NLP
    crawled_data_dir: Path = Path("data/crawled")
    incoming_data_dir: Path = Path("data/incoming")
    nlp_model_path: Path = Path("models/3_Max_Single_F1_SVM.pkl")
    serving_reviews_per_app: int = 200  # tối đa 200 review/app lên MongoDB Serving (0 = không giới hạn)

    # Adaptive Streaming (chu kỳ quét tự động tính theo Vận tốc bình luận + Độ mới + Backoff)
    stream_high_volume_threshold: int = 100000
    stream_mid_volume_threshold: int = 10000
    stream_high_interval_minutes: int = 10
    stream_mid_interval_minutes: int = 30
    stream_low_interval_minutes: int = 120
    stream_target_new_reviews_per_poll: float = 5.0
    stream_min_interval_minutes: int = 10
    stream_max_interval_minutes: int = 10080  # 7 ngày
    stream_max_polls_per_platform_per_cycle: int = 15
    stream_trigger_seconds: int = 30

    @property
    def hdfs_host(self) -> str:
        parsed = urlparse(self.hdfs_namenode_uri)
        return parsed.hostname or "localhost"

    @property
    def hdfs_web_url(self) -> str:
        return f"http://{self.hdfs_host}:{self.hdfs_web_port}"

    @property
    def hdfs_base_uri(self) -> str:
        base = self.hdfs_base_dir.rstrip("/")
        return f"{self.hdfs_namenode_uri.rstrip('/')}{base}"

    @property
    def hdfs_bronze_path(self) -> str:
        return f"{self.hdfs_base_dir.rstrip('/')}/bronze/reviews"

    @property
    def hdfs_silver_path(self) -> str:
        return f"{self.hdfs_base_dir.rstrip('/')}/silver/reviews"

    @property
    def hdfs_gold_path(self) -> str:
        return f"{self.hdfs_base_dir.rstrip('/')}/gold"

    @property
    def hdfs_checkpoint_path(self) -> str:
        return f"{self.hdfs_base_dir.rstrip('/')}/checkpoints/spark_streaming"

    @property
    def hdfs_bronze_uri(self) -> str:
        return f"{self.hdfs_namenode_uri.rstrip('/')}{self.hdfs_bronze_path}"

    @property
    def hdfs_silver_uri(self) -> str:
        return f"{self.hdfs_namenode_uri.rstrip('/')}{self.hdfs_silver_path}"

    @property
    def hdfs_gold_uri(self) -> str:
        return f"{self.hdfs_namenode_uri.rstrip('/')}{self.hdfs_gold_path}"

    @property
    def hdfs_checkpoint_uri(self) -> str:
        return f"{self.hdfs_namenode_uri.rstrip('/')}{self.hdfs_checkpoint_path}"

    def compute_adaptive_interval_minutes(self, total_reviews: int) -> int:
        """Tính chu kỳ quét cơ bản theo tổng số bình luận (tương thích ngược)."""
        count = max(0, int(total_reviews or 0))
        if count >= self.stream_high_volume_threshold:
            return self.stream_high_interval_minutes
        if count >= self.stream_mid_volume_threshold:
            return self.stream_mid_interval_minutes
        return self.stream_low_interval_minutes

    def compute_velocity_adaptive_schedule(
        self,
        *,
        total_reviews: int,
        recent_30d_reviews: int = 0,
        first_review_time: str | None = None,
        last_review_time: str | None = None,
        consecutive_empty_polls: int = 0,
        now_utc=None,
    ) -> dict:
        """Tự động tính chu kỳ quét (phút) theo Vận tốc bình luận (reviews/ngày), Độ mới (recency) & Backoff."""
        from datetime import datetime, timezone

        def _parse_dt(val):
            if val is None:
                return None
            if isinstance(val, datetime):
                return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
            if isinstance(val, str) and val.strip():
                try:
                    dt = datetime.fromisoformat(val.strip().replace("Z", "+00:00"))
                    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
                except ValueError:
                    return None
            return None

        now = now_utc or datetime.now(timezone.utc)
        first_dt = _parse_dt(first_review_time)
        last_dt = _parse_dt(last_review_time)

        total = max(0, int(total_reviews or 0))
        recent30 = max(0, int(recent_30d_reviews or 0))

        if last_dt is not None:
            days_since_last = max(0.0, (now - last_dt).total_seconds() / 86400.0)
        else:
            days_since_last = 30.0

        if first_dt is not None and last_dt is not None and last_dt >= first_dt:
            active_days = max(1.0, (last_dt - first_dt).total_seconds() / 86400.0)
        else:
            active_days = 30.0

        # Ưu tiên đo vận tốc thực trong 30 ngày gần nhất; nếu app mới tạo < 30 ngày thì chia đúng số ngày hoạt động
        if recent30 > 0:
            window_days = min(30.0, max(1.0, active_days if days_since_last <= 30.0 else 30.0))
            reviews_per_day = recent30 / window_days
        elif total > 0:
            span_days = max(active_days + days_since_last, 30.0)
            reviews_per_day = (total / span_days) * (0.5 if days_since_last > 30.0 else 1.0)
        else:
            reviews_per_day = 0.01

        target_k = max(1.0, float(self.stream_target_new_reviews_per_poll or 5.0))
        base_minutes = (target_k / max(reviews_per_day, 0.005)) * 1440.0

        # Hệ số ngủ đông theo số ngày im ắng kể từ bình luận gần nhất
        if days_since_last <= 7.0:
            recency_mult = 1.0
        elif days_since_last <= 30.0:
            recency_mult = 2.0
        else:
            recency_mult = 4.0

        # Tự giãn thêm nếu các lần quét gần đây liên tục trả về 0 bình luận mới
        empty_streak = max(0, int(consecutive_empty_polls or 0))
        backoff_mult = 1.5 ** min(empty_streak, 6)

        raw_minutes = base_minutes * recency_mult * backoff_mult
        clamped = int(
            round(
                max(
                    float(self.stream_min_interval_minutes),
                    min(float(self.stream_max_interval_minutes), raw_minutes),
                )
            )
        )

        if clamped <= 30:
            tier = "hot_realtime"
        elif clamped <= 360:
            tier = "active"
        elif clamped <= 1440:
            tier = "moderate"
        else:
            tier = "dormant"

        return {
            "interval_minutes": clamped,
            "reviews_per_day": round(reviews_per_day, 2),
            "days_since_last_review": round(days_since_last, 1),
            "tier": tier,
        }


def load_settings() -> Settings:
    load_dotenv(PROJECT_ROOT / ".env", override=False)
    return Settings(
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        kafka_topic=os.getenv("KAFKA_TOPIC", "raw_reviews"),
        mongo_uri=os.getenv(
            "MONGO_URI",
            "mongodb://admin:changeme@localhost:27017/?authSource=admin",
        ),
        mongo_database=os.getenv("MONGO_DATABASE", "sentiment"),
        raw_data_dir=Path(os.getenv("RAW_DATA_DIR", "data/raw")),
        log_level=os.getenv("LOG_LEVEL", "INFO"),
        java_home=os.getenv("APP_JAVA_HOME", _default_java_home()),
        hadoop_home=os.getenv("APP_HADOOP_HOME", _default_hadoop_home()),
        hdfs_namenode_uri=os.getenv("HDFS_NAMENODE_URI", "hdfs://localhost:9000"),
        hdfs_web_port=int(os.getenv("HDFS_WEB_PORT", "9870")),
        hdfs_base_dir=os.getenv("HDFS_BASE_DIR", "/nhom12"),
        spark_master=os.getenv("SPARK_MASTER", "local[*]"),
        spark_driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "4g"),
        spark_shuffle_partitions=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8")),
        crawled_data_dir=Path(os.getenv("CRAWLED_DATA_DIR", "data/crawled")),
        incoming_data_dir=Path(os.getenv("INCOMING_DATA_DIR", "data/incoming")),
        nlp_model_path=Path(os.getenv("NLP_MODEL_PATH", "models/3_Max_Single_F1_SVM.pkl")),
        serving_reviews_per_app=int(os.getenv("SERVING_REVIEWS_PER_APP", "200")),
        stream_high_volume_threshold=int(os.getenv("STREAM_HIGH_VOLUME_THRESHOLD", "100000")),
        stream_mid_volume_threshold=int(os.getenv("STREAM_MID_VOLUME_THRESHOLD", "10000")),
        stream_high_interval_minutes=int(os.getenv("STREAM_HIGH_INTERVAL_MINUTES", "10")),
        stream_mid_interval_minutes=int(os.getenv("STREAM_MID_INTERVAL_MINUTES", "30")),
        stream_low_interval_minutes=int(os.getenv("STREAM_LOW_INTERVAL_MINUTES", "120")),
        stream_target_new_reviews_per_poll=float(os.getenv("STREAM_TARGET_NEW_REVIEWS_PER_POLL", "5.0")),
        stream_min_interval_minutes=int(os.getenv("STREAM_MIN_INTERVAL_MINUTES", "10")),
        stream_max_interval_minutes=int(os.getenv("STREAM_MAX_INTERVAL_MINUTES", "10080")),
        stream_max_polls_per_platform_per_cycle=int(os.getenv("STREAM_MAX_POLLS_PER_PLATFORM_PER_CYCLE", "15")),
        stream_trigger_seconds=int(os.getenv("STREAM_TRIGGER_SECONDS", "30")),
    )
