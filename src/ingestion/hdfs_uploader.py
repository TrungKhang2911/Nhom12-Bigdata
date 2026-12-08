"""Quản lý kết nối HDFS & nạp file Parquet (crawl sẵn hoặc nạp bổ sung ngoài luồng Streaming) lên HDFS Bronze.

Hỗ trợ:
- Kiểm tra nhanh trạng thái cụm HDFS (NameNode, số Live DataNodes, dung lượng, số Block) qua JMX HTTP < 0.5s.
- Tự động kiểm tra & chuẩn hóa schema 17 cột của file Parquet bất kỳ trước khi nạp lên `/nhom12/bronze/reviews/`.
- Đẩy file Parquet lên HDFS qua `hdfs.cmd` (hoặc WebHDFS), kiểm tra thông tin chia Block (`hdfs fsck`).
- Dễ dàng gọi từ dòng lệnh CLI hoặc bấm nút trực tiếp trên giao diện Web Streamlit.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse, urlunparse

import pandas as pd
import pyarrow.parquet as pq
import requests

from config.settings import Settings, load_settings

UNIFIED_COLUMNS = [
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
    "source_review_id",
    "user_name",
    "rating",
    "review_time",
    "helpful_votes",
    "raw_text",
    "collected_at",
]

REQUIRED_CORE_COLUMNS = {"item_id"}


def _stable_hash(value: Any) -> str:
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _hadoop_env(settings: Settings) -> Dict[str, str]:
    env = dict(os.environ)
    if settings.java_home:
        env["JAVA_HOME"] = settings.java_home
    if settings.hadoop_home:
        env["HADOOP_HOME"] = settings.hadoop_home
        bin_dir = str(Path(settings.hadoop_home) / "bin")
        sbin_dir = str(Path(settings.hadoop_home) / "sbin")
        env["PATH"] = f"{bin_dir};{sbin_dir};{env.get('PATH', '')}"
    return env


def _hdfs_executable(settings: Settings) -> str:
    if settings.hadoop_home:
        cmd_path = Path(settings.hadoop_home) / "bin" / ("hdfs.cmd" if os.name == "nt" else "hdfs")
        if cmd_path.exists():
            return str(cmd_path)
    return "hdfs.cmd" if os.name == "nt" else "hdfs"


def run_hdfs_cmd(args: List[str], settings: Optional[Settings] = None, timeout: int = 180) -> subprocess.CompletedProcess:
    cfg = settings or load_settings()
    exe = _hdfs_executable(cfg)
    full_cmd = [exe, *args]
    return subprocess.run(
        full_cmd,
        env=_hadoop_env(cfg),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )


def check_hdfs_status(settings: Optional[Settings] = None, timeout: float = 2.5) -> Dict[str, Any]:
    """Đọc nhanh trạng thái cụm HDFS qua NameNode JMX HTTP (port 9870) trong <0.5s, không cần khởi tạo JVM."""
    cfg = settings or load_settings()
    base_url = cfg.hdfs_web_url
    status: Dict[str, Any] = {
        "online": False,
        "namenode_uri": cfg.hdfs_namenode_uri,
        "web_url": base_url,
        "live_datanodes": 0,
        "dead_datanodes": 0,
        "capacity_gb": 0.0,
        "used_gb": 0.0,
        "free_gb": 0.0,
        "total_blocks": 0,
        "total_files": 0,
        "safemode": False,
        "datanode_hosts": [],
        "error": None,
    }
    try:
        resp = requests.get(
            f"{base_url}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState",
            timeout=timeout,
        )
        resp.raise_for_status()
        beans = resp.json().get("beans", [])
        if beans:
            b = beans[0]
            status["online"] = True
            status["live_datanodes"] = int(b.get("NumLiveDataNodes", 0))
            status["dead_datanodes"] = int(b.get("NumDeadDataNodes", 0))
            status["capacity_gb"] = round(float(b.get("CapacityTotal", 0)) / (1024**3), 2)
            status["used_gb"] = round(float(b.get("CapacityUsed", 0)) / (1024**3), 3)
            status["free_gb"] = round(float(b.get("CapacityRemaining", 0)) / (1024**3), 2)
            status["total_blocks"] = int(b.get("BlocksTotal", 0))
            status["total_files"] = int(b.get("FilesTotal", 0))
            fs_state = str(b.get("FSState", ""))
            status["safemode"] = "safe" in fs_state.lower()

        info_resp = requests.get(
            f"{base_url}/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo",
            timeout=timeout,
        )
        if info_resp.ok:
            info_beans = info_resp.json().get("beans", [])
            if info_beans:
                live_raw = info_beans[0].get("LiveNodes")
                if isinstance(live_raw, str) and live_raw.strip():
                    live_dict = json.loads(live_raw)
                    status["datanode_hosts"] = [
                        {
                            "node": host,
                            "xferaddr": meta.get("xferaddr", ""),
                            "used_mb": round(float(meta.get("usedSpace", 0)) / (1024**2), 2),
                            "num_blocks": int(meta.get("numBlocks", 0)),
                            "state": meta.get("adminState", "In Service"),
                        }
                        for host, meta in live_dict.items()
                    ]
    except Exception as exc:
        status["error"] = str(exc)
    return status


def inspect_parquet_file(local_path: str | Path) -> Dict[str, Any]:
    """Kiểm tra metadata và schema của file Parquet mà không cần nạp toàn bộ vào RAM."""
    path = Path(local_path)
    if not path.exists():
        raise FileNotFoundError(f"Không tìm thấy file Parquet: {path}")

    pf = pq.ParquetFile(path)
    cols = list(pf.schema_arrow.names)
    missing_core = REQUIRED_CORE_COLUMNS - set(cols)
    if missing_core:
        raise ValueError(
            f"File Parquet `{path.name}` thiếu cột định danh bắt buộc: {sorted(missing_core)}. "
            f"Các cột hiện có: {cols}"
        )

    missing_unified = [c for c in UNIFIED_COLUMNS if c not in cols]
    size_mb = round(path.stat().st_size / (1024 * 1024), 2)
    return {
        "file_name": path.name,
        "file_path": str(path.resolve()),
        "row_count": int(pf.metadata.num_rows),
        "num_row_groups": int(pf.metadata.num_row_groups),
        "size_mb": size_mb,
        "columns": cols,
        "is_exact_unified_schema": (missing_unified == []),
        "missing_optional_columns": missing_unified,
    }


def normalize_parquet_to_unified(
    local_path: str | Path,
    *,
    default_source_domain: str = "google_play",
    default_country: str = "vn",
    default_language: str = "vi",
) -> Path:
    """Nếu file Parquet nạp từ bên ngoài thiếu một vài cột phụ, tự chuẩn hóa về đúng 17 cột Unified Schema."""
    info = inspect_parquet_file(local_path)
    src_path = Path(local_path)
    if info["is_exact_unified_schema"]:
        return src_path

    df = pd.read_parquet(src_path)
    now_iso = datetime.now(timezone.utc).isoformat()
    if "source_domain" not in df.columns:
        df["source_domain"] = default_source_domain
    if "domain_type" not in df.columns:
        df["domain_type"] = df["source_domain"].map(
            lambda s: "e-commerce" if str(s) == "tiki" else "mobile_app"
        )
    if "country" not in df.columns:
        df["country"] = default_country
    if "language" not in df.columns:
        df["language"] = default_language
    if "source_review_id" not in df.columns:
        df["source_review_id"] = [f"ext_{i}" for i in range(len(df))]
    if "entity_key" not in df.columns:
        df["entity_key"] = [
            _stable_hash([s, c, iid])
            for s, c, iid in zip(df["source_domain"], df["country"], df["item_id"])
        ]
    if "record_id" not in df.columns:
        df["record_id"] = [
            _stable_hash([s, c, iid, rid])
            for s, c, iid, rid in zip(
                df["source_domain"], df["country"], df["item_id"], df["source_review_id"]
            )
        ]
    if "raw_text" not in df.columns and "review_text" in df.columns:
        df["raw_text"] = df["review_text"]
    if "collected_at" not in df.columns:
        df["collected_at"] = now_iso

    for col in UNIFIED_COLUMNS:
        if col not in df.columns:
            df[col] = None

    df = df[UNIFIED_COLUMNS]
    tmp_dir = Path(tempfile.gettempdir()) / "nhom12_normalized_parquet"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    out_path = tmp_dir / src_path.name
    df.to_parquet(out_path, index=False, compression="snappy")
    return out_path


def _hdfs_user() -> str:
    return os.getenv("HADOOP_USER_NAME") or os.getenv("USERNAME") or os.getenv("USER") or "ADMIN"


def ensure_hdfs_directories(settings: Optional[Settings] = None) -> None:
    cfg = settings or load_settings()
    user = _hdfs_user()
    dirs = [
        cfg.hdfs_bronze_path,
        cfg.hdfs_silver_path,
        cfg.hdfs_gold_path,
        cfg.hdfs_checkpoint_path,
    ]
    for d in dirs:
        url = f"{cfg.hdfs_web_url}/webhdfs/v1{d}"
        resp = requests.put(url, params={"op": "MKDIRS", "user.name": user}, timeout=30)
        if not resp.ok:
            raise RuntimeError(
                f"Không thể tạo thư mục `{d}` trên HDFS ({cfg.hdfs_web_url}): HTTP {resp.status_code} {resp.text}"
            )


def upload_parquet_to_hdfs(
    local_path: str | Path,
    *,
    dest_filename: Optional[str] = None,
    overwrite: bool = True,
    default_source_domain: str = "google_play",
    settings: Optional[Settings] = None,
) -> Dict[str, Any]:
    """Kiểm tra schema & đẩy 1 file Parquet bất kỳ lên HDFS Bronze qua WebHDFS (miễn nhiễm dấu cách đường dẫn Windows)."""
    cfg = settings or load_settings()
    file_info = inspect_parquet_file(local_path)
    ready_path = normalize_parquet_to_unified(
        local_path, default_source_domain=default_source_domain
    )

    ensure_hdfs_directories(cfg)
    target_name = dest_filename or Path(local_path).name
    if not target_name.endswith(".parquet"):
        target_name += ".parquet"
    hdfs_dest = f"{cfg.hdfs_bronze_path}/{target_name}"
    user = _hdfs_user()

    # Bước 1 WebHDFS: Gửi yêu cầu CREATE lên NameNode để nhận URL redirect tới DataNode
    create_url = f"{cfg.hdfs_web_url}/webhdfs/v1{hdfs_dest}"
    r1 = requests.put(
        create_url,
        params={
            "op": "CREATE",
            "overwrite": "true" if overwrite else "false",
            "user.name": user,
        },
        allow_redirects=False,
        timeout=30,
    )
    if r1.status_code not in (307, 201):
        raise RuntimeError(
            f"NameNode từ chối tạo file `{hdfs_dest}`: HTTP {r1.status_code} {r1.text}"
        )

    # Bước 2 WebHDFS: Stream thẳng nội dung file tới DataNode
    upload_url = r1.headers.get("Location")
    if not upload_url:
        raise RuntimeError(f"NameNode không trả về URL DataNode cho `{hdfs_dest}`.")

    def _stream_put(target_url: str) -> requests.Response:
        with Path(ready_path).open("rb") as fh:
            return requests.put(
                target_url,
                data=fh,
                headers={"Content-Type": "application/octet-stream"},
                timeout=600,
            )

    try:
        r2 = _stream_put(upload_url)
    except requests.exceptions.ConnectionError:
        # Nếu DataNode trả hostname nội bộ (vd .mshome.net) không phân giải được, thử lại qua host của NameNode
        parsed = urlparse(upload_url)
        netloc = f"{cfg.hdfs_host}:{parsed.port or 9864}"
        fallback_url = urlunparse(parsed._replace(netloc=netloc))
        r2 = _stream_put(fallback_url)

    if r2.status_code not in (200, 201):
        raise RuntimeError(
            f"Lỗi khi ghi file lên DataNode `{hdfs_dest}`: HTTP {r2.status_code} {r2.text}"
        )

    # Xác minh lại file thực sự đã có trên HDFS và tính chính xác số HDFS Block (128 MB/block)
    st_resp = requests.get(
        f"{cfg.hdfs_web_url}/webhdfs/v1{hdfs_dest}",
        params={"op": "GETFILESTATUS", "user.name": user},
        timeout=15,
    )
    st_resp.raise_for_status()
    fs_meta = st_resp.json().get("FileStatus", {})
    uploaded_bytes = int(fs_meta.get("length", 0))
    block_size = int(fs_meta.get("blockSize", 128 * 1024 * 1024))
    if uploaded_bytes <= 0:
        raise RuntimeError(f"File `{hdfs_dest}` trên HDFS có dung lượng 0 byte sau khi tải lên!")
    blocks_count = max(1, math.ceil(uploaded_bytes / max(block_size, 1)))

    return {
        "local_file": file_info["file_path"],
        "hdfs_uri": f"{cfg.hdfs_namenode_uri.rstrip('/')}{hdfs_dest}",
        "hdfs_path": hdfs_dest,
        "row_count": file_info["row_count"],
        "size_mb": round(uploaded_bytes / (1024 * 1024), 2),
        "hdfs_blocks": blocks_count,
        "normalized_schema": not file_info["is_exact_unified_schema"],
    }


def list_hdfs_bronze_files(settings: Optional[Settings] = None) -> List[Dict[str, Any]]:
    """Liệt kê danh sách các file Parquet hiện có trên tầng HDFS Bronze qua WebHDFS."""
    cfg = settings or load_settings()
    try:
        resp = requests.get(
            f"{cfg.hdfs_web_url}/webhdfs/v1{cfg.hdfs_bronze_path}",
            params={"op": "LISTSTATUS", "user.name": _hdfs_user()},
            timeout=10,
        )
        if not resp.ok:
            return []
        statuses = resp.json().get("FileStatuses", {}).get("FileStatus", [])
    except Exception:
        return []

    files: List[Dict[str, Any]] = []
    for item in statuses:
        name = str(item.get("pathSuffix", ""))
        if item.get("type") != "FILE" or not name.endswith(".parquet"):
            continue
        size_bytes = int(item.get("length", 0))
        mod_ms = int(item.get("modificationTime", 0))
        mod_str = (
            datetime.fromtimestamp(mod_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")
            if mod_ms
            else ""
        )
        files.append(
            {
                "file_name": name,
                "hdfs_path": f"{cfg.hdfs_bronze_path}/{name}",
                "size_mb": round(size_bytes / (1024 * 1024), 2),
                "modified": mod_str,
            }
        )
    return files


def get_hdfs_layer_breakdown(settings: Optional[Settings] = None, timeout: float = 2.5) -> Dict[str, Any]:
    """Đo nhanh dung lượng & số file của từng tầng (Bronze / Silver / Gold / Checkpoints) trên HDFS qua WebHDFS."""
    cfg = settings or load_settings()
    base = cfg.hdfs_base_dir.rstrip("/")
    targets = [
        ("Bronze (Raw Parquet)", f"{base}/bronze"),
        ("Silver (Cleaned + NLP)", f"{base}/silver"),
        ("Gold (Aggregated BI)", f"{base}/gold"),
        ("Checkpoints (Streaming)", f"{base}/checkpoints"),
    ]
    layers: List[Dict[str, Any]] = []
    total_mb = 0.0
    total_files = 0
    total_dirs = 0

    for label, path in targets:
        try:
            resp = requests.get(
                f"{cfg.hdfs_web_url}/webhdfs/v1{path}",
                params={"op": "GETCONTENTSUMMARY", "user.name": _hdfs_user()},
                timeout=timeout,
            )
            if resp.ok:
                cs = resp.json().get("ContentSummary", {})
                size_mb = round(float(cs.get("length", 0)) / (1024 * 1024), 3)
                f_cnt = int(cs.get("fileCount", 0))
                d_cnt = int(cs.get("directoryCount", 0))
                layers.append(
                    {
                        "Tầng dữ liệu": label,
                        "Đường dẫn HDFS": path,
                        "Dung lượng (MB)": size_mb,
                        "Số file": f_cnt,
                        "Số thư mục": d_cnt,
                    }
                )
                total_mb += size_mb
                total_files += f_cnt
                total_dirs += d_cnt
        except Exception:
            layers.append(
                {
                    "Tầng dữ liệu": label,
                    "Đường dẫn HDFS": path,
                    "Dung lượng (MB)": 0.0,
                    "Số file": 0,
                    "Số thư mục": 0,
                }
            )

    return {
        "layers": layers,
        "total_mb": round(total_mb, 3),
        "total_files": total_files,
        "total_dirs": total_dirs,
    }


def sync_all_local_crawled_parquets(settings: Optional[Settings] = None) -> List[Dict[str, Any]]:
    """Đẩy toàn bộ các file `*.parquet` trong `data/crawled/` và `data/incoming/` lên HDFS Bronze."""
    cfg = settings or load_settings()
    uploaded: List[Dict[str, Any]] = []
    for folder in (cfg.crawled_data_dir, cfg.incoming_data_dir):
        if not folder.exists():
            continue
        for p in sorted(folder.glob("*.parquet")):
            uploaded.append(upload_parquet_to_hdfs(p, settings=cfg))
    return uploaded


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Công cụ kiểm tra HDFS và nạp file Parquet (có sẵn hoặc ngoài luồng) lên HDFS Bronze."
    )
    parser.add_argument("--status", action="store_true", help="Kiểm tra nhanh trạng thái cụm HDFS.")
    parser.add_argument("--list", action="store_true", help="Liệt kê các file Parquet trên HDFS Bronze.")
    parser.add_argument("--file", type=Path, help="Đường dẫn 1 file .parquet cần nạp thêm vào HDFS Bronze.")
    parser.add_argument("--dest-name", default=None, help="Tên file lưu trên HDFS Bronze (tùy chọn).")
    parser.add_argument(
        "--sync-crawled",
        action="store_true",
        help="Tự động đẩy mọi file *.parquet trong data/crawled/ và data/incoming/ lên HDFS Bronze.",
    )
    args = parser.parse_args(argv)
    cfg = load_settings()

    if args.status:
        print(json.dumps(check_hdfs_status(cfg), ensure_ascii=False, indent=2))
        return 0
    if args.list:
        print(json.dumps(list_hdfs_bronze_files(cfg), ensure_ascii=False, indent=2))
        return 0
    if args.file:
        result = upload_parquet_to_hdfs(args.file, dest_filename=args.dest_name, settings=cfg)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    if args.sync_crawled:
        results = sync_all_local_crawled_parquets(cfg)
        print(json.dumps(results, ensure_ascii=False, indent=2))
        return 0

    parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
