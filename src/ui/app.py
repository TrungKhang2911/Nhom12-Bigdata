"""Hệ thống Web Tra cứu, Đánh giá Ứng dụng bằng NLP & Trực quan hóa Dữ liệu Lớn (Nhóm 12 - IT4931).

Gồm 4 phân hệ:
1. 🔍 Tra cứu & Bảng xếp hạng App (App Explorer & Market Map)
2. 📊 Hồ sơ Chấm điểm Chuyên sâu 1 App (NLP Scorecard, 8 Khía cạnh, Xu hướng ngày & Trình duyệt bình luận)
3. ⚡ Hạ tầng HDFS, Adaptive Streaming & Nạp Parquet Ngoài Luồng (1-Click Incremental ETL)
4. 🧪 Phòng thử nghiệm NLP SVM Trực tiếp (Live Vietnamese Sentiment & Aspect Playground)
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from config.settings import load_settings
from src.ingestion.hdfs_uploader import (
    check_hdfs_status,
    get_hdfs_layer_breakdown,
    inspect_parquet_file,
    list_hdfs_bronze_files,
    upload_parquet_to_hdfs,
)
from src.processing.nlp_pipeline import SentimentNLPPipeline
from src.serving.mongo_client import (
    check_kafka_status,
    check_mongo_status,
    get_bronze_file_manifest,
    trim_serving_reviews_per_app,
)
from src.serving.query_service import (
    get_app_daily_timeline,
    get_app_detail,
    get_persona_cluster_summary,
    get_recent_anomaly_alerts,
    get_streaming_activity_summary,
    get_system_overview,
    list_recent_pipeline_runs,
    query_app_reviews,
    search_apps,
)

SENTIMENT_COLORS = {
    "Positive": "#16a34a",
    "Neutral": "#eab308",
    "Negative": "#dc2626",
}

TIER_LABELS = {
    "hot_realtime": "🔥 Siêu nóng (<=30p)",
    "active": "⚡ Hoạt động (30p-6h)",
    "moderate": "🕒 Trung bình (6h-24h)",
    "dormant": "💤 Ít biến động (>1 ngày)",
    "high_volume": "🔥 Cao (>=100k)",
    "mid_volume": "⚡ Vừa (10k-100k)",
    "low_volume": "🕒 Nhỏ (<10k)",
}


VN_TZ = timezone(timedelta(hours=7))


def _format_vn_time(val: Any, default: str = "") -> str:
    """Chuyển timestamp UTC (datetime hoặc chuỗi ISO) sang giờ Việt Nam (UTC+7) để hiển thị."""
    if val is None or val == "":
        return default
    dt: Optional[datetime] = None
    if isinstance(val, datetime):
        dt = val if val.tzinfo else val.replace(tzinfo=timezone.utc)
    elif isinstance(val, str):
        txt = val.strip()
        if not txt:
            return default
        try:
            parsed = datetime.fromisoformat(txt.replace("Z", "+00:00"))
            dt = parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        except ValueError:
            return txt[:19]
    else:
        return str(val)[:19]
    return dt.astimezone(VN_TZ).strftime("%Y-%m-%d %H:%M:%S")


def _pick_local_parquet_dialog() -> str:
    """Mở hộp thoại Windows File Explorer gốc để chọn nhanh file .parquet cục bộ (không cần copy file lớn qua trình duyệt)."""
    code = (
        "import tkinter as tk; from tkinter import filedialog; "
        "r = tk.Tk(); r.withdraw(); r.attributes('-topmost', True); "
        "p = filedialog.askopenfilename(title='Chon file Parquet can nap vao HDFS & MongoDB', "
        "filetypes=[('Parquet files', '*.parquet'), ('All files', '*.*')]); "
        "r.destroy(); print(p or '')"
    )
    try:
        res = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=120,
        )
        return (res.stdout or "").strip()
    except Exception:
        return ""


def _format_interval(minutes: int) -> str:
    m = max(1, int(minutes or 1))
    if m < 60:
        return f"{m} phút"
    if m < 1440:
        return f"{m / 60:.1f} giờ"
    return f"{m / 1440:.1f} ngày"


def _is_streamlit_context() -> bool:
    try:
        from streamlit.runtime.scriptrunner import get_script_run_ctx

        return get_script_run_ctx() is not None
    except Exception:
        return False


@st.cache_resource(show_spinner=False)
def _load_nlp_engine(model_path: str) -> SentimentNLPPipeline:
    return SentimentNLPPipeline(model_path=model_path)


def _render_Explorer_tab() -> None:
    try:
        overview = get_system_overview()
    except Exception as exc:
        st.error(
            f"Chưa kết nối được MongoDB Local (`{exc}`). "
            "Hãy bật `docker compose up -d mongodb`, chạy `python init_mongo.py` "
            "hoặc sang tab **⚡ Hạ tầng HDFS & Nạp Dữ liệu** để nạp dữ liệu từ HDFS."
        )
        return

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Ứng dụng & Sản phẩm", f"{overview['total_apps']:,}")
    k2.metric("Tổng đánh giá", f"{overview['total_reviews']:,}")
    k3.metric(
        "Bình luận hợp lệ",
        f"{overview['valid_reviews']:,}",
        delta=f"Lọc {overview['noise_reviews']:,} nhiễu",
        delta_color="off",
    )
    k4.metric("Điểm sao TB", f"{overview['overall_avg_rating']:.2f} / 5.0")
    k5.metric("Tích cực (NLP)", f"{overview['overall_pos_pct']:.1f}%")

    if overview["total_apps"] == 0:
        st.info(
            "Kho Serving MongoDB hiện chưa có dữ liệu đã xử lý. "
            "Hãy chuyển sang tab **⚡ Hạ tầng HDFS, Streaming & Nạp Dữ liệu** để đẩy `google_play.parquet` "
            "lên HDFS và chạy PySpark Batch NLP!"
        )
        return

    # Phân cụm K-Means & Cảnh báo bão tiêu cực (Data Mining Insights)
    try:
        clusters = get_persona_cluster_summary()
        anomaly_alerts = get_recent_anomaly_alerts(limit=10)
    except Exception:
        clusters = []
        anomaly_alerts = []

    if clusters or anomaly_alerts:
        with st.expander("Phân cụm K-Means & Cảnh báo Bão Tiêu cực", expanded=False):
            dm_c1, dm_c2 = st.columns([1.25, 1.0])
            with dm_c1:
                st.markdown("**Phân bổ Cụm K-Means**")
                if clusters:
                    c_df = pd.DataFrame(
                        [
                            {
                                "Cụm K-Means": c.get("cluster_label") or c.get("cluster_code"),
                                "Số App": int(c.get("app_count", 0)),
                                "Sao TB": float(c.get("avg_rating", 0.0)),
                                "Trust Score": float(c.get("avg_trust_score", 0.0)),
                                "% Khen": float(c.get("avg_pos_pct", 0.0)),
                                "% Chê": float(c.get("avg_neg_pct", 0.0)),
                            }
                            for c in clusters
                        ]
                    )
                    st.dataframe(c_df, use_container_width=True, hide_index=True)
                else:
                    st.info("Chưa có dữ liệu phân cụm K-Means. Hãy chạy Data Mining ở Tab Quản trị.")
            with dm_c2:
                st.markdown("**Top 10 Cảnh báo Bão Tiêu cực**")
                if anomaly_alerts:
                    a_rows = []
                    for doc in anomaly_alerts:
                        anom = (doc.get("data_mining") or {}).get("anomaly_summary") or {}
                        sc_a = doc.get("scorecard") or {}
                        a_rows.append(
                            {
                                "Ứng dụng": doc.get("item_name") or doc.get("item_id"),
                                "Ngày bão mới nhất": anom.get("latest_anomaly_date", ""),
                                "Số ngày bão": int(anom.get("anomaly_days_count", 0)),
                                "Max Z-Score": round(float(anom.get("max_zscore", 0.0)), 2),
                                "% Chê": round(float(sc_a.get("neg_pct", 0.0)), 1),
                            }
                        )
                    st.dataframe(pd.DataFrame(a_rows), use_container_width=True, hide_index=True)
                else:
                    st.info("Chưa phát hiện cảnh báo bất thường nào.")

    st.divider()
    f1, f2, f3, f4, f5 = st.columns([2.1, 1.0, 1.1, 1.35, 1.35])
    with f1:
        q = st.text_input(
            "Tìm kiếm",
            placeholder="Tên app, sản phẩm, package ID hoặc nhà phát triển...",
        )
    with f2:
        plat_opts = ["all", *overview["platforms"]]
        sel_plat = st.selectbox(
            "Nền tảng",
            options=plat_opts,
            format_func=lambda x: "Tất cả nền tảng" if x == "all" else x,
        )
    with f3:
        cat_opts = ["all", *overview["categories"]]
        sel_cat = st.selectbox(
            "Thể loại",
            options=cat_opts,
            format_func=lambda x: "Tất cả thể loại" if x == "all" else x,
        )
    with f4:
        cluster_map = {c["cluster_code"]: f"{c['cluster_label']} ({c['app_count']:,})" for c in clusters if c.get("cluster_code")}
        cluster_opts = ["all", *list(cluster_map.keys())]
        sel_cluster = st.selectbox(
            "🧠 Cụm K-Means",
            options=cluster_opts,
            format_func=lambda x: "Tất cả cụm K-Means" if x == "all" else cluster_map.get(x, x),
        )
    with f5:
        sort_by = st.selectbox(
            "Sắp xếp theo",
            options=["total_reviews", "trust_score", "pos_pct", "neg_pct", "avg_rating", "gap"],
            format_func=lambda k: {
                "total_reviews": "📈 Nhiều đánh giá nhất",
                "trust_score": "🏆 Điểm Tin Cậy NLP cao nhất",
                "pos_pct": "😊 Tỷ lệ Khen (Positive) cao nhất",
                "neg_pct": "⚠️ Tỷ lệ Chê (Negative) cao nhất",
                "avg_rating": "⭐ Điểm sao cao nhất",
                "gap": "🔍 Độ lệch Sao - Lời lớn nhất",
            }[k],
        )

    apps = search_apps(
        query=q,
        source_domain=sel_plat,
        category=sel_cat,
        cluster_code=sel_cluster,
        sort_by=sort_by,
        limit=200,
    )

    if not apps:
        st.warning("Không tìm thấy ứng dụng nào khớp bộ lọc.")
        return

    # Thanh đề xuất nhanh ngay dưới ô tìm kiếm khi người dùng gõ >= 2 ký tự
    if len((q or "").strip()) >= 2:
        top_suggestions = apps[:5]
        st.caption(f"💡 Đề xuất nhanh cho **`{q.strip()}`** ({len(apps)} kết quả khớp — chọn nhanh 1 App):")
        sug_cols = st.columns(len(top_suggestions))
        for idx, sug in enumerate(top_suggestions):
            s_sc = sug.get("scorecard", {})
            s_name = sug.get("item_name") or sug["item_id"]
            s_plat = "App Store" if sug.get("source_domain") == "app_store" else sug.get("source_domain", "GP")
            with sug_cols[idx]:
                with st.container(border=True):
                    st.markdown(f"**{s_name[:28]}**  \n`{s_plat}` • ⭐ {float(s_sc.get('avg_rating', 0)):.2f} • 🏆 {float(s_sc.get('trust_score', 0)):.1f}")
                    if st.button("Xem chi tiết", key=f"sug_pick_{sug['_id']}", use_container_width=True):
                        st.session_state["selected_entity_key"] = sug["_id"]
                        st.toast(f"Đã chọn {s_name}! Bấm sang Tab '📊 Hồ sơ Đánh giá 1 App' để xem chi tiết.")

    rows = []
    for a in apps:
        sc = a.get("scorecard", {})
        st_meta = a.get("streaming", {})
        persona = (a.get("data_mining") or {}).get("persona") or {}
        rows.append(
            {
                "entity_key": a["_id"],
                "Tên Ứng dụng": a.get("item_name") or a["item_id"],
                "Package / ID": a["item_id"],
                "Cụm K-Means": persona.get("cluster_label") or "Chưa phân cụm",
                "Thể loại": a.get("category") or "Khác",
                "Nhà phát triển": a.get("brand_or_developer") or "",
                "Tổng đánh giá": int(sc.get("total_reviews", 0)),
                "BL có chữ hợp lệ": int(sc.get("valid_reviews", 0)),
                "Sao TB": float(sc.get("avg_rating", 0.0)),
                "Điểm Tin Cậy NLP": float(sc.get("trust_score", 0.0)),
                "% Tích cực": float(sc.get("pos_pct", 0.0)),
                "% Trung tính": float(sc.get("neu_pct", 0.0)),
                "% Tiêu cực": float(sc.get("neg_pct", 0.0)),
                "Độ lệch Sao-Lời": float(sc.get("rating_sentiment_gap", 0.0)),
                "Chu kỳ Stream (phút)": int(st_meta.get("adaptive_interval_minutes", 120)),
            }
        )
    df_apps = pd.DataFrame(rows)

    c_chart, c_pick = st.columns([2.2, 1.0])
    with c_chart:
        st.subheader("Tương quan Điểm Sao & Tỷ lệ Tích cực (NLP)")
        fig_scatter = px.scatter(
            df_apps,
            x="Sao TB",
            y="% Tích cực",
            size="Tổng đánh giá",
            color="Điểm Tin Cậy NLP",
            hover_name="Tên Ứng dụng",
            hover_data=["Thể loại", "BL có chữ hợp lệ", "% Tiêu cực", "Độ lệch Sao-Lời"],
            color_continuous_scale="RdYlGn",
            size_max=48,
            height=380,
        )
        fig_scatter.update_layout(
            margin=dict(l=10, r=10, t=20, b=10),
            xaxis_title="Điểm Sao Trung Bình (1 - 5★)",
            yaxis_title="Tỷ lệ Bình luận Tích cực qua NLP (%)",
        )
        st.plotly_chart(fig_scatter, use_container_width=True)

    with c_pick:
        st.subheader("Xem nhanh hồ sơ")
        selected_name = st.selectbox(
            "Chọn ứng dụng để mở Hồ sơ Chuyên sâu",
            options=df_apps["entity_key"].tolist(),
            format_func=lambda ek: df_apps.loc[df_apps["entity_key"] == ek, "Tên Ứng dụng"].iloc[0],
        )
        sel_row = df_apps[df_apps["entity_key"] == selected_name].iloc[0]
        st.markdown(
            f"**{sel_row['Tên Ứng dụng']}** (`{sel_row['Package / ID']}`)  \n"
            f"- Thể loại: **{sel_row['Thể loại']}**  \n"
            f"- Tổng đánh giá: **{sel_row['Tổng đánh giá']:,}** (*{sel_row['BL có chữ hợp lệ']:,} BL hợp lệ*)  \n"
            f"- Điểm sao: **{sel_row['Sao TB']:.2f}★** | Trust Score: **{sel_row['Điểm Tin Cậy NLP']:.1f}/100**  \n"
            f"- Cảm xúc: 🟢 **{sel_row['% Tích cực']:.1f}%** • 🟡 **{sel_row['% Trung tính']:.1f}%** • 🔴 **{sel_row['% Tiêu cực']:.1f}%**"
        )
        if st.button("📊 Mở Hồ sơ Đánh giá Chuyên sâu ở Tab 2", type="primary", use_container_width=True):
            st.session_state["selected_entity_key"] = selected_name
            st.toast(f"Đã chọn {sel_row['Tên Ứng dụng']}! Hãy bấm sang Tab '📊 Hồ sơ Đánh giá 1 App' bên trên.")

    st.subheader(f"Bảng xếp hạng ({len(df_apps)} kết quả)")
    st.dataframe(
        df_apps.drop(columns=["entity_key"]),
        use_container_width=True,
        hide_index=True,
    )


def _render_app_detail_tab() -> None:
    try:
        apps = search_apps(sort_by="total_reviews", limit=500)
    except Exception as exc:
        st.error(f"Không thể đọc dữ liệu từ MongoDB: {exc}")
        return

    if not apps:
        st.info("Chưa có ứng dụng nào trong MongoDB Serving. Hãy nạp dữ liệu ở Tab 3 trước.")
        return

    key_to_label = {
        a["_id"]: f"{a.get('item_name') or a['item_id']} ({a['item_id']}) — {a.get('scorecard', {}).get('total_reviews', 0):,} reviews"
        for a in apps
    }
    keys = list(key_to_label.keys())
    default_idx = 0
    saved_key = st.session_state.get("selected_entity_key")
    if saved_key in keys:
        default_idx = keys.index(saved_key)

    chosen_key = st.selectbox(
        "📱 Chọn Ứng dụng cần phân tích chuyên sâu",
        options=keys,
        index=default_idx,
        format_func=lambda k: key_to_label[k],
    )
    st.session_state["selected_entity_key"] = chosen_key

    detail = get_app_detail(chosen_key)
    if not detail:
        st.warning("Không tìm thấy dữ liệu chi tiết.")
        return

    sc = detail.get("scorecard", {})
    st_meta = detail.get("streaming", {})

    st.markdown(
        f"## {detail.get('item_name') or detail['item_id']}  "
        f"`{detail['item_id']}`"
    )
    st.caption(
        f"Nền tảng: **{detail.get('source_domain')}** • Thể loại: **{detail.get('category') or 'N/A'}** • "
        f"Nhà phát triển: **{detail.get('brand_or_developer') or 'N/A'}** • "
        f"Chu kỳ tự cập nhật Streaming: **{st_meta.get('adaptive_interval_minutes', 120)} phút/lần**"
    )

    dm = detail.get("data_mining") or {}
    persona = dm.get("persona") or {}
    anom_sum = dm.get("anomaly_summary") or {}
    if persona or (anom_sum.get("anomaly_days_count", 0) > 0):
        b1, b2 = st.columns([1.2, 1.0])
        with b1:
            if persona:
                p_label = persona.get("cluster_label") or persona.get("cluster_code") or "N/A"
                p_code = persona.get("cluster_code") or ""
                st.info(f"🧠 **Chân dung K-Means:** **{p_label}** (`{p_code}`)")
        with b2:
            anom_days = int(anom_sum.get("anomaly_days_count", 0))
            if anom_days > 0:
                st.warning(
                    f"🚨 **Cảnh báo Bão Tiêu cực:** Phát hiện **{anom_days} ngày** bất thường "
                    f"(gần nhất: `{anom_sum.get('latest_anomaly_date', 'N/A')}`, Max Z-Score: `{float(anom_sum.get('max_zscore', 0)):.2f}`)"
                )

    m1, m2, m3, m4, m5 = st.columns(5)
    m1.metric("⭐ Điểm Sao TB", f"{sc.get('avg_rating', 0.0):.2f} / 5.0", f"{sc.get('total_reviews', 0):,} lượt đánh giá")
    m2.metric("🏆 Điểm Tin Cậy NLP", f"{sc.get('trust_score', 0.0):.1f} / 100")
    m3.metric("🟢 Tích cực (Khen)", f"{sc.get('pos_pct', 0.0):.1f}%", f"{sc.get('pos_count', 0):,} bình luận")
    m4.metric("🔴 Tiêu cực (Phàn nàn)", f"{sc.get('neg_pct', 0.0):.1f}%", f"{sc.get('neg_count', 0):,} bình luận", delta_color="inverse")
    gap = float(sc.get("rating_sentiment_gap", 0.0))
    gap_note = "Sao cao hơn lời bình" if gap > 10 else ("Lời bình tích cực hơn sao" if gap < -10 else "Sao & lời khớp nhau")
    m5.metric("⚖️ Độ lệch Sao - Lời", f"{gap:+.1f} điểm", gap_note, delta_color="off")

    st.divider()
    col_q, col_asp = st.columns([1.05, 1.45])

    with col_q:
        st.subheader("🧹 Chất lượng & Cảm xúc Bình luận")
        q_rows = [
            {"Nhóm": "🟢 Hợp lệ - Tích cực", "Số lượng": int(sc.get("pos_count", 0)), "Màu": "#16a34a"},
            {"Nhóm": "🟡 Hợp lệ - Trung tính", "Số lượng": int(sc.get("neu_count", 0)), "Màu": "#eab308"},
            {"Nhóm": "🔴 Hợp lệ - Tiêu cực", "Số lượng": int(sc.get("neg_count", 0)), "Màu": "#dc2626"},
            {"Nhóm": "⚪ Chấm sao không viết chữ", "Số lượng": int(sc.get("empty_reviews", 0)), "Màu": "#94a3b8"},
            {"Nhóm": "😀 Chỉ thả Emoji", "Số lượng": int(sc.get("emoji_reviews", 0)), "Màu": "#38bdf8"},
            {
                "Nhóm": "🚫 Spam / Gõ phím rác / Lệch ngành",
                "Số lượng": int(sc.get("spam_reviews", 0)) + int(sc.get("off_topic_reviews", 0)),
                "Màu": "#64748b",
            },
        ]
        q_df = pd.DataFrame([r for r in q_rows if r["Số lượng"] > 0])
        if not q_df.empty:
            fig_pie = px.pie(
                q_df,
                names="Nhóm",
                values="Số lượng",
                hole=0.45,
                color="Nhóm",
                color_discrete_map={r["Nhóm"]: r["Màu"] for r in q_rows},
                height=360,
            )
            fig_pie.update_layout(margin=dict(l=10, r=10, t=20, b=10))
            st.plotly_chart(fig_pie, use_container_width=True)

    with col_asp:
        st.subheader("🧭 Đánh giá theo 8 Khía cạnh (Aspect-Based Sentiment)")
        aspects = detail.get("aspects") or []
        if aspects:
            asp_df = pd.DataFrame(aspects)
            fig_asp = go.Figure()
            fig_asp.add_trace(
                go.Bar(
                    y=asp_df["aspect"],
                    x=asp_df["pos_count"],
                    name="Tích cực (Khen)",
                    orientation="h",
                    marker_color="#16a34a",
                )
            )
            fig_asp.add_trace(
                go.Bar(
                    y=asp_df["aspect"],
                    x=asp_df["neu_count"],
                    name="Trung tính (Góp ý nhẹ)",
                    orientation="h",
                    marker_color="#eab308",
                )
            )
            fig_asp.add_trace(
                go.Bar(
                    y=asp_df["aspect"],
                    x=asp_df["neg_count"],
                    name="Tiêu cực (Báo lỗi / Chê)",
                    orientation="h",
                    marker_color="#dc2626",
                )
            )
            fig_asp.update_layout(
                barmode="stack",
                height=360,
                margin=dict(l=10, r=10, t=20, b=10),
                yaxis=dict(autorange="reversed"),
                xaxis_title="Số lượt đề cập trong bình luận",
                legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
            )
            st.plotly_chart(fig_asp, use_container_width=True)
        else:
            st.info("Chưa có dữ liệu bóc tách khía cạnh cho ứng dụng này.")

    # Cụm từ Khen / Chê nổi bật (N-gram Data Mining)
    top_pos_p = dm.get("top_pos_phrases") or []
    top_neg_p = dm.get("top_neg_phrases") or []
    if top_pos_p or top_neg_p:
        st.subheader("💬 Cụm từ Khen & Chê Nổi bật (N-gram Mining)")
        ng1, ng2 = st.columns(2)
        with ng1:
            st.markdown("**🟢 Người dùng hay khen:**")
            if top_pos_p:
                pos_tags = "  ".join(
                    [f"`{p.get('phrase', '')}` ({int(p.get('count', 0))})" for p in top_pos_p[:10]]
                )
                st.markdown(pos_tags)
            else:
                st.caption("Chưa có cụm từ tích cực nổi bật.")
        with ng2:
            st.markdown("**🔴 Người dùng hay phàn nàn:**")
            if top_neg_p:
                neg_tags = "  ".join(
                    [f"`{p.get('phrase', '')}` ({int(p.get('count', 0))})" for p in top_neg_p[:10]]
                )
                st.markdown(neg_tags)
            else:
                st.caption("Chưa có cụm từ phàn nàn nổi bật.")

    # Biểu đồ diễn biến theo thời gian (mặc định: Tích lũy mượt, có nút chuyển sang Theo ngày)
    st.subheader("📈 Diễn biến Lượng Đánh giá & Tỷ lệ Phàn nàn theo Thời gian")
    timeline = get_app_daily_timeline(chosen_key, limit_days=365)
    if timeline:
        tl_df = pd.DataFrame(timeline)
        tl_mode = st.radio(
            "Chế độ hiển thị biểu đồ",
            options=["cumulative", "daily"],
            format_func=lambda x: "📈 Tích lũy (Mượt, dễ nhìn xu hướng)" if x == "cumulative" else "📅 Chi tiết từng ngày",
            horizontal=True,
            key="app_timeline_mode",
        )
        fig_tl = go.Figure()
        if tl_mode == "cumulative":
            tl_df["cum_pos"] = tl_df["pos_count"].fillna(0).cumsum()
            tl_df["cum_neu"] = tl_df["neu_count"].fillna(0).cumsum()
            tl_df["cum_neg"] = tl_df["neg_count"].fillna(0).cumsum()
            tl_df["cum_valid"] = tl_df["valid_count"].fillna(0).cumsum().clip(lower=1)
            tl_df["cum_neg_rate"] = (tl_df["cum_neg"] * 100.0 / tl_df["cum_valid"]).round(1)

            fig_tl.add_trace(
                go.Scatter(
                    x=tl_df["date"],
                    y=tl_df["cum_pos"],
                    name="Tích cực (tích lũy)",
                    mode="lines",
                    stackgroup="one",
                    line=dict(width=0.5, color="#16a34a"),
                    fillcolor="rgba(22, 163, 74, 0.35)",
                    yaxis="y1",
                )
            )
            fig_tl.add_trace(
                go.Scatter(
                    x=tl_df["date"],
                    y=tl_df["cum_neu"],
                    name="Trung tính (tích lũy)",
                    mode="lines",
                    stackgroup="one",
                    line=dict(width=0.5, color="#eab308"),
                    fillcolor="rgba(234, 179, 8, 0.35)",
                    yaxis="y1",
                )
            )
            fig_tl.add_trace(
                go.Scatter(
                    x=tl_df["date"],
                    y=tl_df["cum_neg"],
                    name="Tiêu cực (tích lũy)",
                    mode="lines",
                    stackgroup="one",
                    line=dict(width=0.5, color="#dc2626"),
                    fillcolor="rgba(220, 38, 38, 0.35)",
                    yaxis="y1",
                )
            )
            fig_tl.add_trace(
                go.Scatter(
                    x=tl_df["date"],
                    y=tl_df["cum_neg_rate"],
                    name="% Tiêu cực tích lũy",
                    mode="lines",
                    line=dict(color="#991b1b", width=2.5),
                    yaxis="y2",
                )
            )
            fig_tl.update_layout(
                height=360,
                margin=dict(l=10, r=10, t=20, b=10),
                hovermode="x unified",
                yaxis=dict(title="Tổng bình luận tích lũy"),
                yaxis2=dict(title="% Tiêu cực tích lũy", overlaying="y", side="right", range=[0, 100]),
                legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
            )
        else:
            tl_df["neg_rate"] = (
                tl_df["neg_count"] * 100.0 / tl_df["valid_count"].clip(lower=1)
            ).round(1)
            fig_tl.add_trace(
                go.Bar(
                    x=tl_df["date"],
                    y=tl_df["review_count"],
                    name="Tổng lượt đánh giá / ngày",
                    marker_color="#93c5fd",
                    yaxis="y1",
                )
            )
            fig_tl.add_trace(
                go.Scatter(
                    x=tl_df["date"],
                    y=tl_df["neg_rate"],
                    name="% Bình luận Tiêu cực / ngày",
                    mode="lines",
                    line=dict(color="#dc2626", width=2),
                    yaxis="y2",
                )
            )
            if "is_anomaly" in tl_df.columns:
                anom_df = tl_df[tl_df["is_anomaly"] == True]
                if not anom_df.empty:
                    fig_tl.add_trace(
                        go.Scatter(
                            x=anom_df["date"],
                            y=anom_df["neg_rate"],
                            name="🚨 Ngày bão tiêu cực (Anomaly)",
                            mode="markers",
                            marker=dict(color="#991b1b", size=10, symbol="diamond"),
                            yaxis="y2",
                        )
                    )
            fig_tl.update_layout(
                height=340,
                margin=dict(l=10, r=10, t=20, b=10),
                hovermode="x unified",
                yaxis=dict(title="Số đánh giá / ngày"),
                yaxis2=dict(title="% Tiêu cực", overlaying="y", side="right", range=[0, 100]),
                legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
            )
        st.plotly_chart(fig_tl, use_container_width=True)
    else:
        st.caption("Chưa có dữ liệu chuỗi thời gian theo ngày.")

    st.divider()
    st.subheader("💬 Trình duyệt Bình luận Thực tế của Khách hàng")
    rf1, rf2, rf3, rf4 = st.columns([1.1, 1.3, 1.6, 1.2])
    with rf1:
        f_sent = st.selectbox(
            "Nhãn cảm xúc NLP",
            options=["all", "Negative", "Neutral", "Positive"],
            format_func=lambda s: {
                "all": "Tất cả cảm xúc",
                "Negative": "🔴 Tiêu cực (Tìm lỗi)",
                "Neutral": "🟡 Trung tính (Góp ý)",
                "Positive": "🟢 Tích cực (Khen)",
            }[s],
        )
    with rf2:
        asp_names = ["all", *[a["aspect"] for a in (detail.get("aspects") or [])]]
        f_asp = st.selectbox(
            "Khía cạnh đề cập",
            options=asp_names,
            format_func=lambda a: "Tất cả khía cạnh" if a == "all" else a,
        )
    with rf3:
        f_kw = st.text_input("Từ khóa trong bình luận", placeholder="VD: lag, văng, quảng cáo, pin, nạp...")
    with rf4:
        f_sort = st.selectbox(
            "Ưu tiên hiển thị",
            options=["helpful_votes", "newest", "lowest_score", "highest_score"],
            format_func=lambda s: {
                "helpful_votes": "👍 Nhiều lượt hữu ích nhất",
                "newest": "🕒 Mới nhất",
                "lowest_score": "😡 Gay gắt nhất",
                "highest_score": "😍 Hài lòng nhất",
            }[s],
        )

    revs = query_app_reviews(
        chosen_key,
        sentiment_label=f_sent,
        aspect=f_asp,
        quality_only=True,
        keyword=f_kw,
        sort_by=f_sort,
        limit=50,
    )
    if not revs:
        st.info("Không có bình luận nào khớp bộ lọc hiện tại.")
    else:
        st.caption(f"Đang hiển thị **{len(revs)}** bình luận tiêu biểu nhất:")
        for r in revs:
            lbl = r.get("sentiment_label") or "Neutral"
            badge = {"Positive": "🟢 Positive", "Neutral": "🟡 Neutral", "Negative": "🔴 Negative"}.get(lbl, lbl)
            stars = "⭐" * int(round(float(r.get("rating") or 0)))
            asp_tags = ", ".join(
                f"`{a.get('aspect')} ({a.get('sentiment')})`"
                for a in (r.get("aspects") or [])
                if isinstance(a, dict) and a.get("aspect") != "chung"
            )
            with st.container(border=True):
                st.markdown(
                    f"**{r.get('user_name') or 'Người dùng ẩn danh'}** • {stars} (`{r.get('rating')}`) • "
                    f"**{badge}** (*score={r.get('sentiment_score', 0.5):.2f}*) • "
                    f"👍 `{r.get('helpful_votes', 0)}` • 🕒 `{_format_vn_time(r.get('review_time'))}`"
                )
                st.write(r.get("raw_text") or "")
                if asp_tags:
                    st.caption(f"Khía cạnh bóc tách: {asp_tags}")


def _render_ops_and_ingest_tab() -> None:
    cfg = load_settings()

    # =========================================================================
    # 1. TRẠNG THÁI 3 DỊCH VỤ HẠ TẦNG (HDFS • KAFKA • MONGODB)
    # =========================================================================
    st.subheader("1. Trạng thái Hạ tầng")
    hdfs_st = check_hdfs_status(cfg)
    kafka_st = check_kafka_status(cfg.kafka_bootstrap_servers)
    mongo_st = check_mongo_status()

    s1, s2, s3 = st.columns(3)
    with s1:
        with st.container(border=True):
            st.markdown(
                f"#### Hadoop HDFS — " + ("🟢 **ONLINE**" if hdfs_st["online"] else "🔴 **OFFLINE**")
            )
            st.caption(f"URI: `{hdfs_st['namenode_uri']}` • Web: {hdfs_st['web_url']}")
            if hdfs_st["online"]:
                a1, a2, a3 = st.columns(3)
                a1.metric("Live Nodes", hdfs_st["live_datanodes"])
                a2.metric("Blocks", f"{hdfs_st['total_blocks']:,}")
                a3.metric("Trống", f"{hdfs_st['free_gb']:.0f} GB")
            else:
                st.warning("Chưa bật HDFS (`start-dfs.cmd`)")

    with s2:
        with st.container(border=True):
            st.markdown(
                f"#### Apache Kafka — " + ("🟢 **ONLINE**" if kafka_st["online"] else "🔴 **OFFLINE**")
            )
            st.caption(f"Broker: `{kafka_st['broker']}` • Topic: `{kafka_st['topic']}`")
            if kafka_st["online"]:
                st.success("Sẵn sàng nhận & phát luồng Streaming")
            else:
                st.warning("Chưa bật Kafka (`docker compose up -d kafka`)")

    with s3:
        with st.container(border=True):
            st.markdown(
                f"#### MongoDB Local — " + ("🟢 **ONLINE**" if mongo_st["online"] else "🔴 **OFFLINE**")
            )
            st.caption(f"DB: `{mongo_st['database']}` • `{mongo_st['uri_masked']}`")
            if mongo_st["online"]:
                st_disk = mongo_st.get("storage") or {}
                b1, b2, b3 = st.columns(3)
                b1.metric("Apps", f"{mongo_st['counts'].get('entities', 0):,}")
                b2.metric("Reviews", f"{mongo_st['counts'].get('reviews', 0):,}")
                b3.metric("Đĩa+Idx", f"{st_disk.get('total_disk_mb', 0):.1f} MB")
            else:
                st.warning("Chưa bật MongoDB (`docker compose up -d mongodb`)")

    if hdfs_st["online"] and hdfs_st["datanode_hosts"]:
        with st.expander(f"🖥️ Chi tiết các DataNode đang kết nối ({len(hdfs_st['datanode_hosts'])} node — sẵn sàng mở rộng Tailscale)"):
            st.dataframe(pd.DataFrame(hdfs_st["datanode_hosts"]), use_container_width=True, hide_index=True)

    # =========================================================================
    # 2. THÔNG TIN DỮ LIỆU & DUNG LƯỢNG CÁC TẦNG (LOCAL • HDFS 3 TẦNG • MONGODB)
    # =========================================================================
    st.divider()
    st.subheader("2. Dung lượng các Tầng Lưu trữ")

    local_parquets: List[Dict[str, Any]] = []
    local_total_mb = 0.0
    local_total_rows = 0
    for folder in (cfg.crawled_data_dir, cfg.incoming_data_dir):
        if folder.exists():
            for p in sorted(folder.glob("*.parquet")):
                try:
                    info = inspect_parquet_file(p)
                    local_parquets.append(
                        {
                            "Thư mục": str(folder),
                            "Tên file": info["file_name"],
                            "Số dòng": info["row_count"],
                            "Dung lượng (MB)": info["size_mb"],
                        }
                    )
                    local_total_mb += info["size_mb"]
                    local_total_rows += info["row_count"]
                except Exception:
                    pass

    hdfs_layers = get_hdfs_layer_breakdown(cfg) if hdfs_st["online"] else {"layers": [], "total_mb": 0.0, "total_files": 0}
    mongo_storage = mongo_st.get("storage") or {}

    v1, v2, v3, v4 = st.columns(4)
    v1.metric("📂 Local Parquet (Thô)", f"{local_total_mb:.2f} MB", f"{local_total_rows:,} dòng")
    v2.metric(
        "🐘 Tổng HDFS Data Lake",
        f"{hdfs_layers['total_mb']:.2f} MB",
        f"{hdfs_layers['total_files']:,} file (3 tầng)",
    )
    v3.metric(
        "🍃 MongoDB Logic (BSON)",
        f"{mongo_storage.get('data_mb', 0.0):.2f} MB",
        f"{mongo_storage.get('objects', 0):,} documents",
    )
    v4.metric(
        "💿 MongoDB Thực trên đĩa",
        f"{mongo_storage.get('total_disk_mb', 0.0):.2f} MB",
        f"Data {mongo_storage.get('disk_mb', 0.0):.1f} + Idx {mongo_storage.get('index_mb', 0.0):.1f} MB",
    )

    col_hdfs_tbl, col_mongo_tbl = st.columns(2)
    with col_hdfs_tbl:
        st.markdown("**🐘 Chi tiết 3 Tầng HDFS (`/nhom12`)**")
        if hdfs_layers["layers"]:
            st.dataframe(pd.DataFrame(hdfs_layers["layers"]), use_container_width=True, hide_index=True)
        else:
            st.info("Bật HDFS để xem dung lượng chi tiết từng tầng Bronze / Silver / Gold.")

    with col_mongo_tbl:
        st.markdown("**🍃 Chi tiết từng Collection trong MongoDB**")
        if mongo_st.get("collections"):
            st.dataframe(pd.DataFrame(mongo_st["collections"]), use_container_width=True, hide_index=True)
        else:
            st.info("Bật MongoDB để xem chi tiết từng collection.")

    # Biểu đồ cột so sánh dung lượng giữa các tầng lưu trữ
    comp_rows = [{"Tầng lưu trữ": "Local Parquet (Thô)", "Dung lượng (MB)": round(local_total_mb, 2)}]
    for lyr in hdfs_layers["layers"]:
        comp_rows.append({"Tầng lưu trữ": f"HDFS {lyr['Tầng dữ liệu']}", "Dung lượng (MB)": lyr["Dung lượng (MB)"]})
    if mongo_st["online"]:
        comp_rows.append({"Tầng lưu trữ": "MongoDB Logic (BSON)", "Dung lượng (MB)": mongo_storage.get("data_mb", 0.0)})
        comp_rows.append({"Tầng lưu trữ": "MongoDB Đĩa + Index", "Dung lượng (MB)": mongo_storage.get("total_disk_mb", 0.0)})
    fig_vol = px.bar(
        pd.DataFrame(comp_rows),
        x="Tầng lưu trữ",
        y="Dung lượng (MB)",
        text="Dung lượng (MB)",
        color="Tầng lưu trữ",
        height=300,
    )
    fig_vol.update_traces(texttemplate="%{text:.1f} MB", textposition="outside")
    fig_vol.update_layout(showlegend=False, margin=dict(l=10, r=10, t=20, b=10), xaxis_title="")
    st.plotly_chart(fig_vol, use_container_width=True)

    # =========================================================================
    # 3. GIÁM SÁT DỮ LIỆU MỚI TỪ STREAMING & LỊCH ADAPTIVE VELOCITY
    # =========================================================================
    st.divider()
    st.subheader("3. Streaming & Lịch Adaptive")

    if mongo_st["online"]:
        stm_summary = get_streaming_activity_summary(limit_reviews=25)
        last_stm = stm_summary["last_stream_run"]
        last_batch = stm_summary["last_batch_run"]

        sk1, sk2, sk3, sk4 = st.columns(4)
        sk1.metric(
            "📡 Đợt Micro-batch Streaming",
            f"{stm_summary['total_stream_batches']:,}",
            f"✅ {stm_summary['succeeded_stream_batches']} ok • ❌ {stm_summary['failed_stream_batches']} lỗi",
            delta_color="off",
        )
        sk2.metric(
            "🆕 Review mới nạp qua Streaming",
            f"{stm_summary['total_stream_reviews_ingested']:,}",
        )
        sk3.metric(
            "🕒 Streaming gần nhất (VN)",
            _format_vn_time(last_stm.get("started_at"), "Chưa có đợt nào") if last_stm else "Chưa có đợt nào",
            f"Trạng thái: {last_stm.get('status')}" if last_stm else "Chờ dữ liệu mới",
            delta_color="off",
        )
        sk4.metric(
            "🏗️ Đợt Batch ETL đã chạy",
            f"{stm_summary['total_batch_runs']:,}",
            f"Gần nhất: {last_batch.get('status')}" if last_batch else "",
            delta_color="off",
        )

        # Danh sách bình luận mới nhất vừa đi qua luồng Streaming
        recent_stm_revs = stm_summary["recent_stream_reviews"]
        st.markdown(f"**🆕 Các bình luận MỚI NHẤT vừa được nạp qua Kafka → Spark Streaming ({len(recent_stm_revs)} dòng gần nhất)**")
        if recent_stm_revs:
            stm_rev_rows = [
                {
                    "Thời điểm xử lý (VN)": _format_vn_time(r.get("processed_at")),
                    "Thời điểm đăng (VN)": _format_vn_time(r.get("review_time")),
                    "Streaming Run": r.get("processing_run_id"),
                    "Nền tảng": r.get("source_domain"),
                    "Ứng dụng": r.get("item_name") or r.get("item_id"),
                    "Sao": r.get("rating"),
                    "Nhãn NLP": r.get("sentiment_label"),
                    "Chất lượng": r.get("quality_status"),
                    "Nội dung bình luận": (r.get("raw_text") or "")[:120],
                }
                for r in recent_stm_revs
            ]
            st.dataframe(pd.DataFrame(stm_rev_rows), use_container_width=True, hide_index=True)
        else:
            st.info(
                "Chưa có bình luận mới nào đi qua luồng Streaming (khi `periodic_producer.py` đẩy review mới vào Kafka "
                "và `spark_streaming_job.py` xử lý xong, các bình luận mới sẽ xuất hiện trực tiếp tại bảng này)."
            )

        st.markdown("**⏱️ Bảng Lịch trình Adaptive Velocity Streaming từng Sản phẩm / Ứng dụng**")
        st.caption(
            f"Hỗ trợ **Google Play, App Store, Tiki** • Mục tiêu gom ~**{cfg.stream_target_new_reviews_per_poll:.0f}** BL mới/lượt • "
            f"Biên an toàn: **{_format_interval(cfg.stream_min_interval_minutes)} → {_format_interval(cfg.stream_max_interval_minutes)}** • "
            f"Quota: tối đa **{cfg.stream_max_polls_per_platform_per_cycle}** app/nền tảng/lượt."
        )
        apps = search_apps(sort_by="total_reviews", limit=200)
        if apps:
            sched_rows = []
            for a in apps:
                sc = a.get("scorecard", {})
                stm = a.get("streaming", {})
                tier = stm.get("tier", "dormant")
                iv_min = int(stm.get("adaptive_interval_minutes", cfg.stream_low_interval_minutes))
                sched_rows.append(
                    {
                        "Nền tảng": a.get("source_domain", "google_play"),
                        "Ứng dụng / Sản phẩm": a.get("item_name") or a["item_id"],
                        "Tổng BL": int(sc.get("total_reviews", 0)),
                        "BL 30 ngày": int(sc.get("recent_30d_reviews", 0)),
                        "Vận tốc (BL/ngày)": float(stm.get("reviews_per_day", 0.0)),
                        "Phân tầng": TIER_LABELS.get(tier, tier),
                        "Chu kỳ tự tính": _format_interval(iv_min),
                        "Chuỗi rỗng (Backoff)": int(stm.get("consecutive_empty_polls") or 0),
                        "Mới đợt cuối": int(stm.get("last_new_reviews") or 0),
                        "Quét gần nhất (VN)": _format_vn_time(stm.get("last_polled_at"), "Chưa quét"),
                        "Quét kế tiếp (VN)": _format_vn_time(stm.get("next_poll_at"), "Đến hạn ngay"),
                        "Lỗi gần nhất": stm.get("last_error") or "",
                    }
                )
            st.dataframe(pd.DataFrame(sched_rows), use_container_width=True, hide_index=True)

        # =====================================================================
        # 4. NHẬT KÝ CHẠY CÁC TẦNG DỮ LIỆU (PIPELINE RUNS)
        # =====================================================================
        st.divider()
        st.subheader("4. Nhật ký Pipeline")
        stage_filter = st.radio(
            "Lọc theo luồng xử lý",
            options=["all", "spark_batch_etl_nlp", "spark_streaming_microbatch"],
            format_func=lambda x: {
                "all": "Tất cả luồng",
                "spark_batch_etl_nlp": "🏗️ Batch ETL (HDFS Bronze -> Silver/Gold -> Mongo)",
                "spark_streaming_microbatch": "⚡ Streaming Micro-batch (Kafka -> HDFS & Mongo)",
            }[x],
            horizontal=True,
        )
        runs = list_recent_pipeline_runs(limit=30, stage=stage_filter)
        if runs:
            run_rows = []
            for r in runs:
                st_obj = r.get("stats") or {}
                run_rows.append(
                    {
                        "Run ID": r.get("_id"),
                        "Luồng (Stage)": r.get("stage"),
                        "Chế độ": st_obj.get("mode") or ("microbatch" if r.get("stage") == "spark_streaming_microbatch" else ""),
                        "Trạng thái": "✅ succeeded" if r.get("status") == "succeeded" else ("❌ failed" if r.get("status") == "failed" else r.get("status")),
                        "Dòng mới xử lý": st_obj.get("new_rows_processed_by_nlp", st_obj.get("new_reviews_ingested", 0)),
                        "Tổng HDFS Silver": st_obj.get("total_silver_rows", ""),
                        "Thời gian (s)": st_obj.get("elapsed_seconds", ""),
                        "Bắt đầu (VN UTC+7)": _format_vn_time(r.get("started_at")),
                        "Lỗi (nếu có)": (r.get("error") or "")[:120],
                    }
                )
            st.dataframe(pd.DataFrame(run_rows), use_container_width=True, hide_index=True)
        else:
            st.caption("Chưa có lịch sử chạy nào cho luồng này.")

    # =========================================================================
    # 5. CÔNG CỤ NẠP PARQUET NGOÀI LUỒNG & CHẠY PYSPARK
    # =========================================================================
    st.divider()
    st.subheader("5. Nạp Parquet & Vận hành Spark")
    st.caption("Đẩy file `.parquet` lên HDFS Bronze và chạy Incremental Spark NLP theo `record_id` mới.")

    candidate_files: List[Path] = []
    for folder in (cfg.crawled_data_dir, cfg.incoming_data_dir):
        if folder.exists():
            candidate_files.extend(sorted(folder.glob("*.parquet")))

    in_col1, in_col2 = st.columns([2.0, 1.2])
    with in_col1:
        uploaded_pq = st.file_uploader(
            "📂 Browse hoặc kéo thả file `.parquet` (hỗ trợ tới 4 GB)",
            type=["parquet"],
            help="File được chọn sẽ lưu vào thư mục `data/incoming/` để sẵn sàng đẩy lên HDFS Bronze.",
        )
        uploaded_saved_path = ""
        if uploaded_pq is not None:
            cfg.incoming_data_dir.mkdir(parents=True, exist_ok=True)
            dest_local = cfg.incoming_data_dir / uploaded_pq.name
            sig = f"{uploaded_pq.name}:{uploaded_pq.size}"
            if st.session_state.get("_last_uploaded_pq_sig") != sig or not dest_local.exists():
                dest_local.write_bytes(uploaded_pq.getbuffer())
                st.session_state["_last_uploaded_pq_sig"] = sig
            uploaded_saved_path = str(dest_local)

        br_col1, br_col2 = st.columns([2.4, 1.3])
        with br_col1:
            preset_opts = ["(Chưa chọn từ thư mục có sẵn)", *[str(p) for p in candidate_files]]
            picked = st.selectbox(
                "Hoặc chọn nhanh file đã có trong `data/crawled/` & `data/incoming/`",
                options=preset_opts,
            )
        with br_col2:
            st.markdown("<div style='height:28px'></div>", unsafe_allow_html=True)
            if st.button("📁 Browse trên máy (nhanh)", use_container_width=True, help="Mở hộp thoại Windows chọn trực tiếp file lớn không cần upload qua trình duyệt"):
                chosen_path = _pick_local_parquet_dialog()
                if chosen_path:
                    st.session_state["browsed_parquet_path"] = chosen_path
                    st.rerun()

        browsed_path = st.session_state.get("browsed_parquet_path", "")
        if browsed_path:
            st.caption(f"Đang chọn từ máy: `{browsed_path}`")

        if uploaded_saved_path:
            target_file = uploaded_saved_path
        elif browsed_path:
            target_file = browsed_path
        elif picked != "(Chưa chọn từ thư mục có sẵn)":
            target_file = picked
        else:
            target_file = ""

    with in_col2:
        sample_limit = st.number_input(
            "Giới hạn số dòng xử lý thử (0 = chạy toàn bộ)",
            min_value=0,
            max_value=10000000,
            value=0,
            step=10000,
        )
        max_serv = st.number_input(
            "Giới hạn review/App đồng bộ MongoDB (0 = tất cả)",
            min_value=0,
            max_value=500000,
            value=int(cfg.serving_reviews_per_app or 200),
            step=100,
        )
        full_refresh = st.checkbox("Chạy lại từ đầu (Full Refresh)", value=False)

    # Tách riêng danh sách File Batch lớn và File Streaming nhỏ trên HDFS Bronze
    bronze_files = list_hdfs_bronze_files(cfg) if hdfs_st["online"] else []
    batch_bronze_files = [f for f in bronze_files if not f["file_name"].startswith("part-")]
    stream_bronze_files = [f for f in bronze_files if f["file_name"].startswith("part-")]
    manifest = get_bronze_file_manifest() if mongo_st["online"] else {}

    pending_bronze_files = [f for f in batch_bronze_files if f["file_name"] not in manifest]
    bronze_target_opts = [
        f"⚡ Tự động chạy lần lượt file chưa NLP ({len(pending_bronze_files)} file)",
        "📦 Toàn bộ thư mục HDFS Bronze",
        *[f"📄 Riêng file: {f['file_name']} ({f['size_mb']} MB)" for f in batch_bronze_files],
    ]
    chosen_bronze_mode = st.selectbox(
        "🎯 Chọn phạm vi chạy PySpark NLP trên HDFS Bronze",
        options=bronze_target_opts,
        help="Khuyên dùng chạy riêng từng file hoặc tự động chạy lần lượt file chưa NLP để nhẹ RAM và tránh đọc lại file cũ.",
    )

    if target_file and Path(target_file).exists():
        try:
            pinfo = inspect_parquet_file(target_file)
            st.info(
                f"📄 **`{pinfo['file_name']}`**: **{pinfo['row_count']:,} dòng** • **{pinfo['size_mb']} MB** • "
                f"Chuẩn 17 cột: **{'✅ Khớp 100%' if pinfo['is_exact_unified_schema'] else '🔧 Tự chuẩn hóa khi nạp'}**"
            )
        except Exception as exc:
            st.error(f"File Parquet không hợp lệ: {exc}")

    b_up, b_spark, b_sync, b_trim = st.columns(4)
    if b_up.button("1️⃣ Đẩy Parquet lên HDFS Bronze", use_container_width=True, disabled=not target_file):
        with st.spinner("Đang kiểm tra schema và đẩy file lên HDFS Bronze qua WebHDFS..."):
            try:
                up_res = upload_parquet_to_hdfs(target_file, settings=cfg)
                st.success(
                    f"Đã nạp `{up_res['hdfs_uri']}` ({up_res['size_mb']} MB, **{up_res['hdfs_blocks']} HDFS blocks**)!"
                )
            except Exception as exc:
                st.error(f"Lỗi nạp HDFS: {exc}")

    if b_spark.button("2️⃣ Chạy PySpark NLP (Subprocess)", type="primary", use_container_width=True):
        with st.spinner("Đang chạy PySpark NLP trong tiến trình độc lập (không treo Web UI)..."):
            try:
                cmd_args: List[str] = ["--max-serving-reviews-per-app", str(int(max_serv))]
                if int(sample_limit) > 0:
                    cmd_args.extend(["--sample-limit", str(int(sample_limit))])
                if chosen_bronze_mode.startswith("⚡"):
                    cmd_args.append("--all-unprocessed")
                elif chosen_bronze_mode.startswith("📄 Riêng file: "):
                    sel_fname = chosen_bronze_mode.split("📄 Riêng file: ", 1)[1].rsplit(" (", 1)[0]
                    match = next((f for f in batch_bronze_files if f["file_name"] == sel_fname), None)
                    if match:
                        cmd_args.extend(
                            ["--bronze-uri", f"{cfg.hdfs_namenode_uri.rstrip('/')}{match['hdfs_path']}"]
                        )
                if full_refresh and not chosen_bronze_mode.startswith("⚡"):
                    cmd_args.append("--full-refresh")

                res = _run_spark_batch_subprocess(cmd_args)
                if res.get("mode") == "all_unprocessed":
                    st.success(f"Đã tự động xử lý lần lượt **{res.get('processed_files', 0)} file** chưa chạy NLP!")
                else:
                    st.success(
                        f"Hoàn tất trong **{res['elapsed_seconds']}s** (`{res['mode']}`): "
                        f"xử lý NLP mới **{res['new_rows_processed_by_nlp']:,}** dòng "
                        f"(tổng HDFS Silver: **{res['total_silver_rows']:,}** dòng)."
                    )
            except Exception as exc:
                st.error(f"Lỗi chạy PySpark Batch: {exc}")

    if b_sync.button("3️⃣ Đồng bộ lại MongoDB từ Silver", use_container_width=True):
        with st.spinner("Đang đọc thẳng HDFS Silver (subprocess) và đồng bộ lại sang MongoDB Local..."):
            try:
                res = _run_spark_batch_subprocess(
                    ["--sync-mongo-only", "--max-serving-reviews-per-app", str(int(max_serv))]
                )
                st.success(
                    f"Đồng bộ xong trong **{res['elapsed_seconds']}s** "
                    f"(tổng Silver: **{res['total_silver_rows']:,}** dòng)!"
                )
            except Exception as exc:
                st.error(f"Lỗi đồng bộ MongoDB: {exc}")

    if b_trim.button(f"✂️ Cắt gọn MongoDB (≤{int(max_serv or 200)}/App)", use_container_width=True):
        with st.spinner("Đang giữ lại top bình luận hữu ích/mới nhất trên mỗi App trong MongoDB..."):
            try:
                t_res = trim_serving_reviews_per_app(max_per_app=max(1, int(max_serv or 200)))
                st.success(
                    f"Đã cắt gọn **{t_res['apps_trimmed']:,} app**, xóa **{t_res['deleted_reviews']:,}** bình luận dư "
                    f"(còn lại **{t_res['remaining_reviews']:,}** bình luận trong MongoDB)."
                )
            except Exception as exc:
                st.error(f"Lỗi cắt gọn MongoDB: {exc}")

    if st.button("🧠 Chạy Data Mining (K-Means + Anomaly + N-gram ~1-2 phút)", use_container_width=True):
        with st.spinner("Đang chạy K-Means phân cụm 9.213 app, Anomaly Detection và trích xuất N-gram Khen/Chê..."):
            try:
                sub_env = {**os.environ, "PYTHONIOENCODING": "utf-8", "PYTHONUTF8": "1"}
                proc_dm = subprocess.run(
                    [sys.executable, "-m", "src.processing.data_mining_job", "--all", "--ngram-source", "mongo"],
                    cwd=str(ROOT_DIR),
                    env=sub_env,
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                )
                if proc_dm.returncode != 0:
                    raise RuntimeError((proc_dm.stderr or proc_dm.stdout or "")[-1200:])
                st.success("Hoàn tất cập nhật K-Means + Anomaly Detection + N-gram! Hãy F5 để xem số liệu mới.")
            except Exception as exc:
                st.error(f"Lỗi chạy Data Mining: {exc}")

    if hdfs_st["online"] and bronze_files:
        st_total_mb = round(sum(float(f.get("size_mb", 0.0)) for f in stream_bronze_files), 2)
        with st.expander(
            f"📦 Trạng thái File trên HDFS Bronze: {len(batch_bronze_files)} file Batch lớn "
            f"(⏳ {len(pending_bronze_files)} chưa chạy NLP) + {len(stream_bronze_files)} file Streaming ({st_total_mb} MB)",
            expanded=True,
        ):
            if batch_bronze_files:
                batch_rows = []
                for f in batch_bronze_files:
                    m_info = manifest.get(f["file_name"])
                    batch_rows.append(
                        {
                            "Trạng thái NLP": "✅ Đã chạy NLP" if m_info else "⏳ Chưa chạy NLP",
                            "Tên file": f["file_name"],
                            "Dung lượng (MB)": f["size_mb"],
                            "Cập nhật HDFS": f["modified"],
                            "Đợt chạy gần nhất": (m_info or {}).get("last_run_id", ""),
                            "Thời điểm NLP (VN)": _format_vn_time((m_info or {}).get("processed_at"), "") if m_info else "",
                        }
                    )
                st.dataframe(pd.DataFrame(batch_rows), use_container_width=True, hide_index=True)
            if stream_bronze_files:
                st.caption(
                    f"⚡ Ngoài ra có **{len(stream_bronze_files)} file micro-batch Streaming (`part-*.snappy.parquet`)** "
                    f"tổng dung lượng **{st_total_mb} MB** (đã được tự động xử lý NLP realtime khi đi qua Kafka)."
                )


def _run_spark_batch_subprocess(extra_args: List[str]) -> Dict[str, Any]:
    """Chạy `src.processing.spark_batch_job` bằng tiến trình con độc lập để tránh lỗi Py4J WinError 10061 trên Streamlit."""
    cmd = [sys.executable, "-m", "src.processing.spark_batch_job", *extra_args]
    sub_env = {**os.environ, "PYTHONIOENCODING": "utf-8", "PYTHONUTF8": "1"}
    proc = subprocess.run(
        cmd,
        cwd=str(ROOT_DIR),
        env=sub_env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if proc.returncode != 0:
        err_tail = (proc.stderr or proc.stdout or "").strip()[-1500:]
        raise RuntimeError(err_tail or f"Spark Batch thoát với mã lỗi {proc.returncode}")

    stdout = (proc.stdout or "").strip()
    start_idx = stdout.rfind("\n{")
    json_blob = stdout[start_idx + 1 :] if start_idx >= 0 else stdout[stdout.find("{") :]
    return json.loads(json_blob)


def _render_nlp_playground_tab() -> None:
    cfg = load_settings()
    st.subheader("Kiểm thử Mô hình NLP Tiếng Việt")
    st.caption("Tiền xử lý Teencode • Lọc nhiễu • Phân loại SVM 3 lớp • Trích xuất 8 khía cạnh.")

    samples = {
        "(Tự nhập bình luận...)": ("", 5),
        "Khen chê trái chiều (Contrast)": ("App giao diện đẹp, dễ dùng nhưng bản cập nhật mới hay bị văng với hơi lag lúc đăng nhập.", 3),
        "Chấm 5 sao nhưng phàn nàn lỗi nặng": ("Cho 5 sao để lên top thôi chứ game lỗi kết nối liên tục, nạp tiền xong mất kết nối quá tệ!", 5),
        "Góp ý nhẹ (Mild complaint -> Neutral)": ("Ứng dụng học từ vựng khá ổn, thỉnh thoảng hơi tốn pin một chút.", 4),
        "Spam quảng cáo / Tuyển CTV": ("Tuyển cộng tác viên làm việc tại nhà kiếm tiền 0 vốn liên hệ zalo 0912345678", 5),
        "Gõ phím vô nghĩa (Keyboard Mash)": ("asdfghjkl qwertyuiop zxcvbnm", 1),
    }

    preset = st.selectbox("Chọn nhanh câu thử nghiệm mẫu", options=list(samples.keys()))
    default_txt, default_star = samples[preset]

    p1, p2 = st.columns([3.0, 1.0])
    with p1:
        text_in = st.text_area(
            "Nội dung bình luận tiếng Việt",
            value=default_txt,
            height=110,
            placeholder="Nhập câu bình luận bất kỳ (hỗ trợ viết tắt: ko, dc, bt, lag, lỗi, giao diện...)...",
        )
    with p2:
        star_in = st.slider("Số sao người dùng chấm", min_value=1, max_value=5, value=default_star)
        domain_in = st.selectbox("Nguồn giả lập", options=["google_play", "app_store", "tiki"])

    if st.button("🔬 Phân tích bằng Pipeline NLP SVM", type="primary"):
        t0 = time.perf_counter()
        engine = _load_nlp_engine(str(cfg.nlp_model_path))
        cleaned, wc, score, label, aspects_json, q_status = engine.analyze_review(
            text_in, star_in, domain_in, None
        )
        ms = (time.perf_counter() - t0) * 1000.0

        r1, r2, r3, r4 = st.columns(4)
        r1.metric("Nhãn Cảm xúc SVM", label)
        r2.metric("Điểm Cảm xúc (0..1)", f"{score:.4f}")
        r3.metric("Trạng thái Kiểm duyệt", q_status)
        r4.metric("Thời gian suy luận", f"{ms:.1f} ms")

        st.markdown(f"**Văn bản sau chuẩn hóa Teencode & tách từ (`{wc}` từ):**")
        st.code(cleaned or "(Rỗng / Đã bị bộ lọc loại bỏ)", language="text")

        try:
            parsed_aspects = json.loads(aspects_json)
        except Exception:
            parsed_aspects = []
        if parsed_aspects:
            st.markdown("**Các khía cạnh & sắc thái cảm xúc trích xuất được:**")
            st.dataframe(pd.DataFrame(parsed_aspects), use_container_width=True, hide_index=True)


def main() -> None:
    st.set_page_config(
        page_title="ReviewPulse — Nhóm 12 Big Data",
        page_icon="📊",
        layout="wide",
        initial_sidebar_state="collapsed",
    )

    st.markdown(
        """
        <style>
        .block-container { padding-top: 1.4rem; padding-bottom: 2rem; max-width: 1400px; }
        #MainMenu, footer { visibility: hidden; }
        [data-testid="stMetric"] {
            background: rgba(148, 163, 184, 0.08);
            border: 1px solid rgba(148, 163, 184, 0.22);
            border-radius: 10px;
            padding: 12px 14px;
        }
        [data-testid="stMetricLabel"] { font-size: 0.82rem; opacity: 0.85; }
        [data-testid="stMetricValue"] { font-size: 1.45rem; font-weight: 700; }
        .stTabs [data-baseweb="tab-list"] { gap: 8px; border-bottom: 1px solid rgba(148, 163, 184, 0.25); }
        .stTabs [data-baseweb="tab"] { padding: 8px 16px; font-weight: 600; font-size: 0.95rem; }
        .app-header-title { font-size: 1.75rem; font-weight: 700; margin-bottom: 0.1rem; letter-spacing: -0.02em; }
        .app-header-sub { font-size: 0.88rem; opacity: 0.72; margin-bottom: 1rem; }
        </style>
        """,
        unsafe_allow_html=True,
    )

    with st.sidebar:
        st.markdown("### ReviewPulse")
        st.caption("Nhóm 12 • IT4931 Big Data")
        auto_refresh = st.toggle("Tự động làm mới (30s)", value=False)
        if st.button("Làm mới dữ liệu", use_container_width=True):
            st.rerun()
        st.divider()
        st.caption(
            "**Stack vận hành:**\n"
            "• HDFS 3.3.6 (3 DataNodes)\n"
            "• PySpark 3.5.1 + SVM NLP\n"
            "• Kafka KRaft (3 Brokers)\n"
            "• MongoDB 7.0 (`rs0` 3 Nodes)"
        )

    st.markdown(
        '<div class="app-header-title">ReviewPulse — Data Ops & Analytics</div>'
        '<div class="app-header-sub">Nhóm 12 IT4931 • HDFS Medallion • Spark NLP & K-Means • Kafka Streaming • MongoDB Replica Set</div>',
        unsafe_allow_html=True,
    )

    tab1, tab2, tab3, tab4 = st.tabs(
        [
            "Hạ tầng & Vận hành",
            "Khám phá & Xếp hạng",
            "Hồ sơ Ứng dụng",
            "Kiểm thử NLP",
        ]
    )
    with tab1:
        _render_ops_and_ingest_tab()
    with tab2:
        _render_Explorer_tab()
    with tab3:
        _render_app_detail_tab()
    with tab4:
        _render_nlp_playground_tab()

    if auto_refresh:
        time.sleep(30.0)
        st.rerun()


if __name__ == "__main__" and _is_streamlit_context():
    main()
