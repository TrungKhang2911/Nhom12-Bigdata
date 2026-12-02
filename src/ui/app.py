"""Giao diện Streamlit: Hàng đợi Crawl theo nền tảng -> 1 File Parquet chuẩn hóa & đã sắp xếp."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import pandas as pd
import streamlit as st

from src.ingestion.platform_crawler import (
    DEFAULT_OUTPUT_DIR,
    PLATFORM_EXAMPLES,
    PLATFORM_LABELS,
    UNIFIED_COLUMNS,
    PlatformParquetStore,
    run_platform_queue,
)

st.set_page_config(
    page_title="Nhóm 12 — Công cụ Crawl Dữ liệu Đa Nền Tảng",
    page_icon="🕷️",
    layout="wide",
)

with st.sidebar:
    st.header("⚙️ Cấu hình lưu trữ")
    output_dir = st.text_input(
        "Thư mục chứa file Parquet",
        value=str(DEFAULT_OUTPUT_DIR),
        help="Mỗi nền tảng được lưu thành đúng 1 file: tiki.parquet, google_play.parquet, app_store.parquet.",
    )
    batch_size = st.number_input(
        "Kích thước mỗi lô checkpoint",
        min_value=20,
        max_value=1000,
        value=200,
        step=50,
        help="Cứ cào đủ số review này sẽ ghi ngay vào checkpoint SQLite để tránh mất dữ liệu khi rớt mạng.",
    )
    st.divider()
    st.markdown("**Schema chung (17 cột):**")
    st.code("\n".join(UNIFIED_COLUMNS), language="text")

store = PlatformParquetStore(output_dir=output_dir)

st.title("🕷️ Công cụ Crawl Dữ liệu Đa Nền Tảng (Hàng Đợi → 1 File / Nền Tảng)")
st.caption(
    "Thêm link vào hàng đợi → Crawl tuần tự → Link xong tự chuyển sang mục Đã crawl → Cập nhật & sắp xếp `(item_id, review_time DESC)` vào `<nền_tảng>.parquet`"
)

tab_crawl, tab_files = st.tabs(["🚀 Hàng đợi Crawl", "📂 Quản lý File & Thống kê"])

# ============================================================================
# TAB 1: HÀNG ĐỢI CRAWL (QUEUE) & DANH SÁCH ĐÃ CRAWL
# ============================================================================
with tab_crawl:
    col_main, col_info = st.columns([2.2, 1])

    with col_main:
        platform = st.selectbox(
            "1. Chọn nền tảng",
            options=["tiki", "google_play", "app_store"],
            format_func=lambda k: PLATFORM_LABELS[k],
        )

        # Form thêm từng link vào hàng đợi (tự xóa ô nhập sau khi bấm Thêm)
        with st.form(key=f"add_link_form_{platform}", clear_on_submit=True):
            fc1, fc2, fc3 = st.columns([4, 1, 1])
            with fc1:
                new_url = st.text_input(
                    "2. Nhập 1 URL sản phẩm / ứng dụng (hoặc ID) để thêm vào hàng đợi",
                    placeholder=PLATFORM_EXAMPLES[platform],
                )
            with fc2:
                country = st.text_input("Quốc gia", value="vn", max_chars=2)
            with fc3:
                language = st.text_input("Ngôn ngữ", value="vi", max_chars=5)

            add_submitted = st.form_submit_button("➕ Thêm vào hàng đợi", use_container_width=True)
            if add_submitted:
                try:
                    added = store.enqueue_url(
                        platform,
                        new_url,
                        country=country.strip() or "vn",
                        language=language.strip() or "vi",
                    )
                    st.success(f"Đã thêm `{added['item_id']}` vào hàng đợi {PLATFORM_LABELS[platform]}.")
                except ValueError as err:
                    st.warning(str(err))

        # --- HÀNG ĐỢI ĐANG CHỜ CRAWL ---
        pending_items = store.list_queue(platform, status="pending")
        st.subheader(f"⏳ Hàng đợi đang chờ crawl ({len(pending_items)} link)")

        if pending_items:
            for idx, item in enumerate(pending_items, start=1):
                qc1, qc2, qc3, qc4 = st.columns([0.5, 1.8, 3.5, 0.7])
                qc1.markdown(f"**#{idx}**")
                qc2.markdown(f"`{item['item_id']}`" + (f" — {item['item_name']}" if item.get("item_name") else ""))
                qc3.caption(item["url"])
                if qc4.button("🗑️", key=f"del_q_{item['queue_id']}", help="Xóa khỏi hàng đợi"):
                    store.remove_queue_item(item["queue_id"])
                    st.rerun()
        else:
            st.info("Hàng đợi đang trống. Hãy dán URL vào ô trên rồi bấm **➕ Thêm vào hàng đợi**.")

        st.divider()

        # --- TÙY CHỌN CHECKPOINT & ĐIỀU KIỆN DỪNG ---
        opt1, opt2 = st.columns(2)
        with opt1:
            crawl_mode = st.radio(
                "3. Chế độ checkpoint",
                options=["resume", "catchup"],
                format_func=lambda m: (
                    "⏩ Resume (cào tiếp phần cũ)"
                    if m == "resume"
                    else "⚡ Cập nhật mới nhất (Early-Stop)"
                ),
            )
            early_stop_pages = 2
            if crawl_mode == "catchup":
                early_stop_pages = int(
                    st.number_input("Dừng sau N trang trùng liên tiếp", min_value=0, max_value=20, value=2, step=1)
                )
        with opt2:
            limit_mode = st.radio(
                "4. Điều kiện dừng cho MỖI link",
                options=["count", "size", "unlimited"],
                format_func=lambda m: {
                    "count": "🔢 Giới hạn số lượng bình luận",
                    "size": "💾 Giới hạn dung lượng (MB)",
                    "unlimited": "♾️ Không giới hạn",
                }[m],
            )
            limit_val = None
            max_mb_val = None
            if limit_mode == "count":
                limit_val = int(st.number_input("Số bình luận tối đa / link", min_value=1, max_value=500000, value=200, step=100))
            elif limit_mode == "size":
                max_mb_val = float(st.number_input("Dung lượng tối đa / link (MB)", min_value=0.1, max_value=5000.0, value=5.0, step=1.0))

        delay = st.slider("Độ trễ giữa các trang (giây)", min_value=0.0, max_value=5.0, value=0.5, step=0.1)

        btn_run_col, btn_clear_col = st.columns([3, 1])
        run_queue_btn = btn_run_col.button(
            f"🚀 Chạy hàng đợi ({len(pending_items)} link) → `{platform}.parquet`",
            type="primary",
            disabled=(len(pending_items) == 0),
            use_container_width=True,
        )
        if btn_clear_col.button("🧹 Xóa hàng đợi", disabled=(len(pending_items) == 0), use_container_width=True):
            store.clear_queue(platform, status="pending")
            st.rerun()

        if run_queue_btn:
            progress_bar = st.progress(0.0)
            status_box = st.empty()

            def _on_status(msg: str, frac: float):
                status_box.info(msg)
                progress_bar.progress(min(max(frac, 0.0), 1.0))

            try:
                res = run_platform_queue(
                    store,
                    platform,
                    limit=limit_val,
                    max_mb=max_mb_val,
                    batch_size=int(batch_size),
                    delay=float(delay),
                    resume=(crawl_mode == "resume"),
                    early_stop_duplicate_pages=early_stop_pages,
                    status_callback=_on_status,
                )
                st.session_state["last_queue_run"] = res
                st.rerun()
            except Exception as exc:
                progress_bar.empty()
                status_box.error(f"Lỗi khi chạy hàng đợi: {exc}")

        if "last_queue_run" in st.session_state:
            last_res = st.session_state["last_queue_run"]
            if last_res.get("source_domain") == platform and last_res.get("file_info"):
                finfo = last_res["file_info"]
                st.success(
                    f"Vừa chạy xong **{last_res['processed_links']} link**: thêm mới **{last_res['total_inserted']:,}** "
                    f"(trùng {last_res['total_already_existed']:,}) → `{finfo['path']}` "
                    f"(**{finfo['row_count']:,} dòng**, **{finfo['size_mb']:.2f} MB**)."
                )

        st.divider()

        # --- DANH SÁCH ĐÃ CRAWL XONG ---
        done_items = store.list_queue(platform, status="completed")
        hd_done1, hd_done2 = st.columns([3, 1])
        hd_done1.subheader(f"✅ Các link đã crawl ({len(done_items)} link)")
        if hd_done2.button("🗑️ Xóa lịch sử", key=f"clear_done_{platform}", disabled=(len(done_items) == 0), use_container_width=True):
            store.clear_queue(platform, status="completed")
            st.rerun()

        if done_items:
            for item in done_items:
                dc1, dc2, dc3, dc4 = st.columns([1.1, 2.0, 2.5, 1.0])
                badge = "✅ Đã crawl" if item["status"] == "done" else "❌ Lỗi"
                dc1.markdown(f"**{badge}**")
                dc2.markdown(f"`{item['item_id']}`" + (f" — {item['item_name']}" if item.get("item_name") else ""))
                dc3.caption(f"{item.get('last_result') or ''} • {item.get('finished_at') or ''}")
                if dc4.button("🔁 Crawl lại", key=f"requeue_{item['queue_id']}", help="Đưa lại vào hàng đợi"):
                    store.requeue_item(item["queue_id"])
                    st.rerun()
        else:
            st.caption("Chưa có link nào hoàn tất. Link crawl xong sẽ tự động rời khỏi hàng đợi và hiện tại đây.")

    with col_info:
        target_file = store.parquet_path(platform)
        st.info(
            f"**File đầu ra duy nhất ({PLATFORM_LABELS[platform]}):**\n"
            f"`{target_file}`\n\n"
            f"**File thống kê riêng:**\n`{store.summary_path}`\n\n"
            "- Link crawl xong tự rời khỏi hàng đợi sang mục **✅ Đã crawl**.\n"
            "- Chống trùng 100% theo `record_id`.\n"
            "- Luôn sắp xếp theo `(item_id ASC, review_time DESC)`."
        )
        st.markdown("**Ví dụ URL hợp lệ:**")
        st.code(
            f"Tiki:\n{PLATFORM_EXAMPLES['tiki']}\n\n"
            f"Google Play:\n{PLATFORM_EXAMPLES['google_play']}\n\n"
            f"App Store:\n{PLATFORM_EXAMPLES['app_store']}",
            language="text",
        )


# ============================================================================
# TAB 2: QUẢN LÝ FILE PARQUET, THỐNG KÊ SẢN PHẨM & CHECKPOINT
# ============================================================================
with tab_files:
    c_btn1, c_m1, c_m2, c_m3, c_m4 = st.columns([1.4, 1, 1, 1, 1])
    if c_btn1.button("🔄 Tính lại file thống kê"):
        catalog = store.update_catalog_summary()
    else:
        catalog = store.load_catalog_summary()

    c_m1.metric("Tổng số comment", f"{catalog.get('total_rows', 0):,}")
    c_m2.metric("Tổng sản phẩm / App", f"{catalog.get('total_items', 0):,}")
    c_m3.metric("Tổng dung lượng Parquet", f"{catalog.get('total_size_mb', 0.0):.2f} MB")
    c_m4.metric("Ổ đĩa còn trống", f"{store.get_disk_free_gb():.1f} GB")

    st.caption(
        f"Đọc trực tiếp từ file thống kê riêng: `{store.summary_path}` (cập nhật lúc: `{catalog.get('updated_at', '')}`)"
    )

    st.subheader("📦 Tổng hợp theo từng nền tảng")
    platforms_dict = catalog.get("platforms", {})
    df_sum = pd.DataFrame(
        [
            {
                "Nền tảng": r["platform_name"],
                "Tên file": r["file_name"],
                "Số sản phẩm / App": r["item_count"],
                "Tổng số comment": r["row_count"],
                "Dung lượng file (MB)": r["size_mb"],
                "Đường dẫn": r["file_path"],
            }
            for r in platforms_dict.values()
        ]
    )
    st.dataframe(df_sum, use_container_width=True, hide_index=True)

    st.subheader("📋 Số lượng comment chi tiết từng sản phẩm / ứng dụng")
    item_filter = st.selectbox(
        "Lọc sản phẩm theo nền tảng",
        options=["all", "tiki", "google_play", "app_store"],
        format_func=lambda k: "Tất cả" if k == "all" else PLATFORM_LABELS[k],
        key="item_summary_filter",
    )
    item_rows = []
    for src, pinfo in platforms_dict.items():
        if item_filter != "all" and src != item_filter:
            continue
        for it in pinfo.get("items", []):
            item_rows.append(
                {
                    "Nền tảng": pinfo["platform_name"],
                    "Mã sản phẩm / App": it["item_id"],
                    "Tên sản phẩm / App": it["item_name"] or "",
                    "Ngành hàng": it["category"] or "",
                    "Thương hiệu / Dev": it["brand_or_developer"] or "",
                    "Số lượng comment": it["comment_count"],
                    "Điểm TB": it["avg_rating"],
                    "Cũ nhất": it["min_review_time"],
                    "Mới nhất": it["max_review_time"],
                }
            )
    if item_rows:
        st.dataframe(pd.DataFrame(item_rows), use_container_width=True, hide_index=True)
    else:
        st.info("Chưa có dữ liệu sản phẩm nào.")

    st.divider()
    st.subheader("📌 Điểm dừng (Checkpoint) đã lưu")
    cp_filter = st.selectbox(
        "Lọc checkpoint theo nền tảng",
        options=["all", "tiki", "google_play", "app_store"],
        format_func=lambda k: "Tất cả" if k == "all" else PLATFORM_LABELS[k],
    )
    cps = store.list_checkpoints(source=None if cp_filter == "all" else cp_filter)
    if cps:
        st.dataframe(pd.DataFrame(cps), use_container_width=True, hide_index=True)
    else:
        st.info("Chưa có checkpoint nào.")

    st.divider()
    st.subheader("🔍 Xem trước dữ liệu trong file Parquet (đã sắp xếp theo sản phẩm & thời gian)")
    preview_platform = st.selectbox(
        "Chọn file nền tảng để xem",
        options=["tiki", "google_play", "app_store"],
        format_func=lambda k: f"{PLATFORM_LABELS[k]} ({k}.parquet)",
    )
    df_prev = store.preview_platform_parquet(preview_platform, limit=100)
    if not df_prev.empty:
        st.dataframe(df_prev, use_container_width=True, hide_index=True)
    else:
        st.info(f"File `{preview_platform}.parquet` chưa được tạo hoặc đang trống.")
