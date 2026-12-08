"""Giao diện Streamlit: Hàng đợi Crawl (có Pause/Resume) -> 1 File Parquet chuẩn hóa & tự dọn checkpoint."""
from __future__ import annotations

import sys
import threading
import time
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


def _is_streamlit_context() -> bool:
    try:
        from streamlit.runtime.scriptrunner import get_script_run_ctx
        return get_script_run_ctx() is not None
    except Exception:
        return True


def _default_bg_state() -> dict:
    return {
        "running": False,
        "thread": None,
        "pause_event": None,
        "platform": None,
        "message": "",
        "progress": 0.0,
        "result": None,
        "error": None,
    }


def _external_crawler_running(folder):
    lock_path = Path(folder) / '.google_play_runner.lock'
    if not lock_path.exists():
        return False
    import os
    with lock_path.open('r+b') as handle:
        try:
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(handle, fcntl.LOCK_UN)
        except OSError:
            return True
    return False


def main():
    st.set_page_config(
        page_title="Nhóm 12 — Công cụ Crawl Dữ liệu Đa Nền Tảng",
        page_icon="🕷️",
        layout="wide",
    )

    # Khởi tạo trạng thái luồng crawl nền (để nút ⏸️ Tạm dừng hoạt động mượt)
    if st.query_params.get('view') == 'stats':
        from src.ui.crawl_stats import render_stats
        render_stats(ROOT_DIR / 'data' / 'crawled')
        return

    if "bg_crawl" not in st.session_state:
        st.session_state["bg_crawl"] = _default_bg_state()

    bg = st.session_state.get("bg_crawl") or _default_bg_state()
    is_running = bool(bg["running"] and bg["thread"] is not None and bg["thread"].is_alive())
    if bg["running"] and not is_running:
        bg["running"] = False

    external_running = _external_crawler_running(ROOT_DIR / DEFAULT_OUTPUT_DIR)

    with st.sidebar:
        st.header("⚙️ Cấu hình lưu trữ")
        output_dir = st.text_input(
            "Thư mục chứa file Parquet",
            value=str(ROOT_DIR / DEFAULT_OUTPUT_DIR),
            disabled=is_running or external_running,
            help="Mỗi nền tảng được lưu thành đúng 1 file: tiki.parquet, google_play.parquet, app_store.parquet.",
        )
        batch_size = st.number_input(
            "Kích thước mỗi lô checkpoint",
            min_value=20,
            max_value=1000,
            value=200,
            step=50,
            disabled=is_running or external_running,
            help="Cứ cào đủ số review này sẽ ghi ngay vào checkpoint SQLite để tránh mất dữ liệu khi rớt mạng.",
        )
        sync_every = st.number_input(
            "Tự động đồng bộ Parquet mỗi (dòng mới)",
            min_value=0,
            max_value=100000,
            value=5000,
            step=1000,
            disabled=is_running or external_running,
            help="Tự động xuất, sắp xếp lại file .parquet và dọn gọn SQLite staging định kỳ khi crawl app lớn.",
        )
        st.divider()
        st.markdown("**Schema chung (17 cột):**")
        st.code("\n".join(UNIFIED_COLUMNS), language="text")

    store = PlatformParquetStore(output_dir=output_dir)

    st.title("🕷️ Công cụ Crawl Dữ liệu Đa Nền Tảng (Hàng Đợi → 1 File / Nền Tảng)")
    st.caption(
        "Thêm link vào hàng đợi → Crawl tuần tự (có ⏸️ Pause / ⏩ Resume) → Tự sắp xếp `(item_id, review_time DESC)` vào `<nền_tảng>.parquet` & tự dọn gọn checkpoint"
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
                index=1,
                format_func=lambda k: PLATFORM_LABELS[k],
                disabled=is_running or external_running,
            )

            # Form thêm từng link vào hàng đợi
            with st.form(key=f"add_link_form_{platform}", clear_on_submit=True):
                fc1, fc2, fc3 = st.columns([4, 1, 1])
                with fc1:
                    new_url = st.text_input(
                        "2. Nhập 1 URL sản phẩm / ứng dụng (hoặc ID) để thêm vào hàng đợi",
                        placeholder=PLATFORM_EXAMPLES[platform],
                        disabled=is_running or external_running,
                    )
                with fc2:
                    country = st.text_input("Quốc gia", value="vn", max_chars=2, disabled=is_running)
                with fc3:
                    language = st.text_input("Ngôn ngữ", value="vi", max_chars=5, disabled=is_running)

                add_submitted = st.form_submit_button("➕ Thêm vào hàng đợi", disabled=is_running or external_running, use_container_width=True)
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
                    extra_note = f" | {item['last_result']}" if item.get("last_result") else ""
                    qc3.caption(f"{item['url']}{extra_note}")
                    if qc4.button("🗑️", key=f"del_q_{item['queue_id']}", disabled=is_running or external_running, help="Xóa khỏi hàng đợi"):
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
                    disabled=is_running or external_running,
                )
                early_stop_pages = 2
                if crawl_mode == "catchup":
                    early_stop_pages = int(
                        st.number_input(
                            "Dừng sau N trang trùng liên tiếp",
                            min_value=0,
                            max_value=20,
                            value=2,
                            step=1,
                            disabled=is_running or external_running,
                        )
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
                    disabled=is_running or external_running,
                )
                limit_val = None
                max_mb_val = None
                if limit_mode == "count":
                    limit_val = int(
                        st.number_input(
                            "Số bình luận tối đa / link",
                            min_value=1,
                            max_value=500000,
                            value=200,
                            step=100,
                            disabled=is_running or external_running,
                        )
                    )
                elif limit_mode == "size":
                    max_mb_val = float(
                        st.number_input(
                            "Dung lượng tối đa / link (MB)",
                            min_value=0.1,
                            max_value=5000.0,
                            value=5.0,
                            step=1.0,
                            disabled=is_running or external_running,
                        )
                    )

            delay = st.slider(
                "Độ trễ giữa các trang (giây)",
                min_value=0.0,
                max_value=5.0,
                value=0.5,
                step=0.1,
                disabled=is_running or external_running,
            )

            btn_run_col, btn_pause_col, btn_clear_col = st.columns([2.5, 1.3, 1.2])
            run_queue_btn = btn_run_col.button(
                f"🚀 Chạy hàng đợi ({len(pending_items)} link)",
                type="primary",
                disabled=(len(pending_items) == 0 or is_running or external_running),
                use_container_width=True,
            )
            pause_btn = btn_pause_col.button(
                "⏸️ Tạm dừng (Pause)",
                disabled=(not is_running),
                use_container_width=True,
            )
            if btn_clear_col.button(
                "🧹 Xóa hàng đợi",
                disabled=(len(pending_items) == 0 or is_running or external_running),
                use_container_width=True,
            ):
                store.clear_queue(platform, status="pending")
                st.rerun()

            if run_queue_btn:
                pause_ev = threading.Event()
                bg["running"] = True
                bg["pause_event"] = pause_ev
                bg["platform"] = platform
                bg["message"] = "Đang khởi chạy hàng đợi..."
                bg["progress"] = 0.02
                bg["result"] = None
                bg["error"] = None

                def _worker(
                    _output_dir=output_dir,
                    _platform=platform,
                    _limit=limit_val,
                    _max_mb=max_mb_val,
                    _batch=int(batch_size),
                    _sync_every=int(sync_every),
                    _delay=float(delay),
                    _resume=(crawl_mode == "resume"),
                    _early_stop=early_stop_pages,
                    _pause_ev=pause_ev,
                    _state=bg,
                ):
                    worker_store = PlatformParquetStore(output_dir=_output_dir)

                    def _cb(msg: str, frac: float):
                        _state["message"] = msg
                        _state["progress"] = min(max(frac, 0.0), 1.0)

                    try:
                        res = run_platform_queue(
                            worker_store,
                            _platform,
                            limit=_limit,
                            max_mb=_max_mb,
                            batch_size=_batch,
                            sync_every=_sync_every,
                            delay=_delay,
                            resume=_resume,
                            early_stop_duplicate_pages=_early_stop,
                            status_callback=_cb,
                            pause_check=_pause_ev.is_set,
                        )
                        _state["result"] = res
                    except Exception as exc:
                        _state["error"] = str(exc)
                    finally:
                        _state["running"] = False

                t = threading.Thread(target=_worker, daemon=True)
                bg["thread"] = t
                t.start()
                st.rerun()

            if pause_btn and bg["pause_event"] is not None:
                bg["pause_event"].set()
                bg["message"] = "⏸️ Đang gửi tín hiệu tạm dừng... Chờ lưu nốt lô hiện tại và đồng bộ Parquet!"
                st.warning(bg["message"])

            # Hiển thị tiến độ live khi luồng nền đang chạy
            if is_running:
                st.progress(bg["progress"])
                st.info(bg["message"])
                time.sleep(1.0)
                st.rerun()
            else:
                if bg["error"]:
                    st.error(f"Lỗi khi chạy hàng đợi: {bg['error']}")
                elif bg["result"] and bg["result"].get("source_domain") == platform:
                    last_res = bg["result"]
                    finfo = last_res.get("file_info")
                    if last_res.get("paused"):
                        st.warning(
                            f"⏸️ Đã tạm dừng an toàn sau **⏱️ {last_res.get('elapsed_text', '0.0s')}**! "
                            f"Đã lưu thêm **{last_res['total_inserted']:,}** bình luận mới"
                            + (
                                f" vào `{finfo['path']}` (**{finfo['row_count']:,} dòng**, **{finfo['size_mb']:.2f} MB**)."
                                if finfo
                                else "."
                            )
                            + " Bấm **🚀 Chạy hàng đợi** (chế độ Resume) để cào tiếp đúng chỗ vừa dừng."
                        )
                    elif finfo:
                        st.success(
                            f"Vừa chạy xong **{last_res['processed_links']} link** trong **⏱️ {last_res.get('elapsed_text', '0.0s')}**: "
                            f"thêm mới **{last_res['total_inserted']:,}** (trùng {last_res['total_already_existed']:,}) → "
                            f"`{finfo['path']}` (**{finfo['row_count']:,} dòng**, **{finfo['size_mb']:.2f} MB**)."
                        )

            st.divider()

            # --- DANH SÁCH ĐÃ CRAWL XONG ---
            done_items = store.list_queue(platform, status="completed")
            hd_done1, hd_done2 = st.columns([3, 1])
            hd_done1.subheader(f"✅ Các link đã crawl ({len(done_items)} link)")
            if hd_done2.button(
                "🗑️ Xóa lịch sử",
                key=f"clear_done_{platform}",
                disabled=(len(done_items) == 0 or is_running or external_running),
                use_container_width=True,
            ):
                store.clear_queue(platform, status="completed")
                st.rerun()

            if done_items:
                for item in done_items:
                    dc1, dc2, dc3, dc4 = st.columns([1.1, 2.0, 2.5, 1.0])
                    badge = "✅ Đã crawl" if item["status"] == "done" else "❌ Lỗi"
                    dc1.markdown(f"**{badge}**")
                    dc2.markdown(f"`{item['item_id']}`" + (f" — {item['item_name']}" if item.get("item_name") else ""))
                    dc3.caption(f"{item.get('last_result') or ''} • {item.get('finished_at') or ''}")
                    if dc4.button("🔁 Crawl lại", key=f"requeue_{item['queue_id']}", disabled=is_running or external_running, help="Đưa lại vào hàng đợi"):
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
                "- Bấm **⏸️ Tạm dừng** bất kỳ lúc nào để dừng êm ái, tự lưu lô cuối & đồng bộ Parquet.\n"
                "- Sau khi đồng bộ Parquet, SQLite staging tự động được dọn gọn (chỉ giữ mã `seen_ids` chống trùng)."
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
        b_col1, b_col2, b_col3 = st.columns(3)
        sync_now = b_col1.button(
            "💾 Đồng bộ Parquet & Dọn gọn Checkpoint",
            type="primary",
            disabled=is_running or external_running,
            use_container_width=True,
        )
        recalc_only = b_col2.button("🔄 Tính lại file thống kê", disabled=is_running or external_running, use_container_width=True)

        if b_col3.button('🔄 Làm mới màn hình', use_container_width=True):
            st.rerun()
        if external_running:
            from src.ui.crawl_stats import read_stats
            live_data = read_stats(Path(output_dir))
            st.info(
                f"Google Play đang crawl nền: {live_data['total_reviews']:,} review đã thu; "
                f"{live_data['pending']:,} review đang chờ đồng bộ. "
                "Các nút ghi dữ liệu tạm khóa trong lúc job chạy."
            )

        if sync_now:
            with st.spinner("Đang xuất, sắp xếp lại file .parquet và thu gọn checkpoint.sqlite3..."):
                sync_res = store.sync_all_platforms(vacuum=True)
                catalog = sync_res["summary"]
            st.success(
                f"Đã đồng bộ & dọn gọn xong! Tổng Parquet: **{catalog['total_rows']:,} dòng** "
                f"(**{catalog['total_size_mb']:.2f} MB**) • Checkpoint hiện còn: **{catalog.get('checkpoint_mb', 0.0):.2f} MB**."
            )
        elif recalc_only:
            catalog = store.update_catalog_summary()
        else:
            catalog = store.load_catalog_summary()

        c_m1, c_m2, c_m3, c_m4, c_m5 = st.columns(5)
        c_m1.metric("Tổng số comment", f"{catalog.get('total_rows', 0):,}")
        c_m2.metric("Tổng sản phẩm / App", f"{catalog.get('total_items', 0):,}")
        c_m3.metric("Dung lượng Parquet", f"{catalog.get('total_size_mb', 0.0):.2f} MB")
        c_m4.metric("Dung lượng Checkpoint", f"{catalog.get('checkpoint_mb', store.get_checkpoint_size_mb()):.2f} MB")
        c_m5.metric("Ổ đĩa còn trống", f"{store.get_disk_free_gb():.1f} GB")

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
                    "Tổng số comment (Parquet)": r["row_count"],
                    "Chờ đồng bộ (SQLite)": r.get("pending_sync_rows", 0),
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


if __name__ == "__main__" and _is_streamlit_context():
    main()
