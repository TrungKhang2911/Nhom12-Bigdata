"""Read-only live statistics for the crawl-data branch's local Google Play data."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
import sqlite3
import time
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import streamlit as st


def read_stats(folder: Path):
    folder = Path(folder).resolve()
    def read_json(name):
        path = folder / name
        try:
            return json.loads(path.read_text(encoding='utf-8-sig'))
        except (OSError, ValueError):
            return {}
    catalog = read_json('catalog_summary.json')
    run = read_json('google_play_run.json')
    supervisor = read_json('google_play_supervisor.json')
    path = folder / 'google_play.parquet'
    parquet_rows = pq.ParquetFile(path).metadata.num_rows if path.exists() else 0
    parquet_bytes = path.stat().st_size if path.exists() else 0
    counts, pending = {}, 0
    dbpath = folder / '.state/checkpoint.sqlite3'
    if dbpath.exists():
        connection = sqlite3.connect(dbpath.as_uri() + '?mode=ro', uri=True, timeout=5)
        try:
            connection.execute('BEGIN')
            counts = dict(connection.execute(
                'SELECT item_id,COUNT(*) FROM seen_ids WHERE source_domain=? GROUP BY item_id',
                ('google_play',)).fetchall())
            pending = connection.execute(
                'SELECT COUNT(*) FROM reviews WHERE source_domain=?', ('google_play',)).fetchone()[0]
        finally:
            connection.close()
    details = {row['item_id']: row for row in catalog.get('platforms', {}).get('google_play', {}).get('items', [])}
    if not counts:
        counts = {key: row['comment_count'] for key, row in details.items()}
    items = []
    for app_id, count in counts.items():
        item = details.get(app_id, {})
        items.append({'App ID': app_id, 'Ứng dụng': item.get('item_name') or app_id,
                      'Nhóm': item.get('category') or '', 'Đã thu': count,
                      'Trong Parquet': item.get('comment_count', 0),
                      'Điểm trung bình': item.get('avg_rating')})
    return {'folder': folder, 'file': path, 'parquet_rows': parquet_rows,
            'parquet_bytes': parquet_bytes, 'total_reviews': sum(counts.values()),
            'pending': pending, 'items': sorted(items, key=lambda row: row['Đã thu'], reverse=True),
            'run': run, 'supervisor': supervisor, 'catalog_updated_at': catalog.get('updated_at')}


def render_stats(folder: Path):
    st.title('📊 Thống kê crawl Google Play')
    current_time = datetime.now(timezone(timedelta(hours=7))).strftime('%H:%M:%S %d/%m/%Y')
    st.caption(f'Nhóm 12 · nhánh crawl-data · cập nhật màn hình lúc {current_time}')
    with st.sidebar:
        st.header('Theo dõi crawl')
        refresh = st.checkbox('Tự làm mới mỗi 15 giây', value=True)
        if st.button('🔄 Làm mới ngay', use_container_width=True):
            st.rerun()
        st.caption('Trang chỉ đọc dữ liệu. Làm mới hoặc đóng trang không dừng crawler.')
        st.write('Thư mục dữ liệu')
        st.code(str(Path(folder).resolve()), language=None)
    try:
        data = read_stats(folder)
    except (OSError, sqlite3.Error, ValueError) as exc:
        st.warning(f'Dữ liệu đang được cập nhật, trang sẽ thử đọc lại: {exc}')
        if refresh:
            time.sleep(15)
            st.rerun()
        return
    c1,c2,c3,c4 = st.columns(4)
    c1.metric('Review đã thu', f"{data['total_reviews']:,}")
    c2.metric('Số app có dữ liệu', f"{len(data['items']):,}")
    c3.metric('Dung lượng Parquet', f"{data['parquet_bytes']/1048576:,.2f} MiB")
    c4.metric('Chờ đồng bộ', f"{data['pending']:,}")
    st.caption(f"Đã xuất vào Parquet: {data['parquet_rows']:,} dòng. Số review đã thu gồm cả phần đang chờ đồng bộ.")
    if data['run'].get('mode') == 'diverse':
        run = data['run']
        st.info('Ưu tiên app mới, tự tìm thêm app và luân phiên tải tiếp. Không đặt trần review mỗi app.')
        st.caption(f"Ứng viên: {run.get('candidates', 0):,} · App mới có dữ liệu trong lượt chạy: {run.get('new_collected_apps', 0):,} · Từ khóa đã tìm: {run.get('discovery_completed', 0)}/{run.get('discovery_total', 0)}")
    elif data['run'].get('continuous') and not data['run'].get('target_bytes'):
        st.info('Đang crawl liên tục, không đặt giới hạn dung lượng.')
    else:
        goal = data['run'].get('target_bytes') or 1073741824
        ratio = data['parquet_bytes']/goal
        st.progress(min(1.0, ratio))
        st.write(f"Mục tiêu {goal/1073741824:g} GiB · hiện đạt **{ratio*100:.2f}%**")
    status = data['run'].get('status', 'unknown')
    labels = {'running':'Đang chạy', 'paused':'Đã tạm dừng', 'size_target_reached':'Đã đạt dung lượng mục tiêu',
              'error':'Job có lỗi', 'source_exhausted_before_size_target':'Nguồn trả hết trước mục tiêu'}
    labels.update({'source_exhausted': 'Nguồn đã trả hết review', 'sources_exhausted_or_unavailable': 'Các nguồn đã trả hết hoặc không truy cập được'})
    st.write(f"Trạng thái trong báo cáo: **{labels.get(status,status)}**")
    guard = data.get('supervisor', {})
    if guard:
        st.caption(f"Giám sát: {guard.get('status', 'unknown')} · Số lần tự chạy lại: {guard.get('restart_count', 0)}")
    if status == 'error':
        st.error(data['run'].get('error') or 'Crawler đã thoát do lỗi. Kiểm tra trạng thái giám sát và log.')
    st.caption(f"Lần cập nhật thống kê Parquet: {data['catalog_updated_at'] or 'Chưa có'}. Mốc thời gian trong báo cáo dùng UTC.")
    st.subheader('Số lượng review từng app')
    search = st.text_input('Tìm theo tên app, ID hoặc nhóm ứng dụng')
    table = pd.DataFrame(data['items'])
    if not table.empty:
        if search:
            mask = table[['App ID','Ứng dụng','Nhóm']].fillna('').agg(' '.join,axis=1).str.contains(search,case=False,regex=False)
            table = table[mask]
        st.dataframe(table, hide_index=True, use_container_width=True)
        st.subheader('Các app có nhiều review nhất')
        st.bar_chart(table.head(15).set_index('Ứng dụng')['Đã thu'])
    failures = [{'App ID': key, 'Lỗi': value.get('error','')} for key,value in data['run'].get('results',{}).items()
                if value.get('status') == 'error']
    if failures:
        with st.expander(f'App lỗi trong đợt hiện tại ({len(failures)})'):
            st.dataframe(pd.DataFrame(failures), hide_index=True, use_container_width=True)
    st.caption(f"File đang thống kê: {data['file']}")
    if refresh:
        time.sleep(15)
        st.rerun()
