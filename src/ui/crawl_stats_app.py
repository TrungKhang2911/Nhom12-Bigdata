"""Dedicated crawl-data statistics entrypoint; no query parameters required."""
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import streamlit as st
from src.ui.crawl_stats import render_stats

st.set_page_config(page_title='Google Play | crawl-data | Live Stats', page_icon='📊', layout='wide')
render_stats(ROOT_DIR / 'data' / 'crawled')
