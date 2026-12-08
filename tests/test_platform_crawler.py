import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from src.ingestion.platform_crawler import (
    UNIFIED_COLUMNS,
    PlatformParquetStore,
    crawl_single_target,
    crawl_url_batch,
    make_job_key,
    normalize_event,
    parse_url_list,
    run_platform_queue,
)


def _tiki_event(item_id: str, rev_id: int, ts: int, text: str = "Bình luận mẫu"):
    return {
        "source_domain": "tiki",
        "item_id": item_id,
        "country": "vn",
        "language": None,
        "collected_at": "2026-12-02T10:00:00+00:00",
        "app": {
            "id": int(item_id),
            "name": f"Sản phẩm {item_id}",
            "categories": {"name": "Sách"},
            "brand": {"name": "NXB Trẻ"},
        },
        "review": {
            "id": rev_id,
            "content": text,
            "rating": 5,
            "created_at": ts,
            "thank_count": 3,
            "created_by": {"name": "Nguyen Van A"},
        },
    }


class TestPlatformCrawler(unittest.TestCase):
    def test_parse_url_list_handles_multiple_dedup_and_errors(self):
        text = """
        https://tiki.vn/sach-a-p100.html
        # comment line
        https://tiki.vn/sach-a-p100.html?spid=999
        https://tiki.vn/sach-b-p200.html
        https://tiki.vn/link-sai
        """
        valid, errors = parse_url_list("tiki", text)
        self.assertEqual([v["item_id"] for v in valid], ["100", "200"])
        self.assertEqual(len(errors), 1)

    def test_normalize_event_all_three_platforms_unified_schema(self):
        tiki_rec = normalize_event(_tiki_event("100", 1, 1700000000))
        self.assertEqual(list(tiki_rec.keys()), UNIFIED_COLUMNS)
        self.assertEqual(tiki_rec["user_name"], "Nguyen Van A")
        self.assertEqual(tiki_rec["helpful_votes"], 3)
        self.assertEqual(tiki_rec["category"], "Sách")
        self.assertEqual(tiki_rec["brand_or_developer"], "NXB Trẻ")

        gp_rec = normalize_event(
            {
                "source_domain": "google_play",
                "item_id": "com.example.app",
                "country": "vn",
                "language": "vi",
                "collected_at": "2026-12-02T10:00:00+00:00",
                "app": {"title": "App X", "genre": "Finance", "developer": "Dev X"},
                "review": {
                    "reviewId": "gp-1",
                    "userName": "User GP",
                    "score": 4,
                    "at": "2026-12-01T12:00:00Z",
                    "thumbsUpCount": 12,
                    "content": "App ổn",
                },
            }
        )
        self.assertEqual(list(gp_rec.keys()), UNIFIED_COLUMNS)
        self.assertEqual(gp_rec["user_name"], "User GP")
        self.assertEqual(gp_rec["helpful_votes"], 12)
        self.assertEqual(gp_rec["category"], "Finance")
        self.assertEqual(gp_rec["brand_or_developer"], "Dev X")

        as_rec = normalize_event(
            {
                "source_domain": "app_store",
                "item_id": "284882215",
                "country": "vn",
                "language": None,
                "collected_at": "2026-12-02T10:00:00+00:00",
                "app": {"trackName": "Facebook", "primaryGenreName": "Social", "sellerName": "Meta"},
                "review": {
                    "id": {"label": "as-1"},
                    "author": {"name": {"label": "User iOS"}},
                    "im:rating": {"label": "2"},
                    "updated": {"label": "2026-12-01T08:00:00+00:00"},
                    "im:voteSum": {"label": "5"},
                    "content": {"label": "Hơi lag"},
                },
            }
        )
        self.assertEqual(list(as_rec.keys()), UNIFIED_COLUMNS)
        self.assertEqual(as_rec["user_name"], "User iOS")
        self.assertEqual(as_rec["helpful_votes"], 5)
        self.assertEqual(as_rec["rating"], 2.0)

    def test_single_parquet_updates_in_place_and_keeps_sorted_order(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = PlatformParquetStore(output_dir=Path(tmp))

            # Đợt 1: crawl sản phẩm 200 (trước) rồi sản phẩm 100 (sau)
            def fake_pages_round1(job, cursor, **options):
                if job["app_id"] == "200":
                    yield [_tiki_event("200", 201, 1700000100), _tiki_event("200", 202, 1700000300)], {"page": 2}, True
                elif job["app_id"] == "100":
                    yield [_tiki_event("100", 101, 1700000200)], {"page": 2}, False

            with patch("src.ingestion.source_pages.pages", side_effect=fake_pages_round1):
                targets, _ = parse_url_list("tiki", "https://tiki.vn/b-p200.html\nhttps://tiki.vn/a-p100.html")
                crawl_url_batch(store, "tiki", targets, limit=None, delay=0)

            # Đợt 2: thêm 1 review mới hơn cho 100 (ts=1700000500) và 1 review giữa cho 200 (ts=1700000200)
            def fake_pages_round2(job, cursor, **options):
                if job["app_id"] == "100":
                    yield [_tiki_event("100", 102, 1700000500), _tiki_event("100", 101, 1700000200)], {"page": 2}, True
                elif job["app_id"] == "200":
                    yield [_tiki_event("200", 203, 1700000200)], {"page": 2}, True

            with patch("src.ingestion.source_pages.pages", side_effect=fake_pages_round2):
                targets2, _ = parse_url_list("tiki", "100\n200")
                crawl_url_batch(store, "tiki", targets2, limit=None, delay=0, resume=False, early_stop_duplicate_pages=0)

            # Đúng 1 file duy nhất `tiki.parquet`
            parquet_files = list(Path(tmp).glob("*.parquet"))
            self.assertEqual([p.name for p in parquet_files], ["tiki.parquet"])

            df = pd.read_parquet(parquet_files[0])
            self.assertEqual(list(df.columns), UNIFIED_COLUMNS)
            # Không trùng lặp (101 chỉ xuất hiện 1 lần): tổng 5 dòng
            self.assertEqual(len(df), 5)
            # Sắp xếp chuẩn theo (item_id ASC, review_time DESC):
            # item 100: rev 102 (500) -> rev 101 (200)
            # item 200: rev 202 (300) -> rev 203 (200) -> rev 201 (100)
            self.assertEqual(
                list(zip(df["item_id"], df["source_review_id"])),
                [("100", "102"), ("100", "101"), ("200", "202"), ("200", "203"), ("200", "201")],
            )

            # Kiểm tra file thống kê riêng `catalog_summary.json` tự động lưu số sản phẩm, dung lượng & số comment từng sản phẩm
            self.assertTrue(store.summary_path.exists())
            catalog = store.load_catalog_summary()
            self.assertEqual(catalog["total_rows"], 5)
            self.assertEqual(catalog["total_items"], 2)
            tiki_info = catalog["platforms"]["tiki"]
            self.assertEqual(tiki_info["row_count"], 5)
            self.assertEqual(tiki_info["item_count"], 2)
            by_item = {it["item_id"]: it["comment_count"] for it in tiki_info["items"]}
            self.assertEqual(by_item, {"100": 2, "200": 3})

    def test_checkpoint_resume_and_early_stop_preserves_old_cursor(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = PlatformParquetStore(output_dir=Path(tmp))
            jk = make_job_key("tiki", "100", "vn", None)

            # Lần 1: cào giới hạn 2 dòng -> dừng ở page 2
            def fake_pages_resume(job, cursor, **options):
                if cursor.get("page", 1) == 1:
                    yield [_tiki_event("100", 10, 1700000100), _tiki_event("100", 9, 1700000090)], {"page": 2}, False
                    yield [_tiki_event("100", 8, 1700000080)], {"page": 3}, True
                elif cursor.get("page") == 2:
                    yield [_tiki_event("100", 8, 1700000080)], {"page": 3}, True

            with patch("src.ingestion.source_pages.pages", side_effect=fake_pages_resume):
                r1 = crawl_single_target(store, "tiki", "100", limit=2, delay=0, resume=True)
                self.assertEqual(r1["inserted"], 2)
                self.assertEqual(store.get_checkpoint(jk)["cursor"], {"page": 2})

            # Lần 2: chạy Early-Stop cập nhật mới -> có 1 review mới (id=11), sau đó 2 trang trùng -> dừng sớm & giữ nguyên cursor page 2!
            pages_called = []

            def fake_pages_catchup(job, cursor, **options):
                pages_called.append(1)
                yield [_tiki_event("100", 11, 1700000110), _tiki_event("100", 10, 1700000100)], {"page": 2}, False
                pages_called.append(2)
                yield [_tiki_event("100", 10, 1700000100), _tiki_event("100", 9, 1700000090)], {"page": 3}, False
                pages_called.append(3)
                yield [_tiki_event("100", 9, 1700000090)], {"page": 4}, False
                pages_called.append(4)
                yield [_tiki_event("100", 1, 1700000001)], {"page": 5}, True

            with patch("src.ingestion.source_pages.pages", side_effect=fake_pages_catchup):
                r2 = crawl_single_target(
                    store, "tiki", "100", limit=None, delay=0, resume=False, early_stop_duplicate_pages=2
                )
                self.assertTrue(r2["stopped_early"])
                self.assertEqual(pages_called, [1, 2, 3])
                self.assertEqual(r2["inserted"], 1)
                # Checkpoint cũ (page 2) vẫn nguyên vẹn!
                self.assertEqual(store.get_checkpoint(jk)["cursor"], {"page": 2})

    def test_queue_lifecycle_moves_completed_items_out_of_pending(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = PlatformParquetStore(output_dir=Path(tmp))
            store.enqueue_url("tiki", "https://tiki.vn/a-p100.html")
            store.enqueue_url("tiki", "https://tiki.vn/b-p200.html")

            # Không cho thêm trùng cùng item_id đang pending
            with self.assertRaises(ValueError):
                store.enqueue_url("tiki", "https://tiki.vn/a-p100.html")

            self.assertEqual(len(store.list_queue("tiki", status="pending")), 2)

            def fake_pages(job, cursor, **options):
                yield [_tiki_event(job["app_id"], int(job["app_id"]) + 1, 1700000100)], {"page": 2}, True

            with patch("src.ingestion.source_pages.pages", side_effect=fake_pages):
                res = run_platform_queue(store, "tiki", limit=None, delay=0)

            self.assertEqual(res["processed_links"], 2)
            self.assertEqual(res["total_inserted"], 2)
            # Hàng đợi pending phải trống, cả 2 link đã chuyển sang completed (done)
            self.assertEqual(len(store.list_queue("tiki", status="pending")), 0)
            done = store.list_queue("tiki", status="completed")
            self.assertEqual(len(done), 2)
            self.assertTrue(all(d["status"] == "done" for d in done))
            self.assertIn("⏱️", done[0]["last_result"])
            self.assertIn("elapsed_text", res)

    def test_periodic_parquet_sync_and_sync_all_platforms(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = PlatformParquetStore(output_dir=Path(tmp))

            def fake_pages(job, cursor, **options):
                yield [_tiki_event("100", 1, 1700000100), _tiki_event("100", 2, 1700000200)], {"page": 2}, False
                yield [_tiki_event("100", 3, 1700000300), _tiki_event("100", 4, 1700000400)], {"page": 3}, True

            with patch("src.ingestion.source_pages.pages", side_effect=fake_pages), patch.object(
                store, "sync_platform_parquet", wraps=store.sync_platform_parquet
            ) as spy_sync:
                res = crawl_single_target(
                    store, "tiki", "100", limit=None, batch_size=2, sync_every=2, delay=0
                )

            # 2 lần định kỳ (sau lô 1 và lô 2) + 1 lần kết thúc link = 3 lần sync
            self.assertGreaterEqual(spy_sync.call_count, 2)
            self.assertGreaterEqual(res["elapsed_seconds"], 0.0)
            all_res = store.sync_all_platforms(vacuum=True)
            self.assertEqual(all_res["summary"]["total_rows"], 4)

    def test_pause_keeps_item_in_pending_and_cleans_staging(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = PlatformParquetStore(output_dir=Path(tmp))
            store.enqueue_url("tiki", "https://tiki.vn/a-p100.html")

            page_calls = []

            def fake_pages(job, cursor, **options):
                page_calls.append(1)
                yield [_tiki_event("100", 1, 1700000100)], {"page": 2}, False
                page_calls.append(2)
                yield [_tiki_event("100", 2, 1700000200)], {"page": 3}, True

            # Giả lập người dùng bấm Pause ngay sau khi nhận trang 1
            with patch("src.ingestion.source_pages.pages", side_effect=fake_pages):
                res = run_platform_queue(
                    store,
                    "tiki",
                    limit=None,
                    batch_size=10,
                    delay=0,
                    pause_check=lambda: len(page_calls) >= 1,
                )

            self.assertTrue(res["paused"])
            self.assertEqual(page_calls, [1])
            self.assertEqual(res["total_inserted"], 1)
            # Link vẫn phải nằm trong `pending` để bấm chạy lại là Resume tiếp!
            pending = store.list_queue("tiki", status="pending")
            self.assertEqual(len(pending), 1)
            self.assertIn("tạm dừng", pending[0]["last_result"])
            # Staging SQLite đã được dọn sạch sau khi sync sang Parquet, nhưng seen_ids vẫn giữ chống trùng
            with store._connect() as conn:
                staging_left = conn.execute("SELECT COUNT(*) FROM reviews").fetchone()[0]
                seen_cnt = conn.execute("SELECT COUNT(*) FROM seen_ids").fetchone()[0]
            self.assertEqual(staging_left, 0)
            self.assertEqual(seen_cnt, 1)

    def test_enqueue_urls_bulk_adds_multiple_and_skips_duplicates(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = PlatformParquetStore(output_dir=Path(tmp))
            text = """
            https://apps.apple.com/vn/app/app-1/id111111
            https://apps.apple.com/vn/app/app-2/id222222
            https://apps.apple.com/vn/app/invalid-link
            """
            r1 = store.enqueue_urls_bulk("app_store", text)
            self.assertEqual(r1["added"], 2)
            self.assertEqual(r1["skipped_duplicate"], 0)
            self.assertEqual(len(r1["errors"]), 1)

            # Dán lại lần nữa -> bỏ qua trùng cả 2
            r2 = store.enqueue_urls_bulk("app_store", text)
            self.assertEqual(r2["added"], 0)
            self.assertEqual(r2["skipped_duplicate"], 2)


if __name__ == "__main__":
    unittest.main()
