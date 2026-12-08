import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from src.ingestion.google_play_local import collect_target
from src.ingestion.platform_crawler import PlatformParquetStore, make_job_key

APP = 'com.example.app'

def event(index):
    return {'source_domain': 'google_play', 'item_id': APP, 'country': 'vn', 'language': 'vi',
            'collected_at': '2026-12-02T15:00:00+00:00', 'app': {'title': 'Example'},
            'review': {'reviewId': str(index), 'content': 'Tot', 'score': 4}}

class LocalRunnerTests(unittest.TestCase):
    def test_full_page_saved_before_target_stop_and_resume(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = PlatformParquetStore(tmp)
            stop = Path(tmp) / 'STOP'
            with patch('src.ingestion.google_play_local.pages', return_value=iter_pages()):
                result = collect_target(store, APP, 1, time.monotonic() + 10, stop, delay=0)
            self.assertEqual(result['saved'], 3)
            cp = store.get_checkpoint(make_job_key('google_play', APP, 'vn', 'vi'))
            self.assertEqual(cp['cursor'], {'token': 'page2'})
            def remaining(job, cursor, **options):
                self.assertEqual(cursor, {'token': 'page2'})
                yield [event(4)], {}, True
            with patch('src.ingestion.google_play_local.pages', side_effect=remaining):
                result = collect_target(store, APP, 4, time.monotonic() + 10, stop, delay=0)
            self.assertEqual((result['saved'], result['status']), (4, 'exhausted'))

    def test_stop_file_prevents_network(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = PlatformParquetStore(tmp)
            stop = Path(tmp) / 'STOP'
            stop.touch()
            with patch('src.ingestion.google_play_local.pages', return_value=iter_pages()) as stream:
                result = collect_target(store, APP, 10, time.monotonic() + 10, stop, delay=0)
            self.assertEqual(result['status'], 'paused')
            self.assertIsNone(store.get_checkpoint(make_job_key('google_play', APP, 'vn', 'vi')))

    def test_committed_page_survives_network_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = PlatformParquetStore(tmp)
            def broken(*args, **kwargs):
                yield [event(1)], {'token': 'saved'}, False
                raise TimeoutError('network')
            with patch('src.ingestion.google_play_local.pages', side_effect=broken):
                with self.assertRaises(TimeoutError):
                    collect_target(store, APP, 10, time.monotonic() + 10, Path(tmp) / 'STOP', delay=0)
            cp = store.get_checkpoint(make_job_key('google_play', APP, 'vn', 'vi'))
            self.assertEqual((cp['total_saved'], cp['cursor']), (1, {'token': 'saved'}))

def iter_pages():
    yield [event(1), event(2), event(3)], {'token': 'page2'}, False
    yield [event(4)], {}, True

class SizeTargetTests(unittest.TestCase):
    def test_rounds_keep_growing_for_size_target(self):
        from itertools import islice
        from src.ingestion.google_play_local import round_targets
        self.assertEqual(list(islice(round_targets([5, 2], grow=True), 5)), [2, 5, 10, 20, 40])
        self.assertEqual(list(round_targets([5, 2])), [2, 5])

    def test_size_check_uses_actual_file_bytes(self):
        from src.ingestion.google_play_local import size_goal_reached
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / 'google_play.parquet'
            self.assertFalse(size_goal_reached(tmp, 10))
            p.write_bytes(b'123456789')
            self.assertFalse(size_goal_reached(tmp, 10))
            p.write_bytes(b'1234567890')
            self.assertTrue(size_goal_reached(tmp, 10))
            self.assertFalse(size_goal_reached(tmp, 0))

    def test_size_stop_preserves_full_page_and_cursor(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = PlatformParquetStore(tmp)
            def source(*args, **kwargs):
                yield [event(1), event(2)], {'token': 'next'}, False
                raise AssertionError('Must stop before fetching another page')
            with patch('src.ingestion.google_play_local.pages', side_effect=source):
                result = collect_target(store, APP, 100, float('inf'), Path(tmp) / 'STOP',
                                        delay=0, target_bytes=1, sync_every=1)
            self.assertEqual(result['status'], 'size_target_reached')
            self.assertEqual(result['saved'], 2)
            cp = store.get_checkpoint(make_job_key('google_play', APP, 'vn', 'vi'))
            self.assertEqual(cp['cursor'], {'token': 'next'})
            import pandas as pd
            df = pd.read_parquet(Path(tmp) / 'google_play.parquet')
            self.assertEqual(len(df), 2)
            self.assertTrue(df.record_id.is_unique)

class ExportOnFailureTests(unittest.TestCase):
    def test_metadata_failure_does_not_export_unchanged_file_per_app(self):
        from src.ingestion.google_play_local import main
        calls = []
        original = PlatformParquetStore.sync_platform_parquet
        def sync(store, *args, **kwargs):
            calls.append(True)
            return original(store, *args, **kwargs)
        def failed(*args, **kwargs):
            raise ValueError('metadata unavailable')
            yield
        with tempfile.TemporaryDirectory() as tmp:
            with patch('src.ingestion.google_play_local.SEEDS', [APP]), \
                 patch('src.ingestion.google_play_local.pages', side_effect=failed), \
                 patch.object(PlatformParquetStore, 'sync_platform_parquet', new=sync), \
                 self.assertLogs(level='ERROR'):
                main(['--output-dir', tmp, '--hours', '.01', '--max-apps', '1',
                      '--targets', '2', '--no-discover'])
            self.assertEqual(len(calls), 1)  # Final recovery export only.

    def test_partial_page_failure_is_still_exported(self):
        import json
        import pandas as pd
        from src.ingestion.google_play_local import main
        def failed(*args, **kwargs):
            yield [event(1)], {'token': 'saved'}, False
            raise TimeoutError('network unavailable')
        with tempfile.TemporaryDirectory() as tmp:
            with patch('src.ingestion.google_play_local.SEEDS', [APP]), \
                 patch('src.ingestion.google_play_local.pages', side_effect=failed), \
                 self.assertLogs(level='ERROR'):
                main(['--output-dir', tmp, '--hours', '.01', '--max-apps', '1',
                      '--targets', '2', '--no-discover'])
            df = pd.read_parquet(Path(tmp) / 'google_play.parquet')
            self.assertEqual(len(df), 1)
            report = json.loads((Path(tmp) / 'google_play_run.json').read_text())
            self.assertEqual(report['results'][APP]['status'], 'error')
