import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

import pandas as pd
from src.ingestion.google_play_diverse import load_assignment, main, owner_for, select_turns, read_ids
from src.ingestion.google_play_discovery import search_queries
from src.ingestion.google_play_local import collect_target
from src.ingestion.platform_crawler import PlatformParquetStore, make_job_key, normalize_event

def event(app, index):
    return {'source_domain': 'google_play', 'item_id': app, 'country': 'vn', 'language': 'vi',
            'collected_at': '2026-12-06T00:00:00+00:00', 'app': {'title': app},
            'review': {'reviewId': str(index), 'content': 'Tot', 'score': 4}}

class DiverseTests(unittest.TestCase):
    def test_slices_resume_full_pages_without_a_per_app_review_cap(self):
        app = 'com.example.app'
        cursors = []
        def pages(job, cursor, **options):
            cursors.append(cursor)
            start = int(cursor.get('offset', 0))
            for offset in range(start, 9, 3):
                yield [event(app, i) for i in range(offset, offset+3)], {'offset': offset+3}, offset == 6
        with tempfile.TemporaryDirectory() as tmp:
            store = PlatformParquetStore(tmp)
            for expected in (3, 6, 9):
                with patch('src.ingestion.google_play_local.pages', side_effect=pages):
                    result = collect_target(store, app, None, time.monotonic()+10, Path(tmp)/'STOP',
                                            delay=0, page_slice=1)
                self.assertEqual(result['saved'], expected)
                self.assertEqual(result['status'], 'exhausted' if expected == 9 else 'yielded')
            self.assertEqual(cursors, [{}, {'offset': 3}, {'offset': 6}])
            store.sync_platform_parquet('google_play')
            df = pd.read_parquet(Path(tmp)/'google_play.parquet')
            self.assertEqual(len(df), 9)
            self.assertTrue(df.record_id.is_unique)

    def test_future_apps_have_one_owner_and_existing_reservations_win(self):
        config = {'workers': ['son', 'teammate'], 'owners': {'com.old.app': 'son', 'com.new.App': 'teammate'}}
        ids = [f'com.example.app{i}' for i in range(2000)] + list(config['owners'])
        son = {a for a in ids if owner_for(a, config) == 'son'}
        teammate = {a for a in reversed(ids) if owner_for(a, config) == 'teammate'}
        self.assertFalse(son & teammate)
        self.assertEqual(son | teammate, set(ids))
        self.assertIn('com.old.app', son)
        self.assertIn('com.new.App', teammate)
        self.assertGreater(len(son), 800)
        self.assertGreater(len(teammate), 800)

    def test_new_apps_first_then_fair_rotation_with_exhausted_apps_skipped(self):
        apps = ['com.old.app', 'com.new.app', 'com.done.app']
        counts = {'com.old.app': {'saved': 100000, 'exhausted': False},
                  'com.done.app': {'saved': 20, 'exhausted': True}}
        self.assertEqual(select_turns(apps, counts, {}, set(), 10), ['com.new.app'])
        counts['com.new.app'] = {'saved': 199, 'exhausted': False}
        self.assertEqual(select_turns(apps, counts, {'com.new.app': 1}, set(), 1), ['com.old.app'])
        self.assertEqual(select_turns(apps, counts, {'com.new.app': 1, 'com.old.app': 2}, set(), 1), ['com.new.app'])

    def test_discovery_crawl_and_restart_keep_candidates_and_resume_reviews(self):
        old, new = 'com.old.app', 'com.new.app'
        calls = []
        def pages(job, cursor, **options):
            app = job['app_id']
            calls.append((app, cursor))
            yield [event(app, 2 if cursor else 1)], {'token': 'next'} if not cursor else {}, bool(cursor)
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            ids = folder/'input.txt'
            ids.write_text(old, encoding='utf-8')
            store = PlatformParquetStore(folder)
            store.save_batch(job_key=make_job_key('google_play', old, 'vn', 'vi'), source='google_play',
                             country='vn', language='vi', item_id=old, records=[normalize_event(event(old, 1))],
                             cursor={'token': 'next'}, exhausted=False)
            args = ['--output-dir', tmp, '--hours', '.01', '--workers', '1', '--pages-per-turn', '1',
                    '--apps-file', str(ids)]
            with patch('src.ingestion.google_play_diverse.search_queries', return_value=['discover new']), \
                 patch('src.ingestion.google_play_diverse.discover', return_value={'results': [{'appId': new}]}) as search, \
                 patch('src.ingestion.google_play_local.pages', side_effect=pages), \
                 patch('src.ingestion.google_play_local.PersistentGoogleClient'):
                self.assertEqual(main(args), 0)
            self.assertEqual(calls[0][0], new)
            self.assertEqual([app for app, _ in calls], [new, old, new])
            self.assertEqual(search.call_count, 1)
            state = json.loads((folder/'google_play_diverse_state.json').read_text())
            self.assertIn(new, state['app_ids'])
            report = json.loads((folder/'google_play_run.json').read_text())
            self.assertEqual(report['collected_apps'], 2)
            self.assertIsNone(report['per_app_review_limit'])
            self.assertEqual(report['status'], 'source_exhausted')
            df = pd.read_parquet(folder/'google_play.parquet')
            self.assertEqual(len(df), 4)
            with patch('src.ingestion.google_play_diverse.search_queries', return_value=['discover new']), \
                 patch('src.ingestion.google_play_diverse.discover') as again:
                self.assertEqual(main(args), 0)
                again.assert_not_called()

    def test_assignment_mismatch_is_rejected_before_writing_collection(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            config = p/'assignment.json'
            config.write_text(json.dumps({'workers': ['son', 'teammate'], 'owners': {}}))
            state = p/'google_play_diverse_state.json'
            state.write_text(json.dumps({'assignment_signature': 'other', 'worker': 'son'}))
            before = state.read_bytes()
            with self.assertRaises(SystemExit):
                main(['--output-dir', tmp, '--assignments-file', str(config)])
            self.assertEqual(before, state.read_bytes())
            self.assertFalse((p/'.state').exists())

    def test_bad_query_is_not_marked_successful_and_can_retry_next_run(self):
        with tempfile.TemporaryDirectory() as tmp:
            ids = Path(tmp)/'empty.txt'
            ids.write_text('')
            args = ['--output-dir', tmp, '--apps-file', str(ids), '--hours', '.01']
            with patch('src.ingestion.google_play_diverse.search_queries', return_value=['retry']), \
                 patch('src.ingestion.google_play_diverse.discover', return_value={'error': 'timeout'}) as first:
                self.assertEqual(main(args), 0)
                self.assertEqual(first.call_count, 1)
            state = json.loads((Path(tmp)/'google_play_diverse_state.json').read_text())
            self.assertEqual(state['completed_queries'], [])
            self.assertEqual(state['query_failures'], {'retry': 'timeout'})
            with patch('src.ingestion.google_play_diverse.search_queries', return_value=['retry']), \
                 patch('src.ingestion.google_play_diverse.discover', return_value={'results': []}) as second:
                self.assertEqual(main(args), 0)
                self.assertEqual(second.call_count, 1)
            state = json.loads((Path(tmp)/'google_play_diverse_state.json').read_text())
            self.assertEqual(state['completed_queries'], ['retry'])
            self.assertEqual(state['query_failures'], {})

    def test_expanded_queries_span_categories_without_duplicate_searches(self):
        queries = search_queries()
        self.assertGreater(len(queries), 300)
        self.assertEqual(len(queries), len(set(queries)))
        self.assertIn('học tiếng Anh', queries)
        self.assertIn('ngân hàng', queries)
        self.assertIn('fitness workout', queries)

    def test_input_ids_preserve_case_and_reject_non_ids(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)/'ids.txt'
            p.write_text('com.vcb\ncom.VCB\ncom.vcb\n')
            self.assertEqual(read_ids(p), ['com.vcb', 'com.VCB'])
            p.write_text('https://example.com')
            with self.assertRaises(ValueError):
                read_ids(p)

if __name__ == '__main__':
    unittest.main()
