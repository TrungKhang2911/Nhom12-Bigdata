import hashlib
import tempfile
import unittest
from pathlib import Path

from src.ingestion.platform_crawler import PlatformParquetStore, make_job_key, normalize_event

APP = 'com.example.app'

def record(index, app=APP):
    return normalize_event({'source_domain':'google_play','item_id':app,'country':'vn','language':'vi',
        'collected_at':'2026-12-05T00:00:00+00:00','app':{'title':'Example'},
        'review':{'reviewId':str(index),'content':'Tot','score':4,'at':'2026-12-01T00:00:00+00:00'}})

def save(store, records, app=APP):
    return store.save_batch(job_key=make_job_key('google_play',app,'vn','vi'),
        source='google_play',country='vn',language='vi',item_id=app,
        records=records,cursor={'token':'saved'},exhausted=False)

class FastCountTests(unittest.TestCase):
    def test_legacy_unseen_staging_and_duplicate_records_count_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            store=PlatformParquetStore(tmp)
            save(store,[record(i) for i in range(1,5)])
            # Simulate staging from an older version that has no seen-id entries.
            with store._connect() as db:
                db.execute('DELETE FROM seen_ids WHERE record_id IN (?,?)',
                           (record(1)['record_id'],record(2)['record_id']))
            save(store,[record(4),record(5)])
            cp=store.get_checkpoint(make_job_key('google_play',APP,'vn','vi'))
            self.assertEqual(cp['total_saved'],5)
            with store._connect() as db:
                expected=db.execute('''SELECT COUNT(*) FROM (
                    SELECT record_id FROM seen_ids WHERE source_domain=? AND item_id=?
                    UNION SELECT record_id FROM reviews WHERE source_domain=? AND item_id=?)''',
                    ('google_play',APP,'google_play',APP)).fetchone()[0]
            self.assertEqual(cp['total_saved'],expected)

    def test_after_cleanup_counts_keep_growing_and_do_not_mix_apps(self):
        with tempfile.TemporaryDirectory() as tmp:
            store=PlatformParquetStore(tmp)
            save(store,[record(1),record(2)])
            save(store,[record(1,'com.other.app')],app='com.other.app')
            store.sync_platform_parquet('google_play')
            result=save(store,[record(2),record(3)])
            self.assertEqual(result['inserted'],1)
            self.assertEqual(store.get_checkpoint(make_job_key('google_play',APP,'vn','vi'))['total_saved'],3)
            self.assertEqual(store.get_checkpoint(make_job_key('google_play','com.other.app','vn','vi'))['total_saved'],1)
            self.assertEqual(store.sync_platform_parquet('google_play')['row_count'],4)

    def test_sync_without_pending_data_keeps_file_unchanged(self):
        with tempfile.TemporaryDirectory() as tmp:
            store=PlatformParquetStore(tmp)
            save(store,[record(1),record(2)])
            info=store.sync_platform_parquet('google_play')
            path=Path(info['path'])
            before=(path.stat().st_mtime_ns,hashlib.sha256(path.read_bytes()).hexdigest())
            result=store.sync_platform_parquet('google_play')
            after=(path.stat().st_mtime_ns,hashlib.sha256(path.read_bytes()).hexdigest())
            self.assertEqual(before,after)
            self.assertEqual(result['row_count'],2)
            self.assertEqual(store.load_catalog_summary()['platforms']['google_play']['pending_sync_rows'],0)
