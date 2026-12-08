import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import pandas as pd

from src.ingestion.parallel_google import ConcurrentGoogleStore, iter_app_results
from src.ingestion.platform_crawler import make_job_key, normalize_event


def records(app, page):
    return [normalize_event({'source_domain':'google_play','item_id':app,'country':'vn','language':'vi',
        'collected_at':'2026-12-05T00:00:00+00:00','app':{'title':app},
        'review':{'reviewId':f'{app}-{page}-{i}','content':'Tot','score':4,'at':'2026-12-01T00:00:00+00:00'}})
        for i in range(5)]

class ParallelTests(unittest.TestCase):
    def test_parallel_saves_and_exports_preserve_every_row_and_cursor(self):
        with tempfile.TemporaryDirectory() as tmp:
            store=ConcurrentGoogleStore(tmp,sync_every=7)
            barrier=threading.Barrier(3)
            apps=['com.example.a','com.example.b','com.example.c']
            def save_app(app):
                barrier.wait(timeout=10)
                for page in range(3):
                    store.save_batch(job_key=make_job_key('google_play',app,'vn','vi'),source='google_play',
                        country='vn',language='vi',item_id=app,records=records(app,page),
                        cursor={'page':page+1},exhausted=False)
            with ThreadPoolExecutor(max_workers=3) as pool:
                list(pool.map(save_app,apps))
            store.sync_platform_parquet('google_play')
            df=pd.read_parquet(Path(tmp)/'google_play.parquet')
            self.assertEqual(len(df),45)
            self.assertTrue(df.record_id.is_unique)
            self.assertEqual(store.pending_count(),0)
            for app in apps:
                cp=store.get_checkpoint(make_job_key('google_play',app,'vn','vi'))
                self.assertEqual(cp['total_saved'],15)
                self.assertEqual(cp['cursor'],{'page':3})

    def test_runs_three_downloads_at_once_without_duplicate_apps(self):
        with tempfile.TemporaryDirectory() as tmp:
            store=ConcurrentGoogleStore(tmp)
            barrier=threading.Barrier(3)
            active=set()
            guard=threading.Lock()
            def collect(store,app,target,**options):
                with guard:
                    self.assertNotIn(app,active)
                    active.add(app)
                barrier.wait(timeout=10)
                return {'status':'target_reached','saved':0}
            apps=['com.example.a','com.example.b','com.example.c']
            result=list(iter_app_results(store,apps,10,workers=3,collect_fn=collect,
                options={},errors=set(),should_stop=lambda:False))
            self.assertEqual(set(a for a,_ in result),set(apps))
            self.assertEqual(len(active),3)

    def test_stop_prevents_scheduling_more_apps(self):
        with tempfile.TemporaryDirectory() as tmp:
            store=ConcurrentGoogleStore(tmp)
            stopped=threading.Event()
            called=[]
            def collect(store,app,target,**options):
                called.append(app)
                return {'status':'target_reached','saved':0}
            stream=iter_app_results(store,[f'com.app.a{i}' for i in range(20)],10,
                workers=3,collect_fn=collect,options={},errors=set(),should_stop=stopped.is_set)
            next(stream)
            stopped.set()
            list(stream)
            self.assertLessEqual(len(called),3)
