import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import pandas as pd
from src.ingestion.google_play_local import main

APP='com.example.app'

def event(index):
    return {'source_domain':'google_play','item_id':APP,'country':'vn','language':'vi',
        'collected_at':'2026-12-05T00:00:00+00:00','app':{'title':'Example'},
        'review':{'reviewId':str(index),'content':'Tot','score':4,'at':'2026-12-01T00:00:00+00:00'}}

class ContinuousTests(unittest.TestCase):
    def test_continues_to_another_round_without_size_or_time_limit(self):
        requested=[]
        def source(job,cursor,**options):
            requested.append(cursor)
            if not cursor:
                yield [event(1)],{'token':'next'},False
            else:
                self.assertEqual(cursor,{'token':'next'})
                yield [event(2)],{},True
        with tempfile.TemporaryDirectory() as tmp:
            with patch('src.ingestion.google_play_local.SEEDS',[APP]), \
                 patch('src.ingestion.google_play_local.pages',side_effect=source):
                code=main(['--output-dir',tmp,'--continuous','--hours','0',
                           '--target-gb','0','--targets','1','--no-discover'])
            self.assertEqual(code,0)
            self.assertEqual(len(requested),2)
            report=json.loads((Path(tmp)/'google_play_run.json').read_text())
            self.assertTrue(report['continuous'])
            self.assertEqual(report['status'],'source_exhausted')
            df=pd.read_parquet(Path(tmp)/'google_play.parquet')
            self.assertEqual(len(df),2)
            self.assertTrue(df.record_id.is_unique)

    def test_zero_budgets_require_explicit_continuous_mode(self):
        with self.assertRaises(SystemExit) as caught, patch('src.ingestion.google_play_local.pages') as fetch:
            main(['--hours','0','--target-gb','0'])
        self.assertEqual(caught.exception.code,2)
        fetch.assert_not_called()
