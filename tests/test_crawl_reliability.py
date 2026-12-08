import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from src.ingestion.file_io import atomic_json, replace_with_retry
from src.ingestion.google_play_supervisor import supervise, supervisor_lock

class FakeChild:
    def __init__(self, pid, code):
        self.pid, self.returncode = pid, code
    def poll(self):
        return self.returncode

class ReliabilityTests(unittest.TestCase):
    def test_json_retries_windows_file_lock_and_keeps_old_json_until_replacement(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'state.json'
            path.write_text('{"old": true}')
            original = Path.replace
            calls = []
            def replace(source, dest):
                calls.append(source)
                self.assertEqual(json.loads(path.read_text()), {'old': True})
                if len(calls) < 3:
                    error = PermissionError('temporarily locked')
                    error.winerror = 5
                    raise error
                return original(source, dest)
            with patch.object(Path, 'replace', new=replace), patch('src.ingestion.file_io.time.sleep') as sleep:
                atomic_json(path, {'new': 'tiếng Việt'})
            self.assertEqual(json.loads(path.read_text(encoding='utf-8')), {'new': 'tiếng Việt'})
            self.assertEqual(len(calls), 3)
            self.assertEqual(sleep.call_count, 2)
            self.assertEqual(list(Path(tmp).iterdir()), [path])

    def test_permanent_denial_is_bounded_and_does_not_corrupt_old_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'state.json'
            path.write_text('{"old": true}')
            with patch.object(Path, 'replace', side_effect=PermissionError('locked')) as replace, \
                 patch('src.ingestion.file_io.time.sleep'):
                with self.assertRaises(PermissionError):
                    atomic_json(path, {'new': True})
            self.assertEqual(replace.call_count, 12)
            self.assertEqual(json.loads(path.read_text()), {'old': True})
            self.assertEqual(list(Path(tmp).iterdir()), [path])

    def test_non_lock_error_does_not_retry(self):
        with patch.object(Path, 'replace', side_effect=OSError(28, 'disk full')) as replace, \
             patch('src.ingestion.file_io.time.sleep') as sleep:
            with self.assertRaises(OSError):
                replace_with_retry('source', 'target')
            self.assertEqual(replace.call_count, 1)
            sleep.assert_not_called()

    def test_json_writes_use_distinct_sibling_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'state.json'
            names = []
            original = Path.replace
            def replace(source, dest):
                names.append(source)
                self.assertEqual(source.parent, path.parent)
                return original(source, dest)
            with patch.object(Path, 'replace', new=replace):
                atomic_json(path, {'n': 1})
                atomic_json(path, {'n': 2})
            self.assertNotEqual(names[0], names[1])

    def test_supervisor_restarts_crash_and_stops_when_sources_are_exhausted(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            launches = []
            reports = []
            def launch(command, **options):
                launches.append(command)
                self.assertIn('--hours', command)
                self.assertEqual(command[command.index('--hours')+1], '0')
                status = 'error' if len(launches) == 1 else 'source_exhausted'
                (path/'google_play_run.json').write_text(json.dumps({'status': status, 'error': 'transient'}))
                return FakeChild(100+len(launches), 1 if len(launches)==1 else 0)
            def publish(where, value):
                reports.append(dict(value))
            with patch('src.ingestion.google_play_supervisor.subprocess.Popen', side_effect=launch), \
                 patch('src.ingestion.google_play_supervisor.atomic_json', side_effect=publish):
                self.assertEqual(supervise(path, ['--workers','3'], restart_delay=.001), 0)
            self.assertEqual(len(launches), 2)
            self.assertTrue(any(r['status']=='restarting' for r in reports))
            self.assertEqual(reports[-1]['status'], 'finished')
            self.assertEqual(reports[-1]['restart_count'], 1)

    def test_supervisor_honors_stop_and_never_restarts_after_user_stop(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            def launch(*args, **options):
                (path/'STOP').touch()
                return FakeChild(100, 1)
            with patch('src.ingestion.google_play_supervisor.subprocess.Popen', side_effect=launch) as popen:
                self.assertEqual(supervise(path, []), 0)
            self.assertEqual(popen.call_count, 1)
            state = json.loads((path/'google_play_supervisor.json').read_text())
            self.assertEqual(state['status'], 'stopped_by_user')

    def test_supervisor_does_not_restart_a_writer_lock_or_configuration_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            with patch('src.ingestion.google_play_supervisor.subprocess.Popen', return_value=FakeChild(100,2)) as popen:
                self.assertEqual(supervise(path, []), 2)
            self.assertEqual(popen.call_count, 1)

    def test_supervisor_survives_its_status_json_being_locked(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)
            def launch(*args, **kwargs):
                (path/'google_play_run.json').write_text('{"status":"source_exhausted"}')
                return FakeChild(100,0)
            with patch('src.ingestion.google_play_supervisor.subprocess.Popen', side_effect=launch), \
                 patch('src.ingestion.google_play_supervisor.atomic_json', side_effect=PermissionError('status locked')):
                self.assertEqual(supervise(path, []),0)

    def test_second_supervisor_is_rejected_for_same_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            with supervisor_lock(Path(tmp)):
                with self.assertRaises(RuntimeError), supervisor_lock(Path(tmp)):
                    pass

    def test_positive_time_budget_is_passed_as_remaining_child_time(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            commands=[]
            def launch(command, **options):
                commands.append(command)
                (path/'google_play_run.json').write_text('{"status":"source_exhausted"}')
                return FakeChild(100,0)
            with patch('src.ingestion.google_play_supervisor.subprocess.Popen', side_effect=launch):
                self.assertEqual(supervise(path, [], hours=1),0)
            value=float(commands[0][commands[0].index('--hours')+1])
            self.assertGreater(value,.99)
            self.assertLessEqual(value,1)

if __name__ == '__main__':
    unittest.main()
