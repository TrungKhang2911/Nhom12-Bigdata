import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from src.ingestion.google_transport import PersistentGoogleClient
from src.ingestion.source_pages import google_pages

class PersistentTransportTests(unittest.TestCase):
    @patch('src.ingestion.google_transport.multiprocessing.get_context')
    def test_reuses_worker_for_metadata_and_review_calls(self, context):
        parent, child = MagicMock(), MagicMock()
        context.return_value.Pipe.return_value = parent, child
        parent.poll.return_value = True
        parent.recv.side_effect = [(True, {'title': 'App'}), (True, ['page'])]
        process = context.return_value.Process.return_value
        process.is_alive.return_value = False
        with PersistentGoogleClient() as client:
            self.assertEqual(client.call('app', 'com.example.app', {}), {'title': 'App'})
            self.assertEqual(client.call('reviews', 'com.example.app', {}), ['page'])
        process.start.assert_called_once()
        parent.close.assert_called_once()
        process.close.assert_called_once()

    @patch('src.ingestion.google_transport.multiprocessing.get_context')
    def test_timeout_kills_worker_and_next_call_creates_another(self, context):
        first, child1, second, child2 = [MagicMock() for _ in range(4)]
        context.return_value.Pipe.side_effect = [(first, child1), (second, child2)]
        proc1, proc2 = MagicMock(), MagicMock()
        context.return_value.Process.side_effect = [proc1, proc2]
        first.poll.return_value = False
        proc1.is_alive.return_value = True
        second.poll.return_value = True
        second.recv.return_value = (True, 'recovered')
        proc2.is_alive.return_value = False
        with PersistentGoogleClient() as client:
            with self.assertRaises(TimeoutError):
                client.call('reviews', 'com.example.app', {}, timeout=.01)
            self.assertEqual(client.call('reviews', 'com.example.app', {}), 'recovered')
        proc1.terminate.assert_called_once()
        proc1.close.assert_called_once()
        proc2.start.assert_called_once()

    @patch('src.ingestion.source_pages.time.sleep')
    def test_adapter_keeps_resume_cursor_and_raw_review(self, sleep):
        job = {'app_id': 'com.example.app', 'country': 'vn', 'language': 'vi'}
        raw = {'reviewId': 'r1', 'content': 'Tot', 'score': 5}
        request = MagicMock(side_effect=[{'title': 'App'}, ([raw], SimpleNamespace(token=None))])
        result = list(google_pages(job, {'token': 'saved'}, delay=.5, attempts=1,
                                   timeout=5, transport=request))
        self.assertEqual(request.call_args.args[2]['continuation_token'].token, 'saved')
        self.assertEqual(result[0][0][0]['review'], raw)
        self.assertTrue(result[0][2])

    def test_real_worker_survives_application_error_and_closes(self):
        with PersistentGoogleClient() as client:
            with self.assertRaises(KeyError):
                client.call('invalid_operation', 'com.example.app', {}, timeout=15)
            worker_pid = client.process.pid
            with self.assertRaises(KeyError):
                client.call('invalid_operation', 'com.example.app', {}, timeout=15)
            self.assertEqual(client.process.pid, worker_pid)
        self.assertIsNone(client.process)
