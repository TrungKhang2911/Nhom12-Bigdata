"""Concurrent downloads, serialized checkpoint writes and Parquet publication."""
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED

from src.ingestion.platform_crawler import PlatformParquetStore, make_job_key

LOG = logging.getLogger(__name__)


class ConcurrentGoogleStore(PlatformParquetStore):
    def __init__(self, folder, sync_every=100000):
        self._write_lock = threading.RLock()
        self.sync_every = sync_every
        super().__init__(folder)
        self._pending = self.pending_count()

    def pending_count(self):
        with self._connect() as db:
            return db.execute('SELECT COUNT(*) FROM reviews WHERE source_domain=?', ('google_play',)).fetchone()[0]

    def save_batch(self, **kwargs):
        # Export cleanup can delete staging only while no other thread can save.
        with self._write_lock:
            result = super().save_batch(**kwargs)
            self._pending += result['inserted']
            if self._pending >= self.sync_every:
                info = self.sync_platform_parquet('google_play')
                LOG.info('PARALLEL SYNC: %s reviews / %s MB', info['row_count'], info['size_mb'])
            return result

    def sync_platform_parquet(self, source, **kwargs):
        with self._write_lock:
            result = super().sync_platform_parquet(source, **kwargs)
            self._pending = self.pending_count()
            return result


def iter_app_results(store, apps, target, *, workers, collect_fn, options, errors, should_stop):
    """Bound in-flight apps; never run two downloads for the same app."""
    cancel = threading.Event()
    candidates = iter(enumerate(dict.fromkeys(apps), 1))

    def invoke(index, app_id):
        LOG.info('[%s/%s] %s', index, len(apps), app_id)
        key = make_job_key('google_play', app_id, 'vn', 'vi')
        before = (store.get_checkpoint(key) or {}).get('total_saved', 0)
        try:
            return collect_fn(store, app_id, target, cancel_event=cancel, **options)
        except Exception as exc:
            LOG.exception('App failed; continuing: %s', app_id)
            after = (store.get_checkpoint(key) or {}).get('total_saved', 0)
            return {'status': 'error', 'error': f'{type(exc).__name__}: {exc}', 'pages': int(after > before)}

    if workers == 1:
        try:
            for index, app_id in candidates:
                if should_stop():
                    break
                if app_id not in errors:
                    yield app_id, invoke(index, app_id)
        finally:
            cancel.set()
        return

    pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix='gplay')
    pending = {}
    exhausted = False
    def fill():
        nonlocal exhausted
        while len(pending) < workers and not exhausted and not should_stop():
            try:
                index, app_id = next(candidates)
            except StopIteration:
                exhausted = True
                break
            if app_id not in errors:
                pending[pool.submit(invoke, index, app_id)] = app_id
    try:
        fill()
        while pending:
            done, _ = wait(pending, timeout=1, return_when=FIRST_COMPLETED)
            if should_stop():
                cancel.set()
            for future in done:
                app_id = pending.pop(future)
                yield app_id, future.result()
            fill()
    finally:
        cancel.set()
        pool.shutdown(wait=True, cancel_futures=True)
