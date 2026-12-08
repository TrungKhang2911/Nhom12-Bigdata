"""Keep the crawl awake and restart unexpected exits without bypassing STOP or writer locks."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import json
import logging
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

from src.ingestion.file_io import atomic_json
from src.ingestion.google_play_local import runner_logging, utc_now
from src.ingestion.windows_awake import keep_system_awake

LOG = logging.getLogger(__name__)
NORMAL_ENDS = {'source_exhausted', 'sources_exhausted_or_unavailable',
               'source_exhausted_before_size_target', 'finished', 'finished_with_errors', 'size_target_reached'}

@contextmanager
def supervisor_lock(folder):
    import msvcrt
    handle = (folder / '.google_play_supervisor.lock').open('a+b')
    try:
        try:
            handle.seek(0)
            if not handle.read(1):
                handle.write(b'0')
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError as exc:
            raise RuntimeError('Another supervisor is already managing this directory') from exc
        yield
    finally:
        handle.close()

def read_run(folder):
    try:
        return json.loads((folder / 'google_play_run.json').read_text(encoding='utf-8-sig'))
    except (OSError, ValueError):
        return {}

def supervise(folder, child_args, *, hours=0, restart_delay=10, max_restart_delay=300):
    folder = Path(folder).resolve()
    stop = folder / 'STOP'
    deadline = time.monotonic() + hours * 3600 if hours else float('inf')
    state = {'pid': os.getpid(), 'started_at': utc_now(), 'status': 'starting',
             'keep_awake': sys.platform == 'win32', 'restart_count': 0, 'child_pid': None,
             'last_exit_code': None, 'last_error': None, 'hours': hours}
    def publish(**changes):
        state.update(changes, updated_at=utc_now())
        try:
            atomic_json(folder / 'google_play_supervisor.json', state)
        except OSError as exc:
            # A statistics-file conflict must not take the supervisor down too.
            LOG.warning('Could not publish supervisor status: %s', exc)
    def allowed():
        return not stop.exists() and time.monotonic() < deadline and shutil.disk_usage(folder).free >= 5 * 1024**3
    failures = 0
    while allowed():
        child_hours = max(0.000001, (deadline - time.monotonic()) / 3600) if hours else 0
        command = [sys.executable, '-X', 'utf8', '-B', '-u', '-m', 'src.ingestion.google_play_diverse',
                   *child_args, '--output-dir', str(folder), '--hours', str(child_hours)]
        started = time.monotonic()
        try:
            with (folder / 'worker_stdout.log').open('ab') as stdout, (folder / 'worker_stderr.log').open('ab') as stderr:
                child = subprocess.Popen(command, cwd=str(Path(__file__).resolve().parents[2]),
                                         stdout=stdout, stderr=stderr,
                                         creationflags=subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0)
                publish(status='running', child_pid=child.pid, next_restart_at=None)
                LOG.info('Crawler started: PID %s, restart count %s', child.pid, state['restart_count'])
                while child.poll() is None:
                    # STOP is honored by the crawler between pages; let its final export finish.
                    time.sleep(1)
                code = child.returncode
        except OSError as exc:
            code = -1
            publish(last_error=f'{type(exc).__name__}: {exc}')
            LOG.exception('Could not start crawler')
        run = read_run(folder)
        publish(child_pid=None, last_exit_code=code, last_run_status=run.get('status'),
                last_error=run.get('error') or (state['last_error'] if code else None))
        if stop.exists():
            publish(status='stopped_by_user')
            return 0
        if code == 2:
            # Lock/configuration failures need attention; never start another writer.
            publish(status='configuration_or_writer_conflict')
            return 2
        if code == 0 and run.get('status') in NORMAL_ENDS:
            publish(status='finished')
            return 0
        if not allowed():
            break
        failures = 1 if time.monotonic() - started >= 300 else failures + 1
        delay = min(max_restart_delay, restart_delay * 2 ** min(failures-1, 8))
        publish(status='restarting', retry_in_seconds=delay)
        LOG.warning('Crawler exited (%s, %s); retrying in %.1fs', code, run.get('status'), delay)
        retry_at = time.monotonic() + delay
        while time.monotonic() < retry_at and allowed():
            time.sleep(min(1, retry_at - time.monotonic()))
        if allowed():
            state['restart_count'] += 1
    publish(status='stopped_by_user' if stop.exists() else
            'disk_reserve' if shutil.disk_usage(folder).free < 5 * 1024**3 else 'time_budget_reached')
    return 0

def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', type=Path, default=Path('data/crawled'))
    parser.add_argument('--hours', type=float, default=0)
    parser.add_argument('--restart-delay', type=float, default=10)
    parser.add_argument('--max-restart-delay', type=float, default=300)
    args, child_args = parser.parse_known_args(argv)
    if (not math.isfinite(args.hours) or args.hours < 0
            or not math.isfinite(args.restart_delay) or args.restart_delay <= 0
            or not math.isfinite(args.max_restart_delay) or args.max_restart_delay < args.restart_delay):
        parser.error('Use a nonnegative time budget and positive restart delays')
    folder = args.output_dir.resolve()
    folder.mkdir(parents=True, exist_ok=True)
    try:
        with supervisor_lock(folder), keep_system_awake(), runner_logging(folder, log_name='google_play_supervisor.log'):
            return supervise(folder, child_args, hours=args.hours, restart_delay=args.restart_delay,
                             max_restart_delay=args.max_restart_delay)
    except RuntimeError as exc:
        LOG.error('%s', exc)
        return 2
    except KeyboardInterrupt:
        # Request a graceful stop; do not terminate a writer during publication.
        (folder / 'STOP').touch()
        return 130

if __name__ == '__main__':
    raise SystemExit(main())
