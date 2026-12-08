"""Discover continuously, prioritize unseen apps, and resume reviews without a per-app cap."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from contextlib import closing
import hashlib
import json
import logging
import math
from pathlib import Path
import re
import sys
import time

from src.ingestion.google_play_discovery import search_queries
from src.ingestion.google_play_local import SEEDS, atomic_json, collect_target, discover, utc_now
from src.ingestion.parallel_google import ConcurrentGoogleStore, iter_app_results

LOG = logging.getLogger(__name__)
APP_ID = re.compile(r'[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)+')

def read_ids(path):
    path = Path(path)
    if path.suffix == '.json':
        value = json.loads(path.read_text(encoding='utf-8-sig'))
        values = value['app_ids'] if isinstance(value, dict) else value
    else:
        values = path.read_text(encoding='utf-8-sig').split()
    if not isinstance(values, list) or any(not isinstance(a, str) or not APP_ID.fullmatch(a) for a in values):
        raise ValueError(f'Invalid app list: {path}')
    return list(dict.fromkeys(values))

def load_assignment(path, worker):
    if path is None:
        return {'workers': [worker], 'owners': {}}
    value = json.loads(Path(path).read_text(encoding='utf-8-sig'))
    workers, owners = value.get('workers'), value.get('owners', {})
    if (not isinstance(workers, list) or not workers
            or any(not isinstance(w, str) or not w for w in workers)
            or len(set(workers)) != len(workers) or worker not in workers
            or not isinstance(owners, dict)
            or any(not APP_ID.fullmatch(k) or v not in workers for k, v in owners.items())):
        raise ValueError('Invalid workers/owners in assignment file')
    return {'workers': workers, 'owners': owners}

def owner_for(app_id, assignment):
    if app_id in assignment['owners']:
        return assignment['owners'][app_id]
    index = int.from_bytes(hashlib.sha256(app_id.encode('utf-8')).digest(), 'big') % len(assignment['workers'])
    return assignment['workers'][index]

def in_shard(app_id, shard_index, shard_count):
    if shard_count <= 1:
        return True
    bucket = int.from_bytes(hashlib.sha256(f'shard:{app_id}'.encode('utf-8')).digest(), 'big') % shard_count
    return bucket == (shard_index - 1)

def checkpoint_counts(store):
    with store._connect() as db:
        rows = db.execute("SELECT item_id,total_saved,exhausted FROM checkpoints WHERE source_domain=? AND country=? AND language=?",
                          ('google_play', 'vn', 'vi')).fetchall()
    return {r[0]: {'saved': r[1], 'exhausted': bool(r[2])} for r in rows}

def select_turns(apps, counts, visits, excluded, batch_size, *, high_review_first=False):
    active = [a for a in apps if a not in excluded and not counts.get(a, {}).get('exhausted')]
    if high_review_first:
        # Prioritize proven high-volume apps (already yielded full pages) to maximize GB/hour,
        # while still sampling unseen apps when no proven apps remain in the current rotation.
        proven = [a for a in active if counts.get(a, {}).get('saved', 0) >= 199]
        if proven:
            return sorted(proven, key=lambda a: (visits.get(a, 0), -counts.get(a, {}).get('saved', 0), a))[:batch_size]
    unseen = [a for a in active if counts.get(a, {}).get('saved', 0) == 0 and a not in visits]
    # Try new apps immediately. For the rest, rotate by last turn, not total review count.
    pool = unseen if unseen else active
    return sorted(pool, key=lambda a: (visits.get(a, 0), a))[:batch_size]

def acquire_lock(folder):
    import msvcrt
    lock = (folder / '.google_play_runner.lock').open('a+b')
    lock.seek(0)
    if not lock.read(1):
        lock.write(b'0')
        lock.flush()
    lock.seek(0)
    try:
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
    except OSError:
        lock.close()
        raise RuntimeError('Another Google Play runner is using this output directory')
    return lock

def run(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', type=Path, default=Path('data/crawled'))
    parser.add_argument('--hours', type=float, default=8)
    parser.add_argument('--max-apps', type=int, default=0, help='Candidate capacity; 0 means no fixed capacity')
    parser.add_argument('--workers', type=int, default=3)
    parser.add_argument('--delay', type=float, default=0.5)
    parser.add_argument('--sync-every', type=int, default=100000)
    parser.add_argument('--pages-per-turn', type=int, default=10, help='Scheduling slice; NOT a review limit')
    parser.add_argument('--assignments-file', type=Path)
    parser.add_argument('--worker', default='son')
    parser.add_argument('--shard-index', type=int, default=1, help='1-based member shard within this worker')
    parser.add_argument('--shard-count', type=int, default=1, help='Total parallel members sharing this worker')
    parser.add_argument('--high-review-first', action='store_true', help='Prioritize proven high-review apps for max GB/hour')
    parser.add_argument('--apps-file', type=Path)
    parser.add_argument('--queries-file', type=Path)
    parser.add_argument('--no-discover', action='store_true')
    args = parser.parse_args(argv)
    if (not math.isfinite(args.hours) or args.hours < 0 or not math.isfinite(args.delay) or args.delay < 0.2
            or args.max_apps < 0 or not 1 <= args.workers <= 8 or args.sync_every < 1 or args.pages_per_turn < 1
            or args.shard_count < 1 or not 1 <= args.shard_index <= args.shard_count):
        parser.error('Invalid time, delay, workers, capacity, shard, or scheduling slice')
    try:
        assignment = load_assignment(args.assignments_file, args.worker)
        initial = read_ids(args.apps_file) if args.apps_file else list(SEEDS) + list(assignment['owners'])
        queries = (list(dict.fromkeys(q.strip() for q in args.queries_file.read_text(encoding='utf-8-sig').splitlines()
                                     if q.strip() and not q.lstrip().startswith('#')))
                   if args.queries_file else search_queries())
    except (OSError, ValueError, TypeError) as exc:
        parser.error(str(exc))
    signature = hashlib.sha256(json.dumps(assignment, sort_keys=True).encode()).hexdigest()
    if args.shard_count > 1:
        signature = hashlib.sha256(f'{signature}:{args.shard_index}/{args.shard_count}'.encode()).hexdigest()
    folder = args.output_dir.resolve()
    state_path = folder / 'google_play_diverse_state.json'
    state = json.loads(state_path.read_text(encoding='utf-8-sig')) if state_path.exists() else {}
    if state and (state.get('assignment_signature') != signature or state.get('worker') != args.worker):
        parser.error('Existing discovery state uses a different assignment/worker. Use its original configuration.')
    folder.mkdir(parents=True, exist_ok=True)
    try:
        lock = acquire_lock(folder)
    except RuntimeError as exc:
        LOG.error('%s', exc)
        return 2
    pool = None
    future = None
    store = None
    report = None
    run_handlers = []
    root_logger = logging.getLogger()
    previous_log_level = root_logger.level
    try:
        file_handler = logging.FileHandler(folder / 'google_play_crawl.log', encoding='utf-8')
        run_handlers.append(file_handler)
        if not root_logger.handlers:
            run_handlers.append(logging.StreamHandler())
        for handler in run_handlers:
            handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)s %(message)s'))
            root_logger.addHandler(handler)
        root_logger.setLevel(logging.INFO)
        store = ConcurrentGoogleStore(folder, args.sync_every)
        counts = checkpoint_counts(store)
        baseline_apps = sum(c['saved'] > 0 for c in counts.values())
        apps = []
        known = set()
        manifest_path = folder / 'google_play_apps.json'
        def add_apps(values):
            added = 0
            for app_id in values:
                if (isinstance(app_id, str) and APP_ID.fullmatch(app_id) and app_id not in known
                        and owner_for(app_id, assignment) == args.worker
                        and in_shard(app_id, args.shard_index, args.shard_count)
                        and (not args.max_apps or len(apps) < args.max_apps)):
                    apps.append(app_id)
                    known.add(app_id)
                    added += 1
            return added
        # Resume saved discovery first so a restart never drops newly found IDs.
        add_apps(state.get('app_ids', []))
        if manifest_path.exists() and not args.apps_file:
            add_apps(read_ids(manifest_path))
        add_apps(initial)
        if not args.apps_file:
            add_apps(counts)
        completed = set(state.get('completed_queries', []))
        failures = dict(state.get('query_failures', {}))
        visits = dict(state.get('visits', {}))
        sequence = max(visits.values(), default=0)
        attempted = set()
        errors = set()
        stalled = set()
        deadline = time.monotonic() + args.hours * 3600 if args.hours else float('inf')
        stop_file = folder / 'STOP'
        report_path = folder / 'google_play_run.json'
        previous = json.loads(report_path.read_text(encoding='utf-8-sig')) if report_path.exists() else {}
        report = {'started_at': utc_now(), 'mode': 'diverse', 'status': 'running', 'country': 'vn', 'language': 'vi',
                  'hours': args.hours, 'continuous': args.hours == 0, 'worker': args.worker,
                  'workers': args.workers, 'fast': True, 'delay': args.delay,
                  'sync_every': args.sync_every, 'target_bytes': 0, 'per_app_review_limit': None, 'keep_awake': sys.platform == 'win32',
                  'pages_per_turn': args.pages_per_turn, 'assignment_signature': signature,
                  'results': previous.get('results', {}), 'discovery': [],
                  'file_info': previous.get('file_info', {})}
        def stopped():
            return stop_file.exists() or time.monotonic() >= deadline or store.get_disk_free_gb() < 5
        def save_state():
            atomic_json(state_path, {'assignment_signature': signature, 'worker': args.worker,
                                    'app_ids': apps, 'completed_queries': sorted(completed),
                                    'query_failures': failures, 'visits': visits, 'updated_at': utc_now()})
            atomic_json(manifest_path, {'country': 'vn', 'language': 'vi', 'app_ids': apps,
                                       'worker': args.worker, 'note': 'Owned candidates, not a count of collected apps'})
        def save_report():
            stats = checkpoint_counts(store)
            report.update(updated_at=utc_now(), candidates=len(apps),
                          collected_apps=sum(c['saved'] > 0 for c in stats.values()),
                          new_collected_apps=sum(c['saved'] > 0 for c in stats.values())-baseline_apps,
                          saved_reviews=sum(c['saved'] for c in stats.values()),
                          discovery_completed=len(completed.intersection(queries)),
                          discovery_total=len(queries), failed_queries=len(failures))
            atomic_json(report_path, report)
        def start_search():
            nonlocal future
            if args.no_discover or stopped() or (args.max_apps and len(apps) >= args.max_apps):
                return
            for query in queries:
                if query not in completed and query not in attempted:
                    attempted.add(query)
                    future = (query, pool.submit(discover, query))
                    return
        def finish_search(block=False):
            nonlocal future
            if future is None:
                return False
            query, pending = future
            if block:
                while not pending.done() and not stopped():
                    try:
                        pending.result(timeout=0.5)
                    except FutureTimeout:
                        pass
                    except Exception:
                        break
            if not pending.done():
                return False
            try:
                result = pending.result()
            except Exception as exc:
                result = {'error': f'{type(exc).__name__}: {exc}'}
            added = 0
            if result.get('error'):
                failures[query] = result['error']
                LOG.warning('DISCOVERY failed %r: %s', query, result['error'])
            else:
                added = add_apps(item.get('appId') for item in result.get('results', []) if isinstance(item, dict))
                completed.add(query)
                failures.pop(query, None)
                LOG.info('DISCOVERY %r: %s results, +%s owned apps (%s candidates)',
                         query, len(result.get('results', [])), added, len(apps))
            report['discovery'].append({'query': query, 'added': added, 'error': result.get('error')})
            future = None
            save_state()
            start_search()
            return True
        pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix='gplay-discovery')
        save_state()
        save_report()
        start_search()
        while not stopped():
            # For a resumed, deeply crawled collection, discover before revisiting large apps.
            counts = checkpoint_counts(store)
            unseen = any(a not in visits and counts.get(a, {}).get('saved', 0) == 0
                         and a not in errors and a not in stalled and not counts.get(a, {}).get('exhausted') for a in apps)
            finish_search(block=not unseen)
            if stopped():
                break
            counts = checkpoint_counts(store)
            batch = select_turns(apps, counts, visits, errors | stalled, args.workers * 4,
                                 high_review_first=args.high_review_first)
            if not batch:
                if future is not None:
                    continue
                report['status'] = 'sources_exhausted_or_unavailable' if errors or stalled else 'source_exhausted'
                break
            def collect_turn(store, app_id, target, **options):
                before = (store.get_checkpoint('google_play:vn:vi:' + app_id) or {}).get('total_saved', 0)
                # One initial page gives each new app data early; later turns resume with larger slices.
                page_slice = 1 if before == 0 else args.pages_per_turn
                return collect_target(store, app_id, None, deadline, stop_file, delay=args.delay,
                                      sync_every=10**18, fast=True, page_slice=page_slice, **options)
            with closing(iter_app_results(store, batch, None, workers=args.workers, collect_fn=collect_turn,
                                         options={}, errors=errors, should_stop=stopped)) as results:
                for app_id, result in results:
                    sequence += 1
                    visits[app_id] = sequence
                    report['results'][app_id] = dict(result, updated_at=utc_now())
                    if result['status'] == 'error':
                        errors.add(app_id)
                    elif result['status'] not in ('paused', 'disk_reserve', 'exhausted') and result.get('saved', 0) <= counts.get(app_id, {}).get('saved', 0):
                        stalled.add(app_id)
                    save_state()
                    save_report()
            finish_search()
        if report['status'] == 'running':
            report['status'] = 'paused'
        return 0
    except KeyboardInterrupt:
        if report is not None:
            report['status'] = 'interrupted'
        return 130
    except Exception as exc:
        if report is not None:
            report.update(status='error', error=f'{type(exc).__name__}: {exc}')
        LOG.exception('Diverse runner failed; committed pages remain resumable')
        return 1
    finally:
        try:
            if pool is not None:
                pool.shutdown(wait=True, cancel_futures=True)
            if store is not None and report is not None:
                report['finished_at'] = utc_now()
                report['file_info'] = store.sync_platform_parquet('google_play')
                path = folder / 'google_play.parquet'
                report['parquet_bytes'] = path.stat().st_size
                save_state()
                save_report()
        finally:
            for handler in run_handlers:
                root_logger.removeHandler(handler)
                handler.close()
            root_logger.setLevel(previous_log_level)
            lock.close()

def main(argv=None):
    from src.ingestion.windows_awake import keep_system_awake
    with keep_system_awake():
        return run(argv)

if __name__ == '__main__':
    raise SystemExit(main())
