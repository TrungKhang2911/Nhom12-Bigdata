"""Local Google Play collection using the team's Parquet schema and checkpoint.

Run from the repository: python -m src.ingestion.google_play_local
Stop safely: create data/crawled/STOP (checked between pages).
Rerun the same command to resume. Never run a second writer on this directory.
"""
from __future__ import annotations

import argparse
import json
import logging
import math
from contextlib import closing, contextmanager
from src.ingestion.parallel_google import ConcurrentGoogleStore, iter_app_results
import multiprocessing
import re
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

from src.ingestion.platform_crawler import PlatformParquetStore, make_job_key, normalize_event
from src.ingestion.source_pages import pages
from src.ingestion.google_transport import PersistentGoogleClient

from src.ingestion.file_io import atomic_json

LOG = logging.getLogger(__name__)
SEEDS = '''
com.facebook.katana
com.ss.android.ugc.trill
com.shopee.vn
com.mservice.momotransfer
com.zing.zalo
com.facebook.orca
com.instagram.android
com.facebook.lite
com.whatsapp
org.telegram.messenger
com.discord
com.reddit.frontpage
com.twitter.android
com.pinterest
com.snapchat.android
com.viber.voip
jp.naver.line.android
com.ss.android.ugc.trill.go
com.google.android.youtube
com.google.android.apps.youtube.music
com.spotify.music
com.zing.mp3
ht.nct
com.netflix.mediaclient
com.vng.android.zingplay
com.fptplay.tv
vn.vtv.vtvgo
com.graymatrix.did
com.vieon.media
com.lazada.android
vn.tiki.app.tikiandroid
com.sendo
com.amazon.mShop.android.shopping
com.alibaba.aliexpresshd
com.einnovation.temu
com.alibaba.intl.android.apps.poseidon
com.banggood.client
com.ebay.mobile
com.chotot.vn
com.vn.vnpay
com.vng.zalopay
com.bplus.vtpay
com.viettel.viettelpay
com.vcb
com.vietinbank.ipay
com.bidv.bidvsmartbanking
com.mbmobile
vn.com.techcombank.bb.app
com.vnpay.Agribank3g
com.vnpay.vpbankonline
mobile.acb.com.vn
com.tpb.mb.gprsandroid
com.sacombank.ewallet
com.vnpay.hdbank
com.msb.smartBanking
com.shinhan.smartcare
com.grabtaxi.passenger
com.gojek.app
xyz.be.driver
com.lalamove.customer
com.ahamove.user
com.jio.health
com.foody.now
com.deliverynow
com.foody.vn.activity
com.nham24
com.booking
com.agoda.mobile.consumer
com.traveloka.android
com.airbnb.android
com.tripadvisor.tripadvisor
com.vietjetair.vjmobileapp
com.vietnamairlines.android.app
com.bambooairways.app
com.google.android.apps.maps
com.vnp.transport
com.viettel.mytel
com.vnp.myvinaphone
vms.com.vn.mymobifone
com.duolingo
com.vocabla
com.vted
com.google.android.apps.translate
com.google.android.apps.classroom
com.microsoft.teams
us.zoom.videomeetings
com.google.android.apps.tachyon
com.google.android.gm
com.microsoft.office.outlook
com.google.android.apps.docs
com.google.android.apps.photos
com.microsoft.skydrive
com.dropbox.android
com.microsoft.office.word
com.microsoft.office.excel
com.adobe.reader
com.canva.editor
com.lemon.lvoverseas
com.nexstreaming.app.kinemasterfree
com.camerasideas.instashot
com.picsart.studio
com.adobe.lrmobile
com.shazam.android
com.soundcloud.android
com.google.android.keep
com.todoist
notion.id
com.ticktick.task
com.garena.game.kgvn
com.dts.freefireth
com.vng.pubgmobile
com.roblox.client
com.kiloo.subwaysurf
com.king.candycrushsaga
com.supercell.clashofclans
com.supercell.clashroyale
com.innersloth.spacemafia
com.mojang.minecraftpe
com.ea.gp.fifamobile
com.miHoYo.GenshinImpact
com.mobile.legends
com.riotgames.league.wildriftvn
com.ngame.allstar.eu
com.fingersoft.hillclimb
com.outfit7.mytalkingtom2
com.fitbit.FitbitMobile
com.sec.android.app.shealth
com.strava
com.nike.plusgps
org.coursera.android
com.udemy.android
com.khanacademy.android
com.wattpad
com.google.android.apps.books
com.naver.webtoon
'''.split()
SEARCH_TERMS = [
    'ung dung Viet Nam', 'mua sam', 'ngan hang', 'vi dien tu', 'giao do an',
    'dat xe', 'hoc tieng Anh', 'game', 'am nhac', 'du lich', 'suc khoe',
    'tin tuc', 'chinh sua anh', 'mang xa hoi', 'nang suat', 'giao duc',
]


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def search_worker(pipe, query):
    try:
        from google_play_scraper import search
        pipe.send({'results': search(query, n_hits=30, lang='vi', country='vn')})
    except Exception as exc:
        pipe.send({'error': f'{type(exc).__name__}: {exc}'})
    finally:
        pipe.close()


def discover(query, timeout=35):
    ctx = multiprocessing.get_context('spawn')
    receiver, sender = ctx.Pipe(duplex=False)
    worker = ctx.Process(target=search_worker, args=(sender, query), daemon=True)
    try:
        worker.start()
        sender.close()
        if not receiver.poll(timeout):
            return {'error': 'search timeout'}
        return receiver.recv()
    finally:
        receiver.close()
        sender.close()
        if worker.pid is not None:
            worker.join(.2)
            if worker.is_alive():
                worker.terminate()
                worker.join(5)
            worker.close()


def size_goal_reached(folder, target_bytes):
    path = Path(folder) / 'google_play.parquet'
    return bool(target_bytes > 0 and path.exists() and path.stat().st_size >= target_bytes)


def round_targets(initial, grow=False):
    targets = sorted(set(initial))
    yield from targets
    if grow:
        target = targets[-1]
        while True:
            target *= 2
            yield target


def collect_target(store, app_id, target, deadline, stop_file, delay=1.0, *, target_bytes=0, sync_every=5000, fast=False, cancel_event=None, page_slice=0):
    """Commit full pages: never discard the tail of a continuation-token page."""
    if size_goal_reached(store.output_dir, target_bytes):
        return {'status': 'size_target_reached', 'saved': 0}
    key = make_job_key('google_play', app_id, 'vn', 'vi')
    checkpoint = store.get_checkpoint(key)
    count = checkpoint['total_saved'] if checkpoint else 0
    if (target is not None and count >= target) or (checkpoint and checkpoint['exhausted']):
        return {'status': 'target_reached' if target is not None and count >= target else 'exhausted', 'saved': count}
    cursor = checkpoint['cursor'] if checkpoint else {}
    job = {'source': 'google_play', 'app_id': app_id, 'country': 'vn', 'language': 'vi'}
    client = PersistentGoogleClient() if fast else None
    transport_options = {'transport': client.call} if client else {}
    stream = pages(job, cursor, delay=delay, attempts=3, timeout=35, **transport_options)
    fetched = 0
    last_synced_count = count
    try:
        while target is None or count < target:
            if size_goal_reached(store.output_dir, target_bytes):
                return {'status': 'size_target_reached', 'saved': count, 'pages': fetched}
            if stop_file.exists() or time.monotonic() >= deadline or (cancel_event and cancel_event.is_set()):
                return {'status': 'paused', 'saved': count, 'pages': fetched}
            if store.get_disk_free_gb() < 5:
                return {'status': 'disk_reserve', 'saved': count}
            try:
                events, next_cursor, exhausted = next(stream)
            except StopIteration:
                break
            records = [normalize_event(event) for event in events]
            store.save_batch(job_key=key, source='google_play', country='vn', language='vi',
                             item_id=app_id, records=records, cursor=next_cursor, exhausted=exhausted)
            fetched += 1
            count = store.get_checkpoint(key)['total_saved']
            if count - last_synced_count >= sync_every:
                store.sync_platform_parquet('google_play')
                last_synced_count = count
                LOG.info('%s: periodic Parquet sync at %s reviews', app_id, count)
            LOG.info('%s: %s saved (target %s)', app_id, count, target)
            if exhausted:
                return {'status': 'exhausted', 'saved': count, 'pages': fetched}
            if page_slice and fetched >= page_slice:
                return {'status': 'yielded', 'saved': count, 'pages': fetched}
            # Prevent a source returning endless pages of only duplicate IDs.
            if fetched >= (max(25, (target // 199) * 3 + 10) if target is not None else 25):
                return {'status': 'page_budget', 'saved': count, 'pages': fetched}
        return {'status': 'target_reached', 'saved': count, 'pages': fetched}
    finally:
        try:
            stream.close()
        finally:
            if client:
                client.close()


@contextmanager
def runner_logging(folder, log_name="google_play_crawl.log"):
    root = logging.getLogger()
    previous_level = root.level
    handlers = [logging.FileHandler(Path(folder) / log_name, encoding='utf-8')]
    if not root.handlers:
        handlers.append(logging.StreamHandler())
    try:
        for handler in handlers:
            handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)s %(message)s'))
            root.addHandler(handler)
        root.setLevel(logging.INFO)
        yield
    finally:
        for handler in handlers:
            root.removeHandler(handler)
            handler.close()
        root.setLevel(previous_level)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', type=Path, default=Path('data/crawled'))
    parser.add_argument('--hours', type=float, default=8)
    parser.add_argument('--max-apps', type=int, default=250)
    parser.add_argument('--targets', type=int, nargs='+', default=[199, 995, 4975, 19900])
    parser.add_argument('--no-discover', action='store_true')
    parser.add_argument('--target-gb', type=float, default=0, help='Parquet size goal in GiB; 1 = 1,073,741,824 bytes')
    parser.add_argument('--sync-every', type=int, default=5000)
    parser.add_argument('--fast', action='store_true', help='Reuse bounded Google worker per app')
    parser.add_argument('--delay', type=float, default=1.0)
    parser.add_argument('--workers', type=int, default=1)
    parser.add_argument('--continuous', action='store_true', help='Allow continued collection with no time or size limit')
    args = parser.parse_args(argv)
    if (not math.isfinite(args.hours) or not math.isfinite(args.target_gb)
            or not math.isfinite(args.delay) or args.delay < 0.5
            or args.hours < 0 or args.target_gb < 0
            or (args.hours == 0 and args.target_gb == 0 and not args.continuous)
            or args.max_apps < 1 or not 1 <= args.workers <= 3 or args.sync_every < 1 or any(n < 1 for n in args.targets)):
        parser.error('Use a positive time/size budget and positive app/sync/target limits')
    target_bytes = math.ceil(args.target_gb * 1024 ** 3)
    folder = args.output_dir.resolve()
    folder.mkdir(parents=True, exist_ok=True)
    with runner_logging(folder):
        # Prevent concurrent writers, including on Windows. Lock released by OS on exit.
        lock = (folder / '.google_play_runner.lock').open('a+b')
        import msvcrt
        lock.seek(0)
        if not lock.read(1):
            lock.write(b'0')
            lock.flush()
        lock.seek(0)
        try:
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            LOG.error('Another Google Play local runner is using this folder')
            lock.close()
            return 2
        store = ConcurrentGoogleStore(folder, args.sync_every) if args.workers > 1 else PlatformParquetStore(folder)
        report_path = folder / 'google_play_run.json'
        manifest_path = folder / 'google_play_apps.json'
        stop_file = folder / 'STOP'
        deadline = time.monotonic() + args.hours * 3600 if args.hours > 0 else float('inf')
        apps = list(dict.fromkeys(SEEDS))
        if manifest_path.exists():
            apps = list(dict.fromkeys(apps + json.loads(manifest_path.read_text(encoding='utf-8'))['app_ids']))
        apps = apps[:args.max_apps]
        report = {'started_at': utc_now(), 'status': 'running', 'country': 'vn', 'language': 'vi',
                  'hours': args.hours, 'continuous': args.continuous, 'target_gib': args.target_gb, 'target_bytes': target_bytes,
                  'sync_every': args.sync_every, 'fast': args.fast, 'delay': args.delay, 'workers': args.workers, 'targets': args.targets, 'results': {}, 'discovery': []}
        errors = set()
        def save_manifest():
            atomic_json(manifest_path, {'country': 'vn', 'language': 'vi', 'app_ids': apps,
                                       'note': 'Candidates; only apps with saved reviews are collected apps.'})
        def snapshot():
            info = store.sync_platform_parquet('google_play')
            report['file_info'] = info
            report['parquet_bytes'] = store.parquet_path('google_play').stat().st_size
            report['size_target_met'] = size_goal_reached(folder, target_bytes)
            report['updated_at'] = utc_now()
            atomic_json(report_path, report)
            LOG.info('SNAPSHOT: %s apps / %s reviews / %s MB', info['item_count'], info['row_count'], info['size_mb'])
        save_manifest()
        atomic_json(report_path, report)
        try:
            for round_index, target in enumerate(round_targets(args.targets, grow=target_bytes > 0 or args.continuous)):
                if size_goal_reached(folder, target_bytes):
                    report['status'] = 'size_target_reached'
                    return 0
                if stop_file.exists() or time.monotonic() >= deadline or store.get_disk_free_gb() < 5:
                    report['status'] = 'paused'
                    return 0
                if round_index == 1 and not args.no_discover:
                    for query in SEARCH_TERMS:
                        if len(apps) >= args.max_apps or stop_file.exists() or time.monotonic() >= deadline:
                            break
                        result = discover(query)
                        report['discovery'].append({'query': query, 'error': result.get('error'),
                                                    'returned': len(result.get('results', []))})
                        for item in result.get('results', []):
                            app_id = item.get('appId', '')
                            if re.fullmatch(r'[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)+', app_id) and app_id not in apps:
                                apps.append(app_id)
                                if len(apps) >= args.max_apps:
                                    break
                        save_manifest()
                        time.sleep(1)
                report['current_round_target'] = target
                LOG.info('ROUND target=%s, candidates=%s', target, len(apps))
                options = dict(deadline=deadline, stop_file=stop_file, target_bytes=target_bytes,
                               sync_every=args.sync_every if args.workers == 1 else 10**18,
                               delay=args.delay, fast=args.fast)
                def stopped():
                    return (stop_file.exists() or time.monotonic() >= deadline
                            or store.get_disk_free_gb() < 5 or size_goal_reached(folder, target_bytes))
                with closing(iter_app_results(store, apps, target, workers=args.workers,
                             collect_fn=collect_target, options=options, errors=errors,
                             should_stop=stopped)) as results:
                    for app_id, result in results:
                        if result['status'] == 'error':
                            errors.add(app_id)
                        report['results'][app_id] = dict(result, target=target, updated_at=utc_now())
                        if args.workers == 1 and result.get('pages', 0):
                            snapshot()
                        else:
                            report['updated_at'] = utc_now()
                            atomic_json(report_path, report)
                if args.workers > 1:
                    snapshot()
                if size_goal_reached(folder, target_bytes):
                    report['status'] = 'size_target_reached'
                    return 0
                if stop_file.exists() or time.monotonic() >= deadline or store.get_disk_free_gb() < 5:
                    report['status'] = 'paused'
                    return 0
                if (target_bytes or args.continuous) and all(
                    a in errors or (store.get_checkpoint(make_job_key('google_play', a, 'vn', 'vi')) or {}).get('exhausted', False)
                    for a in apps
                ):
                    if args.continuous and not target_bytes:
                        report['status'] = 'sources_exhausted_or_unavailable' if errors else 'source_exhausted'
                        return 0
                    report['status'] = 'source_exhausted_before_size_target'
                    return 3
            report['status'] = 'finished_with_errors' if errors else 'finished'
            return 0
        except KeyboardInterrupt:
            report['status'] = 'interrupted'
            return 130
        except Exception as exc:
            report['status'] = 'error'
            report['error'] = f'{type(exc).__name__}: {exc}'
            LOG.exception('Runner failed; saved pages remain in SQLite')
            return 1
        finally:
            report['finished_at'] = utc_now()
            try:
                snapshot()
                if report.get('size_target_met') and report['status'] != 'error':
                    report['status'] = 'size_target_reached'
                    atomic_json(report_path, report)
            finally:
                lock.close()


if __name__ == '__main__':
    raise SystemExit(main())
