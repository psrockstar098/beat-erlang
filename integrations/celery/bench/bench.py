"""Redis vs BEAT Celery bench: same app, same load, both brokers.

    python bench/bench.py --broker redis --backend redis \
        --workers 4 --tasks 2000 --payload 100
    python bench/bench.py --broker beat --backend beat \
        --workers 4 --tasks 2000 --payload 100

Starts its own broker (redis-server / beat-zig) and worker subprocess,
samples CPU/RSS of broker + worker tree, prints one JSON object.
"""
import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time

import psutil

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, 'bench'))

BEAT_BIN = os.environ.get('BEAT_BIN') or os.path.join(
    ROOT, 'vendor-beat-lab', 'zig', 'zig-out', 'bin', 'beat-zig')
BEAT_PORT = 15555
REDIS_PORT = 16379
# VM replacements wipe apt installs; Redis 7.0.15 was extracted from
# the cached Ubuntu debs into run/redis-bin (see REPORT.md).
REDIS_BIN = os.path.join(ROOT, 'run', 'redis-bin', 'usr', 'bin',
                         'redis-server')
if not os.path.exists(REDIS_BIN):
    REDIS_BIN = 'redis-server'


def broker_url(kind):
    if kind == 'redis':
        return 'redis://127.0.0.1:%d/0' % REDIS_PORT
    return 'beat://127.0.0.1:%d/0' % BEAT_PORT


def backend_url(kind):
    if kind == 'redis':
        return 'redis://127.0.0.1:%d/0' % REDIS_PORT
    return 'celery_beat.backend:BeatBackend+beat://127.0.0.1:%d/0' \
        % BEAT_PORT


class Proc:
    def __init__(self, argv, env=None, logname='proc'):
        self.log = open(os.path.join(ROOT, 'run', logname + '.log'), 'wb')
        if env is None:
            env = dict(os.environ)
        lib = os.path.join(ROOT, 'run', 'redis-bin', 'usr', 'lib',
                           'x86_64-linux-gnu')
        if os.path.isdir(lib):
            env['LD_LIBRARY_PATH'] = lib + ':' + \
                env.get('LD_LIBRARY_PATH', '')
        self.p = subprocess.Popen(
            argv, cwd=ROOT, env=env, stdout=self.log,
            stderr=subprocess.STDOUT, start_new_session=True)

    def stop(self, sig=signal.SIGTERM, timeout=10):
        if self.p.poll() is not None:
            return
        try:
            os.killpg(self.p.pid, sig)
        except ProcessLookupError:
            return
        try:
            self.p.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(self.p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            self.p.wait(timeout=5)

    def kill9(self):
        self.stop(sig=signal.SIGKILL, timeout=5)


def start_broker(kind, tag):
    os.makedirs(os.path.join(ROOT, 'run'), exist_ok=True)
    if kind == 'redis':
        data = os.path.join(ROOT, 'run', 'redis-' + tag)
        shutil.rmtree(data, ignore_errors=True)
        os.makedirs(data)
        aof = os.environ.get('BENCH_REDIS_AOF', '0') == '1'
        proc = Proc([REDIS_BIN, '--port', str(REDIS_PORT),
                     '--bind', '127.0.0.1', '--dir', data,
                     '--save', '', '--appendonly',
                     'yes' if aof else 'no',
                     '--appendfsync', 'everysec',
                     '--protected-mode', 'no'],
                    logname='redis-' + tag)
    else:
        data = os.path.join(ROOT, 'run', 'beat-' + tag)
        shutil.rmtree(data, ignore_errors=True)
        os.makedirs(data)
        argv = [BEAT_BIN, '--port', str(BEAT_PORT),
                '--data-dir', data]
        if os.environ.get('BENCH_BEAT_NOWAL', '0') == '1':
            argv.append('--no-wal')
        proc = Proc(argv, logname='beat-' + tag)
    # Wait until accepting.
    import socket
    port = REDIS_PORT if kind == 'redis' else BEAT_PORT
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            with socket.create_connection(('127.0.0.1', port), timeout=1):
                return proc
        except OSError:
            if proc.p.poll() is not None:
                raise RuntimeError('%s broker exited early' % kind)
            time.sleep(0.1)
    raise RuntimeError('%s broker did not start' % kind)


def start_worker(broker, backend, workers, pool, tag, visibility=3600,
                 acks_late=False, prefetch=4, queue='benchq'):
    env = dict(os.environ)
    env.update({
        'BENCH_BROKER': broker_url(broker),
        'BENCH_BACKEND': backend_url(backend),
        'BENCH_VISIBILITY': str(visibility),
        'BENCH_ACKS_LATE': '1' if acks_late else '0',
        'BENCH_PREFETCH': str(prefetch),
        'PYTHONPATH': ROOT + ':' + os.path.join(ROOT, 'bench'),
        'BENCH_SEQ_MODE': os.environ.get('BENCH_SEQ_MODE', 'incr'),
        'BENCH_RESTORE_INTERVAL': os.environ.get(
            'BENCH_RESTORE_INTERVAL', '10'),
        'BENCH_RESTORE_THROTTLE': os.environ.get(
            'BENCH_RESTORE_THROTTLE', '10'),
    })
    argv = [sys.executable, '-m', 'celery', '-A', 'bench_app', 'worker',
            '-l', 'warning', '--pool=%s' % pool, '-c', str(workers),
            '-Q', queue, '--hostname=bench@%s' % tag,
            '--without-heartbeat']
    return Proc(argv, env=env, logname='worker-' + tag)


def wait_worker_ready(broker, backend, timeout=90):
    os.environ['BENCH_BROKER'] = broker_url(broker)
    os.environ['BENCH_BACKEND'] = backend_url(backend)
    import importlib
    import bench_app
    importlib.reload(bench_app)
    deadline = time.time() + timeout
    last = 'no attempt'
    while time.time() < deadline:
        try:
            pong = bench_app.app.control.ping(timeout=2)
            if pong:
                return bench_app
            last = 'empty pong'
        except Exception as exc:  # noqa: BLE001
            last = '%s: %s' % (type(exc).__name__, exc)
        time.sleep(0.25)
    raise RuntimeError('worker did not answer ping: %s' % last)


class Sampler(threading.Thread):
    def __init__(self, pids):
        super().__init__(daemon=True)
        self.pids = pids
        self.peak_rss = {}
        self.cpu_start = {}
        self.cpu_end = {}
        self._stop_event = threading.Event()

    def _tree(self, pid):
        try:
            proc = psutil.Process(pid)
            return [proc] + proc.children(recursive=True)
        except psutil.NoSuchProcess:
            return []

    def _sample(self, store_cpu=None):
        for name, pid in self.pids.items():
            rss = 0
            cpu = 0.0
            for proc in self._tree(pid):
                try:
                    rss += proc.memory_info().rss
                    t = proc.cpu_times()
                    cpu += t.user + t.system
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
            self.peak_rss[name] = max(self.peak_rss.get(name, 0), rss)
            if store_cpu is not None:
                store_cpu[name] = cpu

    def run(self):
        self._sample(self.cpu_start)
        while not self._stop_event.wait(0.1):
            self._sample()
        self._sample(self.cpu_end)

    def stop(self):
        self._stop_event.set()
        self.join(timeout=5)
        return {
            name: {
                'peak_rss_mb': round(self.peak_rss.get(name, 0) / 1e6, 1),
                'cpu_s': round(self.cpu_end.get(name, 0)
                               - self.cpu_start.get(name, 0), 2),
            } for name in self.pids
        }


def percentile(values, pct):
    if not values:
        return None
    ordered = sorted(values)
    idx = min(len(ordered) - 1,
              int(round(pct / 100.0 * (len(ordered) - 1))))
    return ordered[idx]


def run_bench(args):
    tag = '%s-%s-w%d-p%d-%d' % (args.broker, args.backend, args.workers,
                                 args.payload, int(time.time()))
    brokers = {}
    for kind in {args.broker, args.backend}:
        brokers[kind] = start_broker(kind, tag + '-' + kind)
    worker = None
    try:
        worker = start_worker(args.broker, args.backend, args.workers,
                              args.pool, tag,
                              visibility=args.visibility,
                              acks_late=args.acks_late,
                              prefetch=args.prefetch)
        bench_app = wait_worker_ready(args.broker, args.backend)
        payload = 'x' * args.payload
        sampler = Sampler({
            'broker_' + args.broker: brokers[args.broker].p.pid,
            'worker': worker.p.pid,
        })
        if args.backend != args.broker:
            sampler.pids['backend_' + args.backend] = \
                brokers[args.backend].p.pid
        sampler.start()
        results = []
        submit_start = time.time()
        for _ in range(args.tasks):
            results.append(bench_app.noop.apply_async(
                args=[time.time(), payload], queue='benchq'))
        submit_done = time.time()
        latencies = []
        errors = 0
        for r in results:
            try:
                enq_ts, start_ts, plen = r.get(timeout=args.timeout)
                assert plen == args.payload
                latencies.append((start_ts - enq_ts) * 1000)
            except Exception:
                errors += 1
        done = time.time()
        usage = sampler.stop()
        out = {
            'broker': args.broker, 'backend': args.backend,
            'workers': args.workers, 'pool': args.pool,
            'tasks': args.tasks, 'payload_bytes': args.payload,
            'acks_late': args.acks_late, 'prefetch': args.prefetch,
            'submit_s': round(submit_done - submit_start, 3),
            'submit_per_s': round(args.tasks
                                  / max(submit_done - submit_start, 1e-9)),
            'total_s': round(done - submit_start, 3),
            'tasks_per_s': round(args.tasks
                                 / max(done - submit_start, 1e-9)),
            'enqueue_to_start_ms_p50': round(percentile(latencies, 50), 1),
            'enqueue_to_start_ms_p99': round(percentile(latencies, 99), 1),
            'errors': errors,
            'usage': usage,
        }
        return out
    finally:
        if worker is not None:
            worker.stop()
        for proc in brokers.values():
            proc.stop()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--broker', choices=['redis', 'beat'], required=True)
    ap.add_argument('--backend', choices=['redis', 'beat'], required=True)
    ap.add_argument('--workers', type=int, default=4)
    ap.add_argument('--pool', default='threads')
    ap.add_argument('--tasks', type=int, default=2000)
    ap.add_argument('--payload', type=int, default=100)
    ap.add_argument('--visibility', type=float, default=3600)
    ap.add_argument('--acks-late', action='store_true')
    ap.add_argument('--prefetch', type=int, default=4)
    ap.add_argument('--timeout', type=float, default=120)
    args = ap.parse_args()
    print(json.dumps(run_bench(args)))


if __name__ == '__main__':
    main()
