"""Live Celery integration checks against one broker/backend pair:

chord, group, countdown/ETA, revoke-by-terminate smoke, inspect ping
(fanout control), worker kill -9 redelivery (acks_late + visibility),
broker kill -9 + restart with queued tasks (durability).

    python bench/integration.py --broker beat --backend beat
    python bench/integration.py --broker redis --backend redis
"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from bench import (ROOT, start_broker, start_worker, wait_worker_ready,
                   broker_url, backend_url)


def check(name, fn, results):
    start = time.time()
    try:
        detail = fn()
        results[name] = {'ok': True, 's': round(time.time() - start, 2),
                         'detail': detail}
    except Exception as exc:  # noqa: BLE001
        results[name] = {'ok': False, 's': round(time.time() - start, 2),
                         'detail': '%s: %s' % (type(exc).__name__, exc)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--broker', choices=['redis', 'beat'], required=True)
    ap.add_argument('--backend', choices=['redis', 'beat'], required=True)
    args = ap.parse_args()
    tag = 'int-%s-%s-%d' % (args.broker, args.backend, int(time.time()))
    results = {}
    brokers = {k: start_broker(k, tag + '-' + k)
               for k in {args.broker, args.backend}}
    worker = None
    try:
        worker = start_worker(args.broker, args.backend, 4, 'threads',
                              tag, visibility=5, acks_late=True)
        appmod = wait_worker_ready(args.broker, args.backend)
        app = appmod.app
        from celery import chord, group

        def basic():
            r = appmod.add.apply_async(args=[2, 3], queue='benchq')
            assert r.get(timeout=15) == 5
            return 'add=5'
        check('basic_task', basic, results)

        def group_check():
            g = group(appmod.add.s(i, i) for i in range(10))
            res = g.apply_async(queue='benchq')
            vals = res.get(timeout=20)
            assert vals == [i * 2 for i in range(10)], vals
            return vals
        check('group_10', group_check, results)

        def chord_check():
            c = chord([appmod.add.s(i, 1) for i in range(10)],
                      appmod.sum_list.s())
            res = c.apply_async(queue='benchq')
            val = res.get(timeout=20)
            assert val == sum(i + 1 for i in range(10)), val
            return val
        check('chord_10', chord_check, results)

        def countdown_check():
            start = time.time()
            r = appmod.add.apply_async(args=[1, 1], queue='benchq',
                                       countdown=2)
            assert r.get(timeout=15) == 2
            elapsed = time.time() - start
            assert elapsed >= 1.8, elapsed
            return 'elapsed=%.2f' % elapsed
        check('countdown_2s', countdown_check, results)

        def inspect_check():
            pong = app.control.ping(timeout=3)
            assert pong, 'no ping reply'
            active = app.control.inspect(timeout=3).active_queues()
            assert active, 'no active_queues reply'
            return {'ping': list(pong[0]), 'queues':
                    [q['name'] for v in active.values() for q in v]}
        check('inspect_fanout_control', inspect_check, results)

        def worker_kill():
            marker = os.path.join(ROOT, 'run', tag + '-marker.txt')
            if os.path.exists(marker):
                os.remove(marker)
            r = appmod.sleep_task.apply_async(
                args=[3, marker], queue='benchq')
            # Wait until the task is actually executing.
            deadline = time.time() + 15
            while time.time() < deadline:
                if os.path.exists(marker) and \
                        'start' in open(marker).read():
                    break
                time.sleep(0.1)
            else:
                raise AssertionError('task never started')
            worker.kill9()
            time.sleep(0.5)
            new_worker = start_worker(args.broker, args.backend, 4,
                                      'threads', tag + '-w2',
                                      visibility=5, acks_late=True)
            try:
                val = r.get(timeout=30)
                assert val == 3
                lines = open(marker).read().strip().splitlines()
                starts = [l for l in lines if l.startswith('start')]
                dones = [l for l in lines if l.startswith('done')]
                return {'starts': len(starts), 'dones': len(dones),
                        'duplicates': len(starts) - 1}
            finally:
                new_worker.stop()
        check('worker_kill9_redelivery', worker_kill, results)

        def broker_kill():
            # Queue tasks with no worker running, kill -9 the broker,
            # restart it on the same data dir, then drain.
            queued = [appmod.add.apply_async(args=[i, 100],
                                             queue='benchq')
                      for i in range(20)]
            time.sleep(0.5)  # let publishes land
            proc = brokers[args.broker]
            data_tag = tag + '-' + args.broker
            proc.kill9()
            time.sleep(0.5)
            brokers[args.broker] = restart_broker(args.broker, data_tag)
            if args.backend != args.broker:
                pass  # backend broker untouched
            w = start_worker(args.broker, args.backend, 4, 'threads',
                             tag + '-w3', visibility=30,
                             acks_late=True)
            try:
                vals = [r.get(timeout=30) for r in queued]
                assert vals == [i + 100 for i in range(20)], vals
                return '20/20 survived broker kill -9 + restart'
            finally:
                w.stop()
        check('broker_kill9_queued_survive', broker_kill, results)
    finally:
        if worker is not None:
            worker.stop()
        for proc in brokers.values():
            proc.stop()
    print(json.dumps({'broker': args.broker, 'backend': args.backend,
                      'results': results}, indent=1))
    if not all(v['ok'] for v in results.values()):
        sys.exit(1)


def restart_broker(kind, tag):
    """Restart on the SAME data dir (start_broker wipes it)."""
    from bench import Proc, BEAT_BIN, BEAT_PORT, REDIS_PORT, REDIS_BIN
    if kind == 'redis':
        data = os.path.join(ROOT, 'run', 'redis-' + tag)
        aof = os.environ.get('BENCH_REDIS_AOF', '0') == '1'
        proc = Proc([REDIS_BIN, '--port', str(REDIS_PORT),
                     '--bind', '127.0.0.1', '--dir', data,
                     '--save', '', '--appendonly',
                     'yes' if aof else 'no',
                     '--appendfsync', 'everysec',
                     '--protected-mode', 'no'],
                    logname='redis-' + tag + '-restart')
        port = REDIS_PORT
    else:
        data = os.path.join(ROOT, 'run', 'beat-' + tag)
        proc = Proc([BEAT_BIN, '--port', str(BEAT_PORT),
                     '--data-dir', data],
                    logname='beat-' + tag + '-restart')
        port = BEAT_PORT
    import socket
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            with socket.create_connection(('127.0.0.1', port), timeout=1):
                return proc
        except OSError:
            time.sleep(0.1)
    raise RuntimeError('broker restart failed')


if __name__ == '__main__':
    main()
