"""Low-load latency: submit one task, wait for result, repeat.

    python bench/latency.py --broker beat --backend beat --n 100
"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from bench import start_broker, start_worker, wait_worker_ready, percentile


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--broker', choices=['redis', 'beat'], required=True)
    ap.add_argument('--backend', choices=['redis', 'beat'], required=True)
    ap.add_argument('--n', type=int, default=100)
    ap.add_argument('--payload', type=int, default=100)
    args = ap.parse_args()
    tag = 'lat-%s-%s-%d' % (args.broker, args.backend, int(time.time()))
    brokers = {k: start_broker(k, tag + '-' + k)
               for k in {args.broker, args.backend}}
    worker = None
    try:
        worker = start_worker(args.broker, args.backend, 4, 'threads', tag)
        appmod = wait_worker_ready(args.broker, args.backend)
        payload = 'x' * args.payload
        # warmup
        for _ in range(5):
            appmod.noop.apply_async(
                args=[time.time(), payload], queue='benchq').get(
                    timeout=30)
        start_lat, total_lat, submit_lat = [], [], []
        for _ in range(args.n):
            t0 = time.time()
            r = appmod.noop.apply_async(args=[t0, payload], queue='benchq')
            t1 = time.time()
            enq, start, plen = r.get(timeout=30)
            t2 = time.time()
            submit_lat.append((t1 - t0) * 1000)
            start_lat.append((start - enq) * 1000)
            total_lat.append((t2 - t0) * 1000)
        print(json.dumps({
            'broker': args.broker, 'backend': args.backend,
            'n': args.n, 'payload_bytes': args.payload,
            'config': os.environ.get('BENCH_CONFIG_LABEL', ''),
            'submit_ms_p50': round(percentile(submit_lat, 50), 2),
            'submit_ms_p99': round(percentile(submit_lat, 99), 2),
            'enqueue_to_start_ms_p50': round(percentile(start_lat, 50), 2),
            'enqueue_to_start_ms_p99': round(percentile(start_lat, 99), 2),
            'total_ms_p50': round(percentile(total_lat, 50), 2),
            'total_ms_p99': round(percentile(total_lat, 99), 2),
        }))
    finally:
        if worker is not None:
            worker.stop()
        for proc in brokers.values():
            proc.stop()


if __name__ == '__main__':
    main()
