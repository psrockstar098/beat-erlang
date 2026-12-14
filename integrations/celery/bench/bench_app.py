"""Same Celery app for Redis and BEAT benches.  Config via env:

BENCH_BROKER, BENCH_BACKEND, BENCH_VISIBILITY, BENCH_ACKS_LATE,
BENCH_PREFETCH
"""
import hashlib
import os
import time

import celery_beat  # noqa: F401
from celery import Celery

broker = os.environ.get('BENCH_BROKER', 'redis://127.0.0.1:16379/0')
backend = os.environ.get('BENCH_BACKEND', 'redis://127.0.0.1:16379/0')
visibility = float(os.environ.get('BENCH_VISIBILITY', '3600'))

app = Celery('bench', broker=broker, backend=backend)
app.conf.update(
    task_default_queue='benchq',
    task_acks_late=os.environ.get('BENCH_ACKS_LATE', '0') == '1',
    worker_prefetch_multiplier=int(os.environ.get('BENCH_PREFETCH', '4')),
    broker_transport_options={
        'visibility_timeout': visibility,
        'seq_mode': os.environ.get('BENCH_SEQ_MODE', 'incr'),
        'unacked_restore_interval': float(
            os.environ.get('BENCH_RESTORE_INTERVAL', '10')),
        'unacked_restore_throttle': int(
            os.environ.get('BENCH_RESTORE_THROTTLE', '10')),
    },
    result_expires=3600,
    worker_send_task_events=False,
    task_send_sent_event=False,
)


@app.task(name='bench.noop')
def noop(enq_ts, payload=''):
    start = time.time()
    return [enq_ts, start, len(payload)]


@app.task(name='bench.echo')
def echo(enq_ts, payload=''):
    start = time.time()
    digest = hashlib.sha256(payload.encode()).hexdigest()[:16]
    return [enq_ts, start, len(payload), digest]


@app.task(name='bench.sleep')
def sleep_task(seconds, marker_file=''):
    if marker_file:
        with open(marker_file, 'a') as f:
            f.write('start %s %.3f\n' % (os.getpid(), time.time()))
    time.sleep(seconds)
    if marker_file:
        with open(marker_file, 'a') as f:
            f.write('done %s %.3f\n' % (os.getpid(), time.time()))
    return seconds


@app.task(name='bench.add')
def add(x, y):
    return x + y


@app.task(name='bench.sum_list')
def sum_list(values):
    return sum(values)
