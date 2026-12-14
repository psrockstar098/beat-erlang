"""Kill-9 durability test for the L1/L2 split.

    BEAT_BIN=.../beat-zig python bench/kill_durability.py

Semantics under test (immediate SIGKILL, no sync-tick wait):
- enqueue (L2) + result set (L2): acked work MUST survive.
- claim/lease (L1): may or may not survive; either way the
  task must be redeliverable (never lost, never stuck claimed
  past visibility timeout).
- ack (L1): may or may not survive; redelivery after a lost
  ack is acceptable at-least-once, loss of other tasks is not.
"""
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
BEAT_BIN = os.environ.get('BEAT_BIN') or os.path.join(
    ROOT, 'vendor-beat-lab', 'zig', 'zig-out', 'bin', 'beat-zig')
PORT = 15557
DATA = '/tmp/celery-kill-beat'
BROKER = 'beat://127.0.0.1:%d/9' % PORT
BACKEND = 'celery_beat.backend:BeatBackend+beat://127.0.0.1:%d/9' % PORT


def start():
    proc = subprocess.Popen(
        [BEAT_BIN, '--port', str(PORT), '--data-dir', DATA,
         '--snapshot-secs', '0'],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(200):
        try:
            socket.create_connection(('127.0.0.1', PORT), timeout=0.2).close()
            return proc
        except OSError:
            time.sleep(0.05)
    raise RuntimeError('server did not listen')


def kill9(proc):
    proc.send_signal(signal.SIGKILL)
    proc.wait()


def main():
    import celery_beat  # noqa: F401
    from celery import Celery
    from kombu import Connection, Exchange, Queue

    shutil.rmtree(DATA, ignore_errors=True)
    os.makedirs(DATA)
    qname = 'killq-' + uuid.uuid4().hex[:8]
    out = {}

    # Phase 1: enqueue 50 (L2) + store result (L2), kill -9 now.
    proc = start()
    app = Celery('kill', broker=BROKER, backend=BACKEND)
    tid = uuid.uuid4().hex
    with Connection(BROKER, transport_options={
            'visibility_timeout': 5}) as conn:
        q = Queue(qname, Exchange(qname, type='direct'),
                  routing_key=qname)
        q(conn.default_channel).declare()
        producer = conn.Producer()
        for i in range(50):
            producer.publish({'n': i}, exchange=q.exchange,
                             routing_key=qname, declare=[q])
    app.backend.store_result(tid, 'survived', 'SUCCESS')
    kill9(proc)

    # Phase 2: restart; all 50 + result must be there. Claim 10
    # without ack (L1 lease/claim), ack 10 (L1), kill -9 now.
    proc = start()
    app2 = Celery('kill2', broker=BROKER, backend=BACKEND)
    meta = app2.backend.get_task_meta(tid)
    out['result_survived'] = meta.get('result') == 'survived'
    with Connection(BROKER, transport_options={
            'visibility_timeout': 5}) as conn:
        chan = conn.default_channel
        out['size_after_kill'] = chan._size(qname)
        claimed = [chan.basic_get(qname) for _ in range(10)]
        acked = [chan.basic_get(qname) for _ in range(10)]
        for m in acked:
            m.ack()
        out['claimed_ns'] = sorted(m.payload['n'] for m in claimed)
        out['acked_ns'] = sorted(m.payload['n'] for m in acked)
    kill9(proc)

    # Phase 3: restart; wait out visibility (5s) for any claim
    # that survived, then drain. Every unacked task must come
    # back; acked tasks may reappear only if their L1 ack was
    # lost (counted, acceptable); nothing else may be lost.
    proc = start()
    try:
        time.sleep(6)
        seen = []
        with Connection(BROKER, transport_options={
                'visibility_timeout': 5}) as conn:
            chan = conn.default_channel
            # Reaper runs on poll paths; nudge via basic_get loop.
            deadline = time.time() + 20
            while time.time() < deadline:
                chan._restore_visible()
                msg = chan.basic_get(qname)
                if msg is None:
                    if chan._size(qname) == 0 and len(seen) >= 40:
                        break
                    time.sleep(0.3)
                    continue
                seen.append(msg.payload['n'])
                msg.ack()
            out['redelivered'] = sorted(seen)
            out['size_final'] = chan._size(qname)
    finally:
        kill9(proc)

    unacked = set(range(50)) - set(out['acked_ns'])
    out['unacked_all_back'] = unacked.issubset(set(out['redelivered']))
    out['acked_redelivered'] = sorted(
        set(out['acked_ns']) & set(out['redelivered']))
    out['ok'] = (out['result_survived']
                 and out['size_after_kill'] == 50
                 and out['unacked_all_back'])
    print(json.dumps(out, indent=1))
    sys.exit(0 if out['ok'] else 1)


if __name__ == '__main__':
    main()
