#!/usr/bin/env python3
"""Cumulative connection-ramp client for the beat-erlang benchmark.

The ramp deliberately uses raw nonblocking sockets and one selector loop
instead of one asyncio stream/task per connection. Connections opened for
one level stay open for every later level. That makes the client much
lighter, but it does not repeal operating-system limits: one process has
a file-descriptor limit, and one source IP talking to one destination
IP:port has a finite ephemeral-port range. Errors are therefore labelled
as client, server, or ambiguous instead of automatically blaming the
server whenever a target cannot be reached.
"""

import argparse
import errno
import os
import random
import resource
import selectors
import socket
import time

MAX_CONNECTIONS = 1_000_000
LATENCY_SAMPLE_CAP = 200_000

CLIENT_ERRNOS = {
    errno.EMFILE: "client_fd_limit",
    errno.ENFILE: "client_system_fd_limit",
    errno.EADDRNOTAVAIL: "client_ephemeral_port_exhaustion",
    errno.EADDRINUSE: "client_local_address_in_use",
    errno.ENOBUFS: "client_kernel_buffer_exhaustion",
    errno.ENOMEM: "client_memory_exhaustion",
}
SERVER_ERRNOS = {
    errno.ECONNREFUSED: "server_connection_refused",
    errno.ECONNRESET: "server_connection_reset",
    errno.EPIPE: "server_connection_closed",
    errno.ECONNABORTED: "server_connection_aborted",
}


def parse_ramp(value):
    """Parse and validate a comma-separated, increasing ramp."""
    try:
        levels = [int(part.strip()) for part in value.split(",") if part.strip()]
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "--ramp must be comma-separated integers") from exc
    if not levels:
        raise argparse.ArgumentTypeError("--ramp must contain at least one level")
    if any(level < 1 or level > MAX_CONNECTIONS for level in levels):
        raise argparse.ArgumentTypeError(
            f"ramp levels must be between 1 and {MAX_CONNECTIONS}")
    if levels != sorted(set(levels)):
        raise argparse.ArgumentTypeError(
            "ramp levels must be strictly increasing with no duplicates")
    return levels


def validate_connection_count(value):
    count = int(value)
    if count < 1 or count > MAX_CONNECTIONS:
        raise argparse.ArgumentTypeError(
            f"connections must be between 1 and {MAX_CONNECTIONS}")
    return count


def raise_fd_limit():
    """Raise this process's soft NOFILE limit to its hard limit if possible."""
    result = {"soft_before": None, "soft_after": None, "hard": None,
              "raised": False, "error": None}
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        result.update(soft_before=soft, soft_after=soft, hard=hard)
        if hard != resource.RLIM_INFINITY and soft < hard:
            resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
            result["soft_after"] = resource.getrlimit(
                resource.RLIMIT_NOFILE)[0]
            result["raised"] = result["soft_after"] > soft
    except (OSError, ValueError) as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
    return result


def ephemeral_port_range():
    try:
        with open("/proc/sys/net/ipv4/ip_local_port_range") as f:
            low, high = (int(part) for part in f.read().split())
        return {"low": low, "high": high, "count": high - low + 1}
    except (OSError, ValueError):
        return None


def classify_error(exc=None, err_no=None, phase="connect",
                   server_alive=True, timeout=False):
    """Return (side, category) without overstating what an error proves."""
    if not server_alive:
        return "server", "server_process_exited"
    if timeout:
        return "ambiguous", f"{phase}_timeout"
    if err_no is None and exc is not None:
        err_no = getattr(exc, "errno", None)
    if err_no in CLIENT_ERRNOS:
        return "client", CLIENT_ERRNOS[err_no]
    if err_no in SERVER_ERRNOS:
        return "server", SERVER_ERRNOS[err_no]
    if err_no == errno.ETIMEDOUT:
        return "ambiguous", f"{phase}_timeout"
    name = errno.errorcode.get(err_no, "unknown") if err_no else "unknown"
    return "ambiguous", f"{phase}_{name.lower()}"


class ErrorCounts:
    def __init__(self):
        self.total = 0
        self.by_side = {"client": 0, "server": 0, "ambiguous": 0}
        self.by_category = {}

    def add(self, side, category, count=1):
        self.total += count
        self.by_side[side] = self.by_side.get(side, 0) + count
        self.by_category[category] = self.by_category.get(category, 0) + count

    def as_dict(self):
        return {"total": self.total, "by_side": dict(self.by_side),
                "by_category": dict(sorted(self.by_category.items()))}


class _Connection:
    __slots__ = ("sock", "worker_id", "step", "inbuf", "outbuf",
                 "started_at", "awaiting_reply")

    def __init__(self, sock, worker_id):
        self.sock = sock
        self.worker_id = worker_id
        self.step = 0
        self.inbuf = bytearray()
        self.outbuf = b""
        self.started_at = None
        self.awaiting_reply = False


class RampClient:
    """Hold an increasing set of TCP connections and measure each level."""

    def __init__(self, port, workload, command_for):
        self.port = port
        self.workload = workload
        self.command_for = command_for
        self.selector = selectors.DefaultSelector()
        self.connections = {}  # fileno -> _Connection
        self.next_worker_id = 0
        self.closed = False

    @property
    def held(self):
        return len(self.connections)

    def close(self):
        if self.closed:
            return
        self.closed = True
        for conn in list(self.connections.values()):
            self._close_socket(conn.sock)
        self.connections.clear()
        self.selector.close()

    @staticmethod
    def _close_socket(sock):
        try:
            sock.close()
        except OSError:
            pass

    def _remove(self, conn):
        fd = conn.sock.fileno()
        try:
            self.selector.unregister(conn.sock)
        except (KeyError, ValueError, OSError):
            pass
        self.connections.pop(fd, None)
        self._close_socket(conn.sock)

    def connect_to(self, target, server_alive, poll_rss=None):
        """Open enough new connections to reach target, in bounded batches."""
        errors = ErrorCounts()
        held_before = self.held
        attempted = 0
        added = 0
        not_attempted = 0
        started = time.monotonic()
        last_rss_poll = 0.0

        while self.held < target:
            if not server_alive():
                remaining = target - self.held
                errors.add("server", "server_process_exited", remaining)
                not_attempted += remaining
                break

            # Bounded batches avoid turning the test into a SYN flood that
            # merely overflows a small listen backlog. 500 is still fast
            # enough to expose the real connection ceiling.
            batch_size = min(500, target - self.held)
            pending = {}
            stop_after_batch = False

            for _ in range(batch_size):
                attempted += 1
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.setblocking(False)
                try:
                    err = sock.connect_ex(("127.0.0.1", self.port))
                except OSError as exc:
                    side, category = classify_error(
                        exc, phase="connect", server_alive=server_alive())
                    errors.add(side, category)
                    self._close_socket(sock)
                    if side == "client":
                        stop_after_batch = True
                    continue
                if err == 0:
                    self._accept_connected(sock)
                    added += 1
                elif err in (errno.EINPROGRESS, errno.EALREADY,
                             errno.EWOULDBLOCK):
                    pending[sock.fileno()] = sock
                    self.selector.register(sock, selectors.EVENT_WRITE)
                else:
                    side, category = classify_error(
                        err_no=err, phase="connect",
                        server_alive=server_alive())
                    errors.add(side, category)
                    self._close_socket(sock)
                    if side == "client":
                        stop_after_batch = True

            # A batch gets enough time for a loaded server to accept, but
            # not so much that a broken level hangs CI for many minutes.
            batch_deadline = time.monotonic() + 15.0
            while pending and time.monotonic() < batch_deadline:
                if poll_rss and time.monotonic() - last_rss_poll >= 0.25:
                    poll_rss()
                    last_rss_poll = time.monotonic()
                timeout = min(0.25, max(0.0, batch_deadline - time.monotonic()))
                for key, _mask in self.selector.select(timeout):
                    sock = key.fileobj
                    if sock.fileno() not in pending:
                        continue
                    del pending[sock.fileno()]
                    try:
                        self.selector.unregister(sock)
                    except (KeyError, ValueError, OSError):
                        pass
                    err = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
                    if err == 0:
                        self._accept_connected(sock)
                        added += 1
                    else:
                        side, category = classify_error(
                            err_no=err, phase="connect",
                            server_alive=server_alive())
                        errors.add(side, category)
                        self._close_socket(sock)
                        if side == "client":
                            stop_after_batch = True
                if not server_alive():
                    break

            if pending:
                side, category = classify_error(
                    phase="connect", server_alive=server_alive(),
                    timeout=server_alive())
                errors.add(side, category, len(pending))
                for sock in pending.values():
                    try:
                        self.selector.unregister(sock)
                    except (KeyError, ValueError, OSError):
                        pass
                    self._close_socket(sock)
                pending.clear()

            if poll_rss:
                poll_rss()
            if stop_after_batch and self.held < target:
                # Once this process is out of fds/ports, thousands more
                # identical attempts only burn time. Record the rest as
                # not attempted because of the client ceiling.
                not_attempted += target - self.held
                break
            if errors.total and self.held < target:
                # A level that could not be fully established is the
                # ceiling for this run. Do not keep hammering it.
                not_attempted += target - self.held
                break

        return {
            "held_before": held_before,
            "attempted": attempted,
            "added": added,
            "held_after_connect": self.held,
            "not_attempted": not_attempted,
            "connect_errors": errors.as_dict(),
            "connect_s": round(time.monotonic() - started, 3),
        }

    def _accept_connected(self, sock):
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        conn = _Connection(sock, self.next_worker_id)
        self.next_worker_id += 1
        self.connections[sock.fileno()] = conn

    def _queue_command(self, conn):
        command = self.command_for(conn.worker_id, conn.step, self.workload)[0]
        conn.step += 1
        conn.outbuf = (command + "\n").encode()
        conn.started_at = time.monotonic()
        conn.awaiting_reply = True
        self.selector.modify(
            conn.sock, selectors.EVENT_READ | selectors.EVENT_WRITE, conn)

    def measure(self, duration, server_alive, poll_rss=None):
        """Measure replies from every held connection for duration seconds.

        New commands stop at the deadline; replies already in flight get a
        short drain window. Ops/sec uses the full measured window, so the
        drain cannot inflate the result.
        """
        errors = ErrorCounts()
        ops = 0
        latency_sum = 0.0
        latency_max = None
        latency_sample = []
        rng = random.Random(20261211)
        held_before = self.held

        for conn in list(self.connections.values()):
            conn.inbuf.clear()
            conn.outbuf = b""
            conn.awaiting_reply = False
            try:
                self.selector.register(conn.sock, selectors.EVENT_READ, conn)
            except (KeyError, ValueError, OSError):
                # A socket left registered by an earlier phase is modified
                # below when its first command is queued.
                pass

        started = time.monotonic()
        deadline = started + duration
        drain_deadline = deadline + min(2.0, max(0.25, duration))
        last_rss_poll = 0.0

        for conn in list(self.connections.values()):
            try:
                self._queue_command(conn)
            except OSError as exc:
                side, category = classify_error(
                    exc, phase="measure", server_alive=server_alive())
                errors.add(side, category)
                self._remove(conn)

        while self.connections:
            now = time.monotonic()
            if now >= drain_deadline:
                break
            if now >= deadline and not any(
                    c.awaiting_reply for c in self.connections.values()):
                break
            if poll_rss and now - last_rss_poll >= 0.25:
                poll_rss()
                last_rss_poll = now
            timeout = min(0.25, max(0.0, drain_deadline - now))
            events = self.selector.select(timeout)
            if not server_alive() and not events:
                # Give already-buffered replies one last chance above;
                # after that, a dead server is a server-side break.
                break

            for key, mask in events:
                conn = key.data
                if conn is None or conn.sock.fileno() not in self.connections:
                    continue
                try:
                    if mask & selectors.EVENT_WRITE and conn.outbuf:
                        sent = conn.sock.send(conn.outbuf)
                        conn.outbuf = conn.outbuf[sent:]
                        if not conn.outbuf:
                            self.selector.modify(
                                conn.sock, selectors.EVENT_READ, conn)
                    if mask & selectors.EVENT_READ:
                        data = conn.sock.recv(65536)
                        if not data:
                            raise ConnectionResetError(
                                errno.ECONNRESET, "server closed connection")
                        conn.inbuf.extend(data)
                        while b"\n" in conn.inbuf:
                            raw, _, rest = conn.inbuf.partition(b"\n")
                            conn.inbuf = bytearray(rest)
                            reply = raw.decode(errors="replace").strip()
                            if reply.startswith("-ERR"):
                                errors.add("server", "server_error_reply")
                                self._remove(conn)
                                break
                            if conn.awaiting_reply and conn.started_at:
                                latency = (time.monotonic()
                                           - conn.started_at) * 1000
                                ops += 1
                                latency_sum += latency
                                latency_max = (latency if latency_max is None
                                               else max(latency_max, latency))
                                if len(latency_sample) < LATENCY_SAMPLE_CAP:
                                    latency_sample.append(latency)
                                else:
                                    # Reservoir sampling keeps percentile
                                    # memory bounded at very high op counts.
                                    idx = rng.randrange(ops)
                                    if idx < LATENCY_SAMPLE_CAP:
                                        latency_sample[idx] = latency
                            conn.awaiting_reply = False
                            if time.monotonic() < deadline:
                                self._queue_command(conn)
                            else:
                                self.selector.modify(
                                    conn.sock, selectors.EVENT_READ, conn)
                            # One outstanding command per connection; any
                            # extra buffered line would be protocol drift,
                            # so do not consume it as another operation.
                            break
                except (OSError, ConnectionResetError) as exc:
                    side, category = classify_error(
                        exc, phase="measure", server_alive=server_alive())
                    errors.add(side, category)
                    if conn.sock.fileno() in self.connections:
                        self._remove(conn)

        elapsed = time.monotonic() - started
        in_flight = sum(1 for c in self.connections.values()
                        if c.awaiting_reply)
        if not server_alive() and self.connections:
            errors.add("server", "server_process_exited", self.held)
            for conn in list(self.connections.values()):
                self._remove(conn)
            in_flight = 0

        # Unregister measurement interest; sockets themselves stay open and
        # are carried into the next ramp level.
        for conn in list(self.connections.values()):
            try:
                self.selector.unregister(conn.sock)
            except (KeyError, ValueError, OSError):
                pass
            conn.awaiting_reply = False
            conn.outbuf = b""
            conn.inbuf.clear()
        if poll_rss:
            poll_rss()

        sample = sorted(latency_sample)

        def pct(p):
            if not sample:
                return None
            return round(sample[min(len(sample) - 1,
                                    int(p * (len(sample) - 1)))], 3)

        return {
            "held_before_measure": held_before,
            "held_after_measure": self.held,
            "ops_total": ops,
            "ops_sec": round(ops / elapsed, 1) if elapsed else 0,
            "p50_ms": pct(0.50),
            "p99_ms": pct(0.99),
            "max_ms": round(latency_max, 3) if latency_max is not None else None,
            "mean_ms": round(latency_sum / ops, 3) if ops else None,
            "latency_sample_size": len(sample),
            "errors": errors.as_dict(),
            "in_flight_at_end": in_flight,
            "duration_s": round(elapsed, 3),
        }
