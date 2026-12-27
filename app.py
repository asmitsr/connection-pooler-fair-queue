"""Bounded database connection pool with fair queueing.

Core ideas demonstrated:
- Opening a database connection is expensive (TCP + TLS + auth), so a
  pool keeps a bounded set of warm connections and lends them out under
  leases. The bound is also backpressure: it caps how hard the app can
  hammer the database, no matter how many request threads exist.
- Fair (FIFO) waiting: when the pool is exhausted, acquirers queue in
  arrival order and only the head of the queue may take the next freed
  connection. New arrivals never jump the queue, so no waiter starves.
- Acquire timeout: a waiter that cannot get a connection in time fails
  fast with a clear error instead of piling up unbounded latency.
- Health checks and recycling: connections are pinged on checkout,
  broken ones are discarded and replaced, and connections older than
  ``max_lifetime`` (or idle too long) are retired so the pool survives
  database restarts and load-balancer idle timeouts.
- Reset on return: an uncommitted transaction is rolled back before the
  connection is lent again, so one borrower's leftovers never leak into
  the next borrower's work. Leases held past a threshold can be reaped
  (leak detection), invalidating the stale lease.

The pooled resource here is a real SQLite connection (stdlib only);
the pool itself is generic over a factory + ping function.

Run:  python3 app.py   (PORT env, default 8014)
"""
import collections
import json
import os
import sqlite3
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class PoolError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status
        self.message = message


class _Pooled:
    __slots__ = ("id", "conn", "created_at", "last_used_at", "uses")

    def __init__(self, conn_id, conn, now):
        self.id = conn_id
        self.conn = conn
        self.created_at = now
        self.last_used_at = now
        self.uses = 0


class Lease:
    """One checkout. ``conn`` is only valid while the lease is active."""

    def __init__(self, lease_id, pooled, client_id, now):
        self.id = lease_id
        self.pooled = pooled
        self.client_id = client_id
        self.acquired_at = now
        self.active = True

    @property
    def connection_id(self):
        return self.pooled.id

    @property
    def conn(self):
        if not self.active:
            raise PoolError(409, "lease is no longer active")
        return self.pooled.conn


class ConnectionPool:
    def __init__(self, factory, ping, max_size=5, acquire_timeout=5.0,
                 max_lifetime=1800.0, idle_timeout=300.0, clock=None):
        if max_size < 1:
            raise ValueError("max_size must be >= 1")
        self._factory = factory
        self._ping = ping
        self.max_size = max_size
        self.acquire_timeout = acquire_timeout
        self.max_lifetime = max_lifetime
        self.idle_timeout = idle_timeout
        self._clock = clock or time.monotonic
        self._cond = threading.Condition()
        self._idle = []                      # list[_Pooled], LIFO (warmest)
        self._leases = {}                    # lease_id -> Lease
        self._waiters = collections.deque()  # FIFO tickets
        self._total = 0                      # idle + leased connections
        self._next_conn_id = 1
        self._stats = {"acquired": 0, "timeouts": 0, "created": 0,
                       "discarded": 0, "reaped": 0, "waited": 0}

    # -- internal (condition lock held) -----------------------------------
    def _expired(self, pooled, now):
        return (now - pooled.created_at > self.max_lifetime
                or now - pooled.last_used_at > self.idle_timeout)

    def _discard(self, pooled):
        self._total -= 1
        self._stats["discarded"] += 1
        try:
            pooled.conn.close()
        except Exception:
            pass

    def _take_locked(self, now):
        """Return a healthy pooled connection, or None if at capacity.
        Caller must hold the condition lock and be allowed to proceed
        (no waiters, or head of the queue)."""
        while self._idle:
            pooled = self._idle.pop()
            if self._expired(pooled, now) or not self._ping(pooled.conn):
                self._discard(pooled)
                continue
            return pooled
        if self._total < self.max_size:
            conn = self._factory()
            pooled = _Pooled(self._next_conn_id, conn, now)
            self._next_conn_id += 1
            self._total += 1
            self._stats["created"] += 1
            return pooled
        return None

    def _checkout_locked(self, pooled, client_id, now):
        pooled.uses += 1
        pooled.last_used_at = now
        lease = Lease(uuid.uuid4().hex, pooled, client_id, now)
        self._leases[lease.id] = lease
        self._stats["acquired"] += 1
        return lease

    # -- API --------------------------------------------------------------
    def acquire(self, client_id="anonymous", timeout=None):
        """Block (fairly) until a connection is free or ``timeout``
        seconds pass. Raises PoolError(503) on timeout."""
        if timeout is None:
            timeout = self.acquire_timeout
        deadline = time.monotonic() + timeout
        ticket = object()
        with self._cond:
            # Fast path only when nobody is waiting: fairness first.
            if not self._waiters:
                pooled = self._take_locked(self._clock())
                if pooled is not None:
                    return self._checkout_locked(pooled, client_id,
                                                  self._clock())
            self._waiters.append(ticket)
            self._stats["waited"] += 1
            try:
                while True:
                    if self._waiters[0] is ticket:
                        pooled = self._take_locked(self._clock())
                        if pooled is not None:
                            self._waiters.popleft()
                            self._cond.notify_all()  # next head may proceed
                            return self._checkout_locked(
                                pooled, client_id, self._clock())
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        self._stats["timeouts"] += 1
                        raise PoolError(
                            503, f"no connection available within "
                                 f"{timeout}s (pool size {self.max_size})")
                    self._cond.wait(remaining)
            finally:
                if ticket in self._waiters:
                    self._waiters.remove(ticket)
                    self._cond.notify_all()

    def release(self, lease_id):
        with self._cond:
            lease = self._leases.pop(lease_id, None)
            if lease is None:
                raise PoolError(404, "unknown or already-released lease")
            lease.active = False
            pooled = lease.pooled
            now = self._clock()
            # Reset before reuse: never lend out someone else's
            # uncommitted transaction.
            try:
                pooled.conn.rollback()
                healthy = self._ping(pooled.conn)
            except Exception:
                healthy = False
            if not healthy or self._expired(pooled, now):
                self._discard(pooled)
            else:
                pooled.last_used_at = now
                self._idle.append(pooled)
            self._cond.notify_all()
            return {"released": lease_id, "connection_id": pooled.id}

    def reap_leaks(self, max_hold_seconds):
        """Force-reclaim leases held too long (borrower presumably
        crashed or forgot). Their connection is closed, not reused --
        its state is unknown -- and the lease is invalidated."""
        now = self._clock()
        reaped = []
        with self._cond:
            for lease_id, lease in list(self._leases.items()):
                if now - lease.acquired_at > max_hold_seconds:
                    del self._leases[lease_id]
                    lease.active = False
                    self._discard(lease.pooled)
                    self._stats["reaped"] += 1
                    reaped.append({"lease_id": lease_id,
                                   "client_id": lease.client_id,
                                   "held_seconds": round(now - lease.acquired_at, 3)})
            if reaped:
                self._cond.notify_all()
        return reaped

    def stats(self):
        now = self._clock()
        with self._cond:
            return {
                "max_size": self.max_size,
                "total": self._total,
                "idle": len(self._idle),
                "leased": len(self._leases),
                "waiting": len(self._waiters),
                "oldest_lease_seconds": round(
                    max((now - l.acquired_at for l in self._leases.values()),
                        default=0.0), 3),
                **self._stats,
            }


def sqlite_pool(db_path, max_size=5, **kwargs):
    """A pool of real SQLite connections to one database file, with a
    small demo table so /query has something honest to read."""
    def factory():
        conn = sqlite3.connect(db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def ping(conn):
        try:
            conn.execute("SELECT 1").fetchone()
            return True
        except Exception:
            return False

    pool = ConnectionPool(factory, ping, max_size=max_size, **kwargs)
    lease = pool.acquire("bootstrap")
    try:
        lease.conn.executescript(
            """CREATE TABLE IF NOT EXISTS demo_items (
                   id INTEGER PRIMARY KEY, name TEXT NOT NULL);
               INSERT OR IGNORE INTO demo_items VALUES
                   (1, 'alpha'), (2, 'beta'), (3, 'gamma');""")
        lease.conn.commit()
    finally:
        pool.release(lease.id)
    return pool


class PoolService:
    """HTTP-facing wrapper: manual leases + one-shot pooled queries."""

    def __init__(self, pool):
        self.pool = pool
        self._leases = {}  # lease_id -> Lease (for /query by lease)

    def acquire(self, client_id, timeout_ms=None):
        if not isinstance(client_id, str) or not client_id:
            raise PoolError(400, "client_id must be a non-empty string")
        timeout = None
        if timeout_ms is not None:
            if not isinstance(timeout_ms, (int, float)) \
                    or isinstance(timeout_ms, bool) \
                    or not 0 <= timeout_ms <= 30_000:
                raise PoolError(400, "timeout_ms must be a number in 0..30000")
            timeout = timeout_ms / 1000.0
        lease = self.pool.acquire(client_id, timeout=timeout)
        self._leases[lease.id] = lease
        return {"lease_id": lease.id, "connection_id": lease.connection_id,
                "client_id": client_id}

    def release(self, lease_id):
        self._leases.pop(lease_id, None)
        return self.pool.release(lease_id)

    def query(self, sql, lease_id=None):
        """Run one read-only SELECT, either on a held lease or on a
        connection borrowed just for this query."""
        if not isinstance(sql, str) or not sql.strip():
            raise PoolError(400, "sql must be a non-empty string")
        normalized = sql.strip().rstrip(";")
        if ";" in normalized or not normalized.lower().startswith("select"):
            raise PoolError(400, "only a single SELECT statement is allowed")
        if lease_id is not None:
            lease = self._leases.get(lease_id)
            if lease is None:
                raise PoolError(404, "unknown lease")
            return self._run(lease, normalized)
        lease = self.pool.acquire("query")
        try:
            return self._run(lease, normalized)
        finally:
            self.pool.release(lease.id)

    @staticmethod
    def _run(lease, sql):
        try:
            rows = lease.conn.execute(sql).fetchmany(100)
        except sqlite3.Error as e:
            raise PoolError(422, f"query failed: {e}")
        return {"connection_id": lease.connection_id,
                "rows": [dict(r) for r in rows]}


# -- HTTP layer ------------------------------------------------------------

def make_handler(service):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, status, body):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _body(self):
            length = int(self.headers.get("Content-Length") or 0)
            if length > 64 * 1024:
                raise PoolError(413, "request body too large")
            raw = self.rfile.read(length) if length else b"{}"
            try:
                body = json.loads(raw or b"{}")
            except json.JSONDecodeError:
                raise PoolError(400, "body must be valid JSON")
            if not isinstance(body, dict):
                raise PoolError(400, "body must be a JSON object")
            return body

        def do_GET(self):
            try:
                if self.path == "/health":
                    self._send(200, {"status": "ok"})
                elif self.path == "/pool/stats":
                    self._send(200, service.pool.stats())
                else:
                    self._send(404, {"error": "not found"})
            except PoolError as e:
                self._send(e.status, {"error": e.message})

        def do_POST(self):
            try:
                body = self._body()
                if self.path == "/pool/acquire":
                    self._send(201, service.acquire(body.get("client_id"),
                                                    body.get("timeout_ms")))
                elif self.path == "/pool/release":
                    self._send(200, service.release(body.get("lease_id")))
                elif self.path == "/pool/reap":
                    max_hold = body.get("max_hold_seconds", 60)
                    if not isinstance(max_hold, (int, float)) \
                            or isinstance(max_hold, bool) or max_hold < 0:
                        raise PoolError(400, "max_hold_seconds must be >= 0")
                    self._send(200, {"reaped": service.pool.reap_leaks(max_hold)})
                elif self.path == "/query":
                    self._send(200, service.query(body.get("sql"),
                                                  body.get("lease_id")))
                else:
                    self._send(404, {"error": "not found"})
            except PoolError as e:
                self._send(e.status, {"error": e.message})

    return Handler


def main():
    port = int(os.environ.get("PORT", "8014"))
    pool = sqlite_pool(os.environ.get("DB_PATH", "pool.db"),
                       max_size=int(os.environ.get("POOL_SIZE", "5")))
    server = ThreadingHTTPServer(("127.0.0.1", port),
                                 make_handler(PoolService(pool)))
    print(f"connection pooler listening on http://127.0.0.1:{port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
