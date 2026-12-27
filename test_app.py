import json
import sqlite3
import threading
import time
import unittest
import urllib.request
from http.server import ThreadingHTTPServer

from app import (ConnectionPool, PoolError, PoolService, make_handler,
                 sqlite_pool)


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


class FakeConn:
    def __init__(self):
        self.alive = True
        self.closed = False
        self.rollbacks = 0

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


def fake_pool(max_size=2, clock=None, **kw):
    made = []

    def factory():
        conn = FakeConn()
        made.append(conn)
        return conn

    pool = ConnectionPool(factory, lambda c: c.alive, max_size=max_size,
                          clock=clock, **kw)
    return pool, made


class PoolTest(unittest.TestCase):
    def test_reuses_released_connection(self):
        pool, made = fake_pool()
        first = pool.acquire("a")
        pool.release(first.id)
        second = pool.acquire("b")
        self.assertEqual(first.connection_id, second.connection_id)
        self.assertEqual(len(made), 1)          # no new connection opened
        self.assertEqual(made[0].rollbacks, 1)  # reset on return
        pool.release(second.id)

    def test_bound_is_enforced_with_timeout(self):
        pool, _ = fake_pool(max_size=1)
        held = pool.acquire("a")
        started = time.monotonic()
        with self.assertRaises(PoolError) as ctx:
            pool.acquire("b", timeout=0.2)
        self.assertEqual(ctx.exception.status, 503)
        self.assertGreaterEqual(time.monotonic() - started, 0.2)
        self.assertEqual(pool.stats()["timeouts"], 1)
        pool.release(held.id)
        pool.release(pool.acquire("b", timeout=0.2).id)  # works after free

    def test_waiters_are_served_fifo(self):
        pool, _ = fake_pool(max_size=1)
        held = pool.acquire("holder")
        order = []

        def waiter(name):
            lease = pool.acquire(name, timeout=5)
            order.append(name)
            time.sleep(0.02)
            pool.release(lease.id)

        threads = []
        for name in ("w1", "w2", "w3"):
            t = threading.Thread(target=waiter, args=(name,))
            t.start()
            threads.append(t)
            time.sleep(0.05)  # deterministic queueing order
        pool.release(held.id)
        for t in threads:
            t.join()
        self.assertEqual(order, ["w1", "w2", "w3"])

    def test_never_more_than_max_size_concurrent(self):
        pool, made = fake_pool(max_size=3)
        current = peak = 0
        lock = threading.Lock()

        def worker():
            nonlocal current, peak
            lease = pool.acquire("w", timeout=10)
            with lock:
                current += 1
                peak = max(peak, current)
            time.sleep(0.01)
            with lock:
                current -= 1
            pool.release(lease.id)

        threads = [threading.Thread(target=worker) for _ in range(30)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertLessEqual(peak, 3)
        self.assertLessEqual(len(made), 3)  # connections were reused
        self.assertEqual(pool.stats()["leased"], 0)

    def test_broken_connection_is_discarded_and_replaced(self):
        pool, made = fake_pool(max_size=1)
        lease = pool.acquire("a")
        made[0].alive = False  # database dropped it while leased
        pool.release(lease.id)
        self.assertTrue(made[0].closed)
        replacement = pool.acquire("b")
        self.assertNotEqual(replacement.connection_id, lease.connection_id)
        self.assertEqual(pool.stats()["discarded"], 1)
        pool.release(replacement.id)

    def test_max_lifetime_recycles_connection(self):
        clock = FakeClock()
        pool, made = fake_pool(max_size=1, clock=clock, max_lifetime=100)
        lease = pool.acquire("a")
        pool.release(lease.id)
        clock.t += 101  # connection is now too old to lend again
        fresh = pool.acquire("b")
        self.assertNotEqual(fresh.connection_id, lease.connection_id)
        self.assertTrue(made[0].closed)
        pool.release(fresh.id)

    def test_double_release_and_unknown_lease_rejected(self):
        pool, _ = fake_pool()
        lease = pool.acquire("a")
        pool.release(lease.id)
        with self.assertRaises(PoolError):
            pool.release(lease.id)
        with self.assertRaises(PoolError):
            pool.release("nope")
        with self.assertRaises(PoolError):  # conn unusable after release
            _ = lease.conn

    def test_leak_reaper_reclaims_and_invalidates(self):
        clock = FakeClock()
        pool, made = fake_pool(max_size=1, clock=clock)
        leaked = pool.acquire("forgetful")
        clock.t += 120
        reaped = pool.reap_leaks(max_hold_seconds=60)
        self.assertEqual([r["client_id"] for r in reaped], ["forgetful"])
        self.assertTrue(made[0].closed)  # unknown state: closed, not reused
        with self.assertRaises(PoolError):
            _ = leaked.conn
        pool.release(pool.acquire("next", timeout=0.5).id)  # slot recovered
        self.assertEqual(pool.stats()["reaped"], 1)


class SqlitePoolTest(unittest.TestCase):
    def test_uncommitted_work_rolled_back_on_return(self):
        pool = sqlite_pool(":memory:", max_size=1)
        lease = pool.acquire("writer")
        lease.conn.execute("INSERT INTO demo_items VALUES (99, 'ghost')")
        pool.release(lease.id)  # never committed
        lease = pool.acquire("reader")
        rows = lease.conn.execute(
            "SELECT name FROM demo_items WHERE id=99").fetchall()
        self.assertEqual(rows, [])
        pool.release(lease.id)

    def test_service_query_validation(self):
        service = PoolService(sqlite_pool(":memory:", max_size=2))
        result = service.query("SELECT name FROM demo_items ORDER BY id")
        self.assertEqual([r["name"] for r in result["rows"]],
                         ["alpha", "beta", "gamma"])
        for bad in ("DELETE FROM demo_items", "SELECT 1; SELECT 2", "", None):
            with self.assertRaises(PoolError):
                service.query(bad)


class HttpTest(unittest.TestCase):
    def test_http_flow(self):
        service = PoolService(sqlite_pool(":memory:", max_size=1))
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(service))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            def call(method, path, body=None):
                req = urllib.request.Request(
                    base + path, method=method,
                    data=json.dumps(body).encode() if body is not None else None,
                    headers={"Content-Type": "application/json"})
                try:
                    with urllib.request.urlopen(req) as resp:
                        return resp.status, json.loads(resp.read())
                except urllib.error.HTTPError as e:
                    return e.code, json.loads(e.read())

            self.assertEqual(call("GET", "/health")[1], {"status": "ok"})
            status, lease = call("POST", "/pool/acquire",
                                 {"client_id": "alice", "timeout_ms": 100})
            self.assertEqual(status, 201)
            # Pool of 1 is exhausted: next acquirer times out with 503.
            status, _ = call("POST", "/pool/acquire",
                             {"client_id": "bob", "timeout_ms": 100})
            self.assertEqual(status, 503)
            status, rows = call("POST", "/query",
                                {"sql": "SELECT COUNT(*) AS n FROM demo_items",
                                 "lease_id": lease["lease_id"]})
            self.assertEqual(rows["rows"], [{"n": 3}])
            self.assertEqual(call("POST", "/pool/release",
                                  {"lease_id": lease["lease_id"]})[0], 200)
            _, stats = call("GET", "/pool/stats")
            self.assertEqual((stats["leased"], stats["timeouts"]), (0, 1))
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()
