# Connection Pooler

A bounded database connection pool with fair FIFO queueing, acquire
timeouts, health checks, lifetime recycling and leak reaping — the
component that stops an app with 500 request threads from opening 500
database connections.

Python 3 standard library only. The pooled resource is a real SQLite
connection; the pool core is generic over a factory + ping function.
No dependencies.

## The lesson

A database connection is expensive (TCP, TLS, authentication, session
state) and databases cap how many they accept. Pooling solves both,
but the interesting parts are the policies:

- **A hard bound is backpressure.** At most `max_size` borrowers run
  queries at once, however many threads the app spawns. Excess work
  waits in *your* queue — visible and measurable — instead of
  overwhelming the database.
- **Fair queueing.** Waiters are served strictly FIFO; a new arrival
  never jumps ahead of someone already waiting, even if a connection
  happens to be free at that instant. No starvation.
- **Fail fast.** A waiter that can't get a connection within its
  timeout gets a `503` instead of adding unbounded queueing latency to
  a request that is probably already doomed.
- **Health checks + recycling.** Connections are pinged on checkout;
  broken ones are discarded and replaced. Connections older than
  `max_lifetime` or idle too long are retired, so the pool survives
  database restarts and load-balancer idle timeouts instead of handing
  out corpses.
- **Reset on return.** Uncommitted transactions are rolled back before
  a connection is lent again — one borrower's leftovers never leak
  into the next borrower's work.
- **Leak detection.** Leases held past a threshold can be reaped: the
  connection is closed (its state is unknown), the lease invalidated,
  and the slot returned to the pool.

## Architecture

```
request threads ──acquire──▶ ┌──────────────────────────────┐
   (unbounded)               │ FIFO waiter queue (fair)     │
                             │ idle connections (warm, LIFO)│──▶ SQLite
                             │ leases (who holds what)      │    (max_size
                             │ ping / lifetime / idle checks│     connections)
                             └──────────────────────────────┘
release ──▶ rollback reset ──▶ back to idle (or discard if broken/old)
```

## API

| Method | Path | Body | Notes |
|---|---|---|---|
| GET | `/health` | — | `{"status":"ok"}` |
| POST | `/pool/acquire` | `client_id`, optional `timeout_ms` | 201 + `lease_id`; 503 if the pool stays exhausted past the timeout |
| POST | `/pool/release` | `lease_id` | rolls back and returns the connection; 404 on double/unknown release |
| POST | `/query` | `sql`, optional `lease_id` | one read-only `SELECT` (max 100 rows), on your lease or a just-borrowed connection |
| POST | `/pool/reap` | optional `max_hold_seconds` | force-reclaim leaked leases |
| GET | `/pool/stats` | — | size / idle / leased / waiting, timeouts, discards, reaps, oldest lease age |

```bash
python3 app.py &                                   # PORT=8014, POOL_SIZE=5

curl -s -X POST localhost:8014/query -H 'Content-Type: application/json' \
  -d '{"sql": "SELECT * FROM demo_items ORDER BY id"}'

LEASE=$(curl -s -X POST localhost:8014/pool/acquire \
  -H 'Content-Type: application/json' -d '{"client_id": "alice"}' \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["lease_id"])')

curl -s -X POST localhost:8014/query -H 'Content-Type: application/json' \
  -d "{\"sql\": \"SELECT COUNT(*) AS n FROM demo_items\", \"lease_id\": \"$LEASE\"}"

curl -s -X POST localhost:8014/pool/release -H 'Content-Type: application/json' \
  -d "{\"lease_id\": \"$LEASE\"}"
curl -s localhost:8014/pool/stats
```

## Run / test

```bash
python3 app.py            # PORT, DB_PATH, POOL_SIZE env vars optional
python3 -m unittest -v    # 11 tests
```

Tests cover connection reuse with rollback reset, the bound enforced
via acquire timeout, strict FIFO service order, 30 threads never
exceeding 3 concurrent holders (and never opening a 4th connection),
broken-connection replacement, max-lifetime recycling, double-release
rejection, leak reaping, uncommitted work not leaking between
borrowers on real SQLite connections, SELECT-only validation, and the
HTTP flow including a `503` when the pool is exhausted.

## Scaling this to production (honest notes)

Single process, SQLite connections; no PgBouncer/PostgreSQL is used.
The policies above are the same ones production poolers implement:

- **Where the pool lives**: in-process pools (HikariCP, SQLAlchemy)
  bound one app instance; external poolers (PgBouncer, RDS Proxy)
  bound the *fleet* — essential when many app instances each hold a
  pool against one database with a connection cap.
- **Transaction vs session pooling**: PgBouncer's transaction mode
  lends a server connection only for one transaction, multiplexing far
  more clients — at the cost of session features (prepared statements,
  `SET`, advisory locks), the same reset-on-return problem handled
  here, made stricter.
- **Sizing**: a small pool usually beats a large one (throughput peaks
  near the database's core count, then context-switching dominates);
  the acquire-timeout and queue-wait stats here are how you tune it.
- **Fairness vs throughput**: strict FIFO can head-of-line block;
  some poolers relax it. Here fairness is the point — it is what keeps
  tail latency predictable under contention.
