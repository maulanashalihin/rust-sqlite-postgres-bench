# Rust Database Benchmark: SQLite vs Postgres

One simple question:

> For a Rust app, when is SQLite enough, when do you need Postgres, and which library is fastest?

Every number below is **measured**, not quoted from docs.

**Test machine:** Mac aarch64, SSD APFS, Rust release mode.
- SQLite via `rusqlite 0.43`, `sqlx 0.9.1`, `diesel 2.4.1`
- Postgres via `tokio-postgres 0.7`, `sqlx 0.9.1`, `diesel 2.4.1`, local PostgreSQL 19

---

## How to read the numbers

- **rps** = requests per second. Higher is better.
- **p50** = median latency. What a typical request feels like.
- **p95** = 95th percentile. What the slow tail looks like.
- **max** = the single slowest request. Spikes here mean lock contention or queueing.
- **pool=8** = 8 ready database connections shared across requests.
- **WAL** = SQLite mode where readers don't block writers.
- **single-writer** = one dedicated thread owns all writes. Handlers queue work through a channel instead of touching the DB.

---

## The 30-second version

| If you are building... | Use this |
|---|---|
| CLI, desktop, embedded | `rusqlite` (fastest, smallest) |
| Type-safe query builder | `diesel` |
| Async + raw SQL + multiple databases | `sqlx` |
| Read-heavy web app, single server | SQLite + WAL (~2x Postgres) |
| Write-heavy web app, single server | SQLite hybrid: reads via pool, writes via 1 writer (~2.5-3x a normal pool) |
| Very heavy writes, multiple servers | Postgres |
| Fastest SQLite settings | See [SQLite recipe](#sqlite-recipe-that-doesnt-lock-up) |

---

## 1. SQLite drivers: which library is fastest?

Ideal conditions: `:memory:`, one connection.

Workload: 10,000 inserts + one full scan + 2,000 point lookups.

```sh
cargo run --release --bin best-raw-sqlite
```

| Library | Insert 10k | Full scan | 2,000 point reads | Dependencies |
|---|---|---|---|---|
| `rusqlite` | ~2-7 ms | ~1-2 ms | ~1-4 ms | ~14 |
| `diesel` | ~7 ms | ~1 ms | ~1 ms | ~32 |
| `sqlx` | ~53-70 ms | ~8-9 ms | ~47-48 ms | ~150 |

Takeaway: `sqlx` is 10-25x slower on SQLite. Expected — SQLite has no native
async API, so the async wrapper only adds overhead.

---

## 2. Postgres drivers: which library is fastest?

Single connection, fair apple-to-apple comparison.

Workload: 10,000 inserts in one transaction + full scan + 2,000 point lookups.

```sh
cargo run --release --bin pg_bench
```

| Library | Insert 10k | 2,000 point reads |
|---|---|---|
| `tokio-postgres` | ~345 ms | ~158 ms |
| `sqlx` | ~267 ms | ~149 ms |
| `diesel` | ~309 ms | ~49 ms |

Takeaway:
- `diesel` is ~3x fastest on point reads.
- Don't benchmark Postgres through Docker on a Mac — VM networking makes it
  ~2x slower than local Postgres.

---

## 3. Real HTTP load: right way vs wrong way

Workload: 1,000 requests, 100 concurrent. Each request = 5x INSERT + 1x COUNT in one transaction.

```sh
cargo run --release --bin axum_sim
```

| Pattern | Total | p50 | p95 |
|---|---|---|---|
| SQLite done right (pool=8 + WAL + `spawn_blocking`) | 45-147 ms | 1 ms | 5-26 ms |
| SQLite naive (1 connection + `Mutex`, blocking in handler) | 240-280 ms | 20-25 ms | 33-34 ms |
| Postgres done right (`sqlx` pool=8) | 341-414 ms | 29-37 ms | 55-63 ms |
| SQLite careless (pool=8 but no WAL) | 466-471 ms | 20-22 ms | 22-27 ms |

Three classic mistakes that kill performance:
1. Funneling every request through one `Mutex`.
2. Running blocking queries directly in an async handler (stalls the Tokio worker).
3. Forgetting WAL mode.

---

## 4. Pure reads vs pure writes

Workload: 20,000 seeded rows, 100 concurrent. Reads = 3,000 point SELECTs.
Writes = 1,000 single INSERTs.

```sh
cargo run --release --bin axum_rw
```

| | SQLite (WAL + pool) | Local Postgres |
|---|---|---|
| Reads | ~65-68k rps, p50 1 ms | ~30k rps, p50 2 ms |
| Writes | ~16-24k rps, p50 1-2 ms | ~25.6k rps, p50 3 ms |

Takeaway:
- **Reads: SQLite wins ~2x.** No TCP hop, and WAL readers aren't blocked by writers.
- **Writes: this is where SQLite loses.** Postgres does ~25.6k rps and stays
  flat, SQLite pool manages ~16-24k rps and wobbles (42→64 ms). Root cause:
  SQLite allows exactly one writer at a time, so a pool of 8 is really
  1 writer + 7 connections fighting over one lock.

> This is the only section where SQLite loses badly.
> Section 6 is the fix — and it flips the result completely.

---

## 5. Which SQLite setting matters most?

Workload: 8 threads x 500 autocommit INSERTs to a file.

```sh
cargo run --release --bin sqlite_tune
```

| Setting | Result | vs default |
|---|---|---|
| Default | ~875-1113 ms (~4k writes/sec) | 1x |
| + WAL | ~175-534 ms | ~3-5x |
| + WAL + `synchronous=NORMAL` | ~105-112 ms (~36-38k/sec) | ~9x |
| Full-tuned (WAL + NORMAL + 64MB cache + MEMORY temp + 256MB mmap) | ~72-103 ms (~39-56k/sec) | ~12x |
| Full-tuned + `synchronous=OFF` | ~105-128 ms (no faster!) | — |

Bonus finding: batching 50 rows per transaction is **6.5x** faster
(875 ms down to 135 ms) even on default settings. Batching alone matters more
than all PRAGMAs combined.

But no PRAGMA can beat the serial-writer law — 8 writers still fight over one
lock. That's an architecture problem, not a settings problem. The fix is in
Section 6.

---

## SQLite recipe that doesn't lock up

Safe, fast starting point. Copy-paste:

```sql
PRAGMA journal_mode = WAL;        -- readers don't block writers
PRAGMA synchronous = NORMAL;      -- safe under WAL, much faster
PRAGMA busy_timeout = 5000;       -- wait up to 5s instead of erroring
PRAGMA cache_size = -64000;       -- 64 MB cache
PRAGMA temp_store = MEMORY;       -- temp sorts/joins in RAM
PRAGMA mmap_size = 268435456;     -- reads via 256 MB mmap
PRAGMA foreign_keys = ON;         -- SQLite defaults to OFF!
```

```rust
let manager = SqliteConnectionManager::file(path).with_init(|c| {
    c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
        PRAGMA busy_timeout=5000; PRAGMA cache_size=-64000;
        PRAGMA temp_store=MEMORY; PRAGMA mmap_size=268435456;
        PRAGMA foreign_keys=ON;")
});
```

Five simple rules:
1. **Short transactions + batching.** One INSERT = one disk write. This alone is 6-10x.
2. **Never combine `locking_mode=EXCLUSIVE` with a pool.** Measured: 8 connections deadlock against each other.
3. **Skip `synchronous=OFF`.** Measured no faster than NORMAL on modern SSDs, but you can lose data on crash.
4. **Heavy writes go through 1 writer** (Sections 6-7). Measured ~2.5-3x a pool.
5. **Right-size the pool, run all blocking calls via `spawn_blocking`.** Run `wal_checkpoint(TRUNCATE)` periodically if the `-wal` file grows.

Note: `rusqlite` quietly sets `busy_timeout=5000` by default. So without WAL
you won't see `database is locked` errors — you'll just see latency collapse.

---

## 6. The fix: one writer flips the write benchmark

Recap from Section 4: SQLite pool lost at ~16-24k rps against Postgres at
~25.6k rps. Same workload, only the write path changes:

```
before (loses): handler -> pool of 8 -> fight over 1 lock -> busy_timeout retries
after (wins):   handler -> queue (mpsc) -> 1 writer -> SQLite
                (handlers never touch the DB, they await a oneshot reply)
```

Why this is the standout result: a pool of 8 connections can never write in
parallel — SQLite writers are serial by design. One writer removes lock
contention entirely: clean FIFO, no retries, plus a reused prepared statement.
It doesn't make the disk faster; it lets SQLite hit the disk's serial limit
with zero queueing waste.

Workload: 1,000 requests, 100 concurrent, one INSERT per request, plus a round of 5x INSERTs per request.

```sh
cargo run --release --bin axum_write_cmp
```

| Pattern | 1 INSERT/req | 5x INSERT/req |
|---|---|---|
| SQLite single-writer | ~52-58k rps, max 2-5 ms | ~34-55k rps, max 2-15 ms |
| SQLite pool=8 | ~14-21k rps, max 43-68 ms | ~15-23k rps, max 43-62 ms |
| Postgres pool=8 | ~18-21k rps, max 12-13 ms | ~9-11k rps, max 11-13 ms |

Total comeback: from **losing** (16-24k vs 25.6k) to **winning by ~2.5-3x over
the pool and ~2.5-5x over Postgres** on small single-node writes. The latency
spike disappears (43-68 ms down to 2-5 ms). The ceiling is still one disk
(~50k/sec). Beyond that, or across servers, Postgres still wins.

---

## 7. The final form: hybrid for mixed traffic

Combine both wins — reads from Section 4, writes from Section 6 — in one
realistic web pattern: reads and writes running together.

Hybrid = **reads via pool=8, writes via 1 writer**, same DB file. This works
because WAL readers aren't blocked by the single writer.

Workload: 4,000 mixed requests (3,000 reads + 1,000 writes), 100 concurrent, 20k seeded rows.

```sh
cargo run --release --bin axum_mixed_cmp
```

| Pattern | Total | Read p95/max | Write p95/max |
|---|---|---|---|
| SQLite hybrid (pool reads, single writer) | ~97-108k rps | 1 ms / 2-3 ms | 1 ms / 2 ms |
| SQLite all-pool | ~39-44k rps | 5-6 ms / 10-12 ms | 6-7 ms / 62-67 ms |
| Postgres pool=8 | ~29k rps | 3-5 ms / 12 ms | 3-5 ms / 11-12 ms |

Hybrid is **~2.5x a plain pool and ~3.5x Postgres** on one node. Worst-case
write latency drops from 62-67 ms to 2 ms, and reads get faster too because
they're no longer stuck behind write contention.

---

## Running it

```sh
# Local Postgres on 127.0.0.1:5432 (or point PG_URL at Docker):
# brew install postgresql@19 && brew services start postgresql@19

cargo run --release --bin best-raw-sqlite  # 1. SQLite drivers
cargo run --release --bin pg_bench         # 2. Postgres drivers
cargo run --release --bin axum_sim         # 3. HTTP: right vs wrong patterns
cargo run --release --bin axum_rw          # 4. HTTP: pure reads vs pure writes
cargo run --release --bin sqlite_tune      # 5. PRAGMA shootout
cargo run --release --bin axum_write_cmp   # 6. writes: pool vs 1 writer vs pg
cargo run --release --bin axum_mixed_cmp   # 7. mixed: hybrid vs pool vs pg
```

## Repo layout

```
src/main.rs               # 1. SQLite drivers: rusqlite vs sqlx vs diesel
src/bin/pg_bench.rs       # 2. Postgres drivers: tokio-postgres vs sqlx vs diesel
src/bin/axum_sim.rs       # 3. HTTP: 4 access patterns + load tester
src/bin/axum_rw.rs        # 4. HTTP: pure reads vs pure writes
src/bin/sqlite_tune.rs    # 5. 5 PRAGMA profiles + batching effect
src/bin/axum_write_cmp.rs # 6. writes: pool vs single-writer vs postgres
src/bin/axum_mixed_cmp.rs # 7. mixed: hybrid vs pool vs postgres
```

## Limitations

- Measured on one machine (Mac aarch64, SSD APFS). Ratios between patterns
  transfer; absolute numbers won't.
- The single-connection Postgres bench is only for fairness. Real apps use a
  pool with concurrency (where async shines).
- `sqlx` needs a DB at compile time only for the `query!` macro. This bench
  uses the runtime API to keep it fair.
