# Rust SQLite vs Postgres Benchmark

Benchmark empiris: library database Rust terbaik untuk SQLite dan Postgres,
diukur dari driver mentah sampai beban HTTP nyata via Axum — plus resep
pengaturan SQLite tercepat anti-lockup.

Semua angka di bawah **diukur langsung** (bukan teori), di Mac aarch64,
Rust 1.100.1 release mode:
- SQLite via `rusqlite 0.43` (bundled), `sqlx 0.9.1`, `diesel 2.4.1`
- Postgres via `tokio-postgres 0.7`, `sqlx 0.9.1`, `diesel 2.4.1`
- Postgres lokal: Homebrew PostgreSQL 19 (pembanding awal: docker `postgres:16`)

## TL;DR

| Skenario | Pemenang |
|---|---|
| SQLite saja (CLI/desktop/embedded) | `rusqlite` |
| Schema-first, type-safe DSL | `diesel` (+ `diesel-async` di app async) |
| Async, SQL mentah, multi-DB | `sqlx` |
| Read-heavy via HTTP, single node | SQLite + WAL (~2x Postgres) |
| Write konkuren berat / multi-instance | Postgres |
| Setting SQLite tercepat | Lihat [Resep SQLite](#resep-sqlite-tercepat-anti-lockup) |

## 1. Driver mentah: SQLite (`src/main.rs`)

`:memory:`, 10.000 bulk insert + full scan + 2.000 point lookup, 1 koneksi:

| Library | Insert 10k | Full scan | 2000x point | Dep tree |
|---|---|---|---|---|
| `rusqlite 0.43` sync | ~2-7 ms | ~1-2 ms | ~1-4 ms | ~14 crates |
| `diesel 2.4` sync DSL | ~7 ms | ~1 ms | ~1 ms | ~32 crates |
| `sqlx 0.9.1` async | ~53-70 ms | ~8-9 ms | ~47-48 ms | ~150 crates |

```sh
cargo run --release --bin best-raw-sqlite
```

> `sqlx` 10-25x lebih lambat di SQLite: SQLite tidak punya async API
> native, jadi wrapper async hanya menambah overhead tanpa manfaat.

## 2. Driver mentah: Postgres (`src/bin/pg_bench.rs`)

Docker `postgres:16` vs lokal Homebrew `postgres:19`, 10.000 insert 1 transaksi
+ full scan + 2.000 point lookup, 1 koneksi:

| Library | Insert 10k (docker → lokal) | Point 2k (docker → lokal) |
|---|---|---|
| `tokio-postgres 0.7` raw | ~660-700 → **~345 ms** | ~300-315 → **~158 ms** |
| `sqlx 0.9` | ~577-622 → **~267 ms** | ~349-351 → **~149 ms** |
| `diesel 2.4` | ~636-646 → **~309 ms** | ~109-115 → **~49 ms** |

```sh
# butuh Postgres di 127.0.0.1:5432 (lihat "Menjalankan" di bawah)
cargo run --release --bin pg_bench
```

Pelajaran: **jangan benchmark Postgres dari dalam docker di Mac** kalau mau
angka jujur — networking VM memangkas ~2x. Diesel ~3x tercepat di point
lookup (deserialisasi lebih optimal).

## 3. Beban HTTP nyata via Axum (`src/bin/axum_sim.rs`)

1000 request, 100 konkuren, tiap request = 5x INSERT + COUNT dalam 1 transaksi:

| Pola | Total | p50 | p95 |
|---|---|---|---|
| B sqlite BENAR (pool=8 + WAL + `spawn_blocking`) | 45-147 ms | 1 ms | 5-26 ms |
| A sqlite NAIF (1 conn + `Mutex`, blocking inline) | 240-280 ms | 20-25 ms | 33-34 ms |
| C postgres (`sqlx` pool=8) | 341-414 ms | 29-37 ms | 55-63 ms |
| D sqlite CEROBOH (pool=8, tanpa WAL) | 466-471 ms | 20-22 ms | 22-27 ms |

```sh
cargo run --release --bin axum_sim
```

Kenapa bench mentah menipu: bench mentah = skenario terbaik SQLite
(`:memory:`, tanpa fsync, tanpa konkurensi). Beban HTTP = kebalikannya
(ratusan transaksi kecil konkuren ke **file**). Tiga dosa pola A:
`Arc<Mutex<Connection>>` (semua request antre serial), query blocking di
handler async (worker Tokio ikut macet), dan setting default (tanpa WAL).

## 4. Read murni vs Write murni (`src/bin/axum_rw.rs`)

Seed 20.000 row, 100 konkuren. READ = point SELECT by id (3000 req),
WRITE = 1 INSERT/request (1000 req):

| | sqlite (WAL+pool) | postgres lokal |
|---|---|---|
| READ | ~65-68rb rps, p50 1 ms | ~30rb rps, p50 2 ms |
| WRITE | ~16-24rb rps, p50 1-2 ms | ~25,6rb rps, p50 3 ms |

```sh
cargo run --release --bin axum_rw
```

**Read → SQLite menang ~2x** (in-process, tanpa TCP, reader tak diblokir
writer di WAL mode). **Write → seri, Postgres sedikit lebih unggul dan lebih
stabil** (39 ms di semua run vs 42→64 ms). Makin besar transaksi dan
konkurensinya, Postgres makin menjauh karena write lock tunggal SQLite.

## 5. Adu PRAGMA SQLite (`src/bin/sqlite_tune.rs`)

8 thread × 500 autocommit INSERT ke file:

| Profil | Hasil | vs Default |
|---|---|---|
| A default (DELETE + FULL) | ~875-1113 ms (~4rb writes/s) | 1x |
| B +WAL | ~175-534 ms | ~3-5x |
| C +WAL +`synchronous=NORMAL` | ~105-112 ms (~36-38rb/s) | ~9x |
| **D full-tuned** | **~72-103 ms (~39-56rb/s)** | **~12x** |
| E D +`synchronous=OFF` | ~105-128 ms (tidak lebih cepat!) | — |

```sh
cargo run --release --bin sqlite_tune
```

Bonus: batching 50 row/transaksi mempercepat **6,5x** (875→135 ms) bahkan di
setting default — faktor terbesar, lebih besar dari semua PRAGMA digabung.

## Resep SQLite tercepat anti-lockup

```sql
PRAGMA journal_mode = WAL;        -- wajib: reader tak diblokir writer
PRAGMA synchronous = NORMAL;      -- fsync hanya di checkpoint, aman di WAL
PRAGMA busy_timeout = 5000;       -- antre maks 5 dtk, bukan error/lockup
PRAGMA cache_size = -64000;       -- cache 64 MB (negatif = KB)
PRAGMA temp_store = MEMORY;       -- sort/join sementara di RAM
PRAGMA mmap_size = 268435456;     -- baca via mmap 256 MB
PRAGMA foreign_keys = ON;         -- SQLite default-nya OFF!
```

```rust
let manager = SqliteConnectionManager::file(path).with_init(|c| {
    c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
        PRAGMA busy_timeout=5000; PRAGMA cache_size=-64000;
        PRAGMA temp_store=MEMORY; PRAGMA mmap_size=268435456;
        PRAGMA foreign_keys=ON;")
});
```

Aturan anti-lockup:
1. **Transaksi pendek + batching** — 1 INSERT = 1 fsync, ini faktor 6-10x.
2. **Jangan pernah `locking_mode=EXCLUSIVE` bareng pool** — terukur bikin
   8 koneksi macet total (tiap insert antre 5 detik busy_timeout).
3. **`synchronous=OFF` tidak usah** — terukur tidak lebih cepat dari NORMAL
   di SSD modern, tapi data bisa hilang saat crash.
4. **Write berat → satu writer** — satu task writer + `mpsc::channel`
   mengalahkan pool, karena writer SQLite memang serial.
5. Pool secukupnya (~CPU), semua akses via `spawn_blocking`, dan
   `PRAGMA wal_checkpoint(TRUNCATE)` berkala kalau file `-wal` membengkak.

Temuan bonus: `rusqlite` diam-diam menyetel `busy_timeout=5000` bawaan
(`inner_connection.rs:90`), jadi tanpa WAL kamu tidak akan melihat
`database is locked` — kegagalannya muncul sebagai **latensi ambruk**.

## Menjalankan

```sh
# 1. Rust toolchain (edition 2021)
# 2. Postgres lokal untuk pg_bench / axum_* (atau ubah PG_URL ke docker):
#    brew install postgresql@19 && brew services start postgresql@19
cargo run --release --bin best-raw-sqlite  # driver SQLite
cargo run --release --bin pg_bench         # driver Postgres
cargo run --release --bin axum_sim         # HTTP Axum mixed workload
cargo run --release --bin axum_rw          # HTTP Axum read vs write
cargo run --release --bin sqlite_tune      # adu PRAGMA
```

## Struktur

```
src/main.rs          # benchmark driver SQLite: rusqlite vs sqlx vs diesel
src/bin/pg_bench.rs  # benchmark driver Postgres: tokio-postgres vs sqlx vs diesel
src/bin/axum_sim.rs  # server Axum asli: 4 pola akses (naif/benar/ceroboh/pg) + loader
src/bin/axum_rw.rs   # server Axum asli: read murni vs write murni (sqlite vs pg)
src/bin/sqlite_tune.rs # adu 5 profil PRAGMA + efek batching
```

## Caveat

- Diukur di satu mesin (Mac aarch64, SSD APFS). Rasio antar-library
  transferable, angka absolut tidak.
- Bench Postgres single-connection untuk apple-to-apple; app nyata pakai
  pool + konkurensi (di situlah async menang).
- `sqlx` butuh DB saat compile hanya untuk macro `query!`; bench ini pakai
  API runtime agar adil.
