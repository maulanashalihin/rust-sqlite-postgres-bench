# Benchmark Rust: SQLite vs Postgres

Repo ini menjawab satu pertanyaan sederhana:

> Untuk aplikasi Rust, kapan pakai SQLite, kapan harus Postgres, dan library apa yang paling cepat?

Semua angka **hasil ukur langsung**, bukan teori. Bukan klaim dokumentasi.

**Mesin ukur:** Mac aarch64, SSD APFS, Rust release mode.
- SQLite: `rusqlite 0.43`, `sqlx 0.9.1`, `diesel 2.4.1`
- Postgres: `tokio-postgres 0.7`, `sqlx 0.9.1`, `diesel 2.4.1`, PostgreSQL 19 lokal

---

## Cara baca angka di repo ini

- **rps** = request per detik. Makin besar makin bagus.
- **p50** = separuh request selesai dalam waktu ini. Gambaran kecepatan umum.
- **p95** = 95% request selesai dalam waktu ini. Gambaran ekor lambat.
- **max** = request paling lambat. Kalau ini melonjak, artinya ada antrean/lock.
- **pool=8** = 8 koneksi database siap pakai, dipakai bergantian.
- **WAL** = mode SQLite supaya yang baca tidak diblokir oleh yang nulis.
- **single-writer** = hanya 1 thread yang boleh nulis ke SQLite, request lain antre lewat channel.

---

## Kesimpulan 30 detik

| Kalau aplikasimu... | Pakai ini |
|---|---|
| Program kecil, CLI, desktop, embedded | `rusqlite` (paling cepat, paling ringan) |
| Butuh type-safe query builder | `diesel` |
| Butuh async + SQL mentah + gonta-ganti DB | `sqlx` |
| Web read-heavy, 1 server saja | SQLite + WAL (sekitar 2x Postgres) |
| Web write-heavy, 1 server saja | SQLite hybrid: baca via pool, tulis via 1 writer (sekitar 2,5-3x pool biasa) |
| Write sangat berat, multi-server | Postgres |
| Mau setting SQLite tercepat | Lihat [Resep SQLite](#resep-sqlite-anti-lockup) |

---

## 1. Driver SQLite: siapa paling cepat?

Tujuan: bandingkan library dalam kondisi ideal (`:memory:`, 1 koneksi).

Tes: 10.000 insert + 1x baca semua + 2.000x baca satuan.

```sh
cargo run --release --bin best-raw-sqlite
```

| Library | Insert 10k | Baca semua | 2.000x baca | Jumlah dependency |
|---|---|---|---|---|
| `rusqlite` | ~2-7 ms | ~1-2 ms | ~1-4 ms | ~14 |
| `diesel` | ~7 ms | ~1 ms | ~1 ms | ~32 |
| `sqlx` | ~53-70 ms | ~8-9 ms | ~47-48 ms | ~150 |

Artinya: `sqlx` 10-25x lebih lambat untuk SQLite. Wajar — SQLite aslinya
sync, jadi bungkus async cuma nambah overhead tanpa manfaat.

---

## 2. Driver Postgres: siapa paling cepat?

Tujuan: bandingkan library untuk Postgres, 1 koneksi.

Tes: 10.000 insert dalam 1 transaksi + baca semua + 2.000x baca satuan.

```sh
cargo run --release --bin pg_bench
```

| Library | Insert 10k | 2.000x baca |
|---|---|---|
| `tokio-postgres` | ~345 ms | ~158 ms |
| `sqlx` | ~267 ms | ~149 ms |
| `diesel` | ~309 ms | ~49 ms |

Artinya:
- `diesel` sekitar 3x tercepat untuk baca satuan.
- Jangan benchmark Postgres lewat Docker di Mac — network VM bikin hasil
  sekitar 2x lebih lambat dari Postgres lokal.

---

## 3. Simulasi HTTP nyata: pola benar vs pola salah

Tujuan: buktikan setting salah bisa bikin SQLite lambat, padahal solusinya mudah.

Tes: 1.000 request, 100 barengan. Tiap request = 5x INSERT + 1x COUNT dalam 1 transaksi.

```sh
cargo run --release --bin axum_sim
```

| Pola | Total waktu | p50 | p95 |
|---|---|---|---|
| SQLite benar (pool=8 + WAL + `spawn_blocking`) | 45-147 ms | 1 ms | 5-26 ms |
| SQLite naif (1 koneksi + `Mutex`, blocking di handler) | 240-280 ms | 20-25 ms | 33-34 ms |
| Postgres benar (`sqlx` pool=8) | 341-414 ms | 29-37 ms | 55-63 ms |
| SQLite ceroboh (pool=8 tapi tanpa WAL) | 466-471 ms | 20-22 ms | 22-27 ms |

Artinya: 3 kesalahan umum yang bikin lambat:
1. Semua request dipaksa antre lewat 1 `Mutex`.
2. Query blocking dijalankan langsung di handler async (worker Tokio ikut macet).
3. Lupa nyalakan WAL.

---

## 4. Read murni vs write murni

Tujuan: tahu batas masing-masing DB saat hanya baca atau hanya tulis.

Tes: seed 20.000 baris, 100 barengan. Read = 3.000x SELECT by id.
Write = 1.000x INSERT satuan.

```sh
cargo run --release --bin axum_rw
```

| | SQLite (WAL + pool) | Postgres lokal |
|---|---|---|
| Read | ~65-68rb rps, p50 1 ms | ~30rb rps, p50 2 ms |
| Write | ~16-24rb rps, p50 1-2 ms | ~25,6rb rps, p50 3 ms |

Artinya:
- **Read: SQLite menang sekitar 2x.** Tanpa TCP, dan pembaca tidak diblokir penulis dalam mode WAL.
- **Write: di sini SQLite kalah.** Postgres ~25,6rb rps dan stabil,
  SQLite pool cuma ~16-24rb rps dan goyang (42→64 ms). Penyebabnya satu:
  SQLite hanya bisa 1 penulis dalam satu waktu, jadi pool isi 8 isinya
  1 nulis + 7 antre berebut kunci.

> Ini satu-satunya bagian di mana SQLite kalah telak.
> Bagian 6 adalah jawabannya — dan hasilnya berbalik total.

---

## 5. Setting SQLite mana yang paling ngaruh?

Tujuan: urutkan PRAGMA dari yang paling ngaruh.

Tes: 8 thread x 500 INSERT satuan ke file.

```sh
cargo run --release --bin sqlite_tune
```

| Setting | Hasil | Vs default |
|---|---|---|
| Default | ~875-1113 ms (~4rb tulis/detik) | 1x |
| + WAL | ~175-534 ms | ~3-5x |
| + WAL + `synchronous=NORMAL` | ~105-112 ms (~36-38rb/detik) | ~9x |
| Full-tuned (WAL + NORMAL + cache 64MB + temp MEMORY + mmap 256MB) | ~72-103 ms (~39-56rb/detik) | ~12x |
| Full-tuned + `synchronous=OFF` | ~105-128 ms (tidak lebih cepat!) | — |

Bonus: gabung 50 baris dalam 1 transaksi mempercepat **6,5x** (875 ms jadi
135 ms) bahkan di setting default. Ini faktor terbesar, lebih besar dari
semua PRAGMA digabung.

Tapi ingat: PRAGMA secepat apa pun tidak bisa mengalahkan hukum serial —
8 penulis tetap rebutan 1 kunci. Itu masalah arsitektur, bukan setting.
Solusinya di Bagian 6.

---

## Resep SQLite anti-lockup

Copy-paste ini untuk setting awal yang aman dan cepat:

```sql
PRAGMA journal_mode = WAL;        -- pembaca tidak diblokir penulis
PRAGMA synchronous = NORMAL;      -- aman di WAL, jauh lebih cepat
PRAGMA busy_timeout = 5000;       -- antre maks 5 detik, jangan langsung error
PRAGMA cache_size = -64000;       -- cache 64 MB
PRAGMA temp_store = MEMORY;       -- sort/join sementara di RAM
PRAGMA mmap_size = 268435456;     -- baca via mmap 256 MB
PRAGMA foreign_keys = ON;         -- default SQLite OFF, nyalakan manual!
```

```rust
let manager = SqliteConnectionManager::file(path).with_init(|c| {
    c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
        PRAGMA busy_timeout=5000; PRAGMA cache_size=-64000;
        PRAGMA temp_store=MEMORY; PRAGMA mmap_size=268435456;
        PRAGMA foreign_keys=ON;")
});
```

5 aturan simpel:
1. **Transaksi pendek + batching.** 1 INSERT = 1 tulis ke disk. Ini faktor 6-10x.
2. **Jangan pakai `locking_mode=EXCLUSIVE` bareng pool.** Terukur bikin 8 koneksi macet total.
3. **`synchronous=OFF` tidak perlu.** Terukur tidak lebih cepat di SSD modern, tapi data bisa hilang saat mati lampu.
4. **Write ramai pakai 1 writer** (lihat bagian 6-7). Terukur ~2,5-3x pool biasa.
5. **Pool secukupnya, semua query blocking via `spawn_blocking`.** Bersihkan file `-wal` berkala dengan `wal_checkpoint(TRUNCATE)` kalau membengkak.

Catatan: `rusqlite` diam-diam menyetel `busy_timeout=5000`. Jadi tanpa WAL
kamu tidak akan lihat error `database is locked` — yang terlihat cuma
latensi ambruk tiba-tiba.

---

## 6. Jawabannya: 1 writer — kekalahan write murni dibalik total

Tujuan: balas kekalahan di Bagian 4. Kalau SQLite cuma bisa 1 penulis,
jangan lawan dengan 8 penulis — jadikan 1 antrean rapi.

Ingat skor sebelumnya (Bagian 4): SQLite pool ~16-24rb rps **kalah** dari
Postgres ~25,6rb rps. Sekarang dengan pola yang sama persis, bedanya cuma
cara nulisnya:

```
sebelum (kalah):  handler -> pool isi 8 -> rebutan 1 kunci -> retry busy_timeout
sesudah (menang): handler -> antrean (mpsc) -> 1 writer -> SQLite
                  (handler tidak pegang DB langsung, tunggu balasan via oneshot)
```

Kenapa ini outstanding? Pool 8 koneksi tidak pernah bisa jalan paralel
untuk tulis — SQLite memang serial by design. 1 writer menghilangkan
rebutan kunci sepenuhnya: FIFO serial, tanpa retry, plus `prepared statement`
dipakai ulang. Bukan bikin disk lebih cepat, tapi bikin SQLite mentok di
batas fisik disk tanpa kebocoran antrean.

Tes: 1.000 request, 100 barengan, 1 INSERT per request + ronde 5x INSERT per request.

```sh
cargo run --release --bin axum_write_cmp
```

| Pola | 1 INSERT/req | 5x INSERT/req |
|---|---|---|
| SQLite 1 writer | ~52-58rb rps, max 2-5 ms | ~34-55rb rps, max 2-15 ms |
| SQLite pool=8 | ~14-21rb rps, max 43-68 ms | ~15-23rb rps, max 43-62 ms |
| Postgres pool=8 | ~18-21rb rps, max 12-13 ms | ~9-11rb rps, max 11-13 ms |

Artinya: comeback total. Dari **kalah** (16-24rb vs 25,6rb) jadi
**menang telak sekitar 2,5-3x pool dan 2,5-5x Postgres** untuk tulis kecil
di 1 mesin. Lonjakan `max` hilang (43-68 ms jadi 2-5 ms). Batasnya tetap
kecepatan 1 disk (~50rb/detik). Lewat dari itu, atau multi-server,
tetap Postgres.

---

## 7. Bentuk final: hybrid untuk beban campuran (pola paling realistis)

Tujuan: gabungkan semua kemenangan — read menang di Bagian 4, write menang
di Bagian 6 — dalam 1 pola web nyata: baca dan tulis jalan barengan.

Pola hybrid = **baca via pool=8, tulis via 1 writer**, dalam 1 file DB yang sama.
Bisa jalan bareng karena mode WAL: pembaca tidak diblokir penulis.

Tes: 4.000 request campuran (3.000 baca + 1.000 tulis), 100 barengan, seed 20k.

```sh
cargo run --release --bin axum_mixed_cmp
```

| Pola | Total | Baca p95/max | Tulis p95/max |
|---|---|---|---|
| SQLite hybrid (baca pool, tulis 1 writer) | ~97-108rb rps | 1 ms / 2-3 ms | 1 ms / 2 ms |
| SQLite pool semua | ~39-44rb rps | 5-6 ms / 10-12 ms | 6-7 ms / 62-67 ms |
| Postgres pool=8 | ~29rb rps | 3-5 ms / 12 ms | 3-5 ms / 11-12 ms |

Artinya: hybrid sekitar **2,5x pool biasa dan 3,5x Postgres** di 1 mesin.
Tulis paling lambat turun dari 62-67 ms jadi 2 ms, baca ikut lebih cepat
karena tidak kena imbas antrean tulis.

---

## Cara menjalankan

```sh
# Postgres lokal di 127.0.0.1:5432 (atau ubah PG_URL ke Docker):
# brew install postgresql@19 && brew services start postgresql@19

cargo run --release --bin best-raw-sqlite  # 1. driver SQLite
cargo run --release --bin pg_bench         # 2. driver Postgres
cargo run --release --bin axum_sim         # 3. HTTP: pola benar vs salah
cargo run --release --bin axum_rw          # 4. HTTP: read murni vs write murni
cargo run --release --bin sqlite_tune      # 5. adu PRAGMA
cargo run --release --bin axum_write_cmp   # 6. write: pool vs 1 writer vs pg
cargo run --release --bin axum_mixed_cmp   # 7. campuran: hybrid vs pool vs pg
```

## Isi repo

```
src/main.rs               # 1. driver SQLite: rusqlite vs sqlx vs diesel
src/bin/pg_bench.rs       # 2. driver Postgres: tokio-postgres vs sqlx vs diesel
src/bin/axum_sim.rs       # 3. HTTP: 4 pola akses + load tester
src/bin/axum_rw.rs        # 4. HTTP: read murni vs write murni
src/bin/sqlite_tune.rs    # 5. adu 5 profil PRAGMA + efek batching
src/bin/axum_write_cmp.rs # 6. write: pool vs 1 writer vs postgres
src/bin/axum_mixed_cmp.rs # 7. campuran: hybrid vs pool vs postgres
```

## Batasan

- Angka diukur di 1 mesin (Mac aarch64, SSD APFS). Perbandingan antar
  pola bisa dipakai umum, angka mentahnya jangan dianggap pasti sama di
  mesin lain.
- Bench Postgres 1 koneksi hanya untuk adil apel-ke-apel. Aplikasi nyata
  pakai pool + konkurensi.
- `sqlx` butuh DB saat compile hanya untuk macro `query!`. Bench ini pakai
  API runtime supaya adil.
