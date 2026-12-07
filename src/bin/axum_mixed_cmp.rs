//! Mixed read+write: sqlite pool-only vs sqlite hybrid vs postgres.
//! Hybrid = READ via pool=8 (spawn_blocking) + WRITE via single-writer thread (mpsc).
//! Beban campuran 75% read / 25% write, 4000 req, 100 konkuren — pola HTTP nyata.

use std::time::{Duration, Instant};

use axum::{
    Router,
    extract::{Query, State},
    http::StatusCode,
    routing::{get, post},
};
use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;
use serde::Deserialize;

const CONC: usize = 100;
const SEED: i64 = 20_000;
const READ_REQS: usize = 3000;
const WRITE_REQS: usize = 1000;
const PG_URL: &str = "postgres://maulanashalihin@127.0.0.1:5432/postgres";

#[derive(Deserialize)]
struct ById {
    id: i64,
}

// ---------- sqlite pool-only (baseline) ----------
#[derive(Clone)]
struct PoolState {
    pool: Pool<SqliteConnectionManager>,
}

async fn pool_read(State(s): State<PoolState>, Query(q): Query<ById>) -> Result<String, StatusCode> {
    let id = q.id;
    tokio::task::spawn_blocking(move || {
        let conn = s.pool.get().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let (name, val): (String, i64) = conn
            .query_row("SELECT name, val FROM items WHERE id = ?1", [id], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(|_| StatusCode::NOT_FOUND)?;
        Ok::<_, StatusCode>(format!("{name}:{val}"))
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}

async fn pool_write(State(s): State<PoolState>, body: String) -> Result<String, StatusCode> {
    tokio::task::spawn_blocking(move || {
        let conn = s.pool.get().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let id: i64 = conn
            .query_row("INSERT INTO items(name, val) VALUES (?1, ?2) RETURNING id", (&body, 1i64), |r| r.get(0))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        Ok::<_, StatusCode>(id.to_string())
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}

// ---------- sqlite hybrid: read pool + write single ----------
struct WriteCmd {
    body: String,
    reply: tokio::sync::oneshot::Sender<Result<String, StatusCode>>,
}

#[derive(Clone)]
struct HybridState {
    read_pool: Pool<SqliteConnectionManager>,
    write_tx: tokio::sync::mpsc::Sender<WriteCmd>,
}

async fn hybrid_read(State(s): State<HybridState>, Query(q): Query<ById>) -> Result<String, StatusCode> {
    let id = q.id;
    // READ tetap via pool=8: di WAL mode reader tidak diblokir writer
    tokio::task::spawn_blocking(move || {
        let conn = s.read_pool.get().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let (name, val): (String, i64) = conn
            .query_row("SELECT name, val FROM items WHERE id = ?1", [id], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(|_| StatusCode::NOT_FOUND)?;
        Ok::<_, StatusCode>(format!("{name}:{val}"))
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}

async fn hybrid_write(State(s): State<HybridState>, body: String) -> Result<String, StatusCode> {
    // WRITE via antrean FIFO ke satu writer thread — tanpa lock fight
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    s.write_tx
        .send(WriteCmd { body, reply: reply_tx })
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    reply_rx.await.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}

/// Satu-satunya pemilik koneksi tulis. Serial FIFO.
fn spawn_writer(path: &str, chan_cap: usize) -> tokio::sync::mpsc::Sender<WriteCmd> {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<WriteCmd>(chan_cap);
    let path = path.to_string();
    std::thread::spawn(move || {
        let conn = rusqlite::Connection::open(&path).expect("open writer db");
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
             PRAGMA busy_timeout=5000; PRAGMA cache_size=-64000;
             PRAGMA temp_store=MEMORY; PRAGMA mmap_size=268435456;
             PRAGMA foreign_keys=ON;",
        )
        .unwrap();
        let mut stmt = conn
            .prepare("INSERT INTO items(name, val) VALUES (?1, ?2) RETURNING id")
            .unwrap();
        while let Some(cmd) = rx.blocking_recv() {
            let r: rusqlite::Result<i64> = stmt.query_row((&cmd.body, 1i64), |r| r.get(0));
            let out = match r {
                Ok(id) => Ok(id.to_string()),
                Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
            };
            let _ = cmd.reply.send(out);
        }
    });
    tx
}

// ---------- postgres ----------
#[derive(Clone)]
struct PgState {
    pool: sqlx::PgPool,
}

async fn pg_read(State(s): State<PgState>, Query(q): Query<ById>) -> Result<String, StatusCode> {
    let (name, val): (String, i32) =
        sqlx::query_as("SELECT name, val FROM pg_mix_items WHERE id = $1")
            .bind(q.id as i32)
            .fetch_one(&s.pool)
            .await
            .map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(format!("{name}:{val}"))
}

async fn pg_write(State(s): State<PgState>, body: String) -> Result<String, StatusCode> {
    let (id,): (i32,) = sqlx::query_as("INSERT INTO pg_mix_items(name, val) VALUES ($1, $2) RETURNING id")
        .bind(&body)
        .bind(1i32)
        .fetch_one(&s.pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(id.to_string())
}

// ---------- mixed load ----------
struct Res {
    total_ms: u128,
    ok: u64,
    err: u64,
    p50: u128,
    p95: u128,
    max: u128,
}

fn stats(mut l: Vec<u128>, total_ms: u128, ok: u64, err: u64) -> Res {
    l.sort_unstable();
    Res {
        total_ms, ok, err,
        p50: l[l.len() / 2],
        p95: l[(l.len() * 95 / 100).min(l.len() - 1)],
        max: *l.last().unwrap(),
    }
}

struct Mixed {
    all: Res,
    read: Res,
    write: Res,
}

async fn mixed_load(urls: Vec<(String, bool)>) -> Mixed {
    // bool=true => read, false => write
    let n = urls.len();
    let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build().unwrap();
    let sem = std::sync::Arc::new(tokio::sync::Semaphore::new(CONC));
    let mut set = tokio::task::JoinSet::new();
    let t0 = Instant::now();
    for (i, (u, is_read)) in urls.into_iter().enumerate() {
        let p = sem.clone().acquire_owned().await.unwrap();
        let c = client.clone();
        set.spawn(async move {
            let _p = p;
            let t1 = Instant::now();
            let r = if is_read {
                c.get(&u).send().await
            } else {
                c.post(&u).body(format!("w-{i}")).send().await
            };
            (t1.elapsed().as_millis(), is_read, matches!(&r, Ok(x) if x.status().is_success()))
        });
    }
    let mut l_all = Vec::with_capacity(n);
    let mut l_r = Vec::new();
    let mut l_w = Vec::new();
    let (mut ok, mut err, mut rok, mut rer, mut wok, mut wer) = (0, 0, 0, 0, 0, 0);
    while let Some(r) = set.join_next().await {
        let (ms, is_read, good) = r.unwrap();
        l_all.push(ms);
        if good { ok += 1; } else { err += 1; }
        if is_read {
            l_r.push(ms);
            if good { rok += 1; } else { rer += 1; }
        } else {
            l_w.push(ms);
            if good { wok += 1; } else { wer += 1; }
        }
    }
    let total = t0.elapsed().as_millis();
    Mixed {
        all: stats(l_all, total, ok, err),
        read: stats(l_r, total, rok, rer),
        write: stats(l_w, total, wok, wer),
    }
}

fn show(name: &str, m: &Mixed, n: usize) {
    let rps = n as f64 / (m.all.total_ms.max(1) as f64 / 1000.0);
    println!(
        "{name}\n  ALL   total {} ms | {rps:.0} req/s | ok={} err={} | p50={}ms p95={}ms max={}ms\n  READ  ok={} err={} | p50={}ms p95={}ms max={}ms\n  WRITE ok={} err={} | p50={}ms p95={}ms max={}ms",
        m.all.total_ms, m.all.ok, m.all.err, m.all.p50, m.all.p95, m.all.max,
        m.read.ok, m.read.err, m.read.p50, m.read.p95, m.read.max,
        m.write.ok, m.write.err, m.write.p50, m.write.p95, m.write.max,
    );
}

fn sqlite_pool(path: &str) -> Pool<SqliteConnectionManager> {
    let m = SqliteConnectionManager::file(path).with_init(|c| {
        c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
            PRAGMA busy_timeout=5000; PRAGMA cache_size=-64000;
            PRAGMA temp_store=MEMORY; PRAGMA mmap_size=268435456;
            PRAGMA foreign_keys=ON;")?;
        c.execute_batch("CREATE TABLE IF NOT EXISTS items(id INTEGER PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL)")?;
        Ok(())
    });
    Pool::builder().max_size(8).build(m).unwrap()
}

fn seed_sqlite(pool: &Pool<SqliteConnectionManager>) {
    let mut conn = pool.get().unwrap();
    let tx = conn.transaction().unwrap();
    for i in 0..SEED {
        tx.execute("INSERT INTO items(name, val) VALUES (?1, ?2)",
            rusqlite::params![format!("seed-{i}"), i % 100]).unwrap();
    }
    tx.commit().unwrap();
}

#[tokio::main]
async fn main() {
    // ---- sqlite pool-only ----
    let _ = std::fs::remove_file("/tmp/mix_pool.db");
    let pool_only = sqlite_pool("/tmp/mix_pool.db");
    seed_sqlite(&pool_only);
    let app_pool = Router::new()
        .route("/r", get(pool_read))
        .route("/w", post(pool_write))
        .with_state(PoolState { pool: pool_only });
    let h1 = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3401").await.unwrap(), app_pool).await.unwrap();
    });

    // ---- sqlite hybrid: pool baca + single writer, SATU file DB ----
    let _ = std::fs::remove_file("/tmp/mix_hybrid.db");
    let _ = std::fs::remove_file("/tmp/mix_hybrid.db-wal");
    let _ = std::fs::remove_file("/tmp/mix_hybrid.db-shm");
    let read_pool = sqlite_pool("/tmp/mix_hybrid.db");
    seed_sqlite(&read_pool);
    let write_tx = spawn_writer("/tmp/mix_hybrid.db", 4096);
    let app_hybrid = Router::new()
        .route("/r", get(hybrid_read))
        .route("/w", post(hybrid_write))
        .with_state(HybridState { read_pool, write_tx });
    let h2 = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3402").await.unwrap(), app_hybrid).await.unwrap();
    });

    // ---- postgres ----
    let pg = sqlx::postgres::PgPoolOptions::new().max_connections(8).connect(PG_URL).await.unwrap();
    sqlx::query("DROP TABLE IF EXISTS pg_mix_items").execute(&pg).await.unwrap();
    sqlx::query("CREATE TABLE pg_mix_items(id SERIAL PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL)").execute(&pg).await.unwrap();
    let mut tx = pg.begin().await.unwrap();
    for i in 0..SEED {
        sqlx::query("INSERT INTO pg_mix_items(name, val) VALUES ($1, $2)")
            .bind(format!("seed-{i}")).bind((i % 100) as i32)
            .execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();
    let app_pg = Router::new()
        .route("/r", get(pg_read))
        .route("/w", post(pg_write))
        .with_state(PgState { pool: pg });
    let h3 = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3403").await.unwrap(), app_pg).await.unwrap();
    });

    tokio::time::sleep(Duration::from_millis(500)).await;

    // campuran 75% read / 25% write, interleave deterministik
    let build = |base: &str| -> Vec<(String, bool)> {
        let mut v = Vec::with_capacity((READ_REQS + WRITE_REQS) as usize);
        let (mut ri, mut wi) = (0, 0);
        for i in 0..(READ_REQS + WRITE_REQS) {
            if i % 4 == 3 && wi < WRITE_REQS {
                v.push((format!("{base}/w"), false));
                wi += 1;
            } else if ri < READ_REQS {
                v.push((format!("{base}/r?id={}", (ri as i64 * 7919 % SEED) + 1), true));
                ri += 1;
            } else {
                v.push((format!("{base}/w"), false));
                wi += 1;
            }
        }
        v
    };

    let n = READ_REQS + WRITE_REQS;
    println!("=== MIXED 75% read / 25% write: {n} req ({READ_REQS}R+{WRITE_REQS}W), {CONC} konkuren, seed {SEED} ===");
    show("sqlite pool-only (R pool=8, W pool=8)      ", &mixed_load(build("http://127.0.0.1:3401")).await, n);
    show("sqlite hybrid   (R pool=8, W single-writer)", &mixed_load(build("http://127.0.0.1:3402")).await, n);
    show("postgres        (R+W pool=8)               ", &mixed_load(build("http://127.0.0.1:3403")).await, n);

    h1.abort(); h2.abort(); h3.abort();
}
