//! Perbandingan write-traffic: SQLite pool vs SQLite single-writer vs Postgres.
//! Pola E (single writer): handler -> mpsc::channel -> 1 writer thread -> SQLite.
//! Handlers tidak pernah menyentuh DB langsung; no lock contention.
//!
//! Beban: 1 INSERT/request (pola HTTP terburuk, autocommit) + ronde 5x INSERT/1 tx.
//! Load: 1000 req, 100 konkuren, via HTTP Axum asli.

use std::time::{Duration, Instant};

use axum::{Router, extract::State, http::StatusCode, routing::post};
use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;

const CONC: usize = 100;
const REQS: usize = 1000;
const PG_URL: &str = "postgres://maulanashalihin@127.0.0.1:5432/postgres";

// ================= S-pool: sqlite pool=8 =================
#[derive(Clone)]
struct PoolState {
    pool: Pool<SqliteConnectionManager>,
}

async fn pool_write(State(s): State<PoolState>, body: String) -> Result<String, StatusCode> {
    tokio::task::spawn_blocking(move || {
        let conn = s.pool.get().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let id: i64 = conn
            .query_row(
                "INSERT INTO pool_items(name, val) VALUES (?1, ?2) RETURNING id",
                (&body, 1i64),
                |r| r.get(0),
            )
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        Ok::<_, StatusCode>(id.to_string())
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}

async fn pool_write5(State(s): State<PoolState>, body: String) -> Result<String, StatusCode> {
    tokio::task::spawn_blocking(move || {
        let mut conn = s.pool.get().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let tx = conn.transaction().map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        for k in 0..5 {
            tx.execute(
                "INSERT INTO pool_items5(name, val) VALUES (?1, ?2)",
                rusqlite::params![format!("{body}-{k}"), 1i64],
            )
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        }
        tx.commit().map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        Ok::<_, StatusCode>("ok".to_string())
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}

// ================= S-single: satu writer thread =================
struct WriteCmd {
    body: String,
    reply: tokio::sync::oneshot::Sender<Result<String, StatusCode>>,
}

#[derive(Clone)]
struct SingleState {
    tx: tokio::sync::mpsc::Sender<WriteCmd>,
}

async fn single_write(State(s): State<SingleState>, body: String) -> Result<String, StatusCode> {
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    s.tx.send(WriteCmd { body, reply: reply_tx })
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    reply_rx.await.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}

/// Writer thread: satu-satunya pemilik Connection. Serial FIFO, tanpa lock fight.
fn spawn_single_writer(path: &str, table: &str, chan_cap: usize) -> tokio::sync::mpsc::Sender<WriteCmd> {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<WriteCmd>(chan_cap);
    let path = path.to_string();
    let table = table.to_string();
    std::thread::spawn(move || {
        let conn = rusqlite::Connection::open(&path).expect("open single db");
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
             PRAGMA busy_timeout=5000; PRAGMA cache_size=-64000;
             PRAGMA temp_store=MEMORY; PRAGMA mmap_size=268435456;
             PRAGMA foreign_keys=ON;",
        )
        .unwrap();
        conn.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {table}(id INTEGER PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL)"
        ))
        .unwrap();
        // prepared statement di luar loop: hindari parse SQL per request
        let sql = format!("INSERT INTO {table}(name, val) VALUES (?1, ?2) RETURNING id");
        let mut stmt = conn.prepare(&sql).unwrap();
        while let Some(cmd) = rx.blocking_recv() {
            let r: rusqlite::Result<i64> =
                stmt.query_row((&cmd.body, 1i64), |r| r.get(0));
            let out = match r {
                Ok(id) => Ok(id.to_string()),
                Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
            };
            let _ = cmd.reply.send(out);
        }
    });
    tx
}

fn spawn_single_writer5(path: &str, table: &str, chan_cap: usize) -> tokio::sync::mpsc::Sender<WriteCmd> {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<WriteCmd>(chan_cap);
    let path = path.to_string();
    let table = table.to_string();
    std::thread::spawn(move || {
        let mut conn = rusqlite::Connection::open(&path).expect("open single db5");
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
             PRAGMA busy_timeout=5000; PRAGMA cache_size=-64000;
             PRAGMA temp_store=MEMORY; PRAGMA mmap_size=268435456;
             PRAGMA foreign_keys=ON;",
        )
        .unwrap();
        conn.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {table}(id INTEGER PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL)"
        ))
        .unwrap();
        while let Some(cmd) = rx.blocking_recv() {
            let tx_sql = conn.transaction();
            let out = match tx_sql {
                Ok(tx_sql) => {
                    let mut ok = true;
                    for k in 0..5 {
                        if tx_sql
                            .execute(
                                &format!("INSERT INTO {table}(name, val) VALUES (?1, ?2)"),
                                rusqlite::params![format!("{}-{k}", cmd.body), 1i64],
                            )
                            .is_err()
                        {
                            ok = false;
                            break;
                        }
                    }
                    if ok {
                        match tx_sql.commit() {
                            Ok(_) => Ok("ok".to_string()),
                            Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
                        }
                    } else {
                        Err(StatusCode::INTERNAL_SERVER_ERROR)
                    }
                }
                Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
            };
            let _ = cmd.reply.send(out);
        }
    });
    tx
}

// ================= C: postgres =================
#[derive(Clone)]
struct PgState {
    pool: sqlx::PgPool,
}

async fn pg_write(State(s): State<PgState>, body: String) -> Result<String, StatusCode> {
    let (id,): (i32,) = sqlx::query_as("INSERT INTO pg_cmp_items(name, val) VALUES ($1, $2) RETURNING id")
        .bind(&body)
        .bind(1i32)
        .fetch_one(&s.pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(id.to_string())
}

async fn pg_write5(State(s): State<PgState>, body: String) -> Result<String, StatusCode> {
    let mut tx = s.pool.begin().await.map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    for k in 0..5 {
        sqlx::query("INSERT INTO pg_cmp_items5(name, val) VALUES ($1, $2)")
            .bind(format!("{body}-{k}"))
            .bind(1i32)
            .execute(&mut *tx)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    tx.commit().await.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok("ok".to_string())
}

// ================= load tester =================
struct Res {
    total_ms: u128,
    ok: u64,
    err: u64,
    p50: u128,
    p95: u128,
    max: u128,
}

async fn load(url: &str, n: usize) -> Res {
    let client = reqwest::Client::builder().timeout(Duration::from_secs(20)).build().unwrap();
    let sem = std::sync::Arc::new(tokio::sync::Semaphore::new(CONC));
    let mut set = tokio::task::JoinSet::new();
    let t0 = Instant::now();
    for i in 0..n {
        let p = sem.clone().acquire_owned().await.unwrap();
        let c = client.clone();
        let url = url.to_string();
        set.spawn(async move {
            let _p = p;
            let t1 = Instant::now();
            let r = c.post(&url).body(format!("n-{i}")).send().await;
            (t1.elapsed().as_millis(), matches!(&r, Ok(x) if x.status().is_success()))
        });
    }
    let mut l = Vec::with_capacity(n);
    let (mut ok, mut err) = (0, 0);
    while let Some(r) = set.join_next().await {
        let (ms, good) = r.unwrap();
        l.push(ms);
        if good { ok += 1; } else { err += 1; }
    }
    l.sort_unstable();
    Res {
        total_ms: t0.elapsed().as_millis(),
        ok, err,
        p50: l[l.len() / 2],
        p95: l[(l.len() * 95 / 100).min(l.len() - 1)],
        max: *l.last().unwrap(),
    }
}

fn show(name: &str, r: &Res, n: usize) {
    println!("{name}: total {} ms | {:.0} req/s | ok={} err={} | p50={}ms p95={}ms max={}ms",
        r.total_ms, n as f64 / (r.total_ms.max(1) as f64 / 1000.0), r.ok, r.err, r.p50, r.p95, r.max);
}

fn sqlite_pool(path: &str, table: &str) -> Pool<SqliteConnectionManager> {
    let table = table.to_string();
    let m = SqliteConnectionManager::file(path).with_init(move |c| {
        c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
            PRAGMA busy_timeout=5000; PRAGMA cache_size=-64000;
            PRAGMA temp_store=MEMORY; PRAGMA mmap_size=268435456;
            PRAGMA foreign_keys=ON;")?;
        c.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {table}(id INTEGER PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL)"))?;
        Ok(())
    });
    Pool::builder().max_size(8).build(m).unwrap()
}

#[tokio::main]
async fn main() {
    // ---- setup sqlite pool db ----
    let _ = std::fs::remove_file("/tmp/cmp_pool.db");
    let _ = std::fs::remove_file("/tmp/cmp_pool.db-wal");
    let _ = std::fs::remove_file("/tmp/cmp_pool.db-shm");
    let pool = sqlite_pool("/tmp/cmp_pool.db", "pool_items");
    let _ = std::fs::remove_file("/tmp/cmp_pool5.db");
    let pool5 = sqlite_pool("/tmp/cmp_pool5.db", "pool_items5");

    // ---- setup single-writer db (file fresh, tabel dibuat writer thread) ----
    for f in ["/tmp/cmp_single.db", "/tmp/cmp_single.db-wal", "/tmp/cmp_single.db-shm",
              "/tmp/cmp_single5.db", "/tmp/cmp_single5.db-wal", "/tmp/cmp_single5.db-shm"] {
        let _ = std::fs::remove_file(f);
    }
    // sentuh file agar writer thread open tanpa race
    rusqlite::Connection::open("/tmp/cmp_single.db").unwrap().execute_batch("CREATE TABLE s1(x)").unwrap();
    rusqlite::Connection::open("/tmp/cmp_single5.db").unwrap().execute_batch("CREATE TABLE s1(x)").unwrap();
    let single_tx = spawn_single_writer("/tmp/cmp_single.db", "pool_items", 2048);
    let single5_tx = spawn_single_writer5("/tmp/cmp_single5.db", "pool_items5", 2048);

    // ---- setup postgres ----
    let pg = sqlx::postgres::PgPoolOptions::new().max_connections(8).connect(PG_URL).await.unwrap();
    sqlx::query("DROP TABLE IF EXISTS pg_cmp_items").execute(&pg).await.unwrap();
    sqlx::query("DROP TABLE IF EXISTS pg_cmp_items5").execute(&pg).await.unwrap();
    sqlx::query("CREATE TABLE pg_cmp_items(id SERIAL PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL)").execute(&pg).await.unwrap();
    sqlx::query("CREATE TABLE pg_cmp_items5(id SERIAL PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL)").execute(&pg).await.unwrap();

    // ---- servers ----
    let app_pool = Router::new().route("/w", post(pool_write)).with_state(PoolState { pool });
    let h1 = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3301").await.unwrap(), app_pool).await.unwrap();
    });
    let app_single = Router::new().route("/w", post(single_write)).with_state(SingleState { tx: single_tx });
    let h2 = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3302").await.unwrap(), app_single).await.unwrap();
    });
    let app_pg = Router::new().route("/w", post(pg_write)).with_state(PgState { pool: pg.clone() });
    let h3 = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3303").await.unwrap(), app_pg).await.unwrap();
    });
    let app_pool5 = Router::new().route("/w", post(pool_write5)).with_state(PoolState { pool: pool5 });
    let h4 = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3304").await.unwrap(), app_pool5).await.unwrap();
    });
    let app_single5 = Router::new().route("/w", post(single_write)).with_state(SingleState { tx: single5_tx });
    let h5 = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3305").await.unwrap(), app_single5).await.unwrap();
    });
    let app_pg5 = Router::new().route("/w", post(pg_write5)).with_state(PgState { pool: pg });
    let h6 = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3306").await.unwrap(), app_pg5).await.unwrap();
    });

    tokio::time::sleep(Duration::from_millis(500)).await;

    println!("=== WRITE murni: 1 INSERT/request, {REQS} req, {CONC} konkuren ===");
    show("sqlite pool=8       ", &load("http://127.0.0.1:3301/w", REQS).await, REQS);
    show("sqlite single-writer", &load("http://127.0.0.1:3302/w", REQS).await, REQS);
    show("postgres pool=8     ", &load("http://127.0.0.1:3303/w", REQS).await, REQS);

    println!("\n=== WRITE batched: 5x INSERT dalam 1 tx/request, {REQS} req, {CONC} konkuren ===");
    show("sqlite pool=8       ", &load("http://127.0.0.1:3304/w", REQS).await, REQS);
    show("sqlite single-writer", &load("http://127.0.0.1:3305/w", REQS).await, REQS);
    show("postgres pool=8     ", &load("http://127.0.0.1:3306/w", REQS).await, REQS);

    h1.abort(); h2.abort(); h3.abort(); h4.abort(); h5.abort(); h6.abort();
}
