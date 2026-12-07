//! Simulasi beban HTTP ala Axum: 4 pola akses DB yang sama,
//! di-load-test dari luar via reqwest konkuren. Tiap request = 1 transaksi
//! (5x INSERT + 1x SELECT), pola handler CRUD yang umum.
//!
//! A: sqlite NAIF  - 1 koneksi global + Mutex + query blocking inline di handler async
//! B: sqlite BENAR - r2d2 pool + WAL + busy_timeout + spawn_blocking
//! D: sqlite CEROBOH - r2d2 pool tapi TANPA WAL / busy_timeout (default)
//! C: postgres BENAR - sqlx PgPool (pembanding)

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{Router, extract::State, http::StatusCode, routing::post};
use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;

const CONC: usize = 100;
const REQS: usize = 1000;
const PER_REQ: i64 = 5;
const PG_URL: &str = "postgres://maulanashalihin@127.0.0.1:5432/postgres";

// ================= A: naif =================
#[derive(Clone)]
struct NaiveState {
    db: Arc<tokio::sync::Mutex<rusqlite::Connection>>,
}

async fn naive_insert(State(s): State<NaiveState>, body: String) -> Result<String, StatusCode> {
    // Pola yang umum tapi salah: kunci global + panggil blocking langsung
    // di atas worker Tokio -> worker ikut macet selama I/O file, semua
    // request antre serial.
    let mut conn = s.db.lock().await;
    let tx = conn
        .transaction()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    for k in 0..PER_REQ {
        tx.execute(
            "INSERT INTO naive_users(name) VALUES (?1)",
            [format!("{body}-{k}")],
        )
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    let n: i64 = tx
        .query_row("SELECT COUNT(*) FROM naive_users", [], |r| r.get(0))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    tx.commit().map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(n.to_string())
}

// ================= B & D: sqlite via pool =================
#[derive(Clone)]
struct PoolState {
    pool: Pool<SqliteConnectionManager>,
    table: &'static str,
}

async fn pool_insert(State(s): State<PoolState>, body: String) -> Result<String, StatusCode> {
    let table = s.table;
    tokio::task::spawn_blocking(move || {
        let mut conn = s
            .pool
            .get()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let tx = conn
            .transaction()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        for k in 0..PER_REQ {
            tx.execute(
                &format!("INSERT INTO {table}(name) VALUES (?1)"),
                [format!("{body}-{k}")],
            )
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        }
        let n: i64 = tx
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        tx.commit().map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        Ok::<_, StatusCode>(n.to_string())
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}

// ================= C: postgres pool =================
#[derive(Clone)]
struct PgState {
    pool: sqlx::PgPool,
}

async fn pg_insert(State(s): State<PgState>, body: String) -> Result<String, StatusCode> {
    let mut tx = s.pool.begin().await.map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    for k in 0..PER_REQ {
        sqlx::query("INSERT INTO pg_http_users(name) VALUES ($1)")
            .bind(format!("{body}-{k}"))
            .execute(&mut *tx)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    let (n,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM pg_http_users")
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    tx.commit().await.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(n.to_string())
}

// ================= load tester =================
struct LoadResult {
    total_ms: u128,
    ok: u64,
    err: u64,
    p50_ms: u128,
    p95_ms: u128,
    max_ms: u128,
}

async fn load(url: &str, conc: usize, reqs: usize) -> LoadResult {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    let sem = Arc::new(tokio::sync::Semaphore::new(conc));
    let mut set = tokio::task::JoinSet::new();
    let t0 = Instant::now();
    for i in 0..reqs {
        let permit = sem.clone().acquire_owned().await.unwrap();
        let client = client.clone();
        let url = url.to_string();
        set.spawn(async move {
            let _p = permit; // batasi konkurensi HTTP
            let t1 = Instant::now();
            let r = client.post(&url).body(format!("user-{i}")).send().await;
            let ms = t1.elapsed().as_millis();
            (ms, matches!(&r, Ok(resp) if resp.status().is_success()))
        });
    }
    let mut lats = Vec::with_capacity(reqs);
    let (mut ok, mut err) = (0u64, 0u64);
    while let Some(r) = set.join_next().await {
        let (ms, good) = r.unwrap();
        lats.push(ms);
        if good {
            ok += 1;
        } else {
            err += 1;
        }
    }
    let total_ms = t0.elapsed().as_millis();
    lats.sort_unstable();
    LoadResult {
        total_ms,
        ok,
        err,
        p50_ms: lats[lats.len() / 2],
        p95_ms: lats[(lats.len() * 95 / 100).min(lats.len() - 1)],
        max_ms: *lats.last().unwrap(),
    }
}

fn print_result(name: &str, r: &LoadResult, reqs: usize) {
    let rps = reqs as f64 / (r.total_ms.max(1) as f64 / 1000.0);
    println!(
        "{name}\n  total {} ms | {rps:.0} req/s | ok={} err={} | p50={}ms p95={}ms max={}ms",
        r.total_ms, r.ok, r.err, r.p50_ms, r.p95_ms, r.max_ms
    );
}

fn sqlite_pool_manager(path: &str, proper: bool, table: &str) -> Pool<SqliteConnectionManager> {
    let table = table.to_string();
    let manager = SqliteConnectionManager::file(path).with_init(move |c| {
        if proper {
            c.execute_batch(
                "PRAGMA journal_mode=WAL;
                 PRAGMA synchronous=NORMAL;
                 PRAGMA busy_timeout=5000;
                 PRAGMA foreign_keys=ON;",
            )?;
        }
        // default (ceroboh): tanpa WAL, busy_timeout=0 -> SQLITE_BUSY saat berebut write lock
        c.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {table}(id INTEGER PRIMARY KEY, name TEXT NOT NULL)"
        ))?;
        Ok(())
    });
    Pool::builder().max_size(8).build(manager).unwrap()
}

#[tokio::main]
async fn main() {
    println!("=== Beban HTTP Axum: {REQS} req, {CONC} konkuren, tiap req = {PER_REQ}x INSERT + COUNT dalam 1 transaksi ===\n");

    // ---- A: file DB setting DEFAULT ----
    let _ = std::fs::remove_file("/tmp/axum_naive.db");
    let naive_conn = rusqlite::Connection::open("/tmp/axum_naive.db").unwrap();
    naive_conn
        .execute_batch("CREATE TABLE naive_users(id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        .unwrap();
    let app_a = Router::new().route("/users", post(naive_insert)).with_state(NaiveState {
        db: Arc::new(tokio::sync::Mutex::new(naive_conn)),
    });
    let h_a = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3101").await.unwrap(), app_a)
            .await
            .unwrap();
    });

    // ---- B: pool + WAL dkk (benar) ----
    let _ = std::fs::remove_file("/tmp/axum_pool.db");
    let pool_b = sqlite_pool_manager("/tmp/axum_pool.db", true, "pool_users");
    let app_b = Router::new().route("/users", post(pool_insert)).with_state(PoolState {
        pool: pool_b,
        table: "pool_users",
    });
    let h_b = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3102").await.unwrap(), app_b)
            .await
            .unwrap();
    });

    // ---- D: pool tapi setting DEFAULT (ceroboh) ----
    let _ = std::fs::remove_file("/tmp/axum_busy.db");
    let pool_d = sqlite_pool_manager("/tmp/axum_busy.db", false, "busy_users");
    let app_d = Router::new().route("/users", post(pool_insert)).with_state(PoolState {
        pool: pool_d,
        table: "busy_users",
    });
    let h_d = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3104").await.unwrap(), app_d)
            .await
            .unwrap();
    });

    // ---- C: postgres ----
    let pg_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(8)
        .connect(PG_URL)
        .await
        .unwrap();
    sqlx::query("DROP TABLE IF EXISTS pg_http_users").execute(&pg_pool).await.unwrap();
    sqlx::query("CREATE TABLE pg_http_users(id SERIAL PRIMARY KEY, name TEXT NOT NULL)")
        .execute(&pg_pool)
        .await
        .unwrap();
    let app_c = Router::new()
        .route("/users", post(pg_insert))
        .with_state(PgState { pool: pg_pool });
    let h_c = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3103").await.unwrap(), app_c)
            .await
            .unwrap();
    });

    tokio::time::sleep(Duration::from_millis(500)).await;

    let r = load("http://127.0.0.1:3101/users", CONC, REQS).await;
    print_result("A sqlite NAIF   (1 conn + Mutex, pragma default)", &r, REQS);

    let r = load("http://127.0.0.1:3102/users", CONC, REQS).await;
    print_result("B sqlite BENAR  (pool=8 + WAL + busy_timeout + spawn_blocking)", &r, REQS);

    let r = load("http://127.0.0.1:3104/users", CONC, REQS).await;
    print_result("D sqlite CEROBOH(pool=8, TANPA wal/busy_timeout)", &r, REQS);

    let r = load("http://127.0.0.1:3103/users", CONC, REQS).await;
    print_result("C postgres BENAR(sqlx pool=8, postgres lokal 19)", &r, REQS);

    h_a.abort();
    h_b.abort();
    h_c.abort();
    h_d.abort();
}
