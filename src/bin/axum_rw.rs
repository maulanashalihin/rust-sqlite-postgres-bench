//! Read murni vs Write murni lewat HTTP Axum:
//! sqlite (pool=8 + WAL + spawn_blocking) lawan postgres (sqlx pool=8).
//! Seed 20.000 row dulu, lalu load-test tiap pola terpisah.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{Router, extract::{Query, State}, http::StatusCode, routing::{get, post}};
use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;
use serde::Deserialize;

const CONC: usize = 100;
const READ_REQS: usize = 3000;
const WRITE_REQS: usize = 1000;
const SEED: i64 = 20_000;
const PG_URL: &str = "postgres://maulanashalihin@127.0.0.1:5432/postgres";

// ---------- state ----------
#[derive(Clone)]
struct Lite {
    pool: Pool<SqliteConnectionManager>,
}
#[derive(Clone)]
struct Pg {
    pool: sqlx::PgPool,
}
#[derive(Deserialize)]
struct ById {
    id: i64,
}

// ---------- handlers ----------
async fn lite_read(State(s): State<Lite>, Query(q): Query<ById>) -> Result<String, StatusCode> {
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

async fn pg_read(State(s): State<Pg>, Query(q): Query<ById>) -> Result<String, StatusCode> {
    let (name, val): (String, i32) =
        sqlx::query_as("SELECT name, val FROM pg_items WHERE id = $1")
            .bind(q.id as i32)
            .fetch_one(&s.pool)
            .await
            .map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(format!("{name}:{val}"))
}

async fn lite_write(State(s): State<Lite>, body: String) -> Result<String, StatusCode> {
    tokio::task::spawn_blocking(move || {
        let conn = s.pool.get().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let id: i64 = conn
            .query_row("INSERT INTO items(name, val) VALUES (?1, ?2) RETURNING id", (&body, 1i64), |r| {
                r.get(0)
            })
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        Ok::<_, StatusCode>(id.to_string())
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}

async fn pg_write(State(s): State<Pg>, body: String) -> Result<String, StatusCode> {
    let (id,): (i32,) = sqlx::query_as("INSERT INTO pg_items(name, val) VALUES ($1, $2) RETURNING id")
        .bind(&body)
        .bind(1i32)
        .fetch_one(&s.pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(id.to_string())
}

// ---------- load ----------
struct Res {
    total_ms: u128,
    ok: u64,
    err: u64,
    p50: u128,
    p95: u128,
}

async fn load(urls: Vec<String>) -> Res {
    let client = reqwest::Client::builder().timeout(Duration::from_secs(20)).build().unwrap();
    let sem = Arc::new(tokio::sync::Semaphore::new(CONC));
    let mut set = tokio::task::JoinSet::new();
    let t0 = Instant::now();
    for u in urls {
        let p = sem.clone().acquire_owned().await.unwrap();
        let c = client.clone();
        set.spawn(async move {
            let _p = p;
            let t1 = Instant::now();
            let r = if u.starts_with("GET ") {
                c.get(&u[4..]).send().await
            } else {
                c.post(&u[5..]).body("n").send().await
            };
            (t1.elapsed().as_millis(), matches!(&r, Ok(x) if x.status().is_success()))
        });
    }
    let mut l = Vec::new();
    let (mut ok, mut err) = (0, 0);
    while let Some(r) = set.join_next().await {
        let (ms, good) = r.unwrap();
        l.push(ms);
        if good {
            ok += 1;
        } else {
            err += 1;
        }
    }
    l.sort_unstable();
    Res { total_ms: t0.elapsed().as_millis(), ok, err, p50: l[l.len() / 2], p95: l[(l.len() * 95 / 100).min(l.len() - 1)] }
}

fn show(name: &str, r: &Res, n: usize) {
    println!("{name}: total {} ms | {:.0} req/s | ok={} err={} | p50={}ms p95={}ms",
        r.total_ms, n as f64 / (r.total_ms.max(1) as f64 / 1000.0), r.ok, r.err, r.p50, r.p95);
}

#[tokio::main]
async fn main() {
    // ---- sqlite setup + seed ----
    let _ = std::fs::remove_file("/tmp/axum_rw.db");
    let m = SqliteConnectionManager::file("/tmp/axum_rw.db").with_init(|c| {
        c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;")?;
        c.execute_batch("CREATE TABLE IF NOT EXISTS items(id INTEGER PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL)")?;
        Ok(())
    });
    let lite: Pool<SqliteConnectionManager> = Pool::builder().max_size(8).build(m).unwrap();
    {
        let mut conn = lite.get().unwrap();
        let tx = conn.transaction().unwrap();
        for i in 0..SEED {
            tx.execute("INSERT INTO items(name, val) VALUES (?1, ?2)", rusqlite::params![format!("seed-{i}"), i % 100]).unwrap();
        }
        tx.commit().unwrap();
    }
    let app_lite = Router::new()
        .route("/r", get(lite_read))
        .route("/w", post(lite_write))
        .with_state(Lite { pool: lite });
    let h1 = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3201").await.unwrap(), app_lite).await.unwrap();
    });

    // ---- postgres setup + seed ----
    let pg = sqlx::postgres::PgPoolOptions::new().max_connections(8).connect(PG_URL).await.unwrap();
    sqlx::query("DROP TABLE IF EXISTS pg_items").execute(&pg).await.unwrap();
    sqlx::query("CREATE TABLE pg_items(id SERIAL PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL)").execute(&pg).await.unwrap();
    let mut tx = pg.begin().await.unwrap();
    for i in 0..SEED {
        sqlx::query("INSERT INTO pg_items(name, val) VALUES ($1, $2)")
            .bind(format!("seed-{i}")).bind((i % 100) as i32)
            .execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();
    let app_pg = Router::new()
        .route("/r", get(pg_read))
        .route("/w", post(pg_write))
        .with_state(Pg { pool: pg });
    let h2 = tokio::spawn(async {
        axum::serve(tokio::net::TcpListener::bind("127.0.0.1:3202").await.unwrap(), app_pg).await.unwrap();
    });
    tokio::time::sleep(Duration::from_millis(500)).await;

    println!("=== READ murni: point SELECT by id, {READ_REQS} req, {CONC} konkuren, seed {SEED} ===");
    let urls: Vec<String> = (0..READ_REQS).map(|i| format!("GET http://127.0.0.1:3201/r?id={}", (i as i64 * 7919 % SEED) + 1)).collect();
    show("sqlite READ ", &load(urls).await, READ_REQS);
    let urls: Vec<String> = (0..READ_REQS).map(|i| format!("GET http://127.0.0.1:3202/r?id={}", (i as i64 * 7919 % SEED) + 1)).collect();
    show("postgres READ", &load(urls).await, READ_REQS);

    println!("\n=== WRITE murni: 1 INSERT per request, {WRITE_REQS} req, {CONC} konkuren ===");
    let urls: Vec<String> = (0..WRITE_REQS).map(|_| "POST http://127.0.0.1:3201/w".to_string()).collect();
    show("sqlite WRITE ", &load(urls).await, WRITE_REQS);
    let urls: Vec<String> = (0..WRITE_REQS).map(|_| "POST http://127.0.0.1:3202/w".to_string()).collect();
    show("postgres WRITE", &load(urls).await, WRITE_REQS);

    h1.abort();
    h2.abort();
}
