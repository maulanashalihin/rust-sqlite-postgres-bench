use std::time::Instant;

// ---------- shared schema ----------
const DDL: &str = "CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT NOT NULL,
    age INTEGER NOT NULL
)";
const N: i64 = 10_000;
const POINT_LOOKUPS: i64 = 2_000;

// ---------- rusqlite ----------
fn bench_rusqlite() -> (u128, u128, u128) {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;")
        .ok();
    conn.execute(DDL, []).unwrap();

    // bulk insert dalam 1 transaksi + prepared statement (cara idiomatis tercepat)
    let t0 = Instant::now();
    let tx = conn.unchecked_transaction().unwrap();
    {
        let mut stmt = tx
            .prepare("INSERT INTO users (name, email, age) VALUES (?1, ?2, ?3)")
            .unwrap();
        for i in 0..N {
            stmt.execute(rusqlite::params![
                format!("user-{i}"),
                format!("user-{i}@example.com"),
                (20 + (i % 50)) as i64
            ])
            .unwrap();
        }
    }
    tx.commit().unwrap();
    let insert_ms = t0.elapsed().as_millis();

    // full scan
    let t0 = Instant::now();
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM users", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, N);
    let mut stmt = conn.prepare("SELECT id, name, email, age FROM users").unwrap();
    let rows: Vec<(i64, String, String, i64)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(rows.len() as i64, N);
    let scan_ms = t0.elapsed().as_millis();

    // point lookup
    let t0 = Instant::now();
    for i in 0..POINT_LOOKUPS {
        let id = (i * 7 % N) + 1;
        let _name: String = conn
            .query_row("SELECT name FROM users WHERE id = ?1", [id], |r| r.get(0))
            .unwrap();
    }
    let point_ms = t0.elapsed().as_millis();
    (insert_ms, scan_ms, point_ms)
}

// ---------- sqlx ----------
async fn bench_sqlx() -> (u128, u128, u128) {
    use sqlx::sqlite::SqlitePoolOptions;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::query(DDL).execute(&pool).await.unwrap();

    let t0 = Instant::now();
    let mut tx = pool.begin().await.unwrap();
    for i in 0..N {
        sqlx::query("INSERT INTO users (name, email, age) VALUES (?1, ?2, ?3)")
            .bind(format!("user-{i}"))
            .bind(format!("user-{i}@example.com"))
            .bind(20 + (i % 50))
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    let insert_ms = t0.elapsed().as_millis();

    let t0 = Instant::now();
    let rows: Vec<(i64, String, String, i64)> =
        sqlx::query_as("SELECT id, name, email, age FROM users")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(rows.len() as i64, N);
    let scan_ms = t0.elapsed().as_millis();

    let t0 = Instant::now();
    for i in 0..POINT_LOOKUPS {
        let id = (i * 7 % N) + 1;
        let _row: (String,) = sqlx::query_as("SELECT name FROM users WHERE id = ?1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    }
    let point_ms = t0.elapsed().as_millis();
    (insert_ms, scan_ms, point_ms)
}

// ---------- diesel ----------
fn bench_diesel() -> (u128, u128, u128) {
    use diesel::prelude::*;
    use diesel::sqlite::SqliteConnection;

    diesel::table! {
        users (id) {
            id -> Integer,
            name -> Text,
            email -> Text,
            age -> Integer,
        }
    }

    #[derive(Insertable)]
    #[diesel(table_name = users)]
    struct NewUser {
        name: String,
        email: String,
        age: i32,
    }

    #[derive(Queryable, Debug)]
    struct User {
        #[allow(dead_code)]
        id: i32,
        #[allow(dead_code)]
        name: String,
        #[allow(dead_code)]
        email: String,
        #[allow(dead_code)]
        age: i32,
    }

    let mut conn = SqliteConnection::establish(":memory:").unwrap();
    diesel::sql_query(DDL).execute(&mut conn).unwrap();

    let t0 = Instant::now();
    conn.transaction(|conn| {
        for i in 0..N {
            let u = NewUser {
                name: format!("user-{i}"),
                email: format!("user-{i}@example.com"),
                age: (20 + (i % 50)) as i32,
            };
            diesel::insert_into(users::table)
                .values(&u)
                .execute(conn)?;
        }
        diesel::result::QueryResult::Ok(())
    })
    .unwrap();
    let insert_ms = t0.elapsed().as_millis();

    let t0 = Instant::now();
    let rows: Vec<User> = users::table.load(&mut conn).unwrap();
    assert_eq!(rows.len() as i64, N);
    let scan_ms = t0.elapsed().as_millis();

    let t0 = Instant::now();
    for i in 0..POINT_LOOKUPS {
        let id = ((i * 7 % N) + 1) as i32;
        let _u: User = users::table.find(id).first(&mut conn).unwrap();
    }
    let point_ms = t0.elapsed().as_millis();
    (insert_ms, scan_ms, point_ms)
}

#[tokio::main]
async fn main() {
    println!("=== SQLite Rust benchmark ===");
    println!("N bulk insert = {N}, point lookups = {POINT_LOOKUPS}, DB = :memory:, release-optimized recommended");
    println!();

    let (i, s, p) = bench_rusqlite();
    println!("[rusqlite 0.43] insert {N}x: {i} ms | full scan: {s} ms | {POINT_LOOKUPS}x point lookup: {p} ms");

    let (i, s, p) = bench_sqlx().await;
    println!("[sqlx 0.9 sqlite] insert {N}x: {i} ms | full scan: {s} ms | {POINT_LOOKUPS}x point lookup: {p} ms");

    let (i, s, p) = bench_diesel();
    println!("[diesel 2.4 sqlite] insert {N}x: {i} ms | full scan: {s} ms | {POINT_LOOKUPS}x point lookup: {p} ms");
}
