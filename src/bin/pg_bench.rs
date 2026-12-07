use std::time::Instant;

const N: i64 = 10_000;
const POINT_LOOKUPS: i64 = 2_000;
const DB_URL: &str = "postgres://maulanashalihin@127.0.0.1:5432/postgres";

const DDL_DROP: &str = "DROP TABLE IF EXISTS pg_users";
const DDL_CREATE: &str = "CREATE TABLE pg_users (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT NOT NULL,
    age INTEGER NOT NULL
)";

// ---------- tokio-postgres (raw driver, baseline) ----------
async fn bench_tokio_postgres() -> (u128, u128, u128) {
    let (mut client, connection) = tokio_postgres::connect(DB_URL, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(async move { let _ = connection.await; });
    client.batch_execute(DDL_DROP).await.unwrap();
    client.batch_execute(DDL_CREATE).await.unwrap();

    let t0 = Instant::now();
    let tx = client.transaction().await.unwrap();
    let stmt = tx.prepare("INSERT INTO pg_users (name, email, age) VALUES ($1, $2, $3)").await.unwrap();
    for i in 0..N {
        tx.execute(
            &stmt,
            &[
                &format!("user-{i}"),
                &format!("user-{i}@example.com"),
                &(20 + (i % 50) as i32),
            ],
        )
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
    let insert_ms = t0.elapsed().as_millis();

    let t0 = Instant::now();
    let rows = client
        .query("SELECT id, name, email, age FROM pg_users", &[])
        .await
        .unwrap();
    assert_eq!(rows.len() as i64, N);
    let scan_ms = t0.elapsed().as_millis();

    let t0 = Instant::now();
    for i in 0..POINT_LOOKUPS {
        let id: i32 = ((i * 7 % N) + 1) as i32;
        let _r = client
            .query_one("SELECT name FROM pg_users WHERE id = $1", &[&id])
            .await
            .unwrap();
    }
    let point_ms = t0.elapsed().as_millis();
    (insert_ms, scan_ms, point_ms)
}

// ---------- sqlx postgres ----------
async fn bench_sqlx_pg() -> (u128, u128, u128) {
    use sqlx::postgres::PgPoolOptions;
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(DB_URL)
        .await
        .unwrap();
    sqlx::query(DDL_DROP).execute(&pool).await.unwrap();
    sqlx::query(DDL_CREATE).execute(&pool).await.unwrap();

    let t0 = Instant::now();
    let mut tx = pool.begin().await.unwrap();
    for i in 0..N {
        sqlx::query("INSERT INTO pg_users (name, email, age) VALUES ($1, $2, $3)")
            .bind(format!("user-{i}"))
            .bind(format!("user-{i}@example.com"))
            .bind(20 + (i % 50) as i32)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    let insert_ms = t0.elapsed().as_millis();

    let t0 = Instant::now();
    let rows: Vec<(i32, String, String, i32)> =
        sqlx::query_as("SELECT id, name, email, age FROM pg_users")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(rows.len() as i64, N);
    let scan_ms = t0.elapsed().as_millis();

    let t0 = Instant::now();
    for i in 0..POINT_LOOKUPS {
        let id: i32 = ((i * 7 % N) + 1) as i32;
        let _row: (String,) = sqlx::query_as("SELECT name FROM pg_users WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    }
    let point_ms = t0.elapsed().as_millis();
    (insert_ms, scan_ms, point_ms)
}

// ---------- diesel postgres (sync) ----------
fn bench_diesel_pg() -> (u128, u128, u128) {
    use diesel::prelude::*;
    use diesel::pg::PgConnection;

    diesel::table! {
        pg_users (id) {
            id -> Integer,
            name -> Text,
            email -> Text,
            age -> Integer,
        }
    }

    #[derive(Insertable)]
    #[diesel(table_name = pg_users)]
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

    let mut conn = PgConnection::establish(DB_URL).unwrap();
    diesel::sql_query(DDL_DROP).execute(&mut conn).unwrap();
    diesel::sql_query(DDL_CREATE).execute(&mut conn).unwrap();

    let t0 = Instant::now();
    conn.transaction(|conn| {
        for i in 0..N {
            let u = NewUser {
                name: format!("user-{i}"),
                email: format!("user-{i}@example.com"),
                age: (20 + (i % 50)) as i32,
            };
            diesel::insert_into(pg_users::table)
                .values(&u)
                .execute(conn)?;
        }
        diesel::result::QueryResult::Ok(())
    })
    .unwrap();
    let insert_ms = t0.elapsed().as_millis();

    let t0 = Instant::now();
    let rows: Vec<User> = pg_users::table.load(&mut conn).unwrap();
    assert_eq!(rows.len() as i64, N);
    let scan_ms = t0.elapsed().as_millis();

    let t0 = Instant::now();
    for i in 0..POINT_LOOKUPS {
        let id = ((i * 7 % N) + 1) as i32;
        let _u: User = pg_users::table.find(id).first(&mut conn).unwrap();
    }
    let point_ms = t0.elapsed().as_millis();
    (insert_ms, scan_ms, point_ms)
}

#[tokio::main]
async fn main() {
    println!("=== Postgres Rust benchmark (local brew postgres:19, 127.0.0.1:5432) ===");
    println!("N bulk insert = {N}, point lookups = {POINT_LOOKUPS}, pool/max-conn = 1 (apple-to-apple)\n");

    // diesel sync dijalankan di blocking thread agar tidak block runtime
    let (i, s, p) = bench_tokio_postgres().await;
    println!("[tokio-postgres 0.7 raw] insert {N}x: {i} ms | full scan: {s} ms | {POINT_LOOKUPS}x point: {p} ms");

    let (i, s, p) = bench_sqlx_pg().await;
    println!("[sqlx 0.9 postgres]    insert {N}x: {i} ms | full scan: {s} ms | {POINT_LOOKUPS}x point: {p} ms");

    let (i, s, p) = tokio::task::spawn_blocking(bench_diesel_pg).await.unwrap();
    println!("[diesel 2.4 postgres]  insert {N}x: {i} ms | full scan: {s} ms | {POINT_LOOKUPS}x point: {p} ms");
}
