//! Adu profil PRAGMA SQLite untuk write konkuren.
//! Tiap profil: DB file fresh, 8 thread x 500 autocommit INSERT (pola HTTP terburuk),
//! lalu bonus: batched transaction di profil default vs profil terbaik.

use std::time::Instant;

const THREADS: usize = 8;
const PER_THREAD: usize = 500;

struct Profile {
    name: &'static str,
    pragmas: &'static str,
}

const PROFILES: &[Profile] = &[
    Profile { name: "A default (DELETE/FULL)", pragmas: "" },
    Profile { name: "B +WAL", pragmas: "PRAGMA journal_mode=WAL;" },
    Profile {
        name: "C +WAL +synchronous=NORMAL",
        pragmas: "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;",
    },
    Profile {
        name: "D full-tuned (C + cache64M + tempMEM + mmap256M)",
        pragmas: "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
                  PRAGMA cache_size=-64000; PRAGMA temp_store=MEMORY;
                  PRAGMA mmap_size=268435456; PRAGMA busy_timeout=5000;",
    },
    Profile {
        name: "E D +synchronous=OFF (tidak aman mati lampu)",
        pragmas: "PRAGMA journal_mode=WAL; PRAGMA synchronous=OFF;
                  PRAGMA cache_size=-64000; PRAGMA temp_store=MEMORY;
                  PRAGMA mmap_size=268435456; PRAGMA busy_timeout=5000;",
    },
    // CATATAN: PRAGMA locking_mode=EXCLUSIVE sengaja TIDAK diuji — ia bikin
    // pool multi-koneksi macet total (tiap insert antre 5 dtk busy_timeout).
    // Hanya untuk single-connection app, dan dilarang dengan pool.
];

fn run_profile(pragmas: &str, path: &str, per_thread: usize, batch: usize) -> (u128, u64) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(format!("{path}-wal"));
    let _ = std::fs::remove_file(format!("{path}-shm"));
    {
        let c = rusqlite::Connection::open(path).unwrap();
        c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)").unwrap();
    }
    let t0 = Instant::now();
    let errs = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    std::thread::scope(|s| {
        for t in 0..THREADS {
            let errs = errs.clone();
            let path = path.to_string();
            let pragmas = pragmas.to_string();
            s.spawn(move || {
                let c = rusqlite::Connection::open(&path).unwrap();
                if !pragmas.is_empty() {
                    c.execute_batch(&pragmas).unwrap();
                }
                if batch <= 1 {
                    for i in 0..per_thread {
                        if let Err(_) = c.execute("INSERT INTO t(v) VALUES (?1)", [format!("{t}-{i}")]) {
                            errs.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                    }
                } else {
                    for chunk in (0..per_thread).collect::<Vec<_>>().chunks(batch) {
                        let tx = c.unchecked_transaction().unwrap();
                        for i in chunk {
                            tx.execute("INSERT INTO t(v) VALUES (?1)", [format!("{t}-{i}")]).unwrap();
                        }
                        tx.commit().unwrap();
                    }
                }
            });
        }
    });
    (t0.elapsed().as_millis(), errs.load(std::sync::atomic::Ordering::Relaxed))
}

fn main() {
    println!("=== Adu PRAGMA: {THREADS} thread x {PER_THREAD} autocommit INSERT ===\n");
    for (i, p) in PROFILES.iter().enumerate() {
        let path = format!("/tmp/tune_{i}.db");
        let (ms, err) = run_profile(p.pragmas, &path, PER_THREAD, 1);
        let total = (THREADS * PER_THREAD) as f64;
        println!("{}: {ms} ms | {:.0} writes/s | err={err}", p.name, total / (ms.max(1) as f64 / 1000.0));
    }
    println!("\n=== Bonus: 50-row transaction (profil A vs D) ===");
    let (ms, _) = run_profile("", "/tmp/tune_batch_a.db", PER_THREAD, 50);
    println!("A default batched x50: {ms} ms");
    let (ms, _) = run_profile(PROFILES[3].pragmas, "/tmp/tune_batch_d.db", PER_THREAD, 50);
    println!("D full-tuned batched x50: {ms} ms");
}
