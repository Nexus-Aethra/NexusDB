#![allow(dead_code)]

use std::fs;
use std::path::PathBuf;

use nexusdb::sql::{SqlError, SqlSession};
use nexusdb::{EmbeddedOptions, NexusDb};
use tempfile::TempDir;

pub fn nxtmp_root() -> PathBuf {
    let base = std::env::var_os("TMPDIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    let root = if base.ends_with("target/nxtmp") || base.ends_with("target\\nxtmp") {
        base
    } else {
        base.join("target").join("nxtmp")
    };
    fs::create_dir_all(&root).expect("create TMPDIR/target/nxtmp");
    root
}

pub fn temp_dir() -> TempDir {
    tempfile::Builder::new()
        .prefix("nexusdb-embedded-")
        .tempdir_in(nxtmp_root())
        .expect("tempdir under TMPDIR/target/nxtmp")
}

pub fn open_db(num_shards: usize) -> (TempDir, NexusDb) {
    let temp = temp_dir();
    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = num_shards;
    options.io_backend = nexusdb::EmbeddedIoBackend::StdFs;
    let db = NexusDb::open(options).expect("open embedded database");
    (temp, db)
}

pub fn open_sql_fixture(num_shards: usize) -> (TempDir, NexusDb, SqlSession) {
    let (temp, db) = open_db(num_shards);
    db.create_database("app").expect("create app database");
    let session = db.sql("app").expect("open app SQL session");
    (temp, db, session)
}

pub fn create_users(session: &mut SqlSession) {
    session
        .execute(
            "CREATE TABLE users (\
                id INT PRIMARY KEY,\
                name TEXT NOT NULL,\
                nickname TEXT,\
                active BOOLEAN NOT NULL,\
                score FLOAT\
            )",
            &[],
        )
        .expect("create users table");
}

pub fn insert_user(
    session: &mut SqlSession,
    id: i64,
    name: &str,
    nickname: Option<&str>,
    active: bool,
    score: Option<f64>,
) {
    let result = session
        .execute(
            "INSERT INTO users (id, name, nickname, active, score) VALUES (?, ?, ?, ?, ?)",
            &[
                id.into(),
                name.into(),
                nickname.into(),
                active.into(),
                score.into(),
            ],
        )
        .expect("insert user");
    assert_eq!(result.affected, 1);
}

pub fn ids(rows: &[nexusdb::sql::Row]) -> Vec<i64> {
    rows.iter().map(|row| row.get("id").expect("id")).collect()
}

pub fn assert_sql_error_without_panic<T: std::fmt::Debug>(
    operation: impl FnOnce() -> Result<T, SqlError>,
) -> SqlError {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(operation)) {
        Ok(Err(error)) => error,
        Ok(Ok(value)) => panic!("expected SQL error, got success: {value:?}"),
        Err(_) => panic!("SQL operation panicked instead of returning an error"),
    }
}
