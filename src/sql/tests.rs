use super::*;
use crate::{EmbeddedOptions, NexusDb};

fn open_session(shards: usize) -> (tempfile::TempDir, NexusDb, SqlSession) {
    let temp = tempfile::tempdir().unwrap();
    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = shards;
    let db = NexusDb::open(options).unwrap();
    let app = db.create_database("app").unwrap();
    drop(app);
    let session = db.sql("app").unwrap();
    (temp, db, session)
}

#[test]
fn embedded_sql_crud_projection_params_and_pk_lookup() {
    let (_temp, db, mut sql) = open_session(2);
    sql.execute(
        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, score DOUBLE)",
        &[],
    )
    .unwrap();
    let inserted = sql
        .execute(
            "INSERT INTO users (id, name, score) VALUES (?, ?, ?), (3, 'c', 30)",
            &[
                SqlValue::Int(1),
                SqlValue::Str("alice".into()),
                SqlValue::Float(10.0),
            ],
        )
        .unwrap();
    assert_eq!(
        inserted.affected, 2,
        "one parameterized row and one literal row"
    );
    sql.execute(
        "INSERT INTO users (id, name, score) VALUES (2, 'bob', 20)",
        &[],
    )
    .unwrap();

    let result = sql.query(
            "SELECT name AS n, score FROM users WHERE (id = $1 OR id = 2) AND NOT name = 'c' ORDER BY score DESC LIMIT $2 OFFSET $3",
            &[SqlValue::Int(1), SqlValue::Int(1), SqlValue::Int(0)],
        ).unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].get::<String>("n").unwrap(), "bob");
    assert_eq!(result.rows[0].get::<f64>("score").unwrap(), 20.0);

    let point = sql
        .query("SELECT name FROM users WHERE id = $1", &[SqlValue::Int(3)])
        .unwrap();
    assert_eq!(point.rows[0].get::<String>("name").unwrap(), "c");

    assert_eq!(
        sql.execute(
            "UPDATE users SET score = score + 5 WHERE id = $1",
            &[SqlValue::Int(1)]
        )
        .unwrap()
        .affected,
        1
    );
    let updated = sql
        .query("SELECT score FROM users WHERE id = 1", &[])
        .unwrap();
    assert_eq!(updated.rows[0].get::<f64>("score").unwrap(), 15.0);
    assert_eq!(
        sql.execute("DELETE FROM users WHERE id = 2", &[])
            .unwrap()
            .affected,
        1
    );

    let description = sql.query("DESCRIBE users", &[]).unwrap();
    assert_eq!(description.rows.len(), 3);
    assert_eq!(description.rows[0].get::<String>("Field").unwrap(), "id");
    sql.execute("DROP TABLE users", &[]).unwrap();
    assert!(matches!(
        sql.query("SELECT * FROM users", &[]),
        Err(SqlError::TableNotFound(_))
    ));
    drop(sql);
    db.close().unwrap();
}

#[test]
fn embedded_sql_transactions_overlay_savepoints_and_rollback() {
    let (_temp, db, mut sql) = open_session(3);
    sql.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)", &[])
        .unwrap();
    sql.execute("INSERT INTO t (id, v) VALUES (1, 10)", &[])
        .unwrap();
    sql.begin().unwrap();
    sql.execute("INSERT INTO t (id, v) VALUES (2, 20)", &[])
        .unwrap();
    assert_eq!(
        sql.query("SELECT id FROM t ORDER BY id", &[])
            .unwrap()
            .rows
            .len(),
        2
    );
    sql.savepoint("s").unwrap();
    sql.execute("UPDATE t SET v = v + 1 WHERE id = 2", &[])
        .unwrap();
    assert_eq!(
        sql.query("SELECT v FROM t WHERE id = 2", &[]).unwrap().rows[0]
            .get::<i64>("v")
            .unwrap(),
        21
    );
    sql.rollback_to("s").unwrap();
    assert_eq!(
        sql.query("SELECT v FROM t WHERE id = 2", &[]).unwrap().rows[0]
            .get::<i64>("v")
            .unwrap(),
        20
    );
    sql.release_savepoint("s").unwrap();
    sql.commit().unwrap();
    assert_eq!(
        sql.query("SELECT v FROM t WHERE id = 2", &[]).unwrap().rows[0]
            .get::<i64>("v")
            .unwrap(),
        20
    );

    sql.begin().unwrap();
    sql.execute("DELETE FROM t WHERE id = 1", &[]).unwrap();
    assert!(
        sql.query("SELECT * FROM t WHERE id = 1", &[])
            .unwrap()
            .rows
            .is_empty()
    );
    sql.rollback().unwrap();
    assert_eq!(
        sql.query("SELECT * FROM t WHERE id = 1", &[])
            .unwrap()
            .rows
            .len(),
        1
    );

    sql.begin_with(TxnIso::ReadCommitted, true).unwrap();
    assert!(matches!(
        sql.execute("INSERT INTO t (id, v) VALUES (3, 30)", &[]),
        Err(SqlError::Transaction(_))
    ));
    sql.rollback().unwrap();
    drop(sql);
    db.close().unwrap();
}

#[test]
fn embedded_sql_errors_are_explicit() {
    let (_temp, db, mut sql) = open_session(1);
    sql.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)", &[])
        .unwrap();
    assert!(matches!(
        sql.query("SELECT * FROM t WHERE missing = 1", &[]),
        Err(SqlError::ColumnNotFound(_))
    ));
    assert!(matches!(
        sql.query("SELECT * FROM t WHERE id = ?", &[]),
        Err(SqlError::Bind(_))
    ));
    assert!(matches!(
        sql.query("SELECT 1; SELECT 2", &[]),
        Err(SqlError::Parse(_))
    ));
    assert!(matches!(
        sql.query("SELECT v FROM t GROUP BY v", &[]),
        Err(SqlError::Unsupported(_))
    ));
    sql.begin().unwrap();
    assert!(matches!(sql.begin(), Err(SqlError::Transaction(_))));
    assert!(matches!(
        sql.execute("CREATE TABLE x (id INT PRIMARY KEY)", &[]),
        Err(SqlError::Transaction(_))
    ));
    sql.rollback().unwrap();
    drop(sql);
    db.close().unwrap();
}
