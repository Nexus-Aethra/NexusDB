use nexusdb::EmbeddedIoBackend;
use nexusdb::orm::{FromRow, Row};
use nexusdb::sql::{ExecResult, SqlError, SqlOutput, SqlValue};

mod common;

use common::{assert_sql_error_without_panic, create_users, ids, insert_user, open_sql_fixture};

#[derive(Debug, Clone, PartialEq)]
struct User {
    id: i64,
    name: String,
    nickname: Option<String>,
    active: bool,
    score: Option<f64>,
}

impl FromRow for User {
    fn from_row(row: &Row) -> Result<Self, SqlError> {
        Ok(Self {
            id: row.get("id")?,
            name: row.get("name")?,
            nickname: row.get("nickname")?,
            active: row.get("active")?,
            score: row.get("score")?,
        })
    }
}

#[test]
fn sql_create_database_table_and_crud() {
    let (_temp, db, mut session) = open_sql_fixture(2);
    assert_eq!(session.database(), "app");

    session
        .execute("CREATE DATABASE archive", &[])
        .expect("CREATE DATABASE via embedded SQL");
    assert_eq!(
        db.sql("archive")
            .expect("select created database")
            .database(),
        "archive"
    );

    create_users(&mut session);
    insert_user(&mut session, 1, "alice", Some("al"), true, Some(10.5));
    insert_user(&mut session, 2, "bob", None, false, None);
    insert_user(&mut session, 3, "carol", Some("cee"), true, Some(30.0));

    let selected = session
        .query(
            "SELECT id, name, nickname, active, score FROM users \
             WHERE id >= ? ORDER BY id ASC LIMIT 2 OFFSET 1",
            &[2_i64.into()],
        )
        .expect("parameterized SELECT with ORDER/LIMIT/OFFSET");
    assert_eq!(ids(&selected.rows), vec![3]);
    assert_eq!(selected.rows[0].get::<String>("name").unwrap(), "carol");
    assert_eq!(
        selected.rows[0].get::<Option<String>>("nickname").unwrap(),
        Some("cee".to_string())
    );
    assert_eq!(
        selected.rows[0].get::<Option<f64>>("score").unwrap(),
        Some(30.0)
    );

    let updated = session
        .execute(
            "UPDATE users SET nickname = ?, score = ? WHERE id = ?",
            &["bobby".into(), 22.5_f64.into(), 2_i64.into()],
        )
        .expect("parameterized UPDATE");
    assert_eq!(updated.affected, 1);

    let updated_row = session
        .query_one::<User>("SELECT * FROM users WHERE id = ?", &[2_i64.into()])
        .expect("query_one updated row");
    assert_eq!(updated_row.nickname.as_deref(), Some("bobby"));
    assert_eq!(updated_row.score, Some(22.5));

    let deleted = session
        .execute("DELETE FROM users WHERE id = ?", &[1_i64.into()])
        .expect("parameterized DELETE");
    assert_eq!(deleted.affected, 1);
    assert!(
        session
            .query_opt::<User>("SELECT * FROM users WHERE id = ?", &[1_i64.into()])
            .unwrap()
            .is_none()
    );

    let remaining = session
        .query("SELECT id FROM users ORDER BY id", &[])
        .unwrap();
    assert_eq!(ids(&remaining.rows), vec![2, 3]);
}

#[test]
fn sql_numbered_parameters_and_injection_safe_values() {
    let (_temp, _db, mut session) = open_sql_fixture(1);
    create_users(&mut session);

    let hostile_name = "name'); DELETE FROM users; --";
    session
        .execute(
            "INSERT INTO users (id, name, nickname, active, score) VALUES ($1, $2, $3, $4, $5)",
            &[
                7_i64.into(),
                hostile_name.into(),
                SqlValue::Null,
                true.into(),
                1.25_f64.into(),
            ],
        )
        .expect("numbered parameter INSERT");

    let row = session
        .query_one::<User>(
            "SELECT * FROM users WHERE id = $1 AND name = $2",
            &[7_i64.into(), hostile_name.into()],
        )
        .expect("numbered parameter SELECT");
    assert_eq!(row.name, hostile_name);
    assert_eq!(row.nickname, None);
    assert_eq!(row.score, Some(1.25));

    let rows = session
        .query("SELECT id FROM users", &[])
        .expect("select rows");
    assert_eq!(rows.rows.len(), 1);
}

#[test]
fn sql_in_predicate_supports_literals_parameters_and_null_semantics() {
    let (_temp, _db, mut session) = open_sql_fixture(2);
    create_users(&mut session);
    insert_user(&mut session, 1, "alice", Some("al"), true, None);
    insert_user(&mut session, 2, "bob", None, false, None);
    insert_user(&mut session, 3, "carol", Some("cee"), true, None);
    insert_user(&mut session, 4, "dave", Some("al"), false, None);

    let literal = session
        .query(
            "SELECT id FROM users WHERE id IN (1, 3, 3) ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(ids(&literal.rows), vec![1, 3]);

    let bound = session
        .query(
            "SELECT id FROM users WHERE id IN (?, ?) ORDER BY id",
            &[2_i64.into(), 4_i64.into()],
        )
        .unwrap();
    assert_eq!(ids(&bound.rows), vec![2, 4]);

    let numbered = session
        .query(
            "SELECT id FROM users WHERE id IN ($1, $2) ORDER BY id",
            &[1_i64.into(), 4_i64.into()],
        )
        .unwrap();
    assert_eq!(ids(&numbered.rows), vec![1, 4]);

    let no_match = session
        .query(
            "SELECT id FROM users WHERE id IN (?, ?)",
            &[98_i64.into(), 99_i64.into()],
        )
        .unwrap();
    assert!(no_match.rows.is_empty());

    let not_in = session
        .query(
            "SELECT id FROM users WHERE id NOT IN (?, ?) ORDER BY id",
            &[1_i64.into(), 3_i64.into()],
        )
        .unwrap();
    assert_eq!(ids(&not_in.rows), vec![2, 4]);

    let nullable = session
        .query(
            "SELECT id FROM users WHERE nickname NOT IN ('al') ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(
        ids(&nullable.rows),
        vec![3],
        "NULL NOT IN must remain unknown"
    );
}

#[test]
fn sql_count_aggregate_supports_filters_aliases_and_empty_results() {
    let (_temp, _db, mut session) = open_sql_fixture(2);
    session
        .execute("CREATE TABLE counts (id INT PRIMARY KEY, value TEXT)", &[])
        .unwrap();

    let empty = session.query("SELECT COUNT(*) FROM counts", &[]).unwrap();
    assert_eq!(empty.columns[0].name, "COUNT(*)");
    assert_eq!(empty.columns[0].ty, nexusdb::sql::SqlType::Int);
    assert_eq!(empty.rows.len(), 1);
    assert_eq!(empty.rows[0].get_at::<i64>(0).unwrap(), 0);

    session
        .execute(
            "INSERT INTO counts (id, value) VALUES (1, 'a'), (2, 'a'), (3, NULL)",
            &[],
        )
        .unwrap();
    let total = session
        .query("SELECT COUNT(*) AS total FROM counts", &[])
        .unwrap();
    assert_eq!(total.columns[0].name, "total");
    assert_eq!(total.rows[0].get::<i64>("total").unwrap(), 3);

    let non_null = session
        .query("SELECT COUNT(value) FROM counts", &[])
        .unwrap();
    assert_eq!(non_null.rows[0].get_at::<i64>(0).unwrap(), 2);
    let distinct = session
        .query("SELECT COUNT(DISTINCT value) FROM counts", &[])
        .unwrap();
    assert_eq!(distinct.rows[0].get_at::<i64>(0).unwrap(), 1);

    let filtered = session
        .query(
            "SELECT COUNT(*) FROM counts WHERE id >= ? ORDER BY id LIMIT 1",
            &[2_i64.into()],
        )
        .unwrap();
    assert_eq!(filtered.rows[0].get_at::<i64>(0).unwrap(), 2);

    let limit_zero = session
        .query("SELECT COUNT(*) FROM counts LIMIT 0", &[])
        .unwrap();
    assert!(limit_zero.rows.is_empty());
    let offset_one = session
        .query("SELECT COUNT(*) FROM counts OFFSET 1", &[])
        .unwrap();
    assert!(offset_one.rows.is_empty());

    assert!(matches!(
        session.query("SELECT SUM(id) FROM counts", &[]),
        Err(SqlError::Unsupported(_))
    ));
}

#[test]
fn sql_rejects_unimplemented_serializable_transactions() {
    let (_temp, _db, mut session) = open_sql_fixture(1);
    assert!(matches!(
        session.begin_with(nexusdb::sql::TxnIso::Serializable, false),
        Err(SqlError::Unsupported(_))
    ));
    session.begin().unwrap();
    session.rollback().unwrap();
}

#[test]
fn sql_null_option_and_row_conversion_contract() {
    let (_temp, _db, mut session) = open_sql_fixture(1);
    create_users(&mut session);
    insert_user(&mut session, 1, "nulls", None, false, None);

    let users = session
        .query_as::<User>("SELECT * FROM users WHERE id = ?", &[1_i64.into()])
        .expect("query_as Option fields");
    assert_eq!(
        users,
        vec![User {
            id: 1,
            name: "nulls".into(),
            nickname: None,
            active: false,
            score: None,
        }]
    );

    let raw = session
        .query("SELECT * FROM users WHERE id = ?", &[1_i64.into()])
        .unwrap();
    let row = &raw.rows[0];
    assert_eq!(row.get::<SqlValue>("nickname").unwrap(), SqlValue::Null);
    assert_eq!(row.get_at::<i64>(0).unwrap(), 1);
    assert!(matches!(
        row.get::<String>("missing"),
        Err(SqlError::ColumnNotFound(_))
    ));
    assert!(matches!(
        row.get::<i64>("name"),
        Err(SqlError::TypeConversion(_))
    ));
}

#[test]
fn sql_query_one_opt_and_empty_result_errors() {
    let (_temp, _db, mut session) = open_sql_fixture(1);
    create_users(&mut session);
    insert_user(&mut session, 1, "one", Some("1"), true, Some(1.0));

    assert_eq!(
        session
            .query_one::<User>("SELECT * FROM users WHERE id = ?", &[1_i64.into()])
            .unwrap()
            .id,
        1
    );
    assert!(
        session
            .query_opt::<User>("SELECT * FROM users WHERE id = ?", &[99_i64.into()])
            .unwrap()
            .is_none()
    );

    let error = assert_sql_error_without_panic(|| {
        session.query_one::<User>("SELECT * FROM users WHERE id = ?", &[99_i64.into()])
    });
    assert!(matches!(
        error,
        SqlError::Internal(_) | SqlError::Transaction(_) | SqlError::TableNotFound(_)
    ));
}

#[test]
fn sql_transaction_commit_rollback_and_rebegin() {
    let (_temp, db, mut session) = open_sql_fixture(2);
    create_users(&mut session);

    assert_sql_error_without_panic(|| session.commit());
    assert_sql_error_without_panic(|| session.rollback());

    session.begin().expect("begin commit transaction");
    insert_user(&mut session, 1, "committed", None, true, None);
    session.commit().expect("commit");

    let observer = db.sql("app").unwrap();
    let mut observer = observer;
    assert_eq!(
        observer
            .query_as::<User>("SELECT * FROM users", &[])
            .unwrap()
            .len(),
        1
    );
    drop(observer);

    session.begin().expect("begin rollback transaction");
    insert_user(&mut session, 2, "rolled-back", None, true, None);
    session.rollback().expect("rollback");
    assert!(
        session
            .query_opt::<User>("SELECT * FROM users WHERE id = ?", &[2_i64.into()])
            .unwrap()
            .is_none()
    );

    session.begin().expect("begin nested transaction attempt");
    assert_sql_error_without_panic(|| {
        insert_user(&mut session, 3, "nested", None, true, None);
        session.begin()
    });
    session
        .rollback()
        .expect("rollback after rejected nested begin");

    session.begin().expect("rebegin after rollback");
    insert_user(&mut session, 4, "reopened", None, true, None);
    session.commit().expect("commit reopened transaction");

    let rows = session
        .query_as::<User>("SELECT * FROM users ORDER BY id", &[])
        .unwrap();
    assert_eq!(
        rows.iter().map(|user| user.id).collect::<Vec<_>>(),
        vec![1, 4]
    );
}

#[test]
fn sql_savepoint_partial_rollback_release_and_missing_name() {
    let (_temp, _db, mut session) = open_sql_fixture(1);
    create_users(&mut session);

    assert_sql_error_without_panic(|| session.savepoint("outside"));
    session.begin().expect("begin savepoint transaction");
    insert_user(&mut session, 1, "before", None, true, None);
    session.savepoint("s1").expect("create savepoint");
    insert_user(&mut session, 2, "discarded", None, true, None);
    session.rollback_to("s1").expect("rollback to savepoint");
    assert!(
        session
            .query_opt::<User>("SELECT * FROM users WHERE id = ?", &[2_i64.into()])
            .unwrap()
            .is_none()
    );

    insert_user(&mut session, 3, "after", None, true, None);
    session.release_savepoint("s1").expect("release savepoint");
    assert_sql_error_without_panic(|| session.rollback_to("s1"));
    assert_sql_error_without_panic(|| session.rollback_to("missing"));
    session.commit().expect("commit after savepoint");

    let rows = session
        .query_as::<User>("SELECT * FROM users ORDER BY id", &[])
        .unwrap();
    assert_eq!(
        rows.iter().map(|user| user.id).collect::<Vec<_>>(),
        vec![1, 3]
    );
}

#[test]
fn sql_invalid_sql_and_bind_errors_return_without_panicking() {
    let (_temp, _db, mut session) = open_sql_fixture(1);
    create_users(&mut session);
    insert_user(&mut session, 1, "safe", None, true, None);

    for sql in [
        "",
        "SELEC * FROM users",
        "SELECT FROM users",
        "SELECT * FROM users WHERE id = ?",
        "SELECT * FROM users WHERE id = ? AND name = $1",
        "SELECT * FROM table_that_does_not_exist",
        "UPDATE users SET missing_column = 1",
        "this is not sql",
    ] {
        assert_sql_error_without_panic(|| session.execute(sql, &[]));
    }

    assert_sql_error_without_panic(|| session.query("SELECT * FROM users WHERE id = ?", &[]));
    assert_sql_error_without_panic(|| {
        session.query(
            "SELECT * FROM users WHERE id = ?",
            &[1_i64.into(), 2_i64.into()],
        )
    });
    assert_sql_error_without_panic(|| {
        session.execute(
            "INSERT INTO users (id, name, active) VALUES (?, ?, ?)",
            &[1_i64.into(), "duplicate".into()],
        )
    });
    assert_sql_error_without_panic(|| {
        session.execute(
            "INSERT INTO users (id, name, active) VALUES (?, ?, ?)",
            &[2_i64.into(), "extra".into(), true.into(), 4_i64.into()],
        )
    });

    let rows = session.query("SELECT id FROM users", &[]).unwrap();
    assert_eq!(
        ids(&rows.rows),
        vec![1],
        "failed statements must not mutate data"
    );
}

#[test]
fn sql_null_comparisons_and_in_lists_follow_three_valued_logic() {
    let (_temp, _db, mut session) = open_sql_fixture(2);
    create_users(&mut session);
    insert_user(&mut session, 1, "null", None, true, None);
    insert_user(&mut session, 2, "value", Some("x"), true, None);

    for sql in [
        "SELECT id FROM users WHERE nickname = NULL",
        "SELECT id FROM users WHERE nickname <> NULL",
        "SELECT id FROM users WHERE nickname = ?",
        "SELECT id FROM users WHERE nickname <> ?",
    ] {
        let params = if sql.contains('?') {
            vec![SqlValue::Null]
        } else {
            Vec::new()
        };
        assert!(session.query(sql, &params).unwrap().rows.is_empty());
    }

    assert_eq!(
        ids(&session
            .query("SELECT id FROM users WHERE nickname IS NULL", &[])
            .unwrap()
            .rows),
        vec![1]
    );
    assert_eq!(
        ids(&session
            .query("SELECT id FROM users WHERE nickname IS NOT NULL", &[])
            .unwrap()
            .rows),
        vec![2]
    );

    let literal_in = session
        .query("SELECT id FROM users WHERE nickname IN (NULL, 'x')", &[])
        .unwrap();
    assert_eq!(ids(&literal_in.rows), vec![2]);
    let literal_not_in = session
        .query(
            "SELECT id FROM users WHERE nickname NOT IN (NULL, 'x')",
            &[],
        )
        .unwrap();
    assert!(literal_not_in.rows.is_empty());

    let bound_in = session
        .query(
            "SELECT id FROM users WHERE nickname IN (?, ?)",
            &[SqlValue::Null, "x".into()],
        )
        .unwrap();
    assert_eq!(ids(&bound_in.rows), vec![2]);
    let bound_not_in = session
        .query(
            "SELECT id FROM users WHERE nickname NOT IN (?, ?)",
            &[SqlValue::Null, "x".into()],
        )
        .unwrap();
    assert!(bound_not_in.rows.is_empty());

    assert_eq!(
        ids(&session
            .query("SELECT id FROM users WHERE nickname < 'z'", &[])
            .unwrap()
            .rows),
        vec![2]
    );
    assert!(
        session
            .query("SELECT id FROM users WHERE nickname <> 'x'", &[])
            .unwrap()
            .rows
            .is_empty()
    );
}

#[test]
fn sql_insert_rejects_duplicate_primary_keys_without_overwrite() {
    let (_temp, _db, mut session) = open_sql_fixture(2);
    session
        .execute("CREATE TABLE pk_rows (id INT PRIMARY KEY, value TEXT)", &[])
        .unwrap();
    session
        .execute("INSERT INTO pk_rows VALUES (1, 'original')", &[])
        .unwrap();

    assert!(matches!(
        session.execute("INSERT INTO pk_rows VALUES (1, 'overwrite')", &[]),
        Err(SqlError::Constraint(_))
    ));
    assert_eq!(
        session
            .query("SELECT value FROM pk_rows WHERE id = 1", &[])
            .unwrap()
            .rows[0]
            .get::<String>("value")
            .unwrap(),
        "original"
    );

    assert!(matches!(
        session.execute(
            "INSERT INTO pk_rows VALUES (2, 'first'), (2, 'duplicate')",
            &[],
        ),
        Err(SqlError::Constraint(_))
    ));
    assert!(
        session
            .query("SELECT value FROM pk_rows WHERE id = 2", &[])
            .unwrap()
            .rows
            .is_empty()
    );

    assert!(matches!(
        session.execute(
            "INSERT INTO pk_rows VALUES (2, 'new'), (1, 'existing')",
            &[],
        ),
        Err(SqlError::Constraint(_))
    ));
    assert!(
        session
            .query("SELECT value FROM pk_rows WHERE id = 2", &[])
            .unwrap()
            .rows
            .is_empty(),
        "multi-row INSERT 预检失败时不得写入前序行"
    );

    session.begin().unwrap();
    assert!(matches!(
        session.execute("INSERT INTO pk_rows VALUES (1, 'txn-overwrite')", &[]),
        Err(SqlError::Constraint(_))
    ));
    session.rollback().unwrap();

    session.begin().unwrap();
    session
        .execute("INSERT INTO pk_rows VALUES (3, 'txn-first')", &[])
        .unwrap();
    assert!(matches!(
        session.execute("INSERT INTO pk_rows VALUES (3, 'txn-duplicate')", &[]),
        Err(SqlError::Constraint(_))
    ));
    session.rollback().unwrap();
    assert!(
        session
            .query("SELECT value FROM pk_rows WHERE id = 3", &[])
            .unwrap()
            .rows
            .is_empty()
    );
}

#[test]
fn sql_transaction_allows_delete_then_reinsert_same_primary_key() {
    let (_temp, _db, mut session) = open_sql_fixture(2);
    session
        .execute(
            "CREATE TABLE reinsert (id INT PRIMARY KEY, value TEXT)",
            &[],
        )
        .unwrap();
    session
        .execute("INSERT INTO reinsert VALUES (1, 'original')", &[])
        .unwrap();

    session.begin().unwrap();
    session
        .execute("DELETE FROM reinsert WHERE id = 1", &[])
        .unwrap();
    session
        .execute("INSERT INTO reinsert VALUES (1, 'replacement')", &[])
        .unwrap();
    session.commit().unwrap();
    assert_eq!(
        session
            .query("SELECT value FROM reinsert WHERE id = 1", &[])
            .unwrap()
            .rows[0]
            .get::<String>("value")
            .unwrap(),
        "replacement"
    );

    session.begin().unwrap();
    session
        .execute("INSERT INTO reinsert VALUES (2, 'first')", &[])
        .unwrap();
    session
        .execute("DELETE FROM reinsert WHERE id = 2", &[])
        .unwrap();
    session
        .execute("INSERT INTO reinsert VALUES (2, 'second')", &[])
        .unwrap();
    session.commit().unwrap();
    assert_eq!(
        session
            .query("SELECT value FROM reinsert WHERE id = 2", &[])
            .unwrap()
            .rows[0]
            .get::<String>("value")
            .unwrap(),
        "second"
    );
}

#[test]
fn sql_transaction_allows_reusing_released_unique_key() {
    let (_temp, _db, mut session) = open_sql_fixture(2);
    session
        .execute(
            "CREATE TABLE unique_rows (id INT PRIMARY KEY, email TEXT UNIQUE)",
            &[],
        )
        .unwrap();
    session
        .execute("INSERT INTO unique_rows VALUES (1, 'a@example.com')", &[])
        .unwrap();

    session.begin().unwrap();
    session
        .execute("DELETE FROM unique_rows WHERE id = 1", &[])
        .unwrap();
    session
        .execute("INSERT INTO unique_rows VALUES (2, 'a@example.com')", &[])
        .unwrap();
    session.commit().unwrap();
    assert_eq!(
        session
            .query(
                "SELECT id FROM unique_rows WHERE email = 'a@example.com'",
                &[]
            )
            .unwrap()
            .rows[0]
            .get::<i64>("id")
            .unwrap(),
        2
    );
}

#[test]
fn sql_query_rejects_writes_before_side_effects_and_set_is_unsupported() {
    let (_temp, _db, mut session) = open_sql_fixture(1);
    session
        .execute("CREATE TABLE guarded (id INT PRIMARY KEY, value TEXT)", &[])
        .unwrap();

    assert!(matches!(
        session.query("INSERT INTO guarded VALUES (1, 'wrong-api')", &[]),
        Err(SqlError::TypeConversion(_))
    ));
    assert_eq!(
        session
            .query("SELECT COUNT(*) FROM guarded", &[])
            .unwrap()
            .rows[0]
            .get_at::<i64>(0)
            .unwrap(),
        0
    );

    session
        .execute("INSERT INTO guarded VALUES (1, 'safe')", &[])
        .unwrap();
    assert!(matches!(
        session.query("UPDATE guarded SET value = 'wrong' WHERE id = 1", &[]),
        Err(SqlError::TypeConversion(_))
    ));
    assert!(matches!(
        session.query("DELETE FROM guarded WHERE id = 1", &[]),
        Err(SqlError::TypeConversion(_))
    ));
    assert_eq!(
        session
            .query("SELECT value FROM guarded WHERE id = 1", &[])
            .unwrap()
            .rows[0]
            .get::<String>("value")
            .unwrap(),
        "safe"
    );
    assert!(matches!(
        session.execute("SET sql_mode = 'anything'", &[]),
        Err(SqlError::Unsupported(_))
    ));
}

#[test]
fn sql_sessions_observe_recreated_table_schema() {
    let (_temp, db, mut first) = open_sql_fixture(1);
    first
        .execute(
            "CREATE TABLE changing (id INT PRIMARY KEY, old_value TEXT)",
            &[],
        )
        .unwrap();
    let mut second = db.sql("app").unwrap();
    assert_eq!(
        second
            .query("SELECT old_value FROM changing", &[])
            .unwrap()
            .columns[0]
            .name,
        "old_value"
    );

    first.execute("DROP TABLE changing", &[]).unwrap();
    first
        .execute(
            "CREATE TABLE changing (id INT PRIMARY KEY, replacement TEXT)",
            &[],
        )
        .unwrap();
    second
        .execute("INSERT INTO changing VALUES (1, 'new')", &[])
        .unwrap();
    let result = second
        .query("SELECT replacement FROM changing", &[])
        .unwrap();
    assert_eq!(result.columns[0].name, "replacement");
    assert_eq!(result.rows[0].get::<String>("replacement").unwrap(), "new");
}

#[test]
fn sql_count_distinct_normalizes_float_zero() {
    let (_temp, _db, mut session) = open_sql_fixture(1);
    session
        .execute("CREATE TABLE floats (id INT PRIMARY KEY, value FLOAT)", &[])
        .unwrap();
    session
        .execute("INSERT INTO floats VALUES (1, 0.0), (2, -0.0)", &[])
        .unwrap();
    let result = session
        .query("SELECT COUNT(DISTINCT value) FROM floats", &[])
        .unwrap();
    assert_eq!(result.rows[0].get_at::<i64>(0).unwrap(), 1);
}

#[test]
fn sql_execute_script_reports_query_and_exec_outputs() {
    let (_temp, _db, mut session) = open_sql_fixture(1);
    let outputs = session
        .execute_script(
            "CREATE TABLE scripted (id INT PRIMARY KEY, value TEXT);\
             INSERT INTO scripted (id, value) VALUES (1, 'ok');\
             SELECT id, value FROM scripted WHERE id = 1;",
        )
        .expect("execute_script");
    assert_eq!(outputs.len(), 3);
    assert!(matches!(outputs[0], SqlOutput::Exec(_)));
    assert!(matches!(
        outputs[1],
        SqlOutput::Exec(ExecResult { affected: 1, .. })
    ));
    match &outputs[2] {
        SqlOutput::Query(result) => {
            assert_eq!(result.rows.len(), 1);
            assert_eq!(result.rows[0].get::<String>("value").unwrap(), "ok");
        }
        other => panic!("expected query output, got {other:?}"),
    }
}

#[test]
fn sql_async_api_matches_sync_results() {
    let (_temp, _db, mut session) = open_sql_fixture(2);
    create_users(&mut session);

    let inserted = pollster::block_on(session.execute_async(
        "INSERT INTO users (id, name, nickname, active, score) VALUES (?, ?, ?, ?, ?)",
        &[
            1_i64.into(),
            "async".into(),
            Option::<String>::None.into(),
            true.into(),
            2.5_f64.into(),
        ],
    ))
    .expect("async INSERT");
    assert_eq!(inserted.affected, 1);

    let sql = "SELECT id, name, nickname, active, score FROM users WHERE id = ?";
    let sync = session.query(sql, &[1_i64.into()]).unwrap();
    let async_result = pollster::block_on(session.query_async(sql, &[1_i64.into()])).unwrap();
    assert_eq!(async_result, sync);

    let sync_models = session.query_as::<User>(sql, &[1_i64.into()]).unwrap();
    let async_models =
        pollster::block_on(session.query_as_async::<User>(sql, &[1_i64.into()])).unwrap();
    assert_eq!(async_models, sync_models);

    let updated = pollster::block_on(session.execute_async(
        "UPDATE users SET score = ? WHERE id = ?",
        &[9.5_f64.into(), 1_i64.into()],
    ))
    .expect("async UPDATE");
    assert_eq!(updated.affected, 1);
    assert_eq!(
        session
            .query_one::<User>(sql, &[1_i64.into()])
            .unwrap()
            .score,
        Some(9.5)
    );
}

#[test]
fn sql_multi_shard_data_survives_close_and_reopen() {
    let (temp, db, mut session) = open_sql_fixture(4);
    create_users(&mut session);
    for id in 1..=24_i64 {
        insert_user(
            &mut session,
            id,
            &format!("user-{id:02}"),
            if id % 3 == 0 { None } else { Some("nick") },
            id % 2 == 0,
            Some(id as f64),
        );
    }
    db.flush().expect("flush before close");
    drop(session);
    db.close().expect("close multi-shard database");

    let mut options = nexusdb::EmbeddedOptions::new(temp.path());
    options.num_shards = 4;
    options.io_backend = EmbeddedIoBackend::StdFs;
    let reopened = nexusdb::NexusDb::open(options).expect("reopen multi-shard database");
    let mut session = reopened.sql("app").expect("reopen SQL session");
    let users = session
        .query_as::<User>("SELECT * FROM users ORDER BY id", &[])
        .unwrap();
    assert_eq!(users.len(), 24);
    assert_eq!(
        users.iter().map(|user| user.id).collect::<Vec<_>>(),
        (1..=24).collect::<Vec<_>>()
    );
    assert_eq!(users[2].nickname, None);
    assert_eq!(users[23].score, Some(24.0));
    drop(session);
    reopened.close().expect("close reopened database");
}
