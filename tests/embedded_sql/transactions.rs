use super::*;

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
