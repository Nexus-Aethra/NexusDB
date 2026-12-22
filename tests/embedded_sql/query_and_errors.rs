use super::*;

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
