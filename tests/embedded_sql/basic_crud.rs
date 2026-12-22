use super::*;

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
