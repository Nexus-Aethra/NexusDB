use super::*;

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
