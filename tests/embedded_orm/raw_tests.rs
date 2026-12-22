use super::*;

#[test]
fn orm_raw_helpers_and_transaction_commit_rollback() {
    let (_temp, _db, mut session) = open_sql_fixture(2);
    raw_execute(
        &mut session,
        "CREATE TABLE orm_users (id INT PRIMARY KEY, name TEXT NOT NULL, nickname TEXT, active BOOLEAN NOT NULL, score FLOAT)",
        &[],
    )
    .unwrap();

    let rollback_error = transaction(&mut session, |tx| -> Result<(), SqlError> {
        OrmUser::create(tx, active_user(1, "rolled-back", None, true, None))?;
        Err(SqlError::Internal("force rollback".into()))
    })
    .unwrap_err();
    assert!(rollback_error.to_string().contains("force rollback"));
    assert!(
        OrmUser::find(&mut session)
            .all(&mut session)
            .unwrap()
            .is_empty()
    );

    transaction(&mut session, |tx| {
        OrmUser::create(tx, active_user(2, "committed", Some("c"), true, Some(2.0)))?;
        Ok(())
    })
    .unwrap();

    let rows = raw_query::<OrmUser>(
        &mut session,
        "SELECT * FROM orm_users WHERE id = ?",
        &[2_i64.into()],
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].name, "committed");
    assert_eq!(
        raw_query_one::<OrmUser>(
            &mut session,
            "SELECT * FROM orm_users WHERE id = ?",
            &[2_i64.into()],
        )
        .unwrap()
        .id,
        2
    );
    assert!(
        raw_query_opt::<OrmUser>(
            &mut session,
            "SELECT * FROM orm_users WHERE id = ?",
            &[99_i64.into()],
        )
        .unwrap()
        .is_none()
    );

    let deleted = OrmUser::find(&mut session)
        .filter(OrmUser::ID.eq(2_i64))
        .delete(&mut session)
        .unwrap();
    assert_eq!(deleted.affected, 1);
    assert!(
        OrmUser::find(&mut session)
            .all(&mut session)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn orm_condition_boolean_precedence_and_not() {
    let condition = OrmUser::ID
        .eq(1_i64)
        .or(OrmUser::ID.eq(2_i64).and(OrmUser::ACTIVE.eq(true)))
        .not();
    let (sql, params) = condition.to_sql().unwrap();
    assert_eq!(sql, "NOT ((\"id\" = ? OR (\"id\" = ? AND \"active\" = ?)))");
    assert_eq!(
        params,
        vec![SqlValue::Int(1), SqlValue::Int(2), SqlValue::Bool(true)]
    );

    let false_condition: Condition = OrmUser::ID.in_(Vec::<i64>::new());
    assert_eq!(
        false_condition.to_sql().unwrap(),
        ("1 = 0".to_owned(), vec![])
    );
}
