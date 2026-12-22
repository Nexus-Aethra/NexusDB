use super::*;

#[test]
fn orm_query_builder_filters_order_page_and_predicates() {
    let (_temp, _db, mut session) = open_sql_fixture(3);
    seed_users(&mut session);

    let page = OrmUser::find(&mut session)
        .filter(OrmUser::ACTIVE.eq(true))
        .order_by(OrmUser::ID.desc())
        .limit(2)
        .offset(1)
        .all(&mut session)
        .expect("filtered ordered page");
    assert_eq!(
        page.iter().map(|user| user.id).collect::<Vec<_>>(),
        vec![4, 2]
    );

    let null_rows = OrmUser::find(&mut session)
        .filter(OrmUser::NICKNAME.is_null())
        .order_by(OrmUser::ID.asc())
        .all(&mut session)
        .unwrap();
    assert_eq!(
        null_rows.iter().map(|user| user.id).collect::<Vec<_>>(),
        vec![1, 3, 5]
    );

    let empty_in = OrmUser::find(&mut session)
        .filter(OrmUser::ID.in_(Vec::<i64>::new()))
        .all(&mut session)
        .unwrap();
    assert!(empty_in.is_empty());

    let or_rows = OrmUser::find(&mut session)
        .filter(OrmUser::ID.eq(1).or(OrmUser::SCORE.gt(Some(5.0))))
        .order_by(OrmUser::ID.asc())
        .all(&mut session)
        .unwrap();
    assert_eq!(
        or_rows.iter().map(|user| user.id).collect::<Vec<_>>(),
        vec![1, 6]
    );
}

#[test]
fn orm_query_builder_in_predicate() {
    let (_temp, _db, mut session) = open_sql_fixture(3);
    seed_users(&mut session);

    let (sql, params) = QueryBuilder::<OrmUser>::new()
        .filter(OrmUser::ID.in_([1_i64, 3, 5]))
        .build_select()
        .unwrap();
    assert!(sql.contains(r#""id" IN ($1, $2, $3)"#));
    assert_eq!(
        params,
        vec![SqlValue::Int(1), SqlValue::Int(3), SqlValue::Int(5)]
    );

    let rows = OrmUser::find(&mut session)
        .filter(OrmUser::ID.in_([1_i64, 3, 5]))
        .order_by(OrmUser::ID.asc())
        .all(&mut session)
        .unwrap();
    assert_eq!(
        rows.iter().map(|user| user.id).collect::<Vec<_>>(),
        vec![1, 3, 5]
    );
}

#[test]
fn orm_query_builder_count_ignores_order_and_pagination() {
    let (_temp, _db, mut session) = open_sql_fixture(3);
    seed_users(&mut session);

    let (sql, params) = QueryBuilder::<OrmUser>::new()
        .filter(OrmUser::ACTIVE.eq(true))
        .order_by(OrmUser::ID.desc())
        .limit(1)
        .offset(100)
        .build_count()
        .unwrap();
    assert_eq!(
        sql,
        r#"SELECT COUNT(*) FROM "orm_users" WHERE "active" = $1"#
    );
    assert!(!sql.contains("ORDER BY"));
    assert!(!sql.contains("LIMIT"));
    assert!(!sql.contains("OFFSET"));
    assert_eq!(params, vec![SqlValue::Bool(true)]);

    let count = OrmUser::find(&mut session)
        .filter(OrmUser::ACTIVE.eq(true))
        .order_by(OrmUser::ID.desc())
        .limit(1)
        .offset(100)
        .count(&mut session)
        .expect("count ignores order and pagination");
    assert_eq!(count, 3);

    let zero = OrmUser::find(&mut session)
        .filter(OrmUser::ID.eq(999_i64))
        .count(&mut session)
        .unwrap();
    assert_eq!(zero, 0);
}

#[test]
fn orm_query_builder_chain_order_and_parameter_rendering() {
    let first = QueryBuilder::<OrmUser>::new()
        .filter(OrmUser::ACTIVE.eq(true))
        .order_by(OrmUser::ID.desc())
        .limit(2)
        .offset(1)
        .build_select()
        .unwrap();
    let reordered = QueryBuilder::<OrmUser>::new()
        .offset(1)
        .limit(2)
        .order_by(OrmUser::ID.desc())
        .filter(OrmUser::ACTIVE.eq(true))
        .build_select()
        .unwrap();
    assert_eq!(first, reordered);
    assert_eq!(
        first.1,
        vec![SqlValue::Bool(true), SqlValue::Int(2), SqlValue::Int(1)]
    );

    let condition = OrmUser::ID
        .ge(2_i64)
        .and(OrmUser::NAME.eq("user-2".to_owned()));
    let (sql, params) = condition.to_sql().unwrap();
    assert_eq!(sql, "(\"id\" >= ? AND \"name\" = ?)");
    assert_eq!(
        params,
        vec![SqlValue::Int(2), SqlValue::Str("user-2".into())]
    );

    assert!(matches!(
        QueryBuilder::<OrmUser>::new()
            .limit(u64::from(u32::MAX) + 1)
            .build_select(),
        Err(SqlError::Bind(_))
    ));
    assert!(matches!(
        QueryBuilder::<OrmUser>::new()
            .offset(u64::from(u32::MAX) + 1)
            .build_select(),
        Err(SqlError::Bind(_))
    ));
    assert!(
        Column::<i64>::new("bad\0column")
            .eq(1_i64)
            .to_sql()
            .is_err()
    );
}

#[test]
fn orm_query_builder_one_and_find_by_id_contracts() {
    let (_temp, _db, mut session) = open_sql_fixture(1);
    seed_users(&mut session);

    let one = OrmUser::find(&mut session)
        .filter(OrmUser::ID.eq(3_i64))
        .one(&mut session)
        .unwrap();
    assert_eq!(one.id, 3);
    assert!(
        OrmUser::find(&mut session)
            .filter(OrmUser::ID.eq(999_i64))
            .one(&mut session)
            .is_err()
    );

    assert_eq!(
        OrmUser::find_by_id(&mut session, 2_i64)
            .unwrap()
            .unwrap()
            .id,
        2
    );
    assert!(
        OrmUser::find_by_id(&mut session, 999_i64)
            .unwrap()
            .is_none()
    );
}
