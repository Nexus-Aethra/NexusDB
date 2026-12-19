use nexusdb::orm::{
    ActiveModel, Column, Condition, FieldState, FromRow, Model, QueryBuilder, Row, SqlError,
    SqlSession, SqlValue, ToActiveModel, raw_execute, raw_query, raw_query_one, raw_query_opt,
    transaction,
};

mod common;

use common::open_sql_fixture;

#[derive(Debug, Clone, PartialEq, Model)]
#[model(table = "orm_users")]
struct OrmUser {
    #[model(primary_key)]
    id: i64,
    name: String,
    nickname: Option<String>,
    active: bool,
    score: Option<f64>,
}

impl FromRow for OrmUser {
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

#[derive(Debug, Clone, PartialEq, Model)]
#[model(table = "auto_users")]
struct AutoUser {
    #[model(primary_key, auto_increment)]
    id: i64,
    #[model(unique)]
    email: String,
}

impl FromRow for AutoUser {
    fn from_row(row: &Row) -> Result<Self, SqlError> {
        Ok(Self {
            id: row.get("id")?,
            email: row.get("email")?,
        })
    }
}

fn create_orm_table(session: &mut SqlSession) {
    session
        .execute(
            "CREATE TABLE orm_users (\
                id INT PRIMARY KEY,\
                name TEXT NOT NULL,\
                nickname TEXT,\
                active BOOLEAN NOT NULL,\
                score FLOAT\
            )",
            &[],
        )
        .expect("create ORM table");
}

fn active_user(
    id: i64,
    name: &str,
    nickname: Option<&str>,
    active: bool,
    score: Option<f64>,
) -> OrmUserActiveModel {
    OrmUserActiveModel {
        id: FieldState::Set(id),
        name: FieldState::Set(name.to_owned()),
        nickname: nickname
            .map(|value| FieldState::Set(Some(value.to_owned())))
            .unwrap_or(FieldState::Unset),
        active: FieldState::Set(active),
        score: score
            .map(|value| FieldState::Set(Some(value)))
            .unwrap_or(FieldState::Unset),
    }
}

fn id_only(id: i64) -> OrmUserActiveModel {
    OrmUserActiveModel {
        id: FieldState::Set(id),
        name: FieldState::NotSet,
        nickname: FieldState::NotSet,
        active: FieldState::NotSet,
        score: FieldState::NotSet,
    }
}

fn seed_users(session: &mut SqlSession) {
    create_orm_table(session);
    for id in 1..=6_i64 {
        let result = OrmUser::create(
            session,
            active_user(
                id,
                &format!("user-{id}"),
                (id % 2 == 0).then_some("even"),
                id % 2 == 0,
                Some(id as f64),
            ),
        )
        .expect("create ORM user");
        assert_eq!(result.affected, 1);
    }
}

#[test]
fn orm_derive_metadata_and_default_active_model() {
    assert_eq!(AutoUser::TABLE, "auto_users");
    assert_eq!(AutoUser::PRIMARY_KEY, "id");
    assert_eq!(AutoUser::COLUMNS, &["id", "email"]);
    assert_eq!(AutoUser::UNIQUE_COLUMNS, &["email"]);
    assert_eq!(
        <AutoUserActiveModel as ActiveModel>::AUTO_INCREMENT_COLUMNS,
        &["id"]
    );

    let empty = AutoUserActiveModel::default();
    assert!(empty.id.is_not_set());
    assert!(empty.email.is_not_set());

    let active = AutoUser {
        id: 7,
        email: "a@example.com".to_owned(),
    }
    .into_active();
    assert_eq!(active.id.as_ref(), Some(&7));
    assert_eq!(
        active.email.as_ref().map(String::as_str),
        Some("a@example.com")
    );
}

#[test]
fn orm_model_derive_and_active_model_crud() {
    let (_temp, _db, mut session) = open_sql_fixture(2);
    create_orm_table(&mut session);

    assert_eq!(OrmUser::TABLE, "orm_users");
    assert_eq!(OrmUser::PRIMARY_KEY, "id");
    assert_eq!(
        OrmUser::COLUMNS,
        &["id", "name", "nickname", "active", "score"]
    );
    assert_eq!(OrmUser::ID.name(), "id");

    let created = OrmUser::create(
        &mut session,
        active_user(1, "alice", Some("al"), true, Some(10.5)),
    )
    .expect("ActiveModel insert through Model::create");
    assert_eq!(created.affected, 1);

    let fetched = OrmUser::find_by_id(&mut session, 1_i64)
        .expect("find_by_id existing")
        .expect("existing row");
    assert_eq!(fetched.name, "alice");
    assert_eq!(fetched.nickname.as_deref(), Some("al"));

    let mut update = fetched.into_active();
    update.name = FieldState::Set("alice-updated".to_owned());
    update.nickname = FieldState::Unset;
    update.score = FieldState::NotSet;
    let updated = OrmUser::update(&mut session, update).expect("ActiveModel update");
    assert_eq!(updated.affected, 1);

    let fetched = raw_query_one::<OrmUser>(
        &mut session,
        "SELECT * FROM orm_users WHERE id = ?",
        &[1_i64.into()],
    )
    .expect("query updated row");
    assert_eq!(fetched.name, "alice-updated");
    assert_eq!(fetched.nickname, None);
    assert_eq!(fetched.score, Some(10.5));

    let deleted = OrmUser::delete(&mut session, fetched.into_active()).expect("ActiveModel delete");
    assert_eq!(deleted.affected, 1);
    assert!(
        raw_query_opt::<OrmUser>(
            &mut session,
            "SELECT * FROM orm_users WHERE id = ?",
            &[1_i64.into()],
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn orm_active_model_field_state_distinguishes_null_and_omitted() {
    let (_temp, _db, mut session) = open_sql_fixture(1);
    create_orm_table(&mut session);

    let mut explicit_null = active_user(1, "null", None, false, None);
    explicit_null.nickname = FieldState::Unset;
    explicit_null.score = FieldState::Unset;
    OrmUser::create(&mut session, explicit_null).unwrap();

    let mut omitted = active_user(2, "omitted", Some("ignored"), true, Some(2.0));
    omitted.nickname = FieldState::NotSet;
    omitted.score = FieldState::NotSet;
    OrmUser::create(&mut session, omitted).unwrap();

    let rows = OrmUser::find(&mut session)
        .order_by(OrmUser::ID.asc())
        .all(&mut session)
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].nickname, None);
    assert_eq!(rows[0].score, None);
    assert_eq!(rows[1].nickname, None);
    assert_eq!(rows[1].score, None);
}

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

#[test]
fn orm_active_model_rejects_invalid_writes_without_panicking() {
    let (_temp, _db, mut session) = open_sql_fixture(1);
    create_orm_table(&mut session);

    let empty = OrmUserActiveModel {
        id: FieldState::NotSet,
        name: FieldState::NotSet,
        nickname: FieldState::NotSet,
        active: FieldState::NotSet,
        score: FieldState::NotSet,
    };
    assert!(matches!(
        OrmUser::create(&mut session, empty),
        Err(SqlError::Bind(_))
    ));
    assert!(matches!(
        OrmUser::update(&mut session, id_only(1)),
        Err(SqlError::Bind(_))
    ));

    let mut missing_pk = id_only(1);
    missing_pk.id = FieldState::NotSet;
    assert!(matches!(
        OrmUser::delete(&mut session, missing_pk),
        Err(SqlError::Bind(_))
    ));
}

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
