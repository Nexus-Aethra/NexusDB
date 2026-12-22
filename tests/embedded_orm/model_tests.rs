use super::*;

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
