use super::*;

/// ORM 与 SQL 双路径一致性：CRUD、唯一约束、事务回滚/提交与重开持久化.
#[test]
fn embedded_orm_sql_parity_constraints_and_persistence() {
    // 普通 UNIQUE 为 shard 本地约束 (v1 边界): 用单 shard 验证唯一性语义.
    let (temp, db, mut session) = open_sql_fixture(1);
    session
        .execute(
            "CREATE TABLE accounts (\
                id INT PRIMARY KEY,\
                email TEXT NOT NULL UNIQUE,\
                name TEXT NOT NULL,\
                balance FLOAT NOT NULL,\
                active BOOLEAN NOT NULL,\
                note TEXT\
            )",
            &[],
        )
        .unwrap();

    assert_eq!(
        Account::create(
            &mut session,
            active_account(
                1,
                "a@example.com",
                "alice",
                10.0,
                true,
                FieldState::Set(Some("vip".into())),
            ),
        )
        .unwrap()
        .affected,
        1
    );
    assert_eq!(
        Account::create(
            &mut session,
            active_account(2, "b@example.com", "bob", 20.0, false, FieldState::Unset,),
        )
        .unwrap()
        .affected,
        1
    );
    assert_eq!(
        Account::create(
            &mut session,
            active_account(3, "c@example.com", "carol", 30.0, true, FieldState::NotSet,),
        )
        .unwrap()
        .affected,
        1
    );

    // ORM 写入 -> SQL 可见；FieldState::Unset/NotSet 都落为 NULL.
    assert_eq!(count(&mut session, "accounts"), 3);
    assert_eq!(
        session
            .query(
                "SELECT COUNT(*) AS nulls FROM accounts WHERE note IS NULL",
                &[]
            )
            .unwrap()
            .rows[0]
            .get::<i64>("nulls")
            .unwrap(),
        2
    );

    // ORM 查询构造器.
    let active_desc = Account::find(&mut session)
        .filter(Account::ACTIVE.eq(true))
        .order_by(Account::ID.desc())
        .limit(2)
        .all(&mut session)
        .unwrap();
    assert_eq!(
        active_desc.iter().map(|a| a.id).collect::<Vec<_>>(),
        vec![3, 1]
    );
    assert_eq!(
        Account::find(&mut session)
            .filter(Account::ACTIVE.eq(true))
            .count(&mut session)
            .unwrap(),
        2
    );
    let bob = Account::find_by_id(&mut session, 2_i64)
        .unwrap()
        .expect("account 2");
    assert_eq!(bob.name, "bob");
    assert_eq!(bob.note, None);

    // ORM 更新 -> SQL 可见.
    let mut update = Account::find_by_id(&mut session, 1_i64)
        .unwrap()
        .expect("account 1")
        .into_active();
    update.balance = FieldState::Set(100.0);
    update.note = FieldState::Unset;
    update.name = FieldState::NotSet;
    assert_eq!(Account::update(&mut session, update).unwrap().affected, 1);
    let row1 = raw_query_one::<Account>(
        &mut session,
        "SELECT * FROM accounts WHERE id = ?",
        &[1_i64.into()],
    )
    .unwrap();
    assert_eq!(row1.name, "alice", "NotSet 字段必须保持原值");
    assert_eq!(row1.balance, 100.0);
    assert_eq!(row1.note, None);

    // SQL 更新 -> ORM 可见.
    session
        .execute(
            "UPDATE accounts SET name = 'bobby', active = TRUE WHERE id = 2",
            &[],
        )
        .unwrap();
    let bob = Account::find_by_id(&mut session, 2_i64)
        .unwrap()
        .expect("account 2 updated");
    assert_eq!(bob.name, "bobby");
    assert!(bob.active);

    // 唯一约束与主键约束: 失败写入不得改变数据.
    assert!(matches!(
        Account::create(
            &mut session,
            active_account(
                99,
                "b@example.com",
                "dup-email",
                1.0,
                true,
                FieldState::Unset,
            ),
        ),
        Err(SqlError::Constraint(_))
    ));
    assert!(matches!(
        Account::create(
            &mut session,
            active_account(1, "new@example.com", "dup-pk", 1.0, true, FieldState::Unset,),
        ),
        Err(SqlError::Constraint(_))
    ));
    assert_eq!(count(&mut session, "accounts"), 3);

    // ORM 事务 helper: 失败回滚、成功提交.
    let rollback_error = transaction(&mut session, |tx| -> Result<(), SqlError> {
        Account::create(
            tx,
            active_account(
                50,
                "rolled@example.com",
                "rolled",
                1.0,
                true,
                FieldState::Unset,
            ),
        )?;
        Err(SqlError::Internal("force rollback".into()))
    })
    .unwrap_err();
    assert!(rollback_error.to_string().contains("force rollback"));
    assert!(
        raw_query_opt::<Account>(
            &mut session,
            "SELECT * FROM accounts WHERE id = ?",
            &[50_i64.into()]
        )
        .unwrap()
        .is_none()
    );

    transaction(&mut session, |tx| -> Result<(), SqlError> {
        Account::create(
            tx,
            active_account(4, "d@example.com", "dave", 40.0, true, FieldState::Unset),
        )?;
        Ok(())
    })
    .unwrap();
    assert_eq!(count(&mut session, "accounts"), 4);
    let rows =
        raw_query::<Account>(&mut session, "SELECT * FROM accounts ORDER BY id ASC", &[]).unwrap();
    assert_eq!(
        rows.iter().map(|a| a.id).collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );

    // ORM 删除 -> SQL 不可见.
    let carol = Account::find_by_id(&mut session, 3_i64)
        .unwrap()
        .expect("account 3");
    assert_eq!(
        Account::delete(&mut session, carol.into_active())
            .unwrap()
            .affected,
        1
    );
    assert_eq!(count(&mut session, "accounts"), 3);
    assert!(
        raw_query_opt::<Account>(
            &mut session,
            "SELECT * FROM accounts WHERE id = ?",
            &[3_i64.into()]
        )
        .unwrap()
        .is_none()
    );

    // 重开后 ORM/SQL 仍一致, 唯一约束仍生效.
    db.flush().expect("flush before close");
    drop(session);
    db.close().expect("close database");

    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = 1;
    options.io_backend = EmbeddedIoBackend::StdFs;
    let reopened = NexusDb::open(options).expect("reopen database");
    let mut session = reopened.sql("app").expect("reopen SQL session");
    let accounts = Account::find(&mut session)
        .order_by(Account::ID.asc())
        .all(&mut session)
        .unwrap();
    assert_eq!(
        accounts.iter().map(|a| a.id).collect::<Vec<_>>(),
        vec![1, 2, 4]
    );
    assert_eq!(accounts[0].balance, 100.0);
    assert_eq!(accounts[0].note, None);
    assert_eq!(accounts[1].name, "bobby");
    assert!(accounts[1].active);
    assert_eq!(count(&mut session, "accounts"), 3);
    assert!(matches!(
        Account::create(
            &mut session,
            active_account(
                100,
                "a@example.com",
                "dup-after-reopen",
                1.0,
                true,
                FieldState::Unset,
            ),
        ),
        Err(SqlError::Constraint(_))
    ));

    drop(session);
    reopened.close().expect("close reopened database");
}
