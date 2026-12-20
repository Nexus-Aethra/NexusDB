//! 数据库完备性回归：约束、事务/savepoint、类型往返、ORM/SQL 一致性与重开持久化.

mod common;

use common::open_sql_fixture;
use nexusdb::orm::{
    FieldState, FromRow, Model, Row, SqlError, SqlSession, SqlValue, ToActiveModel, raw_query,
    raw_query_one, raw_query_opt, transaction,
};
use nexusdb::{EmbeddedIoBackend, EmbeddedOptions, NexusDb};

fn ids(rows: &[Row]) -> Vec<i64> {
    rows.iter().map(|row| row.get("id").expect("id")).collect()
}

fn count(session: &mut SqlSession, table: &str) -> i64 {
    session
        .query(&format!("SELECT COUNT(*) AS total FROM {table}"), &[])
        .unwrap()
        .rows[0]
        .get("total")
        .unwrap()
}

/// 嵌入式 SQL 完整生命周期：默认值/约束/查询/事务/savepoint/重开持久化.
#[test]
fn embedded_sql_full_lifecycle_constraints_transactions_and_reopen() {
    let (temp, db, mut session) = open_sql_fixture(3);
    session
        .execute(
            "CREATE TABLE items (\
                id INT PRIMARY KEY,\
                sku TEXT NOT NULL UNIQUE,\
                name TEXT NOT NULL,\
                price FLOAT,\
                active BOOLEAN NOT NULL DEFAULT TRUE,\
                stock INT DEFAULT 7,\
                note TEXT\
            )",
            &[],
        )
        .expect("create items table");

    for id in 1..=12_i64 {
        let price = if id % 4 == 0 {
            None
        } else {
            Some(id as f64 * 1.5)
        };
        let note = if id % 3 == 0 {
            None
        } else {
            Some(format!("note-{id}"))
        };
        session
            .execute(
                "INSERT INTO items (id, sku, name, price, note) VALUES (?, ?, ?, ?, ?)",
                &[
                    id.into(),
                    format!("sku-{id:02}").into(),
                    format!("item-{id:02}").into(),
                    price.into(),
                    note.into(),
                ],
            )
            .expect("insert item");
    }

    // 默认值: active 未显式写入时取 DEFAULT TRUE, stock 取 DEFAULT 7.
    let row1 = session
        .query("SELECT * FROM items WHERE id = 1", &[])
        .unwrap()
        .rows
        .remove(0);
    assert!(row1.get::<bool>("active").unwrap());
    assert_eq!(row1.get::<i64>("stock").unwrap(), 7);
    assert_eq!(row1.get::<Option<f64>>("price").unwrap(), Some(1.5));

    // NULL 与三值过滤.
    assert_eq!(
        ids(&session
            .query(
                "SELECT id FROM items WHERE price IS NULL ORDER BY id ASC",
                &[]
            )
            .unwrap()
            .rows),
        vec![4, 8, 12]
    );
    assert_eq!(
        ids(&session
            .query(
                "SELECT id FROM items WHERE id IN (2, 5, 8) AND note IS NOT NULL ORDER BY id DESC",
                &[]
            )
            .unwrap()
            .rows),
        vec![8, 5, 2]
    );
    assert_eq!(
        ids(&session
            .query(
                "SELECT id FROM items WHERE active = TRUE AND id <= 6 ORDER BY id ASC",
                &[]
            )
            .unwrap()
            .rows),
        vec![1, 2, 3, 4, 5, 6]
    );
    assert_eq!(
        ids(&session
            .query(
                "SELECT id FROM items ORDER BY price DESC, id ASC LIMIT 3 OFFSET 1",
                &[]
            )
            .unwrap()
            .rows),
        vec![10, 9, 7]
    );

    // 聚合与 DISTINCT 计数 (Embedded SQL 每次仅支持单个聚合投影).
    let total = session
        .query("SELECT COUNT(*) AS total FROM items", &[])
        .unwrap();
    assert_eq!(total.rows[0].get::<i64>("total").unwrap(), 12);
    let priced = session
        .query("SELECT COUNT(price) AS priced FROM items", &[])
        .unwrap();
    assert_eq!(priced.rows[0].get::<i64>("priced").unwrap(), 9);
    let stocks = session
        .query("SELECT COUNT(DISTINCT stock) AS stocks FROM items", &[])
        .unwrap();
    assert_eq!(stocks.rows[0].get::<i64>("stocks").unwrap(), 1);

    // 约束: 重复主键 / 唯一键 / NOT NULL 都不得破坏已有数据.
    assert!(matches!(
        session.execute(
            "INSERT INTO items (id, sku, name) VALUES (1, 'sku-x', 'dup-pk')",
            &[]
        ),
        Err(SqlError::Constraint(_))
    ));
    assert!(matches!(
        session.execute(
            "INSERT INTO items (id, sku, name) VALUES (98, 'sku-98', NULL)",
            &[]
        ),
        Err(SqlError::Constraint(_))
    ));
    assert_eq!(count(&mut session, "items"), 12);
    let row1 = session
        .query("SELECT * FROM items WHERE id = 1", &[])
        .unwrap()
        .rows
        .remove(0);
    assert_eq!(row1.get::<String>("name").unwrap(), "item-01");

    // UPDATE / DELETE.
    assert_eq!(
        session
            .execute(
                "UPDATE items SET price = 99.5, note = 'updated' WHERE id = 3",
                &[]
            )
            .unwrap()
            .affected,
        1
    );
    assert_eq!(
        session
            .execute("DELETE FROM items WHERE id = 12", &[])
            .unwrap()
            .affected,
        1
    );
    assert_eq!(count(&mut session, "items"), 11);

    // 事务: RYOW + SAVEPOINT 部分回滚 + COMMIT.
    session.begin().unwrap();
    session
        .execute(
            "INSERT INTO items (id, sku, name, price, note) VALUES (100, 'sku-100', 'txn', 100.0, 'txn-note')",
            &[],
        )
        .unwrap();
    session
        .execute("UPDATE items SET price = 1.0 WHERE id = 1", &[])
        .unwrap();
    session
        .execute("DELETE FROM items WHERE id = 2", &[])
        .unwrap();
    assert_eq!(count(&mut session, "items"), 11);
    session.savepoint("sp1").unwrap();
    session
        .execute(
            "INSERT INTO items (id, sku, name) VALUES (101, 'sku-101', 'discarded')",
            &[],
        )
        .unwrap();
    assert_eq!(count(&mut session, "items"), 12);
    session.rollback_to("sp1").unwrap();
    assert_eq!(count(&mut session, "items"), 11);
    session.commit().unwrap();

    // 全量 ROLLBACK 必须恢复事务前状态.
    session.begin().unwrap();
    session.execute("DELETE FROM items", &[]).unwrap();
    assert_eq!(count(&mut session, "items"), 0);
    session.rollback().unwrap();
    assert_eq!(count(&mut session, "items"), 11);

    // 关闭并重开: 数据、NULL、默认值、事务提交结果与唯一约束都必须保留.
    db.flush().expect("flush before close");
    drop(session);
    db.close().expect("close database");

    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = 3;
    options.io_backend = EmbeddedIoBackend::StdFs;
    let reopened = NexusDb::open(options).expect("reopen database");
    let mut session = reopened.sql("app").expect("reopen SQL session");

    assert_eq!(count(&mut session, "items"), 11);
    assert_eq!(
        ids(&session
            .query("SELECT id FROM items ORDER BY id ASC", &[])
            .unwrap()
            .rows),
        vec![1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 100]
    );
    let row3 = session
        .query("SELECT * FROM items WHERE id = 3", &[])
        .unwrap()
        .rows
        .remove(0);
    assert_eq!(row3.get::<f64>("price").unwrap(), 99.5);
    assert_eq!(row3.get::<String>("note").unwrap(), "updated");
    let row100 = session
        .query("SELECT * FROM items WHERE id = 100", &[])
        .unwrap()
        .rows
        .remove(0);
    assert!(row100.get::<bool>("active").unwrap());
    assert_eq!(row100.get::<i64>("stock").unwrap(), 7);
    assert_eq!(row100.get::<String>("note").unwrap(), "txn-note");
    assert!(matches!(
        session.execute(
            "INSERT INTO items (id, sku, name) VALUES (1, 'sku-new', 'dup-pk-after-reopen')",
            &[]
        ),
        Err(SqlError::Constraint(_))
    ));
    assert_eq!(count(&mut session, "items"), 11);

    drop(session);
    reopened.close().expect("close reopened database");
}

/// 嵌入式 SQL 全部列类型往返 + NULL + 更新 + 重开持久化.
#[test]
fn embedded_sql_all_supported_types_roundtrip_and_reopen() {
    let (temp, db, mut session) = open_sql_fixture(2);
    session
        .execute(
            "CREATE TABLE typed (\
                id INT PRIMARY KEY,\
                flag BOOLEAN NOT NULL,\
                big BIGINT,\
                flt FLOAT,\
                dec DECIMAL(10,2),\
                txt TEXT,\
                raw BLOB,\
                js JSON,\
                d DATE,\
                t TIME,\
                ts TIMESTAMP,\
                u UUID\
            )",
            &[],
        )
        .expect("create typed table");

    let uuid = "00112233-4455-6677-8899-aabbccddeeff";
    session
        .execute(
            "INSERT INTO typed VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            &[
                1_i64.into(),
                true.into(),
                9_000_000_000_i64.into(),
                1.25_f64.into(),
                SqlValue::Str("12345.67".into()),
                "hello".into(),
                SqlValue::Bytes(vec![0, 1, 2, 255]),
                SqlValue::Json(br#"{"a":1}"#.to_vec()),
                SqlValue::Str("1970-01-02".into()),
                SqlValue::Str("01:02:03".into()),
                SqlValue::Str("1970-01-02 01:02:03".into()),
                SqlValue::Str(uuid.into()),
            ],
        )
        .expect("insert typed row");
    session
        .execute("INSERT INTO typed (id, flag) VALUES (2, FALSE)", &[])
        .expect("insert NULL typed row");

    let rows = session
        .query("SELECT * FROM typed ORDER BY id ASC", &[])
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 2);

    let row = &rows[0];
    assert!(row.get::<bool>("flag").unwrap());
    assert_eq!(row.get::<i64>("big").unwrap(), 9_000_000_000);
    assert_eq!(row.get::<f64>("flt").unwrap(), 1.25);
    assert_eq!(
        row.get::<SqlValue>("dec").unwrap(),
        SqlValue::Decimal {
            value: 1_234_567,
            scale: 2
        }
    );
    assert_eq!(row.get::<String>("txt").unwrap(), "hello");
    assert_eq!(row.get::<Vec<u8>>("raw").unwrap(), vec![0, 1, 2, 255]);
    assert_eq!(row.get::<Vec<u8>>("js").unwrap(), br#"{"a":1}"#.to_vec());
    assert_eq!(row.get::<SqlValue>("d").unwrap(), SqlValue::Date(1));
    assert_eq!(
        row.get::<SqlValue>("t").unwrap(),
        SqlValue::Time(3_723_000_000)
    );
    assert_eq!(
        row.get::<SqlValue>("ts").unwrap(),
        SqlValue::Timestamp(90_123_000_000)
    );
    let expected_uuid = [
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee,
        0xff,
    ];
    assert_eq!(
        row.get::<SqlValue>("u").unwrap(),
        SqlValue::Uuid(expected_uuid)
    );

    let null_row = &rows[1];
    assert!(!null_row.get::<bool>("flag").unwrap());
    for column in ["big", "flt", "dec", "txt", "raw", "js", "d", "t", "ts", "u"] {
        assert_eq!(
            null_row.get::<SqlValue>(column).unwrap(),
            SqlValue::Null,
            "column {column} should be NULL"
        );
    }

    // 更新后重开仍保持精确值与类型.
    session
        .execute(
            "UPDATE typed SET dec = '0.01', txt = 'changed', raw = ?, js = ? WHERE id = 1",
            &[
                SqlValue::Bytes(vec![9, 8, 7]),
                SqlValue::Json(br#"{"b":2}"#.to_vec()),
            ],
        )
        .unwrap();

    db.flush().expect("flush before close");
    drop(session);
    db.close().expect("close database");

    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = 2;
    options.io_backend = EmbeddedIoBackend::StdFs;
    let reopened = NexusDb::open(options).expect("reopen database");
    let mut session = reopened.sql("app").expect("reopen SQL session");
    let rows = session
        .query("SELECT * FROM typed ORDER BY id ASC", &[])
        .unwrap()
        .rows;
    assert_eq!(
        rows[0].get::<SqlValue>("dec").unwrap(),
        SqlValue::Decimal { value: 1, scale: 2 }
    );
    assert_eq!(rows[0].get::<String>("txt").unwrap(), "changed");
    assert_eq!(rows[0].get::<Vec<u8>>("raw").unwrap(), vec![9, 8, 7]);
    assert_eq!(
        rows[0].get::<Vec<u8>>("js").unwrap(),
        br#"{"b":2}"#.to_vec()
    );
    assert_eq!(rows[0].get::<SqlValue>("d").unwrap(), SqlValue::Date(1));
    assert_eq!(
        rows[0].get::<SqlValue>("u").unwrap(),
        SqlValue::Uuid(expected_uuid)
    );
    assert_eq!(rows[1].get::<SqlValue>("txt").unwrap(), SqlValue::Null);

    drop(session);
    reopened.close().expect("close reopened database");
}

#[derive(Debug, Clone, PartialEq, Model)]
#[model(table = "accounts")]
struct Account {
    #[model(primary_key)]
    id: i64,
    #[model(unique)]
    email: String,
    name: String,
    balance: f64,
    active: bool,
    note: Option<String>,
}

impl FromRow for Account {
    fn from_row(row: &Row) -> Result<Self, SqlError> {
        Ok(Self {
            id: row.get("id")?,
            email: row.get("email")?,
            name: row.get("name")?,
            balance: row.get("balance")?,
            active: row.get("active")?,
            note: row.get("note")?,
        })
    }
}

fn active_account(
    id: i64,
    email: &str,
    name: &str,
    balance: f64,
    active: bool,
    note: FieldState<Option<String>>,
) -> AccountActiveModel {
    AccountActiveModel {
        id: FieldState::Set(id),
        email: FieldState::Set(email.to_owned()),
        name: FieldState::Set(name.to_owned()),
        balance: FieldState::Set(balance),
        active: FieldState::Set(active),
        note,
    }
}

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
