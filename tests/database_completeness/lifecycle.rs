use super::*;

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
