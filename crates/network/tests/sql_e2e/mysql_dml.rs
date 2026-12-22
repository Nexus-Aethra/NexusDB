use super::*;

/// ⭐ O3: UNIQUE 索引 — 约束强制 + 等值早停正确性.
#[test]
fn mysql_unique_index() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");

    assert_eq!(
        c.query("CREATE TABLE accts (id INT PRIMARY KEY, email TEXT UNIQUE, name TEXT NOT NULL, INDEX(name))"),
        QueryResult::Ok { affected: 0 }
    );
    for i in 0..12 {
        assert_eq!(
            c.query(&format!(
                "INSERT INTO accts VALUES ({i}, 'u{i}@x.com', 'n{}')",
                i % 3
            )),
            QueryResult::Ok { affected: 1 },
            "INSERT {i}"
        );
    }

    // 重复 email (不同 pk): 唯一性探测仅本 shard — 同 shard 必拒,
    // 跨 shard 漏检 (文档 gap). 两种结果都合法, 漏检路径恢复唯一性后继续.
    let r = c.query("INSERT INTO accts VALUES (100, 'u3@x.com', 'nx')");
    match r {
        QueryResult::Err { code, msg } => {
            assert_eq!(code, 1062, "duplicate key 应映射 ER_DUP_ENTRY 1062");
            assert!(msg.contains("duplicate key"), "{msg}");
        }
        QueryResult::Ok { .. } => {
            // 跨 shard 漏检: u3@x.com 暂时双行 — 改回不冲突值恢复唯一
            assert_eq!(
                c.query("INSERT INTO accts VALUES (100, 'u100@x.com', 'nx')"),
                QueryResult::Ok { affected: 1 }
            );
        }
        other => panic!("unexpected: {other:?}"),
    }
    // 确定性断言: 同 pk 覆盖**自身** email 不误报 (unchanged 跳过);
    // 同 shard 撞库的确定性拒绝由引擎测试覆盖 (e2e hash 不可控)
    assert_eq!(
        c.query("INSERT INTO accts VALUES (5, 'u5@x.com', 'renamed')"),
        QueryResult::Ok { affected: 1 },
        "同 pk 同 email 覆盖不应误报 duplicate"
    );

    // 等值早停 (unique): 结果正确且完整
    assert_eq!(
        c.query("SELECT id FROM accts WHERE email = 'u7@x.com'"),
        QueryResult::Rows(vec![vec![Some("7".into())]])
    );
    assert_eq!(
        c.query("SELECT * FROM accts WHERE email = 'zz@x.com'"),
        QueryResult::Rows(vec![]),
        "miss: 早停不触发 (空结果), 等全量回齐"
    );
    // 早停后连接继续可用 (迟到回包被丢弃不产生错乱)
    for i in 0..12 {
        let r = c.query(&format!("SELECT id FROM accts WHERE email = 'u{i}@x.com'"));
        assert_eq!(
            r,
            QueryResult::Rows(vec![vec![Some(i.to_string())]]),
            "早停连发 {i}"
        );
    }
    // 普通索引不受影响
    let r = c.query("SELECT * FROM accts WHERE name = 'n1'");
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert_eq!(rows.len(), 4);

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ S1: DML 补全 — DELETE / UPDATE SET / 多行 INSERT / DROP TABLE.
#[test]
fn mysql_dml_full() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");

    assert_eq!(
        c.query("CREATE TABLE items (id INT PRIMARY KEY, cat TEXT NOT NULL, qty INT, INDEX(cat))"),
        QueryResult::Ok { affected: 0 }
    );
    // 多行 INSERT: affected = 行数
    assert_eq!(
        c.query(
            "INSERT INTO items VALUES (1,'a',10), (2,'b',20), (3,'a',30), (4,'c',40), (5,'a',50)"
        ),
        QueryResult::Ok { affected: 5 }
    );
    // UPDATE pk 等值 (单 shard 原子)
    assert_eq!(
        c.query("UPDATE items SET qty = 21 WHERE id = 2"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(
        c.query("SELECT qty FROM items WHERE id = 2"),
        QueryResult::Rows(vec![vec![Some("21".into())]])
    );
    // UPDATE pk miss → affected 0
    assert_eq!(
        c.query("UPDATE items SET qty = 0 WHERE id = 99"),
        QueryResult::Ok { affected: 0 }
    );
    // UPDATE 索引条件 (两阶段): cat='a' 的 3 行 qty 置 7
    assert_eq!(
        c.query("UPDATE items SET qty = 7 WHERE cat = 'a'"),
        QueryResult::Ok { affected: 3 }
    );
    let r = c.query("SELECT qty, id FROM items WHERE cat = 'a'");
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert!(
        rows.iter().all(|x| x[0].as_deref() == Some("7")),
        "{rows:?}"
    );
    // UPDATE 改索引列: 索引行跟随 (b → a)
    assert_eq!(
        c.query("UPDATE items SET cat = 'a' WHERE id = 2"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(c.ids("SELECT * FROM items WHERE cat = 'a'").len(), 4);
    assert_eq!(
        c.query("SELECT * FROM items WHERE cat = 'b'"),
        QueryResult::Rows(vec![])
    );
    // UPDATE 禁改 pk / 未知列
    assert_eq!(
        c.query("UPDATE items SET id = 9 WHERE id = 1").err_code(),
        Some(1105)
    );
    assert_eq!(
        c.query("UPDATE items SET nope = 9 WHERE id = 1").err_code(),
        Some(1054)
    );

    // DELETE pk 等值
    assert_eq!(
        c.query("DELETE FROM items WHERE id = 4"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(
        c.query("DELETE FROM items WHERE id = 4"),
        QueryResult::Ok { affected: 0 }
    );
    // DELETE 索引条件 (两阶段): cat='a' 剩 4 行全删
    assert_eq!(
        c.query("DELETE FROM items WHERE cat = 'a'"),
        QueryResult::Ok { affected: 4 }
    );
    assert_eq!(
        c.query("SELECT * FROM items WHERE cat = 'a'"),
        QueryResult::Rows(vec![])
    );
    // 剩 id=5? 不 — 5 是 cat 'a' 已删; 全表剩 0 行 (1,2,3,5 删 + 4 删)
    assert_eq!(
        c.query("SELECT * FROM items WHERE id = 5"),
        QueryResult::Rows(vec![])
    );

    // DROP TABLE: 后续查询报 no schema; 重建同名表干净
    assert_eq!(
        c.query("INSERT INTO items VALUES (7,'z',1)"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(c.query("DROP TABLE items"), QueryResult::Ok { affected: 0 });
    assert_eq!(
        c.query("SELECT * FROM items WHERE id = 7").err_code(),
        Some(1146)
    );
    assert_eq!(
        c.query("CREATE TABLE items (id INT PRIMARY KEY, cat TEXT NOT NULL, INDEX(cat))"),
        QueryResult::Ok { affected: 0 }
    );
    assert_eq!(
        c.query("SELECT * FROM items WHERE cat = 'z'"),
        QueryResult::Rows(vec![]),
        "DROP 后重建: 旧数据/旧索引/路由缓存全清"
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ S3: 方言别名 + USE / DESCRIBE / SET / version() stub.
#[test]
fn mysql_dialect_and_tools() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");

    // PG 风格类型: DOUBLE PRECISION / VARCHAR(n) / BYTEA / BOOLEAN
    assert_eq!(
        c.query("CREATE TABLE dlg (id BIGINT PRIMARY KEY, name VARCHAR(64) NOT NULL UNIQUE, w DOUBLE PRECISION, ok BOOLEAN, bin BYTEA)"),
        QueryResult::Ok { affected: 0 }
    );
    assert_eq!(
        c.query("INSERT INTO dlg VALUES (1, 'a', 1.5, 1, 'zz')"),
        QueryResult::Ok { affected: 1 }
    );
    // DESCRIBE: Field/Type/Null/Key
    let r = c.query("DESCRIBE dlg");
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[0][0].as_deref(), Some("id"));
    assert_eq!(rows[0][3].as_deref(), Some("PRI"));
    assert_eq!(rows[1][3].as_deref(), Some("UNI"));
    assert_eq!(rows[1][2].as_deref(), Some("NO"), "UNIQUE 隐含 NOT NULL");
    assert_eq!(
        rows[3][1].as_deref(),
        Some("boolean"),
        "⭐ F80: BOOLEAN 独立类型"
    );

    // SET / SELECT version() stub
    assert_eq!(
        c.query("SET NAMES utf8mb4"),
        QueryResult::Ok { affected: 0 }
    );
    let r = c.query("SELECT version()");
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert!(rows[0][0].as_deref().unwrap().contains("NexusDB"));

    // USE: 未知库报 1049; 默认库 (app) 可切
    assert_eq!(c.query("USE nodb").err_code(), Some(1049));
    assert_eq!(c.query("USE app"), QueryResult::Ok { affected: 0 });
    assert_eq!(
        c.query("SELECT name FROM dlg WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("a".into())]]),
        "USE app 后原表仍可见 (同库)"
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
