use super::*;

/// ⭐ 审计 P2 回归 (2026-10-17): 系统表 (information_schema) 的数值列
/// 比较/排序不得退化为字典序. 旧实现虚拟列全 Str schema: `ordinal_position
/// > 2` 在 12 列表上会漏掉 10/11/12 ("10" < "2"), ORDER BY 同样错序.
#[test]
fn information_schema_numeric_compare_and_order() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    // 12 列的表 — 两位数 ordinal_position 是字典序陷阱
    let cols: Vec<String> = (0..12).map(|i| format!("c{i:02} INT")).collect();
    c.query(&format!(
        "CREATE TABLE t (id INT PRIMARY KEY, {})",
        cols.join(", ")
    ));

    // WHERE ordinal_position > 2 → 应命中 c02..c11 (10 行; 字典序只有 7 行)
    let r = c.query(
        "SELECT column_name FROM information_schema.columns          WHERE table_name = 't' AND ordinal_position > 2 ORDER BY ordinal_position",
    );
    let QueryResult::Rows(rows) = r else {
        panic!("expected rows, got {r:?}")
    };
    let names: Vec<String> = rows.iter().map(|r| r[0].clone().unwrap()).collect();
    // 表有 id 主键 (ordinal 1) + c00..c11 (ordinal 2..13);
    // ordinal_position > 2 → c01..c11 (11 行). 字典序会漏掉 c10/c11
    // ("10"/"11" < "2") 只剩 7 行.
    assert_eq!(
        names,
        (1..12).map(|i| format!("c{i:02}")).collect::<Vec<_>>(),
        "ordinal_position > 2 必须按数值语义命中 c01..c11 (旧实现字典序只剩 7 行)"
    );

    // ORDER BY DESC 同样按数值
    let r2 = c.query(
        "SELECT column_name FROM information_schema.columns          WHERE table_name = 't' ORDER BY ordinal_position DESC LIMIT 3",
    );
    let QueryResult::Rows(rows2) = r2 else {
        panic!("expected rows, got {r2:?}")
    };
    let names2: Vec<String> = rows2.iter().map(|r| r[0].clone().unwrap()).collect();
    assert_eq!(names2, vec!["c11", "c10", "c09"], "DESC 应按数值序");

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// 系统表虚拟化: tables/columns/key_column_usage/schemata + 投影/过滤/大小写/未知回空.
#[test]
fn mysql_information_schema() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE, name TEXT, age INT)");
    c.query("CREATE TABLE orders (id INT PRIMARY KEY, amt DOUBLE)");

    // information_schema.tables (default 库名是 app? start_sql_server 用 "app")
    // 用 mysql_sql_full_flow 同款: 默认库名从 server 配置; 这里不带 table_schema 过滤取全部
    let ids = c.ids("SELECT table_name FROM information_schema.tables ORDER BY table_name");
    assert!(
        ids.contains(&"orders".to_string()) && ids.contains(&"users".to_string()),
        "{ids:?}"
    );

    // columns: 列名 + 类型 + nullable (UNIQUE 隐含 NOT NULL)
    let r = c.query("SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_name = 'users' ORDER BY ordinal_position");
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![Some("id".into()), Some("bigint".into()), Some("NO".into())],
            vec![Some("email".into()), Some("text".into()), Some("NO".into())],
            vec![Some("name".into()), Some("text".into()), Some("YES".into())],
            vec![
                Some("age".into()),
                Some("bigint".into()),
                Some("YES".into())
            ],
        ]),
        "columns 元数据"
    );

    // key_column_usage: pk + unique
    let r = c.query("SELECT column_name, constraint_name FROM information_schema.key_column_usage WHERE table_name = 'users' ORDER BY column_name");
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![Some("email".into()), Some("uniq_email".into())],
            vec![Some("id".into()), Some("PRIMARY".into())],
        ]),
        "key_column_usage"
    );

    // schemata: 列出 db (至少含默认库)
    let schemas = c.ids("SELECT schema_name FROM information_schema.schemata");
    assert!(!schemas.is_empty(), "schemata 非空");

    // 大小写不敏感 catalog/表名
    let ids2 = c.ids("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES ORDER BY table_name");
    assert_eq!(ids, ids2, "大小写不敏感");

    // WHERE 过滤精确到表
    let r = c.query("SELECT table_name FROM information_schema.columns WHERE table_name = 'orders' AND column_name = 'amt'");
    assert_eq!(r, QueryResult::Rows(vec![vec![Some("orders".into())]]));

    // 未知系统表 → 空结果 (不报错)
    assert_eq!(
        c.query("SELECT * FROM information_schema.routines"),
        QueryResult::Rows(vec![])
    );

    // 普通表查询不受影响
    c.query("INSERT INTO orders VALUES (1, 9.9)");
    assert_eq!(c.ids("SELECT id FROM orders"), vec!["1"]);

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

#[test]
fn mysql_information_schema_schemata_page_size() {
    let (server, mgr, _tmp) = start_segment_sql_server();
    mgr.create_db_with_page_size("db_4k", 4096).unwrap();
    mgr.create_db_with_page_size("db_8k", 8192).unwrap();
    let mut c = MyConn::handshake_login(&server, "");

    assert_eq!(
        c.query(
            "SELECT schema_name, page_size FROM information_schema.schemata ORDER BY schema_name"
        ),
        QueryResult::Rows(vec![
            vec![Some("app".into()), Some("16384".into())],
            vec![Some("db_4k".into()), Some("4096".into())],
            vec![Some("db_8k".into()), Some("8192".into())],
        ])
    );
    assert_eq!(
        c.query("SELECT page_size FROM information_schema.schemata WHERE schema_name = 'db_4k'"),
        QueryResult::Rows(vec![vec![Some("4096".into())]])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// SHOW TABLES / SHOW COLUMNS / SHOW CREATE TABLE / SHOW DATABASES + 反引号标识符.
#[test]
fn mysql_show_commands() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE products (id INT PRIMARY KEY, sku TEXT UNIQUE, price DOUBLE)");
    c.query("CREATE TABLE customers (id INT PRIMARY KEY, name TEXT)");

    // SHOW TABLES (单列)
    let mut t = c.ids("SHOW TABLES");
    t.sort();
    assert_eq!(t, vec!["customers".to_string(), "products".to_string()]);

    // SHOW FULL TABLES (反引号库名; 忽略库名走 current_db)
    let r = c.query("SHOW FULL TABLES FROM `default`");
    if let QueryResult::Rows(rows) = &r {
        assert_eq!(rows.len(), 2, "两表");
        assert!(
            rows.iter().all(|row| row[1] == Some("BASE TABLE".into())),
            "{rows:?}"
        );
    } else {
        panic!("expected rows: {r:?}");
    }

    // SHOW COLUMNS FROM t: Field/Type/Null/Key
    let r = c.query("SHOW COLUMNS FROM products");
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![
                Some("id".into()),
                Some("bigint".into()),
                Some("NO".into()),
                Some("PRI".into()),
                None,
                Some("".into())
            ],
            vec![
                Some("sku".into()),
                Some("text".into()),
                Some("NO".into()),
                Some("UNI".into()),
                None,
                Some("".into())
            ],
            vec![
                Some("price".into()),
                Some("double".into()),
                Some("YES".into()),
                Some("".into()),
                None,
                Some("".into())
            ],
        ]),
        "SHOW COLUMNS"
    );

    // SHOW CREATE TABLE: 两列 Table / Create Table, DDL 含列与键
    let r = c.query("SHOW CREATE TABLE products");
    if let QueryResult::Rows(rows) = &r {
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Some("products".into()));
        let ddl = rows[0][1].clone().unwrap();
        assert!(ddl.contains("CREATE TABLE `products`"), "{ddl}");
        assert!(ddl.contains("`id` int NOT NULL"), "{ddl}");
        assert!(ddl.contains("PRIMARY KEY (`id`)"), "{ddl}");
        assert!(ddl.contains("UNIQUE KEY `sku`"), "{ddl}");
    } else {
        panic!("expected rows: {r:?}");
    }

    // SHOW DATABASES (单列 Database)
    let dbs = c.ids("SHOW DATABASES");
    assert!(!dbs.is_empty(), "至少默认库");

    // 未知 SHOW → 空 (不报错)
    assert_eq!(c.query("SHOW STATUS"), QueryResult::Rows(vec![]));

    // SELECT @@var 系统变量 stub
    let r = c.query("SELECT @@transaction_isolation");
    assert_eq!(
        r,
        QueryResult::Rows(vec![vec![Some("READ-COMMITTED".into())]])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
