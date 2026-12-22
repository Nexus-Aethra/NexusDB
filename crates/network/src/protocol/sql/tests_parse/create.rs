// SQL 解析器测试: CREATE / 约束 / ALTER / DROP.
use super::super::*;
use storage::schema::ColType;

#[test]
fn create_roundtrip() {
    let s = parse(b"CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, score DOUBLE, INDEX(name), INDEX(score))").unwrap();
    let SqlStmt::CreateTable {
        table,
        schema,
        if_not_exists,
        ..
    } = s
    else {
        panic!()
    };
    assert_eq!(table, "users");
    assert!(!if_not_exists);
    assert_eq!(schema.columns.len(), 3);
    assert_eq!(schema.pk_col, 0);
    assert!(!schema.columns[0].nullable);
    assert!(!schema.columns[1].nullable);
    assert!(schema.columns[2].nullable);
    assert_eq!(schema.columns[2].ty, ColType::F64);
    assert_eq!(schema.indexes.len(), 2);
    assert_eq!(schema.indexes[0].col, 1);
    assert_eq!(schema.indexes[1].col, 2);
}

#[test]
fn create_table_page_size_option() {
    let s = parse(b"CREATE TABLE t (id INT PRIMARY KEY) PAGE_SIZE=16384").unwrap();
    let SqlStmt::CreateTable { page_size, .. } = s else {
        panic!()
    };
    assert_eq!(page_size, Some(16384));

    // MySQL-style charset options remain tolerated, but no storage format
    // can be selected: every table uses segment_v2.
    let s = parse(b"CREATE TABLE t (id INT PRIMARY KEY) DEFAULT CHARSET=utf8mb4").unwrap();
    let SqlStmt::CreateTable { page_size, .. } = s else {
        panic!()
    };
    assert_eq!(page_size, None);

    // SHOW CREATE TABLE output round-trips through the parser.
    let s = parse(b"CREATE TABLE `t` (id INT PRIMARY KEY) DEFAULT CHARSET=utf8mb4 PAGE_SIZE=16384")
        .unwrap();
    let SqlStmt::CreateTable { page_size, .. } = s else {
        panic!()
    };
    assert_eq!(page_size, Some(16384));

    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY) STORAGE_FORMAT=segment_v2",
        "CREATE TABLE t (id INT PRIMARY KEY) FORMAT=segment_v2",
        "CREATE TABLE t (id INT PRIMARY KEY) TABLE_FORMAT=segment_v2",
        "CREATE TABLE t (id INT PRIMARY KEY) ENGINE=segment_v2",
        "CREATE TABLE t (id INT PRIMARY KEY) ENGINE=InnoDB",
    ] {
        assert!(
            parse(sql.as_bytes()).is_err(),
            "unexpectedly accepted: {sql}"
        );
    }
    assert!(parse(b"CREATE TABLE t (id INT PRIMARY KEY) PAGE_SIZE=abc").is_err());
}

#[test]
fn create_database_page_size_option() {
    let SqlStmt::CreateDb { name, page_size } =
        parse(b"CREATE DATABASE app PAGE_SIZE=4096").unwrap()
    else {
        panic!()
    };
    assert_eq!(name, "app");
    assert_eq!(page_size, Some(4096));

    let SqlStmt::CreateDb { name, page_size } = parse(b"CREATE DATABASE app").unwrap() else {
        panic!()
    };
    assert_eq!(name, "app");
    assert_eq!(page_size, None);
    assert!(parse(b"CREATE DATABASE app PAGE_SIZE=12288").is_err());
}

#[test]
fn create_if_not_exists() {
    let s = parse(b"CREATE TABLE IF NOT EXISTS users (id INT PRIMARY KEY)").unwrap();
    let SqlStmt::CreateTable {
        table,
        if_not_exists,
        ..
    } = s
    else {
        panic!()
    };
    assert_eq!(table, "users");
    assert!(if_not_exists);

    // 无 IF NOT EXISTS → false
    let s = parse(b"CREATE TABLE users2 (id INT PRIMARY KEY)").unwrap();
    let SqlStmt::CreateTable { if_not_exists, .. } = s else {
        panic!()
    };
    assert!(!if_not_exists);
}

#[test]
fn compat_types_and_constraints() {
    // TIMESTAMPTZ 别名 + 数组 + 外键 + CHECK + DEFAULT 函数
    let s = parse(
        b"CREATE TABLE IF NOT EXISTS t (
                id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
                uid UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                tags TEXT[] DEFAULT '{}',
                j JSONB NOT NULL DEFAULT '{}'::jsonb,
                n INT,
                UNIQUE(uid, n),
                CHECK (n > 0)
            )",
    )
    .unwrap();
    let SqlStmt::CreateTable {
        table,
        if_not_exists,
        schema,
        ..
    } = s
    else {
        panic!()
    };
    assert_eq!(table, "t");
    assert!(if_not_exists);
    assert_eq!(schema.columns.len(), 6);
}

#[test]
fn compat_create_index_extension_drop() {
    let s = parse(b"CREATE INDEX IF NOT EXISTS idx_t ON t (uid) WHERE n > 0").unwrap();
    assert!(
        matches!(s, SqlStmt::CreateIndex { table, cols, if_not_exists: true }
            if table == "t" && cols == vec!["uid"])
    );

    let s = parse(b"CREATE EXTENSION IF NOT EXISTS \"uuid-ossp\"").unwrap();
    assert!(matches!(s, SqlStmt::DdlStub));

    let s = parse(b"DROP TABLE IF EXISTS t CASCADE").unwrap();
    assert!(matches!(s, SqlStmt::DropTable { ref table } if table == "t"));

    let s =
        parse(b"ALTER TABLE t ADD COLUMN IF NOT EXISTS is_begin BOOLEAN NOT NULL DEFAULT false")
            .unwrap();
    assert!(matches!(
        s,
        SqlStmt::AlterTable {
            if_not_exists: true,
            ..
        }
    ));

    let s = parse(b"ALTER TABLE users SET RESP ADAPTER ON").unwrap();
    assert!(matches!(
        s,
        SqlStmt::SetRespRowAdapter { table, enabled: true } if table == "users"
    ));
    let s = parse(b"ALTER TABLE users SET RESP ADAPTER OFF").unwrap();
    assert!(matches!(
        s,
        SqlStmt::SetRespRowAdapter { table, enabled: false } if table == "users"
    ));
}

#[test]
fn compat_auto_rowid() {
    // L1: 无 PK + 单列 UNIQUE → 提升该列为 pk (不重复建唯一索引)
    let s = parse(b"CREATE TABLE t (a INT UNIQUE, b INT)").unwrap();
    let SqlStmt::CreateTable { schema, .. } = s else {
        panic!("expected CreateTable")
    };
    assert_eq!(
        schema.columns[schema.pk_col as usize].name, "a",
        "{schema:?}"
    );
    // ⭐ PG 兼容 (FMT_VER 7): 表级复合 UNIQUE(a,b) → 整组唯一 (非取首列),
    // 无单列唯一 → L2 注入 __rowid; 复合唯一作为多列索引存在
    let s = parse(b"CREATE TABLE t (a INT, b INT, UNIQUE(a, b))").unwrap();
    let SqlStmt::CreateTable { schema, .. } = s else {
        panic!("expected CreateTable")
    };
    assert_eq!(schema.columns[schema.pk_col as usize].name, "__rowid");
    assert!(
        schema
            .indexes
            .iter()
            .any(|i| i.unique && i.cols == vec![0, 1]),
        "{schema:?}"
    );
    // L2: 无 PK 无唯一 → 注入
    let s = parse(b"CREATE TABLE t (a INT, b TEXT)").unwrap();
    let SqlStmt::CreateTable { schema, .. } = s else {
        panic!("expected CreateTable")
    };
    assert_eq!(schema.columns[schema.pk_col as usize].name, "__rowid");
    // 保留名冲突 → 拒绝
    let e = parse(b"CREATE TABLE t (__rowid INT)").unwrap_err();
    assert!(e.contains("reserved"), "{e}");
}

#[test]
fn compat_alter_drop_column() {
    let s = parse(b"ALTER TABLE t DROP COLUMN extra").unwrap();
    assert!(matches!(
        s,
        SqlStmt::AlterTable { drop: Some(ref c), .. } if c == "extra"
    ));
    let s = parse(b"ALTER TABLE t DROP extra").unwrap();
    assert!(matches!(
        s,
        SqlStmt::AlterTable { drop: Some(ref c), .. } if c == "extra"
    ));
    // ADD 仍工作
    let s = parse(b"ALTER TABLE t ADD COLUMN c INT").unwrap();
    assert!(matches!(
        s,
        SqlStmt::AlterTable {
            add: Some(_),
            drop: None,
            ..
        }
    ));
}

#[test]
fn create_errors() {
    // ⭐ compat: 无 PK 不再报错 — 自动注入隐藏 __rowid 为主键
    let s = parse(b"CREATE TABLE t (a INT)").unwrap();
    let SqlStmt::CreateTable { schema, .. } = s else {
        panic!("expected CreateTable")
    };
    assert_eq!(schema.columns[schema.pk_col as usize].name, "__rowid");
    assert!(
        parse(b"CREATE TABLE t (a INT PRIMARY KEY, b INT PRIMARY KEY)")
            .unwrap_err()
            .contains("multiple")
    );
    assert!(
        parse(b"CREATE TABLE t (a INT PRIMARY KEY, INDEX(zzz))")
            .unwrap_err()
            .contains("unknown column")
    );
    assert!(
        parse(b"CREATE TABLE t (a WAT PRIMARY KEY)")
            .unwrap_err()
            .contains("unknown type")
    );
}
