//! ⭐ X1 (SQL 落地): 最小 SQL 子集解析器 — 纯函数, 手写 tokenizer, 零依赖.
//!
//! 拆分 (2026-08):
//! - AST 类型定义 → `sql_ast.rs`
//! - tokenizer + parser → `sql_parser.rs`
//! - 本文件作为公共 re-export 薄模块, 保持 `protocol::sql::*` 外部引用不变.
//!
//! **架构说明 (解析器 vs 优化器)**:
//! 当前是 tree-walking parser 直接产出 AST (`SqlStmt`), 无独立优化器层。
//! 访问路径选择 (pk 等值 → 索引界下推 → 全扫) 在 worker 端 `sql_plan_select` 完成,
//! 属执行期规划。后续如需独立优化器 (谓词下推/连接重排/常量折叠), 建议
//! 新增 `sql_planner.rs` 层, 在 parse 与执行之间做 AST → 物理计划转换。

mod ast;
mod optimizer;
pub(crate) mod parser;
mod parser_ddl;
mod parser_select;
mod parser_where;

pub use ast::*;
pub use optimizer::{
    OrEqInLeaf, as_disjuncts, is_always_false, is_always_true, negate_cond, normalize_pred,
    normalize_pred_cond, or_eq_to_in,
};
pub use parser::{bind_params, parse, parse_prepared, split_sql_statements};

#[cfg(test)]
mod tests {
    use super::*;

    /// ⭐ 审计新 P1-10 (2026-10-17): 深嵌套括号/子查询不得打爆线程栈
    /// (一条 SQL 的远程 DoS) — 必须显式报错.
    #[test]
    fn deeply_nested_parens_rejected_not_stack_overflow() {
        for depth in [200usize, 5_000, 50_000] {
            let sql = format!(
                "SELECT * FROM t WHERE {}1=1{}",
                "(".repeat(depth),
                ")".repeat(depth)
            );
            let r = parse(sql.as_bytes());
            assert!(r.is_err(), "{depth} 层括号必须显式报错 (而非栈溢出)");
            assert!(
                r.unwrap_err().contains("too deep"),
                "错误信息应指明嵌套过深"
            );
        }
        // 合理深度 (含 ORM 生成查询的常见量级) 必须放行
        let ok = format!(
            "SELECT * FROM t WHERE {}1=1{}",
            "(".repeat(20),
            ")".repeat(20)
        );
        assert!(parse(ok.as_bytes()).is_ok(), "20 层括号应正常解析");
    }

    #[test]
    fn deeply_nested_not_rejected_not_stack_overflow() {
        let sql = format!("SELECT * FROM t WHERE {}x = 1", "NOT ".repeat(5_000));
        let r = parse(sql.as_bytes());
        assert!(r.is_err(), "5000 层 NOT 必须显式报错");
    }

    #[test]
    fn deeply_nested_subselect_rejected_not_stack_overflow() {
        // EXISTS (SELECT ... ) 层层嵌套
        let mut sql = String::from("SELECT * FROM t WHERE x = 1");
        for _ in 0..2_000 {
            sql = format!("SELECT * FROM t WHERE EXISTS ({sql})");
        }
        let r = parse(sql.as_bytes());
        assert!(r.is_err(), "2000 层子查询必须显式报错 (而非栈溢出)");
    }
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
        let s =
            parse(b"CREATE TABLE `t` (id INT PRIMARY KEY) DEFAULT CHARSET=utf8mb4 PAGE_SIZE=16384")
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

        let s = parse(
            b"ALTER TABLE t ADD COLUMN IF NOT EXISTS is_begin BOOLEAN NOT NULL DEFAULT false",
        )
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
    fn compat_scalar_select_and_dollar_quote() {
        // 无 FROM 标量函数投影
        let s = parse(b"SELECT NOW()").unwrap();
        assert!(matches!(s, SqlStmt::ScalarSelect { .. }), "{s:?}");
        // dollar-quote 函数体 (CREATE OR REPLACE FUNCTION)
        let s = parse(
            b"CREATE OR REPLACE FUNCTION f() RETURNS TRIGGER AS $$ BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql",
        )
        .unwrap();
        assert!(matches!(s, SqlStmt::DdlStub), "{s:?}");
        // $n 参数占位符不受 dollar-quote 影响 (prepared 路径)
        let (s, n) = parse_prepared(b"SELECT id FROM t WHERE id = $1").unwrap();
        assert!(matches!(s, SqlStmt::Select { .. }) && n == 1, "{s:?}");
    }

    #[test]
    fn compat_jsonb_projection() {
        // SELECT j->'a' / j->>'a' 投影表达式
        let s = parse(b"SELECT j->'a' FROM t").unwrap();
        let SqlStmt::Select { items, .. } = s else {
            panic!("expected Select")
        };
        assert!(matches!(
            &items[0],
            SelectItem::Expr {
                expr: ScalarExpr::JsonGet { as_text: false, .. },
                ..
            }
        ));
        let s = parse(b"SELECT j->>'a' FROM t").unwrap();
        let SqlStmt::Select { items, .. } = s else {
            panic!("expected Select")
        };
        assert!(matches!(
            &items[0],
            SelectItem::Expr {
                expr: ScalarExpr::JsonGet { as_text: true, .. },
                ..
            }
        ));
        // 链式 j->'a'->>'b'
        let s = parse(b"SELECT j->'a'->>'b' FROM t").unwrap();
        let SqlStmt::Select { items, .. } = s else {
            panic!("expected Select")
        };
        assert!(matches!(
            &items[0],
            SelectItem::Expr {
                expr: ScalarExpr::JsonGet { as_text: true, .. },
                ..
            }
        ));
        // JSONB 存在操作符 j ? 'a' — 操作符位置 ? (非占位符)
        let s = parse(b"SELECT * FROM t WHERE j ? 'a'").unwrap();
        let SqlStmt::Select { conds, .. } = s else {
            panic!("expected Select")
        };
        assert!(matches!(
            conds,
            Pred::Leaf(Cond { op: CmpOp::JsonExists, val: SqlValue::Str(ref k), .. }) if k == b"a"
        ));
        // prepared: 操作符 ? 不占位 (0 param); 值位置 ? 仍占位 (1 param)
        let (s, n) = parse_prepared(b"SELECT * FROM t WHERE j ? 'a'").unwrap();
        assert!(matches!(s, SqlStmt::Select { .. }) && n == 0, "n={n}");
        let (_, n) = parse_prepared(b"SELECT * FROM t WHERE id = ?").unwrap();
        assert_eq!(n, 1);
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
    fn compat_split_sql_statements() {
        let parts = split_sql_statements(
            "CREATE TABLE t (a INT); SELECT ';' AS x; -- 注释; 分号\nSELECT 2;",
        );
        assert_eq!(parts.len(), 3, "{parts:?}");

        // dollar-quote 内分号不分割
        let parts = split_sql_statements(
            "CREATE FUNCTION f() RETURNS TRIGGER AS $$ BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql; SELECT 1;",
        );
        assert_eq!(parts.len(), 2, "{parts:?}");

        // 双引号内分号
        let parts = split_sql_statements("SELECT \"a;b\" FROM t; SELECT 1");
        assert_eq!(parts.len(), 2, "{parts:?}");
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

    #[test]
    fn insert_roundtrip() {
        // 大小写不敏感 + 引号转义 + 负数/浮点/NULL
        let s = parse(b"insert into t (id, name, score) values (-5, 'it''s ok', NULL)").unwrap();
        let SqlStmt::Insert { table, cols, rows } = s else {
            panic!()
        };
        assert_eq!(table, "t");
        assert_eq!(cols, vec!["id", "name", "score"]);
        assert_eq!(
            rows,
            vec![vec![
                SqlValue::Int(-5),
                SqlValue::Str(b"it's ok".to_vec()),
                SqlValue::Null,
            ]]
        );
        // 无列清单
        let s = parse(b"INSERT INTO t VALUES (1, 2.5)").unwrap();
        let SqlStmt::Insert { cols, rows, .. } = s else {
            panic!()
        };
        assert!(cols.is_empty());
        assert_eq!(rows, vec![vec![SqlValue::Int(1), SqlValue::Float(2.5)]]);
        // ⭐ S1: 多行 VALUES
        let s = parse(b"INSERT INTO t (a) VALUES (1), (2), (3)").unwrap();
        let SqlStmt::Insert { rows, .. } = s else {
            panic!()
        };
        assert_eq!(rows.len(), 3);
        assert!(
            parse(b"INSERT INTO t VALUES (1), (2, 3)")
                .unwrap_err()
                .contains("inconsistent")
        );
        // 列数不符
        assert!(parse(b"INSERT INTO t (a) VALUES (1, 2)").is_err());
    }

    #[test]
    fn select_roundtrip() {
        let s = parse(b"SELECT * FROM t WHERE a = 1 AND b >= 2.5 AND c < 'x' LIMIT 10").unwrap();
        let SqlStmt::Select {
            table,
            items,
            conds,
            limit,
            order,
            offset,
            group_by,
            having,
            ..
        } = s
        else {
            panic!()
        };
        assert!(order.is_empty() && offset.is_none() && group_by.is_empty() && having.is_true());
        assert_eq!(table, "t");
        assert!(items.is_empty(), "* = 全列");
        assert_eq!(limit, Some(10));
        let cj = conds.as_conjuncts().unwrap();
        assert_eq!(cj.len(), 3);
        assert_eq!(
            cj[0],
            &Cond {
                col: "a".into(),
                op: CmpOp::Eq,
                val: SqlValue::Int(1),
                set: vec![],
                is_null_check: false,
            }
        );
        assert_eq!(cj[1].op, CmpOp::Ge);
        assert_eq!(
            cj[2],
            &Cond {
                col: "c".into(),
                op: CmpOp::Lt,
                val: SqlValue::Str(b"x".to_vec()),
                set: vec![],
                is_null_check: false,
            }
        );
        // 无 WHERE / 无 LIMIT
        let s = parse(b"SELECT * FROM t").unwrap();
        let SqlStmt::Select { conds, limit, .. } = s else {
            panic!()
        };
        assert!(conds.is_true());
        assert_eq!(limit, None);
    }

    #[test]
    fn select_errors() {
        // ⭐ O1: 投影列
        let s = parse(b"SELECT a, b FROM t WHERE a = 1").unwrap();
        let SqlStmt::Select { items, .. } = s else {
            panic!()
        };
        assert_eq!(
            items,
            vec![
                SelectItem::Col {
                    name: "a".into(),
                    alias: None
                },
                SelectItem::Col {
                    name: "b".into(),
                    alias: None
                }
            ]
        );
        // ⭐ S2: 新算子/子句
        let s = parse(b"SELECT COUNT(*) FROM t WHERE a IN (1, 2, 3)").unwrap();
        let SqlStmt::Select { items, conds, .. } = s else {
            panic!()
        };
        assert_eq!(
            items,
            vec![SelectItem::Agg {
                func: AggFn::Count,
                arg: None,
                distinct: false,
                alias: None
            }]
        );
        let cj = conds.as_conjuncts().unwrap();
        assert_eq!(cj[0].op, CmpOp::In);
        assert_eq!(cj[0].set.len(), 3);
        let s = parse(b"SELECT * FROM t WHERE a BETWEEN 1 AND 5 AND b != 'x'").unwrap();
        let SqlStmt::Select { conds, .. } = s else {
            panic!()
        };
        let cj = conds.as_conjuncts().unwrap();
        assert_eq!(cj.len(), 3, "BETWEEN desugar 成 Ge+Le");
        assert_eq!(cj[0].op, CmpOp::Ge);
        assert_eq!(cj[1].op, CmpOp::Le);
        assert_eq!(cj[2].op, CmpOp::Ne);
        let s = parse(b"SELECT * FROM t WHERE c LIKE 'ab%' ORDER BY a DESC, b LIMIT 3 OFFSET 6")
            .unwrap();
        let SqlStmt::Select {
            conds,
            order,
            limit,
            offset,
            ..
        } = s
        else {
            panic!()
        };
        let cj = conds.as_conjuncts().unwrap();
        assert_eq!(cj.len(), 2, "LIKE 前缀 desugar 成 Ge+Lt");
        assert_eq!(cj[0].val, SqlValue::Str(b"ab".to_vec()));
        assert_eq!(cj[1].val, SqlValue::Str(b"ac".to_vec()));
        assert_eq!(order, vec![("a".into(), true), ("b".into(), false)]);
        assert_eq!((limit, offset), (Some(3), Some(6)));
        assert!(
            parse(b"SELECT * FROM t WHERE c LIKE '%ab'").is_err(),
            "仅前缀模式"
        );
        assert!(parse(b"SELECT * FROM t WHERE a IN ()").is_err());
        // ⭐ S1: DML 解析
        let s = parse(b"DELETE FROM t WHERE a = 1").unwrap();
        assert!(matches!(s, SqlStmt::Delete { .. }));
        let s = parse(b"UPDATE t SET a = 1, b = 'x' WHERE c > 2").unwrap();
        let SqlStmt::Update { sets, conds, .. } = s else {
            panic!()
        };
        assert_eq!(sets.len(), 2);
        assert_eq!(conds.as_conjuncts().unwrap().len(), 1);
        assert_eq!(
            parse(b"DROP TABLE t").unwrap(),
            SqlStmt::DropTable { table: "t".into() }
        );
        let SqlStmt::Select { conds, .. } = parse(b"SELECT * FROM t WHERE a = NULL").unwrap()
        else {
            panic!()
        };
        let conjuncts = conds.as_conjuncts().unwrap();
        let cond = &conjuncts[0];
        assert_eq!(cond.val, SqlValue::Null);
        assert!(!cond.is_null_check);
        let SqlStmt::Select { conds, .. } = parse(b"SELECT * FROM t WHERE a IS NULL").unwrap()
        else {
            panic!()
        };
        assert!(conds.as_conjuncts().unwrap()[0].is_null_check);
        assert!(parse(b"SELECT * FROM t WHERE a ! 1").is_err());
        assert!(parse(b"SELECT * FROM t LIMIT x").is_err());
        assert!(
            parse(b"SELECT * FROM t garbage")
                .unwrap_err()
                .contains("trailing")
        );
        assert!(parse(b"SELECT * FROM t WHERE name = 'unterminated").is_err());
    }

    // ⭐ P1: 预处理占位符与绑定
    #[test]
    fn prepared_params() {
        // ? 按序编号
        let (s, n) = parse_prepared(b"INSERT INTO t (a, b) VALUES (?, ?)").unwrap();
        assert_eq!(n, 2);
        let SqlStmt::Insert { ref rows, .. } = s else {
            panic!()
        };
        assert_eq!(rows[0], vec![SqlValue::Param(0), SqlValue::Param(1)]);
        // 绑定 roundtrip
        let bound = bind_params(&s, &[SqlValue::Int(7), SqlValue::Str(b"x".to_vec())]).unwrap();
        let SqlStmt::Insert { rows, .. } = bound else {
            panic!()
        };
        assert_eq!(
            rows[0],
            vec![SqlValue::Int(7), SqlValue::Str(b"x".to_vec())]
        );
        // $n 显式编号 (乱序引用)
        let (s, n) = parse_prepared(b"SELECT * FROM t WHERE a = $2 AND b = $1").unwrap();
        assert_eq!(n, 2);
        let bound = bind_params(&s, &[SqlValue::Int(10), SqlValue::Int(20)]).unwrap();
        let SqlStmt::Select { conds, .. } = bound else {
            panic!()
        };
        let cj = conds.as_conjuncts().unwrap();
        assert_eq!(cj[0].val, SqlValue::Int(20), "$2 → params[1]");
        assert_eq!(cj[1].val, SqlValue::Int(10));
        // IN / UPDATE sets 占位
        let (s, n) = parse_prepared(b"UPDATE t SET a = ? WHERE b IN (?, ?)").unwrap();
        assert_eq!(n, 3);
        let bound =
            bind_params(&s, &[SqlValue::Int(1), SqlValue::Int(2), SqlValue::Int(3)]).unwrap();
        let SqlStmt::Update { sets, conds, .. } = bound else {
            panic!()
        };
        assert_eq!(sets[0].1, SqlValue::Int(1));
        assert_eq!(
            conds.as_conjuncts().unwrap()[0].set,
            vec![SqlValue::Int(2), SqlValue::Int(3)]
        );
        let (s, _) = parse_prepared(b"SELECT * FROM t WHERE a IN (?, ?, ?)").unwrap();
        let bound =
            bind_params(&s, &[SqlValue::Int(3), SqlValue::Int(1), SqlValue::Int(2)]).unwrap();
        let SqlStmt::Select { conds, .. } = bound else {
            panic!()
        };
        assert_eq!(
            conds.as_conjuncts().unwrap()[0].set,
            vec![SqlValue::Int(1), SqlValue::Int(2), SqlValue::Int(3)]
        );
        // 个数不符 / 混用 / simple query 拒绝 / LIMIT 位置拒绝
        assert!(
            bind_params(&s, &[SqlValue::Int(1)])
                .unwrap_err()
                .contains("missing")
        );
        assert!(parse_prepared(b"SELECT * FROM t WHERE a = ? AND b = $1").is_err());
        assert!(
            parse(b"SELECT * FROM t WHERE a = ?")
                .unwrap_err()
                .contains("prepared")
        );
        assert!(
            parse_prepared(b"SELECT * FROM t LIMIT ?").is_err(),
            "LIMIT 占位不支持"
        );
    }

    #[test]
    fn block_comments_skipped_and_unterminated_rejected() {
        // MySQL COM_QUERY 直连与普通 SQL 都走 parse(): 块注释按空白跳过.
        let s = parse(
            b"/* lead */ SELECT /* mid */ a /* col */ FROM t /* tbl */ WHERE a = 1 /* tail */",
        )
        .unwrap();
        let SqlStmt::Select { table, conds, .. } = s else {
            panic!("expected Select")
        };
        assert_eq!(table, "t");
        assert_eq!(conds.as_conjuncts().unwrap().len(), 1);

        // 预处理路径: 注释内的 `?` 不占位, 只统计真实占位符.
        let (s, n) = parse_prepared(b"SELECT /* ? */ * FROM t WHERE a = ?").unwrap();
        assert_eq!(n, 1);
        let SqlStmt::Select { conds, .. } = s else {
            panic!("expected Select")
        };
        assert_eq!(conds.as_conjuncts().unwrap()[0].val, SqlValue::Param(0));

        // 未闭合块注释显式报错.
        let cases: [&[u8]; 3] = [b"SELECT * FROM t /* unterminated", b"/*", b"SELECT 1 /*/"];
        for sql in cases {
            let err = parse(sql).unwrap_err();
            assert!(err.contains("unterminated block comment"), "{err}");
        }
        let err = parse_prepared(b"SELECT 1 /*").unwrap_err();
        assert!(err.contains("unterminated block comment"), "{err}");

        // 字符串/引号标识符/反引号/dollar-quote/`--` 注释中的 `/*` `*/`
        // 不触发块注释或未闭合错误.
        let s = parse(b"SELECT * FROM t WHERE a = '/* not comment'").unwrap();
        let SqlStmt::Select { conds, .. } = s else {
            panic!("expected Select")
        };
        assert_eq!(
            conds.as_conjuncts().unwrap()[0].val,
            SqlValue::Str(b"/* not comment".to_vec())
        );
        assert!(parse(b"SELECT * FROM t WHERE a = '*/'").is_ok());
        assert!(parse(b"SELECT /* c */ \"a/*b\" FROM t").is_ok());
        assert!(parse(b"SELECT /* c */ `a/*b` FROM t").is_ok());
        assert!(parse(b"SELECT * FROM t WHERE a = $$/*$$").is_ok());
        assert!(parse(b"SELECT * FROM t -- /* unterminated\nWHERE a = 1").is_ok());
    }

    #[test]
    fn sql_size_limits_rejected_explicitly() {
        // 1 MiB + 1: 在 tokenize 前直接拒绝, 不进入逐 token 扫描.
        let too_long = vec![b'a'; 1024 * 1024 + 1];
        let err = parse(&too_long).unwrap_err();
        assert!(err.contains("too long"), "{err}");
        assert!(err.contains("1048576"), "{err}");

        // 131072 token 上限 + 1 个单字符 token.
        let too_many = "(".repeat(131_073);
        let err = parse(too_many.as_bytes()).unwrap_err();
        assert!(err.contains("too many tokens"), "{err}");
        assert!(err.contains("131072"), "{err}");

        // 早返回路径 (SELECT @@ / SET) 必须在 parse_prepared 入口同样受限,
        // 不能因跳过 tokenize() 而绕过 MAX_SQL_LEN.
        let pad = " ".repeat(1024 * 1024);
        for stmt in [
            format!("SELECT @@version_comment LIMIT 1{pad}"),
            format!("SET {pad}"),
            format!("SET TRANSACTION {pad}"),
        ] {
            let err = parse(stmt.as_bytes()).unwrap_err();
            assert!(err.contains("too long"), "{err}");
        }
        // @@ 变量提取必须有数量上限, 防止超长/重复 @@ 输入放大内存.
        let many_vars = format!("SELECT {}", "@@a ".repeat(1025));
        let err = parse(many_vars.as_bytes()).unwrap_err();
        assert!(err.contains("too many system variables"), "{err}");
    }

    #[test]
    fn deeply_nested_having_and_scalar_expr_rejected_not_stack_overflow() {
        // HAVING NOT 前缀
        let sql = format!(
            "SELECT COUNT(*) FROM t GROUP BY x HAVING {}COUNT(*) > 1",
            "NOT ".repeat(200)
        );
        let err = parse(sql.as_bytes()).unwrap_err();
        assert!(err.contains("too deep"), "{err}");

        // HAVING 括号嵌套
        let sql = format!(
            "SELECT COUNT(*) FROM t GROUP BY x HAVING {}COUNT(*) > 1{}",
            "(".repeat(200),
            ")".repeat(200)
        );
        let err = parse(sql.as_bytes()).unwrap_err();
        assert!(err.contains("too deep"), "{err}");

        // 聚合内标量表达式括号嵌套
        let sql = format!("SELECT SUM({}x{}) FROM t", "(".repeat(200), ")".repeat(200));
        let err = parse(sql.as_bytes()).unwrap_err();
        assert!(err.contains("too deep"), "{err}");

        // 合理深度及多个并列嵌套: 递归计数正确恢复, 正常放行.
        let ok = format!(
            "SELECT COUNT(*) FROM t GROUP BY x HAVING {}COUNT(*) > 1{}",
            "(".repeat(20),
            ")".repeat(20)
        );
        assert!(parse(ok.as_bytes()).is_ok());
        assert!(parse(b"SELECT SUM((((x)))) FROM t").is_ok());
        assert!(
            parse(b"SELECT COUNT(*) FROM t GROUP BY x HAVING NOT (NOT (COUNT(*) > 1))").is_ok()
        );
        assert!(
            parse(
                b"SELECT COUNT(*) FROM t GROUP BY x HAVING (COUNT(*) > 1 AND (SUM(y) > 2 OR NOT (COUNT(*) = 3)))"
            )
            .is_ok()
        );
    }

    #[test]
    fn prepared_placeholders_and_keywords_case_insensitive() {
        // 小写关键字 + `?` 占位符.
        let (s, n) = parse_prepared(b"select * from t where a = ? and b = ?").unwrap();
        assert_eq!(n, 2);
        let bound = bind_params(&s, &[SqlValue::Int(7), SqlValue::Str(b"x".to_vec())]).unwrap();
        let SqlStmt::Select { conds, .. } = bound else {
            panic!("expected Select")
        };
        let cj = conds.as_conjuncts().unwrap();
        assert_eq!(cj[0].val, SqlValue::Int(7));
        assert_eq!(cj[1].val, SqlValue::Str(b"x".to_vec()));

        // 混合大小写关键字 + `$n` 显式编号 (乱序引用).
        let (s, n) = parse_prepared(b"SeLeCt * FrOm t WhErE a = $2 AnD b = $1").unwrap();
        assert_eq!(n, 2);
        let bound = bind_params(&s, &[SqlValue::Int(10), SqlValue::Int(20)]).unwrap();
        let SqlStmt::Select { conds, .. } = bound else {
            panic!("expected Select")
        };
        let cj = conds.as_conjuncts().unwrap();
        assert_eq!(cj[0].val, SqlValue::Int(20), "$2 -> params[1]");
        assert_eq!(cj[1].val, SqlValue::Int(10), "$1 -> params[0]");

        // 小写 SELECT @@ 系统变量探测 (无整条 SQL 大写拷贝).
        let s = parse(b"sElEcT @@version_comment LIMIT 1").unwrap();
        assert!(matches!(
            s,
            SqlStmt::SystemVarStub { vars }
                if vars.len() == 1 && vars[0] == "version_comment"
        ));

        // SET [SESSION] TRANSACTION 大小写不敏感.
        let (s, n) = parse_prepared(b"set session transaction read only").unwrap();
        assert_eq!(n, 0);
        assert_eq!(
            s,
            SqlStmt::SetTransaction {
                iso: None,
                read_only: Some(true),
                session: true,
            }
        );
        let (s, _) = parse_prepared(b"SeT TrAnSaCtIoN IsOlAtIoN lEvEl ReAd CoMmItTeD").unwrap();
        assert_eq!(
            s,
            SqlStmt::SetTransaction {
                iso: Some(TxnIso::ReadCommitted),
                read_only: None,
                session: false,
            }
        );
        let (s, _) =
            parse_prepared(b"SET session TRANSACTION ISOLATION LEVEL SERIALIZABLE READ WRITE")
                .unwrap();
        assert_eq!(
            s,
            SqlStmt::SetTransaction {
                iso: Some(TxnIso::Serializable),
                read_only: Some(false),
                session: true,
            }
        );
    }

    #[test]
    fn non_ascii_leading_sql_reports_error_without_panic() {
        // 旧实现 head[..3] 按字节切 UTF-8, 非 ASCII 开头且长度 >= 3 时 panic.
        let err = parse("🚀 SELECT 1".as_bytes()).unwrap_err();
        assert!(err.contains("unexpected character"), "{err}");
        let err = parse_prepared("éé".as_bytes()).unwrap_err();
        assert!(!err.is_empty());
    }
}
