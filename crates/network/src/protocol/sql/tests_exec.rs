// SQL 解析器测试（预处理/语句部分）。
use super::*;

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
    let bound = bind_params(&s, &[SqlValue::Int(1), SqlValue::Int(2), SqlValue::Int(3)]).unwrap();
    let SqlStmt::Update { sets, conds, .. } = bound else {
        panic!()
    };
    assert_eq!(sets[0].1, SqlValue::Int(1));
    assert_eq!(
        conds.as_conjuncts().unwrap()[0].set,
        vec![SqlValue::Int(2), SqlValue::Int(3)]
    );
    let (s, _) = parse_prepared(b"SELECT * FROM t WHERE a IN (?, ?, ?)").unwrap();
    let bound = bind_params(&s, &[SqlValue::Int(3), SqlValue::Int(1), SqlValue::Int(2)]).unwrap();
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
    let s =
        parse(b"/* lead */ SELECT /* mid */ a /* col */ FROM t /* tbl */ WHERE a = 1 /* tail */")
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
    assert!(parse(b"SELECT COUNT(*) FROM t GROUP BY x HAVING NOT (NOT (COUNT(*) > 1))").is_ok());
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
        parse_prepared(b"SET session TRANSACTION ISOLATION LEVEL SERIALIZABLE READ WRITE").unwrap();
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
