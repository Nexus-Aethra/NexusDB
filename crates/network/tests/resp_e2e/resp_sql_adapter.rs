use super::*;

/// SQL 表显式开启 adapter 后，`table:pk` 的 HGET 走 RowGet；未开 schema 的同形
/// key 仍按原生 Hash 处理，覆盖 schema miss 回落与 RESP 文本投影。
#[test]
fn resp_sql_row_adapter_hget_primary_key() {
    let (server, mgr) = start_server(None);
    mgr.create_table("app", "users").unwrap();
    let schema = TableSchema::new(
        vec![
            Column {
                name: "id".into(),
                ty: ColType::I64,
                nullable: false,
                default: None,
            },
            Column {
                name: "name".into(),
                ty: ColType::Str,
                nullable: false,
                default: None,
            },
            Column {
                name: "active".into(),
                ty: ColType::Bool,
                nullable: false,
                default: None,
            },
            Column {
                name: "count".into(),
                ty: ColType::I64,
                nullable: false,
                default: None,
            },
            Column {
                name: "score".into(),
                ty: ColType::F64,
                nullable: false,
                default: None,
            },
        ],
        0,
        &[],
        &[],
        &[],
        &[],
        &[],
    )
    .unwrap()
    .with_resp_row_adapter(true);
    mgr.set_table_schema("app", "users", &schema).unwrap();
    let pk = storage::keyspace::encode_idx(5).to_vec();
    let out = mgr.batch_ops(&[BatchOp::RowPut {
        db: Arc::from("app"),
        table: Arc::from("users"),
        pk,
        values: vec![
            ColValue::I64(5),
            ColValue::Bytes(b"alice".to_vec()),
            ColValue::I64(1),
            ColValue::I64(10),
            ColValue::F64(1.5),
        ],
    }]);
    assert!(matches!(
        out.as_slice(),
        [shard_manager::BatchResult::PutOk]
    ));

    let mut s = connect(&server);
    s.write_all(&cmd(&[b"HGET", b"users:5", b"name"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$5\r\nalice\r\n");
    s.write_all(&cmd(&[b"HGET", b"users:5", b"active"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\n1\r\n");
    // HSET 多列由 RowUpdate 一次完成；SQL 表中的既有列不计为 Redis "new field"。
    s.write_all(&cmd(&[
        b"HSET", b"users:5", b"name", b"beth", b"active", b"0",
    ]))
    .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"HMSET", b"users:5", b"name", b"cara"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"HGET", b"users:5", b"name"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$4\r\ncara\r\n");
    s.write_all(&cmd(&[b"HINCRBY", b"users:5", b"count", b"7"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":17\r\n");
    s.write_all(&cmd(&[b"HINCRBYFLOAT", b"users:5", b"score", b"0.25"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$4\r\n1.75\r\n");
    s.write_all(&cmd(&[
        b"HMGET", b"users:5", b"name", b"missing", b"active",
    ]))
    .unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*3\r\n$4\r\ncara\r\n$-1\r\n$1\r\n0\r\n"
    );
    s.write_all(&cmd(&[b"HGETALL", b"users:5"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*10\r\n$2\r\nid\r\n$1\r\n5\r\n$4\r\nname\r\n$4\r\ncara\r\n$6\r\nactive\r\n$1\r\n0\r\n$5\r\ncount\r\n$2\r\n17\r\n$5\r\nscore\r\n$4\r\n1.75\r\n"
    );
    s.write_all(&cmd(&[b"HKEYS", b"users:5"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*5\r\n$2\r\nid\r\n$4\r\nname\r\n$6\r\nactive\r\n$5\r\ncount\r\n$5\r\nscore\r\n"
    );
    s.write_all(&cmd(&[b"HVALS", b"users:5"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*5\r\n$1\r\n5\r\n$4\r\ncara\r\n$1\r\n0\r\n$2\r\n17\r\n$4\r\n1.75\r\n"
    );
    s.write_all(&cmd(&[b"HLEN", b"users:5"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":5\r\n");
    s.write_all(&cmd(&[b"HEXISTS", b"users:5", b"name"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"HEXISTS", b"users:5", b"missing"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"HSTRLEN", b"users:5", b"name"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":4\r\n");
    // SQL row 的字段顺序是 schema 顺序；HRANDFIELD v1 取其中确定的前 N 项。
    s.write_all(&cmd(&[b"HRANDFIELD", b"users:5", b"2", b"WITHVALUES"]))
        .unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*4\r\n$2\r\nid\r\n$1\r\n5\r\n$4\r\nname\r\n$4\r\ncara\r\n"
    );
    s.write_all(&cmd(&[b"HSCAN", b"users:5", b"0"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*2\r\n$1\r\n0\r\n*10\r\n$2\r\nid\r\n$1\r\n5\r\n$4\r\nname\r\n$4\r\ncara\r\n$6\r\nactive\r\n$1\r\n0\r\n$5\r\ncount\r\n$2\r\n17\r\n$5\r\nscore\r\n$4\r\n1.75\r\n"
    );
    // 反向核验：RESP patch 的唯一真相源仍是 SQL row，不存在 Hash 镜像。
    let out = mgr.batch_ops(&[BatchOp::RowGet {
        db: Arc::from("app"),
        table: Arc::from("users"),
        pk: storage::keyspace::encode_idx(5).to_vec(),
    }]);
    let row = match out.as_slice() {
        [shard_manager::BatchResult::GetValue(Some(row))] => row,
        other => panic!("unexpected row reply: {other:?}"),
    };
    let values = storage::row::decode_row(&schema, row).unwrap();
    assert_eq!(values[1], ColValue::Bytes(b"cara".to_vec()));
    assert_eq!(values[2], ColValue::I64(0));
    assert_eq!(values[3], ColValue::I64(17));
    assert_eq!(values[4], ColValue::F64(1.75));
    s.write_all(&cmd(&[b"DEL", b"users:5"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"HGET", b"users:5", b"name"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");
    s.write_all(&cmd(&[b"HGET", b"users:6", b"name"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");
    // 主键类型不匹配必须报错，不能退化为 Hash miss 或扫描。
    s.write_all(&cmd(&[b"HGET", b"users:not-a-number", b"id"]))
        .unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-ERR"));

    // 无 schema 的 table:key:subkey 保持既有分表 + Hash 语义。
    s.write_all(&cmd(&[b"HSET", b"legacy:key:sub", b"f", b"v"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"HGET", b"legacy:key:sub", b"f"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\nv\r\n");

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}

/// SQL 剥离后 RESP 行为回归: CREATE/INSERT 是未知命令, SELECT 严格选库.
#[test]
fn resp_sql_removed_pure_redis_semantics() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    // CREATE / INSERT → unknown command
    s.write_all(&cmd(&[
        b"CREATE", b"TABLE", b"t", b"(a", b"INT", b"PRIMARY", b"KEY)",
    ]))
    .unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-ERR unknown command 'create'"));
    s.write_all(&cmd(&[b"INSERT", b"INTO", b"t", b"VALUES", b"(1)"]))
        .unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-ERR unknown command 'insert'"));

    // SELECT 恢复严格 arity=2 整数
    s.write_all(&cmd(&[b"SELECT", b"*", b"FROM", b"t"]))
        .unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-ERR wrong number of arguments"));
    s.write_all(&cmd(&[b"SELECT", b"abc"])).unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-ERR"));
    // 选库语义不变 (e2e 环境 "app" 是 resolver id 1)
    s.write_all(&cmd(&[b"SELECT", b"1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}
