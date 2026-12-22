use super::*;

/// ⭐ Phase H: Hash 全命令面 (HSET/HGET/HMGET/HDEL/HGETALL/HINCRBY/WRONGTYPE...).
#[test]
fn resp_hash_commands() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    // HSET 多 field → 新增数; 重复 HSET 更新 → :0
    s.write_all(&cmd(&[b"HSET", b"h1", b"f1", b"v1", b"f2", b"v2"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");
    s.write_all(&cmd(&[b"HSET", b"h1", b"f1", b"v1x"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");

    // HGET / miss / HEXISTS / HLEN
    s.write_all(&cmd(&[b"HGET", b"h1", b"f1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$3\r\nv1x\r\n");
    s.write_all(&cmd(&[b"HGET", b"h1", b"nope"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");
    s.write_all(&cmd(&[b"HEXISTS", b"h1", b"f2"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"HEXISTS", b"h1", b"nope"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"HLEN", b"h1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");

    // HMGET 按输入序 (含 miss)
    s.write_all(&cmd(&[b"HMGET", b"h1", b"f2", b"nope", b"f1"]))
        .unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*3\r\n$2\r\nv2\r\n$-1\r\n$3\r\nv1x\r\n"
    );

    // HGETALL (field 按 BTree 字典序) / HKEYS / HVALS
    s.write_all(&cmd(&[b"HGETALL", b"h1"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*4\r\n$2\r\nf1\r\n$3\r\nv1x\r\n$2\r\nf2\r\n$2\r\nv2\r\n"
    );
    s.write_all(&cmd(&[b"HKEYS", b"h1"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*2\r\n$2\r\nf1\r\n$2\r\nf2\r\n"
    );
    s.write_all(&cmd(&[b"HVALS", b"h1"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*2\r\n$3\r\nv1x\r\n$2\r\nv2\r\n"
    );

    // HSCAN v1: 单次全量, cursor "0"
    s.write_all(&cmd(&[b"HSCAN", b"h1", b"0"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*2\r\n$1\r\n0\r\n*4\r\n$2\r\nf1\r\n$3\r\nv1x\r\n$2\r\nf2\r\n$2\r\nv2\r\n"
    );

    // HSETNX: 已存在 :0, 新 field :1
    s.write_all(&cmd(&[b"HSETNX", b"h1", b"f1", b"zzz"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"HSETNX", b"h1", b"f3", b"v3"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");

    // HINCRBY / HINCRBYFLOAT (原生二进制数值, 渲染回字符串)
    s.write_all(&cmd(&[b"HINCRBY", b"h1", b"cnt", b"5"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":5\r\n");
    s.write_all(&cmd(&[b"HINCRBY", b"h1", b"cnt", b"-2"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");
    s.write_all(&cmd(&[b"HGET", b"h1", b"cnt"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\n3\r\n");
    s.write_all(&cmd(&[b"HINCRBYFLOAT", b"h1", b"fl", b"1.5"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$3\r\n1.5\r\n");

    // HMSET → +OK
    s.write_all(&cmd(&[b"HMSET", b"h2", b"a", b"1", b"b", b"2"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");

    // HDEL 多 field (含 miss) → 实删数; count 归 0 后 HLEN=0
    s.write_all(&cmd(&[b"HDEL", b"h2", b"a", b"nope", b"b"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");
    s.write_all(&cmd(&[b"HLEN", b"h2"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");

    // WRONGTYPE 双向: String key 上 HSET; Hash key 上 GET
    s.write_all(&cmd(&[b"SET", b"str1", b"v"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"HSET", b"str1", b"f", b"v"])).unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-WRONGTYPE"));
    s.write_all(&cmd(&[b"GET", b"h1"])).unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-WRONGTYPE"));

    // DEL 整 hash → :1; 之后 HGETALL 空、HLEN 0
    s.write_all(&cmd(&[b"DEL", b"h1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"HGETALL", b"h1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"*0\r\n");
    s.write_all(&cmd(&[b"HLEN", b"h1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}

/// SQL adapter 的 HDEL 是字段级 NULL 更新，不删除整行；仅允许 nullable 非主键列。
#[test]
fn resp_sql_row_adapter_hdel_unsets_nullable_column() {
    let (server, mgr) = start_server(None);
    mgr.create_table("app", "profiles").unwrap();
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
                name: "nickname".into(),
                ty: ColType::Str,
                nullable: true,
                default: None,
            },
        ],
        0,
        &[1],
        &[],
        &[],
        &[],
        &[],
    )
    .unwrap()
    .with_resp_row_adapter(true);
    mgr.set_table_schema("app", "profiles", &schema).unwrap();
    let out = mgr.batch_ops(&[BatchOp::RowPut {
        db: Arc::from("app"),
        table: Arc::from("profiles"),
        pk: storage::keyspace::encode_idx(7).to_vec(),
        values: vec![
            ColValue::I64(7),
            ColValue::Bytes(b"alice".to_vec()),
            ColValue::Bytes(b"ally".to_vec()),
        ],
    }]);
    assert!(matches!(
        out.as_slice(),
        [shard_manager::BatchResult::PutOk]
    ));

    let mut s = connect(&server);
    s.write_all(&cmd(&[b"HDEL", b"profiles:7", b"nickname"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"HGET", b"profiles:7", b"nickname"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");
    // NULL 在 RESP Hash 视图中就是字段不存在，聚合命令不再枚举它。
    s.write_all(&cmd(&[b"HLEN", b"profiles:7"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");
    s.write_all(&cmd(&[b"HGETALL", b"profiles:7"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*4\r\n$2\r\nid\r\n$1\r\n7\r\n$4\r\nname\r\n$5\r\nalice\r\n"
    );
    // HSETNX 的“是否为空”判断与写入必须在同一 shard 原子完成。
    s.write_all(&cmd(&[b"HSETNX", b"profiles:7", b"nickname", b"ally"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"HSETNX", b"profiles:7", b"nickname", b"other"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"HGET", b"profiles:7", b"nickname"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$4\r\nally\r\n");
    // 缺行 HSET 走 core 内原子 UPSERT；必须提供所有无默认的 NOT NULL 列。
    s.write_all(&cmd(&[
        b"HSET",
        b"profiles:8",
        b"name",
        b"bob",
        b"nickname",
        b"bobby",
    ]))
    .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");
    s.write_all(&cmd(&[b"HGET", b"profiles:8", b"name"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$3\r\nbob\r\n");
    // HQUERY 复用 SQL 查询路径：主键点查与普通条件扫描均以二维 RESP 数组返回。
    s.write_all(&cmd(&[
        b"HQUERY",
        b"profiles",
        b"WHERE",
        b"id",
        b"=",
        b"8",
        b"FIELDS",
        b"id",
        b"name",
        b"LIMIT",
        b"10",
    ]))
    .unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*1\r\n*2\r\n$1\r\n8\r\n$3\r\nbob\r\n"
    );
    s.write_all(&cmd(&[
        b"HQUERY",
        b"profiles",
        b"WHERE",
        b"name",
        b">=",
        b"alice",
        b"FIELDS",
        b"id",
        b"name",
        b"LIMIT",
        b"10",
    ]))
    .unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*2\r\n*2\r\n$1\r\n7\r\n$5\r\nalice\r\n*2\r\n$1\r\n8\r\n$3\r\nbob\r\n"
    );
    s.write_all(&cmd(&[b"HSET", b"profiles:9", b"nickname", b"no-name"]))
        .unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-ERR"));
    // 写回后首次 HDEL 计数为 1，重复 HDEL 才是 0，整行仍然存在。
    s.write_all(&cmd(&[b"HDEL", b"profiles:7", b"nickname", b"nickname"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"HDEL", b"profiles:7", b"nickname"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"HGET", b"profiles:7", b"name"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$5\r\nalice\r\n");
    s.write_all(&cmd(&[b"HDEL", b"profiles:7", b"name"]))
        .unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-ERR cannot HDEL NOT NULL"));
    s.write_all(&cmd(&[b"HDEL", b"profiles:7", b"id"])).unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-ERR cannot HDEL SQL primary key"));

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}
