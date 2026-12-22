use super::*;

/// 通用 GET/MGET 遇到 vector 必须明确报错, 旧 tag 渲染保持兼容.
#[test]
fn resp_get_vector_requires_getvec_and_legacy_tags_unchanged() {
    let (server, mgr) = start_server(None);
    let vector =
        network::value_codec::encode_value(network::value_codec::TAG_VEC, b"NXV1\x01\x00\x08\x00");
    mgr.put("app", "kv", b"vec", &vector, 0).unwrap();
    let mut s = connect(&server);

    s.write_all(&cmd(&[b"GET", b"vec"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"-ERR vector value requires GETVEC\r\n".to_vec()
    );
    s.write_all(&cmd(&[b"MGET", b"vec", b"missing"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"-ERR vector value requires GETVEC\r\n".to_vec()
    );

    // TYPE 必须识别新类型，不能继续伪装成 string。
    s.write_all(&cmd(&[b"TYPE", b"vec"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+vector\r\n".to_vec());

    // GETSET/GETDEL 在修改数据前拒绝 vector，失败后原值必须保持不变。
    s.write_all(&cmd(&[b"GETSET", b"vec", b"replacement"]))
        .unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"-ERR vector value requires GETVEC\r\n".to_vec()
    );
    assert_eq!(
        mgr.get("app", "kv", b"vec", 0).unwrap(),
        Some(vector.clone())
    );
    s.write_all(&cmd(&[b"GETDEL", b"vec"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"-ERR vector value requires GETVEC\r\n".to_vec()
    );
    assert_eq!(
        mgr.get("app", "kv", b"vec", 0).unwrap(),
        Some(vector.clone())
    );

    // LPOP 必须先预检，失败不能把 vector 元素删掉。
    mgr.batch_ops(&[BatchOp::LPush {
        db: "app".into(),
        table: "kv".into(),
        key: b"list".to_vec(),
        values: vec![vector.clone()],
        left: true,
    }]);
    s.write_all(&cmd(&[b"LPOP", b"list"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"-ERR vector value requires GETVEC\r\n".to_vec()
    );
    assert_eq!(
        mgr.batch_ops(&[BatchOp::LLen {
            db: "app".into(),
            table: "kv".into(),
            key: b"list".to_vec(),
        }])[0],
        BatchResult::Integer(1)
    );

    // count=0 也不能绕过 WRONGTYPE 检查。
    s.write_all(&cmd(&[b"SET", b"string", b"x"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"LPOP", b"string", b"0"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec()
    );

    s.write_all(&cmd(&[b"SET", b"legacy", b"hello"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"GET", b"legacy"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$5\r\nhello\r\n");
    s.write_all(&cmd(&[b"INCR", b"legacy_int"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"GET", b"legacy_int"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\n1\r\n");

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ Phase S: String 范围/杂项命令 (GETRANGE/SETRANGE/GETDEL/GETSET/MSETNX).
#[test]
fn resp_string_range_and_misc() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    // GETSET: 旧值 nil (新 key), 返回 nil 并写入
    s.write_all(&cmd(&[b"GETSET", b"gs", b"v1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");
    s.write_all(&cmd(&[b"GETSET", b"gs", b"v2"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$2\r\nv1\r\n");
    s.write_all(&cmd(&[b"GET", b"gs"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$2\r\nv2\r\n");

    // GETDEL: 返回旧值并删除
    s.write_all(&cmd(&[b"GETDEL", b"gs"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$2\r\nv2\r\n");
    s.write_all(&cmd(&[b"GET", b"gs"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");
    // GETDEL miss → nil
    s.write_all(&cmd(&[b"GETDEL", b"nope"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");

    // GETRANGE: Redis 文档用例 "This is a string"
    s.write_all(&cmd(&[b"SET", b"gr", b"This is a string"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"GETRANGE", b"gr", b"0", b"3"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$4\r\nThis\r\n");
    s.write_all(&cmd(&[b"GETRANGE", b"gr", b"-3", b"-1"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$3\r\ning\r\n");
    s.write_all(&cmd(&[b"GETRANGE", b"gr", b"0", b"-1"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$16\r\nThis is a string\r\n");
    // start > end → 空
    s.write_all(&cmd(&[b"GETRANGE", b"gr", b"10", b"2"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$0\r\n\r\n");

    // SETRANGE: 覆盖写 + 返回新长度; Redis 文档用例
    s.write_all(&cmd(&[b"SET", b"sr", b"Hello World"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"SETRANGE", b"sr", b"6", b"Redis"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":11\r\n");
    s.write_all(&cmd(&[b"GET", b"sr"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$11\r\nHello Redis\r\n");
    // SETRANGE 零扩展 (新 key, offset 5)
    s.write_all(&cmd(&[b"SETRANGE", b"sr2", b"5", b"abc"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":8\r\n");
    s.write_all(&cmd(&[b"GET", b"sr2"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"$8\r\n\x00\x00\x00\x00\x00abc\r\n"
    );

    // MSETNX: 全不存在 → :1; 任一存在 → :0 (且不覆盖已存在的)
    s.write_all(&cmd(&[b"MSETNX", b"nx1", b"a", b"nx2", b"b"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"MSETNX", b"nx2", b"x", b"nx3", b"c"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"GET", b"nx1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\na\r\n");

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}
