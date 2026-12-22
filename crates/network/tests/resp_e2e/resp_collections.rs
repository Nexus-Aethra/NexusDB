use super::*;

/// ⭐ Phase Set: Set 命令面 (SADD/SREM/SISMEMBER/SMEMBERS/SCARD/SPOP + 代数).
#[test]
fn resp_set_commands() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    // SADD 去重: 新增 2, 重复 0
    s.write_all(&cmd(&[b"SADD", b"s1", b"a", b"b"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");
    s.write_all(&cmd(&[b"SADD", b"s1", b"a", b"c"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");

    // SISMEMBER / SCARD / SMEMBERS (BTree 序)
    s.write_all(&cmd(&[b"SISMEMBER", b"s1", b"b"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"SISMEMBER", b"s1", b"zz"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"SCARD", b"s1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");
    s.write_all(&cmd(&[b"SMEMBERS", b"s1"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n"
    );

    // SSCAN v1
    s.write_all(&cmd(&[b"SSCAN", b"s1", b"0"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*2\r\n$1\r\n0\r\n*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n"
    );

    // SREM (含 miss)
    s.write_all(&cmd(&[b"SREM", b"s1", b"a", b"zz"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"SCARD", b"s1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");

    // SPOP: 弹出后 card-1; SRANDMEMBER 不删
    s.write_all(&cmd(&[b"SRANDMEMBER", b"s1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\nb\r\n"); // BTree 序首个
    s.write_all(&cmd(&[b"SPOP", b"s1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\nb\r\n");
    s.write_all(&cmd(&[b"SCARD", b"s1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    // 空集 SPOP → nil
    s.write_all(&cmd(&[b"SPOP", b"empty"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");

    // 代数: SINTER / SUNION / SDIFF (跨 shard 聚合)
    s.write_all(&cmd(&[b"SADD", b"x1", b"a", b"b", b"c"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");
    s.write_all(&cmd(&[b"SADD", b"x2", b"b", b"c", b"d"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");
    s.write_all(&cmd(&[b"SINTER", b"x1", b"x2"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"*2\r\n$1\r\nb\r\n$1\r\nc\r\n");
    s.write_all(&cmd(&[b"SDIFF", b"x1", b"x2"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"*1\r\n$1\r\na\r\n");
    s.write_all(&cmd(&[b"SUNION", b"x1", b"x2"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*4\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n"
    );

    // WRONGTYPE: String key 上 SADD; Set key 与 Hash 互斥
    s.write_all(&cmd(&[b"SET", b"strk", b"v"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"SADD", b"strk", b"m"])).unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-WRONGTYPE"));
    s.write_all(&cmd(&[b"HSET", b"s1", b"f", b"v"])).unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-WRONGTYPE"));

    // DEL 整 set → :1, 之后空
    s.write_all(&cmd(&[b"DEL", b"s1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"SCARD", b"s1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ Phase L: List 命令面 (LPUSH/RPUSH/LPOP/RPOP/LRANGE/LINDEX/LSET/LLEN).
#[test]
fn resp_list_commands() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    // RPUSH a b c → [a,b,c]; LPUSH x y → [y,x,a,b,c]
    s.write_all(&cmd(&[b"RPUSH", b"l1", b"a", b"b", b"c"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");
    s.write_all(&cmd(&[b"LPUSH", b"l1", b"x", b"y"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":5\r\n"); // [y,x,a,b,c]

    // LLEN / LRANGE 全量 / 负索引
    s.write_all(&cmd(&[b"LLEN", b"l1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":5\r\n");
    s.write_all(&cmd(&[b"LRANGE", b"l1", b"0", b"-1"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*5\r\n$1\r\ny\r\n$1\r\nx\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n"
    );
    s.write_all(&cmd(&[b"LRANGE", b"l1", b"1", b"3"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*3\r\n$1\r\nx\r\n$1\r\na\r\n$1\r\nb\r\n"
    );

    // LINDEX 正/负/越界
    s.write_all(&cmd(&[b"LINDEX", b"l1", b"0"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\ny\r\n");
    s.write_all(&cmd(&[b"LINDEX", b"l1", b"-1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\nc\r\n");
    s.write_all(&cmd(&[b"LINDEX", b"l1", b"99"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");

    // LSET + 越界报错
    s.write_all(&cmd(&[b"LSET", b"l1", b"0", b"Y"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"LINDEX", b"l1", b"0"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\nY\r\n");
    s.write_all(&cmd(&[b"LSET", b"l1", b"99", b"z"])).unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-ERR"));

    // LPOP / RPOP 单个
    s.write_all(&cmd(&[b"LPOP", b"l1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\nY\r\n");
    s.write_all(&cmd(&[b"RPOP", b"l1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\nc\r\n");
    s.write_all(&cmd(&[b"LLEN", b"l1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n"); // [x,a,b]

    // LPOP count → 数组
    s.write_all(&cmd(&[b"LPOP", b"l1", b"2"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"*2\r\n$1\r\nx\r\n$1\r\na\r\n");

    // 空 list LPOP → nil
    s.write_all(&cmd(&[b"RPOP", b"l1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\nb\r\n");
    s.write_all(&cmd(&[b"LPOP", b"l1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");
    s.write_all(&cmd(&[b"LLEN", b"l1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");

    // WRONGTYPE: String key 上 LPUSH
    s.write_all(&cmd(&[b"SET", b"lk", b"v"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"LPUSH", b"lk", b"m"])).unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-WRONGTYPE"));

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ Phase Z: ZSet 命令面 (ZADD/ZSCORE/ZRANGE/ZRANGEBYSCORE/ZRANK/ZINCRBY...).
#[test]
fn resp_zset_commands() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    // ZADD 3 成员 (乱序 score); 更新已存在成员 score → 新增 0
    s.write_all(&cmd(&[b"ZADD", b"z1", b"3", b"c", b"1", b"a", b"2", b"b"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");
    s.write_all(&cmd(&[b"ZADD", b"z1", b"5", b"a"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");

    // ZCARD / ZSCORE (整数 score 渲染无 .0)
    s.write_all(&cmd(&[b"ZCARD", b"z1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");
    s.write_all(&cmd(&[b"ZSCORE", b"z1", b"b"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\n2\r\n");
    s.write_all(&cmd(&[b"ZSCORE", b"z1", b"nope"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");

    // 现在 score: b=2, c=3, a=5 → 按 score 升序 [b,c,a]
    s.write_all(&cmd(&[b"ZRANGE", b"z1", b"0", b"-1"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*3\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\na\r\n"
    );
    // WITHSCORES
    s.write_all(&cmd(&[b"ZRANGE", b"z1", b"0", b"1", b"WITHSCORES"]))
        .unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*4\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\nc\r\n$1\r\n3\r\n"
    );
    // ZREVRANGE
    s.write_all(&cmd(&[b"ZREVRANGE", b"z1", b"0", b"-1"]))
        .unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*3\r\n$1\r\na\r\n$1\r\nc\r\n$1\r\nb\r\n"
    );

    // ZRANGEBYSCORE
    s.write_all(&cmd(&[b"ZRANGEBYSCORE", b"z1", b"2", b"3"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"*2\r\n$1\r\nb\r\n$1\r\nc\r\n");
    s.write_all(&cmd(&[b"ZRANGEBYSCORE", b"z1", b"-inf", b"+inf"]))
        .unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*3\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\na\r\n"
    );

    // ZRANK / ZREVRANK (b 排名 0, a 排名 2)
    s.write_all(&cmd(&[b"ZRANK", b"z1", b"b"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"ZRANK", b"z1", b"a"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");
    s.write_all(&cmd(&[b"ZREVRANK", b"z1", b"a"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"ZRANK", b"z1", b"nope"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");

    // ZINCRBY: b 2 → 4.5
    s.write_all(&cmd(&[b"ZINCRBY", b"z1", b"2.5", b"b"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$3\r\n4.5\r\n");
    s.write_all(&cmd(&[b"ZSCORE", b"z1", b"b"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$3\r\n4.5\r\n");

    // ZREM
    s.write_all(&cmd(&[b"ZREM", b"z1", b"c", b"nope"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"ZCARD", b"z1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");

    // WRONGTYPE: String key 上 ZADD
    s.write_all(&cmd(&[b"SET", b"zstr", b"v"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"ZADD", b"zstr", b"1", b"m"])).unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-WRONGTYPE"));

    // DEL 整 zset (清 member 索引 + score 索引 + meta)
    s.write_all(&cmd(&[b"DEL", b"z1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"ZCARD", b"z1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"ZRANGE", b"z1", b"0", b"-1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"*0\r\n");

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}
