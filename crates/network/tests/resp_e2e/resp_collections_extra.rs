use super::*;

/// ⭐ C1: 命令空洞补齐 e2e (ZCOUNT/ZMSCORE/ZPOP + SMISMEMBER/SINTERCARD/SPOP count + HSTRLEN/HRANDFIELD).
#[test]
fn resp_c1_command_holes() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    // ---- ZSet ----
    s.write_all(&cmd(&[b"ZADD", b"cz", b"1", b"a", b"2", b"b", b"3", b"c"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");
    s.write_all(&cmd(&[b"ZCOUNT", b"cz", b"2", b"+inf"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");
    s.write_all(&cmd(&[b"ZMSCORE", b"cz", b"a", b"nope", b"c"]))
        .unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*3\r\n$1\r\n1\r\n$-1\r\n$1\r\n3\r\n"
    );
    // ZPOPMIN 弹最小 (member+score)
    s.write_all(&cmd(&[b"ZPOPMIN", b"cz"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"*2\r\n$1\r\na\r\n$1\r\n1\r\n");
    // ZPOPMAX 2 个
    s.write_all(&cmd(&[b"ZPOPMAX", b"cz", b"2"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*4\r\n$1\r\nc\r\n$1\r\n3\r\n$1\r\nb\r\n$1\r\n2\r\n"
    );
    s.write_all(&cmd(&[b"ZCARD", b"cz"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");

    // ---- Set ----
    s.write_all(&cmd(&[b"SADD", b"cs1", b"a", b"b", b"c"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");
    s.write_all(&cmd(&[b"SMISMEMBER", b"cs1", b"a", b"x", b"c"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"*3\r\n:1\r\n:0\r\n:1\r\n");
    s.write_all(&cmd(&[b"SADD", b"cs2", b"b", b"c", b"d"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");
    s.write_all(&cmd(&[b"SINTERCARD", b"2", b"cs1", b"cs2"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");
    s.write_all(&cmd(&[b"SINTERCARD", b"2", b"cs1", b"cs2", b"LIMIT", b"1"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    // SRANDMEMBER count (不删) + SPOP count (删)
    s.write_all(&cmd(&[b"SRANDMEMBER", b"cs1", b"2"])).unwrap();
    let r = read_replies(&mut s, 1);
    assert!(
        r[0].starts_with(b"*2\r\n"),
        "SRANDMEMBER 2 应回 2 项: {:?}",
        r[0]
    );
    s.write_all(&cmd(&[b"SCARD", b"cs1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");
    s.write_all(&cmd(&[b"SPOP", b"cs1", b"2"])).unwrap();
    let r = read_replies(&mut s, 1);
    assert!(r[0].starts_with(b"*2\r\n"), "SPOP 2 应回 2 项: {:?}", r[0]);
    s.write_all(&cmd(&[b"SCARD", b"cs1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");

    // ---- Hash ----
    s.write_all(&cmd(&[b"HSET", b"ch", b"f1", b"hello", b"f2", b"world!"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");
    s.write_all(&cmd(&[b"HSTRLEN", b"ch", b"f2"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":6\r\n");
    s.write_all(&cmd(&[b"HSTRLEN", b"ch", b"nope"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    // HRANDFIELD 无 count → 单 bulk; count 2 → *2; WITHVALUES → *4
    s.write_all(&cmd(&[b"HRANDFIELD", b"ch"])).unwrap();
    let r = read_replies(&mut s, 1);
    assert!(r[0].starts_with(b"$2\r\nf"), "单 field bulk: {:?}", r[0]);
    s.write_all(&cmd(&[b"HRANDFIELD", b"ch", b"2"])).unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"*2\r\n"));
    s.write_all(&cmd(&[b"HRANDFIELD", b"ch", b"2", b"WITHVALUES"]))
        .unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"*4\r\n"));
    // 不存在 key: HRANDFIELD → nil / *0
    s.write_all(&cmd(&[b"HRANDFIELD", b"nokey"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ C2: List 中段操作 e2e (LREM/LTRIM/LPOS/LINSERT).
#[test]
fn resp_c2_list_mid_ops() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    // [a, b, a, c, a]
    s.write_all(&cmd(&[b"RPUSH", b"ml", b"a", b"b", b"a", b"c", b"a"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":5\r\n");

    // LPOS
    s.write_all(&cmd(&[b"LPOS", b"ml", b"a"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"LPOS", b"ml", b"a", b"COUNT", b"0"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"*3\r\n:0\r\n:2\r\n:4\r\n");
    s.write_all(&cmd(&[b"LPOS", b"ml", b"a", b"RANK", b"-1"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":4\r\n");
    s.write_all(&cmd(&[b"LPOS", b"ml", b"nope"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");

    // LREM 从尾删 1 个 a → [a, b, a, c]
    s.write_all(&cmd(&[b"LREM", b"ml", b"-1", b"a"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"LRANGE", b"ml", b"0", b"-1"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*4\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\na\r\n$1\r\nc\r\n"
    );

    // LINSERT AFTER b → [a, b, x, a, c]
    s.write_all(&cmd(&[b"LINSERT", b"ml", b"AFTER", b"b", b"x"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":5\r\n");
    s.write_all(&cmd(&[b"LINSERT", b"ml", b"BEFORE", b"nope", b"y"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":-1\r\n");

    // LTRIM 1..=3 → [b, x, a]
    s.write_all(&cmd(&[b"LTRIM", b"ml", b"1", b"3"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"LRANGE", b"ml", b"0", b"-1"])).unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*3\r\n$1\r\nb\r\n$1\r\nx\r\n$1\r\na\r\n"
    );
    // 空洞后 LINDEX/LPOP 正确
    s.write_all(&cmd(&[b"LINDEX", b"ml", b"-1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\na\r\n");
    s.write_all(&cmd(&[b"LPOP", b"ml"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\nb\r\n");
    s.write_all(&cmd(&[b"LLEN", b"ml"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ C3: *STORE 变体 e2e (SINTERSTORE/SUNIONSTORE/SDIFFSTORE/ZINTERSTORE/ZUNIONSTORE).
#[test]
fn resp_c3_store_variants() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    s.write_all(&cmd(&[b"SADD", b"st1", b"a", b"b", b"c"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");
    s.write_all(&cmd(&[b"SADD", b"st2", b"b", b"c", b"d"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");

    // SINTERSTORE → {b, c}
    s.write_all(&cmd(&[b"SINTERSTORE", b"sti", b"st1", b"st2"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");
    s.write_all(&cmd(&[b"SMEMBERS", b"sti"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"*2\r\n$1\r\nb\r\n$1\r\nc\r\n");

    // SUNIONSTORE 覆盖旧 dst → {a,b,c,d}
    s.write_all(&cmd(&[b"SUNIONSTORE", b"sti", b"st1", b"st2"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":4\r\n");
    s.write_all(&cmd(&[b"SCARD", b"sti"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":4\r\n");

    // SDIFFSTORE → {a}
    s.write_all(&cmd(&[b"SDIFFSTORE", b"std", b"st1", b"st2"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"SMEMBERS", b"std"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"*1\r\n$1\r\na\r\n");

    // 空结果 → dst 被清空
    s.write_all(&cmd(&[b"SDIFFSTORE", b"sti", b"st1", b"st1"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"EXISTS", b"sti"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");

    // ---- ZSet STORE ----
    s.write_all(&cmd(&[b"ZADD", b"zt1", b"1", b"a", b"2", b"b"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");
    s.write_all(&cmd(&[b"ZADD", b"zt2", b"10", b"b", b"20", b"c"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":2\r\n");

    // ZINTERSTORE → {b: 2+10=12}
    s.write_all(&cmd(&[b"ZINTERSTORE", b"zti", b"2", b"zt1", b"zt2"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"ZSCORE", b"zti", b"b"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$2\r\n12\r\n");

    // ZUNIONSTORE → {a:1, b:12, c:20} 按 score 排序
    s.write_all(&cmd(&[b"ZUNIONSTORE", b"ztu", b"2", b"zt1", b"zt2"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");
    s.write_all(&cmd(&[b"ZRANGE", b"ztu", b"0", b"-1", b"WITHSCORES"]))
        .unwrap();
    assert_eq!(
        read_replies(&mut s, 1)[0],
        b"*6\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$2\r\n12\r\n$1\r\nc\r\n$2\r\n20\r\n"
    );

    // WEIGHTS 拒绝 (本轮不支持)
    s.write_all(&cmd(&[
        b"ZUNIONSTORE",
        b"ztw",
        b"2",
        b"zt1",
        b"zt2",
        b"WEIGHTS",
        b"2",
        b"3",
    ]))
    .unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-ERR"));

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}
