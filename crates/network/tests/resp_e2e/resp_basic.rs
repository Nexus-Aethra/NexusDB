use super::*;

#[test]
fn resp_set_get_del_ping_roundtrip() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    s.write_all(&cmd(&[b"PING"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+PONG\r\n");

    s.write_all(&cmd(&[b"SET", b"k1", b"v_hello"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");

    s.write_all(&cmd(&[b"GET", b"k1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$7\r\nv_hello\r\n");

    // GET 不存在 → nil
    s.write_all(&cmd(&[b"GET", b"nope"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");

    // DEL 两个 key (一个存在一个不存在) → :1
    s.write_all(&cmd(&[b"DEL", b"k1", b"nope"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");

    // 删除后 GET → nil
    s.write_all(&cmd(&[b"GET", b"k1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}

#[test]
fn resp_auth_flow() {
    let (server, mgr) = start_server(Some("s3cret"));
    let mut s = connect(&server);

    // 未认证发 SET → NOAUTH
    s.write_all(&cmd(&[b"SET", b"k", b"v"])).unwrap();
    let r = read_replies(&mut s, 1);
    assert!(
        r[0].starts_with(b"-NOAUTH"),
        "{:?}",
        String::from_utf8_lossy(&r[0])
    );

    // 错密码 → WRONGPASS
    s.write_all(&cmd(&[b"AUTH", b"wrong"])).unwrap();
    let r = read_replies(&mut s, 1);
    assert!(
        r[0].starts_with(b"-WRONGPASS"),
        "{:?}",
        String::from_utf8_lossy(&r[0])
    );

    // 对密码 → +OK, 之后 SET/GET 正常
    s.write_all(&cmd(&[b"AUTH", b"s3cret"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");

    s.write_all(&cmd(&[b"SET", b"k", b"v"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"GET", b"k"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$1\r\nv\r\n");

    // AUTH user 形式 (user=default)
    s.write_all(&cmd(&[b"AUTH", b"default", b"s3cret"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}

#[test]
fn resp_auth_without_password_configured() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    s.write_all(&cmd(&[b"AUTH", b"whatever"])).unwrap();
    let r = read_replies(&mut s, 1);
    assert!(
        r[0].starts_with(b"-ERR Client sent AUTH"),
        "{:?}",
        String::from_utf8_lossy(&r[0])
    );

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}

#[test]
fn resp_kv_limits_rejected() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    // ⭐ 大 value 支持后默认上限 1MB: 1MB+1 value → -ERR value too long (不进 shard)
    let big = vec![b'x'; 1024 * 1024 + 1];
    s.write_all(&cmd(&[b"SET", b"bigv", &big])).unwrap();
    let r = read_replies(&mut s, 1);
    assert!(
        r[0].starts_with(b"-ERR value too long"),
        "{:?}",
        String::from_utf8_lossy(&r[0])
    );

    // 2KB key 超默认 1024 上限
    let bigk = vec![b'k'; 2 * 1024];
    s.write_all(&cmd(&[b"GET", &bigk])).unwrap();
    let r = read_replies(&mut s, 1);
    assert!(
        r[0].starts_with(b"-ERR key too long"),
        "{:?}",
        String::from_utf8_lossy(&r[0])
    );

    // 边界: 恰好 3000 字节 value 应通过
    let ok_val = vec![b'y'; 3000];
    s.write_all(&cmd(&[b"SET", b"okv", &ok_val])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"GET", b"okv"])).unwrap();
    let r = read_replies(&mut s, 1);
    assert!(r[0].starts_with(b"$3000\r\n"));

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 审计 P2 (2026-10-17): 认证失败限速 — 旧实现失败无限次 (RESP 甚至不断
/// 连接), 一次连接即可在线暴力破解. 现在: 单连接连续失败
/// `MAX_FAILS_PER_CONN` 次即断开; 集群级窗口内失败达阈值 → 锁定, 锁定期间
/// 直接拒 (口令都不比对).
#[test]
fn resp_auth_failures_are_rate_limited() {
    let (server, mgr) = start_server(Some("s3cret"));

    /// 在一个连接上连续错口令, 返回 (失败次数, 是否被服务端断开).
    /// 用裸 read 容忍 EOF/reset (read_replies 会把关闭当 panic).
    fn hammer(mut s: TcpStream) -> (usize, bool) {
        let mut wrong = 0usize;
        for _ in 0..10 {
            if s.write_all(&cmd(&[b"AUTH", b"wrong"])).is_err() {
                return (wrong, true);
            }
            let mut tmp = [0u8; 256];
            match s.read(&mut tmp) {
                Ok(0) => return (wrong, true),
                Ok(n) if tmp[..n].starts_with(b"-WRONGPASS") => wrong += 1,
                Ok(_) => return (wrong, true),
                Err(_) => return (wrong, true),
            }
        }
        (wrong, false)
    }

    // 连接 1: 单连接连续失败达 MAX_FAILS_PER_CONN → 断开
    let (w1, closed1) = hammer(connect(&server));
    assert!(closed1, "单连接连续失败必须被断开");
    assert!(w1 > 0, "断开前应允许若干次失败");

    // 连接 2: 再猜若干次 → 集群级窗口失败总数达阈值 → 触发锁定
    let (_, closed2) = hammer(connect(&server));
    assert!(closed2, "第二个连接同样在单连接上限处断开");

    // 连接 3: 锁定期内直接拒 (不再有 WRONGPASS, 而是限流提示)
    let mut s3 = connect(&server);
    s3.write_all(&cmd(&[b"AUTH", b"wrong"])).unwrap();
    let r = read_replies(&mut s3, 1);
    assert!(
        r[0].starts_with(b"-ERR too many authentication failures"),
        "锁定期内应直接拒: {:?}",
        String::from_utf8_lossy(&r[0])
    );
    // 正确口令在锁定期内同样被拒 (锁定期不比对口令)
    s3.write_all(&cmd(&[b"AUTH", b"s3cret"])).unwrap();
    let r = read_replies(&mut s3, 1);
    assert!(
        r[0].starts_with(b"-ERR too many authentication failures"),
        "锁定期内正确口令也应被拒: {:?}",
        String::from_utf8_lossy(&r[0])
    );

    drop(s3);
    server.shutdown().unwrap();
    drop(mgr);
}
