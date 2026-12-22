use super::*;

/// ⭐ 审计新 P1-6 回归 (2026-10-17): 超过 MAX_PACKET_TOTAL (64MB) 的续包
/// 序列必须被显式拒绝 (ERR 1153 + 断连). 修复前 read_packet_full 无限累积
/// 续包 — 恶意客户端可持续发送满包 → 服务端 OOM.
#[test]
fn mysql_oversized_packet_rejected() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    // 65MB COM_QUERY (超 64MB 上限); write_packet 自动拆成续包序列
    let huge = format!("SELECT '{}'", "x".repeat(65 * 1024 * 1024));
    match c.query(&huge) {
        QueryResult::Err { code, msg } => {
            assert_eq!(code, 1153, "超限包应回 ER_NET_PACKET_TOO_LARGE: {msg}");
        }
        other => panic!("超限包应被拒绝, 实际 {other:?}"),
    }
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ P1-6 配套: 超过上限且**永不到齐**的续包流 (客户端发一半 stall) 也必须
/// 被显式拒绝 — 否则 recv 上限与"解不出包"之间会空转, 连接与内存一起挂住.
#[test]
fn mysql_stalled_oversized_stream_rejected() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    // 4 个满包 (64MB) + 第 5 个包的头部+少量载荷 (永不发完) — 逻辑包必然超限
    let mut raw = Vec::new();
    for _ in 0..4 {
        raw.extend_from_slice(&(my::MAX_PAYLOAD as u32).to_le_bytes()[..3]);
        raw.push(0);
        raw.extend_from_slice(&vec![0u8; my::MAX_PAYLOAD]);
    }
    raw.extend_from_slice(&(my::MAX_PAYLOAD as u32).to_le_bytes()[..3]);
    raw.push(0);
    raw.extend_from_slice(&vec![0u8; 4096]); // 第 5 包只发 4KB 就停
    c.stream.write_all(&raw).unwrap();
    c.stream.flush().unwrap();
    // 期望 ERR 1153 (而不是挂起/空转)
    let (_, first) = c.read_frame();
    assert_eq!(first[0], 0xFF, "应收到 ERR 帧");
    let code = u16::from_le_bytes([first[1], first[2]]);
    assert_eq!(code, 1153, "停滞超限流应回 ER_NET_PACKET_TOO_LARGE");
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 审计 P2 (2026-10-17): JOIN 中间积护栏 — 笛卡尔积超过 JOIN_MAX_ROWS
/// 必须报错 (旧实现只在整块构建后查护栏, 中间积已先吃穿 worker 内存).
/// 600 × 600 = 360000 > 262144.
#[test]
fn mysql_join_cross_product_capped() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    assert_eq!(
        c.query("CREATE TABLE a (id INT PRIMARY KEY, v INT)"),
        QueryResult::Ok { affected: 0 }
    );
    assert_eq!(
        c.query("CREATE TABLE b (id INT PRIMARY KEY, v INT)"),
        QueryResult::Ok { affected: 0 }
    );
    for t in ["a", "b"] {
        for base in 0..3usize {
            let vals: Vec<String> = (0..200)
                .map(|i| format!("({}, {})", base * 200 + i + 1, i))
                .collect();
            assert_eq!(
                c.query(&format!("INSERT INTO {t} VALUES {}", vals.join(", "))),
                QueryResult::Ok { affected: 200 },
                "batch insert {t}"
            );
        }
    }

    match c.query("SELECT a.id, b.id FROM a CROSS JOIN b") {
        QueryResult::Err { msg, .. } => {
            assert!(
                msg.contains("row cap exceeded"),
                "错误信息应指明超限: {msg}"
            )
        }
        QueryResult::Rows(rows) => {
            panic!("笛卡尔积超限应报错, 实际返回 {} 行", rows.len())
        }
        other => panic!("笛卡尔积超限应报错: {other:?}"),
    }
    // 护栏生效后服务端仍健康 (未被 OOM/拖死)
    assert_eq!(
        c.ids("SELECT id FROM a ORDER BY id LIMIT 3"),
        vec!["1", "2", "3"]
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 审计 P2 (2026-10-17): 单 worker 连接数上限 — 超限的新连接必须被拒绝
/// (旧实现无上限, 连接可无限堆积 → fd / ConnState 内存耗尽 = DoS).
#[test]
fn mysql_connection_cap_rejects_excess() {
    let limits = KvLimits {
        max_connections_per_worker: 2,
        idle_timeout_secs: 0, // 关掉 idle 回收, 单独验证连接数上限
        ..Default::default()
    };
    let (server, mgr) = start_sql_server_with_limits(None, limits);
    let addr = server.local_addr();

    // 占满 2 个槽位 (握手成功 = 已被 worker 接收)
    let mut c1 = MyConn::handshake_login(&server, "");
    let _c2 = MyConn::handshake_login(&server, "");

    // 第 3 个: worker 超限 → 直接关 fd (客户端读到 EOF/重置, 拿不到握手包)
    let mut s = std::net::TcpStream::connect(addr).expect("connect");
    s.set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set timeout");
    let mut b = [0u8; 1];
    let n = s.read(&mut b);
    assert!(
        matches!(n, Ok(0)) || n.is_err(),
        "超限连接应被立即关闭, 实际 {n:?}"
    );

    // 已建立的连接不受影响
    assert_eq!(
        c1.query("CREATE TABLE cap_t (id INT PRIMARY KEY, v INT)"),
        QueryResult::Ok { affected: 0 }
    );
    assert_eq!(
        c1.query("SELECT COUNT(*) FROM cap_t").rows_len(),
        1,
        "已有连接仍可用"
    );
    drop(c1);
    drop(_c2);
    // 释放一个槽位后新连接可进来
    let c3 = MyConn::handshake_login(&server, "");
    drop(c3);

    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 审计 P2 (2026-10-17): 空闲连接超时回收 (旧实现无 idle 回收 —
/// 客户端连上不关 / 半死连接永久占用 worker 槽位).
#[test]
fn mysql_idle_connection_reaped() {
    let limits = KvLimits {
        max_connections_per_worker: 8,
        idle_timeout_secs: 1, // 1s 空闲即回收
        ..Default::default()
    };
    let (server, mgr) = start_sql_server_with_limits(None, limits);

    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE idle_t (id INT PRIMARY KEY, v INT)");
    assert_eq!(
        c.query("SELECT COUNT(*) FROM idle_t").rows_len(),
        1,
        "连接可用"
    );
    // 空闲 > 1s (不关连接, 也不发命令) → worker 主循环扫到并关闭.
    // 断言收紧为 **Ok(0) (对端 FIN)**: 读超时 (Err) 意味着连接还活着 = 未回收.
    std::thread::sleep(Duration::from_millis(2500));
    let mut b = [0u8; 1];
    let n = c.stream.read(&mut b);
    assert!(
        matches!(n, Ok(0)),
        "空闲连接应被服务端回收 (读到 EOF), 实际 {n:?}"
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
