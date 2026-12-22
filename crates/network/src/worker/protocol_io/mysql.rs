// MySQL 协议输入处理（从 protocol_io.rs 拆出）。
use super::super::*;

pub(crate) fn mysql_err_packet(msg: &str) -> Vec<u8> {
    mysql_err_packet_e(&SqlError::classified(msg))
}

/// 结构化入口: 调用方已知错误码时用 (不经过字符串分类).
pub(crate) fn mysql_err_packet_e(e: &SqlError) -> Vec<u8> {
    crate::protocol::mysql::build_err(1, e.code.mysql_errno(), &e.msg)
}

// SQL wire parsing keeps authentication, database, TLS, and shard state explicit.
#[allow(clippy::too_many_arguments)]
pub(crate) fn process_sql_input(
    conn: &mut ConnState,
    conn_id: u64,
    worker_id: u32,
    sql_password: &Option<String>,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    tls_config: &Option<std::sync::Arc<rustls::ServerConfig>>,
    limits: &KvLimits,
) {
    use crate::protocol::mysql as my;
    let mut cursor = 0usize;
    // read_packet_full: 长度字段满 0xFFFFFF 时会继续拼接续包, 否则大请求
    // (如 >16MB 的 COM_QUERY) 只会看到第一段.
    loop {
        let (pkt_seq, n, payload) = match my::read_packet_full(&conn.read_buf[cursor..]) {
            Ok(t) => t,
            Err(my::PacketRead::Incomplete) => {
                // 半包: 等更多数据. 但若未消费缓冲区已超过单包上限, 该逻辑包
                // 必然超限 (其续片永远到不齐 — recv 也已在上限处停止读入),
                // 立即拒绝, 否则事件循环会在"读不进/解不出"之间空转.
                if conn.read_buf.len() - cursor > my::MAX_PACKET_TOTAL {
                    let seq = conn.read_buf.get(cursor + 3).copied().unwrap_or(0);
                    conn.send_bytes(&my::build_err(
                        seq.wrapping_add(1),
                        1153,
                        "got a packet bigger than 'max_allowed_packet' bytes",
                    ));
                    conn.close_after_flush = true;
                }
                break;
            }
            Err(my::PacketRead::TooLarge { first_seq }) => {
                // ⭐ 审计新 P1-6: 续包累积超过 16MB (max_allowed_packet) —
                // 显式 ERR + 断连. 旧实现无限累积 → 远程 OOM.
                conn.send_bytes(&my::build_err(
                    first_seq.wrapping_add(1),
                    1153, // ER_NET_PACKET_TOO_LARGE
                    "got a packet bigger than 'max_allowed_packet' bytes",
                ));
                conn.close_after_flush = true;
                break;
            }
        };
        cursor += n;
        if conn.close_after_flush {
            break;
        }
        let Some(st) = conn.mysql.as_ref() else {
            break; // 防御: 非 mysql 状态的 Sql conn 不存在
        };
        let (phase, salt) = (st.phase, st.salt);
        let pwd = sql_password.as_deref().unwrap_or("");
        // ⭐ F83: phase 0 且 conn 未升级 TLS 时, 短包 + CLIENT_SSL → SSLRequest, 升级后等加密的真响应
        if phase == 0 && conn.tls.is_none() && payload.len() >= 4 {
            let caps = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
            if caps & my::CLIENT_SSL != 0 && payload.len() <= 36 {
                if let Some(cfg) = tls_config {
                    if conn.coro_worker {
                        // ⭐ 2026-10-17 (审计新 P1-4): 协程 worker 的
                        // recv_async 无 TLS 解密分支 — 升级后密文被当明文
                        // 解析, 握手挂死. 显式拒绝 (客户端可回落明文).
                        conn.send_bytes(&my::build_err(
                            pkt_seq.wrapping_add(1),
                            1043,
                            "TLS not supported on this connection",
                        ));
                        conn.close_after_flush = true;
                        break;
                    }
                    if !conn.start_tls(cfg.clone()) {
                        conn.close_after_flush = true;
                    }
                    // 消费该 SSLRequest 包, 退出循环等 ClientHello + 加密 HandshakeResponse41
                    break;
                }
                // 未配置 TLS 却收到 SSLRequest → 拒
                conn.send_bytes(&my::build_err(
                    pkt_seq.wrapping_add(1),
                    1043,
                    "TLS not supported",
                ));
                conn.close_after_flush = true;
                break;
            }
        }
        match phase {
            // ---- 等 HandshakeResponse41 ----
            0 => match my::parse_handshake_response(&payload) {
                Ok(login) => {
                    // ⭐ S5: 登录带 database → 认证通过后切库 (不存在 1049 断连)
                    let want_db = login.database.clone().filter(|d| !d.is_empty());
                    let db_ok =
                        |name: &str| name == default_db.as_ref() || db_view.id_of(name).is_some();
                    if let Some(d) = &want_db
                        && !db_ok(d)
                    {
                        conn.send_bytes(&my::build_err(
                            pkt_seq.wrapping_add(1),
                            1049,
                            &format!("Unknown database '{d}'"),
                        ));
                        conn.close_after_flush = true;
                        continue;
                    }
                    let native = login
                        .plugin
                        .as_deref()
                        .is_none_or(|p| p == "mysql_native_password");
                    let is_caching = login.plugin.as_deref() == Some("caching_sha2_password");
                    // ⭐ 审计 P2 (2026-10-17): 认证失败限速 — 锁定期内直接拒
                    // (不比对口令), 失败计数进进程级滑动窗口.
                    if let Err(remain) = conn.sql_shared.auth_throttle.check() {
                        conn.send_bytes(&my::build_err(
                            pkt_seq.wrapping_add(1),
                            1045,
                            &format!("Access denied (too many failures, retry in {remain}s)"),
                        ));
                        conn.close_after_flush = true;
                    }
                    // ⭐ F82: caching_sha2 fast-auth — 服务端知明文口令直接验证 (免 RSA/TLS).
                    //   成功 → fast_auth_success(0x01 0x03)+OK; 失败/其他 → 走 AuthSwitch 兜底.
                    else if is_caching
                        && my::caching_sha2_password_ok(&salt, &login.auth_resp, pwd)
                    {
                        conn.sql_shared.auth_throttle.record_success();
                        conn.auth_failures = 0;
                        conn.send_bytes(&my::build_fast_auth_success(pkt_seq.wrapping_add(1)));
                        conn.send_bytes(&my::build_fast_auth_success(pkt_seq.wrapping_add(1)));
                        conn.send_bytes(&my::build_ok(pkt_seq.wrapping_add(2), 0));
                        if let Some(d) = want_db {
                            conn.current_db = std::sync::Arc::from(d.as_str());
                        }
                        if let Some(st) = conn.mysql.as_mut() {
                            st.phase = 2;
                        }
                    } else if !native || (login.auth_resp.is_empty() && !pwd.is_empty()) {
                        // 客户端默认 caching_sha2 (8.x) 或未带凭据 → 切换插件重试
                        conn.send_bytes(&my::build_auth_switch(pkt_seq.wrapping_add(1), &salt));
                        if let Some(st) = conn.mysql.as_mut() {
                            st.phase = 1;
                            st.pending_db = want_db;
                        }
                    } else if my::native_password_ok(&salt, &login.auth_resp, pwd) {
                        conn.sql_shared.auth_throttle.record_success();
                        conn.auth_failures = 0;
                        conn.send_bytes(&my::build_ok(pkt_seq.wrapping_add(1), 0));
                        if let Some(d) = want_db {
                            conn.current_db = std::sync::Arc::from(d.as_str());
                        }
                        if let Some(st) = conn.mysql.as_mut() {
                            st.phase = 2;
                        }
                    } else {
                        // ⭐ 审计 P2 (2026-10-17): 记一次认证失败 (进程级限速)
                        conn.auth_failures += 1;
                        conn.sql_shared.auth_throttle.record_failure();
                        conn.send_bytes(&my::build_err(
                            pkt_seq.wrapping_add(1),
                            1045,
                            "Access denied",
                        ));
                        conn.close_after_flush = true;
                    }
                }
                Err(e) => {
                    conn.send_bytes(&my::build_err(pkt_seq.wrapping_add(1), 1043, &e));
                    conn.close_after_flush = true;
                }
            },
            // ---- 等 AuthSwitch 响应 (payload = 裸 native token) ----
            1 => {
                if my::native_password_ok(&salt, &payload, pwd) {
                    conn.sql_shared.auth_throttle.record_success();
                    conn.auth_failures = 0;
                    conn.send_bytes(&my::build_ok(pkt_seq.wrapping_add(1), 0));
                    // ⭐ S5: 二段认证通过 → 应用登录时的 database
                    let pending = conn.mysql.as_mut().and_then(|st| st.pending_db.take());
                    if let Some(d) = pending {
                        conn.current_db = std::sync::Arc::from(d.as_str());
                    }
                    if let Some(st) = conn.mysql.as_mut() {
                        st.phase = 2;
                    }
                } else {
                    // ⭐ 审计 P2 (2026-10-17): 记一次认证失败 (进程级限速)
                    conn.auth_failures += 1;
                    conn.sql_shared.auth_throttle.record_failure();
                    conn.send_bytes(&my::build_err(
                        pkt_seq.wrapping_add(1),
                        1045,
                        "Access denied",
                    ));
                    conn.close_after_flush = true;
                }
            }
            // ---- 已认证: 命令阶段 ----
            _ => match payload.first() {
                Some(&my::COM_QUERY) => {
                    let seq = conn.next_seq;
                    conn.next_seq += 1;
                    let cur_db = conn.current_db.clone();
                    match sql::parse(&payload[1..]) {
                        Err(e) => conn.resp_complete(seq, sql_err_bytes(conn.proto, &e)),
                        Ok(stmt) => sql_dispatch_stmt(
                            conn,
                            conn_id,
                            seq,
                            worker_id,
                            &cur_db,
                            default_db,
                            db_view,
                            shard_inboxes,
                            num_shards,
                            stmt,
                        ),
                    }
                }
                Some(&my::COM_PING) => {
                    // 占 seq 保序 (与在途 COM_QUERY 的 FIFO 一致)
                    let seq = conn.next_seq;
                    conn.next_seq += 1;
                    conn.resp_complete(seq, my::build_ok(pkt_seq.wrapping_add(1), 0));
                }
                // ⭐ S5: COM_INIT_DB (mysql cli 的 `USE x`) — 真切库
                Some(&my::COM_INIT_DB) => {
                    let seq = conn.next_seq;
                    conn.next_seq += 1;
                    let name = String::from_utf8_lossy(&payload[1..]).into_owned();
                    let ok = name == default_db.as_ref() || db_view.id_of(&name).is_some();
                    if ok {
                        conn.current_db = std::sync::Arc::from(name.as_str());
                        conn.resp_complete(seq, my::build_ok(pkt_seq.wrapping_add(1), 0));
                    } else {
                        conn.resp_complete(
                            seq,
                            my::build_err(
                                pkt_seq.wrapping_add(1),
                                1049,
                                &format!("Unknown database '{name}'"),
                            ),
                        );
                    }
                }
                // ⭐ P2: 预处理语句族
                Some(&my::COM_STMT_PREPARE) => {
                    let seq = conn.next_seq;
                    conn.next_seq += 1;
                    match sql::parse_prepared(&payload[1..]) {
                        Ok((stmt, params)) => {
                            // ⭐ 审计 P2 (2026-10-17): 注册表上限 — 旧实现无上限,
                            // 单连接可无限 PREPARE → 无界增长 → worker OOM.
                            if conn.mysql_stmts.len() >= limits.max_prepared_stmts {
                                conn.resp_complete(
                                    seq,
                                    my::build_err(
                                        pkt_seq.wrapping_add(1),
                                        1461,
                                        &format!(
                                            "too many prepared statements (max {})",
                                            limits.max_prepared_stmts
                                        ),
                                    ),
                                );
                                continue;
                            }
                            let id = conn.next_stmt_id;
                            conn.next_stmt_id += 1;
                            conn.mysql_stmts.insert(
                                id,
                                MyPrepared {
                                    stmt,
                                    params,
                                    types: None,
                                },
                            );
                            conn.resp_complete(seq, my::build_stmt_prepare_ok(id, params));
                        }
                        Err(e) => conn.resp_complete(seq, mysql_err_packet(&e)),
                    }
                }
                Some(&my::COM_STMT_EXECUTE) => {
                    let seq = conn.next_seq;
                    conn.next_seq += 1;
                    // stmt_id 先探 (解参需要 params 数)
                    let stmt_id = if payload.len() >= 5 {
                        u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]])
                    } else {
                        0
                    };
                    let Some(prep) = conn.mysql_stmts.get_mut(&stmt_id) else {
                        conn.resp_complete(seq, my::build_err(1, 1243, "unknown statement id"));
                        continue;
                    };
                    // ⭐ ORM-C: 解参后直接对模板绑定 (bind_params 单次深拷贝),
                    // 省掉此前绕借用的 prep.stmt.clone() 整次拷贝
                    let bound = my::parse_stmt_execute(&payload, prep.params, &mut prep.types)
                        .and_then(|(_, vals)| sql::bind_params(&prep.stmt, &vals));
                    match bound {
                        Ok(stmt) => {
                            // SELECT 类结果需二进制结果集 (渲染点按标记分流)
                            conn.mysql_binary.insert(seq);
                            let cur_db = conn.current_db.clone();
                            sql_dispatch_stmt(
                                conn,
                                conn_id,
                                seq,
                                worker_id,
                                &cur_db,
                                default_db,
                                db_view,
                                shard_inboxes,
                                num_shards,
                                stmt,
                            );
                        }
                        Err(e) => conn.resp_complete(seq, mysql_err_packet(&e)),
                    }
                }
                Some(&my::COM_STMT_CLOSE) => {
                    // 无响应命令 (不占 seq)
                    if payload.len() >= 5 {
                        let id =
                            u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]]);
                        conn.mysql_stmts.remove(&id);
                    }
                }
                Some(&my::COM_STMT_RESET) => {
                    let seq = conn.next_seq;
                    conn.next_seq += 1;
                    conn.resp_complete(seq, my::build_ok(1, 0));
                }
                Some(&my::COM_QUIT) => {
                    conn.close_after_flush = true;
                }
                _ => {
                    let seq = conn.next_seq;
                    conn.next_seq += 1;
                    conn.resp_complete(seq, my::build_err(1, 1047, "unsupported command"));
                }
            },
        }
    }
    if cursor > 0 {
        conn.read_buf.drain(..cursor);
    }
}
