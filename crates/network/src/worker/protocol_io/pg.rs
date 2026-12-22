// PostgreSQL wire 输入处理（从 protocol_io.rs 拆出）。
use super::super::*;
use super::pg_param::infer_param_oids;
use super::pg_query::handle_simple_query;

/// ⭐ PG 兼容: 判断语句是否为"纯注释/空白" (剥 `--`/`/* */`/空白后为空).
/// pgx stdlib 的 db.Ping() 发送 `-- ping` — 需返回 EmptyQuery 而非解析报错.
pub(super) fn is_empty_stmt(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 0usize;
    while i < b.len() {
        let c = b[i];
        match c {
            b' ' | b'\t' | b'\r' | b'\n' => i += 1,
            b'-' if b.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(b.len());
            }
            _ => return false, // 有非注释内容
        }
    }
    true
}

/// ⭐ S4: PostgreSQL wire 帧循环 — startup (SSLRequest 拒绝/参数解析) →
/// cleartext 认证 → simple Query. 每语句回复自带 ReadyForQuery (sql_*_bytes).
#[allow(clippy::too_many_arguments)]
pub(crate) fn process_pg_input(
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
    use crate::protocol::pg;
    let pwd = sql_password.as_deref().unwrap_or("");
    let mut cursor = 0usize;
    loop {
        if conn.close_after_flush {
            break;
        }
        match conn.pg_phase {
            // ---- 等 StartupMessage (无 type 帧) ----
            0 => {
                match pg::read_startup_frame(&conn.read_buf[cursor..]) {
                    pg::FrameParse::NeedMore => break,
                    pg::FrameParse::Invalid(why) => {
                        // 长度字段非法: 回错误并断开. 绝不能退化成"继续等字节" ——
                        // 字节永远凑不齐, 连接会静默挂起.
                        conn.send_bytes(&pg::build_error("08P01", why));
                        conn.close_after_flush = true;
                        break;
                    }
                    pg::FrameParse::Frame((n, payload)) => {
                        cursor += n;
                        if payload.len() == 4 {
                            let code = u32::from_be_bytes([
                                payload[0], payload[1], payload[2], payload[3],
                            ]);
                            match code {
                                // ⭐ F83: SSLRequest — 配置了 TLS → 回 'S' 并升级; 否则回 'N' 明文回落
                                pg::SSL_REQUEST_CODE => {
                                    // ⭐ 2026-10-17 (审计新 P1-4): 协程 worker
                                    // 无 TLS 解密分支, 升级即挂死 — 回落明文
                                    // ('N' 与未配置 TLS 时行为一致).
                                    if let Some(cfg) = tls_config
                                        && !conn.coro_worker
                                    {
                                        conn.send_bytes(b"S"); // 明文 'S' (升级前最后一个明文字节)
                                        if !conn.start_tls(cfg.clone()) {
                                            conn.close_after_flush = true;
                                        }
                                        // 后续 StartupMessage 走 TLS, 回到 epoll 等 ClientHello
                                        break;
                                    }
                                    conn.send_bytes(b"N");
                                    continue;
                                }
                                pg::GSSENC_REQUEST_CODE => {
                                    conn.send_bytes(b"N");
                                    continue;
                                }
                                pg::CANCEL_REQUEST_CODE => {
                                    conn.close_after_flush = true;
                                    break;
                                }
                                _ => {}
                            }
                        }
                        match pg::parse_startup(payload) {
                            Ok((_user, database)) => {
                                // database 参数 → 切库 (不存在直接拒绝断连)
                                // ⭐ PG 兼容: "postgres" admin 库别名 → 映射 default 库 (migrator 探测用)
                                if let Some(dbn) = database
                                    && !dbn.is_empty()
                                    && dbn != default_db.as_ref()
                                {
                                    let resolved = if dbn == "postgres" {
                                        default_db.clone()
                                    } else {
                                        std::sync::Arc::from(dbn.as_str())
                                    };
                                    if &*resolved == default_db.as_ref()
                                        || db_view.id_of(&resolved).is_some()
                                    {
                                        conn.current_db = resolved;
                                    } else {
                                        conn.send_bytes(&pg::build_error(
                                            "3D000",
                                            &format!("database \"{dbn}\" does not exist"),
                                        ));
                                        conn.close_after_flush = true;
                                        break;
                                    }
                                }
                                if pwd.is_empty() {
                                    conn.send_bytes(&pg::build_auth_ok_bundle(conn_id as u32));
                                    conn.pg_phase = 2;
                                } else if let Err(remain) = conn.sql_shared.auth_throttle.check() {
                                    // ⭐ 审计 P2 (2026-10-17): 锁定期内直接拒
                                    conn.send_bytes(&pg::build_error(
                                        "28P01",
                                        &format!(
                                            "too many authentication failures, retry in {remain}s"
                                        ),
                                    ));
                                    conn.close_after_flush = true;
                                } else {
                                    // ⭐ F82: 宣告 SCRAM-SHA-256 (取代明文口令), 进 SASL 交换
                                    conn.send_bytes(&pg::build_auth_sasl());
                                    conn.pg_scram = None;
                                    conn.pg_phase = 1;
                                }
                            }
                            Err(e) => {
                                conn.send_bytes(&pg::build_error("08P01", &e));
                                conn.close_after_flush = true;
                            }
                        }
                    }
                }
            }
            // ---- SASL 交换 (SCRAM-SHA-256): 首条 SASLInitialResponse, 次条 SASLResponse ----
            1 => {
                let (n, ty, payload) = match pg::read_frame(&conn.read_buf[cursor..]) {
                    pg::FrameParse::NeedMore => break,
                    pg::FrameParse::Invalid(why) => {
                        conn.send_bytes(&pg::build_error("08P01", why));
                        conn.close_after_flush = true;
                        break;
                    }
                    pg::FrameParse::Frame(f) => f,
                };
                cursor += n;
                if ty != b'p' {
                    conn.send_bytes(&pg::build_error("28P01", "expected SASL message"));
                    conn.close_after_flush = true;
                    continue;
                }
                if conn.pg_scram.is_none() {
                    // 首条: SASLInitialResponse (mechanism + client-first)
                    let Some((mech, client_first)) = pg::parse_sasl_initial(payload) else {
                        conn.send_bytes(&pg::build_error(
                            "28P01",
                            "malformed SASL initial response",
                        ));
                        conn.close_after_flush = true;
                        continue;
                    };
                    if mech != "SCRAM-SHA-256" {
                        conn.send_bytes(&pg::build_error("28P01", "unsupported SASL mechanism"));
                        conn.close_after_flush = true;
                        continue;
                    }
                    match pg::scram_server_first(&client_first) {
                        Some((state, server_first)) => {
                            conn.send_bytes(&pg::build_auth_sasl_continue(&server_first));
                            conn.pg_scram = Some(state);
                        }
                        None => {
                            conn.send_bytes(&pg::build_error(
                                "28P01",
                                "malformed SCRAM client-first",
                            ));
                            conn.close_after_flush = true;
                        }
                    }
                } else {
                    // 次条: SASLResponse (client-final) → 验证 proof
                    let state = conn.pg_scram.take().expect("scram state present");
                    match pg::scram_verify_final(&state, payload, pwd) {
                        Some(server_final) => {
                            // ⭐ 审计 P2 (2026-10-17): 认证成功清零限速计数
                            conn.sql_shared.auth_throttle.record_success();
                            conn.auth_failures = 0;
                            conn.send_bytes(&pg::build_auth_sasl_final(&server_final));
                            conn.send_bytes(&pg::build_auth_ok_bundle(conn_id as u32));
                            conn.pg_phase = 2;
                        }
                        None => {
                            // ⭐ 审计 P2 (2026-10-17): 记一次认证失败 (集群级限速)
                            conn.auth_failures += 1;
                            conn.sql_shared.auth_throttle.record_failure();
                            conn.send_bytes(&pg::build_error(
                                "28P01",
                                "password authentication failed",
                            ));
                            conn.close_after_flush = true;
                        }
                    }
                }
            }
            // ---- 已认证: simple Query ----
            _ => {
                let (n, ty, payload) = match pg::read_frame(&conn.read_buf[cursor..]) {
                    pg::FrameParse::NeedMore => break,
                    pg::FrameParse::Invalid(why) => {
                        conn.send_bytes(&pg::build_error("08P01", why));
                        conn.close_after_flush = true;
                        break;
                    }
                    pg::FrameParse::Frame(f) => f,
                };
                cursor += n;
                match ty {
                    b'Q' => handle_simple_query(
                        conn,
                        conn_id,
                        worker_id,
                        default_db,
                        db_view,
                        shard_inboxes,
                        num_shards,
                        payload.to_vec(),
                    ),
                    b'X' => {
                        conn.close_after_flush = true;
                    }
                    // ---- ⭐ P3: 扩展查询协议 (Parse..Sync 批次) ----
                    b'P' => match pg::parse_parse(payload) {
                        Ok((name, query, oids)) => match sql::parse_prepared(&query) {
                            Ok((stmt, params)) => {
                                // ⭐ PG 兼容: 客户端 Parse 未声明参数类型 (oids 空/含 0) 时,
                                // 依据目标列类型推断参数 OID — 否则 pgx 等客户端默认收到
                                // text(25) 而无法把 int/bool 等值编码为 text 报错.
                                let mut oids = oids;
                                if oids.len() < params as usize {
                                    oids.resize(params as usize, 0);
                                }
                                let (inferred, needs_schema) =
                                    infer_param_oids(conn, &stmt, params);
                                for (i, o) in inferred.iter().enumerate() {
                                    if i < oids.len() && oids[i] == 0 {
                                        oids[i] = *o;
                                    }
                                }
                                // ⭐ 审计 P2 (2026-10-17): 命名语句注册表上限
                                // (同 MySQL COM_STMT_PREPARE; 旧实现无上限 → 单连接
                                // 可注册至 OOM). 等 schema 的 pending 项也计入.
                                if conn.pg_stmts.len() + conn.pg_pending_prepares.len()
                                    >= limits.max_prepared_stmts
                                {
                                    if conn.pg_batch.error.is_none() {
                                        conn.pg_batch.error = Some(format!(
                                            "too many prepared statements (max {})",
                                            limits.max_prepared_stmts
                                        ));
                                    }
                                // ⭐ portal: INSERT 目标表 schema 未入缓存 → 挂起 Parse,
                                // 发 GetSchemaOp 拉 schema, 续跑时再推断 OID 回 ParseComplete.
                                // 期间同批的 Describe/Sync 一并挂起 (statement 不在 pg_stmts,
                                // Sync 检测 pg_waiting_schema 不 flush).
                                } else if let Some(table) = needs_schema {
                                    let seq = conn.next_seq;
                                    conn.next_seq += 1;
                                    conn.pg_pending_prepares.insert(
                                        name.clone(),
                                        PgPendingPrepare {
                                            _name: name.clone(),
                                            stmt,
                                            params,
                                            oids,
                                        },
                                    );
                                    conn.pg_waiting_schema = true;
                                    conn.pg_waiting_schema_seq = seq;
                                    let table_arc: std::sync::Arc<str> =
                                        std::sync::Arc::from(table.as_str());
                                    let db_arc: std::sync::Arc<str> =
                                        std::sync::Arc::from(conn.current_db.as_ref().to_string());
                                    let op = crate::worker::BatchOp::GetSchemaOp {
                                        db: db_arc,
                                        table: table_arc,
                                    };
                                    push_task(
                                        conn,
                                        conn_id,
                                        seq,
                                        worker_id,
                                        op,
                                        shard_inboxes,
                                        num_shards,
                                    );
                                    // 不回 ParseComplete (挂起)
                                } else {
                                    conn.pg_stmts
                                        .insert(name, PgPrepared { stmt, params, oids });
                                    let pc = pg::build_parse_complete();
                                    conn.pg_batch.prefix.extend_from_slice(&pc);
                                }
                            }
                            Err(e) => {
                                if conn.pg_batch.error.is_none() {
                                    conn.pg_batch.error = Some(e);
                                }
                            }
                        },
                        Err(e) => {
                            if conn.pg_batch.error.is_none() {
                                conn.pg_batch.error = Some(e);
                            }
                        }
                    },
                    b'B' => {
                        if conn.pg_batch.error.is_some() {
                            continue; // skip-to-Sync
                        }
                        let r = pg::parse_bind(payload).and_then(|bind| {
                            let prep = conn
                                .pg_stmts
                                .get(&bind.statement)
                                .ok_or_else(|| format!("unknown statement '{}'", bind.statement))?;
                            if bind.binary_results {
                                return Err("binary result format is unsupported".into());
                            }
                            if bind.params.len() != prep.params as usize {
                                return Err(format!(
                                    "expected {} parameters, got {}",
                                    prep.params,
                                    bind.params.len()
                                ));
                            }
                            let mut vals = Vec::with_capacity(bind.params.len());
                            for (i, raw) in bind.params.iter().enumerate() {
                                let oid = prep.oids.get(i).copied().unwrap_or(0);
                                vals.push(pg::decode_param(
                                    raw.as_deref(),
                                    bind.formats.get(i).copied().unwrap_or(0),
                                    oid,
                                )?);
                            }
                            sql::bind_params(&prep.stmt, &vals)
                        });
                        match r {
                            Ok(stmt) => {
                                conn.pg_batch.bound = Some(stmt);
                                let bc = pg::build_bind_complete();
                                conn.pg_batch.prefix.extend_from_slice(&bc);
                            }
                            Err(e) => conn.pg_batch.error = Some(e),
                        }
                    }
                    b'D' => {
                        if conn.pg_batch.error.is_some() {
                            continue;
                        }
                        // Describe(statement) → ParameterDescription + NoData
                        // (列描述延迟到结果流 RowDescription — pgx/node-postgres
                        //  的 Describe(portal) 流由结果自带 T 满足).
                        if let Ok((b'S', name)) = pg::parse_target(payload)
                            && let Some(prep) = conn.pg_stmts.get(&name)
                        {
                            let pd = pg::build_param_description(&prep.oids, prep.params);
                            conn.pg_batch.prefix.extend_from_slice(&pd);
                            let nd = pg::build_no_data();
                            conn.pg_batch.prefix.extend_from_slice(&nd);
                        }
                    }
                    b'E' => {
                        conn.pg_batch.has_execute = true;
                    }
                    b'C' => {
                        // Close (语句/portal) → CloseComplete
                        if let Ok((b'S', name)) = pg::parse_target(payload) {
                            conn.pg_stmts.remove(&name);
                        }
                        let cc = pg::build_close_complete();
                        conn.pg_batch.prefix.extend_from_slice(&cc);
                    }
                    b'H' => {
                        // Flush: v1 以 Sync 为响应边界 (asyncpg 依赖 Flush 的
                        // 路径记录为 gap)
                    }
                    b'S' => {
                        // ⭐ portal: 批次在等 schema (Parse 挂起拉 GetSchemaOp) →
                        // 不 flush 不回包, 保留 pg_batch, 待 GetSchemaOp 回包续跑.
                        if conn.pg_waiting_schema {
                            continue;
                        }
                        let batch = std::mem::take(&mut conn.pg_batch);
                        let seq = conn.next_seq;
                        conn.next_seq += 1;
                        if let Some(e) = batch.error {
                            let mut out = batch.prefix;
                            out.extend_from_slice(&pg::build_error("42601", &e));
                            out.extend_from_slice(&pg::build_ready());
                            conn.resp_complete(seq, out);
                        } else if batch.has_execute
                            && let Some(bound) = batch.bound
                        {
                            // 结果主体 (T+D+C+Z / C+Z) 由既有渲染产出,
                            // 前缀在 resp_complete 单点拼接
                            conn.pg_ext.insert(seq, batch.prefix);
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
                                bound,
                            );
                        } else {
                            let mut out = batch.prefix;
                            out.extend_from_slice(&pg::build_ready());
                            conn.resp_complete(seq, out);
                        }
                    }
                    // Parse/Bind/... 扩展协议未支持; 其它消息容错回错误不断连
                    _ => {
                        let seq = conn.next_seq;
                        conn.next_seq += 1;
                        conn.resp_complete(
                            seq,
                            sql_err_bytes(
                                ProtocolKind::Pg,
                                "extended query protocol is unsupported",
                            ),
                        );
                    }
                }
            }
        }
    }
    if cursor > 0 {
        conn.read_buf.drain(..cursor);
    }
}
