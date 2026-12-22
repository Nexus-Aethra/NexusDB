// RESP 命令分发子模块：misc 命令族。
use super::super::*;

pub(super) fn matches(cmd: &RespCommand) -> bool {
    matches!(
        cmd,
        RespCommand::InvalidInt(..)
            | RespCommand::InvalidFloat(..)
            | RespCommand::Echo(..)
            | RespCommand::Auth { .. }
            | RespCommand::Quit
            | RespCommand::Command
            | RespCommand::Hello(..)
            | RespCommand::Select { .. }
            | RespCommand::Unknown(..)
            | RespCommand::WrongArity(..)
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch(
    conn: &mut ConnState,
    seq: u64,
    codec: &RespCodec,
    auth_password: &Option<String>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    cmd: RespCommand,
) {
    match cmd {
        RespCommand::InvalidInt(_) => {
            conn.resp_complete(
                seq,
                codec.encode_error("value is not an integer or out of range"),
            );
        }
        RespCommand::InvalidFloat(_) => {
            conn.resp_complete(seq, codec.encode_error("value is not a valid float"));
        }
        RespCommand::Echo(m) => {
            conn.resp_complete(seq, codec.encode_bulk(&m));
        }
        RespCommand::Auth { user, pass } => {
            // ⭐ 审计 P2 (2026-10-17): 认证失败限速 — 旧实现失败无限次 (且不断
            // 连接), 一次连接即可在线暴力破解. 现在: 全局锁定期直接拒; 单连接
            // 连续失败 MAX_FAILS_PER_CONN 次即断开.
            let bytes = match auth_password {
                None => codec.encode_error("ERR Client sent AUTH, but no password is set."),
                Some(expected) => {
                    if let Err(remain) = conn.sql_shared.auth_throttle.check() {
                        codec.encode_error(&format!(
                            "ERR too many authentication failures, retry in {remain}s"
                        ))
                    } else {
                        let user_ok = match &user {
                            None => true,
                            Some(u) => u.as_slice() == b"default",
                        };
                        if user_ok && pass.as_slice() == expected.as_bytes() {
                            conn.auth_failures = 0;
                            conn.sql_shared.auth_throttle.record_success();
                            conn.authenticated = true;
                            codec.encode_ok()
                        } else {
                            conn.auth_failures += 1;
                            conn.sql_shared.auth_throttle.record_failure();
                            if conn.auth_failures >= MAX_FAILS_PER_CONN {
                                conn.close_after_flush = true;
                            }
                            codec.encode_error(
                                "WRONGPASS invalid username-password pair or user is disabled.",
                            )
                        }
                    }
                }
            };
            conn.resp_complete(seq, bytes);
        }
        RespCommand::Quit => {
            conn.resp_complete(seq, codec.encode_ok());
            conn.close_after_flush = true;
        }
        RespCommand::Command => {
            conn.resp_complete(seq, codec.encode_empty_array());
        }
        RespCommand::Hello(proto) => {
            let is_v2 = match &proto {
                None => true,
                Some(p) => p.as_slice() == b"2",
            };
            let bytes = if is_v2 {
                // 最小 HELLO 回复: 扁平 key-value 数组 (RESP2 无 map 类型)
                let mut out = Vec::new();
                out.extend_from_slice(b"*6\r\n");
                out.extend_from_slice(&codec.encode_bulk(b"server"));
                out.extend_from_slice(&codec.encode_bulk(b"nexusdb"));
                out.extend_from_slice(&codec.encode_bulk(b"version"));
                out.extend_from_slice(&codec.encode_bulk(b"0.1.0"));
                out.extend_from_slice(&codec.encode_bulk(b"proto"));
                out.extend_from_slice(&codec.encode_integer(2));
                out
            } else {
                codec.encode_error("NOPROTO unsupported protocol version")
            };
            conn.resp_complete(seq, bytes);
        }
        RespCommand::Select { idx } => {
            // ⭐ D3 (分库): idx 经 DbDirView 翻译为 db name, per-connection 生效.
            // (分表维度走 key 冒号前缀, 与 SELECT 正交)
            let bytes = match u32::try_from(idx).ok().and_then(|id| db_view.name_of(id)) {
                Some(name) => {
                    conn.current_db = name;
                    codec.encode_ok()
                }
                None => codec.encode_error("DB index is out of range"),
            };
            conn.resp_complete(seq, bytes);
        }
        RespCommand::Unknown(name) => {
            conn.resp_complete(
                seq,
                codec.encode_error(&format!("unknown command '{name}'")),
            );
        }
        RespCommand::WrongArity(name) => {
            conn.resp_complete(
                seq,
                codec.encode_error(&format!("wrong number of arguments for '{name}' command")),
            );
        }
        _ => unreachable!("command not handled by misc dispatcher"),
    }
}
