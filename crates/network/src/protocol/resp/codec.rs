// RESP2 编解码器.
use super::super::DecodeOutcome;
use super::super::resp_cmd::args_to_command;
use super::command::RespCommand;
use super::parse::parse_int_line;

/// RESP2 编解码器 (无状态).
#[derive(Debug, Clone, Copy, Default)]
pub struct RespCodec;

/// 单帧最大字节数 (防恶意超大 bulk len 撑爆内存).
const MAX_RESP_FRAME: usize = 16 * 1024 * 1024;
/// 数组最大元素数.
const MAX_RESP_ARGS: usize = 1024;

impl RespCodec {
    pub fn new() -> Self {
        Self
    }

    /// 增量解析一条命令. 返回 (consumed, command) 或 NeedMore.
    ///
    /// 协议错误 (非法前缀/超限) 返回 Err(错误消息) — caller 应回 -ERR 并断开连接
    /// (RESP 流一旦错位无法重新同步).
    pub fn decode_command(&self, buf: &[u8]) -> Result<DecodeOutcome<RespCommand>, String> {
        if buf.is_empty() {
            return Ok(DecodeOutcome::NeedMore);
        }
        // 只支持 array-of-bulk-strings 形式 (redis-cli / 所有正规客户端都用这个);
        // inline command 不支持.
        if buf[0] != b'*' {
            return Err(format!(
                "protocol error: expected '*', got {:?}",
                buf[0] as char
            ));
        }
        let (argc, mut pos) = match parse_int_line(buf, 1)? {
            Some(v) => v,
            None => return Ok(DecodeOutcome::NeedMore),
        };
        if argc <= 0 || argc as usize > MAX_RESP_ARGS {
            return Err(format!("protocol error: invalid multibulk length {argc}"));
        }

        let mut args: Vec<(usize, usize)> = Vec::with_capacity(argc as usize);
        for _ in 0..argc {
            if pos >= buf.len() {
                return Ok(DecodeOutcome::NeedMore);
            }
            if buf[pos] != b'$' {
                return Err(format!(
                    "protocol error: expected '$', got {:?}",
                    buf[pos] as char
                ));
            }
            let (blen, data_start) = match parse_int_line(buf, pos + 1)? {
                Some(v) => v,
                None => return Ok(DecodeOutcome::NeedMore),
            };
            if blen < 0 || blen as usize > MAX_RESP_FRAME {
                return Err(format!("protocol error: invalid bulk length {blen}"));
            }
            let blen = blen as usize;
            // data + 尾部 \r\n
            if buf.len() < data_start + blen + 2 {
                return Ok(DecodeOutcome::NeedMore);
            }
            if &buf[data_start + blen..data_start + blen + 2] != b"\r\n" {
                return Err("protocol error: bulk string missing CRLF".to_string());
            }
            // ⭐ 热路径优化: 只记 span, 由 args_to_command 按需物化
            // (SET 的 value 物化时直接预置 type tag, 免 worker 二次全值拷贝)
            args.push((data_start, blen));
            pos = data_start + blen + 2;
        }

        Ok(DecodeOutcome::Complete {
            consumed: pos,
            value: args_to_command(buf, &args),
        })
    }

    // ===== 回复编码 =====

    pub fn encode_ok(&self) -> Vec<u8> {
        b"+OK\r\n".to_vec()
    }

    pub fn encode_simple(&self, s: &str) -> Vec<u8> {
        format!("+{s}\r\n").into_bytes()
    }

    pub fn encode_error(&self, msg: &str) -> Vec<u8> {
        // 消息里不允许 CR/LF (会破坏帧边界)
        let clean: String = msg
            .chars()
            .map(|c| if c == '\r' || c == '\n' { ' ' } else { c })
            .collect();
        // 已带错误码前缀 (如 WRONGPASS/NOAUTH/NOPROTO/WRONGTYPE) 的消息不再加 ERR
        if clean.starts_with("NOAUTH")
            || clean.starts_with("WRONGPASS")
            || clean.starts_with("NOPROTO")
            || clean.starts_with("WRONGTYPE")
            || clean.starts_with("ERR")
        {
            format!("-{clean}\r\n").into_bytes()
        } else {
            format!("-ERR {clean}\r\n").into_bytes()
        }
    }

    pub fn encode_bulk(&self, data: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(data.len() + 16);
        out.extend_from_slice(format!("${}\r\n", data.len()).as_bytes());
        out.extend_from_slice(data);
        out.extend_from_slice(b"\r\n");
        out
    }

    pub fn encode_nil(&self) -> Vec<u8> {
        b"$-1\r\n".to_vec()
    }

    pub fn encode_integer(&self, n: i64) -> Vec<u8> {
        format!(":{n}\r\n").into_bytes()
    }

    /// COMMAND 的最小回复: 空数组 (足以让 redis-cli 不报错).
    pub fn encode_empty_array(&self) -> Vec<u8> {
        b"*0\r\n".to_vec()
    }
}
