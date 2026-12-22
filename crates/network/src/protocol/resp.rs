//! RESP2 协议门面 (Redis 兼容).
//!
//! 解析 `*N\r\n$len\r\narg\r\n...` (array of bulk strings) 增量帧,
//! 输出 `RespCommand`; 编码器输出 RESP2 回复 (`+OK` / `$n` / `:n` / `-ERR`).
//!
//! **范围**: RESP2 only. `HELLO 3` 回 `-NOPROTO` 让客户端回退 RESP2.
//! **认证**: AUTH 命令在 worker 本地处理 (per-conn 状态), 不进 shard.

mod codec;
mod command;
mod parse;
#[cfg(test)]
mod tests;

pub use codec::RespCodec;
pub use command::{RespCommand, SetAlgOp};
#[allow(unused_imports)]
pub(crate) use parse::{parse_f64, parse_i64, parse_int_line, parse_score_bound};
