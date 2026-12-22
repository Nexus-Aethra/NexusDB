//! ⭐ S4: PostgreSQL wire protocol v3 门面 (最小子集, 零依赖).
//!
//! 支持: SSLRequest 拒绝 ('N') / StartupMessage (user, database) /
//! cleartext password 认证 / simple Query ('Q') / Terminate ('X').
//! 结果集: RowDescription('T') + DataRow('D') 文本格式 + CommandComplete('C').
//! 错误: ErrorResponse('E', S/C/M 字段) — 命令阶段错误不断连 (跟 ReadyForQuery).
//!
//! 明确不做 (文档记录): 扩展查询协议 (Parse/Bind/Execute)、COPY、TLS、
//! SCRAM/md5 (仅 cleartext — 内网/开发用, 生产需 TLS 前提)、NOTIFY、游标.

mod extended;
mod result;
mod scram;
#[cfg(test)]
mod tests;
mod wire;

pub use extended::{
    BindMsg, build_bind_complete, build_close_complete, build_no_data, build_param_description,
    build_parse_complete, decode_param, parse_bind, parse_parse, parse_target,
};
pub(crate) use result::type_oid;
pub use result::{
    build_auth_ok_bundle, build_command_complete, build_command_complete_multi, build_error,
    build_ready, build_result_set,
};
pub use scram::{
    ScramState, build_auth_cleartext, build_auth_sasl, build_auth_sasl_continue,
    build_auth_sasl_final, parse_sasl_initial, scram_server_first, scram_verify_final,
};
#[allow(unused_imports)]
pub(crate) use wire::PG_EPOCH_OFFSET_MICROS;
pub use wire::{
    CANCEL_REQUEST_CODE, FrameParse, GSSENC_REQUEST_CODE, OID_BOOL, OID_BYTEA, OID_DATE,
    OID_FLOAT8, OID_INT8, OID_JSON, OID_NUMERIC, OID_TEXT, OID_TIME, OID_TIMESTAMP, OID_UUID,
    PROTOCOL_V3, SSL_REQUEST_CODE, parse_password, parse_startup, read_frame, read_startup_frame,
};
