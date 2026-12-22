//! ⭐ 解耦 2026-08: 协议 wire 入口 (HTTP; PG/SQL 后续拆分). 拆自 mod.rs.
//! process_http_input / handle_http_request — HTTP 请求 → KV/SQL 分发.
//! 2026-12: 按 HTTP / MySQL / PG / 参数推断拆分子模块.

mod http;
mod mysql;
mod pg;
mod pg_param;
mod pg_query;

pub(crate) use http::process_http_input;
pub(crate) use mysql::{mysql_err_packet_e, process_sql_input};
pub(crate) use pg::process_pg_input;
pub(crate) use pg_param::infer_param_oids;
