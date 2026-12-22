//! worker 主循环 + epoll IO 处理 (拆自 mod.rs).
//!
//! `worker_main_epoll`: 每 worker 的 epoll 主循环 (连接/IO/reply 分发);
//! `process_binary_input`/`process_resp_input`: 二进制/RESP 输入解析;
//! epoll_add/del、peek_req_id、encode_pairs 等 epoll 与编解码辅助.

mod codec;
mod conn;
mod epoll_helpers;
mod input;
mod main_loop;

pub(crate) use codec::encode_pairs;
#[allow(unused_imports)]
pub(crate) use conn::remove_conn;
#[allow(unused_imports)]
pub(crate) use epoll_helpers::{epoll_add, epoll_del, epoll_set_conn_interest, peek_req_id};
pub(crate) use input::{process_binary_input, process_resp_input};
pub(crate) use main_loop::worker_main_epoll;
