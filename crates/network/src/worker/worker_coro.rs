//! ⭐ 协程 worker (2026-08): 每 worker 一个自研 Scheduler, 每连接一个协程.
//!
//! **架构**: 与 epoll worker (`worker_main_epoll`) 等价的事件驱动模型, 但:
//! - 事件源用 io_uring (而非 epoll): 连接协程 `select_read(socket, per_conn_reply_eventfd)`
//!   同时等待"连接可读"与"本连接 shard 回包", 替代 epoll 的 conn readable + REPLY_TOKEN.
//! - **多连接 reply 路由**: `reply_dispatch` 协程统一读 reply_bus, 按 `conn_id` 把回包
//!   投递到每连接的私有队列并写其 per-conn eventfd 精确唤醒对应连接协程 —
//!   避免多个连接协程共享 reply_bus 的 drain 竞争 (会抢走/丢弃他人回包).
//! - 每连接一个协程, 协程持有自己的 `ConnState` (Rc<RefCell> 保留, 单线程 executor).
//! - 协议处理仍为同步 (`process_*_input` 纯解析→push→返回, 回包走事件驱动),
//!   因此只需把"读 socket"与"等 reply"替换为 io_uring await.
//!
//! **范围 (Phase 1b/1c)**: 支持全部 5 种协议门面 (SQL/RESP/PG/HTTP/Binary).
//! SQL 连接建立即发 HandshakeV10; RESP/PG 由客户端先发言; 回包按协议分发
//! (SQL/PG/HTTP 走 handle_resp_shard_result 聚合, RESP 走 process_resp_input,
//! Binary 直发 batch 结果).
//!
//! **全局共享 worker 池 (Phase 3)**: 多协议 server 共享同一批 worker
//! (`SharedWorkerPool`), 线程数 = 用户配置, 不随协议数膨胀. 协议与 per-conn
//! 配置 (default_db/limits/auth/tls) 随 `NewConn` 传递, worker 按连接上下文
//! 处理对应协议 (不再从 cfg 取固定值).
//!
//! **可回退**: 与 `worker_main_epoll` 并存, 通过 server.rs 的 env 开关选择.

mod conn;
mod entry;
mod wait;

pub(crate) use entry::worker_main_coro;
