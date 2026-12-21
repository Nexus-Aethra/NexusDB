//! Acceptor 线程: TCP listener + LB 分发 fd 到 worker.
//!
//! **简化版**: acceptor 线程无 scheduler. pure blocking accept + send(fd) 到 worker inbox.
//! Worker 用 `from_raw_fd` 重建 TcpStream (在 worker 自有 scheduler + io_uring 上跑 read/write).

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::io::{FromRawFd, IntoRawFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use crate::worker::WorkerManager;

/// 待处理的新连接 (含 fd + peer addr + 协议门面 + per-conn server 配置).
///
/// ⭐ 解耦 (Phase 3): 协议与 per-conn 配置随连接传递 (acceptor 投递时打标),
/// 使共享 worker 池能按连接使用正确的配置 (default_db/limits/auth/tls),
/// 多协议 server 共享同一批 worker 的前提.
#[derive(Debug)]
pub struct NewConn {
    pub fd: RawFd,
    pub peer: SocketAddr,
    pub protocol: crate::worker::ProtocolKind,
    /// per-conn 默认 db (server 级).
    pub default_db: std::sync::Arc<str>,
    /// per-conn 默认表 (server 级, RESP/Binary 用).
    pub default_table: std::sync::Arc<str>,
    /// per-conn 协议长度限制 (server 级).
    pub limits: crate::protocol::KvLimits,
    /// per-conn 认证密码 (server 级; None = 免认证).
    pub auth_password: Option<String>,
    /// per-conn TLS 配置 (server 级; None = 明文).
    pub tls_config: Option<std::sync::Arc<rustls::ServerConfig>>,
}

impl NewConn {
    /// 转移 fd 所有权 (之后 NewConn::drop 不再 close).
    pub fn take_fd(&mut self) -> RawFd {
        let fd = self.fd;
        self.fd = -1;
        fd
    }
}

impl Drop for NewConn {
    fn drop(&mut self) {
        if self.fd >= 0 {
            // SAFETY: fd 为 acceptor accept 得到的 owned socket fd, 未被转移.
            unsafe {
                libc::close(self.fd);
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LbStrategy {
    RoundRobin,
    Random,
    Sticky,
    /// 自适应: 优先投递到 active_conns 最少的 worker, 同负载按轮询起点打破平局.
    LeastLoaded,
}

#[derive(Debug)]
pub struct AcceptorConfig {
    pub listen_addr: SocketAddr,
    /// 动态 worker 目录/管理器 (负责选路、send 与 wakeup).
    pub workers: Arc<WorkerManager>,
    pub lb_strategy: LbStrategy,
    /// ⭐ 解耦 (Phase 3): 本 acceptor 服务的协议门面 (端口即协议), 投递连接时打标.
    pub protocol: crate::worker::ProtocolKind,
    /// per-conn 默认 db (server 级, 投递连接时打标).
    pub default_db: std::sync::Arc<str>,
    /// per-conn 默认表 (server 级).
    pub default_table: std::sync::Arc<str>,
    /// per-conn 协议长度限制 (server 级).
    pub limits: crate::protocol::KvLimits,
    /// per-conn 认证密码 (server 级).
    pub auth_password: Option<String>,
    /// per-conn TLS 配置 (server 级).
    pub tls_config: Option<std::sync::Arc<rustls::ServerConfig>>,
}

pub struct Acceptor;

impl Acceptor {
    /// 阻塞 accept loop. 直到 listener 出错或 worker manager 全部不可用.
    pub fn run(config: AcceptorConfig) -> std::io::Result<()> {
        if config.workers.max_workers() == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "AcceptorConfig::workers has no worker slots",
            ));
        }
        let listener = TcpListener::bind(config.listen_addr)?;
        listener.set_nonblocking(false)?;
        let never_stop = AtomicBool::new(false);
        loop {
            let (stream, peer) = match listener.accept() {
                Ok(pair) => pair,
                Err(e) => {
                    nlog::error!("acceptor", "accept error: {e}");
                    return Err(e);
                }
            };
            // 转 raw fd 后 ownership 进 NewConn; worker 拿 fd 重建 TcpStream.
            let fd = stream.into_raw_fd();

            let new_conn = NewConn {
                fd,
                peer,
                protocol: config.protocol,
                default_db: config.default_db.clone(),
                default_table: config.default_table.clone(),
                limits: config.limits,
                auth_password: config.auth_password.clone(),
                tls_config: config.tls_config.clone(),
            };
            if config
                .workers
                .deliver_new_conn(config.lb_strategy, peer, new_conn, &never_stop)
                .is_err()
            {
                nlog::warn!(
                    "acceptor",
                    "no worker available; dropping conn from {peer} (shutdown?)"
                );
                return Ok(());
            }
        }
    }
}

/// 测试 helper: 把 raw fd 包回 TcpStream.
///
/// # Safety
///
/// `fd` 必须是合法的、已连接的 socket fd, 且调用者拥有其所有权.
/// 调用后原 fd 不再可独立使用, 其生命周期移交给返回的 `TcpStream`.
pub unsafe fn fd_to_tcp_stream(fd: RawFd) -> TcpStream {
    unsafe { TcpStream::from_raw_fd(fd) }
}

/// 测试 helper: 取 listener local addr.
pub fn local_addr_of(listener: &TcpListener) -> std::io::Result<SocketAddr> {
    listener.local_addr()
}
