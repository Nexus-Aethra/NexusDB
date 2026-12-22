//! epoll 注册与请求辅助.

use super::super::*;

// ===== 辅助函数 =====

pub(crate) fn epoll_add(epoll_fd: RawFd, fd: RawFd, token: u64) {
    // 水平触发 (默认): 比边缘触发更稳健, 不会丢事件
    let mut event = libc::epoll_event {
        events: libc::EPOLLIN as u32,
        u64: token,
    };
    unsafe {
        libc::epoll_ctl(epoll_fd, libc::EPOLL_CTL_ADD, fd, &mut event);
    }
}

/// 切换连接是否监听 EPOLLOUT；EPOLLIN 始终保留，避免读取/发送相互饿死。
pub(crate) fn epoll_set_conn_interest(epoll_fd: RawFd, fd: RawFd, token: u64, write_ready: bool) {
    let mut event = libc::epoll_event {
        events: (libc::EPOLLIN | if write_ready { libc::EPOLLOUT } else { 0 }) as u32,
        u64: token,
    };
    unsafe {
        libc::epoll_ctl(epoll_fd, libc::EPOLL_CTL_MOD, fd, &mut event);
    }
}

/// 仅在写缓冲从空变非空或反向切换时修改 epoll 掩码。正常小回复直写成功时，
/// 这条路径零 syscall。
pub(super) fn refresh_conn_interest(epoll_fd: RawFd, conn_id: u64, conn: &mut ConnState) {
    let want_write = conn.has_pending_output();
    if conn.epoll_write_armed != want_write {
        epoll_set_conn_interest(epoll_fd, conn.fd, conn_id, want_write);
        conn.epoll_write_armed = want_write;
    }
}

pub(crate) fn epoll_del(epoll_fd: RawFd, fd: RawFd) {
    unsafe {
        libc::epoll_ctl(epoll_fd, libc::EPOLL_CTL_DEL, fd, std::ptr::null_mut());
    }
}

pub(crate) fn peek_req_id(frame: &[u8]) -> u64 {
    if frame.len() < 12 {
        return 0;
    }
    u64::from_be_bytes(frame[4..12].try_into().unwrap())
}
