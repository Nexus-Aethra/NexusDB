// ShardManager 运行时辅助：block_on_io 与异步落盘事件（从 manager.rs 拆出）。
/// `block_on_io` 自旋轮数上界 (超过则 yield 让出 CPU).
pub(crate) const BLOCK_ON_SPIN_ROUNDS: u32 = 64;

/// ⭐ String RMW: INCR/DECR (shard 单线程内天然原子).
///
/// ⭐ 数值原生存储 (N2): 按 tag 分派 —
/// - TAG_I64: 直接 LE 读 + checked_add → 写回 TAG_I64 (8B 二进制)
/// - TAG_RAW 十进制文本 (Redis 兼容/存量): parse i64 → **结果升级为 TAG_I64**
/// - TAG_F64/F32: Redis 语义报 "not an integer"
///
/// ⭐ 审计 P1-6 (2026-10-17): 有界自旋 + yield 退避 — 前 BLOCK_ON_SPIN_ROUNDS
/// 轮 spin_loop (等即将就绪的 io_uring CQE, 省一次线程让出), 之后 yield_now
/// 让出 CPU (旧版无限自旋会烧满一个核; 现在长等待也只占调度份额, 不独占).
pub(crate) fn block_on_io<F: std::future::Future>(fut: F) -> F::Output {
    use std::task::{Context, Poll, Waker};
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut fut = std::pin::pin!(fut);
    let mut spins = 0u32;
    loop {
        if let Poll::Ready(v) = fut.as_mut().poll(&mut cx) {
            return v;
        }
        spins += 1;
        if spins < BLOCK_ON_SPIN_ROUNDS {
            std::hint::spin_loop();
        } else {
            std::thread::yield_now();
        }
    }
}

/// ⭐ 异步落盘完成事件: data chunk / meta 子区 (O2) / compact 两阶段 (G2).
pub(crate) enum FlushDone {
    Data(storage::PageKey, std::io::Result<()>),
    /// meta 子区快照写盘结果: (window, sub_start, sub_len, 写盘结果)
    Meta(u32, u16, u16, std::io::Result<()>),
    /// ⭐ meta log (实验): (完成回执, 日志追加结果, mate 合并结果).
    /// merge=None 时第 3 项恒为 Ok (纯 append 作业).
    MetaLog(
        Box<storage::pager::MetaLogDoneBundle>,
        std::io::Result<()>,
        std::io::Result<()>,
    ),
    /// G2 阶段 1 完成: 布局 + 按布局读回的活页字节
    CompactRead(storage::pager::CompactReadDone),
    /// G2 阶段 2 完成: (dst, src, moves, 写结果)
    CompactWrite(
        storage::PageKey,
        storage::PageKey,
        Vec<(u64, storage::PidLocation, u16)>,
        std::io::Result<()>,
    ),
    /// Low-priority read-ahead triggered by repeated page-tier misses.
    ChunkPromotion(storage::PageKey, std::io::Result<Vec<u8>>),
}

/// ⭐ 异步落盘完成槽: 落盘协程 push 完成事件, 主循环收割 (单线程 Rc, 无锁).
pub(crate) type FlushDoneSlot = std::rc::Rc<std::cell::RefCell<Vec<FlushDone>>>;
