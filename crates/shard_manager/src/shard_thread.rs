// ⭐ 解耦 2026-08: shard 线程主循环 + 异步落盘驱动 (从 manager.rs 拆出).
// 职责: 每 shard 独立线程的消息处理 (admin + KV ops), 异步落盘 (drive/drain).
use crate::exec_cmds::*;
use crate::manager::{FlushDone, FlushDoneSlot, ReplySink, block_on_io};
use crate::request::{
    BatchOp, BatchResult, ShardErrorKind, ShardReply, ShardRequest, ShardResponse, ShardTask,
};
use crate::router::Router;
use crate::vector_manager::VectorIndexManager;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex as StdMutex, mpsc};
use storage::{OpenOptions, StorageEngine};

/// Upper bound for one shard-local ordinary SET micro-batch.
///
/// A RESP pipeline is normally much smaller (the benchmark uses 16), but the
/// bound prevents a single busy connection from monopolising a shard loop or
/// producing an unbounded temporary vector.  Only adjacent tasks for the same
/// `(db, table)` are joined, so commands such as GET/DEL remain ordering
/// barriers.
const PUT_RUN_MAX: usize = 128;

/// Metadata needed to return a result after the key/value payload has been
/// handed to `StorageEngine::table_put_many`.
struct PutReply {
    conn_id: u64,
    req_id: u64,
    worker_id: u32,
    group: u32,
}

struct PendingVectorSearch {
    worker_id: u32,
    conn_id: u64,
    receiver: mpsc::Receiver<crate::request::TaskResult>,
}

fn drain_pending_vector_searches(
    pending: &mut Vec<PendingVectorSearch>,
    reply_bus_set: &crate::task_reply_bus::ReplyBusSet,
    blocked_tasks: &mut HashMap<u64, VecDeque<(u64, ShardTask)>>,
) -> Vec<(u64, ShardTask)> {
    let mut released = Vec::new();
    pending.retain(|search| match search.receiver.try_recv() {
        Ok(result) => {
            reply_bus_set.get(search.worker_id).push(result);
            if let Some(waiting) = blocked_tasks.remove(&search.conn_id) {
                released.extend(waiting);
            }
            false
        }
        Err(mpsc::TryRecvError::Empty) => true,
        Err(mpsc::TryRecvError::Disconnected) => {
            if let Some(waiting) = blocked_tasks.remove(&search.conn_id) {
                released.extend(waiting);
            }
            false
        }
    });
    released
}

/// Per-shard adaptive foreground quantum.  This is deliberately an AIMD
/// controller rather than a global queue: a hot shard should yield sooner
/// without reducing service capacity of unrelated shards.
struct AdaptiveTaskWindow {
    current: usize,
    calm_rounds: u8,
    target_round_ns: u64,
    enabled: bool,
}

/// Optional threshold for detecting one genuinely slow foreground task.  It
/// never interrupts an operation or reorders the inbox: after a slow task,
/// only the remaining FIFO suffix is served in the next turn.
struct ForegroundTurnBudget {
    budget_ns: Option<u64>,
}

impl ForegroundTurnBudget {
    fn from_env() -> Self {
        let budget_ns = std::env::var("NEXUS_FAIR_TURN_BUDGET_US")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|us| *us != 0)
            .map(|us| us.clamp(50, 10_000).saturating_mul(1_000));
        Self { budget_ns }
    }

    fn enabled(&self) -> bool {
        self.budget_ns.is_some()
    }

    fn task_is_long(&self, elapsed_ns: u64) -> bool {
        self.budget_ns
            .is_some_and(|budget_ns| elapsed_ns >= budget_ns)
    }
}

impl AdaptiveTaskWindow {
    const MIN: usize = 32;
    const MAX: usize = 256;
    const INITIAL: usize = 128;
    const ADDITIVE_STEP: usize = 16;
    const CALM_ROUNDS_BEFORE_INCREASE: u8 = 8;
    /// Keep one foreground event-loop turn beneath this bound.  It is the
    /// local analogue of an RTT target: a queue can be empty yet a too-large
    /// turn still delays requests arriving just after the drain.
    const TARGET_FOREGROUND_ROUND_NS: u64 = 2_000_000;
    const MIN_TARGET_FOREGROUND_ROUND_NS: u64 = 500_000;
    const MAX_TARGET_FOREGROUND_ROUND_NS: u64 = 10_000_000;

    fn from_env() -> Self {
        let target_round_ns = std::env::var("NEXUS_TASK_WINDOW_TARGET_US")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .map(|us| us.saturating_mul(1_000))
            .unwrap_or(Self::TARGET_FOREGROUND_ROUND_NS)
            .clamp(
                Self::MIN_TARGET_FOREGROUND_ROUND_NS,
                Self::MAX_TARGET_FOREGROUND_ROUND_NS,
            );
        Self {
            current: Self::INITIAL,
            calm_rounds: 0,
            target_round_ns,
            enabled: std::env::var("NEXUS_ADAPTIVE_TASK_WINDOW").ok().as_deref() != Some("0"),
        }
    }

    fn limit(&self) -> usize {
        self.current
    }

    /// A full service turn followed by residual work is the scheduler's
    /// equivalent of congestion: later requests are already waiting behind
    /// this quantum.  Shrink immediately; grow only after several calm turns
    /// so short bursts do not make the controller oscillate.
    fn observe(&mut self, served: usize, backlog_after: bool, round_ns: u64) -> bool {
        if !self.enabled || served == 0 {
            return false;
        }
        let before = self.current;
        let saturated = backlog_after && served >= self.current;
        let slow_round = round_ns >= self.target_round_ns;
        if saturated || slow_round {
            self.current = (self.current * 3 / 4).max(Self::MIN);
            self.calm_rounds = 0;
        } else if !backlog_after {
            self.calm_rounds = self.calm_rounds.saturating_add(1);
            if self.calm_rounds >= Self::CALM_ROUNDS_BEFORE_INCREASE {
                self.current = (self.current + Self::ADDITIVE_STEP).min(Self::MAX);
                self.calm_rounds = 0;
            }
        } else {
            self.calm_rounds = 0;
        }
        before != self.current
    }

    fn busy_drive_budget(&self) -> usize {
        // With a smaller foreground quantum, maintenance must yield sooner as
        // well.  The floor keeps async IO completion progressing under load.
        (self.current / 4).clamp(16, 32)
    }
}

mod batch_delegate;
mod batch_exec;
mod batch_hash;
mod batch_kv;
mod batch_list;
mod batch_meta;
mod batch_misc;
mod batch_req;
mod batch_rows;
mod batch_set;
mod batch_zset;
mod blocking;
mod flush;
mod flush_drain;
mod main;
mod task_body;

pub(crate) use batch_req::handle_batch_request;
pub(crate) use blocking::handle_request_blocking;
pub(crate) use flush::drive_async_flush;
pub(crate) use flush_drain::drain_async_flush;
pub(crate) use main::shard_thread_main;

#[cfg(test)]
mod adaptive_window_tests {
    use super::AdaptiveTaskWindow;

    fn window(current: usize) -> AdaptiveTaskWindow {
        AdaptiveTaskWindow {
            current,
            calm_rounds: 0,
            target_round_ns: AdaptiveTaskWindow::TARGET_FOREGROUND_ROUND_NS,
            enabled: true,
        }
    }

    #[test]
    fn full_round_with_backlog_multiplicatively_reduces_window() {
        let mut w = window(128);
        assert!(w.observe(128, true, 1));
        assert_eq!(w.limit(), 96);
        assert_eq!(w.busy_drive_budget(), 24);
    }

    #[test]
    fn calm_rounds_additively_recover_window() {
        let mut w = window(64);
        for _ in 0..7 {
            assert!(!w.observe(8, false, 1));
        }
        assert!(w.observe(8, false, 1));
        assert_eq!(w.limit(), 80);
    }

    #[test]
    fn window_obeys_bounds_and_disable_switch() {
        let mut w = window(AdaptiveTaskWindow::MIN);
        assert!(!w.observe(AdaptiveTaskWindow::MIN, true, 1));
        assert_eq!(w.limit(), AdaptiveTaskWindow::MIN);

        w.enabled = false;
        assert!(!w.observe(usize::MAX, true, 1));
        assert_eq!(w.limit(), AdaptiveTaskWindow::MIN);
    }

    #[test]
    fn slow_round_reduces_window_without_residual_backlog() {
        let mut w = window(128);
        assert!(w.observe(8, false, w.target_round_ns));
        assert_eq!(w.limit(), 96);
    }
}
