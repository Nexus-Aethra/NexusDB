//! TaskReplyBus 按连接 drain 的回包保留回归测试.
//!
//! 背景: worker 的 drain_replies(conn_id) 在死锁打破路径上需要只取本连接回包,
//! 旧实现 drain() 出全部结果后丢弃其他连接的 reply. 这里验证 drain_for_conn
//! 把其他连接回包安全暂存, 后续 drain_into/try_drain 按 FIFO 完整交付.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use shard_manager::TaskReplyBus;
use shard_manager::request::{BatchResult, TaskResult};

fn res(conn_id: u64, req_id: u64) -> TaskResult {
    TaskResult {
        conn_id,
        req_id,
        group: 0,
        result: BatchResult::Integer(req_id as i64),
    }
}

fn req_ids(results: &[TaskResult]) -> Vec<u64> {
    results.iter().map(|r| r.req_id).collect()
}

#[test]
fn drain_for_conn_keeps_other_connection_replies() {
    let bus = TaskReplyBus::with_capacity(16);
    // 交错入队: A(1) 与 B(2) 的回包.
    for (conn, req) in [(1, 0), (2, 10), (1, 1), (2, 11), (1, 2), (2, 12)] {
        bus.push(res(conn, req));
    }

    let a = bus.drain_for_conn(1);
    assert_eq!(req_ids(&a), vec![0, 1, 2], "连接 A 回包按原顺序返回");
    assert!(a.iter().all(|r| r.conn_id == 1));
    assert_eq!(bus.len(), 3, "连接 B 的回包必须保留而非丢弃");

    let b = bus.drain_for_conn(2);
    assert_eq!(req_ids(&b), vec![10, 11, 12], "连接 B 回包完整且保持 FIFO");
    assert!(b.iter().all(|r| r.conn_id == 2));
    assert!(bus.is_empty());
}

#[test]
fn normal_drain_delivers_stashed_replies() {
    let bus = TaskReplyBus::with_capacity(16);
    for (conn, req) in [(1, 0), (2, 10), (1, 1), (2, 11)] {
        bus.push(res(conn, req));
    }
    let a = bus.drain_for_conn(1);
    assert_eq!(req_ids(&a), vec![0, 1]);

    let mut out = Vec::new();
    bus.drain_into(&mut out);
    assert_eq!(req_ids(&out), vec![10, 11], "drain_into 必须带出暂存回包");
    assert!(bus.is_empty());

    // try_drain 路径同样能取到暂存回包.
    for (conn, req) in [(1, 2), (2, 12)] {
        bus.push(res(conn, req));
    }
    let a = bus.drain_for_conn(1);
    assert_eq!(req_ids(&a), vec![2]);
    let rest = bus.try_drain();
    assert_eq!(req_ids(&rest), vec![12]);
}

#[test]
fn stash_then_ring_preserve_same_connection_order() {
    let bus = TaskReplyBus::with_capacity(16);
    bus.push(res(1, 0));
    bus.push(res(2, 10));
    bus.push(res(1, 1));

    // 取 B 时 A 的 [0,1] 被暂存.
    let b = bus.drain_for_conn(2);
    assert_eq!(req_ids(&b), vec![10]);
    assert_eq!(bus.len(), 2);

    // 新 A 回包进入 ring; 再取 A 必须先是暂存的老回包, 再是新回包.
    bus.push(res(1, 2));
    let a = bus.drain_for_conn(1);
    assert_eq!(req_ids(&a), vec![0, 1, 2]);
    assert!(bus.is_empty());
}

#[test]
fn missing_conn_drain_keeps_stash_without_duplicates() {
    let bus = TaskReplyBus::with_capacity(16);
    bus.push(res(1, 0));
    bus.push(res(2, 10));

    let a = bus.drain_for_conn(1);
    assert_eq!(req_ids(&a), vec![0]);
    assert_eq!(bus.len(), 1, "连接 2 的回包在 stash 中");

    // 对不存在的连接 drain: 不得清空/复制已暂存的其他连接回包.
    let none = bus.drain_for_conn(99);
    assert!(none.is_empty());
    assert_eq!(bus.len(), 1, "stash 中的连接 2 回包必须保留");

    let mut out = Vec::new();
    bus.drain_into(&mut out);
    assert_eq!(req_ids(&out), vec![10]);
    assert!(bus.is_empty());

    // 再次 drain 不得重复交付.
    out.clear();
    bus.drain_into(&mut out);
    assert!(out.is_empty());
    let rest = bus.try_drain();
    assert!(rest.is_empty());
}

#[test]
fn concurrent_push_and_drain_for_conn_loses_nothing() {
    let bus = Arc::new(TaskReplyBus::with_capacity(64));
    let total = 2000u64;
    let producer_bus = bus.clone();
    let producer = thread::spawn(move || {
        for i in 0..total {
            producer_bus.push(res(2, i));
        }
    });

    let mut got = Vec::with_capacity(total as usize);
    while got.len() < total as usize {
        // 模拟连接 A 在死锁打破路径上反复 drain.
        let a = bus.drain_for_conn(1);
        assert!(a.is_empty(), "没有连接 A 的回包");
        let mut batch = Vec::new();
        bus.drain_into(&mut batch);
        got.extend(batch);
        if got.len() < total as usize {
            thread::yield_now();
        }
    }
    producer.join().unwrap();
    assert_eq!(got.len(), total as usize);
    // 单生产者按序 push, 跨 stash/ring 仍应保持 FIFO.
    for (i, r) in got.iter().enumerate() {
        assert_eq!(r.req_id, i as u64);
        assert_eq!(r.conn_id, 2);
    }
    assert!(bus.is_empty());
}

#[test]
fn concurrent_drain_for_conn_and_drain_into_never_strands_replies() {
    let bus = Arc::new(TaskReplyBus::with_capacity(64));
    let total = 3000u64;
    let pbus = bus.clone();
    let producer = thread::spawn(move || {
        for i in 0..total {
            pbus.push(res(2, i));
        }
    });

    let stop = Arc::new(AtomicBool::new(false));
    let dbus = bus.clone();
    let dstop = stop.clone();
    let drainer = thread::spawn(move || {
        // 持续以错误连接号 drain_for_conn, 把连接 2 的回包搬进 stash,
        // 与主线程的 drain_into 竞争; 不得让任何回包滞留在 stash 中无唤醒.
        while !dstop.load(Ordering::Acquire) {
            assert!(dbus.drain_for_conn(1).is_empty());
            thread::yield_now();
        }
    });

    let mut got = Vec::with_capacity(total as usize);
    while got.len() < total as usize {
        let mut batch = Vec::new();
        bus.drain_into(&mut batch);
        got.extend(batch);
        thread::yield_now();
    }
    stop.store(true, Ordering::Release);
    drainer.join().unwrap();
    producer.join().unwrap();
    // 收尾: 清理 drainer 停止瞬间可能落入 stash 的最后一批回包.
    let mut tail = Vec::new();
    bus.drain_into(&mut tail);
    got.extend(tail);

    assert_eq!(got.len(), total as usize, "并发 drain 不得丢包或重复");
    for (i, r) in got.iter().enumerate() {
        assert_eq!(r.conn_id, 2);
        assert_eq!(r.req_id, i as u64, "同一连接回包必须保持 FIFO");
    }
    assert!(bus.is_empty());
}
