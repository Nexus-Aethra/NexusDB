//! Ready queue: scheduler 与 IO 线程共享的待 poll 协程列表.
//!
//! 使用 `Arc<Mutex<VecDeque<usize>>>`，因为 reader/IO 完成线程需要安全地
//! 调用 waker；调度线程仍在每次 wave 开始时批量 drain。

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

pub type ReadyQueueHandle = Arc<Mutex<VecDeque<usize>>>;

pub fn new_handle() -> ReadyQueueHandle {
    Arc::new(Mutex::new(VecDeque::new()))
}

pub fn push(handle: &ReadyQueueHandle, slot_id: usize) {
    handle
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push_back(slot_id);
}

pub fn drain(handle: &ReadyQueueHandle) -> VecDeque<usize> {
    std::mem::take(
        &mut *handle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
    )
}

pub fn has_any(handle: &ReadyQueueHandle) -> bool {
    !handle
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .is_empty()
}

pub fn len(handle: &ReadyQueueHandle) -> usize {
    handle
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .len()
}
