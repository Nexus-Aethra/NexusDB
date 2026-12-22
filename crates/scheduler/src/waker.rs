//! 自实现的 Waker, 用于把协程重新放回 ready queue.
//!
//! ReadyQueueHandle 使用 Arc<Mutex>，因此 waker 可由 reader/IO 完成线程
//! 安全调用；调度线程仍在 wave 开始时批量 drain。

use std::sync::Arc;
use std::task::{RawWaker, RawWakerVTable, Waker};

use crate::ready::ReadyQueueHandle;

struct SlotWakerInner {
    slot_id: usize,
    ready: ReadyQueueHandle,
}

unsafe fn waker_clone(data: *const ()) -> RawWaker {
    let inner_ptr = data as *const SlotWakerInner;
    let inner = unsafe { Arc::from_raw(inner_ptr) };
    let cloned = inner.clone();
    std::mem::forget(inner);
    RawWaker::new(Arc::into_raw(cloned) as *const (), &VT)
}

unsafe fn waker_wake(data: *const ()) {
    let inner_ptr = data as *const SlotWakerInner;
    let inner = unsafe { Arc::from_raw(inner_ptr) };
    crate::ready::push(&inner.ready, inner.slot_id);
}

unsafe fn waker_wake_by_ref(data: *const ()) {
    let inner_ptr = data as *const SlotWakerInner;
    let inner = unsafe { Arc::from_raw(inner_ptr) };
    crate::ready::push(&inner.ready, inner.slot_id);
    std::mem::forget(inner);
}

unsafe fn waker_drop(data: *const ()) {
    let _ = unsafe { Arc::from_raw(data as *const SlotWakerInner) };
}

static VT: RawWakerVTable =
    RawWakerVTable::new(waker_clone, waker_wake, waker_wake_by_ref, waker_drop);

pub fn make_waker(slot_id: usize, ready: &ReadyQueueHandle) -> Waker {
    let inner = Arc::new(SlotWakerInner {
        slot_id,
        ready: ready.clone(),
    });
    let raw = Arc::into_raw(inner) as *const ();
    unsafe { Waker::from_raw(RawWaker::new(raw, &VT)) }
}

pub fn make_waker_for_test(slot_id: usize, ready: &ReadyQueueHandle) -> Waker {
    make_waker(slot_id, ready)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waker_can_be_called_from_a_worker_thread() {
        let ready = crate::ready::new_handle();
        let waker = make_waker(7, &ready);
        std::thread::spawn(move || waker.wake()).join().unwrap();
        assert_eq!(
            crate::ready::drain(&ready).into_iter().collect::<Vec<_>>(),
            vec![7]
        );
    }
}
