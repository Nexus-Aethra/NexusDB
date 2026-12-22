use super::*;

#[test]
fn write_queue_peek_pending_and_drain_completed() {
    let mut wq = WriteQueue::new();
    let key = PageKey {
        file_id: 0,
        chunk_idx: 0,
    };
    let chunk = vec![0u8; 1024 * 1024];
    let handle = WriteHandle::new(key, chunk);
    wq.enqueue(handle);
    assert!(wq.peek_pending(key).is_some(), "chunk is in-flight");
    // drain_completed 在没有完成项时返回空
    let drained = wq.drain_completed();
    assert!(drained.is_empty());
}

#[test]
fn write_queue_marks_completed_and_drains() {
    let mut wq = WriteQueue::new();
    let key = PageKey {
        file_id: 0,
        chunk_idx: 0,
    };
    let chunk = vec![0u8; 1024 * 1024];
    let handle = WriteHandle::new(key, chunk);
    wq.enqueue(handle);

    // 模拟落盘完成
    wq.mark_completed(key);
    let drained = wq.drain_completed();
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].key, key);
    // peek_pending 在 drained 后应返回 None
    assert!(wq.peek_pending(key).is_none());
}

#[test]
fn write_queue_pending_count_vs_completed_count() {
    let mut wq = WriteQueue::new();
    let k1 = PageKey {
        file_id: 0,
        chunk_idx: 0,
    };
    let k2 = PageKey {
        file_id: 0,
        chunk_idx: 1,
    };

    wq.enqueue(WriteHandle::new(k1, vec![0u8; 1024 * 1024]));
    wq.enqueue(WriteHandle::new(k2, vec![0u8; 1024 * 1024]));
    assert_eq!(wq.pending_count(), 2);
    assert_eq!(wq.completed_count(), 0);
    assert_eq!(wq.len(), 2);

    wq.mark_completed(k1);
    assert_eq!(wq.pending_count(), 1);
    assert_eq!(wq.completed_count(), 1);
    assert_eq!(wq.len(), 2);

    let drained = wq.drain_completed();
    assert_eq!(drained.len(), 1);
    assert_eq!(wq.completed_count(), 0);
    assert_eq!(wq.len(), 1); // k2 still pending
}
