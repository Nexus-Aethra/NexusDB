// WorkerManager 的 Drop / Debug 实现。
use super::*;

impl Drop for WorkerManager {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl std::fmt::Debug for WorkerManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerManager")
            .field("min_workers", &self.min_workers)
            .field("max_workers", &self.max_workers)
            .field("active_workers", &self.worker_count())
            .field("auto", &self.scale.auto)
            .finish()
    }
}
