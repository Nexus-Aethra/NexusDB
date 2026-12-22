use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use crate::vector_cache::{BufferHandle, TierError};

/// Completion future for one tier read. It contains no shard-thread blocking
/// operations and can be driven by any executor.
pub enum VectorRead {
    Ready(Option<Result<BufferHandle, TierError>>),
    Pending {
        receiver: std::sync::mpsc::Receiver<Result<BufferHandle, TierError>>,
        wake_slot: Arc<Mutex<Option<Waker>>>,
    },
}

impl VectorRead {
    pub(super) fn ready(result: Result<BufferHandle, TierError>) -> Self {
        Self::Ready(Some(result))
    }

    pub(super) fn pending(
        receiver: std::sync::mpsc::Receiver<Result<BufferHandle, TierError>>,
        wake_slot: Arc<Mutex<Option<Waker>>>,
    ) -> Self {
        Self::Pending {
            receiver,
            wake_slot,
        }
    }
}

impl Future for VectorRead {
    type Output = Result<BufferHandle, TierError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        match self.get_mut() {
            Self::Ready(result) => {
                Poll::Ready(result.take().unwrap_or(Err(TierError::ReadCancelled)))
            }
            Self::Pending {
                receiver,
                wake_slot,
            } => {
                match receiver.try_recv() {
                    Ok(result) => return Poll::Ready(result),
                    Err(std::sync::mpsc::TryRecvError::Empty) => {}
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        return Poll::Ready(Err(TierError::ReadCancelled));
                    }
                }

                // Register before rechecking the channel so a completion that
                // races this poll cannot be lost.
                let mut slot = wake_slot
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if !slot
                    .as_ref()
                    .is_some_and(|current| current.will_wake(context.waker()))
                {
                    *slot = Some(context.waker().clone());
                }
                drop(slot);
                match receiver.try_recv() {
                    Ok(result) => Poll::Ready(result),
                    Err(std::sync::mpsc::TryRecvError::Empty) => Poll::Pending,
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        Poll::Ready(Err(TierError::ReadCancelled))
                    }
                }
            }
        }
    }
}

/// Future returned by `prefetch`. Successful handles are dropped immediately;
/// promoted bytes remain in the RAM cache.
pub struct PrefetchHandle {
    pub(super) reads: Vec<Option<VectorRead>>,
    pub(super) completed: usize,
}

impl PrefetchHandle {
    pub fn completed(&self) -> usize {
        self.completed
    }
}

impl Future for PrefetchHandle {
    type Output = Result<usize, TierError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut pending = false;
        for slot in &mut this.reads {
            if slot.is_none() {
                continue;
            }
            let mut read = std::pin::pin!(slot.as_mut().expect("present read"));
            let polled = read.as_mut().poll(context);
            match polled {
                Poll::Ready(Ok(handle)) => {
                    drop(handle);
                    this.completed += 1;
                    *slot = None;
                }
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => pending = true,
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(Ok(this.completed))
        }
    }
}
