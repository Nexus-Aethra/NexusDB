use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Waker;
use std::thread;

use crate::vector_cache::{
    BufferDescriptor, BufferHandle, BufferTier, HostVectorCache, PinGuard, TierError,
    VectorObjectKind,
};

use super::traits::VectorArenaReader;

pub(super) fn read_on_worker<R>(
    reader: &R,
    cache: HostVectorCache,
    descriptor: BufferDescriptor,
    kind: VectorObjectKind,
    force_promote: bool,
    pin: PinGuard,
) -> Result<BufferHandle, TierError>
where
    R: VectorArenaReader,
{
    let bytes = reader.read_extent_sync(
        descriptor.extent_id,
        descriptor.offset,
        descriptor.len as usize,
    )?;
    if bytes.len() != descriptor.len as usize {
        return Err(TierError::InvalidDescriptor(
            "extent reader returned the wrong length",
        ));
    }
    if !cache.is_current(descriptor) {
        let expected = cache
            .descriptor(descriptor.chunk_id())
            .map_or(descriptor.generation, |current| current.generation);
        return Err(TierError::StaleGeneration {
            chunk: descriptor.chunk_id(),
            expected,
            actual: descriptor.generation,
        });
    }

    let bytes = Arc::<[u8]>::from(bytes);
    let bytes = if force_promote
        || cache.initial_tier(kind) == BufferTier::HostRam
        || cache.should_promote(descriptor.chunk_id())
    {
        match cache.insert(descriptor, kind, bytes.clone()) {
            Ok(cached) => cached,
            // A full cache must not turn a successful canonical read into an
            // error. The handle owns the bytes and its pin prevents reclamation.
            Err(TierError::BudgetExceeded { .. }) => bytes,
            Err(error) => return Err(error),
        }
    } else {
        bytes
    };
    Ok(BufferHandle::new(bytes, descriptor, pin))
}

pub(super) struct ReaderJob {
    pub(super) cache: HostVectorCache,
    pub(super) descriptor: BufferDescriptor,
    pub(super) kind: VectorObjectKind,
    pub(super) force_promote: bool,
    pub(super) pin: PinGuard,
    pub(super) permit: InflightPermit,
    pub(super) completion: std::sync::mpsc::Sender<Result<BufferHandle, TierError>>,
    pub(super) wake_slot: Arc<Mutex<Option<Waker>>>,
}

#[derive(Clone)]
pub(super) struct ReaderPool<R> {
    _reader: Arc<R>,
    jobs: std::sync::mpsc::Sender<ReaderJob>,
    receiver: Arc<Mutex<std::sync::mpsc::Receiver<ReaderJob>>>,
    worker_started: Arc<AtomicBool>,
}

impl<R: VectorArenaReader> ReaderPool<R> {
    pub(super) fn new(reader: Arc<R>, _workers: usize) -> Self {
        let (jobs, receiver) = std::sync::mpsc::channel::<ReaderJob>();
        Self {
            _reader: reader,
            jobs,
            receiver: Arc::new(Mutex::new(receiver)),
            worker_started: Arc::new(AtomicBool::new(false)),
        }
    }

    pub(super) fn submit(&self, job: ReaderJob) -> Result<(), TierError> {
        self.jobs.send(job).map_err(|_| TierError::ReadCancelled)?;
        if !self.worker_started.swap(true, Ordering::AcqRel) {
            let reader = Arc::clone(&self._reader);
            let receiver = Arc::clone(&self.receiver);
            thread::Builder::new()
                .name("vector-reader".into())
                .spawn(move || reader_worker(reader, receiver))
                .expect("failed to spawn vector reader worker");
        }
        Ok(())
    }
}

fn reader_worker<R: VectorArenaReader>(
    reader: Arc<R>,
    jobs: Arc<Mutex<std::sync::mpsc::Receiver<ReaderJob>>>,
) {
    loop {
        let job = {
            let receiver = jobs.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            match receiver.recv() {
                Ok(job) => job,
                Err(_) => return,
            }
        };
        let ReaderJob {
            cache,
            descriptor,
            kind,
            force_promote,
            pin,
            permit,
            completion,
            wake_slot,
        } = job;
        let result = read_on_worker(&reader, cache, descriptor, kind, force_promote, pin);
        drop(permit);
        let _ = completion.send(result);
        if let Some(waker) = wake_slot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            waker.wake();
        }
    }
}

pub(super) struct InflightPermit(pub(super) Arc<Mutex<usize>>);

impl Drop for InflightPermit {
    fn drop(&mut self) {
        let mut count = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *count = count.saturating_sub(1);
    }
}
