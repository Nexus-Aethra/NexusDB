//! Static IVF index: centroids, posting lists, training and extent codecs.
//!
//! Traditional (non-dynamic) IVF: k-means is run once over the live vectors to
//! produce `nlist` centroids; every vector is assigned to its nearest centroid
//! and listed in that centroid's posting list. Search probes the `nprobe`
//! closest lists and scores the candidates exactly. The index is a derived
//! sidecar: centroids and posting lists live in immutable extents and can be
//! rebuilt from the canonical vector table at any time.

mod codec;
mod kmeans;
mod table;

use std::collections::{HashMap, HashSet};

use crate::vector::VectorMetric;

use super::meta::ExtentDescriptor;
use super::table::LiveRecord;

pub use codec::write_ivf_extents;
pub use kmeans::train_ivf;

const IVF_CENTROID_MAGIC: [u8; 4] = *b"NXIV";
const IVF_CENTROID_VERSION: u16 = 1;
const IVF_CENTROID_HEADER_LEN: usize = 4 + 2 + 4 + 4 + 1 + 3;

/// One contiguous posting-list segment inside a posting extent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IvfListRange {
    pub extent_id: u64,
    /// Byte offset inside the decoded extent payload.
    pub byte_offset: u32,
    pub count: u32,
}

/// Persistent IVF metadata stored in the vector table meta blob.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IvfMeta {
    pub nlist: u32,
    pub nprobe: u32,
    pub trained_epoch: u64,
    pub indexed_vectors: u64,
    pub indexed_digest: u64,
    pub centroid: ExtentDescriptor,
    pub posting_extents: Vec<ExtentDescriptor>,
    pub list_dir: Vec<IvfListRange>,
}

/// In-memory IVF index shared with search snapshots via `Arc`.
#[derive(Clone, Debug)]
pub struct IvfState {
    pub nlist: u32,
    pub nprobe: u32,
    pub trained_epoch: u64,
    pub indexed_vectors: u64,
    pub indexed_digest: u64,
    pub dim: u32,
    pub centroids: Vec<f32>,
    pub postings: Vec<Vec<u64>>,
    pub dirty: bool,
}

/// Result of one IVF training run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IvfTrainSummary {
    pub nlist: u32,
    pub nprobe: u32,
    pub indexed_vectors: u64,
}

impl IvfState {
    /// Nearest centroid for one vector, or `None` when the index is malformed.
    pub fn nearest_list(&self, values: &[f32], metric: VectorMetric) -> Option<usize> {
        let dim = self.dim as usize;
        if dim == 0
            || values.len() != dim
            || self.nlist == 0
            || self.centroids.len() != self.nlist as usize * dim
        {
            return None;
        }
        let mut best = 0usize;
        let mut best_distance = f32::INFINITY;
        for list in 0..self.nlist as usize {
            let start = list * dim;
            let distance = metric_distance(values, &self.centroids[start..start + dim], metric);
            if distance < best_distance {
                best_distance = distance;
                best = list;
            }
        }
        Some(best)
    }

    /// Rebuild posting lists from the current live vectors and centroids.
    pub fn rebuild_postings(&mut self, vectors: &[(u64, Vec<f32>)], metric: VectorMetric) {
        let mut postings = vec![Vec::new(); self.nlist as usize];
        for (vector_id, values) in vectors {
            if let Some(list) = self.nearest_list(values, metric)
                && let Some(bucket) = postings.get_mut(list)
            {
                bucket.push(*vector_id);
            }
        }
        self.postings = postings;
        self.dirty = true;
    }

    /// Drop dead/duplicate posting entries before persisting.
    pub fn prune_postings(&mut self, live: &HashMap<Vec<u8>, LiveRecord>) {
        let live_ids: HashSet<u64> = live
            .values()
            .map(|record| record.vector_ref.vector_id)
            .collect();
        for bucket in &mut self.postings {
            bucket.retain(|id| live_ids.contains(id));
            bucket.sort_unstable();
            bucket.dedup();
        }
    }
}

pub(super) fn metric_distance(left: &[f32], right: &[f32], metric: VectorMetric) -> f32 {
    match metric {
        VectorMetric::L2 => left
            .iter()
            .zip(right)
            .map(|(a, b)| {
                let diff = a - b;
                diff * diff
            })
            .sum(),
        VectorMetric::InnerProduct => -left.iter().zip(right).map(|(a, b)| a * b).sum::<f32>(),
        VectorMetric::Cosine => {
            let dot = left.iter().zip(right).map(|(a, b)| a * b).sum::<f32>();
            let na = left.iter().map(|v| v * v).sum::<f32>().sqrt();
            let nb = right.iter().map(|v| v * v).sum::<f32>().sqrt();
            if na > 0.0 && nb > 0.0 {
                1.0 - dot / (na * nb)
            } else {
                1.0
            }
        }
    }
}

/// FNV-1a over one byte slice. Hand-rolled so the digest stays stable across
/// Rust releases: the value is persisted in the table meta, and a toolchain
/// bump must not invalidate every IVF sidecar.
fn digest_bytes(mut hash: u64, bytes: &[u8]) -> u64 {
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    for byte in bytes {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

/// Order-independent digest of the live vector directory.
pub(super) fn live_digest(live: &HashMap<Vec<u8>, LiveRecord>) -> u64 {
    let mut digest = 0u64;
    for (pkey, record) in live {
        let mut hash = 0xcbf2_9ce4_8422_2325u64;
        hash = digest_bytes(hash, pkey);
        hash = digest_bytes(hash, &record.vector_ref.vector_id.to_le_bytes());
        hash = digest_bytes(hash, &record.vector_ref.generation.to_le_bytes());
        digest = digest.wrapping_add(hash);
    }
    digest
}
