//! Storage-independent distance and Top-K compute contracts.

use compute::{
    ComputeBudget, ComputeError, ComputeOp, ComputeRequest, ComputeResult, CpuCompute,
    DistanceMetric, VectorBatchView, VectorCompute,
};
use storage::vector::VectorMetric;

use super::types::IndexError;

/// A scored candidate index returned by a compute backend.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TopKMatch {
    pub candidate_index: usize,
    pub distance: f32,
}

/// Storage-independent distance/Top-K contract.
///
/// The default Top-K implementation uses `distance`, so a hardware backend
/// only needs to provide its distance kernel (and may override Top-K for a
/// fused implementation).
pub trait ComputeBackend: Send + Sync {
    fn distance(
        &self,
        left: &[f32],
        right: &[f32],
        metric: VectorMetric,
    ) -> Result<f32, IndexError>;

    fn top_k(
        &self,
        query: &[f32],
        candidates: &[f32],
        dim: usize,
        k: usize,
        metric: VectorMetric,
    ) -> Result<Vec<TopKMatch>, IndexError> {
        if dim == 0 {
            return Err(IndexError::InvalidComputeRequest("dim is zero".into()));
        }
        if query.len() != dim {
            return Err(IndexError::InvalidComputeRequest(format!(
                "query length {} does not match dim {dim}",
                query.len()
            )));
        }
        if !candidates.len().is_multiple_of(dim) {
            return Err(IndexError::InvalidComputeRequest(format!(
                "candidate length {} is not a multiple of dim {dim}",
                candidates.len()
            )));
        }
        let candidate_count = candidates.len() / dim;
        let limit = k.min(candidate_count);
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut matches = Vec::with_capacity(candidate_count);
        for candidate_index in 0..candidate_count {
            let start = candidate_index * dim;
            let candidate = &candidates[start..start + dim];
            let distance = self.distance(query, candidate, metric)?;
            if !distance.is_finite() {
                return Err(IndexError::NonFiniteDistance);
            }
            matches.push(TopKMatch {
                candidate_index,
                distance,
            });
        }
        matches.sort_by(|left, right| {
            left.distance
                .partial_cmp(&right.distance)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| left.candidate_index.cmp(&right.candidate_index))
        });
        matches.truncate(limit);
        Ok(matches)
    }
}

/// Built-in scalar CPU reference backend.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CpuComputeBackend;

impl CpuComputeBackend {
    pub const fn new() -> Self {
        Self
    }
}

fn compute_budget() -> ComputeBudget {
    ComputeBudget {
        max_batch: usize::MAX,
        max_host_bytes: usize::MAX,
    }
}

fn compute_metric(metric: VectorMetric) -> DistanceMetric {
    match metric {
        VectorMetric::L2 => DistanceMetric::L2,
        VectorMetric::InnerProduct => DistanceMetric::InnerProduct,
        VectorMetric::Cosine => DistanceMetric::Cosine,
    }
}

fn map_compute_error(error: ComputeError) -> IndexError {
    match error {
        ComputeError::NonFiniteInput => IndexError::NonFiniteInput,
        ComputeError::NonFiniteDistance => IndexError::NonFiniteDistance,
        ComputeError::ZeroNormCosine => IndexError::ZeroNormCosine,
        other => IndexError::InvalidComputeRequest(format!("{other:?}")),
    }
}

impl ComputeBackend for CpuComputeBackend {
    fn distance(
        &self,
        left: &[f32],
        right: &[f32],
        metric: VectorMetric,
    ) -> Result<f32, IndexError> {
        if left.len() != right.len() {
            return Err(IndexError::InvalidComputeRequest(format!(
                "vector lengths differ: {} != {}",
                left.len(),
                right.len()
            )));
        }
        if left.iter().chain(right).any(|value| !value.is_finite()) {
            return Err(IndexError::NonFiniteInput);
        }
        if left.is_empty() {
            return match metric {
                VectorMetric::L2 => Ok(0.0),
                VectorMetric::InnerProduct => Ok(-0.0),
                VectorMetric::Cosine => Err(IndexError::ZeroNormCosine),
            };
        }
        let request = ComputeRequest {
            op: ComputeOp::DistanceBatch,
            queries: VectorBatchView::new(left, left.len(), 1),
            candidates: VectorBatchView::new(right, right.len(), 1),
            metric: compute_metric(metric),
            k: 0,
            budget: compute_budget(),
        };
        match CpuCompute::new()
            .compute(&request)
            .map_err(map_compute_error)?
        {
            ComputeResult::DistanceBatch(distances) => distances
                .into_iter()
                .next()
                .ok_or_else(|| IndexError::InvalidComputeRequest("empty distance result".into())),
            ComputeResult::TopK(_) => Err(IndexError::InvalidComputeRequest(
                "unexpected top-k result".into(),
            )),
        }
    }

    fn top_k(
        &self,
        query: &[f32],
        candidates: &[f32],
        dim: usize,
        k: usize,
        metric: VectorMetric,
    ) -> Result<Vec<TopKMatch>, IndexError> {
        if dim == 0 {
            return Err(IndexError::InvalidComputeRequest("dim is zero".into()));
        }
        if query.len() != dim {
            return Err(IndexError::InvalidComputeRequest(format!(
                "query length {} does not match dim {dim}",
                query.len()
            )));
        }
        if !candidates.len().is_multiple_of(dim) {
            return Err(IndexError::InvalidComputeRequest(format!(
                "candidate length {} is not a multiple of dim {dim}",
                candidates.len()
            )));
        }
        let candidate_count = candidates.len() / dim;
        let limit = k.min(candidate_count);
        if limit == 0 {
            return Ok(Vec::new());
        }
        let request = ComputeRequest {
            op: ComputeOp::TopK,
            queries: VectorBatchView::new(query, dim, 1),
            candidates: VectorBatchView::new(candidates, dim, candidate_count),
            metric: compute_metric(metric),
            k: limit,
            budget: compute_budget(),
        };
        match CpuCompute::new()
            .compute(&request)
            .map_err(map_compute_error)?
        {
            ComputeResult::TopK(matches) => Ok(matches
                .into_iter()
                .map(|matched| TopKMatch {
                    candidate_index: matched.candidate_index,
                    distance: matched.distance,
                })
                .collect()),
            ComputeResult::DistanceBatch(_) => Err(IndexError::InvalidComputeRequest(
                "unexpected distance batch result".into(),
            )),
        }
    }
}
