//! Storage-independent distance and Top-K compute contracts.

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

        let value = match metric {
            VectorMetric::L2 => {
                let mut squared = 0.0_f32;
                for (&left, &right) in left.iter().zip(right) {
                    let delta = left - right;
                    squared += delta * delta;
                }
                squared.sqrt()
            }
            VectorMetric::InnerProduct => {
                let mut dot = 0.0_f32;
                for (&left, &right) in left.iter().zip(right) {
                    dot += left * right;
                }
                -dot
            }
            VectorMetric::Cosine => {
                let mut dot = 0.0_f32;
                let mut left_squared = 0.0_f32;
                let mut right_squared = 0.0_f32;
                for (&left, &right) in left.iter().zip(right) {
                    dot += left * right;
                    left_squared += left * left;
                    right_squared += right * right;
                }
                let denominator = left_squared.sqrt() * right_squared.sqrt();
                if denominator == 0.0 {
                    return Err(IndexError::ZeroNormCosine);
                }
                let similarity = (dot / denominator).clamp(-1.0, 1.0);
                1.0 - similarity
            }
        };
        if value.is_finite() {
            Ok(value)
        } else {
            Err(IndexError::NonFiniteDistance)
        }
    }
}
