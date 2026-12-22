use crate::{
    ComputeCapabilities, ComputeDtype, ComputeError, ComputeOp, ComputeRequest, ComputeResult,
    DistanceMetric, TopKMatch, VectorCompute,
};

/// CPU 标量参考后端声明的能力.
pub const CPU_CAPABILITIES: ComputeCapabilities = ComputeCapabilities {
    dtype: ComputeDtype::F32,
    metrics: &[
        DistanceMetric::L2,
        DistanceMetric::InnerProduct,
        DistanceMetric::Cosine,
    ],
    ops: &[ComputeOp::DistanceBatch, ComputeOp::TopK],
    max_dim: usize::MAX,
    max_batch: usize::MAX,
};

/// 纯标量 CPU 参考后端.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CpuCompute;

impl CpuCompute {
    pub const fn new() -> Self {
        Self
    }
}

impl VectorCompute for CpuCompute {
    fn capabilities(&self) -> ComputeCapabilities {
        CPU_CAPABILITIES
    }

    fn compute(&self, req: &ComputeRequest<'_>) -> Result<ComputeResult, ComputeError> {
        validate_request(req)?;
        ensure_finite(req.queries.data)?;
        ensure_finite(req.candidates.data)?;

        match req.op {
            ComputeOp::DistanceBatch => Ok(ComputeResult::DistanceBatch(distance_batch(req)?)),
            ComputeOp::TopK => Ok(ComputeResult::TopK(top_k(req)?)),
        }
    }
}

fn validate_request(req: &ComputeRequest<'_>) -> Result<(), ComputeError> {
    if req.queries.dim != req.candidates.dim {
        return Err(ComputeError::DimensionMismatch {
            query_dim: req.queries.dim,
            candidate_dim: req.candidates.dim,
        });
    }
    if req.queries.dim == 0 {
        return Err(ComputeError::InvalidDimension);
    }
    validate_batch_view(&req.queries)?;
    validate_batch_view(&req.candidates)?;

    let batch_limit = req.budget.max_batch;
    for count in [req.queries.count, req.candidates.count] {
        if count > batch_limit {
            return Err(ComputeError::BatchLimitExceeded {
                count,
                limit: batch_limit,
            });
        }
    }

    let required = required_host_bytes(req).ok_or(ComputeError::HostBudgetExceeded {
        required: usize::MAX,
        limit: req.budget.max_host_bytes,
    })?;
    if required > req.budget.max_host_bytes {
        return Err(ComputeError::HostBudgetExceeded {
            required,
            limit: req.budget.max_host_bytes,
        });
    }
    Ok(())
}

fn validate_batch_view(view: &crate::VectorBatchView<'_>) -> Result<(), ComputeError> {
    let expected = view
        .dim
        .checked_mul(view.count)
        .ok_or(ComputeError::BatchSizeOverflow)?;
    if view.data.len() != expected {
        return Err(ComputeError::InvalidBatchLength {
            expected,
            actual: view.data.len(),
        });
    }
    Ok(())
}

fn required_host_bytes(req: &ComputeRequest<'_>) -> Option<usize> {
    let input = req
        .queries
        .data
        .len()
        .checked_mul(std::mem::size_of::<f32>())?
        .checked_add(
            req.candidates
                .data
                .len()
                .checked_mul(std::mem::size_of::<f32>())?,
        )?;
    let output = match req.op {
        ComputeOp::DistanceBatch => req
            .queries
            .count
            .checked_mul(req.candidates.count)?
            .checked_mul(std::mem::size_of::<f32>())?,
        ComputeOp::TopK => req
            .queries
            .count
            .checked_mul(req.k.min(req.candidates.count))?
            .checked_mul(std::mem::size_of::<TopKMatch>())?,
    };
    input.checked_add(output)
}

fn ensure_finite(data: &[f32]) -> Result<(), ComputeError> {
    if data.iter().any(|value| !value.is_finite()) {
        Err(ComputeError::NonFiniteInput)
    } else {
        Ok(())
    }
}

fn distance_batch(req: &ComputeRequest<'_>) -> Result<Vec<f32>, ComputeError> {
    let mut distances = Vec::with_capacity(req.queries.count * req.candidates.count);
    for query_index in 0..req.queries.count {
        let query = vector_at(&req.queries, query_index);
        for candidate_index in 0..req.candidates.count {
            let candidate = vector_at(&req.candidates, candidate_index);
            distances.push(distance(query, candidate, req.metric)?);
        }
    }
    Ok(distances)
}

fn top_k(req: &ComputeRequest<'_>) -> Result<Vec<TopKMatch>, ComputeError> {
    let limit = req.k.min(req.candidates.count);
    if req.queries.count == 0 || limit == 0 {
        return Ok(Vec::new());
    }

    let total = req.queries.count * limit;
    let mut matches = vec![
        TopKMatch {
            query_index: 0,
            candidate_index: 0,
            distance: 0.0,
        };
        total
    ];

    for query_index in 0..req.queries.count {
        let query = vector_at(&req.queries, query_index);
        let start = query_index * limit;
        let mut len = 0;

        for candidate_index in 0..req.candidates.count {
            let candidate = vector_at(&req.candidates, candidate_index);
            let next = TopKMatch {
                query_index,
                candidate_index,
                distance: distance(query, candidate, req.metric)?,
            };
            let current = &matches[start..start + len];
            let insert_at = current.partition_point(|existing| {
                compare_matches(existing, &next) == std::cmp::Ordering::Less
            });

            if len < limit {
                for index in (insert_at..len).rev() {
                    matches[start + index + 1] = matches[start + index];
                }
                matches[start + insert_at] = next;
                len += 1;
            } else if insert_at < len {
                for index in insert_at..len - 1 {
                    matches[start + index] = matches[start + index + 1];
                }
                matches[start + insert_at] = next;
            }
        }
        debug_assert_eq!(len, limit);
    }

    Ok(matches)
}

fn vector_at<'a>(view: &'a crate::VectorBatchView<'a>, index: usize) -> &'a [f32] {
    let start = index * view.dim;
    &view.data[start..start + view.dim]
}

fn distance(query: &[f32], candidate: &[f32], metric: DistanceMetric) -> Result<f32, ComputeError> {
    let value = match metric {
        DistanceMetric::L2 => {
            let mut squared = 0.0_f32;
            for (&query_value, &candidate_value) in query.iter().zip(candidate) {
                let delta = query_value - candidate_value;
                squared += delta * delta;
            }
            squared.sqrt()
        }
        DistanceMetric::InnerProduct => {
            let mut dot = 0.0_f32;
            for (&query_value, &candidate_value) in query.iter().zip(candidate) {
                dot += query_value * candidate_value;
            }
            -dot
        }
        DistanceMetric::Cosine => {
            let mut dot = 0.0_f32;
            let mut query_squared = 0.0_f32;
            let mut candidate_squared = 0.0_f32;
            for (&query_value, &candidate_value) in query.iter().zip(candidate) {
                dot += query_value * candidate_value;
                query_squared += query_value * query_value;
                candidate_squared += candidate_value * candidate_value;
            }
            let denominator = query_squared.sqrt() * candidate_squared.sqrt();
            if denominator == 0.0 {
                return Err(ComputeError::ZeroNormCosine);
            }
            let similarity = (dot / denominator).clamp(-1.0, 1.0);
            1.0 - similarity
        }
    };

    if value.is_finite() {
        Ok(value)
    } else {
        Err(ComputeError::NonFiniteDistance)
    }
}

fn compare_matches(left: &TopKMatch, right: &TopKMatch) -> std::cmp::Ordering {
    left.distance
        .partial_cmp(&right.distance)
        .unwrap_or(std::cmp::Ordering::Equal)
        .then_with(|| left.candidate_index.cmp(&right.candidate_index))
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
