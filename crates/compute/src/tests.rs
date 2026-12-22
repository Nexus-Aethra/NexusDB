use super::*;
use crate::{ComputeBudget, VectorBatchView};

const UNLIMITED: ComputeBudget = ComputeBudget {
    max_batch: usize::MAX,
    max_host_bytes: usize::MAX,
};

fn view(data: &[f32], dim: usize, count: usize) -> VectorBatchView<'_> {
    VectorBatchView::new(data, dim, count)
}

#[test]
fn cpu_capabilities_cover_the_reference_contract() {
    let capabilities = CpuCompute.capabilities();
    assert_eq!(capabilities.dtype, ComputeDtype::F32);
    assert_eq!(
        capabilities.metrics,
        &[
            DistanceMetric::L2,
            DistanceMetric::InnerProduct,
            DistanceMetric::Cosine,
        ][..]
    );
    assert_eq!(
        capabilities.ops,
        &[ComputeOp::DistanceBatch, ComputeOp::TopK][..]
    );
}

#[test]
fn l2_matches_known_euclidean_distance() {
    let queries = [1.0_f32, 2.0];
    let candidates = [4.0_f32, 6.0];
    let request = ComputeRequest {
        op: ComputeOp::DistanceBatch,
        queries: view(&queries, 2, 1),
        candidates: view(&candidates, 2, 1),
        metric: DistanceMetric::L2,
        k: 0,
        budget: UNLIMITED,
    };

    assert_eq!(
        CpuCompute.compute(&request),
        Ok(ComputeResult::DistanceBatch(vec![5.0]))
    );
}

#[test]
fn inner_product_returns_negative_dot_product() {
    let queries = [1.0_f32, 2.0];
    let candidates = [3.0_f32, 4.0];
    let request = ComputeRequest {
        op: ComputeOp::DistanceBatch,
        queries: view(&queries, 2, 1),
        candidates: view(&candidates, 2, 1),
        metric: DistanceMetric::InnerProduct,
        k: 0,
        budget: UNLIMITED,
    };

    assert_eq!(
        CpuCompute.compute(&request),
        Ok(ComputeResult::DistanceBatch(vec![-11.0]))
    );
}

#[test]
fn cosine_matches_known_cosine_distances() {
    let queries = [1.0_f32, 0.0];
    let candidates = [0.0_f32, 1.0, -1.0, 0.0];
    let request = ComputeRequest {
        op: ComputeOp::DistanceBatch,
        queries: view(&queries, 2, 1),
        candidates: view(&candidates, 2, 2),
        metric: DistanceMetric::Cosine,
        k: 0,
        budget: UNLIMITED,
    };

    assert_eq!(
        CpuCompute.compute(&request),
        Ok(ComputeResult::DistanceBatch(vec![1.0, 2.0]))
    );
}

#[test]
fn top_k_sorts_by_distance_then_candidate_index() {
    let queries = [0.0_f32, 0.0];
    let candidates = [1.0_f32, 0.0, -1.0, 0.0, 0.0, 0.0, 2.0, 0.0];
    let request = ComputeRequest {
        op: ComputeOp::TopK,
        queries: view(&queries, 2, 1),
        candidates: view(&candidates, 2, 4),
        metric: DistanceMetric::L2,
        k: 3,
        budget: UNLIMITED,
    };

    assert_eq!(
        CpuCompute.compute(&request),
        Ok(ComputeResult::TopK(vec![
            TopKMatch {
                query_index: 0,
                candidate_index: 2,
                distance: 0.0,
            },
            TopKMatch {
                query_index: 0,
                candidate_index: 0,
                distance: 1.0,
            },
            TopKMatch {
                query_index: 0,
                candidate_index: 1,
                distance: 1.0,
            },
        ]))
    );
}

#[test]
fn empty_candidates_return_empty_results() {
    let queries = [1.0_f32, 2.0];
    let candidates = [];
    for op in [ComputeOp::DistanceBatch, ComputeOp::TopK] {
        let request = ComputeRequest {
            op,
            queries: view(&queries, 2, 1),
            candidates: view(&candidates, 2, 0),
            metric: DistanceMetric::L2,
            k: 4,
            budget: UNLIMITED,
        };
        let expected = match op {
            ComputeOp::DistanceBatch => ComputeResult::DistanceBatch(Vec::new()),
            ComputeOp::TopK => ComputeResult::TopK(Vec::new()),
        };
        assert_eq!(CpuCompute.compute(&request), Ok(expected));
    }
}

#[test]
fn budget_rejects_excess_batch_and_host_bytes() {
    let queries = [1.0_f32, 2.0];
    let candidates = [3.0_f32, 4.0, 5.0, 6.0];
    let mut request = ComputeRequest {
        op: ComputeOp::DistanceBatch,
        queries: view(&queries, 2, 1),
        candidates: view(&candidates, 2, 2),
        metric: DistanceMetric::L2,
        k: 0,
        budget: ComputeBudget {
            max_batch: 1,
            max_host_bytes: UNLIMITED.max_host_bytes,
        },
    };
    assert_eq!(
        CpuCompute.compute(&request),
        Err(ComputeError::BatchLimitExceeded { count: 2, limit: 1 })
    );

    request.budget = ComputeBudget {
        max_batch: UNLIMITED.max_batch,
        max_host_bytes: 31,
    };
    assert_eq!(
        CpuCompute.compute(&request),
        Err(ComputeError::HostBudgetExceeded {
            required: 32,
            limit: 31,
        })
    );

    request.budget.max_host_bytes = 32;
    assert!(CpuCompute.compute(&request).is_ok());
}
