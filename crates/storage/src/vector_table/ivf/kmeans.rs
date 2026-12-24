//! Deterministic k-means training for static IVF.

use crate::vector::VectorMetric;
use crate::vector_table::VectorTableError;

use super::{IvfState, metric_distance};

fn transform(values: &[f32], metric: VectorMetric) -> Vec<f32> {
    if metric != VectorMetric::Cosine {
        return values.to_vec();
    }
    let norm = values.iter().map(|v| v * v).sum::<f32>().sqrt();
    if norm > 0.0 && norm.is_finite() {
        values.iter().map(|v| v / norm).collect()
    } else {
        values.to_vec()
    }
}

fn nearest_slice(values: &[f32], centroids: &[Vec<f32>], metric: VectorMetric) -> usize {
    let mut best = 0usize;
    let mut best_distance = f32::INFINITY;
    for (list, centroid) in centroids.iter().enumerate() {
        let distance = metric_distance(values, centroid, metric);
        if distance < best_distance {
            best_distance = distance;
            best = list;
        }
    }
    best
}

/// Train a static IVF index over `(vector_id, values)` pairs.
pub fn train_ivf(
    vectors: &[(u64, Vec<f32>)],
    dim: usize,
    metric: VectorMetric,
    requested_nlist: u32,
    requested_nprobe: u32,
) -> Result<IvfState, VectorTableError> {
    if dim == 0 {
        return Err(VectorTableError::SchemaMismatch(
            "vector dimension must be greater than zero".into(),
        ));
    }
    if vectors.is_empty() {
        return Err(VectorTableError::SchemaMismatch(
            "cannot train IVF without vectors".into(),
        ));
    }
    let n = vectors.len();
    let auto_nlist = ((n as f64).sqrt().ceil() as u32).clamp(1, 4096);
    let nlist = if requested_nlist == 0 {
        auto_nlist
    } else {
        requested_nlist
    }
    .min(n as u32)
    .max(1) as usize;
    let auto_nprobe = ((nlist as f64 / 8.0).ceil() as u32).clamp(1, nlist as u32);
    let nprobe = if requested_nprobe == 0 {
        auto_nprobe
    } else {
        requested_nprobe.clamp(1, nlist as u32)
    };
    let data: Vec<Vec<f32>> = vectors
        .iter()
        .map(|(_, values)| transform(values, metric))
        .collect();
    let mut centroids: Vec<Vec<f32>> = (0..nlist).map(|i| data[(i * n) / nlist].clone()).collect();
    let mut assignments = vec![usize::MAX; n];
    for iteration in 0..8 {
        let mut changed = false;
        let mut sums = vec![vec![0f32; dim]; nlist];
        let mut counts = vec![0usize; nlist];
        for (index, values) in data.iter().enumerate() {
            let list = nearest_slice(values, &centroids, metric);
            if assignments[index] != list {
                assignments[index] = list;
                changed = true;
            }
            counts[list] += 1;
            for (slot, value) in sums[list].iter_mut().zip(values) {
                *slot += *value;
            }
        }
        for list in 0..nlist {
            if counts[list] > 0 {
                let inv = 1.0 / counts[list] as f32;
                for value in &mut centroids[list] {
                    *value *= inv;
                }
                if metric == VectorMetric::Cosine {
                    let norm = centroids[list].iter().map(|v| v * v).sum::<f32>().sqrt();
                    if norm > 0.0 {
                        for value in &mut centroids[list] {
                            *value /= norm;
                        }
                    }
                }
            } else {
                let replacement = (iteration * nlist + list) % n;
                centroids[list] = data[replacement].clone();
            }
        }
        if !changed && iteration > 0 {
            break;
        }
    }
    let mut postings = vec![Vec::new(); nlist];
    for (index, values) in data.iter().enumerate() {
        let list = nearest_slice(values, &centroids, metric);
        postings[list].push(vectors[index].0);
    }
    let mut flat = Vec::with_capacity(nlist * dim);
    for centroid in &centroids {
        flat.extend_from_slice(centroid);
    }
    Ok(IvfState {
        nlist: nlist as u32,
        nprobe,
        trained_epoch: 0,
        indexed_vectors: n as u64,
        indexed_digest: 0,
        dim: dim as u32,
        centroids: flat,
        postings,
        dirty: false,
    })
}
