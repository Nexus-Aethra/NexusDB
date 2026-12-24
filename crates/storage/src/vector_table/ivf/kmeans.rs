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
                for (value, sum) in centroids[list].iter_mut().zip(&sums[list]) {
                    *value = *sum * inv;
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A list centroid must be the mean of its members. Regression test for an
    /// update that scaled the previous centroid by `1/count` and never read the
    /// accumulated sums, collapsing every centroid towards the origin.
    #[test]
    fn centroid_update_matches_cluster_mean() {
        let cluster_a = [
            [10.0f32, 0.0],
            [10.1, 0.0],
            [9.9, 0.0],
            [10.0, 0.1],
            [10.0, -0.1],
            [10.05, 0.05],
        ];
        let cluster_b = [[0.0f32, 10.0], [0.1, 10.0]];
        // Initial centroids are data[0] and data[4]: keep one point of each
        // cluster at those positions, neither of them the cluster mean.
        let order = [0usize, 1, 2, 3, 6, 4, 5, 7];
        let mut vectors = Vec::new();
        for slot in order {
            let point = if slot < 6 {
                cluster_a[slot]
            } else {
                cluster_b[slot - 6]
            };
            vectors.push((slot as u64, point.to_vec()));
        }
        let state = train_ivf(&vectors, 2, VectorMetric::L2, 2, 1).expect("train ivf");
        let flat = &state.centroids;
        assert_eq!(flat.len(), 4);
        let first = (flat[0], flat[1]);
        let second = (flat[2], flat[3]);
        let (a, b) = if first.0 > second.0 {
            (first, second)
        } else {
            (second, first)
        };
        assert!(
            (a.0 - 10.008_333).abs() < 1e-3,
            "cluster A centroid = {a:?}"
        );
        assert!((a.1 - 0.008_333).abs() < 1e-3, "cluster A centroid = {a:?}");
        assert!((b.0 - 0.05).abs() < 1e-3, "cluster B centroid = {b:?}");
        assert!((b.1 - 10.0).abs() < 1e-3, "cluster B centroid = {b:?}");
        assert_eq!(
            state.postings.iter().map(Vec::len).sum::<usize>(),
            vectors.len()
        );
    }
}
