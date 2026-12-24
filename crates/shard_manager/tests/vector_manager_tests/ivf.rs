use super::*;
use storage::vector_table::VectorIndexType;

async fn open_ivf_engine_at(root: &std::path::Path) -> StorageEngine {
    let mut engine = StorageEngine::open(OpenOptions {
        block_root: root.to_path_buf(),
        block_dir: Some(root.to_path_buf()),
        create_if_missing: true,
        ..Default::default()
    })
    .await
    .unwrap();
    engine.create_db("default").await.unwrap();
    engine
        .create_vector_table("default", "vectors", VectorIndexType::Ivf)
        .await
        .unwrap();
    engine
}

fn sample(index: usize) -> Vec<f32> {
    let cluster = index % 4;
    let jitter = (index / 4) as f32 * 0.01;
    match cluster {
        0 => vec![10.0 + jitter, 0.0],
        1 => vec![0.0, 10.0 + jitter],
        2 => vec![-10.0 - jitter, 0.0],
        _ => vec![0.0, -10.0 - jitter],
    }
}

#[test]
fn ivf_nprobe_equals_nlist_matches_flat_exact_results() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = open_ivf_engine_at(tmp.path()).await;
        let mut indices = VectorIndexManager::new(tmp.path().to_path_buf(), WalMode::Off);
        let mut stored = Vec::new();
        for i in 0..16 {
            let values = sample(i);
            let key = format!("k{i}").into_bytes();
            indices
                .put(
                    &mut engine,
                    "default",
                    "vectors",
                    "docs",
                    &key,
                    &payload(&values),
                )
                .unwrap();
            stored.push((key, values));
        }
        let summary = indices
            .train_ivf(&mut engine, "default", "vectors", 4, 4)
            .unwrap();
        assert_eq!(summary.nlist, 4);
        assert_eq!(summary.nprobe, 4);

        let query = vec![9.0, 1.0];
        let request = IndexSearchRequest::new("docs".into(), query.clone(), VectorMetric::L2, 3);
        let hits = indices
            .search(&mut engine, "default", "vectors", &request)
            .unwrap();
        let mut expected: Vec<(f32, Vec<u8>)> = stored
            .iter()
            .map(|(key, values)| {
                let distance: f32 = query
                    .iter()
                    .zip(values)
                    .map(|(a, b)| (a - b) * (a - b))
                    .sum();
                (distance, key.clone())
            })
            .collect();
        expected.sort_by(|left, right| {
            left.0
                .partial_cmp(&right.0)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| left.1.cmp(&right.1))
        });
        let expected_keys: Vec<Vec<u8>> = expected.into_iter().take(3).map(|(_, k)| k).collect();
        assert_eq!(keys(&hits), expected_keys);
        let metadata = indices.metadata("default", "vectors", "docs").unwrap();
        assert_eq!(metadata.algorithm, "ivf");
        engine.close().await.unwrap();
    });
}

#[test]
fn ivf_nprobe_one_finds_exact_query_cluster() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = open_ivf_engine_at(tmp.path()).await;
        let mut indices = VectorIndexManager::new(tmp.path().to_path_buf(), WalMode::Off);
        for i in 0..16 {
            let values = sample(i);
            indices
                .put(
                    &mut engine,
                    "default",
                    "vectors",
                    "docs",
                    format!("k{i}").as_bytes(),
                    &payload(&values),
                )
                .unwrap();
        }
        indices
            .train_ivf(&mut engine, "default", "vectors", 4, 1)
            .unwrap();
        let query = sample(0);
        let request = IndexSearchRequest::new("docs".into(), query, VectorMetric::L2, 1);
        let hits = indices
            .search(&mut engine, "default", "vectors", &request)
            .unwrap();
        assert_eq!(keys(&hits), vec![b"k0".to_vec()]);
        engine.close().await.unwrap();
    });
}

#[test]
fn ivf_untrained_table_falls_back_to_flat() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = open_ivf_engine_at(tmp.path()).await;
        let mut indices = VectorIndexManager::new(tmp.path().to_path_buf(), WalMode::Off);
        for i in 0..8 {
            let values = sample(i);
            indices
                .put(
                    &mut engine,
                    "default",
                    "vectors",
                    "docs",
                    format!("k{i}").as_bytes(),
                    &payload(&values),
                )
                .unwrap();
        }
        let request = IndexSearchRequest::new("docs".into(), sample(0), VectorMetric::L2, 2);
        let hits = indices
            .search(&mut engine, "default", "vectors", &request)
            .unwrap();
        assert_eq!(keys(&hits), vec![b"k0".to_vec(), b"k4".to_vec()]);
        engine.close().await.unwrap();
    });
}
