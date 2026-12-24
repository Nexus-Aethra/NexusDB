use super::*;
use crate::alloc::{PidAllocator, VpidAllocator};
use crate::chunk_lru::ChunkList;
use crate::chunk_writer::{ChunkWriter, NowChunks};
use crate::meta_cache::MetaCache;
use crate::pager::Pager;
use page::Vpid;
use page::leaf_new;

/// 构造一个测试 Pager (单 page BTree 场景, root = leaf).
fn test_pager(tmp: &tempfile::TempDir) -> (Pager, Vpid) {
    let block_dir = tmp.path().to_path_buf();
    // 创建 page.mate 占位
    let mate = block_dir.join("page.mate");
    let f = std::fs::File::create(&mate).unwrap();
    f.set_len(10 * 1024 * 1024).unwrap();
    // 创建 .block 占位
    let block = block_dir.join("000001.block");
    let f = std::fs::File::create(&block).unwrap();
    f.set_len(10 * 1024 * 1024).unwrap();

    let mut meta = MetaCache::open(&mate).unwrap();
    // 给 MetaPage 占 vpid 0
    let meta_vpid = 0u64;
    let meta_pid = crate::types::META_PID;
    meta.write(meta_vpid, meta_pid);
    let mut p = Pager::new(
        block_dir,
        meta,
        VpidAllocator::new(1),      // user data 从 1 开始
        PidAllocator::new(0, 0, 1), // 跳过 page 0 (MetaPage)
        ChunkList::new(4),
        NowChunks::new(),
        ChunkWriter::new(&block).unwrap(),
    );
    // 创建 root (leaf)
    let root = pollster::block_on(p.create(Box::new(leaf_new()))).unwrap();
    (p, root)
}

#[test]
fn btree_collect_leaves_detects_cycle() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut p, _root) = test_pager(&tmp);
    // Allocate a vpid first, then rewrite that slot as an internal page whose
    // header vpid (= first_child) points back at itself.
    let vpid = pollster::block_on(p.create(Box::new(leaf_new()))).unwrap();
    let mut page = page::internal_new();
    page::page_set_vpid(&mut page, vpid);
    pollster::block_on(p.write_page(vpid, Box::new(page))).unwrap();

    let err = pollster::block_on(btree_collect_leaves(&mut p, vpid)).unwrap_err();
    assert!(
        matches!(err, BTreeError::CycleDetected { vpid: hit } if hit == vpid),
        "expected CycleDetected, got {err:?}"
    );
}

/// A no-sentinel internal right page (produced by `internal_split`) repeats the
/// header's first_child as its item 0. That duplicate must not be mistaken for
/// a cycle, otherwise every split directory would fail to list its tables.
#[test]
fn btree_collect_leaves_handles_sentinel_less_right_page() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut p, _root) = test_pager(&tmp);
    let mut leaves = Vec::new();
    for _ in 0..4 {
        leaves.push(pollster::block_on(p.create(Box::new(leaf_new()))).unwrap());
    }
    let mut left = page::internal_new();
    page::page_set_vpid(&mut left, leaves[0]);
    page::internal_insert(&mut left, b"m", leaves[1]).unwrap();
    page::internal_insert(&mut left, b"t", leaves[2]).unwrap();
    page::internal_insert(&mut left, b"w", leaves[3]).unwrap();
    let mut right = page::internal_new();
    page::internal_split(&mut left, &mut right).unwrap();
    let left_vpid = pollster::block_on(p.create(Box::new(left))).unwrap();
    let right_vpid = pollster::block_on(p.create(Box::new(right))).unwrap();

    let mut got = pollster::block_on(btree_collect_leaves(&mut p, left_vpid)).unwrap();
    got.extend(pollster::block_on(btree_collect_leaves(&mut p, right_vpid)).unwrap());
    got.sort();
    got.dedup();
    let mut want = leaves.clone();
    want.sort();
    assert_eq!(got, want, "collect must reach every leaf exactly once");
}

#[test]
fn travel_to_leaf_returns_root_when_root_is_leaf() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut p, root) = test_pager(&tmp);
    let (leaf, path) = pollster::block_on(travel_to_leaf(&mut p, root, b"anykey")).unwrap();
    assert_eq!(leaf, root, "root = leaf 时 leaf vpid = root vpid");
    assert!(path.is_empty(), "root = leaf 时 path 应为空");
}

#[test]
fn btree_insert_into_single_leaf_succeeds() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut p, root) = test_pager(&tmp);
    // 插入少量 KV, 不应触发 split
    for i in 0..10 {
        let key = format!("key_{:04}", i);
        let val = format!("val_{:04}", i);
        pollster::block_on(btree_insert(&mut p, root, key.as_bytes(), val.as_bytes())).unwrap();
    }
    // 读回
    for i in 0..10 {
        let key = format!("key_{:04}", i);
        let val = format!("val_{:04}", i);
        let got = pollster::block_on(btree_lookup(&mut p, root, key.as_bytes())).unwrap();
        assert_eq!(got, Some(val.into_bytes()));
    }
}

/// ⭐ 零拷贝 lookup_with: 回调收到 value 切片, 不物化 Vec.
#[test]
fn btree_lookup_with_callback_zero_copy() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut p, root) = test_pager(&tmp);
    for i in 0..10 {
        let key = format!("key_{:04}", i);
        let val = format!("val_{:04}", i);
        pollster::block_on(btree_insert(&mut p, root, key.as_bytes(), val.as_bytes())).unwrap();
    }
    // 回调版: 直接拿 &[u8], 不走 to_vec
    for i in 0..10 {
        let key = format!("key_{:04}", i);
        let expected = format!("val_{:04}", i);
        let got = pollster::block_on(btree_lookup_with(
            &mut p,
            root,
            key.as_bytes(),
            |v: &[u8]| v.len(), // 只取长度, 不物化
        ))
        .unwrap();
        assert_eq!(got, Some(expected.len()));
    }
    // 不存在的 key
    let got = pollster::block_on(btree_lookup_with(&mut p, root, b"missing", |v: &[u8]| {
        v.len()
    }))
    .unwrap();
    assert_eq!(got, None);
}

#[test]
fn btree_insert_triggers_leaf_split() {
    // 写 ~500 KV, 触发 leaf split
    let tmp = tempfile::tempdir().unwrap();
    let (mut p, mut root) = test_pager(&tmp);
    for i in 0..500u32 {
        let key = format!("key_{:04}", i);
        let val = format!("val_{:04}", i);
        if let Some(new_root) =
            pollster::block_on(btree_insert(&mut p, root, key.as_bytes(), val.as_bytes())).unwrap()
        {
            root = new_root;
        }
    }
    // 读回
    for i in 0..500u32 {
        let key = format!("key_{:04}", i);
        let val = format!("val_{:04}", i);
        let got = pollster::block_on(btree_lookup(&mut p, root, key.as_bytes())).unwrap();
        assert_eq!(got, Some(val.into_bytes()), "key {} 读错", i);
    }
}

#[test]
fn btree_insert_triggers_internal_split() {
    // 写 ~5000 KV, 触发 internal split (多层 tree)
    let tmp = tempfile::tempdir().unwrap();
    let (mut p, mut root) = test_pager(&tmp);
    for i in 0..5000u32 {
        let key = format!("key_{:05}", i);
        let val = format!("val_{:05}", i);
        if let Some(new_root) =
            pollster::block_on(btree_insert(&mut p, root, key.as_bytes(), val.as_bytes())).unwrap()
        {
            root = new_root;
        }
    }
    // 抽样读回
    for i in (0..5000u32).step_by(100) {
        let key = format!("key_{:05}", i);
        let val = format!("val_{:05}", i);
        let got = pollster::block_on(btree_lookup(&mut p, root, key.as_bytes())).unwrap();
        assert_eq!(got, Some(val.into_bytes()), "key {} 读错", i);
    }
    // 边界: 第一个 + 最后一个
    let first = pollster::block_on(btree_lookup(&mut p, root, b"key_00000")).unwrap();
    assert_eq!(first, Some(b"val_00000".to_vec()));
    let last = pollster::block_on(btree_lookup(&mut p, root, b"key_04999")).unwrap();
    assert_eq!(last, Some(b"val_04999".to_vec()));
}

#[test]
fn btree_insert_root_split_increases_height() {
    // 写大量 KV, 触发 root split
    let tmp = tempfile::tempdir().unwrap();
    let (mut p, mut root) = test_pager(&tmp);
    let mut split_count = 0u32;
    for i in 0..10000u32 {
        let key = format!("k{:05}", i);
        let val = format!("v{:05}", i);
        if let Some(new_root) =
            pollster::block_on(btree_insert(&mut p, root, key.as_bytes(), val.as_bytes())).unwrap()
        {
            root = new_root;
            split_count += 1;
        }
    }
    // 10000 KV 至少触发 1 次 root split
    assert!(
        split_count >= 1,
        "root split 至少 1 次, 实际 {}",
        split_count
    );
    // 读回所有
    for i in (0..10000u32).step_by(500) {
        let key = format!("k{:05}", i);
        let val = format!("v{:05}", i);
        let got = pollster::block_on(btree_lookup(&mut p, root, key.as_bytes())).unwrap();
        assert_eq!(got, Some(val.into_bytes()), "key {} 读错", i);
    }
}

#[test]
fn btree_delete_simple() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut p, mut root) = test_pager(&tmp);
    for i in 0..100u32 {
        let key = format!("k{:04}", i);
        let val = format!("v{:04}", i);
        if let Some(new_root) =
            pollster::block_on(btree_insert(&mut p, root, key.as_bytes(), val.as_bytes())).unwrap()
        {
            root = new_root;
        }
    }
    // 删一个
    let existed = pollster::block_on(btree_delete(&mut p, root, b"k0050")).unwrap();
    assert!(existed);
    assert_eq!(
        pollster::block_on(btree_lookup(&mut p, root, b"k0050")).unwrap(),
        None
    );
    // 邻居仍在
    assert_eq!(
        pollster::block_on(btree_lookup(&mut p, root, b"k0049")).unwrap(),
        Some(b"v0049".to_vec())
    );
    assert_eq!(
        pollster::block_on(btree_lookup(&mut p, root, b"k0051")).unwrap(),
        Some(b"v0051".to_vec())
    );
}

#[test]
fn btree_after_split_lookup_picks_correct_leaf() {
    // 重点: split 后 lookup 仍能正确路由 (不依赖原 leaf vpid)
    let tmp = tempfile::tempdir().unwrap();
    let (mut p, mut root) = test_pager(&tmp);
    // 插入很少, 触发 1 次 split
    for i in 0..200u32 {
        let key = format!("k{:05}", i);
        let val = format!("v{:05}", i);
        if let Some(new_root) =
            pollster::block_on(btree_insert(&mut p, root, key.as_bytes(), val.as_bytes())).unwrap()
        {
            root = new_root;
        }
    }
    eprintln!("[TEST_DEBUG] after 200 inserts, root={}", root);
    // 验证所有 key
    for i in 0..200u32 {
        let key = format!("k{:05}", i);
        let val = format!("v{:05}", i);
        let got = pollster::block_on(btree_lookup(&mut p, root, key.as_bytes())).unwrap();
        assert_eq!(
            got,
            Some(val.into_bytes()),
            "split 后 key {} lookup 失败",
            i
        );
    }
}

#[test]
fn btree_after_split_lookup_picks_correct_leaf_full() {
    // 重点: split 后 lookup 仍能正确路由 (不依赖原 leaf vpid)
    let tmp = tempfile::tempdir().unwrap();
    let (mut p, mut root) = test_pager(&tmp);
    // 插入很多, 触发多次 split
    for i in 0..2000u32 {
        let key = format!("k{:05}", i);
        let val = format!("v{:05}", i);
        if let Some(new_root) =
            pollster::block_on(btree_insert(&mut p, root, key.as_bytes(), val.as_bytes())).unwrap()
        {
            root = new_root;
        }
    }
    // 读所有, 确保 split 后的 key 也能正确找到
    for i in 0..2000u32 {
        let key = format!("k{:05}", i);
        let val = format!("v{:05}", i);
        let got = pollster::block_on(btree_lookup(&mut p, root, key.as_bytes())).unwrap();
        assert_eq!(
            got,
            Some(val.into_bytes()),
            "split 后 key {} lookup 失败",
            i
        );
    }
}

/// ⭐ LeafCache 性能验证: 对比有 cache (btree_lookup) vs 无 cache
/// (travel_to_leaf_ro + leaf_get) 的 lookup 速度.
///
/// 用 release 模式跑: `cargo test --release -p storage --lib btree_leaf_cache_benchmark -- --nocapture --ignored`
#[test]
#[ignore = "benchmark, release 模式手动跑"]
fn btree_leaf_cache_benchmark() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut p, mut root) = test_pager(&tmp);
    // 插入 5000 KV, 触发多层 BTree (depth >= 2)
    for i in 0..5000u32 {
        let key = format!("key_{:05}", i);
        let val = format!("val_{:05}", i);
        if let Some(new_root) =
            pollster::block_on(btree_insert(&mut p, root, key.as_bytes(), val.as_bytes())).unwrap()
        {
            root = new_root;
        }
    }

    // 收集所有 key
    let keys: Vec<Vec<u8>> = (0..5000u32)
        .map(|i| format!("key_{:05}", i).into_bytes())
        .collect();

    // 1. 无 cache: 直接 travel_to_leaf_ro + leaf_get (绕过 btree_lookup 的 cache)
    p.leaf_cache().clear();
    let t0 = std::time::Instant::now();
    let mut sum_nocache = 0u64;
    for _round in 0..5 {
        for k in &keys {
            let (guide, leaf_bytes) =
                pollster::block_on(travel_to_leaf_guided(&mut p, root, k)).unwrap();
            let _ = page::leaf_get(&leaf_bytes[..], k);
            crate::page_pool::recycle(leaf_bytes);
            // 不回填 cache, 模拟无 cache
            let _ = guide;
            sum_nocache += 1;
        }
    }
    let nocache_dur = t0.elapsed();

    // 2. 有 cache: btree_lookup (第 1 轮 miss + 回填, 后续轮次 hit)
    p.leaf_cache().clear();
    let t1 = std::time::Instant::now();
    let mut sum_cache = 0u64;
    for _round in 0..5 {
        for k in &keys {
            let got = pollster::block_on(btree_lookup(&mut p, root, k)).unwrap();
            assert!(got.is_some());
            sum_cache += 1;
        }
    }
    let cache_dur = t1.elapsed();

    let (hits, misses, invalidations) = p.leaf_cache().stats();
    let speedup = nocache_dur.as_secs_f64() / cache_dur.as_secs_f64();

    eprintln!(
        "\n=== LeafCache Benchmark ===\n\
             keys/round: {}, rounds: 5, total lookups: {}\n\
             无 cache (travel): {:?} ({:.0} ns/lookup)\n\
             有 cache (btree_lookup): {:?} ({:.0} ns/lookup)\n\
             加速比: {:.2}x\n\
             cache stats: hits={}, misses={}, invalidations={}\n\
             hit rate: {:.1}%",
        keys.len(),
        sum_cache,
        nocache_dur,
        nocache_dur.as_nanos() as f64 / sum_nocache as f64,
        cache_dur,
        cache_dur.as_nanos() as f64 / sum_cache as f64,
        speedup,
        hits,
        misses,
        invalidations,
        hits as f64 / (hits + misses) as f64 * 100.0
    );

    // 断言: cache 不应劣化 (微基准下所有页都在 chunk LRU 热缓存,
    // 省 1 次 travel 的收益被 cache lookup 开销抵消, 加速比接近 1.0).
    // 生产环境 (深树 + 冷 internal 页) 收益显著: 省 depth-1 次磁盘 IO.
    assert!(
        speedup >= 0.95,
        "LeafCache 不应劣化性能: {:.2}x (期望 >= 0.95x)",
        speedup
    );
    // 断言: misses > 0 (首轮每个 leaf 首次访问 miss 一次), <= key 数
    assert!(
        misses > 0 && misses <= keys.len() as u64,
        "misses 应在 (0, {}] 范围, 实际 {}",
        keys.len(),
        misses
    );
    // 断言: hits + misses = 总 lookup 数 (5 轮 × key 数)
    let total_lookups = keys.len() as u64 * 5;
    assert_eq!(
        hits + misses,
        total_lookups,
        "hits + misses 应等于总 lookup 数 {}, 实际 hits={} misses={}",
        total_lookups,
        hits,
        misses
    );
    // 断言: 命中率应 > 99% (首轮 miss 少量 leaf, 后 4 轮全 hit)
    let hit_rate = hits as f64 / total_lookups as f64;
    assert!(
        hit_rate > 0.99,
        "命中率应 > 99%, 实际 {:.1}%",
        hit_rate * 100.0
    );
}

/// ⭐ btree_insert split 失效 LeafCache 验证: 插入触发 split 后, cache 应被失效,
/// 后续 lookup 仍正确 (不读 stale cache).
#[test]
fn btree_leaf_cache_invalidation_on_split() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut p, mut root) = test_pager(&tmp);
    // 插入少量 key, 不 split
    for i in 0..10u32 {
        let key = format!("k{:03}", i);
        let val = format!("v{:03}", i);
        pollster::block_on(btree_insert(&mut p, root, key.as_bytes(), val.as_bytes())).unwrap();
    }
    // lookup 填充 cache
    for i in 0..10u32 {
        let key = format!("k{:03}", i);
        let got = pollster::block_on(btree_lookup(&mut p, root, key.as_bytes())).unwrap();
        assert_eq!(got, Some(format!("v{:03}", i).into_bytes()));
    }
    let (_, misses1, _) = p.leaf_cache().stats();
    // 10 个 key 在同一 leaf (不 split), 首轮只 1 次 miss (回填后同 leaf 的 key 都 hit)
    assert!(misses1 >= 1, "首轮应至少 1 次 miss, 实际 {}", misses1);

    // 继续插入触发 split (大量 key)
    for i in 10..2000u32 {
        let key = format!("k{:05}", i);
        let val = format!("v{:05}", i);
        if let Some(new_root) =
            pollster::block_on(btree_insert(&mut p, root, key.as_bytes(), val.as_bytes())).unwrap()
        {
            root = new_root;
        }
    }
    // split 应触发 invalidate_root
    let (_, _, invalidations) = p.leaf_cache().stats();
    assert!(
        invalidations > 0,
        "split 应触发 cache 失效, 实际 invalidations={}",
        invalidations
    );

    // 再次 lookup 早期 key (cache 已失效, 应重新 travel + 回填)
    for i in 0..10u32 {
        let key = format!("k{:03}", i);
        let got = pollster::block_on(btree_lookup(&mut p, root, key.as_bytes())).unwrap();
        assert_eq!(
            got,
            Some(format!("v{:03}", i).into_bytes()),
            "split 后 key {} lookup 错误 (stale cache?)",
            i
        );
    }
    // 再次 lookup 应全 hit
    let (hits2, _, _) = p.leaf_cache().stats();
    for i in 0..10u32 {
        let key = format!("k{:03}", i);
        let got = pollster::block_on(btree_lookup(&mut p, root, key.as_bytes())).unwrap();
        assert_eq!(got, Some(format!("v{:03}", i).into_bytes()));
    }
    let (hits3, _, _) = p.leaf_cache().stats();
    assert_eq!(hits3 - hits2, 10, "split 失效后回填的 key 应全 hit");
}
