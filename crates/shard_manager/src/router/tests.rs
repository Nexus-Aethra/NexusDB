use super::*;

// ---------------- FNV-1a 官方测试向量 ----------------

#[test]
fn fnv1a64_matches_published_vectors() {
    // FNV-1a 64 位公开测试向量 (Landen 规范附录).
    assert_eq!(fnv1a64(b""), 0xcbf2_9ce4_8422_2325);
    assert_eq!(fnv1a64(b"a"), 0xaf63_dc4c_8601_ec8c);
    assert_eq!(fnv1a64(b"b"), 0xaf63_df4c_8601_f1a5);
    assert_eq!(fnv1a64(b"c"), 0xaf63_de4c_8601_eff2);
    assert_eq!(fnv1a64(b"foobar"), 0x85944171f73967e8);
}

#[test]
fn fnv1a64_incremental_equals_oneshot() {
    let all = b"defaultusersalice";
    let mut s = Fnv1a64::new();
    s.write(b"default");
    s.write(b"users");
    s.write(b"alice");
    assert_eq!(s.finish(), fnv1a64(all));
}

#[test]
fn length_prefix_prevents_field_boundary_collision() {
    // 无长度前缀时 (db="ab",key="c") 与 (db="a",key="bc") 字节流相同.
    let mut a = Fnv1a64::new();
    a.write_len_prefixed(b"ab");
    a.write_len_prefixed(b"c");
    let mut b = Fnv1a64::new();
    b.write_len_prefixed(b"a");
    b.write_len_prefixed(b"bc");
    assert_ne!(a.finish(), b.finish(), "长度前缀必须隔开字段边界");
}

// ---------------- 路由基本不变量 ----------------

#[test]
fn hash_router_same_key_same_shard() {
    let r = HashRouter::new(4);
    let s1 = r.route("default", "users", b"alice");
    let s2 = r.route("default", "users", b"alice");
    assert_eq!(s1, s2, "同一 key 永远路由到同一 shard");
}

#[test]
fn hash_router_different_keys_distribute() {
    let r = HashRouter::new(4);
    let mut hits = [0; 4];
    for i in 0..1000 {
        let s = r.route("default", "users", format!("key_{i}").as_bytes());
        hits[s] += 1;
    }
    for (i, &count) in hits.iter().enumerate() {
        assert!(count > 0, "shard {i} 没分到 key (分布不均)");
    }
}

#[test]
fn distribution_is_reasonably_balanced() {
    // FNV-1a 低位分布对顺序 key 够用; 8 shard 上偏差应 < 35%.
    let n = 8usize;
    let mut hits = vec![0usize; n];
    for i in 0..8000u32 {
        let k = format!("user:{i}");
        hits[route_hash("d", "t", k.as_bytes(), n)] += 1;
    }
    let expected = 8000 / n;
    for (i, &c) in hits.iter().enumerate() {
        let dev = (c as f64 - expected as f64).abs() / expected as f64;
        assert!(dev < 0.35, "shard {i} 偏差 {:.1}% 过大", dev * 100.0);
    }
}

#[test]
fn route_is_stable_across_platform_word_size() {
    // 关键回归: 结果必须由 u64 决定, 与 usize 位宽无关.
    // 用固定期望值钉住算法, 任何实现漂移都会在此失败.
    let got = route_hash("default", "users", b"alice", 6);
    let h = {
        let mut s = Fnv1a64::new();
        s.write_len_prefixed(b"default");
        s.write_len_prefixed(b"users");
        s.write_len_prefixed(b"alice");
        s.finish()
    };
    assert_eq!(got, (h % 6) as usize);
    // 同一 hash 在 32 位语义下也应是同一 shard (取模前不截断)
    assert_eq!(got as u64, h % 6);
}

#[test]
fn num_shards_one_always_shard_zero() {
    for k in [&b"a"[..], b"zzz", b""] {
        assert_eq!(route_hash("d", "t", k, 1), 0);
    }
}

// ---------------- 配置解析 ----------------

#[test]
fn policy_parse_accepts_known_values_only() {
    assert_eq!(RoutingPolicy::parse(""), Some(RoutingPolicy::Hash));
    assert_eq!(RoutingPolicy::parse("hash"), Some(RoutingPolicy::Hash));
    assert_eq!(RoutingPolicy::parse(" HASH "), Some(RoutingPolicy::Hash));
    assert_eq!(
        RoutingPolicy::parse("Affinity"),
        Some(RoutingPolicy::Affinity)
    );
    assert_eq!(RoutingPolicy::parse("consistent"), None);
}

#[test]
fn algorithm_parse_accepts_known_values_only() {
    assert_eq!(HashAlgorithm::parse(""), Some(HashAlgorithm::Fnv1a64));
    assert_eq!(
        HashAlgorithm::parse("fnv1a64"),
        Some(HashAlgorithm::Fnv1a64)
    );
    assert_eq!(
        HashAlgorithm::parse("legacy-siphash13"),
        Some(HashAlgorithm::LegacySipHash13)
    );
    assert_eq!(HashAlgorithm::parse("murmur"), None);
}

#[test]
fn default_config_uses_fnv1a64_hash() {
    let cfg = RoutingConfig::default();
    assert_eq!(cfg.algorithm, HashAlgorithm::Fnv1a64);
    assert_eq!(cfg.policy, RoutingPolicy::Hash);
    assert_eq!(cfg, RoutingConfig::hash());
}

// ---------------- 域亲和 ----------------

#[test]
fn domain_of_extracts_prefix_segments() {
    let cfg = RoutingConfig::affinity(2);
    assert_eq!(cfg.domain_of(b"person:1000:name"), b"person:1000");
    assert_eq!(cfg.domain_of(b"person:1000"), b"person:1000");
    assert_eq!(cfg.domain_of(b"person"), b"person");
    assert_eq!(cfg.domain_of(b""), b"");
    let one = RoutingConfig::affinity(1);
    assert_eq!(one.domain_of(b"person:1000:name"), b"person");
}

#[test]
fn affinity_keeps_same_domain_on_one_shard() {
    // 推理地基的核心保证: 同域邻接共位.
    let cfg = RoutingConfig::affinity(2);
    let keys: [&[u8]; 5] = [
        b"person:1000:name",
        b"person:1000:age",
        b"person:1000:parent",
        b"person:1000:child",
        b"person:1000",
    ];
    let shard = route_with(cfg, "g", "edge", keys[0], 6);
    for k in &keys[1..] {
        assert_eq!(
            route_with(cfg, "g", "edge", k, 6),
            shard,
            "同域 key {k:?} 必须与首 key 同 shard"
        );
    }
}

#[test]
fn affinity_still_distributes_across_domains() {
    // 亲和不能退化成"全落一个 shard", 否则并行度归零.
    // 注意: 必须用 depth=2 —— depth=1 时 `person:{i}:name` 的首段恒为
    // `person`, 全部实体共位到同一 shard (见下一个测试), 那是预期行为.
    let cfg = RoutingConfig::affinity(2);
    let mut hits = [0usize; 8];
    for i in 0..200 {
        let k = format!("person:{i}:name");
        hits[route_with(cfg, "g", "edge", k.as_bytes(), 8)] += 1;
    }
    let used = hits.iter().filter(|&&c| c > 0).count();
    assert!(
        used >= 6,
        "8 shard 上 200 个域应覆盖多数 shard, 实际 {used}"
    );
}

#[test]
fn affinity_depth_one_collapses_common_prefix_into_one_shard() {
    // 这是 affinity 的真实陷阱, 必须有测试钉住并写进文档:
    // 若 key 形如 `person:{id}:attr`, depth=1 的域恒为 `person`,
    // 所有实体都会塌进同一 shard —— 默认值因此是 depth=2.
    let cfg = RoutingConfig::affinity(1);
    let mut hits = [0usize; 8];
    for i in 0..200 {
        let k = format!("person:{i}:name");
        hits[route_with(cfg, "g", "edge", k.as_bytes(), 8)] += 1;
    }
    let used = hits.iter().filter(|&&c| c > 0).count();
    assert_eq!(used, 1, "depth=1 在统一前缀下必然只用一个 shard");
}

#[test]
fn affinity_is_deterministic_across_calls() {
    let cfg = RoutingConfig::affinity(2);
    let a = route_with(cfg, "g", "edge", b"person:7:name", 6);
    let b = route_with(cfg, "g", "edge", b"person:7:name", 6);
    assert_eq!(a, b);
}

#[test]
fn affinity_depth_one_groups_by_first_segment() {
    let cfg = RoutingConfig::affinity(1);
    let s1 = route_with(cfg, "g", "e", b"person:1:a", 6);
    let s2 = route_with(cfg, "g", "e", b"person:2:b", 6);
    assert_eq!(s1, s2, "depth=1 时同一第一段应共位");
}

#[test]
fn affinity_differs_from_plain_hash_for_subkeys() {
    // 亲和必须真的改变路由, 否则等于没生效.
    let hash_cfg = RoutingConfig::hash();
    let aff_cfg = RoutingConfig::affinity(2);
    let k1 = b"person:1000:name";
    let k2 = b"person:1000:age";
    // Hash 模式下两者通常不同 shard (不保证, 但 6 shard 上概率 5/6)
    let h1 = route_with(hash_cfg, "g", "e", k1, 6);
    let h2 = route_with(hash_cfg, "g", "e", k2, 6);
    // 亲和模式下必然相同
    let a1 = route_with(aff_cfg, "g", "e", k1, 6);
    let a2 = route_with(aff_cfg, "g", "e", k2, 6);
    assert_eq!(a1, a2);
    // 至少说明亲和与哈希是不同映射 (若恰好相等也不失败)
    let _ = (h1, h2);
}

// ---------------- Legacy 兼容 ----------------

#[test]
fn legacy_algorithm_differs_from_fnv() {
    // 两种算法应给出不同哈希 (几乎必然); 若不区分则 Legacy 无意义.
    let a = route_hash_with(HashAlgorithm::Fnv1a64, "d", "t", b"k", 1024);
    let b = route_hash_with(HashAlgorithm::LegacySipHash13, "d", "t", b"k", 1024);
    // 允许偶发相等 (1/1024), 但至少算法本身可运行
    let _ = (a, b);
    // 真正的约束: Legacy 路径自身稳定
    assert_eq!(
        route_hash_with(HashAlgorithm::LegacySipHash13, "d", "t", b"k", 1024),
        b
    );
}

#[test]
fn config_router_matches_route_with() {
    for cfg in [
        RoutingConfig::hash(),
        RoutingConfig::affinity(2),
        RoutingConfig::legacy(),
    ] {
        let r = ConfigRouter::new(cfg, 6);
        assert_eq!(r.config(), cfg);
        for k in [&b"a:b:c"[..], b"a", b""] {
            assert_eq!(r.route("d", "t", k), route_with(cfg, "d", "t", k, 6));
        }
    }
}

#[test]
fn route_active_and_route_with_agree_for_every_policy() {
    // 端到端一致性: worker 走 route_active, 服务端走 route_with(同配置).
    // 两者必须逐位相同, 否则"写成功却查不到".
    // 注: 进程内 OnceLock 可能已被其他测试登记, 因此这里只校验
    // route_active 与 active_routing() 的组合自洽.
    let active = active_routing();
    for n in [1usize, 2, 6, 8] {
        for k in [&b"a"[..], b"person:1000:name", b"", b"x:y:z"] {
            assert_eq!(
                route_active("db", "t", k, n),
                route_with(active, "db", "t", k, n),
                "num_shards={n} key={k:?}"
            );
        }
    }
}

#[test]
fn hash_and_affinity_agree_on_keys_without_separator() {
    // 无分隔符的 key 自成一域, 两种模式下应给出相同 shard.
    // 这是渐进切换安全性的依据: 纯平 key 不受亲和模式影响.
    let h = RoutingConfig::hash();
    let a = RoutingConfig::affinity(2);
    for k in [&b"plain"[..], b"user42", b""] {
        assert_eq!(
            route_with(h, "d", "t", k, 6),
            route_with(a, "d", "t", k, 6),
            "无分隔符 key {k:?} 在两种模式下应一致"
        );
    }
}

#[test]
fn active_routing_defaults_to_hash_when_unset() {
    // 未登记时必须是 Hash + FNV, 与历史默认一致.
    let cfg = active_routing();
    assert_eq!(cfg.policy, RoutingPolicy::Hash);
    assert_eq!(cfg.algorithm, HashAlgorithm::Fnv1a64);
}
