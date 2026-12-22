use super::*;
use crate::router::RoutingConfig;

fn tmpdir(tag: &str) -> std::path::PathBuf {
    let p = std::env::temp_dir().join(format!(
        "nx-route-guard-{}-{}-{}",
        tag,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let _ = std::fs::remove_dir_all(&p);
    p
}

#[test]
fn first_start_writes_marker_then_accepts_same_identity() {
    let dir = tmpdir("same");
    let id = RouteIdentity::new(RoutingConfig::affinity(2), 6);
    guard_route_identity(&dir, id, true).expect("首次应写入标记");
    guard_route_identity(&dir, id, true).expect("相同配置应放行");
    let text = std::fs::read_to_string(dir.join(ROUTE_MODE_FILE)).unwrap();
    assert!(text.contains("policy=affinity"));
    assert!(text.contains("num_shards=6"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn policy_change_is_rejected() {
    let dir = tmpdir("policy");
    guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 6), true).unwrap();
    let err = guard_route_identity(
        &dir,
        RouteIdentity::new(RoutingConfig::affinity(2), 6),
        true,
    )
    .expect_err("切换模式必须被拒绝");
    match err {
        RouteGuardError::Mismatch { existing, current } => {
            assert!(existing.contains("policy=hash"));
            assert!(current.contains("policy=affinity"));
        }
        other => panic!("期望 Mismatch, 实际 {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn shard_count_change_is_rejected() {
    let dir = tmpdir("shards");
    let id = RouteIdentity::new(RoutingConfig::hash(), 6);
    guard_route_identity(&dir, id, true).unwrap();
    let err = guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 8), true)
        .expect_err("改 shard 数必须被拒绝");
    assert!(matches!(err, RouteGuardError::Mismatch { .. }));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn domain_depth_change_is_rejected() {
    let dir = tmpdir("depth");
    guard_route_identity(
        &dir,
        RouteIdentity::new(RoutingConfig::affinity(2), 6),
        true,
    )
    .unwrap();
    let err = guard_route_identity(
        &dir,
        RouteIdentity::new(RoutingConfig::affinity(1), 6),
        true,
    )
    .expect_err("改域深度必须被拒绝");
    assert!(matches!(err, RouteGuardError::Mismatch { .. }));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn hash_algorithm_change_is_rejected() {
    // 算法变更会让所有既有行不可达 —— 必须被挡住, 与改 shard 数同级.
    let dir = tmpdir("algo");
    guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::legacy(), 6), true).unwrap();
    let err = guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 6), true)
        .expect_err("切换哈希算法必须被拒绝");
    match err {
        RouteGuardError::Mismatch { existing, current } => {
            assert!(existing.contains("hash=legacy-siphash13"), "{existing}");
            assert!(current.contains("hash=fnv1a64"), "{current}");
        }
        other => panic!("期望 Mismatch, 实际 {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn legacy_marker_without_hash_line_is_read_as_legacy() {
    // 旧版标记文件没有 hash= 行, 那时用的是 SipHash-1-3.
    // 缺失时应解释为 Legacy, 而不是默认成 fnv1a64 (否则老数据全变孤儿).
    let dir = tmpdir("legacy-marker");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join(ROUTE_MODE_FILE),
        "v1\npolicy=hash\ndomain_depth=2\nseparator=58\nnum_shards=6\n",
    )
    .unwrap();
    // 以 Legacy 身份启动应被接受
    guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::legacy(), 6), true)
        .expect("旧标记应被识别为 legacy");
    // 以 fnv1a64 身份启动应被拒绝
    let err = guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 6), true)
        .expect_err("旧数据目录不能直接用新算法启动");
    assert!(matches!(err, RouteGuardError::Mismatch { .. }));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn legacy_directory_without_marker_is_rejected_for_new_algorithm() {
    // 最关键的安全场景: 旧版本目录 (有 shard_N 但无标记) 用新算法启动
    // 必须被拒绝 —— 否则所有既有行静默变成孤儿.
    let dir = tmpdir("legacy-dir");
    std::fs::create_dir_all(dir.join("shard_0")).unwrap();
    std::fs::write(dir.join("shard_0").join("page.mate"), b"x").unwrap();

    let err = guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 2), true)
        .expect_err("旧目录用新算法必须被拒绝");
    match err {
        RouteGuardError::LegacyDirectory { path, current } => {
            assert!(path.contains("legacy-dir"), "{path}");
            assert!(current.contains("hash=fnv1a64"), "{current}");
        }
        other => panic!("期望 LegacyDirectory, 实际 {other:?}"),
    }
    // 拒绝时不得写入标记 (否则下次启动会被误认为已确认)
    assert!(
        !dir.join(ROUTE_MODE_FILE).exists(),
        "拒绝时不应写入标记文件"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn legacy_directory_is_rejected_even_when_create_is_false() {
    // create_if_missing=false 不能绕过旧数据目录保护.
    let dir = tmpdir("legacy-nocreate");
    std::fs::create_dir_all(dir.join("shard_0")).unwrap();
    let err = guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 2), false)
        .expect_err("只读打开旧目录也必须拒绝新算法");
    assert!(matches!(err, RouteGuardError::LegacyDirectory { .. }));
    assert!(!dir.join(ROUTE_MODE_FILE).exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn legacy_directory_is_accepted_with_legacy_algorithm() {
    // 显式声明 legacy 算法时应放行, 并写入标记.
    let dir = tmpdir("legacy-ok");
    std::fs::create_dir_all(dir.join("shard_0")).unwrap();

    guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::legacy(), 2), true)
        .expect("legacy 算法应能读旧目录");
    let text = std::fs::read_to_string(dir.join(ROUTE_MODE_FILE)).unwrap();
    assert!(text.contains("hash=legacy-siphash13"), "{text}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn truly_empty_directory_accepts_current_algorithm() {
    // 全新目录 (连 shard_N 都没有) 应按当前算法写入标记.
    let dir = tmpdir("fresh");
    guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 2), true)
        .expect("全新目录应放行");
    let text = std::fs::read_to_string(dir.join(ROUTE_MODE_FILE)).unwrap();
    assert!(text.contains("hash=fnv1a64"), "{text}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn duplicate_marker_fields_are_rejected() {
    let text = "v1\nhash=fnv1a64\nhash=legacy-siphash13\npolicy=hash\ndomain_depth=2\nseparator=58\nnum_shards=6\n";
    let err = RouteIdentity::parse(text).expect_err("重复字段必须报错");
    assert!(err.contains("duplicate field hash"), "{err}");
}

#[test]
fn corrupt_marker_is_reported_not_ignored() {
    let dir = tmpdir("corrupt");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(ROUTE_MODE_FILE), "garbage without version\n").unwrap();
    let err = guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 6), true)
        .expect_err("损坏标记必须报错");
    assert!(matches!(err, RouteGuardError::Corrupt { .. }));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn no_marker_and_no_create_leaves_directory_untouched() {
    let dir = tmpdir("nocreate");
    guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 2), false)
        .expect("只读检查不应失败");
    assert!(!dir.exists(), "create=false 时不应建目录");
}

#[test]
fn marker_roundtrips_through_text() {
    for cfg in [
        RoutingConfig::hash(),
        RoutingConfig::affinity(1),
        RoutingConfig::affinity(3),
    ] {
        let id = RouteIdentity::new(cfg, 5);
        let parsed = RouteIdentity::parse(&id.to_file_text()).unwrap();
        assert_eq!(parsed, id);
    }
}
