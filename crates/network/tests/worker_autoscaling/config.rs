use super::*;

#[test]
fn worker_scale_rejects_excessive_max_workers() {
    let def = WorkerScaleConfig::default();
    assert!(def.auto, "auto scaling must be enabled by default");
    assert_eq!(def.effective_min(2), 2);
    assert_eq!(def.effective_max(2), 8, "auto default max derives min*4");
    let fixed = WorkerScaleConfig {
        auto: false,
        ..Default::default()
    };
    assert_eq!(fixed.effective_max(2), 2, "auto=false falls back to min");
    let cfg = WorkerScaleConfig {
        auto: true,
        min_workers: 1,
        max_workers: usize::MAX,
        ..Default::default()
    };
    let err = cfg.validate(2).unwrap_err();
    assert!(err.contains("max_workers"), "{err}");
    let cfg = WorkerScaleConfig {
        max_workers: 100_000,
        ..Default::default()
    };
    assert!(cfg.validate(2).is_err());
}
