use super::*;

#[test]
fn segment_backend_open_creates_dirs() {
    let tmp = tempfile::tempdir().unwrap();
    let mut b = SegmentBackend::open(&tmp.path().join("seg")).unwrap();
    let id = b.handles.alloc().unwrap();
    let loc = b.segments.write_value(id, 0, 1, b"v", false).unwrap();
    b.handles.put(id, loc, 1).unwrap();
    b.sync().unwrap();
    assert!(tmp.path().join("seg").join("handles").exists());
    assert!(tmp.path().join("seg").join("segments").exists());
}
