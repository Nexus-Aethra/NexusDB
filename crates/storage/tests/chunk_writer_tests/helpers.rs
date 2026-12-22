use super::*;

pub(super) fn setup() -> (tempfile::TempDir, MetaCache) {
    let tmp = tempfile::tempdir().unwrap();
    let mate = tmp.path().join("page.mate");
    std::fs::File::create(&mate)
        .unwrap()
        .write_all(&vec![0u8; 1024 * 1024])
        .unwrap();
    let meta = MetaCache::open(&mate).unwrap();
    (tmp, meta)
}

pub(super) fn runtime_page(page_size: usize, marker: u8) -> Vec<u8> {
    let mut data = vec![marker; page_size];
    data[page_size / 2] = marker ^ 0x5A;
    data[page_size - 1] = marker ^ 0xA5;
    data
}

pub(super) fn expected_pid_flags(page_size: usize) -> u8 {
    PID_ALIVE | (pid_size_code(page_size).unwrap() << PID_SIZE_SHIFT)
}
