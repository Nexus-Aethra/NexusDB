use compute::{DeviceBuffer, DeviceError, UnsupportedDevice};

#[test]
fn unsupported_device_reports_no_resources_and_rejects_copies() {
    let buffer = UnsupportedDevice::new();

    assert_eq!(buffer.device_handle(), 0);
    assert_eq!(buffer.len(), 0);
    assert_eq!(buffer.alignment(), 0);
    assert_eq!(
        buffer.copy_from_host(&[]),
        Err(DeviceError::UnsupportedDevice)
    );
    assert_eq!(
        buffer.copy_from_host(&[1, 2, 3]),
        Err(DeviceError::UnsupportedDevice)
    );
}

#[test]
fn device_buffer_trait_objects_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync + ?Sized>() {}

    assert_send_sync::<UnsupportedDevice>();
    assert_send_sync::<dyn DeviceBuffer>();
    assert_send_sync::<Box<dyn DeviceBuffer>>();

    let buffer: Box<dyn DeviceBuffer> = Box::new(UnsupportedDevice::new());
    assert_eq!(
        buffer.copy_from_host(&[1]),
        Err(DeviceError::UnsupportedDevice)
    );
}

/// 模拟未来设备后端, 用于验证真实实现应遵循的拷贝校验框架.
#[derive(Debug)]
struct TestBuffer {
    len: usize,
    alignment: usize,
    fail_copy: bool,
}

impl TestBuffer {
    fn new(len: usize, alignment: usize) -> Self {
        Self {
            len,
            alignment,
            fail_copy: false,
        }
    }
}

impl DeviceBuffer for TestBuffer {
    fn device_handle(&self) -> u64 {
        42
    }

    fn len(&self) -> usize {
        self.len
    }

    fn alignment(&self) -> usize {
        self.alignment
    }

    fn copy_from_host(&self, src: &[u8]) -> Result<(), DeviceError> {
        validate_copy(self.len, self.alignment, src.len())?;
        if self.fail_copy {
            Err(DeviceError::CopyFailed)
        } else {
            Ok(())
        }
    }
}

fn validate_copy(len: usize, alignment: usize, src_len: usize) -> Result<(), DeviceError> {
    if alignment == 0 || !alignment.is_power_of_two() {
        return Err(DeviceError::InvalidAlignment);
    }
    if src_len != len {
        return Err(DeviceError::InvalidLength);
    }
    Ok(())
}

#[test]
fn length_and_alignment_validation_accepts_valid_requests() {
    let buffer = TestBuffer::new(4, 4);
    assert_eq!(buffer.copy_from_host(&[1, 2, 3, 4]), Ok(()));

    let empty = TestBuffer::new(0, 1);
    assert_eq!(empty.copy_from_host(&[]), Ok(()));
}

#[test]
fn length_and_alignment_validation_rejects_invalid_requests() {
    for alignment in [0, 3] {
        let buffer = TestBuffer::new(4, alignment);
        assert_eq!(
            buffer.copy_from_host(&[1, 2, 3, 4]),
            Err(DeviceError::InvalidAlignment)
        );
    }

    let buffer = TestBuffer::new(4, 4);
    assert_eq!(
        buffer.copy_from_host(&[1, 2, 3]),
        Err(DeviceError::InvalidLength)
    );
    assert_eq!(
        buffer.copy_from_host(&[1, 2, 3, 4, 5]),
        Err(DeviceError::InvalidLength)
    );
}

#[test]
fn copy_failures_are_propagated_after_validation() {
    let mut buffer = TestBuffer::new(4, 4);
    buffer.fail_copy = true;

    assert_eq!(
        buffer.copy_from_host(&[1, 2, 3, 4]),
        Err(DeviceError::CopyFailed)
    );
    assert_eq!(
        buffer.copy_from_host(&[1, 2, 3]),
        Err(DeviceError::InvalidLength)
    );
}
