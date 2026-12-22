//! GPU-ready 设备缓冲区契约与不支持设备的占位实现.
//!
//! 本模块只定义后端无关的接口, 不依赖或初始化任何 GPU 运行时.

/// 设备缓冲区操作错误.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeviceError {
    /// 当前后端或平台不支持设备缓冲区.
    UnsupportedDevice,
    /// 对齐不是非零的 2 的幂.
    InvalidAlignment,
    /// 主机数据长度与设备缓冲区容量不一致.
    InvalidLength,
    /// 后端在执行拷贝时失败.
    CopyFailed,
}

/// 后端无关的设备缓冲区.
///
/// 实现必须保证 `alignment` 返回以字节为单位的非零 2 的幂, 且
/// `copy_from_host` 接受的数据长度必须等于 `len`.
pub trait DeviceBuffer: Send + Sync {
    /// 返回后端不透明的设备句柄; `0` 表示无可用句柄.
    fn device_handle(&self) -> u64;

    /// 返回缓冲区容量 (字节).
    fn len(&self) -> usize;

    /// 返回缓冲区是否为空.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 返回缓冲区对齐 (字节).
    fn alignment(&self) -> usize;

    /// 将主机数据同步拷贝到缓冲区.
    ///
    /// 对齐无效返回 [`DeviceError::InvalidAlignment`], 长度不匹配返回
    /// [`DeviceError::InvalidLength`], 后端拷贝失败返回
    /// [`DeviceError::CopyFailed`].
    fn copy_from_host(&self, src: &[u8]) -> Result<(), DeviceError>;
}

/// 不支持 GPU 设备缓冲区时的占位实现.
///
/// 所有查询方法返回 `0` 表示没有真实设备资源; 拷贝始终返回
/// [`DeviceError::UnsupportedDevice`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UnsupportedDevice;

impl UnsupportedDevice {
    pub const fn new() -> Self {
        Self
    }
}

impl DeviceBuffer for UnsupportedDevice {
    fn device_handle(&self) -> u64 {
        0
    }

    fn len(&self) -> usize {
        0
    }

    fn alignment(&self) -> usize {
        0
    }

    fn copy_from_host(&self, _src: &[u8]) -> Result<(), DeviceError> {
        Err(DeviceError::UnsupportedDevice)
    }
}
