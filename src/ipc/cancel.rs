use interprocess::local_socket::Stream;

/// 打断读线程的阻塞读，让它能尽快退出。
///
/// - Windows：`CancelIoEx` 取消该句柄上的异步读（interprocess 内部用 overlapped I/O）
/// - Unix：没有公开的 fd 可以 `shutdown`，改由读线程设置读超时定期检查关闭标志，
///   这里的 `cancel` 是空操作
pub struct ReaderCancel {
    #[cfg(windows)]
    handle: usize,
}

impl ReaderCancel {
    pub fn new(stream: &Stream) -> Self {
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            let handle = match stream {
                Stream::NamedPipe(s) => s.inner().as_raw_handle() as usize,
            };
            Self { handle }
        }
        #[cfg(unix)]
        {
            let _ = stream;
            Self {}
        }
    }

    pub fn cancel(&self) {
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::IO::CancelIoEx;
            if self.handle != 0 {
                // 传 NULL 表示取消该句柄上所有未完成的 I/O
                unsafe {
                    CancelIoEx(self.handle as *mut core::ffi::c_void, std::ptr::null());
                }
            }
        }
        #[cfg(unix)]
        {
            // 由读线程的读超时 + closed 标志完成
        }
    }
}
