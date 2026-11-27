use crate::ipc::cancel::ReaderCancel;
use interprocess::TryClone;
use interprocess::local_socket::{Stream, prelude::*};
use once_cell::sync::Lazy;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

pub static SERVER_NEXT_ID: AtomicU64 = AtomicU64::new(1);
pub static CLIENT_NEXT_ID: AtomicU64 = AtomicU64::new(1);
pub static SERVER_RUNNING: AtomicBool = AtomicBool::new(false);

/// 队列里最多缓存多少帧 / 多少字节，超过后读线程暂停读取（形成背压）
pub const MAX_PENDING_FRAMES: usize = 1024;
pub const MAX_PENDING_BYTES: usize = 16 * 1024 * 1024;

/// close/stop 时等读线程退出的最长时间
const SHUTDOWN_WAIT_MS: u64 = 1000;

/// 已收到、还没被取走的完整帧
pub struct FrameQueue {
    pub frames: VecDeque<Vec<u8>>,
    pub bytes: usize,
    /// 连接已结束（对端关闭 / 读错误 / 本地关闭）
    pub closed: bool,
}

/// 读线程和 recv 调用方共享的状态
pub struct ConnShared {
    pub queue: Mutex<FrameQueue>,
    /// 有新帧 / 连接关闭时唤醒所有 recv
    pub frame_cv: Condvar,
    /// 队列腾出空位时唤醒读线程
    pub space_cv: Condvar,
    /// 打断阻塞读（平台相关）
    pub cancel: ReaderCancel,
    /// 和 `reader_done` 配合，保证取消 I/O 时句柄一定还活着
    pub cancel_lock: Mutex<()>,
    pub reader_done: AtomicBool,
}

impl ConnShared {
    fn new(cancel: ReaderCancel) -> Self {
        Self {
            queue: Mutex::new(FrameQueue {
                frames: VecDeque::new(),
                bytes: 0,
                closed: false,
            }),
            frame_cv: Condvar::new(),
            space_cv: Condvar::new(),
            cancel,
            cancel_lock: Mutex::new(()),
            reader_done: AtomicBool::new(false),
        }
    }

    /// 标记连接结束并唤醒所有等待者（幂等）
    pub fn close(&self) {
        if let Ok(mut q) = self.queue.lock() {
            q.closed = true;
        }
        self.frame_cv.notify_all();
        self.space_cv.notify_all();
    }

    pub fn is_closed(&self) -> bool {
        self.queue.lock().map(|q| q.closed).unwrap_or(true)
    }

    /// 读线程把拆好的帧放进队列；队列满了就在这里等消费者取走（背压）。
    ///
    /// 返回 false 表示连接已关闭，读线程应该退出。
    pub fn push(&self, frames: Vec<Vec<u8>>) -> bool {
        let mut q = match self.queue.lock() {
            Ok(q) => q,
            Err(_) => return false,
        };

        for frame in frames {
            while !q.closed
                && (q.frames.len() >= MAX_PENDING_FRAMES || q.bytes >= MAX_PENDING_BYTES)
            {
                q = match self.space_cv.wait(q) {
                    Ok(q) => q,
                    Err(_) => return false,
                };
            }
            if q.closed {
                return false;
            }
            q.bytes += frame.len();
            q.frames.push_back(frame);
        }
        drop(q);

        self.frame_cv.notify_all();
        true
    }
}

/// 一个连接：写句柄 + 读线程 + 帧队列
pub struct ClientConn {
    /// 服务端为这条连接分配的 id。
    ///
    /// 客户端侧由连接握手中的第一帧得到；服务端侧就是自己分配的 id。
    pub server_id: u64,
    /// 客户端连接时使用的服务端名字（服务端侧为空）。
    /// 用于同一进程内按名字复用连接，避免重复 connect 建出多条连接。
    pub name: String,
    pub writer: Mutex<Stream>,
    pub shared: Arc<ConnShared>,
    reader_thread: Mutex<Option<JoinHandle<()>>>,
    shutdown_done: AtomicBool,
}

impl ClientConn {
    /// 基于已建立的连接启动读线程，并拆出写句柄。
    pub fn new(id: u64, server_id: u64, name: String, stream: Stream) -> io::Result<Self> {
        // 读线程需要真正的阻塞读
        stream.set_nonblocking(false)?;

        let writer = stream.try_clone()?;
        let cancel = ReaderCancel::new(&stream);
        let shared = Arc::new(ConnShared::new(cancel));
        let thread = crate::ipc::frame::spawn_reader(id, stream, shared.clone())?;

        Ok(Self {
            server_id,
            name,
            writer: Mutex::new(writer),
            shared,
            reader_thread: Mutex::new(Some(thread)),
            shutdown_done: AtomicBool::new(false),
        })
    }

    /// 关闭连接：唤醒所有 recv、打断阻塞读、回收读线程（幂等）
    pub fn shutdown(&self) {
        if self.shutdown_done.swap(true, Ordering::SeqCst) {
            return;
        }

        // 1. 让所有等待中的 recv 立即返回
        self.shared.close();

        // 2. 打断阻塞读并等读线程退出。
        //    Windows 上 CancelIoEx 可能正好落在读线程“检查 closed”和“进入 read”之间，
        //    那一次会打空，所以重试几次（Unix 上的 cancel 是空操作，这里等于等一个读超时）。
        let mut waited = 0u64;
        loop {
            {
                let _guard = self.shared.cancel_lock.lock();
                if !self.shared.reader_done.load(Ordering::SeqCst) {
                    self.shared.cancel.cancel();
                }
            }

            if self.shared.reader_done.load(Ordering::SeqCst) || waited >= SHUTDOWN_WAIT_MS {
                break;
            }
            thread::sleep(Duration::from_millis(2));
            waited += 2;
        }

        if let Ok(mut guard) = self.reader_thread.lock()
            && let Some(handle) = guard.take()
            // 没能及时退出的线程就 detach，避免 close 永久卡住
            && self.shared.reader_done.load(Ordering::SeqCst)
        {
            let _ = handle.join();
        }
    }
}

impl Drop for ClientConn {
    fn drop(&mut self) {
        self.shutdown();
    }
}

pub struct ServerState {
    pub clients: HashMap<u64, Arc<ClientConn>>,
    pub listener_thread: Option<JoinHandle<()>>,
}

pub static SERVER: Lazy<Mutex<Option<ServerState>>> = Lazy::new(|| Mutex::new(None));
pub static CLIENTS: Lazy<Mutex<HashMap<u64, Arc<ClientConn>>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));

/// 串行化客户端的 connect（查重 + 建立 + 注册），避免同名并发 connect 各建一条连接。
pub static CLIENT_CONNECT_LOCK: Lazy<Mutex<()>> = Lazy::new(|| Mutex::new(()));
