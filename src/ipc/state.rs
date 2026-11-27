use interprocess::TryClone;
use interprocess::local_socket::Stream;
use once_cell::sync::Lazy;
use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

pub static SERVER_NEXT_ID: AtomicU64 = AtomicU64::new(1);
pub static CLIENT_NEXT_ID: AtomicU64 = AtomicU64::new(1);
pub static SERVER_RUNNING: AtomicBool = AtomicBool::new(false);

/// 读端状态：读句柄 + 接收缓冲
///
/// 阻塞读取期间会一直持有这个锁，所以发送使用独立的写句柄，不会被卡住。
pub struct ReaderState {
    pub stream: Stream,
    pub recv_buf: Vec<u8>,
}

/// 一个连接
///
/// 读、写各用一个句柄：读可以切成阻塞模式，写仍可并发进行。
pub struct ClientConn {
    pub writer: Mutex<Stream>,
    pub reader: Mutex<ReaderState>,
}

impl ClientConn {
    /// 基于已建立的连接，拆出读写两个句柄。
    ///
    /// 调用前流应处于非阻塞模式。
    pub fn new(stream: Stream) -> io::Result<Self> {
        let reader_stream = stream.try_clone()?;
        Ok(Self {
            writer: Mutex::new(stream),
            reader: Mutex::new(ReaderState {
                stream: reader_stream,
                recv_buf: Vec::new(),
            }),
        })
    }
}

pub struct ServerState {
    pub clients: HashMap<u64, Arc<ClientConn>>,
    pub listener_thread: Option<JoinHandle<()>>,
}

pub static SERVER: Lazy<Mutex<Option<ServerState>>> = Lazy::new(|| Mutex::new(None));
pub static CLIENTS: Lazy<Mutex<HashMap<u64, Arc<ClientConn>>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));
