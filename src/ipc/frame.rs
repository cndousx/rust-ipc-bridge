use crate::ipc::state::{ClientConn, ConnShared};
use interprocess::local_socket::{Stream, prelude::*};
use std::io::{self, ErrorKind, Read, Write};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// 读线程的读超时。
///
/// Unix 上没有公开的 fd 可以 `shutdown`，只能让阻塞读定期返回一次来检查关闭标志；
/// Windows 不支持读超时（会返回 Unsupported），靠 `CancelIoEx` 打断。
const READ_TICK: Duration = Duration::from_millis(200);

/// 写入一帧：4 字节小端长度 + payload
pub fn write_frame(stream: &mut impl Write, data: &[u8]) -> io::Result<()> {
    let len = (data.len() as u32).to_le_bytes();
    stream.write_all(&len)?; // 固定 4 字节
    stream.write_all(data)?; // 正文
    stream.flush()?;
    Ok(())
}

/// 阻塞读出一个完整帧。
///
/// 只用于连接握手：此时读线程还没启动，不会有别人竞争读取。
pub fn read_frame_blocking(stream: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;

    let len = u32::from_le_bytes(len_buf) as usize;

    // 和 try_pop_frame 使用同一个上限
    if len > 16 * 1024 * 1024 {
        return Err(io::Error::new(ErrorKind::InvalidData, "帧长度超过上限"));
    }

    let mut data = vec![0u8; len];
    stream.read_exact(&mut data)?;
    Ok(data)
}

/// 从 recv_buf 里尝试拆出一帧。
///
/// 数据不够时返回 None，不消费缓冲区。
pub fn try_pop_frame(buf: &mut Vec<u8>) -> Option<Vec<u8>> {
    if buf.len() < 4 {
        return None;
    }
    let len = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;

    // 简单保护：单帧最大 16MB，防止异常长度
    if len > 16 * 1024 * 1024 {
        buf.clear();
        return None;
    }

    if buf.len() < 4 + len {
        return None; // 半包
    }

    buf.drain(..4);
    Some(buf.drain(..len).collect())
}

/// 为连接启动读线程
pub fn spawn_reader(
    id: u64,
    stream: Stream,
    shared: Arc<ConnShared>,
) -> io::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name(format!("ipc-reader-{id}"))
        .stack_size(128 * 1024)
        .spawn(move || {
            let mut stream = stream;

            // 读线程 panic 也要走清理逻辑，否则等待者会永久挂住
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                read_loop(&mut stream, &shared);
            }));

            // 先（在取消锁内）关闭读句柄并标记完成，再唤醒等待者
            {
                let _guard = shared.cancel_lock.lock();
                drop(stream);
                shared.reader_done.store(true, Ordering::SeqCst);
            }
            shared.close();
        })
}

/// 读线程主循环：阻塞读 -> 拆帧 -> 入队
fn read_loop(stream: &mut Stream, shared: &ConnShared) {
    // Unix：定期从阻塞读里返回，检查关闭标志；Windows：返回错误，忽略即可
    let _ = stream.set_recv_timeout(Some(READ_TICK));

    let mut acc: Vec<u8> = Vec::new(); // 半包累积，只有读线程访问
    let mut buf = [0u8; 4096];

    loop {
        if shared.is_closed() {
            return;
        }

        match stream.read(&mut buf) {
            Ok(0) => return, // 对端关闭
            Ok(n) => acc.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            // 读超时（Unix）/ 非阻塞标志，回到循环开头检查是否已关闭
            Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::TimedOut => {
                continue;
            }
            Err(_) => return,
        }

        // 一次可能拆出多帧（粘包），批量入队
        let mut batch = Vec::new();
        while let Some(frame) = try_pop_frame(&mut acc) {
            batch.push(frame);
        }

        if batch.is_empty() {
            continue;
        }

        if !shared.push(batch) {
            return; // 已关闭
        }
    }
}

/// 接收一帧
///
/// - `timeout_ms == 0`：一直阻塞，直到有帧或连接关闭（系统级等待，不占 CPU）
/// - `timeout_ms > 0`：最多等待 `timeout_ms` 毫秒
///
/// 返回 `None` 表示等待超时 / 连接已结束 / 出错。
pub fn recv_frame(shared: &ConnShared, timeout_ms: u32) -> Option<Vec<u8>> {
    let deadline =
        (timeout_ms > 0).then(|| Instant::now() + Duration::from_millis(timeout_ms as u64));

    let mut q = shared.queue.lock().ok()?;
    loop {
        // 1. 队列里有帧就直接返回（对端关闭前发的数据不会丢）
        if let Some(frame) = q.frames.pop_front() {
            q.bytes = q.bytes.saturating_sub(frame.len());
            drop(q);
            shared.space_cv.notify_one(); // 通知读线程可以继续读了
            return Some(frame);
        }

        // 2. 队列空且连接已结束
        if q.closed {
            return None;
        }

        // 3. 在条件变量上等（系统级阻塞）
        match deadline {
            None => q = shared.frame_cv.wait(q).ok()?,
            Some(deadline) => {
                let now = Instant::now();
                if now >= deadline {
                    return None;
                }
                // 超时或虚假唤醒后都回到循环开头重新判断
                q = shared.frame_cv.wait_timeout(q, deadline - now).ok()?.0;
            }
        }
    }
}

/// 发送一帧（阻塞写：对端不收、缓冲满时会等）
pub fn send_frame(conn: &ClientConn, data: &[u8]) -> i32 {
    let mut stream = match conn.writer.lock() {
        Ok(s) => s,
        Err(_) => return -1,
    };

    match write_frame(&mut *stream, data) {
        Ok(_) => 0,
        Err(_) => -1,
    }
}
