use crate::ipc::state::ClientConn;
use std::io::{self, ErrorKind, Read, Write};
use std::time::{Duration, Instant};

/// 等待数据时的轮询间隔
const POLL_INTERVAL: Duration = Duration::from_millis(1);

/// 写入一帧：4 字节小端长度 + payload
pub fn write_frame(stream: &mut impl Write, data: &[u8]) -> io::Result<()> {
    let len = (data.len() as u32).to_le_bytes();
    stream.write_all(&len)?; // 固定 4 字节
    stream.write_all(data)?; // 正文
    stream.flush()?;
    Ok(())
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

/// 轮询结果
pub enum PollResult {
    /// 取到一帧完整消息
    Frame(Vec<u8>),
    /// 暂无完整帧（半包 / 没有数据），可以继续等
    Pending,
    /// handle 已失效或锁出错，没必要再等
    Gone,
}

/// 把管道里当前可读的数据全部读进 recv_buf，再尝试拆出一帧。
///
/// 不阻塞，流必须处于非阻塞模式。
pub fn poll_frame(conn: &mut ClientConn) -> PollResult {
    let mut tmp = [0u8; 4096];
    loop {
        match conn.stream.read(&mut tmp) {
            // Windows 非阻塞命名管道在无数据时也会返回 Ok(0)，不能当作 EOF
            Ok(0) => break,
            Ok(n) => conn.recv_buf.extend_from_slice(&tmp[..n]),
            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(_) => return PollResult::Gone,
        }
    }

    match try_pop_frame(&mut conn.recv_buf) {
        Some(data) => PollResult::Frame(data),
        None => PollResult::Pending,
    }
}

/// 按超时等待一帧。
///
/// - `timeout_ms == 0`：一直阻塞，直到拿到一帧（或 `poll` 返回 `Gone`）
/// - `timeout_ms > 0`：最多等待 `timeout_ms` 毫秒，期间一拿到完整帧就立即返回
///
/// `poll` 每次调用都需要重新拿锁，避免等待期间一直占着全局锁。
pub fn recv_with_timeout(timeout_ms: u32, mut poll: impl FnMut() -> PollResult) -> Option<Vec<u8>> {
    let deadline =
        (timeout_ms > 0).then(|| Instant::now() + Duration::from_millis(timeout_ms as u64));

    loop {
        match poll() {
            PollResult::Frame(data) => return Some(data),
            PollResult::Gone => return None,
            PollResult::Pending => {}
        }

        match deadline {
            Some(deadline) => {
                let now = Instant::now();
                if now >= deadline {
                    return None;
                }
                std::thread::sleep((deadline - now).min(POLL_INTERVAL));
            }
            None => std::thread::sleep(POLL_INTERVAL),
        }
    }
}
