use crate::ipc::state::ReaderState;
use interprocess::local_socket::prelude::*;
use std::io::{self, ErrorKind, Read, Write};
use std::time::{Duration, Instant};

/// 轮询等待数据时的检查间隔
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

/// 接收一帧
///
/// - `timeout_ms == 0`：把读句柄切成阻塞模式，直接在内核里等，不占 CPU
/// - `timeout_ms > 0`：非阻塞轮询，最多等待 `timeout_ms` 毫秒
///
/// 返回 `None` 表示等待超时 / 对端关闭 / 出错。
pub fn recv_frame(state: &mut ReaderState, timeout_ms: u32) -> Option<Vec<u8>> {
    // 缓冲区里已经有完整帧，直接返回，不用等
    if let Some(frame) = try_pop_frame(&mut state.recv_buf) {
        return Some(frame);
    }

    if timeout_ms == 0 {
        read_blocking(state)
    } else {
        wait_frame(state, timeout_ms)
    }
}

/// 阻塞读取：读到完整一帧、对端关闭或出错才返回。
fn read_blocking(state: &mut ReaderState) -> Option<Vec<u8>> {
    if state.stream.set_nonblocking(false).is_err() {
        return None;
    }

    let frame = loop {
        let mut tmp = [0u8; 4096];
        match state.stream.read(&mut tmp) {
            // 阻塞模式下读到 0 表示对端已关闭
            Ok(0) => break None,
            Ok(n) => {
                state.recv_buf.extend_from_slice(&tmp[..n]);
                if let Some(frame) = try_pop_frame(&mut state.recv_buf) {
                    break Some(frame);
                }
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(_) => break None,
        }
    };

    // 恢复非阻塞，避免影响后续轮询
    let _ = state.stream.set_nonblocking(true);
    frame
}

/// 非阻塞轮询等待，最多 `timeout_ms` 毫秒。
fn wait_frame(state: &mut ReaderState, timeout_ms: u32) -> Option<Vec<u8>> {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms as u64);
    let _ = state.stream.set_nonblocking(true);

    loop {
        let mut tmp = [0u8; 4096];
        loop {
            match state.stream.read(&mut tmp) {
                // Windows 非阻塞命名管道在无数据时也会返回 Ok(0)，不能当作 EOF
                Ok(0) => break,
                Ok(n) => state.recv_buf.extend_from_slice(&tmp[..n]),
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(_) => return None,
            }
        }

        if let Some(frame) = try_pop_frame(&mut state.recv_buf) {
            return Some(frame);
        }

        let now = Instant::now();
        if now >= deadline {
            return None;
        }
        std::thread::sleep((deadline - now).min(POLL_INTERVAL));
    }
}
