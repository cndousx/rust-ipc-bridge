use crate::ipc::frame::{recv_frame, send_frame};
use crate::ipc::ns::make_name;
use crate::ipc::state::{CLIENT_NEXT_ID, CLIENTS, ClientConn};
use crate::util::{from_c_str, to_c_string};
use interprocess::local_socket::{Stream, prelude::*};
use std::os::raw::{c_char, c_int};
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// 连接服务端，返回 handle（>0 成功，0 失败）
#[unsafe(no_mangle)]
pub extern "C" fn ipc_client_connect(name: *const c_char) -> u64 {
    let name_str = match from_c_str(name) {
        Some(s) => s,
        None => return 0,
    };

    let socket_name = match make_name(&name_str) {
        Ok(n) => n,
        Err(_) => return 0,
    };

    let stream = match Stream::connect(socket_name) {
        Ok(s) => s,
        Err(_) => return 0,
    };

    let id = CLIENT_NEXT_ID.fetch_add(1, Ordering::SeqCst);
    let conn = match ClientConn::new(id, stream) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("[ipc_lib] 启动读线程失败: {e}");
            return 0;
        }
    };

    if let Ok(mut map) = CLIENTS.lock() {
        map.insert(id, Arc::new(conn));
        id
    } else {
        0
    }
}

/// 发送一帧完整消息（可含换行）
#[unsafe(no_mangle)]
pub extern "C" fn ipc_client_send(handle: u64, data: *const c_char) -> c_int {
    let msg = match from_c_str(data) {
        Some(s) => s,
        None => return -2,
    };

    let conn = {
        let map = match CLIENTS.lock() {
            Ok(m) => m,
            Err(_) => return -1,
        };
        match map.get(&handle) {
            Some(c) => c.clone(),
            None => return -3,
        }
    };

    send_frame(&conn, msg.as_bytes())
}

/// 接收一帧
///
/// - `timeout_ms == 0`：阻塞等待，直到收到一帧或连接关闭（系统级等待，不占 CPU）
/// - `timeout_ms > 0`：最多等待 `timeout_ms` 毫秒，期间收到完整一帧则立即返回
///
/// 返回：
/// - 非 null：完整消息，需 ipc_free_string 释放
/// - null：等待超时 / 对端关闭 / handle 无效 / 出错
#[unsafe(no_mangle)]
pub extern "C" fn ipc_client_recv(handle: u64, timeout_ms: u32) -> *mut c_char {
    let conn = {
        let map = match CLIENTS.lock() {
            Ok(m) => m,
            Err(_) => return std::ptr::null_mut(),
        };
        match map.get(&handle) {
            Some(c) => c.clone(),
            None => return std::ptr::null_mut(),
        }
    };

    match recv_frame(&conn.shared, timeout_ms) {
        Some(data) => {
            let s = String::from_utf8_lossy(&data).into_owned();
            to_c_string(&s)
        }
        None => std::ptr::null_mut(),
    }
}

/// 关闭客户端连接
#[unsafe(no_mangle)]
pub extern "C" fn ipc_client_close(handle: u64) -> c_int {
    let conn = {
        let mut map = match CLIENTS.lock() {
            Ok(m) => m,
            Err(_) => return -1,
        };
        map.remove(&handle)
    };

    match conn {
        Some(conn) => {
            conn.shutdown();
            0
        }
        None => -3,
    }
}
