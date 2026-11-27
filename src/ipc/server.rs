use crate::ipc::frame::{recv_frame, send_frame};
use crate::ipc::ns::make_name;
use crate::ipc::state::{ClientConn, SERVER, SERVER_NEXT_ID, SERVER_RUNNING, ServerState};
use crate::util::{from_c_str, to_c_string};
use interprocess::local_socket::{ListenerNonblockingMode, ListenerOptions, prelude::*};
use std::collections::HashMap;
use std::io::ErrorKind;
use std::os::raw::{c_char, c_int};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

/// 启动服务端
/// 返回值：0 成功，-1 通用错误，-2 参数错误，-3 未运行，-4 已在运行
#[unsafe(no_mangle)]
pub extern "C" fn ipc_server_start(name: *const c_char) -> c_int {
    if SERVER_RUNNING.load(Ordering::SeqCst) {
        return -4;
    }

    let name_str = match from_c_str(name) {
        Some(s) => s,
        None => return -2,
    };

    let socket_name = match make_name(&name_str) {
        Ok(n) => n,
        Err(_) => return -1,
    };

    let listener = match ListenerOptions::new()
        .name(socket_name)
        .nonblocking(ListenerNonblockingMode::Accept)
        .create_sync()
    {
        Ok(l) => l,
        Err(_) => return -1,
    };

    SERVER_RUNNING.store(true, Ordering::SeqCst);

    let handle = thread::spawn(move || {
        println!("[ipc_lib] 服务端监听线程启动");

        while SERVER_RUNNING.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok(stream) => {
                    let id = SERVER_NEXT_ID.fetch_add(1, Ordering::SeqCst);
                    let conn = match ClientConn::new(id, id, String::new(), stream) {
                        Ok(c) => c,
                        Err(e) => {
                            eprintln!("[ipc_lib] 启动读线程失败: {e}");
                            continue;
                        }
                    };
                    let conn = Arc::new(conn);

                    // 握手：连接建立后的第一帧是服务端分配的 id。
                    // 必须在注册进 clients 之前发出去，保证后续 server_send
                    // 的业务消息不会插到握手帧前面。
                    if send_frame(&conn, &id.to_le_bytes()) != 0 {
                        eprintln!("[ipc_lib] 发送握手 id 失败, id={}", id);
                        continue;
                    }

                    let mut guard = match SERVER.lock() {
                        Ok(g) => g,
                        Err(_) => continue,
                    };
                    if let Some(state) = guard.as_mut() {
                        // 连接在这之后才可能被丢弃（锁已释放），不会带着锁 join 读线程
                        state.clients.insert(id, conn);
                        println!("[ipc_lib] 新客户端连接, id={}", id);
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(200));
                }
                Err(e) => {
                    eprintln!("[ipc_lib] accept 错误: {e}");
                    thread::sleep(Duration::from_millis(200));
                }
            }
        }

        println!("[ipc_lib] 服务端监听线程退出");
    });

    let mut guard = SERVER.lock().unwrap();
    *guard = Some(ServerState {
        clients: HashMap::new(),
        listener_thread: Some(handle),
    });

    0
}

/// 停止服务端
#[unsafe(no_mangle)]
pub extern "C" fn ipc_server_stop() -> c_int {
    if !SERVER_RUNNING.swap(false, Ordering::SeqCst) {
        return -3;
    }

    // 先把状态取出来再 join，避免拿着锁等监听线程（监听线程也可能要拿这把锁）
    let taken = {
        let mut guard = SERVER.lock().unwrap();
        guard.take()
    };

    if let Some(mut state) = taken {
        if let Some(handle) = state.listener_thread.take() {
            let _ = handle.join();
        }

        // 主动关闭每个连接（唤醒 recv、打断读线程）
        let clients = std::mem::take(&mut state.clients);
        for (_, conn) in clients {
            conn.shutdown();
        }
    }

    0
}

/// 向指定客户端发送一帧完整消息（可含换行）
#[unsafe(no_mangle)]
pub extern "C" fn ipc_server_send(client_id: u64, data: *const c_char) -> c_int {
    let msg = match from_c_str(data) {
        Some(s) => s,
        None => return -2,
    };

    let conn = {
        let guard = match SERVER.lock() {
            Ok(g) => g,
            Err(_) => return -1,
        };

        let state = match guard.as_ref() {
            Some(s) => s,
            None => return -3,
        };

        match state.clients.get(&client_id) {
            Some(c) => c.clone(),
            None => return -3,
        }
    };

    send_frame(&conn, msg.as_bytes())
}

/// 接收指定客户端的一帧
///
/// - `timeout_ms == 0`：阻塞等待，直到收到一帧或连接关闭（系统级等待，不占 CPU）
/// - `timeout_ms > 0`：最多等待 `timeout_ms` 毫秒，期间收到完整一帧则立即返回
///
/// 返回：
/// - 非 null：完整消息，需 ipc_free_string 释放
/// - null：等待超时 / 对端关闭 / 客户端不存在 / 出错
#[unsafe(no_mangle)]
pub extern "C" fn ipc_server_recv(client_id: u64, timeout_ms: u32) -> *mut c_char {
    let conn = {
        let guard = match SERVER.lock() {
            Ok(g) => g,
            Err(_) => return std::ptr::null_mut(),
        };

        let state = match guard.as_ref() {
            Some(s) => s,
            None => return std::ptr::null_mut(),
        };

        match state.clients.get(&client_id) {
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

/// 当前已连接客户端数量
#[unsafe(no_mangle)]
pub extern "C" fn ipc_server_client_count() -> u64 {
    SERVER
        .lock()
        .ok()
        .and_then(|g| g.as_ref().map(|s| s.clients.len() as u64))
        .unwrap_or(0)
}

/// 获取当前存活客户端 id 列表（读线程尚未发现连接关闭的）
///
/// - `out_count`：输出参数，写入返回数组的长度，不允许为 null
///
/// 返回：
/// - 非 null：id 数组（升序），长度由 `*out_count` 给出，需用
///   [`crate::util::ipc_free_client_id_list`] 释放
/// - null：没有存活客户端 / `out_count` 为 null / 服务端未运行或出错，
///   此时 `*out_count` 为 0
///
#[allow(clippy::not_unsafe_ptr_arg_deref)]
#[unsafe(no_mangle)]
pub extern "C" fn ipc_alive_client_ids(out_count: *mut u64) -> *mut u64 {
    if out_count.is_null() {
        return std::ptr::null_mut();
    }

    // 先按失败处理，成功拿到列表后再写真实长度
    unsafe {
        std::ptr::write(out_count, 0);
    }

    let guard = match SERVER.lock() {
        Ok(g) => g,
        Err(_) => return std::ptr::null_mut(),
    };

    let Some(state) = guard.as_ref() else {
        return std::ptr::null_mut();
    };

    let mut ids: Vec<u64> = state
        .clients
        .iter()
        .filter(|(_, conn)| !conn.shared.is_closed())
        .map(|(&id, _)| id)
        .collect();

    if ids.is_empty() {
        return std::ptr::null_mut();
    }

    ids.sort_unstable();

    let len = ids.len() as u64;
    let ptr = Box::into_raw(ids.into_boxed_slice()) as *mut u64;
    unsafe {
        std::ptr::write(out_count, len);
    }
    ptr
}

/// 列出当前客户端 id
/// out_ids: 调用方数组；max_count: 容量；返回实际写入数量
#[unsafe(no_mangle)]
pub extern "C" fn ipc_server_list_clients(out_ids: *mut u64, max_count: u64) -> u64 {
    if out_ids.is_null() || max_count == 0 {
        return 0;
    }

    let guard = match SERVER.lock() {
        Ok(g) => g,
        Err(_) => return 0,
    };

    let Some(state) = guard.as_ref() else {
        return 0;
    };

    let mut n = 0u64;
    for &id in state.clients.keys() {
        if n >= max_count {
            break;
        }
        unsafe {
            *out_ids.add(n as usize) = id;
        }
        n += 1;
    }
    n
}
