use ipc_bridge::{
    ipc_alive_client_ids, ipc_client_close, ipc_client_connect, ipc_client_recv, ipc_client_send,
    ipc_client_server_id, ipc_free_client_id_list, ipc_free_string, ipc_server_client_count,
    ipc_server_recv, ipc_server_send, ipc_server_start, ipc_server_stop,
};
use std::ffi::{CStr, CString};
use std::sync::mpsc;
use std::time::{Duration, Instant};

fn c(s: &str) -> CString {
    CString::new(s).unwrap()
}

fn take(ptr: *mut std::os::raw::c_char) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    let s = unsafe { CStr::from_ptr(ptr) }.to_str().unwrap().to_owned();
    ipc_free_string(ptr);
    Some(s)
}

/// 取存活客户端 id 列表（封装新 API，负责释放内存）
fn alive_ids() -> Vec<u64> {
    let mut count = 0u64;
    let ptr = ipc_alive_client_ids(&mut count);
    if ptr.is_null() {
        return Vec::new();
    }
    let ids = unsafe { std::slice::from_raw_parts(ptr, count as usize) }.to_vec();
    ipc_free_client_id_list(ptr, count);
    ids
}

fn wait_for_client_count(expected: u64) {
    let start = Instant::now();
    while ipc_server_client_count() < expected && start.elapsed() < Duration::from_secs(3) {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        ipc_server_client_count() >= expected,
        "客户端没有注册到服务端: {}",
        ipc_server_client_count()
    );
}

#[test]
fn recv_timeout_behaviour() {
    let name = c(&format!("rust-ipc-recv-test-{}", std::process::id()));
    assert_eq!(ipc_server_start(name.as_ptr()), 0);

    let handle = ipc_client_connect(name.as_ptr());
    assert_ne!(handle, 0);
    // connect 内部已经消费掉握手帧，客户端能直接查到服务端分配的 id
    assert_eq!(
        ipc_client_server_id(handle),
        1,
        "connect 后应能拿到服务端分配的 id"
    );
    wait_for_client_count(1);
    assert_eq!(alive_ids(), vec![1], "新连接应出现在存活列表");

    // 1.1 未 close 时重复 connect 应复用已有连接，服务端不应新增 id
    let handle_again = ipc_client_connect(name.as_ptr());
    assert_eq!(handle_again, handle, "未 close 时应返回已连接的 handle");
    assert_eq!(ipc_client_server_id(handle_again), 1);
    assert_eq!(
        ipc_server_client_count(),
        1,
        "重复 connect 不应在服务端新建连接"
    );

    // 1. 超时：没有数据时应在 ~200ms 后返回 null
    let start = Instant::now();
    let got = take(ipc_server_recv(1, 200));
    let elapsed = start.elapsed();
    assert!(got.is_none(), "不该收到数据: {got:?}");
    assert!(
        elapsed >= Duration::from_millis(150) && elapsed < Duration::from_millis(1500),
        "超时时间不对: {elapsed:?}"
    );

    // 2. 有数据时立即返回
    let msg = c("hello");
    assert_eq!(ipc_client_send(handle, msg.as_ptr()), 0);
    let start = Instant::now();
    let got = take(ipc_server_recv(1, 2000));
    assert_eq!(got.as_deref(), Some("hello"));
    assert!(start.elapsed() < Duration::from_millis(1000));

    // 3. 反向：server -> client，同样支持超时
    let reply = c("world");
    assert_eq!(ipc_server_send(1, reply.as_ptr()), 0);
    assert_eq!(
        take(ipc_client_recv(handle, 2000)).as_deref(),
        Some("world")
    );

    // 4. 阻塞模式（0）：数据在等待期间到达也能返回
    let sender = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        let msg = c("blocking");
        assert_eq!(ipc_server_send(1, msg.as_ptr()), 0);
    });
    assert_eq!(
        take(ipc_client_recv(handle, 0)).as_deref(),
        Some("blocking")
    );
    sender.join().unwrap();

    // 5. 阻塞 recv 期间，其它线程还能往同一个连接 send
    let (tx, rx) = mpsc::channel();
    let recv_thread = std::thread::spawn(move || {
        let _ = tx.send(take(ipc_server_recv(1, 0)));
    });
    std::thread::sleep(Duration::from_millis(200));
    let start = Instant::now();
    let push = c("push");
    assert_eq!(ipc_server_send(1, push.as_ptr()), 0);
    assert!(
        start.elapsed() < Duration::from_millis(200),
        "send 被阻塞中的 recv 卡住了"
    );
    assert_eq!(take(ipc_client_recv(handle, 2000)).as_deref(), Some("push"));

    let bye = c("bye");
    assert_eq!(ipc_client_send(handle, bye.as_ptr()), 0);
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(2)).unwrap().as_deref(),
        Some("bye")
    );
    recv_thread.join().unwrap();

    // 6. 连续发送多帧：顺序不能乱、不能丢
    const BURST: usize = 200;
    for i in 0..BURST {
        let msg = c(&format!("msg-{i}"));
        assert_eq!(ipc_client_send(handle, msg.as_ptr()), 0);
    }
    for i in 0..BURST {
        let got = take(ipc_server_recv(1, 2000));
        assert_eq!(got.as_deref(), Some(format!("msg-{i}").as_str()));
    }

    // 7. 客户端关闭时，正在阻塞的 recv 要立即被唤醒
    let (tx, rx) = mpsc::channel();
    let blocked = std::thread::spawn(move || {
        let start = Instant::now();
        let got = take(ipc_server_recv(1, 0));
        let _ = tx.send((got, start.elapsed()));
    });
    std::thread::sleep(Duration::from_millis(150));

    let start = Instant::now();
    assert_eq!(ipc_client_close(handle), 0);
    assert_eq!(
        ipc_client_server_id(handle),
        0,
        "close 后不应再查到服务端 id"
    );
    let close_elapsed = start.elapsed();

    let (got, waited) = rx.recv_timeout(Duration::from_secs(3)).unwrap();
    assert!(got.is_none(), "关闭后不该收到数据: {got:?}");
    assert!(
        waited < Duration::from_millis(500),
        "close 没有唤醒阻塞的 recv: {waited:?}"
    );
    assert!(
        close_elapsed < Duration::from_secs(2),
        "close 本身太慢: {close_elapsed:?}"
    );
    blocked.join().unwrap();

    // 7.1 已关闭的连接不应再出现在存活列表里（client_count 仍会算上它）
    assert!(
        alive_ids().is_empty(),
        "已关闭的客户端不应出现在存活列表: {:?}",
        alive_ids()
    );

    // 8. 对端关闭后，阻塞 recv 立即返回 null
    let start = Instant::now();
    assert!(take(ipc_server_recv(1, 0)).is_none());
    assert!(
        start.elapsed() < Duration::from_millis(300),
        "对端关闭后阻塞 recv 没有返回: {:?}",
        start.elapsed()
    );

    // 9. 无效 handle 不应卡住
    let start = Instant::now();
    assert!(take(ipc_client_recv(999_999, 0)).is_none());
    assert!(take(ipc_server_recv(999_999, 0)).is_none());
    assert_eq!(ipc_client_server_id(999_999), 0);
    assert!(start.elapsed() < Duration::from_millis(100));

    // 10. stop 时也要唤醒阻塞中的 recv
    let handle2 = ipc_client_connect(name.as_ptr());
    assert_ne!(handle2, 0);
    assert_eq!(
        ipc_client_server_id(handle2),
        2,
        "第二个连接应拿到服务端分配的 id 2"
    );
    wait_for_client_count(2); // 上一个连接还留在表里，所以是 2

    let (tx, rx) = mpsc::channel();
    let blocked = std::thread::spawn(move || {
        let start = Instant::now();
        let got = take(ipc_server_recv(2, 0));
        let _ = tx.send((got, start.elapsed()));
    });
    std::thread::sleep(Duration::from_millis(150));

    let start = Instant::now();
    assert_eq!(ipc_server_stop(), 0);
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "stop 太慢: {:?}",
        start.elapsed()
    );

    let (got, waited) = rx.recv_timeout(Duration::from_secs(3)).unwrap();
    assert!(got.is_none());
    assert!(
        waited < Duration::from_millis(500),
        "stop 没有唤醒阻塞的 recv: {waited:?}"
    );
    blocked.join().unwrap();

    assert_eq!(ipc_client_close(handle2), 0);
}
