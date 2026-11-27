use ipc_bridge::{
    ipc_client_close, ipc_client_connect, ipc_client_recv, ipc_client_send, ipc_free_string,
    ipc_server_client_count, ipc_server_recv, ipc_server_send, ipc_server_start, ipc_server_stop,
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

#[test]
fn recv_timeout_behaviour() {
    let name = c(&format!("rust-ipc-recv-test-{}", std::process::id()));
    assert_eq!(ipc_server_start(name.as_ptr()), 0);

    let handle = ipc_client_connect(name.as_ptr());
    assert_ne!(handle, 0);

    let start = Instant::now();
    while ipc_server_client_count() == 0 && start.elapsed() < Duration::from_secs(2) {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(ipc_server_client_count() > 0, "客户端没有注册到服务端");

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

    // 6. 对端关闭后，阻塞 recv 应立即返回 null，而不是一直卡着
    assert_eq!(ipc_client_close(handle), 0);
    let start = Instant::now();
    assert!(take(ipc_server_recv(1, 0)).is_none());
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "对端关闭后阻塞 recv 没有返回: {:?}",
        start.elapsed()
    );

    // 7. 无效 handle 不应卡住
    let start = Instant::now();
    assert!(take(ipc_client_recv(999_999, 0)).is_none());
    assert!(take(ipc_server_recv(999_999, 0)).is_none());
    assert!(start.elapsed() < Duration::from_millis(100));

    assert_eq!(ipc_server_stop(), 0);
}
