# Rust 封装IPC方便其他语言复用

## 单测

1. 编译生成动态链接库`cargo build --release`

2. 测试脚本里使用的是相对路径，要`cd`到`python`文件夹执行测试脚本:`uv run same_process.py`

## 存活客户端列表

```c
uint64_t count = 0;
uint64_t *ids = ipc_alive_client_ids(&count);
// ids 非 NULL 时：ids[0..count) 为存活客户端 id（升序）
ipc_free_client_id_list(ids, count);
```

- 只返回读线程尚未检测到关闭的连接；对端已断开但读线程还没标记的连接不会出现。
- 没有存活客户端、服务端未启动或参数为 `NULL` 时返回 `NULL`，同时 `count` 置 0。
- 返回的数组由库分配，必须用 `ipc_free_client_id_list` 释放（不是 `ipc_free_string`）。

## 获取服务端分配的客户端 id

连接建立时，服务端会先发一帧 8 字节（`u64` 小端）的握手帧，内容是服务端为这条连接分配的 id。
`ipc_client_connect` 会在启动读线程前同步消费掉这一帧，所以它不会出现在 `ipc_client_recv` 的结果里。

```c
uint64_t handle = ipc_client_connect(name);
if (handle != 0) {
    uint64_t server_id = ipc_client_server_id(handle);
    // server_id > 0；handle 无效或已 close 时返回 0
}
```

- 服务端 id 从 1 开始递增，用于 `ipc_server_send` / `ipc_server_recv` / `ipc_alive_client_ids`。
- 返回的 handle 仍是客户端本地句柄，`ipc_client_send` / `ipc_client_recv` / `ipc_client_close` 继续用它。
- 握手帧由服务端在把连接注册进客户端表之前发出，因此业务消息不会插到它前面。

## 重复连接

同一个进程内对同一个服务端名字重复调用 `ipc_client_connect`：

- 之前的连接还没有 `ipc_client_close`：直接返回原 handle，不会在服务端新建 id；
- 之前的连接已经 `ipc_client_close`，或已被对端关闭：清理旧句柄并重新建立连接，服务端分配新的 id。

并发的同名 `connect` 会被串行化，最终也只会保留一条连接。

## 接收超时

`ipc_server_recv(client_id, timeout_ms)` / `ipc_client_recv(handle, timeout_ms)` ：

- `timeout_ms == 0`：一直阻塞，直到收到完整一帧或连接结束（条件变量等待，不占 CPU）
- `timeout_ms > 0`：最多等待 `timeout_ms` 毫秒；期间收到完整一帧就立即返回

返回指针非 `null` 表示收到完整消息（用 `ipc_free_string` 释放）；返回 `null` 表示等待超时、连接已结束（对端关闭 / 本地 close / stop）、句柄无效或出错。

## 接收模型：读线程 + 帧队列

`recv` 不直接读 socket，而是从内存队列里取帧；真正的读 socket 由每个连接自己的**读线程**完成。这样 `timeout_ms` 为 0 和非 0 都只需要在条件变量上等，既不轮询也不自旋。

### 1. 整体结构

```mermaid
flowchart LR
    subgraph OS["内核"]
        PIPE[("命名管道 / Unix socket<br/>内核缓冲")]
    end

    subgraph RD["读线程 ipc-reader-N<br/>(每连接一个)"]
        R["stream.read()<br/>阻塞等待"]
        SPLIT["try_pop_frame<br/>按长度前缀拆帧"]
        ACC[["半包累积 acc"]]
        PUSH["入队<br/>(队满则等待)"]
    end

    Q[("FrameQueue<br/>VecDeque + bytes<br/>Mutex")]
    CV{{"Condvar<br/>frame_cv / space_cv"}}

    subgraph CALLER["业务线程"]
        RECV["ipc_*_recv"]
        SEND["ipc_*_send"]
    end

    PIPE -->|"有数据，内核唤醒"| R
    R -->|"n 字节"| ACC
    ACC --> SPLIT
    SPLIT -->|"完整帧"| PUSH
    PUSH --> Q
    PUSH -->|"notify_all"| CV
    RECV -->|"pop_front"| Q
    RECV -->|"队列空时等待"| CV
    CV -->|"有帧 / closed"| RECV
    SEND -->|"写句柄"| PIPE
```

对应源码：

| 文件                | 内容                                                               |
| ------------------- | ------------------------------------------------------------------ |
| `src/ipc/frame.rs`  | 读线程 `spawn_reader` / `read_loop`、`recv_frame`、`try_pop_frame` |
| `src/ipc/state.rs`  | `FrameQueue`、`ConnShared`、`ClientConn` 及关闭流程                |
| `src/ipc/cancel.rs` | 平台相关的“打断阻塞读”                                             |

### 2. 读线程循环

```mermaid
flowchart TD
    A["read() 阻塞"] --> B{"读取结果"}
    B -->|"n > 0"| C["追加到半包缓冲 acc"]
    B -->|"0（对端关闭）"| Z["标记 closed<br/>唤醒所有 recv<br/>退出线程"]
    B -->|"WouldBlock / TimedOut"| D{"closed?"}
    D -->|"是"| Z
    D -->|"否"| A
    B -->|"其他错误"| Z

    C --> E["循环 try_pop_frame<br/>取出所有完整帧"]
    E --> F{"队列已满?<br/>1024 帧 或 16MB"}
    F -->|"是"| G["space_cv.wait<br/>(背压)"]
    G --> F
    F -->|"否"| H["入队<br/>frame_cv.notify_all"]
    H --> A
```

要点：

- 一次 `read` 可能包含多帧（粘包），也可能只有半帧；半包留在读线程自己的 `acc` 里，不跨线程共享。
- 队列满时读线程停在 `space_cv` 上，不再从内核读 → 内核缓冲写满 → 对端 `send` 变慢或阻塞，形成背压。
- 读线程无论正常退出、对端关闭、读错误还是 panic，都会：`closed = true` → 唤醒所有 `recv` → 关闭读句柄 → `reader_done = true`。

### 3. recv 逻辑

```mermaid
flowchart TD
    A["recv(handle, timeout_ms)"] --> B["锁住帧队列"]
    B --> C{"队列里有帧?"}
    C -->|"是"| D["pop 一帧<br/>space_cv.notify_one<br/>返回数据"]
    C -->|"否"| E{"closed?"}
    E -->|"是"| F["返回 null"]
    E -->|"否"| G{"timeout_ms"}
    G -->|"0"| H["frame_cv.wait()<br/>系统级等待"]
    G -->|"大于 0"| I["frame_cv.wait_timeout(剩余时间)"]
    H --> C
    I -->|"到时间"| J["返回 null"]
    I -->|"被唤醒"| C
```

- 超时按**总时长**计算：每次被虚假唤醒后用剩余时间重新等，不会被重置。
- 对端关闭前已经入队的帧会先被取完，再返回 `null`，不会丢消息。
- 多个线程可以同时 `recv` 同一个连接，谁先抢到队列锁谁取一帧。

### 4. 关闭 / 停止

```mermaid
sequenceDiagram
    participant U as 业务线程
    participant C as ClientConn
    participant R as 读线程
    participant K as 内核

    U->>C: ipc_*_close / ipc_server_stop
    C->>C: queue.closed = true
    C-->>U: frame_cv.notify_all
    Note over U: 所有阻塞中的 recv 立即返回 null
    alt Windows
        C->>K: CancelIoEx(读句柄)
        K-->>R: read 返回 ERROR_OPERATION_ABORTED
    else Unix
        Note over R: 最多等一个读超时(200ms)<br/>read 返回后看到 closed
    end
    R->>R: 关闭读句柄，reader_done = true
    C->>R: join（最多等 1s，超时则 detach）
```

`close` / `stop` 返回时，读线程已经退出并释放读句柄（最多等 1s，极端情况才 detach），随后写句柄随连接对象释放，对端能看到连接断开。

### 5. 平台差异

|              | Windows                                                                     | Unix                              |
| ------------ | --------------------------------------------------------------------------- | --------------------------------- |
| 阻塞读       | interprocess 内部用 `ReadFileEx` + `SleepEx(INFINITE)`                      | 阻塞 `read(2)`                    |
| 打断阻塞读   | `CancelIoEx`（通过 `Stream::NamedPipe(..).inner().as_raw_handle()` 拿句柄） | 读超时 200ms 后检查 `closed` 标志 |
| 空闲时的唤醒 | 只有数据到达 / 连接关闭                                                     | 每 200ms 一次，仅用于检查关闭标志 |

Unix 没有公开的 fd 可以 `shutdown`，所以用一个很长的读超时来保证 `close` 能及时生效；这不是数据轮询，数据到达时仍然由内核立即唤醒。

### 6. 开销与行为变化

- **线程**：每个连接 1 个读线程，栈 128KB；连接数上千时建议换成 `epoll`/`IOCP` 或 async 版本。
- **内存**：队列最多缓存 1024 帧 / 16MB，超出后读线程暂停读取。
- **CPU**：阻塞 `recv` 和读线程等待都是系统级等待，实测阻塞 3 秒进程 CPU 增加 0.0ms。
- **send 变成阻塞写**：底层管道阻塞模式是读写共享的，对端不收、缓冲区满时 `send` 会等待（正常小消息不受影响）。
- **预读**：数据会被读线程提前从内核搬到内存队列，`recv` 只负责取。

## 长度前缀协议示意

1. 单帧结构

| 偏移 | 0..3          | 4 .. 4+len-1   |
| ---- | ------------- | -------------- |
| 含义 | 长度 (u32LE)  | payload 正文   |
| 示例 | `0B 00 00 00` | `Hello\nWorld` |

> 连接建立后的第一帧由服务端主动发送，payload 是 8 字节的服务端 id（握手帧），仅用于
> `ipc_client_server_id`；客户端 `connect` 会在启动读线程前把它消费掉。

2. 发送 / 接收流程

```mermaid
sequenceDiagram
    participant C as 发送端
    participant K as 内核缓冲区
    participant S as 接收端 recv_buf

    C->>K: write 长度(4字节)
    C->>K: write payload
    C->>K: flush

    S->>K: read（可能多次）
    K-->>S: 追加到 recv_buf
    Note over S: try_pop_frame
    alt 数据不够
        S-->>S: 返回空，继续等
    else 凑齐一帧
        S-->>S: 取出完整消息
    end
```

3. 两帧、分三次读完（半包 + 粘包）

```mermaid
flowchart TB
    subgraph 发送字节流
        F1["帧1: len=2 + Hi"]
        F2["帧2: len=11 + Hello\\nWorld"]
        F1 --- F2
    end

    subgraph 第1次read
        R1["读到: 帧1完整 + 帧2长度的前2字节"]
        R1 --> P1["pop 出 Hi"]
        P1 --> B1["buf 剩余: 半个长度字段"]
    end

    subgraph 第2次read
        R2["读到: 长度剩余2字节 + 正文前5字节"]
        R2 --> B2["仍凑不齐帧2 → 返回空"]
    end

    subgraph 第3次read
        R3["读到: 正文剩余6字节"]
        R3 --> P2["pop 出 Hello\nWorld"]
    end

    发送字节流 --> 第1次read --> 第2次read --> 第3次read
```

4. try_pop_frame 判断逻辑

```mermaid
flowchart TD
    A[recv_buf] --> B{长度 ≥ 4?}
    B -->|否| Z1[返回 None<br/>半包：长度未齐]
    B -->|是| C[解析 len = u32LE]
    C --> D{len 合法?<br/>如 ≤ 16MB}
    D -->|否| E[清空 buf / 报错]
    D -->|是| F{buf.len ≥ 4+len?}
    F -->|否| Z2[返回 None<br/>半包：正文未齐]
    F -->|是| G[去掉 4 字节长度]
    G --> H[取出 len 字节 payload]
    H --> I[返回完整一帧]
```
