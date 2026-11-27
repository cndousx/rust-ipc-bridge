# -*- coding: utf-8 -*-

import ctypes
import sys
import threading
import time
from datetime import datetime

from ipc import load_lib, get_alive_clients, SOCKET_NAME


# ===================== server 主逻辑 =====================

def server(stop_event):
    print("[Python Server] 正在启动服务端...")
    lib = load_lib()
    ret = lib.ipc_server_start(SOCKET_NAME)
    if ret != 0:
        print(f"[Python Server] 启动失败，错误码: {ret}")
        sys.exit(1)

    print("[Python Server] 服务端启动成功！")
    print("[Python Server] 等待客户端连接... (按 Ctrl+C 退出)\n")

    try:
        last_seen = (0, [])
        timeout_ms = 5000
        while not stop_event.is_set():
            count = lib.ipc_server_client_count()
            # 存活 id 列表
            alive_ids = get_alive_clients(lib)
            if (count, alive_ids) != last_seen:
                print(f"[Python Server] 当前客户端数量: {count}, 存活 id: {alive_ids}")
                last_seen = (count, alive_ids)

            for client_id in alive_ids:
                # 第二个参数是超时（毫秒）：0 = 一直阻塞，>0 = 最多等待这么久
                ptr = lib.ipc_server_recv(client_id, timeout_ms)

                ct = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

                if ptr:
                    msg = ctypes.cast(ptr, ctypes.c_char_p).value
                    if msg:
                        msg = msg.decode("utf-8", errors="ignore")
                        print(
                            f"[{ct}][Python Server] 收到来自客户端[{client_id}]的消息: {msg}")
                        # 回复
                        reply = f"[{ct}]Echo from Python Server: {msg}".encode(
                            "utf-8")
                        lib.ipc_server_send(client_id, reply)
                    else:

                        print(f"[{ct}] [{client_id}]消息, msg = {msg}")
                else:
                    print(f"[{ct}] 没有[{client_id}]消息, ptr = {ptr}")
                    lib.ipc_free_string(ptr)

            time.sleep(0.3)
            if stop_event.wait(timeout=1.0):
                print("\n[Python Server] 收到停止信号，清理资源后退出")
                print("[Python Server] 正在停止服务端...")
                lib.ipc_server_stop()
                print("[Python Server] 已退出")
                break
    except KeyboardInterrupt:
        print("\n[Python Server] 正在停止服务端...")
        lib.ipc_server_stop()
        print("[Python Server] 已退出")


if __name__ == "__main__":
    server(stop_event=threading.Event())
