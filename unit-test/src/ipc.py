import ctypes
import platform
import sys
from pathlib import Path

SOCKET_NAME = b"rust-ipc-lib-test"


def load_lib():
    system = platform.system()
    if system == "Linux":
        lib_name = "libipc_bridge.so"
    elif system == "Darwin":
        lib_name = "ipc_bridge.dylib"
    elif system == "Windows":
        lib_name = "ipc_bridge.dll"
    else:
        print(f"不支持的平台: {system}")
        sys.exit(1)

    # 基于当前脚本文件所在目录
    curr_dir = Path(__file__).resolve()
    dll_path = curr_dir.parent.parent.parent / "target" / "release" / lib_name
    print(f'dll path: {dll_path}')
    try:
        lib = ctypes.CDLL(dll_path)
        # ===================== server 函数签名 =====================
        lib.ipc_server_start.argtypes = [ctypes.c_char_p]
        lib.ipc_server_start.restype = ctypes.c_int

        lib.ipc_server_stop.argtypes = []
        lib.ipc_server_stop.restype = ctypes.c_int

        lib.ipc_server_send.argtypes = [ctypes.c_uint64, ctypes.c_char_p]
        lib.ipc_server_send.restype = ctypes.c_int

        lib.ipc_server_recv.argtypes = [ctypes.c_uint64, ctypes.c_uint32]
        lib.ipc_server_recv.restype = ctypes.c_void_p

        lib.ipc_server_client_count.argtypes = []
        lib.ipc_server_client_count.restype = ctypes.c_uint64

        lib.ipc_alive_client_ids.argtypes = [ctypes.POINTER(ctypes.c_uint64)]
        lib.ipc_alive_client_ids.restype = ctypes.POINTER(ctypes.c_uint64)

        lib.ipc_free_client_id_list.argtypes = [
            ctypes.POINTER(ctypes.c_uint64), ctypes.c_uint64]
        lib.ipc_free_client_id_list.restype = None

        lib.ipc_free_string.argtypes = [ctypes.c_void_p]
        lib.ipc_free_string.restype = None

        # ===================== client 函数签名 =====================
        lib.ipc_client_connect.argtypes = [ctypes.c_char_p]
        lib.ipc_client_connect.restype = ctypes.c_uint64

        lib.ipc_client_server_id.argtypes = [ctypes.c_uint64]
        lib.ipc_client_server_id.restype = ctypes.c_uint64

        lib.ipc_client_send.argtypes = [ctypes.c_uint64, ctypes.c_char_p]
        lib.ipc_client_send.restype = ctypes.c_int

        lib.ipc_client_recv.argtypes = [ctypes.c_uint64, ctypes.c_uint32]
        lib.ipc_client_recv.restype = ctypes.c_void_p

        lib.ipc_client_close.argtypes = [ctypes.c_uint64]
        lib.ipc_client_close.restype = ctypes.c_int

        lib.ipc_free_string.argtypes = [ctypes.c_void_p]
        lib.ipc_free_string.restype = None

        return lib
    except OSError as e:
        print(f"加载 DLL 失败: {e}")
        sys.exit(1)


def get_alive_clients(lib):
    """返回当前存活客户端 id 列表；没有存活客户端或出错时返回空列表。"""
    count = ctypes.c_uint64(0)
    ids_ptr = lib.ipc_alive_client_ids(ctypes.byref(count))
    if not ids_ptr:
        return []
    try:
        # ids_ptr 是 POINTER(c_uint64)，可以直接下标访问
        return [ids_ptr[i] for i in range(count.value)]
    finally:
        # 必须用 ipc_free_client_id_list 释放，且长度要和拿到的 count 一致
        lib.ipc_free_client_id_list(ids_ptr, count.value)
