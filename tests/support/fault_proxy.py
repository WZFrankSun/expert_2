"""故障注入用本地 TCP 代理：转发到真实 MySQL，可在 COMMIT 已到达服务端后丢弃其响应并断开客户端。"""
import socket
import threading
import time


class FaultProxy:
    def __init__(self, target_host, target_port):
        self._target = (target_host, target_port)
        self._listener = socket.socket()
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen()
        self.port = self._listener.getsockname()[1]
        self._armed = threading.Event()
        self._stopped = False
        self.commit_dropped = threading.Event()
        self.blocked = threading.Event()   # 置位后停止转发服务端响应，模拟网络停滞
        threading.Thread(target=self._accept, daemon=True).start()

    def arm_drop_commit_response(self):
        """下一次 COMMIT 转发给服务端后，丢弃服务端响应并断开客户端（一次性）。"""
        self.commit_dropped.clear()
        self._armed.set()

    def _accept(self):
        while not self._stopped:
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            server = socket.create_connection(self._target)
            state = {"swallow": False}
            threading.Thread(target=self._client_to_server, args=(client, server, state), daemon=True).start()
            threading.Thread(target=self._server_to_client, args=(client, server, state), daemon=True).start()

    def _client_to_server(self, client, server, state):
        try:
            while data := client.recv(65536):
                if self._armed.is_set() and b"COMMIT" in data:
                    self._armed.clear()
                    state["swallow"] = True
                server.sendall(data)
        except OSError:
            pass
        finally:
            self._close(client, server)

    def _server_to_client(self, client, server, state):
        try:
            while data := server.recv(65536):
                while self.blocked.is_set() and not self._stopped:
                    time.sleep(0.05)
                if state["swallow"]:
                    self.commit_dropped.set()
                    break
                client.sendall(data)
        except OSError:
            pass
        finally:
            self._close(client, server)

    @staticmethod
    def _close(*sockets):
        for s in sockets:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            s.close()

    def stop(self):
        self._stopped = True
        self._listener.close()
