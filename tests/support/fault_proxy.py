"""故障注入用本地 TCP 代理：转发到真实 MySQL，可在指定语句或其事务的 COMMIT 处断开，也可整体断网。

按报文内容定位时连接必须是明文（ConnectParams.ssl_disabled=True）。
"""
import re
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
        self._rule = None
        self.fired = threading.Event()     # break_at 设定的断点已触发
        self._stopped = False
        self.commit_dropped = threading.Event()
        self.blocked = threading.Event()   # 置位后停止转发服务端响应，模拟网络停滞
        self._down = False
        self._pairs = set()
        threading.Thread(target=self._accept, daemon=True).start()

    def arm_drop_commit_response(self):
        """下一次 COMMIT 转发给服务端后，丢弃服务端响应并断开客户端（一次性）。"""
        self.commit_dropped.clear()
        self._armed.set()

    def break_at(self, statement, *, commit, deliver):
        """在匹配 statement（bytes 正则）的语句处断开连接，只触发一次。

        commit=True 时改为在该语句所在事务的 COMMIT 处断开。
        deliver=False：请求不转发，服务端随断连回滚；deliver=True：服务端已执行，只是响应丢失。
        """
        self.fired.clear()
        self._rule = re.compile(statement), commit, deliver

    def _breaks(self, data, state):
        """返回 None 表示正常转发，否则返回 deliver。"""
        rule = self._rule
        if rule is None:
            return None
        statement, commit, deliver = rule
        if statement.search(data):
            state["matched"] = True
        elif b"ROLLBACK" in data:
            state["matched"] = False
        if not state["matched"] or commit and b"COMMIT" not in data:
            return None
        self._rule = None
        self.fired.set()
        return deliver

    def cut(self):
        """断开全部现有连接，并拒绝新连接，直到 restore()，模拟数据库不可用。"""
        self._down = True
        for pair in list(self._pairs):
            self._close(*pair)

    def restore(self):
        self._down = False

    def _accept(self):
        while not self._stopped:
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            if self._down:
                client.close()
                continue
            server = socket.create_connection(self._target)
            self._pairs.add((client, server))
            state = {"swallow": False, "matched": False}
            threading.Thread(target=self._client_to_server, args=(client, server, state), daemon=True).start()
            threading.Thread(target=self._server_to_client, args=(client, server, state), daemon=True).start()

    def _client_to_server(self, client, server, state):
        try:
            while data := client.recv(65536):
                if self._armed.is_set() and b"COMMIT" in data:
                    self._armed.clear()
                    state["swallow"] = True
                deliver = self._breaks(data, state)
                if deliver is False:
                    break
                state["swallow"] = state["swallow"] or deliver is True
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

    def _close(self, *sockets):
        self._pairs.discard(sockets)
        for s in sockets:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            s.close()

    def stop(self):
        self._stopped = True
        self._listener.close()
