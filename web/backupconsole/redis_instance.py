"""以子进程方式启动“独立 Redis 7 实例”。

每个实例使用独立的工作目录（其中是待加载的 appendonlydir）、独立端口与
独立进程，与被备份的线上 Redis（Compose 的 redis 服务 / 本地 6380）完全隔离。
封存流程用它做：原始捕获可加载性校验、截点对齐后的重写固化、恢复点成品的
二次读回校验；恢复页用它启动一个常驻的“恢复实例”。
"""
import os
import socket
import subprocess
import time
from pathlib import Path

import redis

from . import config
from .redis_ops import server_status


class RedisInstanceError(RuntimeError):
    pass


def pick_free_port(bind: str = None) -> int:
    bind = bind or config.INSTANCE_BIND
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind((bind, 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


class RedisInstance:
    def __init__(self, work_dir, port=None, bind=None, log_path=None,
                 server_bin=None, ld_library_path=None):
        self.work_dir = Path(work_dir)
        self.bind = bind or config.INSTANCE_BIND
        self.port = int(port) if port else pick_free_port(self.bind)
        self.log_path = Path(log_path) if log_path else self.work_dir / "redis-instance.log"
        self.server_bin = server_bin or config.REDIS_SERVER_BIN
        self.ld_library_path = (
            config.REDIS_LD_LIBRARY_PATH if ld_library_path is None else ld_library_path
        )
        self.proc: subprocess.Popen = None
        self.client: redis.Redis = None
        self._log_handle = None

    def _child_env(self) -> dict:
        env = os.environ.copy()
        if self.ld_library_path:
            old = env.get("LD_LIBRARY_PATH", "")
            env["LD_LIBRARY_PATH"] = (
                f"{self.ld_library_path}:{old}" if old else self.ld_library_path
            )
        return env

    def _tail_log(self, lines: int = 40) -> str:
        try:
            text = self.log_path.read_text(encoding="utf-8", errors="replace")
            return "\n".join(text.splitlines()[-lines:])
        except OSError:
            return "(日志不可读)"

    def start(self, timeout=None) -> "RedisInstance":
        timeout = timeout or config.INSTANCE_START_TIMEOUT
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_handle = open(self.log_path, "ab")

        args = [
            self.server_bin,
            "--port", str(self.port),
            "--bind", self.bind,
            "--dir", str(self.work_dir),
            # 加载的是 Redis 7 多部分 AOF（work_dir/appendonlydir）
            "--appendonly", "yes",
            "--appenddirname", "appendonlydir",
            "--appendfsync", "everysec",
            "--aof-use-rdb-preamble", "yes",
            "--aof-load-truncated", "yes",
            # 独立实例不产生额外 RDB 快照；AOF 就是它的数据
            "--save", "",
            "--protected-mode", "no",
            "--loglevel", "notice",
            "--daemonize", "no",
        ]
        try:
            self.proc = subprocess.Popen(
                args,
                stdout=self._log_handle,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                env=self._child_env(),
                start_new_session=True,
            )
        except FileNotFoundError as exc:
            raise RedisInstanceError(
                f"找不到 redis-server 可执行文件: {self.server_bin}（请设置 REDIS_SERVER_BIN）"
            ) from exc

        deadline = time.time() + timeout
        last_error = None
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RedisInstanceError(
                    f"独立 Redis 进程提前退出 code={self.proc.returncode}，"
                    f"日志 {self.log_path}:\n{self._tail_log()}"
                )
            try:
                client = redis.Redis(
                    host=self.bind,
                    port=self.port,
                    decode_responses=True,
                    socket_timeout=2,
                    socket_connect_timeout=2,
                )
                if client.ping():
                    self.client = client
                    return self
                client.close()
            except redis.RedisError as exc:
                last_error = exc
            time.sleep(0.25)

        raise RedisInstanceError(
            f"独立 Redis 启动超时（bind={self.bind} port={self.port}）: {last_error}\n"
            f"日志:\n{self._tail_log()}"
        )

    def wait_rewrite_done(self, timeout=None) -> dict:
        timeout = timeout or config.REWRITE_WAIT_TIMEOUT
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc is not None and self.proc.poll() is not None:
                raise RedisInstanceError(
                    f"重写期间独立 Redis 进程退出 code={self.proc.returncode}\n{self._tail_log()}"
                )
            status = server_status(self.client)
            if not status.get("aof_rewrite_in_progress") and not status.get("aof_rewrite_scheduled"):
                return status
            time.sleep(0.4)
        raise RedisInstanceError(f"等待独立实例 AOF 重写完成超时（{timeout}s）")

    def rewrite_and_wait(self, timeout=None) -> dict:
        """在该独立实例上触发 BGREWRITEAOF 并等待清单切换完成。"""
        self.client.bgrewriteaof()
        time.sleep(0.2)  # 让状态位先翻起来
        status = self.wait_rewrite_done(timeout)
        last = status.get("aof_last_bgrewrite_status")
        if last not in (None, "ok"):
            raise RedisInstanceError(f"独立实例 AOF 重写失败: aof_last_bgrewrite_status={last}")
        time.sleep(0.35)  # 等 manifest 换代与文件落盘稳定
        return status

    def stop(self) -> None:
        try:
            if self.client is not None:
                try:
                    self.client.shutdown(nosave=True)
                except redis.RedisError:
                    pass
        finally:
            if self.proc is not None:
                try:
                    self.proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    self.proc.terminate()
                    try:
                        self.proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        self.proc.kill()
                        try:
                            self.proc.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            pass
            if self._log_handle is not None:
                try:
                    self._log_handle.close()
                except OSError:
                    pass
            self.client = None
            self.proc = None
            self._log_handle = None
