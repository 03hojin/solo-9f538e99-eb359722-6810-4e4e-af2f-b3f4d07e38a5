"""故障注入控制器：仅用于演练“重写切换撞上封存 -> 重试 / 最终失败保留旧点”。

通过页面/API 设定“接下来 N 次捕获尝试强制失败”，封存流程会把它当作
重写切换导致的清单竞争（CollisionError）走重试路径。生产环境可通过
环境变量 ENABLE_FAULT_INJECT=0 关闭相关接口。
"""
import threading

from . import config


class FaultController:
    def __init__(self):
        # 可重入锁：set/reset 在持锁区段内调用 state()
        self._lock = threading.RLock()
        self.capture_fail_remaining = 0
        self.capture_fail_total = 0

    def set_capture_fail_times(self, n: int) -> dict:
        n = max(0, int(n))
        with self._lock:
            self.capture_fail_remaining = n
            self.capture_fail_total += n
            return self.state()

    def maybe_capture_fail(self) -> bool:
        """封存每次捕获前调用；返回 True 表示本次应注入碰撞失败。"""
        with self._lock:
            if self.capture_fail_remaining > 0:
                self.capture_fail_remaining -= 1
                return True
            return False

    def reset(self) -> dict:
        with self._lock:
            self.capture_fail_remaining = 0
            return self.state()

    def state(self) -> dict:
        with self._lock:
            return {
                "enabled": config.ENABLE_FAULT_INJECT,
                "capture_fail_remaining": self.capture_fail_remaining,
                "capture_fail_total": self.capture_fail_total,
            }


faults = FaultController()
