"""“用备份启动独立 Redis 恢复”的受管实例。

页面点击恢复后，把选定恢复点的 aof/ 成品复制到 runtime/recovery/appendonlydir，
启动一个常驻独立 redis-server（固定端口 RECOVERY_PORT，Compose 发布 6390），
页面直接从该实例读回记录展示；也可用 redis-cli 连 localhost:6390 核对。
"""
import json
import threading

from . import aof, config, redis_ops
from .redis_instance import RedisInstance
from .seal import current_backup_id, load_backup_meta


class RecoveryManager:
    def __init__(self):
        self._lock = threading.RLock()
        self.inst: RedisInstance = None
        self.backup_id: str = None
        self.started_at: str = None

    def is_running(self) -> bool:
        return (
            self.inst is not None
            and self.inst.proc is not None
            and self.inst.proc.poll() is None
        )

    def start(self, backup_id: str = None) -> dict:
        with self._lock:
            if self.is_running():
                if backup_id and backup_id != self.backup_id:
                    raise RuntimeError(
                        f"恢复实例已在运行（恢复点 {self.backup_id}），请先停止再切换"
                    )
                return self.status()

            bid = backup_id or current_backup_id()
            if not bid:
                raise RuntimeError("还没有已验证的恢复点，请先封存一个恢复点")
            meta = load_backup_meta(bid)
            if not meta or meta.get("status") != "verified":
                raise RuntimeError(f"恢复点 {bid} 不存在或未通过校验")

            artifact = config.BACKUP_DIR / bid / "aof"
            if not (artifact / aof.MANIFEST_NAME).is_file():
                raise RuntimeError(f"恢复点 {bid} 缺少 AOF 清单与数据文件")

            run_root = config.BACKUP_DIR / "runtime" / "recovery"
            if run_root.exists():
                import shutil
                shutil.rmtree(run_root, ignore_errors=True)
            aof.copy_aof_snapshot(artifact, run_root / "appendonlydir")

            self.inst = RedisInstance(
                run_root,
                port=config.RECOVERY_PORT,
                bind="0.0.0.0",  # 容器内对 0.0.0.0 监听，配合 Compose 端口发布
                log_path=config.BACKUP_DIR / "runtime" / "recovery-redis.log",
            )
            self.inst.start()
            self.backup_id = bid
            from .ledger import now_iso
            self.started_at = now_iso()
            return self.status()

    def stop(self) -> dict:
        with self._lock:
            if self.inst is not None:
                self.inst.stop()
            self.inst = None
            self.backup_id = None
            self.started_at = None
            return {"running": False}

    def status(self) -> dict:
        if not self.is_running():
            return {"running": False, "backup_id": self.backup_id}
        info = self.inst.client.info()
        return {
            "running": True,
            "backup_id": self.backup_id,
            "port": self.inst.port,
            "bind": self.inst.bind,
            "started_at": self.started_at,
            "redis_version": info.get("redis_version"),
            "counter_seq": redis_ops.latest_seq(self.inst.client),
            "record_count": len(redis_ops.read_sample_records(self.inst.client)),
            "cutoff_seq": (load_backup_meta(self.backup_id) or {}).get("cutoff_seq"),
        }

    def records(self) -> list:
        if not self.is_running():
            raise RuntimeError("恢复实例未运行")
        raw = redis_ops.read_sample_records(self.inst.client)
        result = []
        for seq in sorted(raw):
            item = {"seq": seq}
            try:
                item.update(json.loads(raw[seq]))
            except (json.JSONDecodeError, TypeError):
                item["raw"] = raw[seq]
            result.append(item)
        return result


recovery_manager = RecoveryManager()
