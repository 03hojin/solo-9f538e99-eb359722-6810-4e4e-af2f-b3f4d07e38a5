"""“用备份启动独立 Redis 恢复”的受管实例。

页面点击恢复后，把选定恢复点的 ``aof/`` 成品准备到本轮工作目录
``backups/runtime/recovery/``（Redis 的 --dir，其中是 appendonlydir），
启动一个常驻独立 redis-server（固定端口 RECOVERY_PORT，Compose 发布 6390），
页面直接从该实例读回记录展示；也可用 redis-cli 连 localhost:6390 读写核对。

准备策略（见 :func:`backupconsole.aof.prepare_recovery_workspace`）：
- 同一卷上的基础 RDB（*.base.rdb，归档后不可变）优先**硬链接复用**，
  不再为每次恢复完整复制一份大 RDB；硬链接不可用/跨卷时自动完整复制。
- 清单与增量 AOF 始终私有复制：演练写入会追加 incr、BGREWRITEAOF 会
  换代清单，这些变更只留在本轮工作区，归档清单与数据文件保持原字节。
- 准备或启动失败时停止半成品进程并删除本轮工作区，错误原因经 API 返回，
  页面提示后可直接重试。
- 停止后再次用同一点启动会重新从归档成品准备，仍读回原截点。
"""
import json
import shutil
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
        # 最近一次成功准备的字节统计（随 /api/recovery/status 展示）
        self.prepare_info: dict = None
        self.run_root = config.BACKUP_DIR / "runtime" / "recovery"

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

            aof_work = self.run_root / "appendonlydir"
            inst = None
            try:
                # 新一轮准备：先清掉上一轮工作区（上一轮演练产生的 AOF 变更
                # 只属于上一轮；归档点始终未被改动）。
                if self.run_root.exists():
                    shutil.rmtree(self.run_root, ignore_errors=True)
                self.run_root.mkdir(parents=True, exist_ok=True)

                # 同卷硬链接复用基础 RDB；清单/增量 AOF 私有复制；
                # 返回本次实际复制/共享的字节统计。
                prep = aof.prepare_recovery_workspace(
                    artifact,
                    aof_work,
                    share_base=config.RECOVERY_SHARE_BASE_RDB,
                )

                inst = RedisInstance(
                    self.run_root,
                    port=config.RECOVERY_PORT,
                    bind="0.0.0.0",  # 容器内对 0.0.0.0 监听，配合 Compose 端口发布
                    log_path=config.BACKUP_DIR / "runtime" / "recovery-redis.log",
                )
                inst.start()
            except Exception as exc:
                # 准备或启动失败：回收半成品进程并清理本轮工作区，保证可重试。
                if inst is not None:
                    try:
                        inst.stop()
                    except Exception:
                        pass
                self.inst = None
                self.backup_id = None
                self.started_at = None
                self.prepare_info = None
                shutil.rmtree(self.run_root, ignore_errors=True)
                raise RuntimeError(
                    f"恢复准备或启动失败（恢复点 {bid}）：{type(exc).__name__}: {exc}；"
                    f"本轮工作区 {self.run_root} 已清理，归档恢复点文件未受影响，请排查后重试"
                ) from exc

            self.inst = inst
            self.backup_id = bid
            self.prepare_info = prep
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
            # 注意：不删除 run_root —— 演练写入与 BGREWRITEAOF 产生的 AOF
            # 变更按需求保留在工作区；下次启动同一恢复点时会重新从归档准备。
            self.prepare_info = None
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
            "workspace": str(self.run_root),
            "prepare": self.prepare_info,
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
