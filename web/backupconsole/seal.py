"""封存恢复点编排。

关键不变量：
1. 截点 N = 取样时刻线上 ``sample:seq`` 的最新已确认序号（追加脚本原子 INCR）。
2. 捕获阶段复制线上 MP-AOF 目录（清单 + 数据文件），并立刻用独立 Redis 启动
   原始捕获做端到端加载校验；撞上重写切换（清单换代/文件消失/撕裂尾部）时
   按 SEAL_MAX_ATTEMPTS 重试。
3. 封存期间线上继续接受写入；捕获到的状态可能含 N 之后的记录。我们在
   *隔离实例* 中删除 N 之后的越界记录并把计数器回退到 N，再由该隔离实例
   自己 BGREWRITEAOF，产出“恰好止于截点”的规范 AOF 成品（清单+base+incr）。
4. 用成品再启动一个全新独立 Redis，断言序号集合恰好是 1..N 且载荷与
   Flask 回执台账逐字节一致，才把 ``backups/current`` 原子切换到新点。
5. 任何阶段最终失败都不触碰 current 符号链接 —— 上一个可用恢复点原样保留。
"""
import json
import os
import shutil
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Optional

from . import aof, config, redis_ops
from .faults import faults
from .ledger import Ledger, now_iso
from .redis_instance import RedisInstance


class SealError(RuntimeError):
    pass


def write_json_atomic(path: Path, payload: dict) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp-{os.getpid()}-{uuid.uuid4().hex[:6]}")
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


@dataclass
class SealJob:
    seal_id: str
    created_at: str
    status: str = "queued"  # queued | running | succeeded | failed
    phase: str = "queued"
    cutoff: Optional[int] = None
    attempt: int = 0
    attempts_total: int = config.SEAL_MAX_ATTEMPTS
    events: list = field(default_factory=list)
    error: Optional[str] = None
    started_at: Optional[str] = None
    finished_at: Optional[str] = None
    result: Optional[dict] = None
    backup_dir: Optional[str] = None
    log_path: Optional[str] = None

    def emit(self, phase: str, message: str, level: str = "info", **extra) -> dict:
        event = {
            "ts": now_iso(),
            "phase": phase,
            "level": level,  # info | ok | warn | error
            "message": message,
        }
        if self.attempt:
            event["attempt"] = self.attempt
        for key, value in extra.items():
            if value is not None:
                event[key] = value
        self.events.append(event)
        if self.log_path:
            try:
                Path(self.log_path).parent.mkdir(parents=True, exist_ok=True)
                with open(self.log_path, "a", encoding="utf-8") as handle:
                    handle.write(json.dumps(event, ensure_ascii=False) + "\n")
            except OSError:
                pass
        return event

    def to_dict(self) -> dict:
        return dict(self.__dict__)


class SealManager:
    """进程内封存任务表（单 worker gunicorn 下线程即可）。"""

    def __init__(self, ledger: Ledger):
        self.ledger = ledger
        self._jobs: dict[str, SealJob] = {}
        self._order = deque(maxlen=100)
        self._lock = threading.RLock()
        self._active_id: Optional[str] = None

    def start_seal(self):
        """返回 (seal_id, conflict_seal_id)；已有运行中任务时 conflict 非空。"""
        with self._lock:
            if self._active_id:
                active = self._jobs.get(self._active_id)
                if active is not None and active.status == "running":
                    return None, self._active_id
            seal_id = datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:6]
            job = SealJob(seal_id=seal_id, created_at=now_iso())
            self._jobs[seal_id] = job
            self._order.append(seal_id)
            self._active_id = seal_id

        thread = threading.Thread(
            target=self._run_job, args=(job,), daemon=True, name=f"seal-{seal_id}"
        )
        thread.start()
        return seal_id, None

    def _run_job(self, job: SealJob) -> None:
        try:
            execute_seal(job, self.ledger)
        except Exception as exc:  # 安全网：正常流程内部已兜底
            job.status = "failed"
            job.phase = "failed"
            job.error = f"{type(exc).__name__}: {exc}"
            job.finished_at = now_iso()
            job.emit("failed", job.error, level="error")
        finally:
            with self._lock:
                if self._active_id == job.seal_id:
                    self._active_id = None

    def get_job(self, seal_id: str) -> Optional[SealJob]:
        return self._jobs.get(seal_id)

    def active_job(self) -> Optional[SealJob]:
        with self._lock:
            if self._active_id:
                return self._jobs.get(self._active_id)
        return None

    def list_jobs(self, limit: int = 30) -> list:
        with self._lock:
            ids = list(self._order)[-limit:][::-1]
            return [self._jobs[sid].to_dict() for sid in ids if sid in self._jobs]


# ---------------------------------------------------------------------------
# 恢复点目录 / current 指针
# ---------------------------------------------------------------------------

_SEAL_ID_RE = __import__("re").compile(r"^[A-Za-z0-9_-]{6,64}$")


def valid_backup_id(backup_id: str) -> bool:
    return bool(backup_id and _SEAL_ID_RE.match(backup_id))


def backup_dir_for(backup_id: str) -> Path:
    if not valid_backup_id(backup_id):
        raise SealError(f"非法恢复点 ID: {backup_id!r}")
    return config.BACKUP_DIR / backup_id


def load_backup_meta(backup_id: str) -> Optional[dict]:
    meta_path = backup_dir_for(backup_id) / "backup.json"
    if not meta_path.is_file():
        return None
    with open(meta_path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def list_recovery_points() -> list:
    points = []
    if not config.BACKUP_DIR.exists():
        return points
    for child in config.BACKUP_DIR.iterdir():
        # current 是指向恢复点目录的符号链接，不能当成一个独立恢复点
        if child.is_symlink() or not child.is_dir():
            continue
        if not valid_backup_id(child.name):
            continue
        meta_path = child / "backup.json"
        if not meta_path.is_file():
            continue
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if meta.get("status") != "verified":
            continue
        meta["size_bytes"] = sum(f.get("size", 0) for f in meta.get("files", []))
        points.append(meta)
    points.sort(key=lambda m: m.get("created_at", ""), reverse=True)
    return points


def current_backup_id() -> Optional[str]:
    """current 是指向恢复点目录的相对符号链接；另有 pointer json 兜底。"""
    current = config.BACKUP_DIR / "current"
    try:
        target = os.readlink(current)
        bid = Path(target).name
        if valid_backup_id(bid) and (config.BACKUP_DIR / bid / "backup.json").is_file():
            return bid
    except OSError:
        pass
    pointer = config.BACKUP_DIR / "current-pointer.json"
    try:
        data = json.loads(pointer.read_text(encoding="utf-8"))
        bid = data.get("backup_id")
        if valid_backup_id(bid):
            return bid
    except (OSError, json.JSONDecodeError):
        pass
    return None


def promote_current(seal_id: str) -> None:
    """原子切换 current 符号链接到新恢复点（rename 覆盖 symlink 本身）。"""
    current = config.BACKUP_DIR / "current"
    tmp_link = config.BACKUP_DIR / f".current.tmp.{os.getpid()}.{uuid.uuid4().hex[:6]}"
    if tmp_link.is_symlink() or tmp_link.exists():
        tmp_link.unlink()
    tmp_link.symlink_to(seal_id)  # 相对目标：与 current 同在 BACKUP_DIR
    os.replace(tmp_link, current)
    write_json_atomic(
        config.BACKUP_DIR / "current-pointer.json",
        {"backup_id": seal_id, "updated_at": now_iso()},
    )


# ---------------------------------------------------------------------------
# 独立 Redis 成品校验（封存末段与页面“校验”按钮共用）
# ---------------------------------------------------------------------------

def verify_backup_artifact(artifact_dir, cutoff: int, ledger: Ledger, log_dir, tag: str) -> dict:
    """用 artifact_dir 中的 MP-AOF 启动全新独立 Redis，校验恰好截点前缀 + 台账一致。"""
    artifact_dir = Path(artifact_dir)
    log_dir = Path(log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    vroot = config.BACKUP_DIR / "work" / f"verify-{tag}-{uuid.uuid4().hex[:8]}"
    inst = None
    try:
        vroot.mkdir(parents=True, exist_ok=True)
        aof.copy_aof_snapshot(artifact_dir, vroot / "appendonlydir")
        inst = RedisInstance(vroot, log_path=log_dir / f"verify-{tag}.log")
        inst.start()

        records = redis_ops.read_sample_records(inst.client)
        seqs = sorted(records)
        cutoff = int(cutoff)
        expected = list(range(1, cutoff + 1))
        problems = []

        if seqs != expected:
            missing = [s for s in expected if s not in records][:10]
            extra = [s for s in seqs if s < 1 or s > cutoff][:10]
            problems.append(
                f"序号集合不恰好等于 1..{cutoff}（期望 {cutoff} 条，实际 {len(seqs)} 条；"
                f"缺失 {missing}；越界 {extra}）"
            )

        payloads = ledger.payloads_up_to(cutoff)
        missing_ledger = [s for s in expected if s not in payloads][:10]
        if missing_ledger:
            problems.append(f"Flask 回执台账缺少序号 {missing_ledger}")
        mismatches = [
            s for s in expected
            if s in records and s in payloads and records[s] != payloads[s]
        ][:10]
        if mismatches:
            problems.append(f"恢复载荷与写入回执不一致的序号: {mismatches}")

        counter = redis_ops.latest_seq(inst.client)
        if counter != cutoff:
            problems.append(f"计数器 sample:seq={counter} 与截点 {cutoff} 不一致")

        return {
            "ok": not problems,
            "cutoff": cutoff,
            "record_count": len(seqs),
            "seqs": seqs,
            "counter": counter,
            "problems": problems,
            "redis_version": inst.client.info().get("redis_version"),
            "port": inst.port,
        }
    finally:
        if inst is not None:
            inst.stop()
        shutil.rmtree(vroot, ignore_errors=True)


# ---------------------------------------------------------------------------
# 封存主流程
# ---------------------------------------------------------------------------

def execute_seal(job: SealJob, ledger: Ledger) -> None:
    bd = config.BACKUP_DIR / job.seal_id
    (bd / "logs").mkdir(parents=True, exist_ok=True)
    job.backup_dir = str(bd)
    job.log_path = str(bd / "logs" / "seal.log")
    job.status = "running"
    job.phase = "sample"
    job.started_at = now_iso()
    ledger.record_seal(job.seal_id, None, "running", job.created_at)

    work_root = config.BACKUP_DIR / "work" / job.seal_id
    capture_dir = bd / "capture"
    stage = None
    live = None

    try:
        live = redis_ops.make_client()
        if not redis_ops.ping(live):
            raise SealError("无法连接线上 Redis（REDIS_HOST/PORT 配置或服务状态异常）")
        redis_version = live.info().get("redis_version")

        # 1) 取样：最新已确认序号
        cutoff = redis_ops.latest_seq(live)
        job.cutoff = cutoff
        job.emit(
            "sample",
            f"取样完成：以最新已确认序号 N={cutoff} 为截点；N 之后的写入不进入本恢复点",
        )
        if cutoff == 0:
            job.emit("sample", "当前没有样例记录，将封存一个空的 AOF 恢复点", level="warn")

        # 2) 捕获 + 碰撞重试
        cap_meta = None
        raw_records = None
        last_error = None
        for attempt in range(1, config.SEAL_MAX_ATTEMPTS + 1):
            job.attempt = attempt
            job.phase = "capture"
            try:
                job.emit(
                    "capture",
                    f"第 {attempt}/{config.SEAL_MAX_ATTEMPTS} 次复制线上 AOF 清单与数据文件 "
                    f"（{config.LIVE_AOF_DIR}）",
                )
                if config.CAPTURE_DELAY_MS > 0:
                    time.sleep(config.CAPTURE_DELAY_MS / 1000.0)
                if faults.maybe_capture_fail():
                    raise aof.CollisionError(
                        "故障注入：重写切换瞬间清单与数据文件代次不一致"
                    )

                if capture_dir.exists():
                    shutil.rmtree(capture_dir)
                cap_meta = aof.copy_aof_snapshot(config.LIVE_AOF_DIR, capture_dir)
                job.emit(
                    "capture",
                    f"复制并自检通过：{cap_meta['manifest']} + {len(cap_meta['files'])} 个数据文件",
                    files=[cap_meta["manifest"]] + [f["name"] for f in cap_meta["files"]],
                    total_bytes=sum(f["size"] for f in cap_meta["files"]),
                )

                # 端到端：用独立 Redis 启动原始捕获
                stage_root = work_root / "stage"
                if stage_root.exists():
                    shutil.rmtree(stage_root)
                aof.copy_aof_snapshot(capture_dir, stage_root / "appendonlydir")
                stage = RedisInstance(stage_root, log_path=bd / "logs" / f"stage-redis.{attempt}.log")
                stage.start()
                raw_records = redis_ops.read_sample_records(stage.client)
                raw_max = max(raw_records, default=0)
                job.emit(
                    "stage",
                    f"原始捕获在独立 Redis（127.0.0.1:{stage.port}）加载成功："
                    f"样例记录 {len(raw_records)} 条，最大序号 {raw_max}",
                    level="ok",
                )

                missing = [s for s in range(1, cutoff + 1) if s not in raw_records]
                if missing:
                    raise aof.CollisionError(
                        f"捕获内容缺少截点内记录 {missing[:10]}（疑似撕裂 AOF 尾部或切换竞争）"
                    )
                break  # 本次捕获可用，复用该隔离实例进入对齐阶段

            except Exception as exc:  # 碰撞/损坏/启动失败均重试
                last_error = exc
                if stage is not None:
                    stage.stop()
                    stage = None
                if attempt < config.SEAL_MAX_ATTEMPTS:
                    delay = min(0.3 * (2 ** (attempt - 1)), 1.6)
                    job.emit(
                        "retry",
                        f"第 {attempt} 次捕获未通过：{type(exc).__name__}: {exc}；"
                        f"判定可能撞上后台重写切换，{delay:.1f}s 后重试",
                        level="warn",
                    )
                    time.sleep(delay)
                else:
                    job.emit(
                        "retry",
                        f"第 {attempt} 次捕获仍失败：{type(exc).__name__}: {exc}；重试耗尽",
                        level="error",
                    )
                    raise SealError(
                        f"捕获阶段重试 {config.SEAL_MAX_ATTEMPTS} 次后仍失败，"
                        f"本次封存终止且不替换当前恢复点：{last_error}"
                    ) from exc

        # 3) 截点对齐（隔离实例内剔除并发写入的越界记录）
        job.phase = "align"
        extra = sorted(s for s in raw_records if s > cutoff)
        if extra:
            pipe = stage.client.pipeline()
            for seq in extra:
                pipe.delete(f"{redis_ops.RECORD_PREFIX}{seq}")
            pipe.set(redis_ops.SEQ_KEY, cutoff)
            pipe.execute()
            shown = extra[:12] + (["…"] if len(extra) > 12 else [])
            job.emit(
                "align",
                f"封存期间写入仍在继续：在隔离实例剔除截点 N={cutoff} 之后的 "
                f"{len(extra)} 条越界记录 {shown}，计数器回退为 {cutoff}",
                extra_seqs=extra,
                shown=shown,
            )
        else:
            stage.client.set(redis_ops.SEQ_KEY, cutoff)
            job.emit("align", f"隔离实例数据恰好止于截点 N={cutoff}，无需剔除越界记录")

        # 4) 隔离实例后台重写，固化为规范 MP-AOF 成品
        job.phase = "rewrite"
        job.emit("rewrite", "在隔离实例触发 BGREWRITEAOF，将截点状态固化为 AOF 清单 + base 数据 + incr 增量")
        rewrite_status = stage.rewrite_and_wait(config.REWRITE_WAIT_TIMEOUT)
        job.emit(
            "rewrite",
            f"隔离实例后台重写完成（aof_last_bgrewrite_status="
            f"{rewrite_status.get('aof_last_bgrewrite_status')}），清单已切换",
            level="ok",
        )
        stage.stop()
        stage = None

        artifact_dir = bd / "aof"
        art_meta = aof.copy_aof_snapshot(work_root / "stage" / "appendonlydir", artifact_dir)
        job.emit(
            "artifact",
            "恢复点 AOF 成品已归档（配套清单与数据文件齐全）",
            files=[art_meta["manifest"]] + [f["name"] for f in art_meta["files"]],
            total_bytes=sum(f["size"] for f in art_meta["files"]),
        )

        # 5) 成品二次独立校验：恰好读回截至截点的记录
        job.phase = "verify"
        report = verify_backup_artifact(artifact_dir, cutoff, ledger, bd / "logs", job.seal_id)
        if not report["ok"]:
            raise SealError("恢复点成品独立校验失败：" + "；".join(report["problems"]))
        job.emit(
            "verify",
            f"全新独立 Redis（端口 {report['port']}）读回恰好 {cutoff} 条记录 "
            f"（序号 1..{cutoff}），与写入回执台账逐字节一致；Redis {report['redis_version']}",
            level="ok",
        )

        # 6) 写备份清单 + 原子提升
        job.phase = "promote"
        finished_at = now_iso()
        meta = {
            "backup_id": job.seal_id,
            "kind": "redis7-multipart-aof-recovery-point",
            "status": "verified",
            "cutoff_seq": cutoff,
            "created_at": job.created_at,
            "finished_at": finished_at,
            "redis_version": redis_version,
            "attempts": job.attempt,
            "retry_count": max(0, job.attempt - 1),
            "manifest": art_meta["manifest"],
            "manifest_sha256": art_meta["manifest_sha256"],
            "files": art_meta["files"],
            "file_names": [art_meta["manifest"]] + [f["name"] for f in art_meta["files"]],
            "capture": {
                "directory": "capture",
                "manifest": cap_meta["manifest"],
                "files": cap_meta["files"],
                "raw_count": len(raw_records),
                "raw_max_seq": max(raw_records, default=0),
            },
            "verification": {
                "ok": True,
                "record_count": report["record_count"],
                "exact_prefix": True,
                "payload_match": True,
                "counter": report["counter"],
                "redis_version": report["redis_version"],
            },
            "events": job.events,
        }
        write_json_atomic(bd / "backup.json", meta)
        promote_current(job.seal_id)
        ledger.record_seal(job.seal_id, cutoff, "verified", job.created_at, finished_at)

        job.result = {
            "backup_id": job.seal_id,
            "cutoff": cutoff,
            "attempts": job.attempt,
            "retry_count": max(0, job.attempt - 1),
            "files": meta["file_names"],
            "record_count": cutoff,
        }
        # 先补齐事件流，再置终态：轮询方一旦看到 succeeded 即可拿到完整事件
        job.emit("promote", "备份清单 backup.json 已写入，current 符号链接已原子切换到本恢复点", level="ok")
        job.emit(
            "done",
            f"恢复点 {job.seal_id} 已替换为当前可用恢复点"
            f"（捕获尝试 {job.attempt} 次，重试 {max(0, job.attempt - 1)} 次）",
            level="ok",
        )
        job.status = "succeeded"
        job.phase = "done"
        job.finished_at = finished_at

    except Exception as exc:
        job.error = f"{type(exc).__name__}: {exc}"
        job.emit("failed", job.error, level="error")
        # 关键语义：失败路径绝不调用 promote_current；先补齐“保留旧点”事件再落盘
        job.emit("failed", "未切换 current —— 上一个可用恢复点保持不变，仍可独立恢复", level="warn")
        failed_finished = now_iso()
        try:
            write_json_atomic(
                bd / "backup.json",
                {
                    "backup_id": job.seal_id,
                    "kind": "redis7-multipart-aof-recovery-point",
                    "status": "failed",
                    "cutoff_seq": job.cutoff,
                    "created_at": job.created_at,
                    "finished_at": failed_finished,
                    "error": job.error,
                    "events": job.events,
                },
            )
        except OSError:
            pass
        try:
            ledger.record_seal(job.seal_id, job.cutoff, "failed", job.created_at, failed_finished)
        except Exception:
            pass
        job.status = "failed"
        job.phase = "failed"
        job.finished_at = failed_finished
    finally:
        if stage is not None:
            stage.stop()
        if live is not None:
            try:
                live.close()
            except Exception:
                pass
        shutil.rmtree(work_root, ignore_errors=True)
