"""HTTP 路由：页面、样例写入、重写、封存任务、恢复点、独立恢复、故障演练。"""
import json
import time

from flask import Blueprint, jsonify, render_template, request

from . import config, redis_ops
from .faults import faults
from .ledger import now_iso
from .recovery import recovery_manager
from .seal import (
    current_backup_id,
    list_recovery_points,
    load_backup_meta,
    valid_backup_id,
    verify_backup_artifact,
)
from .services import ledger, seal_manager

bp = Blueprint("console", __name__)


# ---------------------------------------------------------------- 页面与健康

@bp.get("/")
def index():
    return render_template("index.html")


@bp.get("/api/health")
def health():
    return jsonify(
        {
            "ok": True,
            "service": "redis7-aof-backup-console",
            "version": config.APP_VERSION,
            "time": now_iso(),
            "fault_inject_enabled": config.ENABLE_FAULT_INJECT,
        }
    )


@bp.get("/api/status")
def status():
    client = redis_ops.make_client()
    try:
        reachable = redis_ops.ping(client)
        redis_status = redis_ops.server_status(client) if reachable else {"reachable": False}
        seq = redis_ops.latest_seq(client) if reachable else None
        record_count = (
            len(redis_ops.read_sample_records(client)) if reachable else None
        )
    finally:
        client.close()

    current_id = current_backup_id()
    current_meta = load_backup_meta(current_id) if current_id else None
    active = seal_manager.active_job()
    recovery = recovery_manager.status()

    return jsonify(
        {
            "time": now_iso(),
            "redis": redis_status,
            "sample_seq": seq,
            "sample_record_count": record_count,
            "ledger_receipt_count": ledger.receipt_count(),
            "current_backup": {
                "backup_id": current_id,
                "cutoff_seq": (current_meta or {}).get("cutoff_seq"),
                "created_at": (current_meta or {}).get("created_at"),
                "retry_count": (current_meta or {}).get("retry_count"),
                "files": [f["name"] for f in (current_meta or {}).get("files", [])],
            }
            if current_id
            else None,
            "active_seal": active.to_dict() if active is not None and active.status == "running" else None,
            "recovery": recovery,
            "faults": faults.state(),
        }
    )


# ---------------------------------------------------------------- 样例记录

@bp.post("/api/records")
def create_record():
    body = request.get_json(silent=True) or {}
    message = (body.get("message") or "").strip()
    if len(message) > 2000:
        return jsonify({"error": "message 最长 2000 字符"}), 400
    if not message:
        message = f"样例记录 {now_iso()}"

    created_at = now_iso()
    created_ts = time.time()
    started = time.perf_counter()

    client = redis_ops.make_client()
    try:
        try:
            seq, final_payload, redis_ms = redis_ops.append_sample(
                client, message, created_at, created_ts
            )
        except Exception as exc:  # redis.RedisError 等
            return jsonify({"error": f"Redis 追加失败：{type(exc).__name__}: {exc}"}), 502
    finally:
        client.close()

    wait_ms = round((time.perf_counter() - started) * 1000.0, 2)
    digest = ledger.add_receipt(seq, message, final_payload, created_at, created_ts, wait_ms)

    payload_obj = json.loads(final_payload)
    return (
        jsonify(
            {
                "receipt": {
                    "seq": seq,
                    "message": message,
                    "created_at": created_at,
                    "wait_ms": wait_ms,
                    "redis_ms": round(redis_ms, 2),
                    "payload": payload_obj,
                    "payload_sha256": digest,
                }
            }
        ),
        201,
    )


@bp.get("/api/receipts")
def list_receipts():
    limit = min(int(request.args.get("limit", 50)), 200)
    return jsonify({"receipts": ledger.receipts(limit=limit)})


@bp.get("/api/records")
def list_live_records():
    """直接读线上 Redis 当前样例记录（封存期间会包含截点之后的新写入）。"""
    client = redis_ops.make_client()
    try:
        if not redis_ops.ping(client):
            return jsonify({"error": "线上 Redis 不可达"}), 502
        raw = redis_ops.read_sample_records(client)
    finally:
        client.close()
    records = []
    for seq in sorted(raw):
        item = {"seq": seq}
        try:
            item.update(json.loads(raw[seq]))
        except (json.JSONDecodeError, TypeError):
            item["raw"] = raw[seq]
        records.append(item)
    return jsonify(
        {
            "records": records,
            "count": len(records),
            "latest_seq": max(raw, default=0),
        }
    )


# ---------------------------------------------------------------- 后台重写

@bp.post("/api/rewrite")
def trigger_rewrite():
    client = redis_ops.make_client()
    try:
        if not redis_ops.ping(client):
            return jsonify({"error": "线上 Redis 不可达"}), 502
        result = redis_ops.trigger_rewrite(client)
    finally:
        client.close()
    return jsonify({"rewrite": result, "time": now_iso()})


@bp.post("/api/drill/concurrent")
def drill_concurrent():
    """网页一键演练：先触发线上后台重写，立刻启动封存，制造“重写期间封存”。"""
    client = redis_ops.make_client()
    try:
        if not redis_ops.ping(client):
            return jsonify({"error": "线上 Redis 不可达"}), 502
        rewrite_result = redis_ops.trigger_rewrite(client)
    finally:
        client.close()

    seal_id, conflict = seal_manager.start_seal()
    if seal_id is None:
        return (
            jsonify(
                {
                    "error": "已有封存任务在运行",
                    "conflict_seal_id": conflict,
                    "rewrite": rewrite_result,
                }
            ),
            409,
        )
    return jsonify({"rewrite": rewrite_result, "seal_id": seal_id, "time": now_iso()}), 202


# ---------------------------------------------------------------- 封存任务

@bp.post("/api/seals")
def create_seal():
    seal_id, conflict = seal_manager.start_seal()
    if seal_id is None:
        return jsonify({"error": "已有封存任务在运行", "seal_id": conflict}), 409
    return jsonify({"seal_id": seal_id, "time": now_iso()}), 202


@bp.get("/api/seals")
def list_seals():
    return jsonify({"jobs": seal_manager.list_jobs(limit=30)})


@bp.get("/api/seals/<seal_id>")
def get_seal(seal_id):
    job = seal_manager.get_job(seal_id)
    if job is None:
        # 进程重启后内存任务丢失：尝试从 backup.json / sqlite 还原摘要
        meta = load_backup_meta(seal_id) if valid_backup_id(seal_id) else None
        if meta:
            return jsonify({"job": None, "backup": meta})
        return jsonify({"error": "封存任务不存在"}), 404
    return jsonify({"job": job.to_dict()})


# ---------------------------------------------------------------- 恢复点

@bp.get("/api/backups")
def get_backups():
    points = list_recovery_points()
    current_id = current_backup_id()
    return jsonify(
        {
            "current": current_id,
            "backups": [
                {
                    "backup_id": m["backup_id"],
                    "cutoff_seq": m.get("cutoff_seq"),
                    "created_at": m.get("created_at"),
                    "finished_at": m.get("finished_at"),
                    "retry_count": m.get("retry_count"),
                    "attempts": m.get("attempts"),
                    "files": [m.get("manifest", "appendonly.aof.manifest")]
                    + [f["name"] for f in m.get("files", [])],
                    "size_bytes": m.get("size_bytes", 0),
                    "verification": m.get("verification"),
                }
                for m in points
            ],
        }
    )


@bp.get("/api/backups/<backup_id>")
def get_backup(backup_id):
    if not valid_backup_id(backup_id):
        return jsonify({"error": "非法恢复点 ID"}), 400
    meta = load_backup_meta(backup_id)
    if meta is None:
        return jsonify({"error": "恢复点不存在"}), 404
    return jsonify({"backup": meta, "is_current": current_backup_id() == backup_id})


@bp.post("/api/backups/<backup_id>/verify")
def verify_backup(backup_id):
    """用该恢复点的 aof/ 成品启动一次性独立 Redis 做完整校验（同步返回报告）。"""
    if not valid_backup_id(backup_id):
        return jsonify({"error": "非法恢复点 ID"}), 400
    meta = load_backup_meta(backup_id)
    if meta is None or meta.get("status") != "verified":
        return jsonify({"error": "恢复点不存在或未通过校验"}), 404
    artifact = config.BACKUP_DIR / backup_id / "aof"
    report = verify_backup_artifact(
        artifact,
        meta.get("cutoff_seq", 0),
        ledger,
        config.BACKUP_DIR / backup_id / "logs",
        f"manual-{backup_id}",
    )
    return jsonify({"backup_id": backup_id, "report": report}), 200 if report["ok"] else 422


# ---------------------------------------------------------------- 独立恢复实例

@bp.post("/api/recovery/start")
def recovery_start():
    body = request.get_json(silent=True) or {}
    backup_id = (body.get("backup_id") or "").strip() or None
    try:
        status = recovery_manager.start(backup_id)
    except RuntimeError as exc:
        return jsonify({"error": str(exc)}), 409
    return jsonify({"recovery": status}), 201


@bp.post("/api/recovery/stop")
def recovery_stop():
    return jsonify({"recovery": recovery_manager.stop()})


@bp.get("/api/recovery/status")
def recovery_status():
    return jsonify({"recovery": recovery_manager.status()})


@bp.get("/api/recovery/records")
def recovery_records():
    try:
        records = recovery_manager.records()
    except RuntimeError as exc:
        return jsonify({"error": str(exc)}), 409
    return jsonify({"records": records, "count": len(records)})


# ---------------------------------------------------------------- 故障注入演练

@bp.get("/api/admin/fault")
def fault_state():
    return jsonify({"faults": faults.state()})


@bp.post("/api/admin/fault")
def fault_control():
    if not config.ENABLE_FAULT_INJECT:
        return jsonify({"error": "故障注入未启用（ENABLE_FAULT_INJECT=0）"}), 403
    body = request.get_json(silent=True) or {}
    if body.get("reset"):
        state = faults.reset()
    else:
        try:
            times = int(body.get("capture_fail_times", 0))
        except (TypeError, ValueError):
            return jsonify({"error": "capture_fail_times 必须是整数"}), 400
        state = faults.set_capture_fail_times(times)
    return jsonify({"faults": state})
