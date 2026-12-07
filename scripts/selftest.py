#!/usr/bin/env python3
"""Redis 7 AOF 备份台端到端自测（只依赖 Python 标准库）。

覆盖任务要求的关键路径：
  1. 追加带序号样例记录，拿到写入回执与等候时间；
  2. 触发线上 BGREWRITEAOF 后立刻封存（重写期间封存），封存期间继续写入；
  3. 截点 = 封存取样时最新已确认序号；备份含 AOF 清单与数据文件；
  4. 用备份启动独立 Redis，恰好读回 1..N 且与回执一致后才成为 current；
  5. 注入 2 次捕获碰撞 -> 重试后成功（事件流含重试）；
  6. 注入 10 次失败 -> 重试耗尽封存失败，current 仍指向上一个可用恢复点；
  7. 用 current 启动受管恢复实例，读回恰好截点记录；
  8. 页面静态资源可访问。

用法：
  BASE_URL=http://127.0.0.1:8000 python3 scripts/selftest.py
退出码：全部通过 0，否则 1。
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
TIMEOUT = 180

results = []


def check(name, cond, detail=""):
    results.append((name, bool(cond), detail))
    flag = "PASS" if cond else "FAIL"
    print(f"[{flag}] {name}" + (f" -- {detail}" if (detail and not cond) else ""))
    return bool(cond)


def call(method, path, body=None, timeout=TIMEOUT):
    url = BASE + path
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method, headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            payload = {"raw": raw}
        return exc.code, payload


def wait_health(timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            status, data = call("GET", "/api/health", timeout=10)
            if status == 200 and data.get("ok"):
                return data
        except Exception:
            pass
        time.sleep(1)
    return None


def append_record(message=None):
    status, data = call("POST", "/api/records", {"message": message or f"自测样例 {time.time():.3f}"})
    if status != 201:
        raise RuntimeError(f"追加记录失败 status={status}: {data}")
    receipt = data["receipt"]
    assert receipt["seq"] >= 1
    assert receipt["wait_ms"] >= 0
    return receipt


def wait_seal(seal_id, timeout=180):
    deadline = time.time() + timeout
    last = None
    terminal = None
    while time.time() < deadline:
        status, data = call("GET", f"/api/seals/{seal_id}")
        job = data.get("job")
        if job:
            last = job
            if job["status"] in ("succeeded", "failed"):
                terminal = job
                break
        time.sleep(0.8)
    if terminal is not None:
        # 终态置位后服务端可能还在追加最后一条事件，稍等再取一次完整快照
        time.sleep(0.35)
        try:
            _, data = call("GET", f"/api/seals/{seal_id}")
            if data.get("job"):
                return data["job"]
        except Exception:
            pass
        return terminal
    return last


def wait_cutoff(seal_id, timeout=30):
    """轮询直到封存线程完成取样、job.cutoff 落定。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        _, data = call("GET", f"/api/seals/{seal_id}")
        job = data.get("job")
        if job and job.get("cutoff") is not None:
            return job["cutoff"]
        time.sleep(0.15)
    return None


def event_messages(job):
    return [e.get("message", "") for e in (job or {}).get("events", [])]


def main():
    print(f"== Redis AOF 备份台自测  BASE={BASE}  time={time.strftime('%Y-%m-%d %H:%M:%S')} ==")
    health = wait_health()
    check("后端 /api/health 可达", health is not None, json.dumps(health or {}, ensure_ascii=False))

    # 页面与静态资源
    for path in ("/", "/static/app.js", "/static/style.css"):
        try:
            with urllib.request.urlopen(BASE + path, timeout=15) as resp:
                ok = resp.status == 200 and len(resp.read()) > 100
            check(f"静态资源 {path}", ok)
        except Exception as exc:
            check(f"静态资源 {path}", False, str(exc))

    # 0) 清掉故障注入
    call("POST", "/api/admin/fault", {"reset": True})

    # 1) 追加 5 条记录，得到取样前最新已确认序号 N0
    receipts = [append_record(f"封存前样例 #{i + 1}") for i in range(5)]
    n0 = receipts[-1]["seq"]
    check("追加 5 条带序号记录且序号递增", [r["seq"] for r in receipts] == list(range(n0 - 4, n0 + 1)),
          f"seqs={[r['seq'] for r in receipts]}")
    check("写入回执含等候时间", all(r["wait_ms"] is not None for r in receipts),
          f"wait_ms={[r['wait_ms'] for r in receipts]}")

    # 2) 触发重写并立即封存（重写期间封存）
    st, rw = call("POST", "/api/rewrite")
    check("触发线上 BGREWRITEAOF", st == 200 and "rewrite" in rw, json.dumps(rw, ensure_ascii=False))
    st, seal = call("POST", "/api/seals")
    check("封存任务已启动", st == 202 and bool(seal.get("seal_id")), json.dumps(seal, ensure_ascii=False))
    seal_id_1 = seal.get("seal_id")

    # 关键时序：先等封存完成“取样”，截点 N1 落定后再发起并发写入，
    # 这样这 4 条一定位于截点之后，用于验证“封存期间仍接受写入且不进入恢复点”。
    cutoff1 = wait_cutoff(seal_id_1)
    check("封存取样截点等于取样前最新已确认序号 N0", cutoff1 == n0,
          f"sampled cutoff={cutoff1} vs n0={n0}")

    # 封存进行中（捕获/对齐/重写/校验阶段）继续写入 4 条，必须全部被受理并出回执
    concurrent = []
    for i in range(4):
        concurrent.append(append_record(f"封存期间并发写入 #{i + 1}"))
        time.sleep(0.15)
    n_after = concurrent[-1]["seq"]
    check("封存期间仍接受写入（4 条全部回执）", len(concurrent) == 4 and n_after == cutoff1 + 4,
          f"cutoff={cutoff1}, concurrent seqs={[r['seq'] for r in concurrent]}")
    max_wait = max(r["wait_ms"] for r in concurrent)
    check("并发写入等候时间有记录且未被封存阻塞", max_wait < 5000, f"max_wait_ms={max_wait}")

    job1 = wait_seal(seal_id_1)
    check("封存 #1 最终成功", job1 and job1["status"] == "succeeded",
          (job1 or {}).get("error") or f"status={(job1 or {}).get('status')}")
    check("封存记录的截点就是取样截点 N0", job1 and job1.get("cutoff") == n0,
          f"job.cutoff={(job1 or {}).get('cutoff')} vs n0={n0}")
    if job1:
        phases = [e.get("phase") for e in job1["events"]]
        check("事件流覆盖 取样/捕获/对齐/重写/校验/提升",
              all(p in phases for p in ("sample", "capture", "align", "rewrite", "verify", "promote")),
              f"phases={phases}")
        align_events = [e for e in job1["events"] if e.get("phase") == "align"]
        expected_extra = list(range(n0 + 1, n0 + 5))
        expected_text = f"{len(expected_extra)} 条越界记录 {expected_extra}"
        align_prune = [
            e for e in align_events
            if expected_text in e.get("message", "")
            and (not e.get("shown") or e.get("shown") == expected_extra)
        ]
        check(f"对齐事件精确剔除截点后的并发写入 {expected_extra}", bool(align_prune),
              json.dumps(align_events, ensure_ascii=False))
        check("封存 #1 成功完成", job1.get("status") == "succeeded")

    # 3) 恢复点清单与文件构成
    st, backs = call("GET", "/api/backups")
    ids = [b["backup_id"] for b in backs.get("backups", [])]
    cur = backs.get("current")
    check("恢复点列表包含 #1 且 current 指向 #1", seal_id_1 in ids and cur == seal_id_1,
          f"current={cur}, ids={ids}")
    b1 = next((b for b in backs["backups"] if b["backup_id"] == seal_id_1), {})
    names = b1.get("files", [])
    check("备份包含 AOF 清单 appendonly.aof.manifest", "appendonly.aof.manifest" in names, f"files={names}")
    check("备份包含 Redis 7 数据文件（base.rdb / incr.aof）",
          any(n.endswith(".base.rdb") for n in names) and any(n.endswith(".incr.aof") for n in names),
          f"files={names}")

    # 4) 手动校验接口（再启动一次独立 Redis）
    st, report_resp = call("POST", f"/api/backups/{seal_id_1}/verify")
    report = report_resp.get("report", {})
    check("备份独立校验通过（恰好 1..N0）", st == 200 and report.get("ok") and
          report.get("record_count") == n0 and report.get("seqs") == list(range(1, n0 + 1)),
          json.dumps({k: report.get(k) for k in ("ok", "cutoff", "record_count", "counter", "problems", "redis_version")},
                     ensure_ascii=False))

    # 5) 受管恢复实例：用 current 启动并读回
    st, rec = call("POST", "/api/recovery/start", {"backup_id": seal_id_1})
    check("恢复实例启动", st == 201 and rec.get("recovery", {}).get("running"),
          json.dumps(rec, ensure_ascii=False))
    prep = rec.get("recovery", {}).get("prepare") or {}
    check("恢复准备返回字节统计（实际复制/共享）",
          isinstance(prep.get("copied_data_bytes"), int)
          and isinstance(prep.get("total_data_bytes"), int)
          and isinstance(prep.get("files"), list),
          json.dumps(prep, ensure_ascii=False)[:400])
    check("恢复准备动作合法且复制字节不超过数据总量",
          prep.get("mode") in ("hardlink-share", "mixed", "full-copy")
          and 0 <= prep.get("copied_data_bytes", -1) <= prep.get("total_data_bytes", 0)
          and all(f.get("action") in ("linked", "copied") for f in prep.get("files", [])),
          json.dumps({k: prep.get(k) for k in ("mode", "same_volume", "total_data_bytes",
                                               "copied_data_bytes", "shared_data_bytes",
                                               "linked_count", "copied_count")}, ensure_ascii=False))
    time.sleep(1.0)
    st, recs = call("GET", "/api/recovery/records")
    restored = recs.get("records", [])
    restored_seqs = [r["seq"] for r in restored]
    check("恢复 Redis 恰好读回截至截点的记录 1..N0",
          restored_seqs == list(range(1, n0 + 1)),
          f"count={len(restored_seqs)} max={max(restored_seqs or [0])}")
    # 内容与封存前回执逐字一致（取台账最近接口不行，直接比对前 5 条消息）
    expected_msgs = [r["message"] for r in receipts]
    restored_msgs = [r.get("message") for r in restored if r["seq"] <= 5]
    check("恢复记录内容与写入回执一致", restored_msgs == expected_msgs,
          f"restored={restored_msgs} expected={expected_msgs}")
    st, rstatus = call("GET", "/api/recovery/status")
    check("恢复状态显示截点与条数", rstatus.get("recovery", {}).get("cutoff_seq") == n0
          and rstatus["recovery"].get("record_count") == n0, json.dumps(rstatus, ensure_ascii=False))
    call("POST", "/api/recovery/stop")

    # 6) 演练 A：注入 2 次捕获碰撞 -> 重试后成功，current 更新为 #2
    call("POST", "/api/admin/fault", {"capture_fail_times": 2})
    r2 = append_record("重试演练前记录")
    n1 = r2["seq"]
    st, seal = call("POST", "/api/seals")
    seal_id_2 = seal.get("seal_id")
    check("封存 #2 启动（故障注入重试演练）", st == 202 and bool(seal_id_2), json.dumps(seal, ensure_ascii=False))
    job2 = wait_seal(seal_id_2)
    check("封存 #2 经重试后成功", job2 and job2["status"] == "succeeded", (job2 or {}).get("error"))
    retry_msgs = " | ".join(event_messages(job2))
    check("事件流出现碰撞重试记录", job2 and job2.get("attempt", 0) >= 3 and "重试" in retry_msgs
          and "故障注入" in retry_msgs, f"attempt={ (job2 or {}).get('attempt') }")
    st, backs = call("GET", "/api/backups")
    check("current 已替换为 #2", backs.get("current") == seal_id_2, f"current={backs.get('current')}")

    # 7) 演练 B：持续碰撞 -> 最终失败 -> 原恢复点 #2 保留
    call("POST", "/api/admin/fault", {"capture_fail_times": 10})
    append_record("终败演练前记录")
    st, seal = call("POST", "/api/seals")
    seal_id_3 = seal.get("seal_id")
    check("封存 #3 启动（终败演练）", st == 202 and bool(seal_id_3), json.dumps(seal, ensure_ascii=False))
    job3 = wait_seal(seal_id_3)
    check("封存 #3 重试耗尽后失败", job3 and job3["status"] == "failed" and "重试" in (job3.get("error") or ""),
          (job3 or {}).get("error"))
    check("失败事件明确保留原恢复点", any("上一个可用恢复点保持不变" in m for m in event_messages(job3)),
          "未找到保留旧点事件")
    st, backs = call("GET", "/api/backups")
    check("失败后 current 仍指向 #2（原可用恢复点未被替换）", backs.get("current") == seal_id_2,
          f"current={backs.get('current')}")
    st, status = call("GET", "/api/status")
    check("/api/status 中 current 仍为 #2",
          (status.get("current_backup") or {}).get("backup_id") == seal_id_2)

    # 用旧点 #2 启动恢复，确认仍可独立恢复且截点正确
    st, rec = call("POST", "/api/recovery/start", {"backup_id": seal_id_2})
    check("原恢复点 #2 仍可启动独立 Redis", st == 201 and rec.get("recovery", {}).get("running"),
          json.dumps(rec, ensure_ascii=False))
    time.sleep(1.0)
    st, recs = call("GET", "/api/recovery/records")
    restored2 = [r["seq"] for r in recs.get("records", [])]
    check("原恢复点 #2 读回恰好 1..N1", restored2 == list(range(1, n1 + 1)),
          f"count={len(restored2)} n1={n1}")
    call("POST", "/api/recovery/stop")
    call("POST", "/api/admin/fault", {"reset": True})

    # 汇总
    passed = sum(1 for _, ok, _ in results if ok)
    failed = sum(1 for _, ok, _ in results if not ok)
    print("\n== 自测汇总 ==")
    print(f"通过 {passed} / {len(results)}，失败 {failed}")
    if failed:
        print("失败项：")
        for name, ok, detail in results:
            if not ok:
                print(f"  - {name} :: {detail}")
        sys.exit(1)
    print("全部断言通过 ✅")
    sys.exit(0)


if __name__ == "__main__":
    main()
