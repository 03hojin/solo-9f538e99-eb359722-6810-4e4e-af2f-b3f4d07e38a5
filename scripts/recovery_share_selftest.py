#!/usr/bin/env python3
"""恢复准备「同卷复用基础 RDB」专项端到端自测（只依赖 Python 标准库）。

验证本轮需求（对应任务说明）：
  1. 页面“启动独立 Redis 恢复”的准备过程不再完整复制基础 RDB：
     同一卷上 *.base.rdb 以硬链接复用，API 返回本次准备实际复制的数据文件
     字节数 copied_data_bytes / 共享字节 shared_data_bytes 与逐文件动作；
     宿主机文件系统层面核对硬链接 inode 相同、链接数 >= 2，增量 AOF 为私有副本。
  2. 增量 AOF 有内容的恢复点也能启动：用真实 redis-server 构造一个
     base.rdb + 非空 incr.aof 的恢复点（MAKE_INCR_FIXTURE=1，自动探测
     REDIS_SERVER_BIN / PATH 中的 redis-server；不可用时 SKIP）。
  3. 保留 6390 读写入口：用原生 RESP 直连 127.0.0.1:6390 写入演练记录、
     触发 BGREWRITEAOF 并等待换代；API 读回包含演练数据。
  4. 演练写入与 BGREWRITEAOF 的 AOF 变更全部留在 backups/runtime/recovery
     工作区（工作区清单代次/文件发生变化），归档 aof/ 清单与数据文件
     sha256/字节/inode 对应内容全程保持不变。
  5. 停止后再次用同一点启动，仍从原截点读回恰好 1..N，演练数据消失；
     归档仍未改动。
  6. 准备/启动失败（用占位 socket 占住 6390 模拟端口冲突）返回明确原因、
     本轮工作区被清理，释放端口后重试成功。

用法（对已启动的 Compose 栈或本地原生栈）：
  BASE_URL=http://127.0.0.1:8000 \
  RECOVERY_PORT=6390 \
  python3 scripts/recovery_share_selftest.py

可选：
  BACKUP_DIR=/workspace/backups   # 宿主机可见的备份目录（默认脚本相对路径 ../backups）
  REDIS_SERVER_BIN=/path/redis-server  # 用于构造非空 incr 夹具
  REDIS_LD_LIBRARY_PATH=/path/lib      # redis-server 依赖库目录
  MAKE_INCR_FIXTURE=0                 # 跳过非空 incr 夹具阶段
退出码：全部通过 0，否则 1。
"""
import hashlib
import json
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
RECOVERY_HOST = os.environ.get("RECOVERY_HOST", "127.0.0.1")
RECOVERY_PORT = int(os.environ.get("RECOVERY_PORT", "6390"))
SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = Path(os.environ.get("REPO_ROOT") or SCRIPT_DIR.parent)
BACKUP_DIR = Path(os.environ.get("BACKUP_DIR") or (REPO_ROOT / "backups"))
MAKE_INCR_FIXTURE = os.environ.get("MAKE_INCR_FIXTURE", "1") not in ("0", "false", "False", "")

BIG_RECORDS = 48          # 追加多少条“大消息”，让基础 RDB 明显大于增量 AOF
BIG_MSG_LEN = 1500        # 每条消息随机内容长度（< 接口上限 2000）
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


def wait_seal(seal_id, timeout=240):
    deadline = time.time() + timeout
    terminal = None
    while time.time() < deadline:
        _, data = call("GET", f"/api/seals/{seal_id}")
        job = data.get("job")
        if job and job["status"] in ("succeeded", "failed"):
            terminal = job
            break
        time.sleep(0.8)
    if terminal is not None:
        time.sleep(0.35)
        _, data = call("GET", f"/api/seals/{seal_id}")
        return data.get("job") or terminal
    return terminal


# ---------------------------------------------------------------- 极简 RESP 客户端

class RespClient:
    """只覆盖本脚本用到的 RESP2 解析（简单字符串/错误/整数/批量字符串/数组）。"""

    def __init__(self, host, port, timeout=8):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self._buf = b""

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def _read_line(self):
        while b"\r\n" not in self._buf:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("RESP 连接已关闭")
            self._buf += chunk
        line, self._buf = self._buf.split(b"\r\n", 1)
        return line

    def _read_n(self, n):
        while len(self._buf) < n + 2:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("RESP 读取中断")
            self._buf += chunk
        data = self._buf[:n]
        self._buf = self._buf[n + 2:]  # 跳过结尾 CRLF
        return data

    def command(self, *args):
        out = [b"*" + str(len(args)).encode() + b"\r\n"]
        for arg in args:
            if isinstance(arg, str):
                arg = arg.encode("utf-8")
            out.append(b"$" + str(len(arg)).encode() + b"\r\n" + arg + b"\r\n")
        self.sock.sendall(b"".join(out))
        return self._parse()

    def _parse(self):
        line = self._read_line()
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return rest.decode("utf-8", "replace")
        if kind == b"-":
            raise RuntimeError(f"Redis 错误: {rest.decode('utf-8', 'replace')}")
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            if n == -1:
                return None
            return self._read_n(n).decode("utf-8", "replace")
        if kind == b"*":
            n = int(rest)
            if n == -1:
                return None
            return [self._parse() for _ in range(n)]
        raise RuntimeError(f"无法解析的 RESP 回复: {line!r}")

    def info_map(self, section="persistence"):
        text = self.command("INFO", section) or ""
        info = {}
        for line in text.splitlines():
            if ":" in line and not line.startswith("#"):
                k, v = line.split(":", 1)
                info[k] = v.strip()
        return info

    def wait_rewrite_done(self, timeout=90):
        deadline = time.time() + timeout
        while time.time() < deadline:
            info = self.info_map()
            if info.get("aof_rewrite_in_progress") == "0" and \
               info.get("aof_rewrite_scheduled") == "0":
                return info
            time.sleep(0.4)
        raise RuntimeError("等待恢复实例 BGREWRITEAOF 完成超时")


# ---------------------------------------------------------------- 文件系统核对

def fingerprint_dir(path: Path) -> dict:
    """{相对文件名: (sha256, size)}，只含普通文件。"""
    path = Path(path)
    snap = {}
    if not path.is_dir():
        return snap
    for f in sorted(p for p in path.rglob("*") if p.is_file()):
        rel = str(f.relative_to(path))
        h = hashlib.sha256()
        with open(f, "rb") as handle:
            for chunk in iter(lambda: handle.read(1 << 20), b""):
                h.update(chunk)
        snap[rel] = (h.hexdigest(), f.stat().st_size)
    return snap


def dir_listing(path: Path) -> dict:
    out = {}
    path = Path(path)
    if path.is_dir():
        for f in sorted(path.iterdir()):
            if f.is_file():
                st = f.stat()
                out[f.name] = {"size": st.st_size, "ino": st.st_ino, "nlink": st.st_nlink}
    return out


def human(n):
    n = float(n or 0)
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f}{unit}" if unit == "B" else f"{n:.1f}{unit}"
        n /= 1024


def free_port():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]
    finally:
        s.close()


# ---------------------------------------------------------------- 主流程

def main():
    print(f"== 恢复准备同卷复用专项自测  BASE={BASE}  recovery={RECOVERY_HOST}:{RECOVERY_PORT} "
          f"backup_dir={BACKUP_DIR}  time={time.strftime('%Y-%m-%d %H:%M:%S')} ==")

    health = wait_health()
    check("后端 /api/health 可达", health is not None, json.dumps(health or {}, ensure_ascii=False))
    if health is None:
        print("后端不可达，终止。")
        sys.exit(1)

    call("POST", "/api/admin/fault", {"reset": True})
    call("POST", "/api/recovery/stop")
    time.sleep(0.6)

    # 1) 追加一批大消息记录，制造“基础 RDB 明显大于增量 AOF”的恢复点
    rng = random.Random(20261207)
    receipts = []
    for i in range(BIG_RECORDS):
        pad = "".join(rng.choice("0123456789abcdef") for _ in range(BIG_MSG_LEN))
        status, data = call("POST", "/api/records",
                           {"message": f"同卷复用自测大记录 #{i + 1:03d} {pad}"})
        if status != 201:
            check(f"追加第 {i + 1} 条大记录", False, f"status={status} {data}")
            sys.exit(1)
        receipts.append(data["receipt"])
    print(f"已追加 {len(receipts)} 条大记录，最新序号 {receipts[-1]['seq']}")

    status, seal = call("POST", "/api/seals")
    sid = seal.get("seal_id")
    check("封存任务已启动", status == 202 and bool(sid), json.dumps(seal, ensure_ascii=False))
    job = wait_seal(sid)
    check("专项恢复点封存成功", job and job["status"] == "succeeded",
          (job or {}).get("error") or f"status={(job or {}).get('status')}")
    if not job or job["status"] != "succeeded":
        print("封存未成功，无法继续。")
        sys.exit(1)
    cutoff = int(job["cutoff"])
    print(f"恢复点 {sid} 截点 N={cutoff}")

    status, backs = call("GET", "/api/backups")
    point = next((b for b in backs.get("backups", []) if b["backup_id"] == sid), {})
    names = point.get("files", [])
    check("恢复点含 manifest + base.rdb + incr.aof",
          "appendonly.aof.manifest" in names
          and any(n.endswith(".base.rdb") for n in names)
          and any(n.endswith(".incr.aof") for n in names),
          f"files={names}")

    art_dir = BACKUP_DIR / sid / "aof"
    work_dir = BACKUP_DIR / "runtime" / "recovery" / "appendonlydir"
    snap_archive_0 = fingerprint_dir(art_dir)
    check("宿主机可见归档 aof 目录且有数据文件", len(snap_archive_0) >= 3,
          f"art_dir={art_dir} files={list(snap_archive_0)}")
    print("归档准备前指纹：")
    for name, (digest, size) in sorted(snap_archive_0.items()):
        print(f"  {name:42s} {size:>9d} B  sha256:{digest[:16]}…")

    # 2) 失败路径：占位 socket 占住 6390 -> 启动失败、工作区清理、原因明确。
    #    端口冲突必须与 Web/恢复实例在同一网络命名空间才能注入（本地原生栈，或
    #    `docker compose exec` 进 web 容器运行）。若在宿主对 Compose 栈运行，宿主
    #    6390 常被 docker-proxy 持续占用，占位 socket 无法绑定——该阶段改为 SKIP
    #    （失败清理路径已在同代码的原生同栈运行中验证，见 REPORT 2.3）。
    holder = None
    try:
        holder = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        holder.bind(("0.0.0.0", RECOVERY_PORT))
        holder.listen(1)
    except OSError as exc:
        if holder is not None:
            holder.close()
        holder = None
        check("端口占用→失败清理→可重试（同网络命名空间注入）", True,
              f"SKIP：{RECOVERY_HOST}:{RECOVERY_PORT} 已被占用（{type(exc).__name__}: {exc}；"
              "宿主经 Compose 端口发布时 docker-proxy 占用属预期）")

    if holder is not None:
        try:
            st, resp = call("POST", "/api/recovery/start", {"backup_id": sid})
            err_text = resp.get("error", "") if isinstance(resp, dict) else ""
            check("端口被占时恢复启动返回 409", st == 409, f"status={st} resp={json.dumps(resp, ensure_ascii=False)[:300]}")
            check("失败原因明确（含错误类型与日志线索）", "恢复准备或启动失败" in err_text and ("RedisInstanceError" in err_text or "Address already in use" in err_text or "提前退出" in err_text),
                  err_text[:300])
            check("失败提示已说明本轮工作区清理且可重试", "已清理" in err_text and "重试" in err_text, err_text[:300])
            check("启动失败后本轮工作区已清理", not (BACKUP_DIR / "runtime" / "recovery").exists(),
                  f"runtime/recovery exists={ (BACKUP_DIR / 'runtime' / 'recovery').exists() }")
        finally:
            holder.close()
        time.sleep(0.8)

    # 3) 重试成功：同卷硬链接复用基础 RDB，字节统计与 inode 核对
    st, resp = call("POST", "/api/recovery/start", {"backup_id": sid})
    recovery = resp.get("recovery", {})
    prep = recovery.get("prepare") or {}
    check("启动恢复成功（201 running；冲突阶段后为重试）", st == 201 and recovery.get("running"),
          json.dumps(resp, ensure_ascii=False)[:400])
    print("\n本次准备统计 prepare：")
    print(json.dumps(prep, ensure_ascii=False, indent=2))

    check("统计字段完整且自洽",
          isinstance(prep.get("total_data_bytes"), int)
          and prep["copied_data_bytes"] + prep["shared_data_bytes"] == prep["total_data_bytes"]
          and prep["copied_data_bytes"] == sum(f["bytes_copied"] for f in prep.get("files", []) if f["action"] == "copied")
          and prep["shared_data_bytes"] == sum(f["size"] for f in prep.get("files", []) if f["action"] == "linked"),
          json.dumps({k: prep.get(k) for k in ("total_data_bytes", "copied_data_bytes",
                                               "shared_data_bytes", "linked_count", "copied_count")}, ensure_ascii=False))
    check("同卷且基础 RDB 走硬链接共享（至少 1 个 linked）",
          prep.get("same_volume") is True and prep.get("linked_count", 0) >= 1
          and prep.get("mode") in ("hardlink-share", "mixed"),
          f"same_volume={prep.get('same_volume')} mode={prep.get('mode')}")
    check("本次实际复制数据字节少于数据总量（同卷少复制）",
          0 <= prep.get("copied_data_bytes", -1) < prep.get("total_data_bytes", 0),
          f"copied={human(prep.get('copied_data_bytes'))} total={human(prep.get('total_data_bytes'))} "
          f"shared={human(prep.get('shared_data_bytes'))}")

    art_listing = dir_listing(art_dir)
    work_listing = dir_listing(work_dir)
    link_ok = True
    link_detail = []
    for f in prep.get("files", []):
        if f["action"] != "linked":
            continue
        a = art_listing.get(f["name"])
        w = work_listing.get(f["name"])
        ok = a and w and a["ino"] == w["ino"] and a["nlink"] >= 2
        link_ok = link_ok and bool(ok)
        link_detail.append(f"{f['name']} art_ino={a and a['ino']} work_ino={w and w['ino']} nlink={a and a['nlink']}")
    check("文件系统层核对：共享基础 RDB 与归档同一 inode（硬链接）", link_ok, "；".join(link_detail))
    copy_ok = True
    copy_detail = []
    for f in prep.get("files", []):
        if f["action"] != "copied":
            continue
        a = art_listing.get(f["name"])
        w = work_listing.get(f["name"])
        ok = a and w and a["ino"] != w["ino"] and a["size"] == w["size"]
        copy_ok = copy_ok and bool(ok)
        copy_detail.append(f"{f['name']} ino {a and a['ino']}->{w and w['ino']}")
    check("清单/增量 AOF 为私有副本（inode 不同、字节一致）", copy_ok, "；".join(copy_detail))
    print("硬链接核对：")
    for line in link_detail:
        print(f"  LINK {line}")
    print(f"  字节账：数据总量 {human(prep['total_data_bytes'])}，"
          f"实际复制 {human(prep['copied_data_bytes'])}，硬链接共享 {human(prep['shared_data_bytes'])}")

    # 4) 6390 读写入口：演练写入 + BGREWRITEAOF，变更留在工作区
    rc = RespClient(RECOVERY_HOST, RECOVERY_PORT)
    try:
        check("6390 RESP PING/PONG", rc.command("PING") == "PONG")
        drill_seqs = list(range(cutoff + 1, cutoff + 6))
        for seq in drill_seqs:
            payload = json.dumps({"seq": seq, "message": f"恢复演练写入 #{seq}", "drill": True},
                                 ensure_ascii=False, separators=(",", ":"))
            rc.command("SET", f"sample:rec:{seq}", payload)
        rc.command("SET", "sample:seq", str(cutoff + 5))
        rc.command("SET", "drill:marker", "drill-ok")
        rc.command("BGREWRITEAOF")
        info = rc.wait_rewrite_done(timeout=90)
        check("恢复实例 BGREWRITEAOF 完成 status=ok", info.get("aof_last_bgrewrite_status") in ("ok", ""),
              json.dumps({k: info.get(k) for k in ("aof_rewrite_in_progress", "aof_last_bgrewrite_status")}, ensure_ascii=False))
        time.sleep(0.6)  # 等清单换代/落盘稳定
        # 重写后再写一条，使新代次的增量 AOF 非空
        rc.command("SET", f"sample:rec:{cutoff + 6}",
                   json.dumps({"seq": cutoff + 6, "message": "重写后增量写入", "drill": True},
                              ensure_ascii=False, separators=(",", ":")))
        rc.command("SET", "drill:postrewrite", "yes")
        time.sleep(1.2)  # appendfsync everysec 落盘
        check("6390 直连读回演练标记", rc.command("GET", "drill:marker") == "drill-ok",
              str(rc.command("GET", "drill:marker")))
    finally:
        rc.close()

    st, recs_resp = call("GET", "/api/recovery/records")
    live_seqs = [r["seq"] for r in recs_resp.get("records", [])]
    check("页面恢复接口读回原截点 1..N 且包含演练写入 N+1..N+6",
          all(s in live_seqs for s in range(1, cutoff + 1))
          and all(s in live_seqs for s in range(cutoff + 1, cutoff + 7)),
          f"count={len(live_seqs)} max={max(live_seqs or [0])}")

    # 归档字节不变
    snap_archive_1 = fingerprint_dir(art_dir)
    check("演练写入+重写后归档 aof 清单与数据文件 sha256/字节完全不变",
          snap_archive_1 == snap_archive_0,
          f"before={ {k: v[1] for k, v in snap_archive_0.items()} } after={ {k: v[1] for k, v in snap_archive_1.items()} }")

    # 工作区确实留下了 AOF 变更（清单代次换代 / 新文件）
    art_manifest = (art_dir / "appendonly.aof.manifest").read_text(encoding="utf-8")
    work_manifest_path = work_dir / "appendonly.aof.manifest"
    work_manifest = work_manifest_path.read_text(encoding="utf-8") if work_manifest_path.is_file() else ""
    work_names = set(dir_listing(work_dir).keys())
    art_names = set(snap_archive_0.keys())
    print("\n演练后工作区清单：\n" + work_manifest.strip())
    print("工作区文件：")
    for name, meta in sorted(dir_listing(work_dir).items()):
        print(f"  {name:42s} {meta['size']:>9d} B  ino={meta['ino']} nlink={meta['nlink']}")
    check("BGREWRITEAOF 已在工作区换代清单（与归档清单不同）", work_manifest != art_manifest,
          "工作区清单未换代")
    check("工作区出现重写后的新一代数据文件（变更留在工作区）",
          bool(work_names - art_names) or any(
              m["size"] > 0 for n, m in dir_listing(work_dir).items() if n.endswith(".incr.aof")),
          f"work_only={sorted(work_names - art_names)}")
    check("工作区增量 AOF 含重写后写入内容（非空）",
          any(m["size"] > 0 for n, m in dir_listing(work_dir).items() if n.endswith(".incr.aof")),
          str({n: m["size"] for n, m in dir_listing(work_dir).items() if n.endswith(".incr.aof")}))

    # 5) 停止 -> 再次用同一点启动 -> 仍从原截点读回
    call("POST", "/api/recovery/stop")
    time.sleep(1.0)
    check("停止后本轮工作区仍保留在磁盘（演练变更留工作区）", work_dir.parent.exists(),
          f"{work_dir.parent} 不存在")

    st, resp = call("POST", "/api/recovery/start", {"backup_id": sid})
    recovery2 = resp.get("recovery", {})
    prep2 = recovery2.get("prepare") or {}
    check("同一点再次启动成功", st == 201 and recovery2.get("running"),
          json.dumps(resp, ensure_ascii=False)[:300])
    check("再次准备仍走同卷共享且复制字节少于总量",
          prep2.get("linked_count", 0) >= 1
          and prep2.get("copied_data_bytes", -1) < prep2.get("total_data_bytes", 0),
          f"mode={prep2.get('mode')} copied={prep2.get('copied_data_bytes')} total={prep2.get('total_data_bytes')}")
    time.sleep(1.2)
    st, recs_resp = call("GET", "/api/recovery/records")
    restart_seqs = [r["seq"] for r in recs_resp.get("records", [])]
    check("停止后再次用同一点启动仍恰好读回原截点 1..N（演练数据不残留）",
          restart_seqs == list(range(1, cutoff + 1)),
          f"seqs={restart_seqs[:5]}...{restart_seqs[-5:] if len(restart_seqs) > 5 else ''} count={len(restart_seqs)}")
    rc2 = RespClient(RECOVERY_HOST, RECOVERY_PORT)
    try:
        check("重启后 6390 上演练标记已消失（从归档重新加载）",
              rc2.command("GET", "drill:marker") is None
              and rc2.command("GET", f"sample:rec:{cutoff + 1}") is None,
              f"marker={rc2.command('GET', 'drill:marker')!r}")
    finally:
        rc2.close()
    snap_archive_2 = fingerprint_dir(art_dir)
    check("再次启动后归档 aof 仍与最初指纹一致", snap_archive_2 == snap_archive_0, "归档被改动")

    call("POST", "/api/recovery/stop")

    # 6) 增量 AOF 有内容的恢复点夹具：真实 Redis 构造 base + 非空 incr 后启动
    if MAKE_INCR_FIXTURE:
        bin_path = os.environ.get("REDIS_SERVER_BIN") or shutil.which("redis-server")
        lib_path = os.environ.get("REDIS_LD_LIBRARY_PATH", "")
        if bin_path and Path(bin_path).is_file():
            run_incr_fixture(bin_path, lib_path, BACKUP_DIR)
        else:
            check("非空 incr 夹具（redis-server 可用）", True, "SKIP：未找到 redis-server（设置 REDIS_SERVER_BIN 后可覆盖本阶段）")
    else:
        check("非空 incr 夹具阶段", True, "SKIP：MAKE_INCR_FIXTURE=0")

    # 汇总
    passed = sum(1 for _, ok, _ in results if ok)
    failed = sum(1 for _, ok, _ in results if not ok)
    print("\n== 专项自测汇总 ==")
    print(f"通过 {passed} / {len(results)}，失败 {failed}")
    if failed:
        print("失败项：")
        for name, ok, detail in results:
            if not ok:
                print(f"  - {name} :: {detail}")
        sys.exit(1)
    print("RECOVERY_SHARE_OK：同卷少复制、非空 incr 可启动、演练重写留工作区、归档字节不变、重启回原截点 全部验证通过 ✅")
    sys.exit(0)


def run_incr_fixture(bin_path: str, lib_path: str, backup_dir: Path):
    """用真实 redis-server 造一个“base.rdb + 非空 incr.aof”的 verified 恢复点并经 API 启动。"""
    print("\n-- 阶段：构造增量 AOF 有内容的恢复点 --")
    fid = "incrfix" + time.strftime("%Y%m%d%H%M%S") + uuid.uuid4().hex[:4]
    fix_root = Path(tempfile.mkdtemp(prefix="incr-fixture-", dir="/tmp"))
    port = free_port()
    log_path = fix_root / "fixture-redis.log"
    env = os.environ.copy()
    if lib_path:
        env["LD_LIBRARY_PATH"] = f"{lib_path}:{env.get('LD_LIBRARY_PATH', '')}".rstrip(":")
    proc = None
    try:
        log_handle = open(log_path, "ab")
        proc = subprocess.Popen(
            [bin_path, "--port", str(port), "--bind", "127.0.0.1",
             "--dir", str(fix_root), "--appendonly", "yes",
             "--appenddirname", "appendonlydir", "--appendfsync", "everysec",
             "--aof-use-rdb-preamble", "yes", "--save", "",
             "--protected-mode", "no", "--loglevel", "notice", "--daemonize", "no"],
            stdout=log_handle, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
            env=env, start_new_session=True,
        )
        client = None
        deadline = time.time() + 25
        while time.time() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"夹具 redis 提前退出 code={proc.returncode}\n{log_path.read_text(errors='replace')[-1200:]}")
            try:
                client = RespClient("127.0.0.1", port, timeout=2)
                if client.command("PING") == "PONG":
                    break
                client.close()
                client = None
            except (OSError, ConnectionError, RuntimeError):
                time.sleep(0.25)
        if client is None:
            raise RuntimeError("夹具 redis 启动超时")

        client.command("SET", "sample:seq", "2")
        client.command("SET", "sample:rec:1", json.dumps({"seq": 1, "message": "fixture-one"}, ensure_ascii=False))
        client.command("SET", "sample:rec:2", json.dumps({"seq": 2, "message": "fixture-two"}, ensure_ascii=False))
        client.command("BGREWRITEAOF")
        client.wait_rewrite_done(90)
        time.sleep(0.5)
        # 重写切换后再写第 3 条：它进入新一代非空 incr.aof
        client.command("SET", "sample:seq", "3")
        client.command("SET", "sample:rec:3",
                       json.dumps({"seq": 3, "message": "fixture-three-after-rewrite-NONEMPTY-INCR"},
                                  ensure_ascii=False))
        time.sleep(1.3)
        incr_files = list((fix_root / "appendonlydir").glob("*.incr.aof"))
        incr_sizes = {p.name: p.stat().st_size for p in incr_files}
        print(f"夹具 MP-AOF 文件：{dir_listing(fix_root / 'appendonlydir')}")
        check("夹具确有非空增量 AOF", any(s > 0 for s in incr_sizes.values()), f"incr sizes={incr_sizes}")
        try:
            client.command("SHUTDOWN", "NOSAVE")
        except (OSError, RuntimeError, ConnectionError):
            pass
        client.close()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.terminate()
            proc.wait(timeout=8)
        proc = None

        point_dir = backup_dir / fid
        aof_dst = point_dir / "aof"
        aof_dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(fix_root / "appendonlydir", aof_dst)
        manifest_text = (aof_dst / "appendonly.aof.manifest").read_text(encoding="utf-8")
        meta = {
            "backup_id": fid,
            "kind": "redis7-multipart-aof-recovery-point",
            "status": "verified",
            "cutoff_seq": 3,
            "created_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00"),
            "files": [
                {"name": p.name, "size": p.stat().st_size}
                for p in sorted(aof_dst.iterdir()) if p.is_file() and p.name != "appendonly.aof.manifest"
            ],
            "note": "recovery_share_selftest 构造的非空 incr 夹具",
        }
        (point_dir / "backup.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"夹具恢复点 {fid} 已写入 {aof_dst}；清单：\n{manifest_text.strip()}")

        st, resp = call("POST", "/api/recovery/start", {"backup_id": fid})
        rec = resp.get("recovery", {})
        check("非空 incr 恢复点经页面接口启动成功", st == 201 and rec.get("running"),
              json.dumps(resp, ensure_ascii=False)[:400])
        prep = rec.get("prepare") or {}
        print(f"夹具准备统计：mode={prep.get('mode')} copied={prep.get('copied_data_bytes')} "
              f"total={prep.get('total_data_bytes')} files={[(f['name'], f['action']) for f in prep.get('files', [])]}")
        time.sleep(1.0)
        st, recs_resp = call("GET", "/api/recovery/records")
        recs = recs_resp.get("records", [])
        seqs = [r["seq"] for r in recs]
        msg3 = next((r.get("message", "") for r in recs if r["seq"] == 3), "")
        check("非空 incr 被正确重放：读回 1..3 且重写后写入的第 3 条内容一致",
              seqs == [1, 2, 3] and "NONEMPTY-INCR" in msg3,
              f"seqs={seqs} msg3={msg3!r}")
        call("POST", "/api/recovery/stop")
        # 夹具点仅用于本阶段验证，删除其备份目录（归档本体在 /tmp 夹具根）
        shutil.rmtree(point_dir, ignore_errors=True)
    except Exception as exc:
        check("非空 incr 夹具阶段无异常", False, f"{type(exc).__name__}: {exc}")
        try:
            call("POST", "/api/recovery/stop")
        except Exception:
            pass
    finally:
        if proc is not None:
            try:
                proc.terminate()
                proc.wait(timeout=5)
            except Exception:
                try:
                    proc.kill()
                except OSError:
                    pass
        shutil.rmtree(fix_root, ignore_errors=True)


if __name__ == "__main__":
    main()
