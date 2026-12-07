"""与线上 Redis 的交互：原子追加带序号样例记录、状态读取、重写触发/等待。"""
import json
import time

import redis

from . import config

# 原子追加脚本：
#   1) INCR sample:seq 取得本次序号 n（序号只增、已确认）；
#   2) 把载荷里的占位符 "__SEQ__" 替换为真实序号（Lua 内完成，避免两次命令间的空隙）；
#   3) SET sample:rec:<n> = 载荷。
# 整个脚本在 Redis 内原子执行，AOF 中以一条 EVAL 记录，重放后语义不变。
APPEND_LUA = r"""
local seq = redis.call('INCR', KEYS[1])
local body = string.gsub(ARGV[1], '"__SEQ__"', tostring(seq))
redis.call('SET', 'sample:rec:' .. tostring(seq), body)
return seq
"""

SEQ_KEY = "sample:seq"
RECORD_PREFIX = "sample:rec:"


def make_client(host=None, port=None, db=None, password=None, decode_responses=True,
                socket_timeout=None):
    return redis.Redis(
        host=host or config.REDIS_HOST,
        port=int(port or config.REDIS_PORT),
        db=int(config.REDIS_DB if db is None else db),
        password=password if password is not None else config.REDIS_PASSWORD,
        decode_responses=decode_responses,
        socket_timeout=socket_timeout or config.REDIS_SOCKET_TIMEOUT,
        socket_connect_timeout=config.REDIS_SOCKET_TIMEOUT,
        health_check_interval=30,
    )


def ping(client) -> bool:
    try:
        return bool(client.ping())
    except redis.RedisError:
        return False


def server_status(client) -> dict:
    """汇总页面需要的线上 Redis / AOF / 重写状态（字段全部做防御性读取）。"""
    try:
        info = client.info()
    except redis.RedisError:
        return {"reachable": False}

    def _flag(key):
        try:
            return bool(int(info.get(key, 0) or 0))
        except (TypeError, ValueError):
            return False

    def _int(key):
        try:
            return int(info.get(key, 0) or 0)
        except (TypeError, ValueError):
            return 0

    return {
        "reachable": True,
        "redis_version": info.get("redis_version"),
        "redis_mode": info.get("redis_mode"),
        "uptime_seconds": _int("uptime_in_seconds"),
        "connected_clients": _int("connected_clients"),
        "used_memory_human": info.get("used_memory_human"),
        "aof_enabled": _flag("aof_enabled"),
        "aof_rewrite_in_progress": _flag("aof_rewrite_in_progress"),
        "aof_rewrite_scheduled": _flag("aof_rewrite_scheduled"),
        "aof_last_bgrewrite_status": info.get("aof_last_bgrewrite_status"),
        "aof_last_write_status": info.get("aof_last_write_status"),
        "aof_current_size": _int("aof_current_size"),
        "aof_base_size": _int("aof_base_size"),
        "aof_current_rewrite_time_sec": info.get("aof_current_rewrite_time_sec"),
        "aof_last_rewrite_time_sec": info.get("aof_last_rewrite_time_sec"),
    }


def append_sample(client, message: str, created_at: str, created_ts: float):
    """追加一条带序号样例记录，返回 (seq, 最终载荷 JSON, Redis 往返毫秒)。"""
    # 先放占位序号，Lua 内用真实 INCR 结果替换，保证载荷内 seq 与键名序号一致。
    payload = {
        "seq": "__SEQ__",
        "message": message,
        "created_at": created_at,
        "ts": round(float(created_ts), 3),
    }
    payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))

    t0 = time.perf_counter()
    seq = int(client.eval(APPEND_LUA, 1, SEQ_KEY, payload_json))
    redis_ms = (time.perf_counter() - t0) * 1000.0

    final_payload = payload_json.replace('"__SEQ__"', str(seq), 1)
    return seq, final_payload, redis_ms


def latest_seq(client) -> int:
    value = client.get(SEQ_KEY)
    return int(value) if value is not None else 0


def read_sample_records(client) -> dict:
    """返回 {序号: 记录载荷原始 JSON 字符串}。"""
    records = {}
    for key in client.scan_iter(match=RECORD_PREFIX + "*", count=1000):
        try:
            seq = int(key.rsplit(":", 1)[1])
        except (ValueError, IndexError):
            continue
        records[seq] = client.get(key)
    return records


def trigger_rewrite(client) -> dict:
    """触发 BGREWRITEAOF；已有重写在跑时返回 already_running 而不是抛错。"""
    status = server_status(client)
    if status.get("aof_rewrite_in_progress") or status.get("aof_rewrite_scheduled"):
        return {"started": False, "reason": "already_running"}
    try:
        client.bgrewriteaof()
        return {"started": True, "reason": "triggered"}
    except redis.ResponseError as exc:
        if "already in progress" in str(exc).lower():
            return {"started": False, "reason": "already_running"}
        raise


def wait_rewrite_done(client, timeout=None, poll=0.4):
    """等待一次 AOF 重写结束（in_progress 与 scheduled 均清零）。"""
    timeout = timeout or config.REWRITE_WAIT_TIMEOUT
    deadline = time.time() + timeout
    while time.time() < deadline:
        status = server_status(client)
        if not status.get("aof_rewrite_in_progress") and not status.get("aof_rewrite_scheduled"):
            return status
        time.sleep(poll)
    raise TimeoutError(f"等待 AOF 重写完成超时（{timeout}s）")
