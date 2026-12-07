"""Flask 侧写入回执台账（SQLite）。

每条样例记录在 Redis 中原子写入的同时，把“最终落库的 JSON 载荷”和服务端
等候时间记入台账。封存后的独立 Redis 校验会把恢复出的记录与本台账逐序号比对，
因此校验不依赖线上 Redis（封存期间线上仍在写入也不影响截点判定）。
"""
import hashlib
import sqlite3
import threading
from datetime import datetime


def now_iso() -> str:
    """本地时区 ISO8601 毫秒时间戳。"""
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class Ledger:
    def __init__(self, path):
        self.path = str(path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS receipts (
                    seq            INTEGER PRIMARY KEY,
                    message        TEXT NOT NULL,
                    payload_json   TEXT NOT NULL,
                    payload_sha256 TEXT NOT NULL,
                    created_at     TEXT NOT NULL,
                    created_ts     REAL NOT NULL,
                    wait_ms        REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS seals (
                    seal_id      TEXT PRIMARY KEY,
                    cutoff       INTEGER,
                    status       TEXT NOT NULL,
                    created_at   TEXT NOT NULL,
                    finished_at  TEXT
                );
                """
            )
            self._conn.commit()

    def add_receipt(self, seq, message, payload_json, created_at, created_ts, wait_ms):
        digest = sha256_text(payload_json)
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO receipts
                    (seq, message, payload_json, payload_sha256, created_at, created_ts, wait_ms)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (int(seq), message, payload_json, digest, created_at, float(created_ts), float(wait_ms)),
            )
            self._conn.commit()
        return digest

    def receipts(self, limit=50, offset=0):
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT seq, message, payload_json, payload_sha256, created_at, created_ts, wait_ms
                FROM receipts ORDER BY seq DESC LIMIT ? OFFSET ?
                """,
                (int(limit), int(offset)),
            ).fetchall()
        out = []
        for r in rows:
            out.append(
                {
                    "seq": r["seq"],
                    "message": r["message"],
                    "payload_json": r["payload_json"],
                    "payload_sha256": r["payload_sha256"],
                    "created_at": r["created_at"],
                    "wait_ms": round(r["wait_ms"], 2),
                }
            )
        return out

    def receipt_count(self) -> int:
        with self._lock:
            return self._conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0]

    def max_seq(self):
        with self._lock:
            row = self._conn.execute("SELECT MAX(seq) FROM receipts").fetchone()
        return row[0] or 0

    def payloads_up_to(self, cutoff: int) -> dict:
        """{seq: 最终载荷 JSON 字符串}，用于恢复后逐字节比对。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT seq, payload_json FROM receipts WHERE seq <= ? ORDER BY seq",
                (int(cutoff),),
            ).fetchall()
        return {r["seq"]: r["payload_json"] for r in rows}

    def record_seal(self, seal_id, cutoff, status, created_at, finished_at=None):
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO seals (seal_id, cutoff, status, created_at, finished_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(seal_id) DO UPDATE SET
                    cutoff=excluded.cutoff, status=excluded.status, finished_at=excluded.finished_at
                """,
                (seal_id, cutoff, status, created_at, finished_at),
            )
            self._conn.commit()

    def list_seals(self, limit=50):
        with self._lock:
            rows = self._conn.execute(
                "SELECT seal_id, cutoff, status, created_at, finished_at FROM seals ORDER BY created_at DESC LIMIT ?",
                (int(limit),),
            ).fetchall()
        return [dict(r) for r in rows]

    def close(self) -> None:
        with self._lock:
            self._conn.close()
