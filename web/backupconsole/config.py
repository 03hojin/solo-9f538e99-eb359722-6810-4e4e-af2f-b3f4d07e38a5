"""运行配置：全部通过环境变量覆盖，便于 Docker Compose 与本地原生 Redis 自测。"""
import os
from pathlib import Path


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


# web/ 目录（容器内为 /app），包目录是 web/backupconsole
WEB_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = WEB_ROOT.parent

BACKUP_DIR = Path(os.environ.get("BACKUP_DIR", str(REPO_ROOT / "backups")))
DATA_DIR = Path(os.environ.get("DATA_DIR", str(REPO_ROOT / "data")))
LEDGER_PATH = DATA_DIR / "ledger.sqlite3"

# 线上 Redis（被备份的业务 Redis）
REDIS_HOST = os.environ.get("REDIS_HOST", "127.0.0.1")
REDIS_PORT = _int("REDIS_PORT", 6379)
REDIS_DB = _int("REDIS_DB", 0)
REDIS_PASSWORD = os.environ.get("REDIS_PASSWORD") or None
REDIS_SOCKET_TIMEOUT = _int("REDIS_SOCKET_TIMEOUT", 10)

# 线上 Redis 的多部分 AOF 目录（内含 appendonly.aof.manifest）。
# Compose 中把 redis 服务的数据卷只读挂载到 /live-data。
LIVE_AOF_DIR = Path(os.environ.get("LIVE_AOF_DIR", "/data/appendonlydir"))

# 用于启动“独立校验/恢复 Redis”的二进制（容器内与 redis 服务同为 redis:7 镜像）
REDIS_SERVER_BIN = os.environ.get("REDIS_SERVER_BIN", "redis-server")
# 本地用解压的 Debian redis 包时，需要附带的 liblzf/libjemalloc 库路径
REDIS_LD_LIBRARY_PATH = os.environ.get("REDIS_LD_LIBRARY_PATH", "")

# 受管恢复实例的固定端口（Compose 发布 6390）
RECOVERY_PORT = _int("RECOVERY_PORT", 6390)
# 一次性校验实例绑定回环地址即可（仅本容器内 Flask 访问）
INSTANCE_BIND = os.environ.get("INSTANCE_BIND", "127.0.0.1")

# “启动独立 Redis 恢复”准备工作区时，是否允许在同一卷上用硬链接复用恢复点的
# 基础 RDB（*.base.rdb），避免完整复制一份大 RDB 多占工作盘。硬链接失败或
# 跨卷时会自动回退完整复制；设为 0/false 则始终完整复制（旧行为）。
RECOVERY_SHARE_BASE_RDB = os.environ.get(
    "RECOVERY_SHARE_BASE_RDB", "1"
).strip().lower() not in ("0", "false", "no", "off", "")

# 封存捕获阶段碰撞重试次数（含首次）
SEAL_MAX_ATTEMPTS = _int("SEAL_MAX_ATTEMPTS", 3)
REWRITE_WAIT_TIMEOUT = _int("REWRITE_WAIT_TIMEOUT", 180)
INSTANCE_START_TIMEOUT = _int("INSTANCE_START_TIMEOUT", 25)

# 自测时序辅助：每次捕获复制前额外等待毫秒数（默认 0，生产不受影响）。
# 本地/CI 端到端自测时设为 ~1500，可让“封存取样后发起的并发写入”稳定进入
# 被复制的 AOF，从而确定性覆盖“截点对齐剔除越界记录”分支。
CAPTURE_DELAY_MS = _int("SEAL_CAPTURE_DELAY_MS", 0)

ENABLE_FAULT_INJECT = os.environ.get("ENABLE_FAULT_INJECT", "1") not in (
    "0",
    "false",
    "False",
    "",
)

APP_VERSION = "1.0.0"


def ensure_dirs() -> None:
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    (BACKUP_DIR / "work").mkdir(parents=True, exist_ok=True)
    (BACKUP_DIR / "runtime").mkdir(parents=True, exist_ok=True)
