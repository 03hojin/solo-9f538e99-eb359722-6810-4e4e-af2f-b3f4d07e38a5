"""进程级单例服务（Flask 路由与后台封存线程共享）。"""
from . import config
from .faults import faults
from .ledger import Ledger
from .recovery import recovery_manager
from .seal import SealManager

config.ensure_dirs()

ledger = Ledger(config.LEDGER_PATH)
seal_manager = SealManager(ledger)
