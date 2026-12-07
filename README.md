# Redis 7 AOF 后台重写 · 恢复点备份台（Flask + Docker Compose）

值班场景：Redis 7 开启多部分 AOF（MP-AOF）并在后台 `BGREWRITEAOF` 时，
留一份**可独立恢复**的备份。页面可追加带序号的样例记录、触发后台重写、
封存恢复点；封存以**取样时刻最新已确认序号 N 为截点**，备份包含配套的
`appendonly.aof.manifest` 清单与全部数据文件（`*.base.rdb` / `*.incr.aof`）；
用备份启动**独立 Redis**，恰好读回 `1..N` 条记录并与 Flask 写入回执台账
逐字节比对通过后，才原子替换上一个可用恢复点。重写切换撞上封存会自动重试；
重试耗尽则本次封存失败，**原恢复点保持不变**。封存期间写入照常受理，
页面展示写入回执与等候时间。

## 快速启动（Docker Compose）

```bash
cd /workspace
docker compose up -d --build
# 等待 web 健康检查通过（约 20~40s，首次需构建镜像/拉取 redis:7）
docker compose ps
```

- 备份台页面：<http://localhost:8000>
- 线上 Redis（Compose 服务，仅供巡检）：`localhost:6379`
- 用当前恢复点启动的**独立恢复 Redis**：`localhost:6390`（页面点“启动独立 Redis 恢复”后）
  - 宿主直连：`redis-cli -h 127.0.0.1 -p 6390`
  - 或在 Compose 网络内：`docker compose exec redis redis-cli -h rab-web -p 6390 ping`

停止：`docker compose down`（保留 `./backups`、`./data` 与命名卷 `rab-redis-data`）；
彻底重置：`docker compose down -v && rm -rf backups/20* backups/current data/ledger.sqlite3`。

> 镜像说明：`web/Dockerfile` 基于官方 `redis:7` 镜像安装 Python/Flask/redis-py/gunicorn
> （Debian bookworm 包：Flask 2.2、redis-py 4.3）。因此 Web 容器内用于启动
> 校验/恢复实例的 `redis-server` 与线上 `redis` 服务是同一版本，MP-AOF 清单与
> RDB 基础文件格式完全兼容。

## 页面操作流程

1. **① 追加样例记录**：输入内容（可留空）→“追加记录”。序号由 Redis 内 Lua 脚本
   原子完成 `INCR sample:seq` + `SET sample:rec:<n>`，回执显示序号、内容、时间与
   服务端等候毫秒；下方表格保留最近回执。
2. **② 触发后台重写**：“触发 BGREWRITEAOF”，状态卡实时显示重写进行中/耗时/上次结果。
   `redis/redis.conf` 已关闭自动重写（`auto-aof-rewrite-percentage 0`），重写只由人工/封存流程触发。
3. **③ 封存恢复点**：“封存并校验”（或“一键演练：重写期间封存”）。事件流实时展示：
   取样截点 → 复制 AOF 清单+数据文件（碰撞自动重试，黄色 warn）→ 独立 Redis 加载原始捕获 →
   截点对齐（剔除 N 之后的并发写入）→ 隔离实例 `BGREWRITEAOF` 固化 → 归档成品 →
   全新独立 Redis 校验恰好 `1..N` 且比对回执 → 原子切换 `current`。
4. **④ 独立恢复**：选择恢复点 →“启动独立 Redis 恢复”，表格直接展示恢复出的记录；
   也可在“恢复点清单”每行点“校验”（一次性独立实例完整校验）或“恢复”。
   启动准备时，同一卷上的基础 `*.base.rdb` 会以**硬链接复用**（不完整复制一份大 RDB、
   不额外占工作盘），清单与增量 `*.incr.aof` 始终私有复制；状态卡显示
   **本次准备实际复制的数据文件字节数**与每个文件的「硬链接共享 / 复制」动作。
   恢复实例保留 6390 读写入口，演练写入与 `BGREWRITEAOF` 的 AOF 变更只留在
   `backups/runtime/recovery/` 工作区，归档清单和数据文件保持原字节；停止后再次用
   同一点启动仍从原截点读回。卷不支持硬链接（跨设备/文件系统/权限）时自动回退完整
   复制；准备或启动失败会清理本轮工作区并在页面/接口说明原因，可直接重试。
5. **故障注入演练**（页面底部卡片，`ENABLE_FAULT_INJECT=1` 时可用）：
   - “演练：碰撞后重试成功”：注入 2 次捕获失败（共 3 次尝试），封存最终成功并更新 current；
   - “演练：重试耗尽·保留旧点”：注入 10 次失败，3 次尝试全部失败，current 仍指向上一恢复点。

封存进行中右上角状态卡显示任务阶段，左侧写入表单始终可用；自测中并发写入的
服务端等候时间均在 2ms 以内（本机），未被封存阻塞。

## 备份目录结构

```
./backups/
├── current -> 20261206-125603-52a59b/      # 相对符号链接，os.replace 原子切换
├── current-pointer.json                     # current 的 JSON 兜底指针
├── <seal_id>/                              # 每次封存一个目录（时间戳+随机后缀）
│   ├── backup.json                          # 备份清单：截点、文件 sha256、校验报告、完整事件流
│   ├── aof/                                 # ★ 可独立恢复的 AOF 成品（隔离重写后）
│   │   ├── appendonly.aof.manifest         #   配套 AOF 清单
│   │   ├── appendonly.aof.<n>.base.rdb      #   基础数据文件（RDB 前导）
│   │   └── appendonly.aof.<n>.incr.aof      #   增量 AOF 数据文件
│   ├── capture/                             # 直接复制的线上 AOF 原始集（取证/碰撞分析）
│   │   ├── appendonly.aof.manifest ...
│   └── logs/                               # seal.log 事件、各独立实例 redis 日志
├── work/                                    # 一次性校验/暂存目录（结束自动清理）
└── runtime/
    ├── recovery-redis.log                   # 受管恢复实例 redis 日志（失败原因含其尾部）
    └── recovery/                            # 受管恢复实例本轮工作目录（Redis --dir）
        └── appendonlydir/
            ├── appendonly.aof.manifest      #   清单的私有副本（重写换代只影响工作区）
            ├── appendonly.aof.<n>.base.rdb  #   基础 RDB：同卷时为归档文件的硬链接（共享 inode/数据块，0 额外复制）；不支持时为完整副本
            └── appendonly.aof.<n>.incr.aof #   增量 AOF：始终私有复制（演练追加/重写不污染归档）
./data/
└── ledger.sqlite3                           # Flask 写入回执台账（序号→最终载荷/等候时间）
```

> 恢复准备的字节统计（`copied_data_bytes` 实际复制、`shared_data_bytes` 硬链接共享、
> 逐文件 `action=linked/copied`、`mode=hardlink-share/mixed/full-copy`）由
> `POST /api/recovery/start` 与 `GET /api/recovery/status` 的 `recovery.prepare` 返回，
> 页面状态卡与启动 toast 直接展示。开关 `RECOVERY_SHARE_BASE_RDB=0` 可强制始终完整复制
> （Compose 已显式置 `1`；硬链接失败本就会自动回退复制）。

为什么封存流程里有“隔离实例截点对齐 + 再重写”一步：封存期间线上仍在写入，
直接复制的 AOF 可能包含截点 N 之后的记录。封存先把原始捕获在**一次性独立 Redis**
中加载校验，再在该隔离实例内删除 `N` 之后的 `sample:rec:*`、把 `sample:seq` 回退到 N，
然后由该实例自己 `BGREWRITEAOF` 产出“恰好止于截点”的规范 MP-AOF 成品；
最后用成品再启动一个**全新**独立 Redis 做二次校验（序号集合严格等于 `1..N`、
每条载荷与 SQLite 回执逐字节一致、计数器=N）。只有全部通过才提升 current。
原始捕获同时保留在 `capture/` 供审计。

## HTTP API（页面使用的同一套接口）

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/` | 备份台页面 |
| GET | `/api/health` | 后端健康 |
| GET | `/api/status` | 线上 Redis/AOF/重写状态、当前恢复点、活动封存、恢复实例、故障注入状态 |
| POST | `/api/records` | 追加样例记录 `{"message": "..."}` → 回执（seq/wait_ms/payload_sha256） |
| GET | `/api/receipts?limit=50` | 写入回执台账 |
| GET | `/api/records` | 线上 Redis 当前全部样例记录 |
| POST | `/api/rewrite` | 触发线上 `BGREWRITEAOF`（已在跑则返回 already_running） |
| POST | `/api/drill/concurrent` | 同时触发重写+封存（重写期间封存演练） |
| POST | `/api/seals` | 启动封存任务（已有任务运行返回 409） |
| GET | `/api/seals` / `/api/seals/<id>` | 任务列表 / 任务事件流 |
| GET | `/api/backups` / `/api/backups/<id>` | 恢复点列表 / 详情（含 backup.json） |
| POST | `/api/backups/<id>/verify` | 用该点 `aof/` 启动一次性独立 Redis 完整校验 |
| POST | `/api/recovery/start` | `{"backup_id": "..."}` 启动受管恢复实例（默认 current，端口 6390）；返回 `recovery.prepare` 本次准备字节统计与逐文件共享/复制动作；失败返回 409 且本轮工作区已清理 |
| POST | `/api/recovery/stop` | 停止恢复实例（工作区 AOF 变更保留在磁盘，下次启动同点重新从归档准备） |
| GET | `/api/recovery/status` / `/api/recovery/records` | 恢复实例状态（含 `prepare` 字节账） / 读回记录 |
| GET/POST | `/api/admin/fault` | 故障注入控制（`{"capture_fail_times": n}` / `{"reset": true}`），`ENABLE_FAULT_INJECT=0` 关闭 |

## 端到端自测

`scripts/selftest.py` 只用 Python 标准库，驱动上述 API 完成 37 项断言：
追加序号/回执、重写+封存并发、封存期间写入、截点精确性、AOF 清单与数据文件构成、
独立校验、受管恢复读回、恢复准备字节统计契约、碰撞重试成功、重试耗尽保留旧点、旧点仍可恢复。

```bash
# 对已启动的 Compose 栈（或本地原生栈）运行：
BASE_URL=http://localhost:8000 python3 scripts/selftest.py
# 确定性覆盖“封存期间并发写入被截点对齐剔除”分支时，启动 web 前设：
#   SEAL_CAPTURE_DELAY_MS=1500（见 docs/evidence/selftest-run-5-after-share.log）
```

`scripts/recovery_share_selftest.py` 是本轮「恢复准备同卷复用基础 RDB」的专项自测
（32 项断言，同样只用标准库；内含极简 RESP 客户端直连 6390）：

- 追加 48 条大消息封存出基础 RDB 明显大于增量的恢复点；
- 用占位 socket 占住 6390 制造启动失败，断言 409/原因明确/工作区已清理，释放后重试成功
  （端口注入需与 Web 同网络命名空间：本地原生栈或 `docker compose exec` 内运行；
  在宿主对 Compose 栈运行时宿主 6390 被 docker-proxy 占用，该阶段自动 SKIP）；
- 校验 `prepare` 字节账自洽、同卷基础 RDB 与归档**同一 inode（硬链接、nlink≥2）**、
  增量 AOF/清单为私有副本，且 `copied_data_bytes < total_data_bytes`（同卷少复制）；
- 直连 6390 写入演练记录并 `BGREWRITEAOF`，核对工作区清单换代、新 incr 非空，
  而归档 `aof/` 全部文件 sha256/字节前后一致；
- 停止后同一点再次启动，读回恰好 `1..N`、演练数据消失、归档仍不变；
- 用真实 `redis-server` 构造「base.rdb + **非空 incr.aof**」夹具恢复点，验证可启动且
  增量内容正确重放（自动探测 `REDIS_SERVER_BIN`/PATH，找不到则 SKIP 该阶段）；
- 另对硬链接 `EXDEV` 失败回退与 `RECOVERY_SHARE_BASE_RDB=0` 分支做了单元级核对
  （`docs/evidence/share-fallback-unit.log`）。

```bash
# 宿主对 Compose 栈运行（脚本经 ./backups 绑定挂载核对 inode/sha）：
BASE_URL=http://localhost:8000 \
RECOVERY_PORT=6390 \
  python3 scripts/recovery_share_selftest.py
# 宿主没有 redis-server 时，非空 incr 夹具阶段会自动 SKIP；
# 若要在 web 容器内跑完整 32 项（web 镜像基于 redis:7，自带 redis-server；
# 注意构建上下文是 ./web，scripts/ 不在镜像内，需先 cp 进去）：
docker compose cp scripts/recovery_share_selftest.py web:/tmp/recovery_share_selftest.py
docker compose exec -e BACKUP_DIR=/backups web \
  python3 /tmp/recovery_share_selftest.py
# 本地原生栈额外指定解压的 Redis 二进制：
REDIS_SERVER_BIN=/path/to/redis-server \
REDIS_LD_LIBRARY_PATH=/path/to/lib \
BACKUP_DIR=$PWD/backups \
  python3 scripts/recovery_share_selftest.py
```

本仓库 `docs/evidence/` 保留了本轮与上一轮开发环境的真实自测日志、硬链接取证与
产物核对记录（见 `REPORT.md`）。

## 本地原生 Redis 自测（无 Docker 时）

开发沙箱没有 Docker 守护进程，因此本轮实测使用解压运行的 Redis 7.0.15
（Debian 包二进制，MP-AOF 格式与 `redis:7` 一致）+ 本机虚拟env 中的 Flask 运行同一套代码：

```bash
# 1) 启动原生 Redis 7（示例端口 6380，数据目录 ./data/local-live）
redis-server --port 6380 --bind 127.0.0.1 --dir "$PWD/data/local-live" \
  --appendonly yes --appenddirname appendonlydir --save "" \
  --auto-aof-rewrite-percentage 0 --protected-mode no
# 2) 启动 Web（指向原生 Redis 与本地 redis-server 二进制）
REDIS_HOST=127.0.0.1 REDIS_PORT=6380 \
LIVE_AOF_DIR="$PWD/data/local-live/appendonlydir" \
BACKUP_DIR="$PWD/backups" DATA_DIR="$PWD/data" \
REDIS_SERVER_BIN=/path/to/redis-server \
REDIS_LD_LIBRARY_PATH=/path/to/lib  \
SEAL_CAPTURE_DELAY_MS=1500 \
gunicorn -w 1 -k gthread --threads 8 -b 127.0.0.1:8000 --chdir web server:app
# 3) 自测
BASE_URL=http://127.0.0.1:8000 python3 scripts/selftest.py
```

`SEAL_CAPTURE_DELAY_MS=1500` 是自测时序辅助开关：让捕获复制前等待 1.5s，
保证“取样后发起的并发写入”稳定进入被复制的 AOF，从而确定性覆盖截点对齐剔除分支；
生产/Compose 默认 `0`。

## 代码结构

```
web/
├── Dockerfile              # FROM redis:7 + Debian python3-flask/python3-redis/gunicorn
├── requirements.txt        # 本地 venv 开发依赖（Flask 3 / redis-py 5；代码兼容 2.2/4.3）
├── server.py               # gunicorn 入口 server:app
├── backupconsole/
│   ├── config.py           # 环境变量配置
│   ├── app.py              # Flask 工厂 + 兜底错误处理
│   ├── routes.py           # 全部 HTTP API
│   ├── services.py         # 进程级单例（台账/封存管理器）
│   ├── ledger.py           # SQLite 回执台账
│   ├── redis_ops.py        # 原子追加 Lua、状态/重写、记录读取
│   ├── aof.py              # MP-AOF 清单解析/复制/校验/sha256；prepare_recovery_workspace 同卷硬链接复用基础 RDB + 复制字节统计
│   ├── redis_instance.py   # 子进程方式启动独立 redis-server
│   ├── seal.py             # 封存编排、重试、校验、原子提升、恢复点列举
│   ├── recovery.py         # 受管恢复实例：共享式准备、字节账、失败清理、6390 常驻
│   └── faults.py           # 故障注入控制器
├── templates/index.html    # 中文控制台单页
└── static/style.css, app.js
redis/redis.conf            # Redis 7 MP-AOF 配置（关自动重写/关 RDB）
docker-compose.yml          # redis + web 两服务、共享数据卷只读挂载 AOF
scripts/selftest.py                 # 37 项端到端断言（原 35 项 + 恢复准备字节契约 2 项）
scripts/recovery_share_selftest.py  # 本轮专项：同卷少复制/非空 incr/演练重写后再次恢复/失败清理（32 项）
docs/evidence/              # 本轮与上一轮真实自测日志、硬链接取证、产物证据
REPORT.md                   # 已实现功能 / 实测结果 / 待补项
```
