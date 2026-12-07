# 验收报告：Redis 7 AOF 后台重写备份恢复台

日期：2026-12-07（第二轮：恢复准备同卷复用基础 RDB）　项目目录：`/workspace`　入口：`docker compose up -d --build` → <http://localhost:8000>（恢复 Redis 宿主 `localhost:6390`）

---

# 第二轮（2026-12-07）：「启动独立 Redis 恢复」准备优化——同卷复用基础 RDB + 复制字节可见 + 失败可重试

## 2.1 需求与实现对照

| 本轮要求 | 实现 | 实测 |
|---|---|---|
| 启动恢复演练时完整复制基础 RDB、工作盘多放一份 | 旧逻辑 `RecoveryManager.start()` 调 `aof.copy_aof_snapshot()` 把恢复点 `aof/`（含大 `*.base.rdb`）整目录字节复制到 `runtime/recovery/appendonlydir` | 已定位并替换该准备路径 |
| 同一卷能共享文件数据时复用基础 RDB | 新 `aof.prepare_recovery_workspace()`：清单解析后，对 `type=b` 的基础 RDB 在源/目标 `st_dev` 相同且开关开启时用 `os.link` 建**硬链接**共享同一 inode/数据块（`bytes_copied=0`）；清单与 `*.incr.aof` 始终私有复制（演练追加/重写会写它们，共享会污染归档） | 专项 32/32 通过；77 215 B 基础 RDB 归档与工作区 `ino=20598681 nlink=2`；工作区 `du` 仅 12K（共享 inode 跨两树只计一次）；API `copied_data_bytes=0 / shared_data_bytes=77215` |
| 增量 AOF 有内容的恢复点也要能启动 | 准备逻辑对 incr 一律私有字节复制，Redis 启动按清单重放 base+incr；新增真实「base+非空 incr」夹具端到端验证 | 夹具 base 210 B + incr 165 B（重写后写入第 3 条）→ 页面接口启动 201，读回 `[1,2,3]` 且第 3 条内容含 `NONEMPTY-INCR`；专项断言通过 |
| 页面显示本次准备实际复制的数据文件字节数 | `/api/recovery/start` 与 `/api/recovery/status` 的 `recovery.prepare` 返回 `copied_data_bytes/total_data_bytes/shared_data_bytes/mode/same_volume/files[].action`；前端新增 `fmtBytes` 与准备明细卡（大字实际复制字节、共享量、每文件「硬链接共享/复制」chip、同卷标签），启动 toast 同步显示 | Flask 3 主栈与 Flask 2.2 兼容栈均验证字段与页面标记；`node --check` 通过；37 个 JS DOM 引用与 41 个 HTML id 全部对应 |
| 保留 6390 读写入口 | Compose 仍发布 `6390:6390`；受管实例仍 `bind=0.0.0.0` 固定端口；专项脚本用原生 RESP 直连 127.0.0.1:6390 完成 PING/SET/BGREWRITEAOF/GET | PING→PONG；6 条演练写入 + 重写后 1 条全部读回；`redis-cli -h 127.0.0.1 -p 6390` 路径不变 |
| 演练写入和 BGREWRITEAOF 的 AOF 变更都留在工作区 | 变更只发生在 `backups/runtime/recovery/`：incr 是私有副本、重写在工作区换代清单/新 seq 文件；停止不删工作区；下一次启动才整体重建 | 演练后工作区清单由 seq 2 换代为 `appendonly.aof.3.base.rdb(77607B)+.incr.aof(166B)`；工作区出现新代次文件且 incr 非空 |
| 归档清单和数据文件保持原字节 | 基础 RDB 虽硬链接，但 Redis 重写只 unlink 工作区目录项（归档目录项/inode 不受影响）；manifest/incr 为私有副本。脚本对归档 `aof/` 三文件做 sha256+size 指纹，演练后与二次重启后两次比对 | 指纹前后完全一致（`recovery-share-selftest.log` 第 63、80 行 PASS） |
| 停止后再次用同一点启动，仍从原截点读回 | 每次 `start()` 先清 `run_root` 再从归档重新准备（硬链接+私有副本），与上一轮演练数据隔离 | 停止→同点再启动：`/api/recovery/records` 序号严格 `1..48`；RESP 查 `drill:marker` 与 `sample:rec:49` 均为 nil；归档指纹仍不变 |
| 卷不支持复用时可完整复制 | `os.link` 捕获 `OSError`（EXDEV/EPERM/EOPNOTSUPP 等）自动回退 `_copy_file_hashed`；`RECOVERY_SHARE_BASE_RDB=0` 可强制复制 | 单元测试注入 `os.link` 抛 EXDEV → `mode=full-copy、copied=51234` 且字节一致；开关关闭分支同样通过（`share-fallback-unit.log`） |
| 准备或启动失败，清理本轮工作区并说明原因，之后可重试 | `RecoveryManager.start()` 把准备+启动包在 try/except：失败时 stop 半成品进程、复位内存状态、`shutil.rmtree(run_root)`，抛出含原因与「已清理…请排查后重试」的 `RuntimeError`（路由→409 `error`）；前端粘性错误条（不被 1.5s 状态轮询覆盖）+ toast | 占位 socket 占住 6390：首次启动 409，错误含 `RedisInstanceError`/`Address already in use`/「已清理」「重试」；`runtime/recovery` 已删除；释放端口后重试 201 成功 |
| 用 Docker Compose 启动备份页 | `docker-compose.yml` 已加 `RECOVERY_SHARE_BASE_RDB=1`；Compose v2 `config --quiet` 通过；交付目标命令不变 | 本沙箱无 Docker 守护进程且无权限运行（见 2.4），改用**同一套代码、同一端口布局、同一 Redis 7 二进制**原生端到端验证；Compose 路径待有 Docker 环境按 2.5 复跑 |
| 交付前核对改动、自测并写清内容/结果/待补项 | 本报告 + 5 份本轮新证据（2 份专项/回归日志、1 份硬链接取证、1 份回退单测日志、1 份 Flask2.2 兼容冒烟）；`scripts/recovery_share_selftest.py` 可复跑；原 35 项套件扩为 37 项全绿 | 见 2.3 |

## 2.2 实现内容（改动清单）

| 文件 | 改动 |
|---|---|
| `web/backupconsole/aof.py` | 新增 `same_filesystem()`、`_link_or_copy_file()`（优先 `os.link`，失败回退哈希复制）、`prepare_recovery_workspace()`：按清单逐文件准备工作区，base RDB 同卷硬链接、manifest/incr 私有复制，返回完整字节统计与每文件动作；原有 `copy_aof_snapshot()`（封存捕获/归档/一次性校验仍用完整复制）保持不变 |
| `web/backupconsole/config.py` | 新增 `RECOVERY_SHARE_BASE_RDB`（环境变量 `RECOVERY_SHARE_BASE_RDB`，默认开；置 `0/false/no/off` 强制完整复制） |
| `web/backupconsole/recovery.py` | 重写 `RecoveryManager.start()`：固定本轮工作根 `BACKUP_DIR/runtime/recovery`；调用新准备函数并保存 `prepare_info`；准备/启动失败统一回收进程+清理本轮工作区+抛出可读原因；`status()` 输出 `prepare` 与 `workspace`；`stop()` 保留工作区 AOF 变更；6390/0.0.0.0 与单实例语义不变 |
| `web/static/app.js` | 新增 `fmtBytes()`、`renderRecoveryPrepare()`；`renderRecoveryStatus()` 渲染字节账与文件动作；新增 `recoveryStartError` 粘性错误态与 `renderRecoveryError()`；启动按钮文案/ toast 展示实际复制字节；停止提示说明工作区保留与重启语义 |
| `web/templates/index.html` | 恢复卡片新增机制说明 hint（硬链接复用、私有复制、字节显示、变更留工作区、失败清理重试） |
| `web/static/style.css` | 新增 `.recovery-status.error`、`.recovery-prepare`、`.bytes-big`、`.chip-link/.chip-copy` 样式 |
| `docker-compose.yml` | web 服务显式注入 `RECOVERY_SHARE_BASE_RDB: "1"` 并注释回退语义；端口发布 `8000/6390` 与卷挂载不变 |
| `scripts/selftest.py` | 原 35 项保留，恢复启动段新增 2 项 `prepare` 字节契约断言（共 **37 项**） |
| `scripts/recovery_share_selftest.py` | **新增** 32 项专项自测（纯标准库；HTTP 驱动 + 原生 RESP 连 6390 + 宿主文件系统 inode/sha 核对 + 可选真实 redis-server 非空 incr 夹具 + 端口冲突失败清理重试） |
| `README.md` / `REPORT.md` | 同步机制、API 字段、复跑命令（含 `docker compose exec web ...` 容器内跑法）、本轮结果与待补项 |

关键安全不变量：**归档点 `backups/<id>/aof/` 对恢复流程只读**。硬链接只用于不可变的基础 RDB；Redis 重写换代时删除的是工作区目录项，归档目录项与 inode 数据不受影响；会被追加/截断/换代的 manifest 与 incr 一律是私有副本。封存、一次性校验、current 原子提升、故障重试等既有路径零改动。

## 2.3 实测结果（本沙箱真实执行）

**测试栈（与 Compose 等价）**：Debian 12 bookworm 沙箱（内核 7.0.0-44-generic，用户 `node` uid 1000，`CapEff=0`）；
Redis 7.0.15 官方 Debian 包（`redis-server_7.0.15-1~deb12u7` + `libjemalloc2_5.3.0-1` + `liblzf1_3.6-4+b3`）解压到 `/tmp/redis7-root` 运行；
线上 Redis 监听 `127.0.0.1:6379`，MP-AOF 目录 `/workspace/data/local-live/appendonlydir`；
Web 用 `/tmp/venv`（Python 3.11 + Flask 3.0.3 + redis-py 5.0.8 + gunicorn 27）以与 `docker-compose.yml` 相同的环境变量和**同一份 `/workspace/web` 代码**启动于 `127.0.0.1:8000`；受管恢复实例固定 `0.0.0.0:6390`。
`/workspace` 是独立 ext4 挂载（`st_dev=64512`），归档与 `runtime/` 同卷，硬链接条件与 Compose 的 `./backups:/backups` 绑定挂载一致。

1. **专项自测 `scripts/recovery_share_selftest.py`：32/32 全部通过，退出码 0**
   日志：[`docs/evidence/recovery-share-selftest.log`](docs/evidence/recovery-share-selftest.log)（最终交付脚本版本的干净环境轮，恢复点 `20261207-142355-e2fc0c`，截点 48；脚本另含宿主对 Compose 运行时端口冲突阶段自动 SKIP 的可移植处理，本轮为同网络命名空间原生栈，4 项冲突断言完整执行）。
   关键摘录：
   ```
   [PASS] 端口被占时恢复启动返回 409 / 失败原因明确 / 提示已清理且可重试 / 启动失败后本轮工作区已清理
   [PASS] 启动恢复成功（201 running；冲突阶段后为重试）
   prepare: mode=mixed same_volume=true total_data_bytes=77215
            copied_data_bytes=0  shared_data_bytes=77215  linked_count=1 copied_count=1
   [PASS] 同卷且基础 RDB 走硬链接共享（至少 1 个 linked）
   [PASS] 本次实际复制数据字节少于数据总量（同卷少复制）
   [PASS] 文件系统层核对：共享基础 RDB 与归档同一 inode（硬链接）
     LINK appendonly.aof.2.base.rdb art_ino=20598681 work_ino=20598681 nlink=2
     字节账：数据总量 75.4KB，实际复制 0B，硬链接共享 75.4KB
   [PASS] 6390 RESP PING/PONG / 恢复实例 BGREWRITEAOF 完成 status=ok
   [PASS] 演练写入+重写后归档 aof 清单与数据文件 sha256/字节完全不变
   演练后工作区清单：file appendonly.aof.3.base.rdb seq 3 type b / file appendonly.aof.3.incr.aof seq 3 type i（incr 166 B）
   [PASS] 停止后再次用同一点启动仍恰好读回原截点 1..N（演练数据不残留）
   [PASS] 非空 incr 被正确重放：读回 1..3 且重写后写入的第 3 条内容一致
          夹具准备统计：mode=mixed copied=165 total=375 files=[('...base.rdb','linked'), ('...incr.aof','copied')]
   通过 32 / 32，失败 0 → RECOVERY_SHARE_OK
   ```
2. **硬链接取证**：[`docs/evidence/recovery-share-inspection.txt`](docs/evidence/recovery-share-inspection.txt)
   与上面同一轮（点 `20261207-142355-e2fc0c`）记录 `df -T`、`st_dev=64512`、`find -printf ino/nlink/size`、双方 `sha256sum`、inode 相等判定 `same_inode=YES_HARDLINK`（base `ino=20598681` nlink=2、77 215 B；incr/manifest inode 不同 nlink=1）、`du` 对比（归档树 84K、工作区 12K 实际块；`du -sb` 工作区 8280 B 因共享 inode 只在归档侧计一次）与 `/api/recovery/status` 的 prepare JSON。
3. **回退分支单元核对**：[`docs/evidence/share-fallback-unit.log`](docs/evidence/share-fallback-unit.log)
   - CASE1 同卷：base 硬链接同 inode、非空 incr（1234 B）私有复制，`copied=1234/shared=50000`；
   - CASE2 注入 `os.link` 抛 `EXDEV`：自动完整复制，`mode=full-copy、copied_data_bytes=51234`，内容逐字节一致；
   - CASE3 `share_base=False`：全部完整复制。`SHARE_FALLBACK_UNIT_OK`。
4. **全量回归 `scripts/selftest.py`：37/37 通过，退出码 0**
   日志：[`docs/evidence/selftest-run-5-after-share.log`](docs/evidence/selftest-run-5-after-share.log)（清空 `backups/`、`data/ledger.sqlite3`、`data/local-live` 后用 `SEAL_CAPTURE_DELAY_MS=1500` 启动，与第一轮 `selftest-final` 同确定性条件；新增两项：`恢复准备返回字节统计（实际复制/共享）`、`恢复准备动作合法且复制字节不超过数据总量` 均 PASS；原碰撞重试/终败保留旧点/旧点恢复等 35 项全绿，对齐事件精确剔除 `[6,7,8,9]` 分支照常覆盖）。
   - 如实记录：曾在**未清空**且未设延时钩子的运行栈上先跑过一次原套件，出现 2 个失败，均为自测脚本的环境假设/时序问题（内容比对固定取 `seq<=5` 期望本脚本刚写入的 5 条，而专项脚本的 48 条大记录已占用 1..48；对齐剔除断言依赖 1.5s 捕获延时确定性地把并发写入纳入捕获），与本次产品改动无关；按文档约定在全新环境+延时钩子复跑即 37/37。
5. **容器同代依赖兼容冒烟**：[`docs/evidence/flask22-compat-smoke.log`](docs/evidence/flask22-compat-smoke.log)
   另起 gunicorn（8001）以 `PYTHONPATH=/tmp/py22` 加载 **Flask 2.2.5 + Werkzeug 2.3.8 + redis-py 4.3.6**（与 `web/Dockerfile` 基于 `redis:7` + Debian bookworm `python3-flask/python3-redis/gunicorn` 同代）跑同一代码：`/api/health` 200、`POST /api/records` 201（seq=60，wait 0.96ms）、`/api/status` 达 Redis 7.0.15；对 current 点 `20261207-140109-eeb107`（截点 58）启动恢复：prepare `linked=1 shared=78412 copied=0`，读回严格 `1..58`；首页含共享说明、`app.js` 含新渲染函数；停止正常。`FLASK22_COMPAT_SMOKE OK`。
6. **静态与 Compose 校验**：`python -m py_compile` 覆盖全部模块与两个脚本通过；`node --check web/static/app.js` 通过；前端 37 个 `$('#id')` 引用在 41 个 HTML id 中无缺失；PyYAML 解析 `docker-compose.yml` 通过；下载 Compose v2.32.4 客户端执行 `docker-compose -f docker-compose.yml config --quiet` 成功，解析出 redis/web 两服务、`6379/8000/6390` 端口、`./backups`、`./data` 绑定与 `redis-data:/live-data:ro` 卷。另核对官方 `redis:7` Debian 镜像 Dockerfile：创建 uid 999 `redis` 用户但**不设置 `USER`**，故 web 镜像的 apt 构建与 gunicorn 以 root 运行，绑定挂载写 `/backups` 与同卷硬链接均有权限；redis 服务仍由 entrypoint 降权运行。

## 2.4 为什么没有在本沙箱实际 `docker compose up`

本环境 `which docker` 无二进制、无 `/var/run/docker.sock`、无 dockerd/podman；当前用户 `node` 无 sudo、`CapEff=0`；`unshare -Urn` 在默认与关闭沙箱两种方式下均 `Operation not permitted`（内核虽有 `unprivileged_userns_clone=1`，但容器策略禁止命名空间），rootless Docker 也无法运行。因此本轮与第一轮一样**无法在此真正构建/启动 Compose 栈**；已用「真实 Redis 7.0.15 二进制 + 同一套 `/workspace/web` 代码 + 相同端口/环境变量/目录布局 + 两代 Flask 依赖」完成等价端到端验证，并对 Compose 文件做了客户端级配置校验。在有 Docker 的交付环境执行下面 2.5 即可做最终 acceptance。

## 2.5 交付环境复跑步骤（有 Docker 时）

```bash
cd /workspace
docker compose up -d --build
docker compose ps                       # 两个服务 healthy；8000/6390/6379 已发布
# 浏览器打开 http://localhost:8000，④ 卡片启动任一恢复点，
# 状态卡应显示“本次准备实际复制数据文件 …”与 base RDB 的“硬链接共享”chip。
# 宿主跑专项（纯标准库；经 ./backups 绑定挂载核对 inode/sha；
# 宿主无 redis-server 时非空 incr 夹具阶段自动 SKIP）：
BASE_URL=http://127.0.0.1:8000 python3 scripts/recovery_share_selftest.py
# 要在 web 容器内跑完整 32 项（镜像自带 redis-server；构建上下文是 ./web，
# scripts/ 不在镜像内，先 cp）：
docker compose cp scripts/recovery_share_selftest.py web:/tmp/recovery_share_selftest.py
docker compose exec -e BACKUP_DIR=/backups web python3 /tmp/recovery_share_selftest.py
# 原回归套件（同样在宿主执行；容器内可用 docker compose cp 后运行）：
BASE_URL=http://localhost:8000 python3 scripts/selftest.py
```

## 2.6 本轮待补项 / 已知限制（在第一轮 8 条基础上更新）

1. **Compose 实际构建/启动仍待有 Docker 的环境执行一次**（本沙箱无守护进程且禁 user namespace）；Compose 语法、配置解析、Dockerfile 权限前提与等价原生栈均已验证。
2. 未做真实浏览器自动化（无 Chromium/Playwright）；新前端经 `node --check`、DOM id 一致性、静态资源 200 与 API 契约覆盖，渲染逻辑未在浏览器中点击走查。
3. 硬链接共享依赖基础 RDB 与工作区位于同一文件系统——二者都在 `BACKUP_DIR` 下（Compose 中同为 `./backups` 绑定挂载），代码另以 `st_dev` 判定并在 `os.link` 失败时自动完整复制（已注入 EXDEV 验证）。未使用 reflink/COW 共享；若未来 `BACKUP_DIR` 被拆到不同卷，会自动走完整复制，字节统计如实反映。
4. 受管恢复实例仍为单实例、固定 6390；web 进程被强杀后可能残留孤儿 redis 占用 6390，此时新的失败清理路径会返回端口冲突原因并清理本轮工作区，但孤儿进程需人工/容器重启回收（第一轮限制 5 的延续）。
5. 验证用运行态产物（测试恢复点、`data/ledger.sqlite3`、`data/local-live`、`backups/runtime`）在交付前已清空，仅保留 `.gitkeep` 与 `docs/evidence/` 证据；代码改动按约定未提交 git（需要时可再整理提交）。
6. 第一轮的其他限制不变：任务表在单 worker 内存、无认证鉴权、Compose 默认开启故障注入接口（对外应设 `ENABLE_FAULT_INJECT=0` + 反代鉴权/TLS）、备份无轮转/异地/加密、AOF `everysec` 尾部延迟由截点+前缀校验兜底。

---

# 附录 A：第一轮（2026-12-06）基线验收报告（原文保留）

## A.1 需求与实现对照（第一轮，35 项自测基线）



| 需求 | 实现 | 验证方式 |
|---|---|---|
| Flask 做 Redis 7 备份页 | `web/`（Flask 3 开发 / 兼容镜像内 Flask 2.2）+ 原生中文单页 `templates/index.html` + `static/app.js`（零外部 CDN 依赖） | 页面与静态资源 HTTP 200；37 个 JS 引用的 DOM id 全部存在 |
| 可追加带序号的样例记录 | Lua 原子脚本 `INCR sample:seq` + `SET sample:rec:<n>`，载荷内含序号/内容/时间；SQLite 回执台账记录最终载荷与等候时间 | 自测追加 5 条序号 `[1..5]`、并发 4 条 `[6..9]` 全部回执；回执 `wait_ms` 0.6–1.3ms |
| 触发后台重写 | `POST /api/rewrite` → `BGREWRITEAOF`；页面轮询 `INFO persistence` 的 `aof_rewrite_in_progress/scheduled`、`aof_last_bgrewrite_status` 与耗时；`redis.conf` 关闭自动重写 | 自测触发成功；封存流程内隔离实例重写多次返回 `status=ok` |
| 以取样时最新已确认序号为截点 | 封存第一步 `GET sample:seq` 得 N 并写入任务/`backup.json`；追加脚本原子性保证该序号即已确认前缀 | 三轮自测中 `job.cutoff` 与取样前最后回执序号一致（5、10、11） |
| 备份含配套 AOF 清单和数据文件 | 复制 `appendonly.aof.manifest` 及其列出的 `*.base.rdb`/`*.incr.aof`，逐文件 sha256；成品目录 `backups/<id>/aof/` 为标准 MP-AOF 集 | 产物核对：清单 `file appendonly.aof.3.base.rdb seq 3 type b` + `...incr.aof`；sha256 全部 `match=True`；API 文件列表含 manifest+数据文件 |
| 用备份启动独立 Redis 恰好读回截至截点记录 | `redis_instance.py` 以子进程启动独立 `redis-server`（独立工作目录/随机端口/独立进程）；先校验原始捕获，再在隔离实例剔除 N 后记录并回退计数器、自行重写固化；最后用成品启动**第二个全新独立 Redis**，断言序号集合严格 `1..N`、载荷与 SQLite 回执逐字节一致、计数器=N | 最终自测 35/35；如截点 5 的点在端口 39809 读回恰好 5 条且内容一致；current（截点 10）在端口 53029/受管 6390 读回恰好 10 条 |
| 校验通过才可替换上一个可用恢复点 | 仅在全部校验通过后 `promote_current()`：`current` 临时符号链接 + `os.replace` 原子改名，另写 `current-pointer.json` | 失败演练后 `GET /api/backups` 的 `current` 仍为旧点 `20261206-125603-52a59b`，`/api/status` 一致，旧点可再次启动恢复并读回 1..10 |
| 重写切换撞上封存可重试 | 捕获以清单为准复制+重新解析校验+独立实例加载+截点内完整性检查；`ManifestError/CollisionError/启动失败` 按 `SEAL_MAX_ATTEMPTS=3` 指数退避重试（0.3s/0.6s） | 故障注入 2 次碰撞 → 第 3 次成功，任务 `attempt=3 retry=2`，事件流含两条 warn 重试；自然碰撞与注入走同一异常分支 |
| 最终失败保留原恢复点 | 重试耗尽抛 `SealError`，失败路径**不调用** promote；写 `status=failed` 的 `backup.json` 与完整事件；`current` 不动 | 注入 10 次失败 → 封存 #3 失败（5.40s、3 次尝试）；current 保持 #2；#2 恢复读回 `1..10` 全对 |
| 封存期间仍接受写入，页面显示回执和等候时间 | 封存跑在后台线程，写入接口无锁、不等待封存；回执含服务端 `wait_ms` 与 Redis 往返；页面回执表 + 最新回执卡 + 前端往返耗时 | 封存 #1 期间并发写入 6–9 全部 201，最大 `wait_ms=1.32ms`；封存事件证实捕获到 9 条并精确剔除 `[6,7,8,9]` |
| Docker Compose 启动 | `docker-compose.yml`：`redis:7`（健康检查、AOF 配置、命名卷）+ `web`（`web/Dockerfile` 基于 `redis:7` 装 Python/Flask/redis-py/gunicorn，发布 8000/6390，只读共享 redis 数据卷到 `/live-data`） | compose YAML 解析通过、服务/卷/网络齐全；镜像内依赖版本用同代包做了兼容冒烟（见下） |
| 收尾核对改动并自测、写明结果与待补项 | 本报告 + `docs/evidence/` 日志；`scripts/selftest.py` 可复跑 | 见下 |

## 二、实测环境（如实说明）

- 本 Agent 沙箱**没有 Docker CLI、没有 dockerd、也没有 `/var/run/docker.sock`**（关闭沙箱重试同样不存在），
  因此无法在本轮实际执行 `docker compose up --build`。Compose 交付物已通过 YAML 解析与逐文件审查，
  并在沙箱内用**真实 Redis 7 二进制 + 同一套 Flask 代码**完成端到端验证：
  - Redis：Debian 官方源 `redis-server 7.0.15-1~deb12u7` 解压到 `/tmp/redis7-deb`（含 liblzf1/libjemalloc2 依赖），
    以 MP-AOF 模式运行于 `127.0.0.1:6380`，配置与 `redis/redis.conf` 同策略（appendonly、关自动重写、关 RDB）。
  - 主测 Web：Python 3.11 venv，Flask 3.0.3 + redis-py 5.0.8 + gunicorn 22.0.0（gthread 1 worker/8 线程），
    业务代码与容器内完全同一份 `/workspace/web`。
  - 兼容冒烟：另用 `--target` 安装 **Flask 2.2.5 + Werkzeug 2.3.8 + redis-py 4.3.6**
    （与 `redis:7` 镜像内 Debian bookworm `python3-flask/python3-redis/gunicorn` 同代），
    以 Flask 内置服务器在 8001 端口启动同一应用：`/api/health` 200（2.8ms）、
    `POST /api/records` 201（seq=12，wait 0.64ms）、`/api/status` 显示 Redis 7.0.15 可达。
  - 静态检查：`node --check web/static/app.js` 通过；`python -m py_compile` 全部模块通过；
    `yaml.safe_load(docker-compose.yml)` 通过；前端 41 个 HTML id 与 37 个 JS 选择器引用核对无缺失。

## 三、最终自测结果（35/35 全部通过）

命令：`BASE_URL=http://127.0.0.1:8000 python3 scripts/selftest.py`
完整日志：[`docs/evidence/selftest-final.log`](docs/evidence/selftest-final.log)（退出码 0，耗时 20.1s；
该轮为确定性覆盖对齐分支设置了 `SEAL_CAPTURE_DELAY_MS=1500`，每次捕获增加 1.5s 等待；
不带该钩子的同类全套自测约 8–10s，见 `selftest-run-2.log`/`selftest-run-3.log`）。

交付前又在**清空全部运行态、使用最终磁盘代码**的环境跑了精简冒烟
（[`docs/evidence/final-smoke-after-cleanup.log`](docs/evidence/final-smoke-after-cleanup.log)）：
追加 3 条 → 触发重写 → 封存（第 1 次尝试成功，cutoff=3）→ current 原子切换 →
页面同款恢复接口启动独立 Redis，读回序号 `[1, 2, 3]` 且消息逐字一致，`FINAL_SMOKE_OK`。

```
通过 35 / 35，失败 0
全部断言通过 ✅
```

关键断言摘录：

- `[PASS] 封存取样截点等于取样前最新已确认序号 N0 -- sampled cutoff=5 vs n0=5`
- `[PASS] 封存期间仍接受写入（4 条全部回执） -- cutoff=5, concurrent seqs=[6, 7, 8, 9]`
- `[PASS] 并发写入等候时间有记录且未被封存阻塞 -- max_wait_ms=1.32`
- `[PASS] 对齐事件精确剔除截点后的并发写入 [6, 7, 8, 9]`
- `[PASS] 备份包含 AOF 清单 appendonly.aof.manifest` 且含 `*.base.rdb`/`*.incr.aof`
- `[PASS] 备份独立校验通过（恰好 1..N0） -- {"ok": true, "cutoff": 5, "record_count": 5, "counter": 5, "problems": [], "redis_version": "7.0.15"}`
- `[PASS] 恢复 Redis 恰好读回截至截点的记录 1..N0` / `恢复记录内容与写入回执一致`
- `[PASS] 封存 #2 经重试后成功` / `[PASS] 事件流出现碰撞重试记录 -- attempt=3`
- `[PASS] 封存 #3 重试耗尽后失败` / `[PASS] 失败事件明确保留原恢复点`
- `[PASS] 失败后 current 仍指向 #2` / `[PASS] 原恢复点 #2 仍可启动独立 Redis`
- `[PASS] 原恢复点 #2 读回恰好 1..N1 -- count=10 n1=10`

### 真实封存时间线（来自 `backups/*/backup.json`，核对记录见 `docs/evidence/artifact-inspection.txt`）

封存 #1 `20261206-125558-242ddd`（截点 5，真实并发写入场景，事件跨度 2.61s）：

```
12:55:58.554 sample   取样完成：N=5
12:55:58.554 capture  第 1/3 次复制线上 AOF（含 1.5s 自测延迟）
12:56:00.056 capture  复制并自检通过：manifest + 2 个数据文件
12:56:00.311 stage    独立 Redis 127.0.0.1:35359 加载原始捕获：9 条，最大序号 9   ← 含并发 6..9
12:56:00.312 align    剔除截点 N=5 之后的 4 条越界记录 [6, 7, 8, 9]，计数器回退为 5
12:56:00.877 rewrite 隔离实例 BGREWRITEAOF 完成 status=ok
12:56:01.161 verify   全新独立 Redis 端口 39809 读回恰好 5 条，与回执台账逐字节一致
```

封存 #2 `20261206-125603-52a59b`（碰撞重试演练，3 次尝试，事件跨度 6.51s）：
第 1、2 次捕获分别注入 `CollisionError` 并按 0.3s/0.6s 退避重试，第 3 次成功；
成品在端口 53029 校验恰好 10 条；随后原子切换为 `current -> 20261206-125603-52a59b`
（`docs/evidence/sample-current-backup-manifest.json` 为该点完整 `backup.json`，
其中 `appendonly.aof.3.base.rdb` 1358 字节 sha256 与清单记录一致，`appendonly.aof.3.incr.aof` 0 字节）。

封存 #3 `20261206-125611-4d68c7`（终败演练，5.40s）：3 次尝试均注入碰撞失败，
生成 `status=failed` 的 `backup.json` 与 `logs/seal.log`，**无 `aof/` 成品、未触碰 current**。

### 自测中发现并修复的问题

1. **故障注入接口自死锁**：`FaultController` 初版用不可重入 `threading.Lock`，
   `reset()/set_capture_fail_times()` 持锁后调用同样取锁的 `state()` 导致 POST
   `/api/admin/fault` 永久挂起（首轮自测 `selftest-run-1.log` 留下超时 traceback）。
   改为 `RLock` 后该接口 2ms 返回，后续全部演练通过。
2. **`current` 符号链接被误列为恢复点**：`list_recovery_points()` 用 `is_dir()`
   跟随符号链接，使 `current`（名字 7 字符通过 ID 正则）产生重复条目；改为跳过 `is_symlink()`。
3. **清单文件名未进 API 文件列表**：`files` 只含数据文件，页面看不到 manifest；
   已在元数据/API/事件中把 `appendonly.aof.manifest` 置于文件列表首位。
4. **终态与最后事件的竞态**：初版先置 `status=failed/succeeded` 再追加收尾事件，
   轮询方可能提前结束；改为先补齐全部事件再置终态（失败清单落盘也移到“保留旧点”事件之后）。
5. **前端按钮忙态文案覆盖**：`setBusy` 在 1.5s 轮询重复调用时把原始文案覆盖成“重写中…”，
   已改为仅在首次记录 `dataset.origin`。

## 四、复现方式

```bash
# 有 Docker 的环境（交付目标路径）
cd /workspace
docker compose up -d --build
# 浏览器打开 http://localhost:8000，按页面 ①→②→③→④ 操作；
# 或直接跑 API 自测（容器起来后在宿主执行）：
python3 scripts/selftest.py
```

无 Docker 时按 README“本地原生 Redis 自测”一节用 Redis 7 二进制 + 虚拟env 复现
（本轮即如此完成，证据在 `docs/evidence/`）。

## 五、待补项 / 已知限制

1. **未在本沙箱实际构建/启动 Compose**（环境无 Docker 守护进程）。Compose 语法与镜像依赖
   已做等价验证；首次在有 Docker 的环境执行 `docker compose up -d --build` 时建议观察一次
   镜像构建（apt 安装 `python3-flask/python3-redis/gunicorn`）与三个端口发布。
2. **未做真实浏览器自动化**（环境无 Chromium/Playwright）；页面经静态资源、DOM id 一致性
   与 35 项 API 级 E2E 覆盖，API 即页面所调用的同一套接口。
3. 封存任务表保存在 gunicorn 单 worker 进程内存（每任务另有 `backups/<id>/backup.json`
   与 `logs/seal.log` 落盘）；Web 进程重启后“进行中”的任务不会自动续跑，已完成恢复点不受影响，
   `GET /api/seals/<id>` 对内存缺失任务会回退读 `backup.json`。多副本/高可用需换外部任务队列。
4. 恢复点目前保存在本地绑定卷 `./backups`，未做异地/对象存储、加密与轮转清理
   （所有 verified 点均保留，可后续加保留策略与上传）。
5. 受管恢复实例同一时间只运行一个、固定端口 6390，切换恢复点需先停止；一次性校验实例使用
   随机回环端口且用完即销毁。
6. 工具定位为内网值班台，API 暂无认证/鉴权；镜像默认开启故障注入接口
   （`ENABLE_FAULT_INJECT=1`）。对外部署应设置 `ENABLE_FAULT_INJECT=0` 并在反向代理加鉴权/TLS。
7. 写入用 `appendfsync everysec`，AOF 尾部可能有秒级延迟；截点以 Redis 原子序号为准，
   且恢复点经过独立实例前缀精确校验，不受尾部撕裂影响（加载开启 `aof-load-truncated yes`，
   捕获完整性不足会触发重试）。
8. 代码改动目前均在工作区未提交 git（按约定仅在用户要求时提交）；需要的话可再整理提交。
