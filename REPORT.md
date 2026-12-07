# 验收报告：Redis 7 AOF 后台重写备份恢复台

日期：2026-12-06　项目目录：`/workspace`　入口：`docker compose up -d --build` → <http://localhost:8000>

## 一、需求与实现对照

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
