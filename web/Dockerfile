# 备份台 Web 镜像。
# 关键：基于官方 redis:7 镜像，使容器内用于“独立校验/恢复”的 redis-server
# 与 Compose 中线上 redis 服务为同一版本，MP-AOF 清单与 RDB 基础文件格式完全兼容。
FROM redis:7

# Flask / redis-py / gunicorn 直接使用 Debian 官方包，构建时只依赖 apt 源，
# 代码同时兼容 Flask 2.2（bookworm 自带）与本地 venv 的 Flask 3。
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        python3 \
        python3-flask \
        python3-redis \
        gunicorn \
        ca-certificates \
        tzdata \
        curl \
    && ln -snf /usr/share/zoneinfo/Asia/Shanghai /etc/localtime \
    && echo "Asia/Shanghai" > /etc/timezone \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt /app/requirements.txt
COPY . /app

ENV TZ=Asia/Shanghai \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

EXPOSE 8000 6390

# 单 worker + 多线程：封存任务是进程内后台线程与内存任务表，
# 单 worker 避免重复调度；gthread 保证封存期间写入请求照常并发处理。
CMD ["gunicorn", "-w", "1", "-k", "gthread", "--threads", "16", \
     "--chdir", "/app", \
     "-b", "0.0.0.0:8000", "--timeout", "240", "--graceful-timeout", "30", \
     "server:app"]
