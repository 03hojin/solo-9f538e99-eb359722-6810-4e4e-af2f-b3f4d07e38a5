"""Gunicorn / 直接运行入口：gunicorn ... server:app 或 python server.py"""
import os

from backupconsole.app import create_app

app = create_app()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8000"))
    # 本地自测可用 Flask 内置服务器（threaded）；容器内使用 gunicorn。
    app.run(host="0.0.0.0", port=port, threaded=True)
