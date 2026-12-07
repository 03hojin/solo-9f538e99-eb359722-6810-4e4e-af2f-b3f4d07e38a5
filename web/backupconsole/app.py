"""Flask 应用工厂。"""
import atexit
from pathlib import Path

from flask import Flask, jsonify
from werkzeug.exceptions import HTTPException

from . import config
from .recovery import recovery_manager
from .routes import bp


def create_app() -> Flask:
    web_root = Path(__file__).resolve().parent.parent
    app = Flask(
        __name__,
        template_folder=str(web_root / "templates"),
        static_folder=str(web_root / "static"),
    )
    app.config["JSON_SORT_KEYS"] = False
    try:  # Flask 3 / 2.2 均支持 provider 配置，保证中文不转义
        app.json.ensure_ascii = False
    except AttributeError:
        app.config["JSON_AS_ASCII"] = False

    app.register_blueprint(bp)

    @app.errorhandler(Exception)
    def handle_unexpected(exc):  # pragma: no cover - 兜底
        if isinstance(exc, HTTPException):
            return jsonify({"error": exc.description}), exc.code
        return jsonify({"error": f"{type(exc).__name__}: {exc}"}), 500

    atexit.register(recovery_manager.stop)
    return app
