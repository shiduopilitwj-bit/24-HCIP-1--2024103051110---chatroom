"""Flask 启动入口与视图层（端口 5001）。

架构红线自查：
1. 本文件与 templates/ 中不出现任何 pymysql / redis / pymongo 客户端调用；
2. 所有数据读写均经由 services/ 层完成；
3. 双库协作只采用“Redis 实时写入 + 后台异步归档”，请求内不跨库直接双写。
"""

import logging
import os
import sys

# 保证以 `python src/app.py` 方式启动时能正确导入同目录模块
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from flask import (  # noqa: E402
    Flask,
    g,
    jsonify,
    redirect,
    render_template,
    request,
    url_for,
)

from config import Config  # noqa: E402
from services import (  # noqa: E402
    auth_service,
    health_service,
    message_service,
    online_service,
    poll_service,
)
from services.archive_worker import start_worker  # noqa: E402

logger = logging.getLogger(__name__)

# 无需登录即可访问的端点
PUBLIC_ENDPOINTS = {"index", "login", "logout", "static"}


def create_app():
    """创建 Flask 应用并注册路由。"""
    app = Flask(__name__, template_folder="templates")
    app.config["SECRET_KEY"] = Config.SECRET_KEY
    app.json.ensure_ascii = False  # 中文直接输出，便于调试

    # 启动后台线程：异步归档 Worker + 在线状态兜底清理
    start_worker()
    online_service.start_cleanup_thread()

    @app.before_request
    def load_identity():
        """统一会话校验：受保护页面/接口必须有有效 Token。"""
        g.nickname = None
        if request.endpoint in PUBLIC_ENDPOINTS or request.endpoint is None:
            return None

        nickname = auth_service.resolve_session(
            request.cookies.get(Config.TOKEN_COOKIE_NAME)
        )
        if not nickname:
            if request.path.startswith("/api/"):
                return (
                    jsonify({"ok": False, "error": "登录状态已过期，请重新登录", "relogin": True}),
                    401,
                )
            return redirect(url_for("login", expired=1))
        g.nickname = nickname
        return None

    @app.route("/")
    def index():
        """首页：已登录进聊天室，否则去登录页。"""
        nickname = auth_service.resolve_session(
            request.cookies.get(Config.TOKEN_COOKIE_NAME), touch=False
        )
        if nickname:
            return redirect(url_for("chat"))
        return redirect(url_for("login"))

    @app.route("/login", methods=["GET", "POST"])
    def login():
        """登录页 / 登录接口（表单与 JSON 两种提交方式）。"""
        if request.method == "GET":
            if auth_service.resolve_session(
                request.cookies.get(Config.TOKEN_COOKIE_NAME), touch=False
            ):
                return redirect(url_for("chat"))
            return render_template(
                "login.html",
                error=None,
                expired=request.args.get("expired") == "1",
            )

        data = request.get_json(silent=True) if request.is_json else request.form
        result = auth_service.login((data or {}).get("nickname", ""), _client_ip())

        if not result.get("ok"):
            if request.is_json:
                return jsonify(result), 400
            return (
                render_template("login.html", error=result.get("error"), expired=False),
                400,
            )

        if request.is_json:
            resp = jsonify(
                {
                    "ok": True,
                    "nickname": result["nickname"],
                    "token_ttl": Config.TOKEN_TTL,
                }
            )
        else:
            resp = redirect(url_for("chat"))

        resp.set_cookie(
            Config.TOKEN_COOKIE_NAME,
            result["token"],
            httponly=True,
            samesite="Lax",
        )
        return resp

    @app.route("/logout", methods=["POST"])
    def logout():
        """退出登录：删除 Token、清理在线状态、记录审计日志。"""
        auth_service.logout(
            request.cookies.get(Config.TOKEN_COOKIE_NAME), _client_ip()
        )
        resp = redirect(url_for("login"))
        resp.delete_cookie(Config.TOKEN_COOKIE_NAME)
        return resp

    @app.route("/chat")
    def chat():
        """聊天室页面：服务端渲染首屏（最近 20 条 + 在线列表）。"""
        messages = message_service.get_recent_messages()
        online = online_service.get_online_snapshot()
        return render_template(
            "chat.html",
            nickname=g.nickname,
            messages=messages,
            online=online,
            persistent_ok=health_service.persistent_available(),
            ai_bot=Config.AI_BOT_NAME,
        )

    @app.route("/api/poll")
    def api_poll():
        """聚合轮询接口：一次返回最近消息、在线用户、架构监控与持久层状态。

        前端每 3 秒只调用这一个接口，替代原先的 /api/messages + /api/online + /api/metrics
        三个请求（每轮少 2 次 HTTP 与 8 次鉴权相关的 Redis 命令）。
        """
        return jsonify(poll_service.snapshot())

    @app.route("/api/messages")
    def api_messages():
        """轮询接口（兼容保留）：返回最近 20 条消息与持久层健康状态。"""
        return jsonify(
            {
                "ok": True,
                "messages": message_service.get_recent_messages(),
                "persistent_ok": health_service.persistent_available(),
            }
        )

    @app.route("/api/send", methods=["POST"])
    def api_send():
        """发送消息接口：内容校验 + 120 秒防重复 + Redis 热窗口写入。"""
        data = request.get_json(silent=True) or {}
        result = message_service.send_message(g.nickname, data.get("content", ""))
        return jsonify(result), (200 if result.get("ok") else 400)

    @app.route("/api/history")
    def api_history():
        """历史翻页接口：直接查询 MySQL，按主键 id 游标分页，每页 20 条。"""
        result = message_service.get_history(request.args.get("before_id"))
        return jsonify(result), (200 if result.get("ok") else 503)

    @app.route("/api/online")
    def api_online():
        """在线用户接口（兼容保留）：返回在线昵称列表与人数。"""
        snapshot = online_service.get_online_snapshot()
        return jsonify({"ok": True, "users": snapshot["users"], "count": snapshot["count"]})

    @app.route("/api/metrics")
    def api_metrics():
        """架构监控接口（兼容保留）：热窗口长度、待归档队列长度、MySQL 已归档总数、持久层状态。"""
        return jsonify(health_service.metrics())

    @app.errorhandler(500)
    def internal_error(_exc):
        """统一异常兜底：避免把堆栈暴露给用户。"""
        return (
            render_template(
                "error.html",
                message="服务暂时不可用，请稍后重试；若持续出现请检查 Redis / MySQL 状态。",
            ),
            500,
        )

    return app


def _client_ip():
    """获取客户端 IP（兼容反向代理场景）。"""
    forwarded = request.headers.get("X-Forwarded-For", "")
    if forwarded:
        return forwarded.split(",")[0].strip()[:45]
    return (request.remote_addr or "")[:45]


app = create_app()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    logger.info("聊天室启动：http://127.0.0.1:%d", Config.PORT)
    # threaded=True 支撑并发压测；关闭 reloader 避免后台线程被重复启动
    app.run(
        host="0.0.0.0",
        port=Config.PORT,
        threaded=True,
        use_reloader=False,
        debug=Config.DEBUG,
    )
