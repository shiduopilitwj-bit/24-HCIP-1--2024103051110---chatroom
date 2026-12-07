"""Flask 启动入口与视图层（端口 5002）。

架构红线自查：
1. 本文件与 templates/ 中不出现任何 pymysql / pymongo 客户端调用；
2. 所有数据读写均经由 services/ 层完成；
3. 写操作只落 MySQL（命令侧），MongoDB 派生库由独立 Worker 异步投影，
   请求内不做任何跨库双写。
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
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    url_for,
)

from config import Config  # noqa: E402
from services import employee_service, query_service  # noqa: E402
from services.outbox_worker import start_worker  # noqa: E402

logger = logging.getLogger(__name__)


def create_app():
    """创建 Flask 应用并注册路由。"""
    app = Flask(__name__, template_folder="templates")
    app.config["SECRET_KEY"] = Config.SECRET_KEY
    app.json.ensure_ascii = False  # 中文直接输出，便于调试

    # 默认推荐独立进程 Worker；WORKER_EMBEDDED=1 时才在 Web 进程内拉起线程
    if Config.WORKER_EMBEDDED:
        start_worker()
    else:
        logger.warning(
            "未启用内嵌 Worker（WORKER_EMBEDDED=0），"
            "请另行执行：python src/services/outbox_worker.py"
        )

    # ------------------------------------------------------------------
    # F1 员工列表（只读 MongoDB）
    # ------------------------------------------------------------------
    @app.route("/")
    def index():
        return redirect(url_for("employee_list"))

    @app.route("/employees")
    def employee_list():
        """F1：按部门、入职时间区间筛选，按工号排序，分页展示。"""
        result = query_service.list_employees(
            dept_name=request.args.get("dept_name") or None,
            hire_from=request.args.get("hire_from") or None,
            hire_to=request.args.get("hire_to") or None,
            keyword=request.args.get("keyword") or None,
            status=request.args.get("status") or Config.STATUS_ACTIVE,
            page=request.args.get("page", 1),
            page_size=request.args.get("page_size"),
        )
        return render_template(
            "list.html",
            result=result,
            dept_names=query_service.list_dept_names(),
        )

    # ------------------------------------------------------------------
    # F2 员工详情（只读 MongoDB）
    # ------------------------------------------------------------------
    @app.route("/employees/<int:emp_no>")
    def employee_detail(emp_no):
        """F2：展示主档与技能 / 项目 / 证书等弹性字段。"""
        detail = query_service.get_employee_detail(emp_no)
        if not detail:
            return (
                render_template(
                    "error.html",
                    message="派生库中暂无工号 %s 的档案（可能尚未同步完成）。" % emp_no,
                ),
                404,
            )
        op_logs = query_service.get_recent_op_logs(emp_no, 10)
        return render_template("detail.html", emp=detail, op_logs=op_logs)

    # ------------------------------------------------------------------
    # F3 新增员工（写 MySQL + Outbox）
    # ------------------------------------------------------------------
    @app.route("/employees/new", methods=["GET", "POST"])
    def employee_create():
        """F3：表单页与提交接口。"""
        if request.method == "GET":
            return render_template(
                "form.html",
                mode="create",
                emp=None,
                departments=employee_service.list_departments(),
                form={},
            )

        data = _form_to_dict(request.form)
        try:
            result = employee_service.create_employee(data, operator=_operator())
        except employee_service.ValidationError as exc:
            return _form_error("create", None, str(exc), data), 400
        except Exception as exc:
            logger.exception("新增员工失败")
            return _form_error("create", None, "新增失败：%s" % exc, data), 500

        flash("已新增员工，工号 %s（事件 %s 已写入 Outbox，稍后同步到读库）"
              % (result["emp_no"], result["event_id"]), "success")
        return redirect(url_for("employee_detail", emp_no=result["emp_no"]))

    # ------------------------------------------------------------------
    # F4 修改员工（乐观锁 + 薪资流水 + Outbox）
    # ------------------------------------------------------------------
    @app.route("/employees/<int:emp_no>/edit", methods=["GET", "POST"])
    def employee_edit(emp_no):
        """F4：编辑页（权威库回填）与提交接口。"""
        if request.method == "GET":
            emp = employee_service.get_employee(emp_no)
            if not emp:
                return render_template("error.html", message="员工不存在：%s" % emp_no), 404
            return render_template(
                "form.html",
                mode="edit",
                emp=emp,
                departments=employee_service.list_departments(),
                form=emp,
            )

        data = _form_to_dict(request.form)
        version = data.pop("version", None)
        try:
            result = employee_service.update_employee(
                emp_no, data, version, operator=_operator()
            )
        except employee_service.ValidationError as exc:
            return _form_error("edit", emp_no, str(exc), data), 400
        except employee_service.NotFoundError as exc:
            return render_template("error.html", message=str(exc)), 404
        except employee_service.VersionConflictError as exc:
            return _form_error("edit", emp_no, str(exc), data), 409
        except Exception as exc:
            logger.exception("修改员工失败")
            return _form_error("edit", emp_no, "修改失败：%s" % exc, data), 500

        flash("已保存修改（版本 %s，事件 %s 待同步）"
              % (result["version"], result["event_id"]), "success")
        return redirect(url_for("employee_detail", emp_no=emp_no))

    # ------------------------------------------------------------------
    # F5 软删除与恢复
    # ------------------------------------------------------------------
    @app.route("/employees/<int:emp_no>/delete", methods=["POST"])
    def employee_delete(emp_no):
        """F5：软删除（标记离职），列表不再展示但数据保留。"""
        version = request.form.get("version")
        try:
            result = employee_service.soft_delete_employee(emp_no, version, _operator())
            flash("已将工号 %s 标记为离职（事件 %s 待同步）"
                  % (emp_no, result["event_id"]), "success")
            return redirect(url_for("employee_list"))
        except employee_service.ServiceError as exc:
            flash(str(exc), "error")
            return redirect(url_for("employee_detail", emp_no=emp_no))

    @app.route("/employees/<int:emp_no>/restore", methods=["POST"])
    def employee_restore(emp_no):
        """F5：一键恢复为在职。"""
        version = request.form.get("version")
        try:
            result = employee_service.restore_employee(emp_no, version, _operator())
            flash("已恢复工号 %s 为在职（事件 %s 待同步）"
                  % (emp_no, result["event_id"]), "success")
        except employee_service.ServiceError as exc:
            flash(str(exc), "error")
        return redirect(url_for("left_list"))

    @app.route("/left")
    def left_list():
        """离职员工列表（读权威库），提供一键恢复入口。"""
        return render_template("left.html", employees=employee_service.list_left_employees())

    # ------------------------------------------------------------------
    # F6 部门统计报表（只读 dept_stats）
    # ------------------------------------------------------------------
    @app.route("/stats")
    def dept_stats():
        """F6：直读 dept_stats 集合，按在职人数降序输出。"""
        rows = query_service.get_dept_stats()
        return render_template("stats.html", rows=rows)

    # ------------------------------------------------------------------
    # 运维观察
    # ------------------------------------------------------------------
    @app.route("/health")
    def health():
        """健康与同步进度观察（Outbox 状态分布）。"""
        return jsonify({"ok": True, "outbox": employee_service.outbox_stats()})

    @app.errorhandler(500)
    def internal_error(_exc):
        """统一异常兜底：避免把堆栈暴露给用户。"""
        return (
            render_template(
                "error.html",
                message="服务暂时不可用，请稍后重试；若持续出现请检查 MySQL / MongoDB 状态。",
            ),
            500,
        )

    return app


def _operator():
    """获取操作人（表单可填，缺省为 web-admin）。"""
    return (request.form.get("operator") or "web-admin").strip() or "web-admin"


def _form_to_dict(form):
    """把表单转换为业务入参（仅做类型规整，校验在 service 层）。

    operator 由 _operator() 单独读取，version 由编辑接口单独取出，
    二者都不参与字段白名单校验。
    """
    data = {}
    for key in form.keys():
        if key in ("csrf_token", "operator"):
            continue
        data[key] = form.get(key)
    # 多值字段（技能等）支持同名多输入
    for key in ("skills", "projects", "certificates"):
        values = [v for v in form.getlist(key) if str(v).strip()]
        if len(values) > 1:
            data[key] = values
    return data


def _form_error(mode, emp_no, message, form):
    """表单校验失败时回显页面；编辑模式下回填权威库最新数据。"""
    emp = employee_service.get_employee(emp_no) if mode == "edit" else None
    if mode == "edit" and not emp:
        return render_template("error.html", message="员工不存在：%s" % emp_no), 404
    return render_template(
        "form.html",
        mode=mode,
        emp=emp,
        departments=employee_service.list_departments(),
        form=form,
        error=message,
    )


app = create_app()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    logger.info("员工信息管理系统启动：http://127.0.0.1:%d", Config.PORT)
    # threaded=True 支撑并发压测；关闭 reloader 避免后台线程被重复启动
    app.run(
        host="0.0.0.0",
        port=Config.PORT,
        threaded=True,
        use_reloader=False,
        debug=Config.DEBUG,
    )
