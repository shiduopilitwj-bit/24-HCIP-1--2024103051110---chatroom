"""查询侧业务：全部只读 MongoDB 派生库。

F1 员工列表、F2 员工详情、F6 部门统计报表均直读 MongoDB，
页面只读不写：任何写入都必须回到 MySQL 命令侧，再由 Worker 异步投影。
"""

import logging
import math

import db
from config import Config

logger = logging.getLogger(__name__)

EMP_WIDE = "emp_wide"
DEPT_STATS = "dept_stats"
OP_LOGS = "op_logs"


def _clean_int(value, default):
    """把字符串安全转换为整数。"""
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _clean_date(value):
    """把入参规整为 YYYY-MM-DD，非法值返回 None。"""
    text = str(value or "").strip()
    if len(text) < 10:
        return None
    return text[:10]


# ---------------------------------------------------------------------------
# F1 员工列表
# ---------------------------------------------------------------------------
def list_employees(dept_name=None, hire_from=None, hire_to=None, keyword=None,
                   status=Config.STATUS_ACTIVE, page=1, page_size=None):
    """F1 员工列表（只读 emp_wide）。

    支持按部门、入职时间区间、姓名关键字筛选，按工号升序排序，分页展示。
    默认只展示在职员工（软删除员工不展示）。
    """
    page = max(1, _clean_int(page, 1))
    page_size = max(1, min(200, _clean_int(page_size, Config.PAGE_SIZE)))

    query = {}
    if dept_name:
        query["dept_name"] = dept_name
    if status and status != "全部":
        query["status"] = status

    hire_from = _clean_date(hire_from)
    hire_to = _clean_date(hire_to)
    if hire_from or hire_to:
        rng = {}
        if hire_from:
            rng["$gte"] = hire_from
        if hire_to:
            rng["$lte"] = hire_to
        query["hire_date"] = rng

    if keyword:
        query["name"] = {"$regex": str(keyword).strip(), "$options": "i"}

    coll = db.get_collection(EMP_WIDE)
    total = coll.count_documents(query)
    total_pages = max(1, int(math.ceil(total / float(page_size))))
    if page > total_pages:
        page = total_pages
    skip = (page - 1) * page_size

    items = list(
        coll.find(query, {"_id": 0})
        .sort("emp_no", 1)   # 按工号排序
        .skip(skip)
        .limit(page_size)
    )

    return {
        "rows": items,  # 注意：不要用 items 作为键名，Jinja 中 dict.items 会被解析为方法
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
        "filters": {
            "dept_name": dept_name or "",
            "hire_from": hire_from or "",
            "hire_to": hire_to or "",
            "keyword": keyword or "",
            "status": status or Config.STATUS_ACTIVE,
        },
    }


def list_dept_names():
    """从派生库读取已出现的部门名称（用于列表筛选下拉）。"""
    try:
        names = db.get_collection(EMP_WIDE).distinct("dept_name")
    except Exception as exc:
        logger.warning("读取部门名称失败: %s", exc)
        return []
    return sorted([n for n in names if n])


# ---------------------------------------------------------------------------
# F2 员工详情
# ---------------------------------------------------------------------------
def get_employee_detail(emp_no):
    """F2 员工详情（只读 emp_wide）。

    返回主档与 skills / projects / certificates 弹性字段；
    缺失字段统一补为空数组，由模板做“优雅不显示”处理。
    """
    emp_no = _clean_int(emp_no, 0)
    if emp_no <= 0:
        return None
    doc = db.get_collection(EMP_WIDE).find_one({"emp_no": emp_no}, {"_id": 0})
    if not doc:
        return None

    doc["skills"] = doc.get("skills") or []
    doc["projects"] = doc.get("projects") or []
    doc["certificates"] = doc.get("certificates") or []
    doc["salary"] = float(doc.get("salary") or 0)
    return doc


def get_recent_op_logs(emp_no, limit=10):
    """读取某员工最近的操作日志（只读 op_logs）。"""
    emp_no = _clean_int(emp_no, 0)
    if emp_no <= 0:
        return []
    cursor = (
        db.get_collection(OP_LOGS)
        .find({"emp_no": emp_no}, {"_id": 0})
        .sort("created_at", -1)
        .limit(max(1, _clean_int(limit, 10)))
    )
    return list(cursor)


# ---------------------------------------------------------------------------
# F6 部门统计报表
# ---------------------------------------------------------------------------
def get_dept_stats():
    """F6 部门统计报表：直读 dept_stats 集合，按在职人数降序输出。"""
    cursor = (
        db.get_collection(DEPT_STATS)
        .find({}, {"_id": 0})
        .sort("emp_count", -1)
    )
    rows = []
    for doc in cursor:
        rows.append(
            {
                "dept_name": doc.get("dept_name", ""),
                "emp_count": int(doc.get("emp_count") or 0),
                "avg_salary": round(float(doc.get("avg_salary") or 0), 2),
                "max_salary": round(float(doc.get("max_salary") or 0), 2),
                "min_salary": round(float(doc.get("min_salary") or 0), 2),
                "updated_at": doc.get("updated_at"),
            }
        )
    return rows
