"""命令侧业务：新增 / 修改 / 软删除 / 恢复员工。

架构约束（务必遵守）：
1. 所有写操作只在 MySQL 事务内完成，事务内同时写入 outbox_events；
2. 严禁在本模块直接写 MongoDB —— 派生库投影由 outbox_worker 异步完成；
3. 工号 emp_no 由 MySQL AUTO_INCREMENT 在事务内生成，是唯一来源；
4. 修改类操作基于 version 乐观锁，防止并发覆盖。
"""

import json
import logging
from datetime import date, datetime

import pymysql

import db
from config import Config

logger = logging.getLogger(__name__)


class ServiceError(Exception):
    """业务异常基类。"""


class ValidationError(ServiceError):
    """字段校验失败。"""


class NotFoundError(ServiceError):
    """目标员工不存在。"""


class VersionConflictError(ServiceError):
    """乐观锁版本冲突（说明有并发修改）。"""


# 新增允许的字段白名单
CREATE_FIELDS = {
    "name",
    "dept_id",
    "salary",
    "hire_date",
    "skills",
    "projects",
    "certificates",
}
# 修改允许的字段白名单（不含 status，status 由软删除/恢复接口专用）
UPDATE_FIELDS = set(CREATE_FIELDS)

# 弹性档案字段
PROFILE_FIELDS = ("skills", "projects", "certificates")
# 单个弹性字段最多元素数与单元素最大长度
PROFILE_MAX_ITEMS = 50
PROFILE_ITEM_MAX_LEN = 64


# ---------------------------------------------------------------------------
# 校验与规范化
# ---------------------------------------------------------------------------
def _check_whitelist(data, allowed):
    """字段白名单校验：出现白名单外的字段直接拒绝。"""
    unknown = [k for k in data.keys() if k not in allowed]
    if unknown:
        raise ValidationError("存在不允许提交的字段: %s" % ", ".join(sorted(unknown)))


def _clean_name(value):
    """姓名校验：必填、去除首尾空格、长度 1~64。"""
    name = str(value or "").strip()
    if not name:
        raise ValidationError("姓名不能为空")
    if len(name) > 64:
        raise ValidationError("姓名长度不能超过 64 个字符")
    return name


def _clean_dept_id(value):
    """部门校验：必须是正整数且存在。"""
    try:
        dept_id = int(value)
    except (TypeError, ValueError):
        raise ValidationError("部门必须为整数")
    if dept_id <= 0:
        raise ValidationError("部门必须为正整数")
    row = db.query_one("SELECT dept_id FROM departments WHERE dept_id = %s", (dept_id,))
    if not row:
        raise ValidationError("部门不存在: %s" % dept_id)
    return dept_id


def _clean_salary(value):
    """薪资校验：非负数值，最多两位小数。"""
    try:
        salary = float(value)
    except (TypeError, ValueError):
        raise ValidationError("薪资必须为数字")
    if salary < 0:
        raise ValidationError("薪资不能为负数")
    if salary > 99999999.99:
        raise ValidationError("薪资超出允许范围")
    return round(salary, 2)


def _clean_hire_date(value):
    """入职日期校验：支持 YYYY-MM-DD。"""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value or "").strip()
    if not text:
        raise ValidationError("入职日期不能为空")
    try:
        return datetime.strptime(text[:10], "%Y-%m-%d").date()
    except ValueError:
        raise ValidationError("入职日期格式应为 YYYY-MM-DD")


def _clean_profile_list(field, value):
    """弹性档案字段规范化：接受数组或逗号分隔文本，统一为字符串数组。"""
    if value is None or value == "":
        return []
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("["):
            try:
                value = json.loads(text)
            except ValueError:
                raise ValidationError("%s 不是合法 JSON 数组" % field)
        else:
            value = [item for item in text.replace("，", ",").split(",")]
    if not isinstance(value, (list, tuple)):
        raise ValidationError("%s 必须为数组" % field)

    result = []
    for item in value:
        text = str(item).strip()
        if not text:
            continue
        if len(text) > PROFILE_ITEM_MAX_LEN:
            raise ValidationError("%s 中单项长度不能超过 %d" % (field, PROFILE_ITEM_MAX_LEN))
        if text not in result:
            result.append(text)
    if len(result) > PROFILE_MAX_ITEMS:
        raise ValidationError("%s 最多 %d 项" % (field, PROFILE_MAX_ITEMS))
    return result


def normalize_create(data):
    """校验并规范化新增入参，返回可写字段字典。"""
    _check_whitelist(data, CREATE_FIELDS)
    result = {
        "name": _clean_name(data.get("name")),
        "dept_id": _clean_dept_id(data.get("dept_id")),
        "salary": _clean_salary(data.get("salary", 0)),
        "hire_date": _clean_hire_date(data.get("hire_date")),
    }
    for field in PROFILE_FIELDS:
        result[field] = _clean_profile_list(field, data.get(field))
    return result


def normalize_update(data):
    """校验并规范化修改入参，只保留本次真正提交的字段。"""
    _check_whitelist(data, UPDATE_FIELDS)
    result = {}
    if "name" in data:
        result["name"] = _clean_name(data.get("name"))
    if "dept_id" in data:
        result["dept_id"] = _clean_dept_id(data.get("dept_id"))
    if "salary" in data:
        result["salary"] = _clean_salary(data.get("salary"))
    if "hire_date" in data:
        result["hire_date"] = _clean_hire_date(data.get("hire_date"))
    for field in PROFILE_FIELDS:
        if field in data:
            result[field] = _clean_profile_list(field, data.get(field))
    if not result:
        raise ValidationError("没有需要更新的字段")
    return result


# ---------------------------------------------------------------------------
# 事务内工具
# ---------------------------------------------------------------------------
_SNAPSHOT_SQL = """
SELECT e.emp_no, e.name, e.dept_id, d.dept_name, e.salary,
       DATE_FORMAT(e.hire_date, '%%Y-%%m-%%d') AS hire_date,
       e.status, e.skills, e.projects, e.certificates, e.version
FROM employees e
JOIN departments d ON d.dept_id = e.dept_id
WHERE e.emp_no = %s
"""


def _load_snapshot(cur, emp_no):
    """事务内读取员工快照（含部门名称），用于构造事件载荷。"""
    cur.execute(_SNAPSHOT_SQL, (emp_no,))
    row = cur.fetchone()
    if not row:
        return None
    return _row_to_snapshot(row)


def _row_to_snapshot(row):
    """把 employees 行转换为事件载荷中的快照结构。"""
    def _as_list(value):
        if value is None:
            return []
        if isinstance(value, (list, tuple)):
            return list(value)
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, list) else []
        except (TypeError, ValueError):
            return []

    return {
        "emp_no": int(row["emp_no"]),
        "name": row["name"],
        "dept_id": int(row["dept_id"]),
        "dept_name": row["dept_name"],
        "salary": float(row["salary"]),
        "hire_date": row["hire_date"],
        "status": row["status"],
        "skills": _as_list(row.get("skills")),
        "projects": _as_list(row.get("projects")),
        "certificates": _as_list(row.get("certificates")),
        "version": int(row["version"]),
    }


def _insert_outbox(cur, emp_no, event_type, snapshot, before, operator):
    """在同一 MySQL 事务内写入一条 Outbox 事件。

    payload 保存变更后全量快照 + before/after，Worker 无需回查 MySQL 即可幂等投影。
    """
    after = {
        "emp_no": snapshot["emp_no"],
        "name": snapshot["name"],
        "dept_id": snapshot["dept_id"],
        "dept_name": snapshot["dept_name"],
        "salary": snapshot["salary"],
        "hire_date": snapshot["hire_date"],
        "status": snapshot["status"],
        "skills": snapshot["skills"],
        "projects": snapshot["projects"],
        "certificates": snapshot["certificates"],
    }
    payload = dict(snapshot)
    payload["operator"] = operator or "system"
    payload["before"] = before
    payload["after"] = after

    cur.execute(
        """
        INSERT INTO outbox_events (aggregate_id, event_type, payload, status)
        VALUES (%s, %s, %s, %s)
        """,
        (emp_no, event_type, json.dumps(payload, ensure_ascii=False), Config.OUTBOX_PENDING),
    )
    return cur.lastrowid


# ---------------------------------------------------------------------------
# F3 新增员工
# ---------------------------------------------------------------------------
def create_employee(data, operator="system"):
    """F3 新增员工。

    在同一 MySQL 事务内完成：
        1) 插入 employees（emp_no 由 AUTO_INCREMENT 生成）；
        2) 插入 outbox_events（EMP_CREATED 事件）。
    返回新工号与事件号。
    """
    fields = normalize_create(data)

    with db.transaction() as cur:
        cur.execute(
            """
            INSERT INTO employees
              (name, dept_id, salary, hire_date, status, skills, projects, certificates, version)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 1)
            """,
            (
                fields["name"],
                fields["dept_id"],
                fields["salary"],
                fields["hire_date"],
                Config.STATUS_ACTIVE,
                json.dumps(fields["skills"], ensure_ascii=False),
                json.dumps(fields["projects"], ensure_ascii=False),
                json.dumps(fields["certificates"], ensure_ascii=False),
            ),
        )
        emp_no = int(cur.lastrowid)  # 工号唯一来源：MySQL 事务内生成
        snapshot = _load_snapshot(cur, emp_no)
        event_id = _insert_outbox(cur, emp_no, Config.EVT_CREATED, snapshot, None, operator)

    logger.info("新增员工 emp_no=%s event_id=%s operator=%s", emp_no, event_id, operator)
    return {"emp_no": emp_no, "event_id": event_id, "version": snapshot["version"]}


# ---------------------------------------------------------------------------
# F4 修改员工（调薪 / 调岗 / 更新弹性档案）
# ---------------------------------------------------------------------------
def update_employee(emp_no, data, expected_version, operator="system"):
    """F4 修改员工。

    乐观锁：UPDATE ... WHERE emp_no = ? AND version = ?，
    受影响行数为 0 时说明版本不匹配或记录不存在，抛出版本冲突。

    薪资变更时在同一事务内写 salary_logs；最后写入 outbox_events。
    """
    emp_no = int(emp_no)
    try:
        expected_version = int(expected_version)
    except (TypeError, ValueError):
        raise ValidationError("version 必须为整数")

    fields = normalize_update(data)

    with db.transaction() as cur:
        before = _load_snapshot(cur, emp_no)
        if not before:
            raise NotFoundError("员工不存在: %s" % emp_no)

        sets = []
        params = []
        for key, value in fields.items():
            if key in PROFILE_FIELDS:
                sets.append("`%s` = %%s" % key)
                params.append(json.dumps(value, ensure_ascii=False))
            else:
                sets.append("`%s` = %%s" % key)
                params.append(value)
        # 每次更新版本号 +1，作为下一次乐观锁的依据
        sets.append("version = version + 1")
        params.extend([emp_no, expected_version])

        cur.execute(
            "UPDATE employees SET %s WHERE emp_no = %%s AND version = %%s" % ", ".join(sets),
            params,
        )
        if cur.rowcount == 0:
            # 版本不一致：说明其它请求已先行修改
            raise VersionConflictError(
                "员工 %s 已被他人修改（期望版本 %s），请刷新后重试" % (emp_no, expected_version)
            )

        after = _load_snapshot(cur, emp_no)

        # 薪资变更 → 同步写薪资流水（同一事务）
        if "salary" in fields and abs(after["salary"] - before["salary"]) > 0.001:
            cur.execute(
                """
                INSERT INTO salary_logs (emp_no, old_salary, new_salary, operator)
                VALUES (%s, %s, %s, %s)
                """,
                (emp_no, before["salary"], after["salary"], operator or "system"),
            )

        event_id = _insert_outbox(cur, emp_no, Config.EVT_UPDATED, after, before, operator)

    logger.info(
        "修改员工 emp_no=%s version %s→%s event_id=%s operator=%s",
        emp_no,
        expected_version,
        after["version"],
        event_id,
        operator,
    )
    return {"emp_no": emp_no, "event_id": event_id, "version": after["version"]}


# ---------------------------------------------------------------------------
# F5 软删除与恢复
# ---------------------------------------------------------------------------
def _change_status(emp_no, expected_version, target_status, event_type, operator):
    """统一的在职/离职状态切换（软删除与恢复共用）。"""
    emp_no = int(emp_no)
    try:
        expected_version = int(expected_version)
    except (TypeError, ValueError):
        raise ValidationError("version 必须为整数")

    with db.transaction() as cur:
        before = _load_snapshot(cur, emp_no)
        if not before:
            raise NotFoundError("员工不存在: %s" % emp_no)
        if before["status"] == target_status:
            raise ValidationError("员工当前已处于「%s」状态" % target_status)

        cur.execute(
            """
            UPDATE employees
               SET status = %s, version = version + 1
             WHERE emp_no = %s AND version = %s
            """,
            (target_status, emp_no, expected_version),
        )
        if cur.rowcount == 0:
            raise VersionConflictError(
                "员工 %s 已被他人修改（期望版本 %s），请刷新后重试" % (emp_no, expected_version)
            )

        after = _load_snapshot(cur, emp_no)
        event_id = _insert_outbox(cur, emp_no, event_type, after, before, operator)

    logger.info(
        "状态变更 emp_no=%s status %s→%s event_id=%s operator=%s",
        emp_no,
        before["status"],
        target_status,
        event_id,
        operator,
    )
    return {"emp_no": emp_no, "event_id": event_id, "version": after["version"]}


def soft_delete_employee(emp_no, expected_version, operator="system"):
    """F5 软删除：标记为离职，列表不再展示但数据保留，可一键恢复。"""
    return _change_status(
        emp_no, expected_version, Config.STATUS_LEFT, Config.EVT_SOFT_DELETED, operator
    )


def restore_employee(emp_no, expected_version, operator="system"):
    """F5 恢复：把离职员工重新标记为在职。"""
    return _change_status(
        emp_no, expected_version, Config.STATUS_ACTIVE, Config.EVT_RESTORED, operator
    )


# ---------------------------------------------------------------------------
# 命令侧辅助读取（表单下拉、回填、离职列表）
# ---------------------------------------------------------------------------
def list_departments():
    """读取部门列表（权威库），用于表单下拉。"""
    return db.query_all("SELECT dept_id, dept_name, manager FROM departments ORDER BY dept_id")


def get_employee(emp_no):
    """读取权威库中的员工主档（用于编辑页回填与乐观锁版本号）。"""
    row = db.query_one(
        """
        SELECT e.emp_no, e.name, e.dept_id, d.dept_name, e.salary,
               DATE_FORMAT(e.hire_date, '%%Y-%%m-%%d') AS hire_date,
               e.status, e.skills, e.projects, e.certificates, e.version,
               e.updated_at
        FROM employees e
        JOIN departments d ON d.dept_id = e.dept_id
        WHERE e.emp_no = %s
        """,
        (int(emp_no),),
    )
    if not row:
        return None
    snapshot = _row_to_snapshot(row)
    snapshot["updated_at"] = row["updated_at"]
    return snapshot


def list_left_employees():
    """读取已离职员工（权威库），用于“恢复”入口。"""
    rows = db.query_all(
        """
        SELECT e.emp_no, e.name, d.dept_name, e.version,
               DATE_FORMAT(e.updated_at, '%%Y-%%m-%%d %%H:%%i') AS updated_at
        FROM employees e
        JOIN departments d ON d.dept_id = e.dept_id
        WHERE e.status = %s
        ORDER BY e.emp_no
        """,
        (Config.STATUS_LEFT,),
    )
    return list(rows)


def list_salary_logs(emp_no, limit=20):
    """读取某员工的薪资流水（权威库审计数据）。"""
    rows = db.query_all(
        """
        SELECT log_id, emp_no, old_salary, new_salary, operator,
               DATE_FORMAT(changed_at, '%%Y-%%m-%%d %%H:%%i:%%s') AS changed_at
        FROM salary_logs
        WHERE emp_no = %s
        ORDER BY changed_at DESC, log_id DESC
        LIMIT %s
        """,
        (int(emp_no), int(limit)),
    )
    return list(rows)


def outbox_stats():
    """读取 Outbox 状态分布，用于运维观察同步进度。"""
    rows = db.query_all(
        "SELECT status, COUNT(*) AS cnt FROM outbox_events GROUP BY status"
    )
    stats = {Config.OUTBOX_PENDING: 0, Config.OUTBOX_DONE: 0, Config.OUTBOX_FAILED: 0}
    for row in rows:
        stats[row["status"]] = int(row["cnt"])
    stats["total"] = sum(
        stats[k] for k in (Config.OUTBOX_PENDING, Config.OUTBOX_DONE, Config.OUTBOX_FAILED)
    )
    return stats


def is_duplicate_error(exc):
    """判断异常是否为唯一键冲突（用于并发压测统计）。"""
    return isinstance(exc, pymysql.err.IntegrityError)
