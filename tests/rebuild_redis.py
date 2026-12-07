"""Redis 故障恢复 / 双库重建与对账脚本。

用途：
    模拟 Redis 数据丢失（一键清空），然后从 MySQL 权威持久层全量重建
    chat:nicknames 与最近 200 条 chat:hot_msgs，最后执行双库比对并输出差异报告，
    正常情况下差异应为 0。

    归档安全队列（chat:archive_queue / chat:archive_processing）中的待归档任务
    会在清空前导出、清空后原样恢复，避免模拟故障时把尚未落库的消息一起丢掉。

用法：
    python tests/rebuild_redis.py          # 交互确认后执行
    python tests/rebuild_redis.py --yes    # 跳过确认（用于自动化验收）

注意：
    - 只清空 REDIS_DB 指定的库，请确认该库仅供本项目使用；
    - 重建后在线状态会被清空（模拟故障后的真实状态），用户需重新登录。
"""

import argparse
import json
import os
import sys
from datetime import datetime

import pymysql
import redis
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(os.path.join(BASE_DIR, ".env"))

HOT_KEY = "chat:hot_msgs"
NICKNAMES_KEY = "chat:nicknames"
ONLINE_KEY = "chat:online"
QUEUE_KEY = "chat:archive_queue"
PROCESSING_KEY = "chat:archive_processing"
HOT_MAX = 200


def _env_int(name, default):
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def mysql_connect():
    """连接 MySQL（DictCursor，便于按字段取值）。"""
    return pymysql.connect(
        host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        port=_env_int("MYSQL_PORT", 3306),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", ""),
        database=os.getenv("MYSQL_DB", "chat_room"),
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
        connect_timeout=5,
    )


def redis_connect():
    """连接 Redis（decode_responses=True）。"""
    return redis.Redis(
        host=os.getenv("REDIS_HOST", "127.0.0.1"),
        port=_env_int("REDIS_PORT", 6379),
        db=_env_int("REDIS_DB", 0),
        password=os.getenv("REDIS_PASSWORD") or None,
        decode_responses=True,
        socket_timeout=5,
    )


def _fmt_time(value):
    """统一时间格式为毫秒精度字符串，与业务层写入格式一致。"""
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    return str(value)


def fetch_account_nicknames(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT nickname FROM accounts ORDER BY id ASC")
        return [row["nickname"] for row in cur.fetchall()]


def fetch_latest_messages(conn):
    """取最新 200 条消息（新 -> 旧），按主键 id 倒序（与 id 游标分页一致）。"""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id, msg_uuid, nickname, content, created_at FROM messages "
            "ORDER BY id DESC LIMIT %s",
            (HOT_MAX,),
        )
        return cur.fetchall()


def dump_pending_tasks(rds):
    """导出归档安全队列中的待归档任务（含处理中），用于清空后原样恢复。"""
    return rds.lrange(QUEUE_KEY, 0, -1) + rds.lrange(PROCESSING_KEY, 0, -1)


def rebuild(rds, nicknames, rows, pending_tasks=None):
    """清空后重建昵称集合与热消息窗口，并恢复待归档任务。"""
    rds.flushdb()

    if nicknames:
        rds.sadd(NICKNAMES_KEY, *nicknames)

    if rows:
        pipe = rds.pipeline()
        # 由旧到新 LPUSH，使最新消息位于表头
        for row in reversed(rows):
            payload = {
                "id": row["id"],
                "msg_uuid": row["msg_uuid"],
                "nickname": row["nickname"],
                "content": row["content"],
                "created_at": _fmt_time(row["created_at"]),
            }
            pipe.lpush(HOT_KEY, json.dumps(payload, ensure_ascii=False))
        pipe.execute()

    if pending_tasks:
        rds.rpush(QUEUE_KEY, *pending_tasks)


def reconcile(rds, mysql_nicknames, mysql_rows, restored_tasks=0):
    """双库对账：昵称集合 + 热消息列表（含顺序）。返回差异条数。"""
    redis_nicknames = set(rds.smembers(NICKNAMES_KEY))
    mysql_nickname_set = set(mysql_nicknames)
    only_redis = sorted(redis_nicknames - mysql_nickname_set)
    only_mysql = sorted(mysql_nickname_set - redis_nicknames)

    redis_uuids = []
    for raw in rds.lrange(HOT_KEY, 0, -1):
        try:
            redis_uuids.append(json.loads(raw).get("msg_uuid"))
        except (TypeError, ValueError):
            redis_uuids.append(None)
    mysql_uuids = [row["msg_uuid"] for row in mysql_rows]

    position_diff = sum(
        1 for index in range(max(len(redis_uuids), len(mysql_uuids)))
        if (redis_uuids[index] if index < len(redis_uuids) else None)
        != (mysql_uuids[index] if index < len(mysql_uuids) else None)
    )

    online_count = rds.scard(ONLINE_KEY)
    queue_len = rds.llen(QUEUE_KEY)
    processing_len = rds.llen(PROCESSING_KEY)

    print("=" * 62)
    print("Redis 重建与双库对账报告")
    print("=" * 62)
    print("MySQL 账号数            : %d" % len(mysql_nickname_set))
    print("Redis chat:nicknames 数 : %d" % len(redis_nicknames))
    print("  仅 Redis 存在         : %d %s" % (len(only_redis), only_redis[:5]))
    print("  仅 MySQL 存在         : %d %s" % (len(only_mysql), only_mysql[:5]))
    print("MySQL 最近消息数        : %d" % len(mysql_uuids))
    print("Redis 热窗口长度        : %d（要求 <= %d）" % (len(redis_uuids), HOT_MAX))
    print("热窗口顺序/内容差异     : %d" % position_diff)
    print("待归档队列（已保留）    : %d 条（恢复 %d 条，处理中 %d 条）"
          % (queue_len, restored_tasks, processing_len))
    print("在线状态（已清空）      : %d 人" % online_count)

    diff_total = len(only_redis) + len(only_mysql) + position_diff
    print("-" * 62)
    if diff_total == 0 and len(redis_uuids) <= HOT_MAX:
        print("结论：双库差异为 0，重建成功 [PASS]")
    else:
        print("结论：存在 %d 处差异 [FAIL]" % diff_total)
    print("=" * 62)
    return diff_total


def main():
    parser = argparse.ArgumentParser(description="Redis 故障重建与双库对账")
    parser.add_argument("--yes", action="store_true", help="跳过清空确认")
    args = parser.parse_args()

    rds = redis_connect()
    try:
        rds.ping()
    except Exception as exc:
        print("[FAIL] 无法连接 Redis：%s" % exc)
        return 1

    try:
        conn = mysql_connect()
    except Exception as exc:
        print("[FAIL] 无法连接 MySQL：%s" % exc)
        print("       请确认已执行 sql/init.sql 且 .env 配置正确。")
        return 1

    try:
        db_index = _env_int("REDIS_DB", 0)
        if not args.yes:
            answer = input(
                "即将执行 FLUSHDB 清空 Redis DB%s（模拟故障），输入 yes 继续：" % db_index
            )
            if answer.strip().lower() != "yes":
                print("已取消。")
                return 1

        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS c FROM accounts")
            account_total = cur.fetchone()["c"]
            cur.execute("SELECT COUNT(*) AS c FROM messages")
            message_total = cur.fetchone()["c"]

        print("读取 MySQL：账号 %d 条，消息 %d 条" % (account_total, message_total))
        nicknames = fetch_account_nicknames(conn)
        rows = fetch_latest_messages(conn)
        pending_tasks = dump_pending_tasks(rds)
        if pending_tasks:
            print("已导出待归档任务 %d 条，清空后将原样恢复" % len(pending_tasks))

        rebuild(rds, nicknames, rows, pending_tasks)
        print("已清空 Redis 并完成重建：昵称 %d 个，热消息 %d 条" % (len(nicknames), len(rows)))

        diff = reconcile(rds, nicknames, rows, len(pending_tasks))
        return 0 if diff == 0 else 1
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
