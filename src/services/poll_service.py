"""轮询聚合服务。

把聊天室前端原本每 3 秒发起的三个请求（消息 / 在线 / 监控）合并成一次 /api/poll：
- 服务端只做一次会话鉴权（before_request 里的 Token 校验与滑动续期）；
- Redis 侧由 health_service.metrics() 用一次 Pipeline 取完热窗口、归档队列、在线数；
- 持久层可用性直接复用 metrics() 的探测结果，不再额外探测一次。

收益：每轮轮询的 HTTP 请求 3 → 1，鉴权相关的 Redis 命令 12 → 4。
本模块只做服务层编排，不直接访问数据库，视图层依然零数据库调用。
"""

from services import health_service, message_service, online_service


def snapshot():
    """一次性返回消息、在线用户、架构监控与持久层状态。"""
    metrics = health_service.metrics()
    online = online_service.get_online_snapshot()
    return {
        "ok": True,
        # 最近 20 条热窗口消息（新 -> 旧）
        "messages": message_service.get_recent_messages(),
        # 持久层状态复用 metrics 的探测结果，避免重复探测 MySQL
        "persistent_ok": metrics["persistent_ok"],
        # 在线用户快照（读前会先惰性清理超时成员）
        "online": {"users": online["users"], "count": online["count"]},
        # 架构监控指标
        "metrics": metrics,
    }
