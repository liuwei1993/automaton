"""算子可以抛出的调度信号。"""

from datetime import timedelta


class HumanInterventionRequired(Exception):
    """当前节点需要人处理。引擎据此挂起，不记失败次数。"""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class TerminalFailure(Exception):
    """立刻失败。不看剩余重试次数。"""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class RunCancelled(Exception):
    """立刻取消。不再领取。"""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class HeartbeatIntervalError(Exception):
    """心跳间隔盖不住租约。"""

    def __init__(self, heartbeat_interval: float, lease: timedelta) -> None:
        super().__init__(
            f"心跳间隔 {heartbeat_interval} 秒的两倍必须小于租约 {lease.total_seconds()} 秒"
        )
        self.heartbeat_interval = heartbeat_interval
        self.lease = lease


class NotClaimed(Exception):
    """指定的 Run 这一次没有领到。"""

    def __init__(self, status: str, record: object) -> None:
        super().__init__(status)
        self.status = status
        self.record = record


class InputConflict(Exception):
    """同一个 run_id 再次创建时输入不一致。"""

    def __init__(self, run_id: str) -> None:
        super().__init__(run_id)
        self.run_id = run_id


class LeaseHeld(Exception):
    """租约还有效，不能改这条 Run。"""

    def __init__(self, run_id: str) -> None:
        super().__init__(run_id)
        self.run_id = run_id


class VersionConflict(RuntimeError):
    """写入时版本已经变了。"""

    def __init__(self, run_id: str) -> None:
        super().__init__(f"版本冲突: {run_id}")
        self.run_id = run_id


class LeaseLost(Exception):
    """本轮已不能证明自己还持有租约。不落盘。"""

    def __init__(self, run_id: str, *, released: bool) -> None:
        super().__init__(run_id)
        self.run_id = run_id
        self.released = released
