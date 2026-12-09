"""算子可以抛出的调度信号。"""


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


class InputConflict(Exception):
    """同一个 run_id 再次创建时输入不一致。"""

    def __init__(self, run_id: str) -> None:
        super().__init__(run_id)
        self.run_id = run_id


class LeaseLost(Exception):
    """本轮已不能证明自己还持有租约。不落盘。"""

    def __init__(self, run_id: str, *, released: bool) -> None:
        super().__init__(run_id)
        self.run_id = run_id
        self.released = released
