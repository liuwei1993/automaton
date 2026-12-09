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
