"""算子可以抛出的调度信号。"""


class HumanInterventionRequired(Exception):
    """当前节点需要人处理。引擎据此挂起，不记失败次数。"""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message
