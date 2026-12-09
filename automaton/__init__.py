"""节点自动机解释器。"""

from automaton.catalog import TemplateCatalog
from automaton.errors import (
    HeartbeatIntervalError,
    HumanInterventionRequired,
    InputConflict,
    LeaseHeld,
    LeaseLost,
    NotClaimed,
    RunCancelled,
    TerminalFailure,
    VersionConflict,
)
from automaton.models import NodeOutput, OperatorContext
from automaton.repository import ClaimResult, MemoryRepository
from automaton.template import NodeSpec, Template
from automaton.worker import RunHooks, advance_once

__all__ = [
    "ClaimResult",
    "HeartbeatIntervalError",
    "HumanInterventionRequired",
    "InputConflict",
    "LeaseHeld",
    "LeaseLost",
    "MemoryRepository",
    "NodeOutput",
    "NodeSpec",
    "NotClaimed",
    "OperatorContext",
    "PostgresRepository",
    "RunCancelled",
    "RunHooks",
    "Template",
    "TemplateCatalog",
    "TerminalFailure",
    "VersionConflict",
    "advance_once",
]


def __getattr__(name: str):
    if name == "PostgresRepository":
        from automaton.postgres import PostgresRepository

        return PostgresRepository
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
