"""控制面记录。不含业务字段。"""

import asyncio
import json
from datetime import datetime, timezone
from typing import Any, Literal

# 未结束的 Run 释放后排在按真实时间创建的 Run 前面。
CONTINUE_AT = datetime(1970, 1, 1, tzinfo=timezone.utc)

from pydantic import BaseModel, ConfigDict, Field


RunStatus = Literal[
    "pending",
    "running",
    "retry_scheduled",
    "succeeded",
    "failed",
    "waiting_human",
    "cancelled",
]
ApprovalOutcome = Literal["allowed", "rejected"]


class RunState(BaseModel):
    input_payload: dict[str, Any] = Field(default_factory=dict)
    ports: dict[str, str] = Field(default_factory=dict)


class NodeOutput(BaseModel):
    payload: dict[str, Any]
    finish_repeat: bool = False


class OperatorContext(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    node_id: str = ""
    index: int | None = None
    item: Any = None
    previous: list[dict[str, Any]] = Field(default_factory=list)
    input_payload: dict[str, Any] = Field(default_factory=dict)
    ports: dict[str, Any] = Field(default_factory=dict)
    stop: asyncio.Event = Field(default_factory=asyncio.Event, exclude=True)


class RewindRevision(BaseModel):
    at: datetime
    kept_nodes: list[str]
    discarded_outputs: dict[str, str]


class Approval(BaseModel):
    at: datetime
    node_id: str
    outcome: ApprovalOutcome


class RunRecord(BaseModel):
    run_id: str
    template_id: str
    template_version: str
    status: RunStatus
    current_node: str
    state: RunState
    version: int
    worker_id: str | None = None
    outputs: dict[str, str] = Field(default_factory=dict)
    steps: dict[str, list[str]] = Field(default_factory=dict)
    attempts: dict[str, int] = Field(default_factory=dict)
    revisions: list[RewindRevision] = Field(default_factory=list)
    approvals: list[Approval] = Field(default_factory=list)
    next_run_at: datetime
    heartbeat_at: datetime | None = None
    last_error: str | None = None


def input_payload_of(value: object) -> dict[str, Any]:
    if isinstance(value, BaseModel):
        return value.model_dump()
    if isinstance(value, dict):
        return dict(value)
    raise TypeError("输入必须是字典或 Pydantic 模型")


def stored_input(value: object) -> dict[str, Any]:
    """按入库 JSON 比较。datetime 之类会变成两边相同的文本。"""
    payload = input_payload_of(value)
    encoded = RunState(input_payload=payload).model_dump_json()
    loaded = json.loads(encoded)
    return loaded["input_payload"]
