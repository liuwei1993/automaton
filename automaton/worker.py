"""按依赖就绪集推进。同一 Run 仍由一个 Worker 持有租约，节点各自落盘。

算子必须 await，把事件循环让出来。同步 HTTP 由应用放到线程里。
堵住事件循环时，租约心跳不会运行。
"""

import asyncio
import contextlib
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Awaitable, Callable, Literal, Protocol

from automaton.catalog import TemplateCatalog
from automaton.errors import HumanInterventionRequired
from automaton.models import RunRecord, RunState, OperatorContext
from automaton.repository import RetryStatus
from automaton.template import NodeSpec, Template

MAX_ATTEMPTS = 3
Operator = Callable[[OperatorContext], Awaitable[dict]]
OutcomeKind = Literal["ok", "hitl", "err"]
Clock = Callable[[], datetime]

logger = logging.getLogger(__name__)


class SupportsKernel(Protocol):
    in_transaction: bool

    async def claim_next(
        self,
        worker_id: str,
        now: datetime,
        pins: set[tuple[str, str]] | None = None,
    ) -> RunRecord | None: ...

    async def put_artifact(self, payload: dict) -> str: ...

    async def get_artifact(self, artifact_id: str) -> dict: ...

    async def complete_node(
        self,
        run_id: str,
        version: int,
        node_id: str,
        output_ref: str,
        state: RunState,
        attempt: int,
        now: datetime,
        *,
        current_node: str,
        finished: bool,
        release: bool,
    ) -> RunRecord: ...

    async def schedule_retry(
        self,
        run_id: str,
        version: int,
        node_id: str,
        error: str,
        next_run_at: datetime,
        attempt: int,
        status: RetryStatus,
        *,
        release: bool = True,
    ) -> RunRecord: ...

    async def heartbeat(
        self,
        run_id: str,
        version: int,
        worker_id: str,
        now: datetime,
    ) -> None: ...

    async def suspend_human(
        self,
        run_id: str,
        version: int,
        node_id: str,
        message: str,
    ) -> RunRecord: ...

    async def mark_failed(self, run_id: str, version: int, error: str) -> RunRecord: ...

    async def mark_succeeded(self, run_id: str, version: int) -> RunRecord: ...


@dataclass
class _Outcome:
    kind: OutcomeKind
    node: NodeSpec
    payload: dict | None
    attempt: int
    error: BaseException | None


def _cursor(template: Template, completed: set[str], node_id: str) -> tuple[str, bool]:
    all_ids = {node.node_id for node in template.nodes}
    if completed >= all_ids:
        return node_id, True
    ready = template.ready_nodes(completed)
    if len(ready) == 1:
        return ready[0].node_id, False
    return node_id, False


def _catalog_of(source: Template | TemplateCatalog) -> TemplateCatalog:
    if isinstance(source, TemplateCatalog):
        return source
    catalog = TemplateCatalog()
    catalog.register(source, check_cycle=False)
    return catalog


def _with_port(state: RunState, field: str, ref: str) -> RunState:
    ports = dict(state.ports)
    ports[field] = ref
    return state.model_copy(update={"ports": ports})


async def advance_once(
    repo: SupportsKernel,
    source: Template | TemplateCatalog,
    operators: dict[str, Operator],
    worker_id: str,
    now: datetime,
    clock: Clock | None = None,
    *,
    max_attempts: int = MAX_ATTEMPTS,
    heartbeat_interval: float = 10,
) -> RunRecord | None:
    """领取并推进当前就绪集。clock 决定失败后的重试时刻，默认是当前时间。"""
    if repo.in_transaction:
        raise RuntimeError("领取前不应处于仓库事务中")
    schedule = clock or (lambda: datetime.now(timezone.utc))
    catalog = _catalog_of(source)
    claimed = await repo.claim_next(worker_id, now, catalog.pins())
    if claimed is None:
        return None
    template = catalog.get(claimed.template_id, claimed.template_version)
    completed = set(claimed.outputs)
    all_ids = {node.node_id for node in template.nodes}
    if completed >= all_ids:
        return await repo.mark_succeeded(claimed.run_id, claimed.version)
    try:
        order_ids = template.ordered_ids()
    except (RuntimeError, ValueError) as exc:
        return await repo.mark_failed(claimed.run_id, claimed.version, str(exc))
    ready = template.ready_nodes(completed)
    if not ready:
        return await repo.mark_failed(
            claimed.run_id,
            claimed.version,
            "依赖未满足，没有可运行节点",
        )
    missing = [
        node.operator
        for node in ready
        if node.kind == "compute" and node.operator not in operators
    ]
    if missing:
        return await repo.mark_failed(
            claimed.run_id,
            claimed.version,
            f"缺少算子 {missing[0]}",
        )

    async def run_one(node: NodeSpec) -> _Outcome:
        attempt = claimed.attempts.get(node.node_id, 0) + 1
        if node.kind == "human":
            return _Outcome(
                "hitl",
                node,
                None,
                attempt,
                HumanInterventionRequired("等待确认"),
            )
        try:
            visible = template.upstream_output_fields(node.node_id)
            loaded: dict[str, dict] = {}
            for field, ref in claimed.state.ports.items():
                if field not in visible:
                    continue
                loaded[field] = await repo.get_artifact(ref)
            payload = await operators[node.operator](
                OperatorContext(input_payload=claimed.state.input_payload, ports=loaded)
            )
        except HumanInterventionRequired as exc:
            return _Outcome("hitl", node, None, attempt, exc)
        except Exception as exc:
            return _Outcome("err", node, None, attempt, exc)
        return _Outcome("ok", node, payload, attempt, None)

    async def hold_lease() -> None:
        while True:
            await asyncio.sleep(heartbeat_interval)
            try:
                await repo.heartbeat(
                    claimed.run_id,
                    claimed.version,
                    worker_id,
                    datetime.now(timezone.utc),
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("续约失败 %s", claimed.run_id)

    pulse = asyncio.create_task(hold_lease())
    try:
        results = list(await asyncio.gather(*(run_one(node) for node in ready)))
    finally:
        pulse.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await pulse
    order = {node_id: index for index, node_id in enumerate(order_ids)}
    results.sort(key=lambda item: order[item.node.node_id])
    successes = [item for item in results if item.kind == "ok"]
    hitl = next((item for item in results if item.kind == "hitl"), None)
    errors = [item for item in results if item.kind == "err"]
    errors.sort(key=lambda item: item.attempt >= max_attempts)

    version = claimed.version
    state = claimed.state
    record = claimed
    for index, item in enumerate(successes):
        if repo.in_transaction:
            raise RuntimeError("落盘前算子事务必须已经结束")
        assert item.payload is not None
        ref = await repo.put_artifact(item.payload)
        state = _with_port(state, item.node.output_field, ref)
        completed.add(item.node.node_id)
        current_node, finished = _cursor(template, completed, item.node.node_id)
        release = index == len(successes) - 1 and hitl is None and not errors
        record = await repo.complete_node(
            run_id=claimed.run_id,
            version=version,
            node_id=item.node.node_id,
            output_ref=ref,
            state=state,
            attempt=item.attempt,
            now=now,
            current_node=current_node,
            finished=finished,
            release=release,
        )
        version = record.version

    terminal = any(item.attempt >= max_attempts for item in errors)
    if errors:
        for index, item in enumerate(errors):
            assert item.error is not None
            status: RetryStatus = (
                "failed" if item.attempt >= max_attempts else "retry_scheduled"
            )
            release = index == len(errors) - 1 and (terminal or hitl is None)
            record = await repo.schedule_retry(
                run_id=claimed.run_id,
                version=version,
                node_id=item.node.node_id,
                error=str(item.error),
                next_run_at=schedule() + timedelta(seconds=item.attempt),
                attempt=item.attempt,
                status=status,
                release=release,
            )
            version = record.version
        if terminal or hitl is None:
            return record
    if hitl is not None:
        assert hitl.error is not None
        return await repo.suspend_human(
            claimed.run_id,
            version,
            hitl.node.node_id,
            str(hitl.error),
        )
    return record
