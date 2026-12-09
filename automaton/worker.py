"""按依赖就绪集推进。同一 Run 仍由一个 Worker 持有租约，节点各自落盘。

算子必须 await，把事件循环让出来。同步 HTTP 由应用放到线程里。
堵住事件循环时，租约心跳不会运行。
"""

import asyncio
import contextlib
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Literal, Protocol

from automaton.catalog import TemplateCatalog
from automaton.errors import (
    HeartbeatIntervalError,
    HumanInterventionRequired,
    LeaseLost,
    NotClaimed,
    RunCancelled,
    TerminalFailure,
    VersionConflict,
)
from automaton.models import NodeOutput, OperatorContext, RunRecord, RunState
from automaton.repository import ClaimResult
from automaton.repository import RetryStatus
from automaton.template import NodeSpec, Template

MAX_ATTEMPTS = 3
Operator = Callable[[OperatorContext], Awaitable[dict | NodeOutput]]


class RunHooks:
    """应用自己打点。默认什么都不做。"""

    async def on_node_finished(self, record: RunRecord, node_id: str) -> None:
        return None

    async def on_lease_lost(self, run_id: str, released: bool) -> None:
        return None

    async def on_persist_error(self, run_id: str, error: BaseException) -> None:
        return None
OutcomeKind = Literal["ok", "hitl", "err", "terminal", "cancelled"]
Clock = Callable[[], datetime]
Delay = Callable[[int], timedelta]

logger = logging.getLogger(__name__)


class SupportsKernel(Protocol):
    in_transaction: bool
    lease: timedelta

    async def claim_next(
        self,
        worker_id: str,
        now: datetime,
        pins: set[tuple[str, str]] | None = None,
    ) -> RunRecord | None: ...

    async def claim_run(
        self,
        run_id: str,
        worker_id: str,
        now: datetime,
        pins: set[tuple[str, str]] | None = None,
    ) -> ClaimResult: ...

    async def get_run(self, run_id: str) -> RunRecord: ...

    async def put_artifact(self, payload: dict, run_id: str) -> str: ...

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

    async def save_step(
        self,
        run_id: str,
        version: int,
        node_id: str,
        output_ref: str,
        attempt: int,
        *,
        attempt_key: str,
        release: bool,
        now: datetime | None = None,
    ) -> RunRecord: ...

    async def defer(
        self,
        run_id: str,
        version: int,
        error: str,
        next_run_at: datetime,
    ) -> RunRecord: ...

    async def cancel(self, run_id: str) -> RunRecord: ...

    async def cancel_owned(self, run_id: str, version: int, worker_id: str) -> RunRecord: ...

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
        attempt_key: str | None = None,
        now: datetime | None = None,
    ) -> RunRecord: ...

    async def heartbeat(
        self,
        run_id: str,
        version: int,
        worker_id: str,
        now: datetime,
    ) -> bool: ...

    async def release_if_owner(self, run_id: str, version: int, worker_id: str) -> bool: ...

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
class _RepeatCall:
    index: int
    item: Any
    previous: list[dict]
    size: int


@dataclass
class _Outcome:
    kind: OutcomeKind
    node: NodeSpec
    payload: dict | None
    attempt: int
    error: BaseException | None
    attempt_key: str = ""
    previous: list[dict] | None = None
    finish_repeat: bool = False
    empty_repeat: bool = False
    step_already_saved: bool = False


def _split_operator_result(raw: object) -> tuple[dict, bool]:
    if isinstance(raw, NodeOutput):
        return dict(raw.payload), raw.finish_repeat
    if isinstance(raw, dict):
        payload = dict(raw)
        finish = bool(payload.pop("finish_repeat", False))
        return payload, finish
    raise TypeError("算子必须返回字典或 NodeOutput")


def _default_retry_delay(attempt: int) -> timedelta:
    return timedelta(seconds=attempt)


def _exhausted(node: NodeSpec, attempt: int) -> bool:
    """节点字段是唯一上限。None 表示不限。"""
    if node.max_attempts is None:
        return False
    return attempt >= node.max_attempts


def _repeat_list(node: NodeSpec, payload: dict[str, Any]) -> list:
    field = node.repeat_over or ""
    value = payload.get(field) if field in payload else None
    if not isinstance(value, list):
        raise ValueError(f"{node.node_id} 的重复字段 {field} 缺失或不是列表")
    return list(value)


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


async def _apply(repo: SupportsKernel, run_id: str, awaitable: Awaitable[RunRecord]) -> RunRecord:
    try:
        record = await awaitable
    except VersionConflict:
        record = await repo.get_run(run_id)
        if record.status != "cancelled":
            raise
    return record


async def advance_once(
    repo: SupportsKernel,
    source: Template | TemplateCatalog,
    operators: dict[str, Operator],
    worker_id: str,
    now: datetime,
    clock: Clock | None = None,
    *,
    run_id: str | None = None,
    heartbeat_interval: float = 10,
    retry_delay: Delay | None = None,
    hooks: RunHooks | None = None,
    max_parallel: int | None = None,
) -> RunRecord | None:
    """领取并推进当前就绪集。重复节点一次只提交下一项。"""
    if repo.in_transaction:
        raise RuntimeError("领取前不应处于仓库事务中")
    if heartbeat_interval <= 0 or heartbeat_interval * 2 >= repo.lease.total_seconds():
        raise HeartbeatIntervalError(heartbeat_interval, repo.lease)
    if max_parallel is not None and max_parallel < 1:
        raise ValueError("max_parallel 必须是正整数")
    observer = hooks or RunHooks()
    schedule = clock or (lambda: datetime.now(timezone.utc))
    delay = retry_delay or _default_retry_delay
    catalog = _catalog_of(source)
    pins = catalog.pins()
    if run_id is None:
        claimed = await repo.claim_next(worker_id, now, pins)
        if claimed is None:
            return None
    else:
        outcome = await repo.claim_run(run_id, worker_id, now, pins)
        if outcome.status != "claimed" or outcome.record is None:
            raise NotClaimed(outcome.status, outcome.record)
        claimed = outcome.record
    version = claimed.version
    pulse: asyncio.Task[None] | None = None
    try:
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
        repeat_calls: dict[str, _RepeatCall] = {}
        to_run: list[NodeSpec] = []
        synthetics: list[_Outcome] = []
        for node in ready:
            if not node.repeat_over:
                to_run.append(node)
                continue
            try:
                items = _repeat_list(node, claimed.state.input_payload)
            except ValueError as exc:
                return await _apply(
                    repo,
                    claimed.run_id,
                    repo.mark_failed(claimed.run_id, claimed.version, str(exc)),
                )
            done_refs = list(claimed.steps.get(node.node_id, []))
            if not items:
                synthetics.append(
                    _Outcome(
                        "ok",
                        node,
                        {"items": []},
                        0,
                        None,
                        attempt_key=node.node_id,
                        finish_repeat=True,
                        empty_repeat=True,
                    )
                )
                continue
            if len(done_refs) >= len(items):
                previous = [await repo.get_artifact(ref) for ref in done_refs]
                synthetics.append(
                    _Outcome(
                        "ok",
                        node,
                        None,
                        claimed.attempts.get(f"{node.node_id}#{len(items) - 1}", 0),
                        None,
                        attempt_key=node.node_id,
                        previous=previous,
                        finish_repeat=True,
                        step_already_saved=True,
                    )
                )
                continue
            index = len(done_refs)
            previous = [await repo.get_artifact(ref) for ref in done_refs]
            repeat_calls[node.node_id] = _RepeatCall(index, items[index], previous, len(items))
            to_run.append(node)

        missing = [
            node.operator
            for node in to_run
            if node.kind == "compute" and node.operator not in operators
        ]
        if missing:
            return await _apply(
                repo,
                claimed.run_id,
                repo.defer(
                    claimed.run_id,
                    claimed.version,
                    f"缺少算子 {missing[0]}",
                    schedule() + delay(1),
                ),
            )

        stop = asyncio.Event()
        lease_transport = False
        gate = asyncio.Semaphore(max_parallel) if max_parallel is not None else None

        async def run_one(node: NodeSpec) -> _Outcome:
            call = repeat_calls.get(node.node_id)
            if call is None:
                attempt_key = node.node_id
                index = None
                item = None
                previous: list[dict] = []
                finish = False
            else:
                index = call.index
                item = call.item
                previous = call.previous
                attempt_key = f"{node.node_id}#{index}"
                finish = index + 1 == call.size
            attempt = claimed.attempts.get(attempt_key, 0) + 1
            if node.kind == "human":
                return _Outcome(
                    "hitl",
                    node,
                    None,
                    attempt,
                    HumanInterventionRequired("等待确认"),
                    attempt_key=attempt_key,
                )
            try:
                visible = template.upstream_output_fields(node.node_id)
                loaded: dict[str, dict] = {}
                for field, ref in claimed.state.ports.items():
                    if field not in visible:
                        continue
                    loaded[field] = await repo.get_artifact(ref)
                context = OperatorContext(
                    node_id=node.node_id,
                    index=index,
                    item=item,
                    previous=previous,
                    input_payload=claimed.state.input_payload,
                    ports=loaded,
                    stop=stop,
                )
                if gate is None:
                    raw = await operators[node.operator](context)
                else:
                    async with gate:
                        raw = await operators[node.operator](context)
            except RunCancelled as exc:
                return _Outcome("cancelled", node, None, attempt, exc, attempt_key=attempt_key)
            except TerminalFailure as exc:
                return _Outcome("terminal", node, None, attempt, exc, attempt_key=attempt_key)
            except HumanInterventionRequired as exc:
                return _Outcome("hitl", node, None, attempt, exc, attempt_key=attempt_key)
            except Exception as exc:
                return _Outcome("err", node, None, attempt, exc, attempt_key=attempt_key)
            payload, finish_signal = _split_operator_result(raw)
            if finish_signal:
                finish = True
            return _Outcome(
                "ok",
                node,
                payload,
                attempt,
                None,
                attempt_key=attempt_key,
                previous=previous,
                finish_repeat=finish,
            )

        results = list(synthetics)
        if to_run:
            async def hold_lease() -> None:
                nonlocal lease_transport
                while True:
                    await asyncio.sleep(heartbeat_interval)
                    sent = version
                    try:
                        owned = await repo.heartbeat(
                            claimed.run_id,
                            sent,
                            worker_id,
                            schedule(),
                        )
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        logger.exception("续约失败 %s", claimed.run_id)
                        lease_transport = True
                        stop.set()
                        return
                    if owned:
                        continue
                    if version != sent:
                        continue
                    stop.set()
                    return

            operator_tasks = [asyncio.create_task(run_one(node)) for node in to_run]
            stop_task = asyncio.create_task(stop.wait())
            pulse = asyncio.create_task(hold_lease())
            waiting = {*operator_tasks, stop_task}
            try:
                while set(operator_tasks) & waiting and not stop.is_set():
                    _done, waiting = await asyncio.wait(
                        waiting,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                if stop.is_set():
                    for task in operator_tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*operator_tasks, return_exceptions=True)
                else:
                    results.extend(task.result() for task in operator_tasks)
            finally:
                stop_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await stop_task
            if stop.is_set():
                raise LeaseLost(claimed.run_id, released=lease_transport)
        order = {node_id: index for index, node_id in enumerate(order_ids)}
        results.sort(key=lambda item: order[item.node.node_id])
        successes = [item for item in results if item.kind == "ok"]
        hitl = next((item for item in results if item.kind == "hitl"), None)
        errors = [item for item in results if item.kind == "err"]
        errors.sort(key=lambda item: _exhausted(item.node, item.attempt))
        cancelled = any(item.kind == "cancelled" for item in results)
        terminals = [item for item in results if item.kind == "terminal"]

        version = claimed.version
        state = claimed.state
        record = claimed

        def raise_if_lost() -> None:
            if stop.is_set():
                raise LeaseLost(claimed.run_id, released=lease_transport)

        async def _store(
            awaitable: Awaitable[RunRecord],
            *,
            finished_node: str | None = None,
        ) -> RunRecord | None:
            nonlocal version, record
            stored = await _apply(repo, claimed.run_id, awaitable)
            if stored.status == "cancelled":
                return stored
            version = stored.version
            record = stored
            if finished_node is not None:
                await observer.on_node_finished(stored, finished_node)
            return stored

        for index, item in enumerate(successes):
            raise_if_lost()
            if repo.in_transaction:
                raise RuntimeError("落盘前算子事务必须已经结束")
            release = (
                index == len(successes) - 1
                and hitl is None
                and not errors
                and not cancelled
                and not terminals
            )
            if item.finish_repeat and item.empty_repeat:
                ref = await repo.put_artifact({"items": []}, claimed.run_id)
                state = _with_port(state, item.node.output_field, ref)
                completed.add(item.node.node_id)
                current_node, finished = _cursor(template, completed, item.node.node_id)
                stored = await _store(
                    repo.complete_node(
                        run_id=claimed.run_id,
                        version=version,
                        node_id=item.node.node_id,
                        output_ref=ref,
                        state=state,
                        attempt=item.attempt,
                        now=schedule(),
                        current_node=current_node,
                        finished=finished,
                        release=release,
                    ),
                    finished_node=item.node.node_id,
                )
                if stored is None or stored.status == "cancelled":
                    return stored
                version = stored.version
                record = stored
                continue
            if item.finish_repeat and item.step_already_saved:
                ref = await repo.put_artifact({"items": list(item.previous or [])}, claimed.run_id)
                state = _with_port(state, item.node.output_field, ref)
                completed.add(item.node.node_id)
                current_node, finished = _cursor(template, completed, item.node.node_id)
                stored = await _store(
                    repo.complete_node(
                        run_id=claimed.run_id,
                        version=version,
                        node_id=item.node.node_id,
                        output_ref=ref,
                        state=state,
                        attempt=item.attempt,
                        now=schedule(),
                        current_node=current_node,
                        finished=finished,
                        release=release,
                    ),
                    finished_node=item.node.node_id,
                )
                if stored is None or stored.status == "cancelled":
                    return stored
                version = stored.version
                record = stored
                continue
            if item.node.repeat_over:
                assert item.payload is not None
                step_ref = await repo.put_artifact(item.payload, claimed.run_id)
                stored = await _store(
                    repo.save_step(
                        claimed.run_id,
                        version,
                        item.node.node_id,
                        step_ref,
                        item.attempt,
                        attempt_key=item.attempt_key,
                        release=release and not item.finish_repeat,
                        now=schedule(),
                    )
                )
                if stored is None or stored.status == "cancelled":
                    return stored
                version = stored.version
                record = stored
                if not item.finish_repeat:
                    continue
                ref = await repo.put_artifact(
                    {"items": [*(item.previous or []), item.payload]},
                    claimed.run_id,
                )
                state = _with_port(state, item.node.output_field, ref)
                completed.add(item.node.node_id)
                current_node, finished = _cursor(template, completed, item.node.node_id)
                stored = await _store(
                    repo.complete_node(
                        run_id=claimed.run_id,
                        version=version,
                        node_id=item.node.node_id,
                        output_ref=ref,
                        state=state,
                        attempt=item.attempt,
                        now=schedule(),
                        current_node=current_node,
                        finished=finished,
                        release=release,
                    ),
                    finished_node=item.node.node_id,
                )
                if stored is None or stored.status == "cancelled":
                    return stored
                version = stored.version
                record = stored
                continue
            assert item.payload is not None
            ref = await repo.put_artifact(item.payload, claimed.run_id)
            state = _with_port(state, item.node.output_field, ref)
            completed.add(item.node.node_id)
            current_node, finished = _cursor(template, completed, item.node.node_id)
            stored = await _store(
                repo.complete_node(
                    run_id=claimed.run_id,
                    version=version,
                    node_id=item.node.node_id,
                    output_ref=ref,
                    state=state,
                    attempt=item.attempt,
                    now=schedule(),
                    current_node=current_node,
                    finished=finished,
                    release=release,
                ),
                finished_node=item.node.node_id,
            )
            if stored is None or stored.status == "cancelled":
                return stored
            version = stored.version
            record = stored

        if cancelled:
            raise_if_lost()
            return await _apply(
                repo,
                claimed.run_id,
                repo.cancel_owned(claimed.run_id, version, worker_id),
            )
        if terminals:
            raise_if_lost()
            assert terminals[0].error is not None
            return await _apply(
                repo,
                claimed.run_id,
                repo.mark_failed(claimed.run_id, version, str(terminals[0].error)),
            )

        exhausted = any(_exhausted(item.node, item.attempt) for item in errors)
        if errors:
            for index, item in enumerate(errors):
                assert item.error is not None
                status: RetryStatus = (
                    "failed" if _exhausted(item.node, item.attempt) else "retry_scheduled"
                )
                release = index == len(errors) - 1 and (exhausted or hitl is None)
                stored = await _store(
                    repo.schedule_retry(
                        run_id=claimed.run_id,
                        version=version,
                        node_id=item.node.node_id,
                        error=str(item.error),
                        next_run_at=schedule() + delay(item.attempt),
                        attempt=item.attempt,
                        status=status,
                        release=release,
                        attempt_key=item.attempt_key or item.node.node_id,
                        now=schedule(),
                    )
                )
                if stored is None or stored.status == "cancelled":
                    return stored
                version = stored.version
                record = stored
            if exhausted or hitl is None:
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
    except LeaseLost as exc:
        try:
            await observer.on_lease_lost(exc.run_id, exc.released)
        finally:
            if exc.released:
                await repo.release_if_owner(claimed.run_id, version, worker_id)
        raise
    except Exception as exc:
        try:
            await observer.on_persist_error(claimed.run_id, exc)
        finally:
            await repo.release_if_owner(claimed.run_id, version, worker_id)
        raise
    finally:
        if pulse is not None:
            pulse.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await pulse
