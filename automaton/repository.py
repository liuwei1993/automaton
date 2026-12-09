"""内存仓库。claim、complete、schedule_retry 各自开关 in_transaction，调用返回前必须关掉。"""

import asyncio
import contextvars
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import wraps
from typing import Literal
from uuid import uuid4

from automaton.errors import InputConflict, LeaseHeld, VersionConflict
from automaton.models import (
    CONTINUE_AT,
    Approval,
    RewindRevision,
    RunRecord,
    RunState,
    stored_input,
)
from automaton.template import Template

RetryStatus = Literal["retry_scheduled", "failed"]
Affects = Literal["self", "downstream"]
ClaimStatus = Literal[
    "claimed",
    "missing",
    "not_due",
    "lease_held",
    "unpinned",
    "inactive",
    "locked",
]


@dataclass(frozen=True)
class ClaimResult:
    status: ClaimStatus
    record: RunRecord | None = None


def classify_claim_miss(
    run: RunRecord | None,
    now: datetime,
    lease: timedelta,
    pins: set[tuple[str, str]] | None,
) -> ClaimStatus:
    if run is None:
        return "missing"
    if pins is not None and (run.template_id, run.template_version) not in pins:
        return "unpinned"
    if run.status in ("succeeded", "failed", "cancelled", "waiting_human"):
        return "inactive"
    if run.status in ("pending", "retry_scheduled"):
        if run.next_run_at > now:
            return "not_due"
        return "locked"
    if run.status == "running" and _lease_active(run, now, lease):
        return "lease_held"
    if run.status == "running":
        return "locked"
    return "inactive"


def _exclusive(method):
    @wraps(method)
    async def wrapped(self, *args, **kwargs):
        async with self._lock:
            return await method(self, *args, **kwargs)

    return wrapped


class TransactionDepth:
    """每个仓库实例一份 ContextVar。并发任务各自计数，互不影响。"""

    def __init__(self) -> None:
        self._depth: contextvars.ContextVar[int] = contextvars.ContextVar(
            f"kernel_tx_{id(self)}",
            default=0,
        )

    @property
    def in_transaction(self) -> bool:
        return self._depth.get() > 0

    def enter(self) -> None:
        self._depth.set(self._depth.get() + 1)

    def exit(self) -> None:
        self._depth.set(max(0, self._depth.get() - 1))


class MemoryRepository:
    def __init__(self, lease: timedelta = timedelta(seconds=30)) -> None:
        self.lease = lease
        self._lock = asyncio.Lock()
        self._tx = TransactionDepth()
        self._runs: dict[str, RunRecord] = {}
        self._artifacts: dict[str, dict] = {}
        self._artifact_runs: dict[str, str] = {}

    @property
    def in_transaction(self) -> bool:
        return self._tx.in_transaction

    def _enter_tx(self) -> None:
        self._tx.enter()

    def _exit_tx(self) -> None:
        self._tx.exit()

    @_exclusive
    async def create_run(
        self,
        run_id: str,
        template: Template,
        input: object,
        now: datetime,
    ) -> RunRecord:
        payload = stored_input(input)
        existing = self._runs.get(run_id)
        if existing is not None:
            if (
                existing.template_id != template.template_id
                or existing.template_version != template.version
            ):
                raise RuntimeError(f"Run {run_id} 已绑定其他模板")
            if existing.state.input_payload != payload:
                raise InputConflict(run_id)
            return existing.model_copy(deep=True)
        record = RunRecord(
            run_id=run_id,
            template_id=template.template_id,
            template_version=template.version,
            status="pending",
            current_node=template.entry,
            state=RunState(input_payload=payload),
            version=1,
            next_run_at=now,
        )
        self._runs[run_id] = record
        return record.model_copy(deep=True)

    async def get_run(self, run_id: str) -> RunRecord:
        return self._runs[run_id].model_copy(deep=True)

    async def put_artifact(self, payload: dict, run_id: str) -> str:
        artifact_id = uuid4().hex
        self._artifacts[artifact_id] = payload
        self._artifact_runs[artifact_id] = run_id
        return artifact_id

    @_exclusive
    async def delete_run(self, run_id: str) -> None:
        self._runs.pop(run_id, None)
        owned = [key for key, owner in self._artifact_runs.items() if owner == run_id]
        for key in owned:
            self._artifacts.pop(key, None)
            self._artifact_runs.pop(key, None)

    async def get_artifact(self, artifact_id: str) -> dict:
        return self._artifacts[artifact_id]

    @_exclusive
    async def release_worker(self, worker_id: str) -> None:
        for run in self._runs.values():
            if run.worker_id == worker_id and run.status == "running":
                run.status = "pending"
                run.worker_id = None
                run.heartbeat_at = None
                run.version += 1

    @_exclusive
    async def release_if_owner(self, run_id: str, version: int, worker_id: str) -> bool:
        run = self._runs.get(run_id)
        if (
            run is None
            or run.version != version
            or run.worker_id != worker_id
            or run.status != "running"
        ):
            return False
        run.status = "pending"
        run.worker_id = None
        run.heartbeat_at = None
        run.version += 1
        return True

    async def expire_lease(self, run_id: str, heartbeat_at: datetime) -> None:
        self._runs[run_id].heartbeat_at = heartbeat_at

    async def unknown_run_count(self, pins: set[tuple[str, str]]) -> int:
        return sum(
            1
            for run in self._runs.values()
            if run.status not in ("succeeded", "failed", "cancelled")
            and (run.template_id, run.template_version) not in pins
        )

    @_exclusive
    async def claim_next(
        self,
        worker_id: str,
        now: datetime,
        pins: set[tuple[str, str]] | None = None,
    ) -> RunRecord | None:
        self._enter_tx()
        try:
            runnable = [run for run in self._runs.values() if self._runnable(run, now)]
            if pins is not None:
                runnable = [
                    run
                    for run in runnable
                    if (run.template_id, run.template_version) in pins
                ]
            if not runnable:
                return None
            chosen = sorted(runnable, key=lambda run: (run.next_run_at, run.run_id))[0]
            chosen.status = "running"
            chosen.worker_id = worker_id
            chosen.heartbeat_at = now
            chosen.last_error = None
            chosen.version += 1
            return chosen.model_copy(deep=True)
        finally:
            self._exit_tx()

    @_exclusive
    async def claim_run(
        self,
        run_id: str,
        worker_id: str,
        now: datetime,
        pins: set[tuple[str, str]] | None = None,
    ) -> ClaimResult:
        self._enter_tx()
        try:
            run = self._runs.get(run_id)
            if run is None:
                return ClaimResult("missing", None)
            pinned = pins is None or (run.template_id, run.template_version) in pins
            if pinned and self._runnable(run, now):
                run.status = "running"
                run.worker_id = worker_id
                run.heartbeat_at = now
                run.last_error = None
                run.version += 1
                return ClaimResult("claimed", run.model_copy(deep=True))
            return ClaimResult(
                classify_claim_miss(run, now, self.lease, pins),
                run.model_copy(deep=True),
            )
        finally:
            self._exit_tx()

    @_exclusive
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
    ) -> RunRecord:
        self._enter_tx()
        try:
            run = self._locked(run_id, version)
            run.outputs[node_id] = output_ref
            run.attempts[node_id] = attempt
            run.state = state
            run.last_error = None
            run.current_node = current_node
            run.version += 1
            if release:
                run.worker_id = None
                run.heartbeat_at = None
                run.status = "succeeded" if finished else "pending"
                run.next_run_at = now if finished else CONTINUE_AT
            else:
                run.status = "running"
                run.heartbeat_at = now
            return run.model_copy(deep=True)
        finally:
            self._exit_tx()

    @_exclusive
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
    ) -> RunRecord:
        self._enter_tx()
        try:
            run = self._locked(run_id, version)
            run.attempts[attempt_key or node_id] = attempt
            run.last_error = error
            run.current_node = node_id
            run.version += 1
            if release:
                run.worker_id = None
                run.heartbeat_at = None
                run.status = status
                run.next_run_at = next_run_at
            else:
                run.status = "running"
                run.heartbeat_at = now if now is not None else datetime.now(timezone.utc)
            return run.model_copy(deep=True)
        finally:
            self._exit_tx()

    @_exclusive
    async def save_step(
        self,
        run_id: str,
        version: int,
        node_id: str,
        output_ref: str,
        attempt: int,
        *,
        attempt_key: str,
        release: bool = True,
        now: datetime | None = None,
    ) -> RunRecord:
        self._enter_tx()
        try:
            run = self._locked(run_id, version)
            refs = list(run.steps.get(node_id, []))
            refs.append(output_ref)
            run.steps[node_id] = refs
            run.attempts[attempt_key] = attempt
            run.current_node = node_id
            run.last_error = None
            run.version += 1
            if release:
                run.worker_id = None
                run.heartbeat_at = None
                run.status = "pending"
                run.next_run_at = CONTINUE_AT
            else:
                run.status = "running"
                run.heartbeat_at = now if now is not None else datetime.now(timezone.utc)
            return run.model_copy(deep=True)
        finally:
            self._exit_tx()

    @_exclusive
    async def defer(
        self,
        run_id: str,
        version: int,
        error: str,
        next_run_at: datetime,
    ) -> RunRecord:
        self._enter_tx()
        try:
            run = self._locked(run_id, version)
            run.status = "pending"
            run.last_error = error
            run.worker_id = None
            run.heartbeat_at = None
            run.next_run_at = next_run_at
            run.version += 1
            return run.model_copy(deep=True)
        finally:
            self._exit_tx()

    @_exclusive
    async def cancel_owned(self, run_id: str, version: int, worker_id: str) -> RunRecord:
        self._enter_tx()
        try:
            run = self._locked(run_id, version)
            if run.worker_id != worker_id or run.status != "running":
                raise VersionConflict(run_id)
            run.status = "cancelled"
            run.worker_id = None
            run.heartbeat_at = None
            run.version += 1
            return run.model_copy(deep=True)
        finally:
            self._exit_tx()

    @_exclusive
    async def cancel(self, run_id: str) -> RunRecord:
        self._enter_tx()
        try:
            run = self._runs[run_id]
            if run.status == "cancelled":
                return run.model_copy(deep=True)
            if run.status in ("succeeded", "failed"):
                raise RuntimeError("已结束的 Run 不能取消")
            run.status = "cancelled"
            run.worker_id = None
            run.heartbeat_at = None
            run.version += 1
            return run.model_copy(deep=True)
        finally:
            self._exit_tx()

    @_exclusive
    async def mark_failed(self, run_id: str, version: int, error: str) -> RunRecord:
        self._enter_tx()
        try:
            run = self._locked(run_id, version)
            run.status = "failed"
            run.last_error = error
            run.worker_id = None
            run.heartbeat_at = None
            run.version += 1
            return run.model_copy(deep=True)
        finally:
            self._exit_tx()

    @_exclusive
    async def mark_succeeded(self, run_id: str, version: int) -> RunRecord:
        self._enter_tx()
        try:
            run = self._locked(run_id, version)
            run.status = "succeeded"
            run.last_error = None
            run.worker_id = None
            run.heartbeat_at = None
            run.version += 1
            return run.model_copy(deep=True)
        finally:
            self._exit_tx()

    @_exclusive
    async def suspend_human(
        self,
        run_id: str,
        version: int,
        node_id: str,
        message: str,
    ) -> RunRecord:
        self._enter_tx()
        try:
            run = self._locked(run_id, version)
            run.status = "waiting_human"
            run.current_node = node_id
            run.last_error = message
            run.worker_id = None
            run.heartbeat_at = None
            run.version += 1
            return run.model_copy(deep=True)
        finally:
            self._exit_tx()

    @_exclusive
    async def resume(
        self,
        run_id: str,
        now: datetime,
        template: Template | None = None,
        outcome: Literal["allowed", "rejected"] = "allowed",
    ) -> RunRecord:
        self._enter_tx()
        try:
            run = self._runs[run_id]
            if run.status != "waiting_human":
                raise RuntimeError("只有 waiting_human 可以恢复")
            if outcome not in ("allowed", "rejected"):
                raise ValueError("审批结果只能是 allowed 或 rejected")
            node = template.node(run.current_node) if template is not None else None
            run.approvals.append(Approval(at=now, node_id=run.current_node, outcome=outcome))
            run.worker_id = None
            run.heartbeat_at = None
            run.version += 1
            if outcome == "rejected":
                run.status = "failed"
                run.last_error = "审批拒绝"
                return run.model_copy(deep=True)
            if node is not None and node.kind == "human":
                ref = uuid4().hex
                self._artifacts[ref] = {"outcome": "allowed", "node_id": node.node_id}
                self._artifact_runs[ref] = run_id
                run.outputs[node.node_id] = ref
                ports = dict(run.state.ports)
                ports[node.output_field] = ref
                run.state = run.state.model_copy(update={"ports": ports})
            run.status = "pending"
            run.next_run_at = now
            return run.model_copy(deep=True)
        finally:
            self._exit_tx()

    def _write_rewind(
        self,
        run_id: str,
        template: Template,
        kept: list[str],
        now: datetime,
        *,
        require_closure: bool,
    ) -> RunRecord:
        current = self._runs[run_id]
        if _lease_active(current, now, self.lease):
            raise LeaseHeld(run_id)
        updated = plan_rewind(
            self._runs[run_id],
            template,
            kept,
            now,
            require_closure=require_closure,
        )
        self._runs[run_id] = updated
        return updated.model_copy(deep=True)

    @_exclusive
    async def rewind(
        self,
        run_id: str,
        template: Template,
        kept: list[str],
        now: datetime,
        *,
        require_closure: bool = True,
    ) -> RunRecord:
        self._enter_tx()
        try:
            return self._write_rewind(
                run_id,
                template,
                kept,
                now,
                require_closure=require_closure,
            )
        finally:
            self._exit_tx()

    @_exclusive
    async def rewind_from(
        self,
        run_id: str,
        template: Template,
        node_id: str,
        now: datetime,
        *,
        affects: Affects = "downstream",
    ) -> RunRecord:
        self._enter_tx()
        try:
            kept = kept_nodes(template, set(self._runs[run_id].outputs), node_id, affects)
            return self._write_rewind(
                run_id,
                template,
                kept,
                now,
                require_closure=affects != "self",
            )
        finally:
            self._exit_tx()

    @_exclusive
    async def heartbeat(
        self,
        run_id: str,
        version: int,
        worker_id: str,
        now: datetime,
    ) -> bool:
        run = self._runs.get(run_id)
        if run is None or run.version != version or run.worker_id != worker_id:
            return False
        if run.status != "running":
            return False
        run.heartbeat_at = now
        return True

    def _locked(self, run_id: str, version: int) -> RunRecord:
        run = self._runs[run_id]
        if run.version != version:
            raise VersionConflict(run_id)
        return run

    def _runnable(self, run: RunRecord, now: datetime) -> bool:
        if run.status in ("pending", "retry_scheduled") and run.next_run_at <= now:
            return True
        if run.status != "running" or run.heartbeat_at is None:
            return False
        return run.heartbeat_at + self.lease < now


def _lease_active(run: RunRecord, now: datetime, lease: timedelta) -> bool:
    if run.status != "running" or run.heartbeat_at is None:
        return False
    return run.heartbeat_at + lease >= now


def _attempt_kept(key: str, kept: set[str]) -> bool:
    node_id, sep, _index = key.partition("#")
    if sep:
        return node_id in kept
    return key in kept


def kept_nodes(
    template: Template,
    outputs: set[str],
    node_id: str,
    affects: Affects,
) -> list[str]:
    known = {node.node_id for node in template.nodes}
    if node_id not in known:
        raise ValueError("节点不在模板中")
    if affects == "self":
        return [item for item in outputs if item != node_id]
    if affects != "downstream":
        raise ValueError("affects 只能是 self 或 downstream")
    drop = descendants(template, node_id)
    return [item for item in outputs if item not in drop]


def descendants(template: Template, node_id: str) -> set[str]:
    drop = {node_id}
    changed = True
    while changed:
        changed = False
        for node in template.nodes:
            if node.node_id in drop:
                continue
            if any(dep in drop for dep in node.dependencies):
                drop.add(node.node_id)
                changed = True
    return drop


def plan_rewind(
    run: RunRecord,
    template: Template,
    kept: list[str],
    now: datetime,
    *,
    require_closure: bool = True,
) -> RunRecord:
    known = {node.node_id for node in template.nodes}
    kept_set = set(kept)
    if not kept_set <= known:
        raise ValueError("保留的节点不在模板中")
    if not kept_set <= set(run.outputs):
        raise ValueError("只能保留已经完成的节点")
    if require_closure:
        for node_id in kept_set:
            node = template.node(node_id)
            if any(dep not in kept_set for dep in node.dependencies):
                raise ValueError("保留集合不是依赖闭包前缀")
    discarded = {
        node_id: ref for node_id, ref in run.outputs.items() if node_id not in kept_set
    }
    outputs = {node_id: ref for node_id, ref in run.outputs.items() if node_id in kept_set}
    attempts = {
        key: count
        for key, count in run.attempts.items()
        if _attempt_kept(key, kept_set)
    }
    steps = {
        node_id: list(refs)
        for node_id, refs in run.steps.items()
        if node_id in kept_set
    }
    ports: dict[str, str] = {}
    for node_id in template.ordered_ids():
        if node_id not in kept_set:
            continue
        node = template.node(node_id)
        ports[node.output_field] = outputs[node_id]
    state = run.state.model_copy(update={"ports": ports})
    ready = template.ready_nodes(set(outputs))
    if set(outputs) >= known and known:
        status = "succeeded"
        current = template.ordered_ids()[-1]
    elif ready:
        status = "pending"
        current = ready[0].node_id
    else:
        status = "pending"
        current = template.entry
    revision = RewindRevision(at=now, kept_nodes=list(kept), discarded_outputs=discarded)
    return run.model_copy(
        update={
            "status": status,
            "current_node": current,
            "state": state,
            "outputs": outputs,
            "steps": steps,
            "attempts": attempts,
            "version": run.version + 1,
            "worker_id": None,
            "heartbeat_at": None,
            "last_error": None,
            "next_run_at": now,
            "revisions": [*run.revisions, revision],
        }
    )
