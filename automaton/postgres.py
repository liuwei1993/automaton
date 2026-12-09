"""PostgreSQL 仓库。每次 claim、complete、schedule_retry 使用各自的事务。"""

import copy
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

import asyncpg

from automaton.errors import InputConflict, LeaseHeld, VersionConflict
from automaton.models import (
    CONTINUE_AT,
    Approval,
    RewindRevision,
    RunRecord,
    RunState,
    stored_input,
)
from automaton.repository import (
    Affects,
    ClaimResult,
    RetryStatus,
    TransactionDepth,
    _lease_active,
    classify_claim_miss,
    kept_nodes,
    plan_rewind,
)
from automaton.template import Template

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


class PostgresRepository:
    def __init__(self, dsn: str, lease: timedelta = timedelta(seconds=30)) -> None:
        self._dsn = dsn
        self.lease = lease
        self._tx = TransactionDepth()
        self._pool: asyncpg.Pool | None = None
        self._artifact_cache: dict[str, tuple[str | None, dict]] = {}

    @property
    def in_transaction(self) -> bool:
        return self._tx.in_transaction

    async def connect(self) -> None:
        self._pool = await asyncpg.create_pool(self._dsn)

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()

    async def ensure_schema(self) -> None:
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            await conn.execute(SCHEMA_PATH.read_text(encoding="utf-8"))

    async def delete_run(self, run_id: str) -> None:
        async def write(conn: asyncpg.Connection) -> None:
            await conn.execute("DELETE FROM kernel_artifacts WHERE run_id = $1", run_id)
            await conn.execute("DELETE FROM kernel_runs WHERE run_id = $1", run_id)

        await self._with_connection(write)
        self._forget_run_artifacts(run_id)

    async def create_run(
        self,
        run_id: str,
        template: Template,
        input: object,
        now: datetime,
    ) -> RunRecord:
        payload = stored_input(input)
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
        row = await self._fetchrow(
            """
            INSERT INTO kernel_runs (
                run_id, template_id, template_version, status, current_node,
                state_payload, outputs, attempts, version, worker_id,
                next_run_at, heartbeat_at, last_error
            ) VALUES ($1,$2,$3,$4,$5,$6::jsonb,'{}'::jsonb,'{}'::jsonb,$7,NULL,$8,NULL,NULL)
            ON CONFLICT (run_id) DO NOTHING
            RETURNING *
            """,
            record.run_id,
            record.template_id,
            record.template_version,
            record.status,
            record.current_node,
            record.state.model_dump_json(),
            record.version,
            record.next_run_at,
        )
        if row is not None:
            return _record(row)
        existing = await self.get_run(run_id)
        if (
            existing.template_id != template.template_id
            or existing.template_version != template.version
        ):
            raise RuntimeError(f"Run {run_id} 已绑定其他模板")
        if existing.state.input_payload != payload:
            raise InputConflict(run_id)
        return existing

    async def get_run(self, run_id: str) -> RunRecord:
        row = await self._fetchrow("SELECT * FROM kernel_runs WHERE run_id = $1", run_id)
        if row is None:
            raise KeyError(run_id)
        return _record(row)

    async def put_artifact(self, payload: dict, run_id: str) -> str:
        artifact_id = uuid4().hex
        await self._execute(
            """
            INSERT INTO kernel_artifacts (artifact_id, payload, run_id)
            VALUES ($1, $2::jsonb, $3)
            """,
            artifact_id,
            json.dumps(payload),
            run_id,
        )
        self._remember_artifact(artifact_id, run_id, payload)
        return artifact_id

    async def get_artifact(self, artifact_id: str) -> dict:
        cached = self._artifact_cache.get(artifact_id)
        if cached is not None:
            return copy.deepcopy(cached[1])
        row = await self._fetchrow(
            "SELECT payload, run_id FROM kernel_artifacts WHERE artifact_id = $1",
            artifact_id,
        )
        if row is None:
            raise KeyError(artifact_id)
        payload = row["payload"]
        if isinstance(payload, str):
            payload = json.loads(payload)
        else:
            payload = dict(payload)
        self._remember_artifact(artifact_id, row["run_id"], payload)
        return copy.deepcopy(payload)

    def _remember_artifact(self, artifact_id: str, run_id: str | None, payload: dict) -> None:
        self._artifact_cache[artifact_id] = (run_id, copy.deepcopy(payload))

    def _forget_run_artifacts(self, run_id: str) -> None:
        self._artifact_cache = {
            key: value for key, value in self._artifact_cache.items() if value[0] != run_id
        }

    async def expire_lease(self, run_id: str, heartbeat_at: datetime) -> None:
        await self._execute(
            "UPDATE kernel_runs SET heartbeat_at = $2 WHERE run_id = $1",
            run_id,
            heartbeat_at,
        )

    async def unknown_run_count(self, pins: set[tuple[str, str]]) -> int:
        ids = [item[0] for item in pins]
        versions = [item[1] for item in pins]
        row = await self._fetchrow(
            """
            SELECT count(*) AS n FROM kernel_runs
            WHERE status NOT IN ('succeeded', 'failed', 'cancelled')
            AND (template_id, template_version) NOT IN (
                SELECT * FROM unnest($1::text[], $2::text[])
            )
            """,
            ids,
            versions,
        )
        return int(row["n"]) if row is not None else 0

    async def claim_next(
        self,
        worker_id: str,
        now: datetime,
        pins: set[tuple[str, str]] | None = None,
    ) -> RunRecord | None:
        lease_seconds = int(self.lease.total_seconds())
        pin_sql = ""
        args: list[Any] = [worker_id, now, lease_seconds]
        if pins is not None:
            pin_sql = """
                AND (template_id, template_version) IN (
                    SELECT * FROM unnest($4::text[], $5::text[])
                )
            """
            args.extend([[item[0] for item in pins], [item[1] for item in pins]])
        row = await self._fetchrow(
            f"""
            UPDATE kernel_runs
            SET status = 'running',
                worker_id = $1,
                heartbeat_at = $2,
                last_error = NULL,
                version = version + 1
            WHERE run_id = (
                SELECT run_id FROM kernel_runs
                WHERE status <> 'waiting_human'
                AND (
                    (
                        status IN ('pending', 'retry_scheduled') AND next_run_at <= $2
                    ) OR (
                        status = 'running'
                        AND heartbeat_at IS NOT NULL
                        AND heartbeat_at + make_interval(secs => $3) < $2
                    )
                )
                {pin_sql}
                ORDER BY next_run_at, run_id
                FOR UPDATE SKIP LOCKED
                LIMIT 1
            )
            RETURNING *
            """,
            *args,
        )
        if row is None:
            return None
        return _record(row)

    async def claim_run(
        self,
        run_id: str,
        worker_id: str,
        now: datetime,
        pins: set[tuple[str, str]] | None = None,
    ) -> ClaimResult:
        lease_seconds = int(self.lease.total_seconds())
        pin_sql = ""
        args: list[Any] = [worker_id, now, lease_seconds, run_id]
        if pins is not None:
            pin_sql = """
                AND (template_id, template_version) IN (
                    SELECT * FROM unnest($5::text[], $6::text[])
                )
            """
            args.extend([[item[0] for item in pins], [item[1] for item in pins]])
        row = await self._fetchrow(
            f"""
            UPDATE kernel_runs
            SET status = 'running',
                worker_id = $1,
                heartbeat_at = $2,
                last_error = NULL,
                version = version + 1
            WHERE run_id = (
                SELECT run_id FROM kernel_runs
                WHERE run_id = $4
                AND status <> 'waiting_human'
                AND (
                    (
                        status IN ('pending', 'retry_scheduled') AND next_run_at <= $2
                    ) OR (
                        status = 'running'
                        AND heartbeat_at IS NOT NULL
                        AND heartbeat_at + make_interval(secs => $3) < $2
                    )
                )
                {pin_sql}
                FOR UPDATE SKIP LOCKED
                LIMIT 1
            )
            RETURNING *
            """,
            *args,
        )
        if row is not None:
            return ClaimResult("claimed", _record(row))
        found = await self._fetchrow("SELECT * FROM kernel_runs WHERE run_id = $1", run_id)
        record = _record(found) if found is not None else None
        return ClaimResult(classify_claim_miss(record, now, self.lease, pins), record)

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
        status = "succeeded" if finished else "pending"
        if not release:
            status = "running"
        scheduled = now if finished else CONTINUE_AT
        row = await self._fetchrow(
            """
            UPDATE kernel_runs
            SET status = $3,
                current_node = $4,
                state_payload = $5::jsonb,
                outputs = outputs || $6::jsonb,
                attempts = attempts || $7::jsonb,
                version = version + 1,
                worker_id = CASE WHEN $8 THEN NULL ELSE worker_id END,
                heartbeat_at = CASE WHEN $8 THEN NULL::timestamptz ELSE $10 END,
                last_error = NULL,
                next_run_at = CASE WHEN $8 THEN $9 ELSE next_run_at END
            WHERE run_id = $1 AND version = $2
            RETURNING *
            """,
            run_id,
            version,
            status,
            current_node,
            state.model_dump_json(),
            json.dumps({node_id: output_ref}),
            json.dumps({node_id: attempt}),
            release,
            scheduled,
            now,
        )
        if row is None:
            raise VersionConflict(run_id)
        return _record(row)

    async def release_if_owner(self, run_id: str, version: int, worker_id: str) -> bool:
        row = await self._fetchrow(
            """
            UPDATE kernel_runs
            SET status = 'pending',
                worker_id = NULL,
                heartbeat_at = NULL,
                version = version + 1
            WHERE run_id = $1 AND version = $2 AND worker_id = $3 AND status = 'running'
            RETURNING run_id
            """,
            run_id,
            version,
            worker_id,
        )
        return row is not None

    async def release_worker(self, worker_id: str) -> None:
        await self._execute(
            """
            UPDATE kernel_runs
            SET status = 'pending',
                worker_id = NULL,
                heartbeat_at = NULL,
                version = version + 1
            WHERE worker_id = $1 AND status = 'running'
            """,
            worker_id,
        )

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
        stored_status = status if release else "running"
        key = attempt_key or node_id
        beat = now if now is not None else datetime.now(timezone.utc)
        row = await self._fetchrow(
            """
            UPDATE kernel_runs
            SET status = $3,
                current_node = $4,
                attempts = attempts || $5::jsonb,
                version = version + 1,
                worker_id = CASE WHEN $8 THEN NULL ELSE worker_id END,
                heartbeat_at = CASE WHEN $8 THEN NULL::timestamptz ELSE $9 END,
                last_error = $6,
                next_run_at = CASE WHEN $8 THEN $7 ELSE next_run_at END
            WHERE run_id = $1 AND version = $2
            RETURNING *
            """,
            run_id,
            version,
            stored_status,
            node_id,
            json.dumps({key: attempt}),
            error,
            next_run_at,
            release,
            beat,
        )
        if row is None:
            raise VersionConflict(run_id)
        return _record(row)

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
        stored_status = "pending" if release else "running"
        beat = now if now is not None else datetime.now(timezone.utc)
        row = await self._fetchrow(
            """
            UPDATE kernel_runs
            SET steps = jsonb_set(
                    steps,
                    ARRAY[$3::text],
                    COALESCE(steps -> $3, '[]'::jsonb) || jsonb_build_array(to_jsonb($4::text)),
                    true
                ),
                attempts = attempts || $5::jsonb,
                current_node = $3,
                last_error = NULL,
                version = version + 1,
                status = $6,
                worker_id = CASE WHEN $7 THEN NULL ELSE worker_id END,
                heartbeat_at = CASE WHEN $7 THEN NULL::timestamptz ELSE $9 END,
                next_run_at = CASE WHEN $7 THEN $8 ELSE next_run_at END
            WHERE run_id = $1 AND version = $2
            RETURNING *
            """,
            run_id,
            version,
            node_id,
            output_ref,
            json.dumps({attempt_key: attempt}),
            stored_status,
            release,
            CONTINUE_AT,
            beat,
        )
        if row is None:
            raise VersionConflict(run_id)
        return _record(row)

    async def defer(
        self,
        run_id: str,
        version: int,
        error: str,
        next_run_at: datetime,
    ) -> RunRecord:
        row = await self._fetchrow(
            """
            UPDATE kernel_runs
            SET status = 'pending',
                last_error = $3,
                worker_id = NULL,
                heartbeat_at = NULL,
                next_run_at = $4,
                version = version + 1
            WHERE run_id = $1 AND version = $2
            RETURNING *
            """,
            run_id,
            version,
            error,
            next_run_at,
        )
        if row is None:
            raise VersionConflict(run_id)
        return _record(row)

    async def cancel_owned(self, run_id: str, version: int, worker_id: str) -> RunRecord:
        row = await self._fetchrow(
            """
            UPDATE kernel_runs
            SET status = 'cancelled',
                worker_id = NULL,
                heartbeat_at = NULL,
                version = version + 1
            WHERE run_id = $1 AND version = $2 AND worker_id = $3 AND status = 'running'
            RETURNING *
            """,
            run_id,
            version,
            worker_id,
        )
        if row is None:
            raise VersionConflict(run_id)
        return _record(row)

    async def cancel(self, run_id: str) -> RunRecord:
        row = await self._fetchrow(
            """
            UPDATE kernel_runs
            SET status = 'cancelled',
                worker_id = NULL,
                heartbeat_at = NULL,
                version = version + 1
            WHERE run_id = $1
              AND status IN ('pending', 'retry_scheduled', 'running', 'waiting_human')
            RETURNING *
            """,
            run_id,
        )
        if row is not None:
            return _record(row)
        latest = await self.get_run(run_id)
        if latest.status == "cancelled":
            return latest
        raise RuntimeError("已结束的 Run 不能取消")

    async def mark_failed(self, run_id: str, version: int, error: str) -> RunRecord:
        row = await self._fetchrow(
            """
            UPDATE kernel_runs
            SET status = 'failed',
                last_error = $3,
                worker_id = NULL,
                heartbeat_at = NULL,
                version = version + 1
            WHERE run_id = $1 AND version = $2
            RETURNING *
            """,
            run_id,
            version,
            error,
        )
        if row is None:
            raise VersionConflict(run_id)
        return _record(row)

    async def mark_succeeded(self, run_id: str, version: int) -> RunRecord:
        row = await self._fetchrow(
            """
            UPDATE kernel_runs
            SET status = 'succeeded',
                last_error = NULL,
                worker_id = NULL,
                heartbeat_at = NULL,
                version = version + 1
            WHERE run_id = $1 AND version = $2
            RETURNING *
            """,
            run_id,
            version,
        )
        if row is None:
            raise VersionConflict(run_id)
        return _record(row)

    async def suspend_human(
        self,
        run_id: str,
        version: int,
        node_id: str,
        message: str,
    ) -> RunRecord:
        row = await self._fetchrow(
            """
            UPDATE kernel_runs
            SET status = 'waiting_human',
                current_node = $3,
                last_error = $4,
                worker_id = NULL,
                heartbeat_at = NULL,
                version = version + 1
            WHERE run_id = $1 AND version = $2
            RETURNING *
            """,
            run_id,
            version,
            node_id,
            message,
        )
        if row is None:
            raise VersionConflict(run_id)
        return _record(row)

    async def resume(
        self,
        run_id: str,
        now: datetime,
        template: Template | None = None,
        outcome: Literal["allowed", "rejected"] = "allowed",
    ) -> RunRecord:
        current = await self.get_run(run_id)
        if current.status != "waiting_human":
            raise RuntimeError("只有 waiting_human 可以恢复")
        if outcome not in ("allowed", "rejected"):
            raise ValueError("审批结果只能是 allowed 或 rejected")
        node = template.node(current.current_node) if template is not None else None
        approvals = [
            *current.approvals,
            Approval(at=now, node_id=current.current_node, outcome=outcome),
        ]
        status = "pending"
        last_error = current.last_error
        outputs = dict(current.outputs)
        state = current.state
        artifact_id: str | None = None
        artifact_payload: dict | None = None
        if outcome == "rejected":
            status = "failed"
            last_error = "审批拒绝"
        elif node is not None and node.kind == "human":
            artifact_id = uuid4().hex
            artifact_payload = {"outcome": "allowed", "node_id": node.node_id}
            outputs[node.node_id] = artifact_id
            ports = dict(state.ports)
            ports[node.output_field] = artifact_id
            state = state.model_copy(update={"ports": ports})

        async def write(conn: asyncpg.Connection) -> asyncpg.Record | None:
            if artifact_id is not None:
                await conn.execute(
                    """
                    INSERT INTO kernel_artifacts (artifact_id, payload, run_id)
                    VALUES ($1, $2::jsonb, $3)
                    """,
                    artifact_id,
                    json.dumps(artifact_payload),
                    run_id,
                )
            row = await conn.fetchrow(
                """
                UPDATE kernel_runs
                SET status = $3,
                    next_run_at = $4,
                    worker_id = NULL,
                    heartbeat_at = NULL,
                    last_error = $5,
                    state_payload = $6::jsonb,
                    outputs = $7::jsonb,
                    approvals = $8::jsonb,
                    version = version + 1
                WHERE run_id = $1 AND version = $2 AND status = 'waiting_human'
                RETURNING *
                """,
                run_id,
                current.version,
                status,
                now,
                last_error,
                state.model_dump_json(),
                json.dumps(outputs),
                json.dumps([item.model_dump(mode="json") for item in approvals]),
            )
            if row is None:
                raise VersionConflict(run_id)
            return row

        return _record(await self._with_connection(write))

    async def rewind(
        self,
        run_id: str,
        template: Template,
        kept: list[str],
        now: datetime,
        *,
        require_closure: bool = True,
    ) -> RunRecord:
        current = await self.get_run(run_id)
        if _lease_active(current, now, self.lease):
            raise LeaseHeld(run_id)
        updated = plan_rewind(current, template, kept, now, require_closure=require_closure)
        row = await self._fetchrow(
            """
            UPDATE kernel_runs
            SET status = $3,
                current_node = $4,
                state_payload = $5::jsonb,
                outputs = $6::jsonb,
                version = $7,
                worker_id = NULL,
                heartbeat_at = NULL,
                last_error = NULL,
                next_run_at = $8,
                revisions = $9::jsonb,
                attempts = $10::jsonb,
                steps = $11::jsonb
            WHERE run_id = $1 AND version = $2
            RETURNING *
            """,
            run_id,
            current.version,
            updated.status,
            updated.current_node,
            updated.state.model_dump_json(),
            json.dumps(updated.outputs),
            updated.version,
            updated.next_run_at,
            json.dumps([item.model_dump(mode="json") for item in updated.revisions]),
            json.dumps(updated.attempts),
            json.dumps(updated.steps),
        )
        if row is None:
            raise VersionConflict(run_id)
        return _record(row)

    async def rewind_from(
        self,
        run_id: str,
        template: Template,
        node_id: str,
        now: datetime,
        *,
        affects: Affects = "downstream",
    ) -> RunRecord:
        current = await self.get_run(run_id)
        kept = kept_nodes(template, set(current.outputs), node_id, affects)
        return await self.rewind(
            run_id,
            template,
            kept,
            now,
            require_closure=affects != "self",
        )

    async def heartbeat(
        self,
        run_id: str,
        version: int,
        worker_id: str,
        now: datetime,
    ) -> bool:
        row = await self._fetchrow(
            """
            UPDATE kernel_runs
            SET heartbeat_at = $4
            WHERE run_id = $1 AND version = $2 AND worker_id = $3 AND status = 'running'
            RETURNING run_id
            """,
            run_id,
            version,
            worker_id,
            now,
        )
        return row is not None

    def _enter_tx(self) -> None:
        self._tx.enter()

    def _exit_tx(self) -> None:
        self._tx.exit()

    async def _with_connection(self, write):
        assert self._pool is not None
        self._enter_tx()
        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    return await write(conn)
        finally:
            self._exit_tx()

    async def _execute(self, sql: str, *args: Any) -> None:
        assert self._pool is not None
        self._enter_tx()
        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    await conn.execute(sql, *args)
        finally:
            self._exit_tx()

    async def _fetchrow(self, sql: str, *args: Any) -> asyncpg.Record | None:
        assert self._pool is not None
        self._enter_tx()
        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    return await conn.fetchrow(sql, *args)
        finally:
            self._exit_tx()


def _record(row: asyncpg.Record) -> RunRecord:
    state_payload = row["state_payload"]
    if isinstance(state_payload, str):
        state_payload = json.loads(state_payload)
    outputs = row["outputs"]
    if isinstance(outputs, str):
        outputs = json.loads(outputs)
    attempts = row["attempts"]
    if isinstance(attempts, str):
        attempts = json.loads(attempts)
    revisions_raw = row["revisions"]
    if isinstance(revisions_raw, str):
        revisions_raw = json.loads(revisions_raw)
    revisions = [RewindRevision.model_validate(item) for item in revisions_raw]
    approvals_raw = row["approvals"]
    if isinstance(approvals_raw, str):
        approvals_raw = json.loads(approvals_raw)
    approvals = [Approval.model_validate(item) for item in approvals_raw]
    steps_raw = row["steps"]
    if isinstance(steps_raw, str):
        steps_raw = json.loads(steps_raw)
    return RunRecord(
        run_id=row["run_id"],
        template_id=row["template_id"],
        template_version=row["template_version"],
        status=row["status"],
        current_node=row["current_node"],
        state=RunState.model_validate(state_payload),
        version=row["version"],
        worker_id=row["worker_id"],
        outputs=dict(outputs),
        steps={key: list(value) for key, value in dict(steps_raw).items()},
        attempts={key: int(value) for key, value in dict(attempts).items()},
        revisions=revisions,
        approvals=approvals,
        next_run_at=row["next_run_at"],
        heartbeat_at=row["heartbeat_at"],
        last_error=row["last_error"],
    )
