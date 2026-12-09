import os
from datetime import timedelta

import pytest

from automaton.models import OperatorContext
from automaton.postgres import PostgresRepository
from automaton.template import NodeSpec, Template
from tests.graphs import CHAIN
from tests.repository_cases import run_repository_contract
from automaton.worker import advance_once
from tests.sample import NOW, INPUT

pytestmark = pytest.mark.skipif(
    not os.environ.get("AUTOMATON_DATABASE_URL"),
    reason="未设置 AUTOMATON_DATABASE_URL",
)


async def test_postgres_restart_skips_succeeded_operator() -> None:
    repo = PostgresRepository(os.environ["AUTOMATON_DATABASE_URL"])
    await repo.connect()
    await repo.ensure_schema()
    calls = {"plan_pubmed_query": 0}

    async def plan(ctx: OperatorContext) -> dict:
        calls["plan_pubmed_query"] += 1
        return {"query": "asthma"}

    async def search(ctx: OperatorContext) -> dict:
        assert ctx.ports["query_ref"]["query"] == "asthma"
        return {"articles": []}

    async def draft(ctx: OperatorContext) -> dict:
        return {"markdown": "正文"}

    operators = {
        "plan_pubmed_query": plan,
        "search_pubmed": search,
        "draft_section": draft,
    }
    try:
        await repo.delete_run("run-pg")
        await repo.create_run("run-pg", CHAIN, INPUT, NOW)
        first = await advance_once(repo, CHAIN, operators, "worker-a", NOW)
        assert first is not None
        assert calls["plan_pubmed_query"] == 1
        await repo.expire_lease("run-pg", NOW - timedelta(seconds=31))
        await advance_once(repo, CHAIN, operators, "worker-b", NOW)
        await advance_once(repo, CHAIN, operators, "worker-b", NOW)
        final = await repo.get_run("run-pg")
        assert final.status == "succeeded"
        assert calls["plan_pubmed_query"] == 1
        assert repo.in_transaction is False
    finally:
        await repo.close()


async def test_postgres_does_not_claim_waiting_human() -> None:
    repo = PostgresRepository(os.environ["AUTOMATON_DATABASE_URL"])
    await repo.connect()
    await repo.ensure_schema()
    try:
        await repo.delete_run("run-hitl")
        await repo.create_run("run-hitl", CHAIN, INPUT, NOW)
        claimed = await repo.claim_next("worker-a", NOW)
        assert claimed is not None
        waiting = await repo.suspend_human("run-hitl", claimed.version, "plan_query", "请确认")
        assert waiting.status == "waiting_human"
        assert await repo.claim_next("worker-b", NOW) is None
        resumed = await repo.resume("run-hitl", NOW)
        assert resumed.status == "pending"
        again = await repo.claim_next("worker-b", NOW)
        assert again is not None
    finally:
        await repo.delete_run("run-hitl")
        await repo.close()


async def test_postgres_holds_lease_until_batch_outcome_and_clears_rewind_attempts() -> None:
    repo = PostgresRepository(os.environ["AUTOMATON_DATABASE_URL"])
    await repo.connect()
    await repo.ensure_schema()
    try:
        await repo.delete_run("run-lease")
        await repo.create_run("run-lease", CHAIN, INPUT, NOW)
        claimed = await repo.claim_next("worker-a", NOW)
        assert claimed is not None
        held = await repo.schedule_retry(
            run_id="run-lease",
            version=claimed.version,
            node_id="plan_query",
            error="down",
            next_run_at=NOW + timedelta(seconds=1),
            attempt=1,
            status="retry_scheduled",
            release=False,
        )
        assert held.status == "running"
        assert held.worker_id == "worker-a"
        assert await repo.claim_next("worker-b", NOW + timedelta(seconds=1)) is None
        released = await repo.schedule_retry(
            run_id="run-lease",
            version=held.version,
            node_id="search_pubmed",
            error="down",
            next_run_at=NOW + timedelta(seconds=1),
            attempt=2,
            status="retry_scheduled",
        )
        assert released.attempts["search_pubmed"] == 2
        rewound = await repo.rewind("run-lease", CHAIN, [], NOW)
        assert rewound.attempts == {}
        assert rewound.current_node == "plan_query"
    finally:
        await repo.delete_run("run-lease")
        await repo.close()


async def test_postgres_marks_a_finished_run_succeeded() -> None:
    repo = PostgresRepository(os.environ["AUTOMATON_DATABASE_URL"])
    await repo.connect()
    await repo.ensure_schema()
    try:
        await repo.delete_run("run-done")
        await repo.create_run("run-done", CHAIN, INPUT, NOW)
        claimed = await repo.claim_next("worker-a", NOW)
        assert claimed is not None
        version = claimed.version
        state = claimed.state
        nodes = list(CHAIN.nodes)
        record = claimed
        for index, node in enumerate(nodes):
            ref = await repo.put_artifact({"node": node.node_id}, "run-done")
            ports = dict(state.ports)
            ports[node.output_field] = ref
            state = state.model_copy(update={"ports": ports})
            last = index == len(nodes) - 1
            record = await repo.complete_node(
                run_id="run-done",
                version=version,
                node_id=node.node_id,
                output_ref=ref,
                state=state,
                attempt=1,
                now=NOW,
                current_node=node.node_id,
                finished=False,
                release=last,
            )
            version = record.version
        assert record.status == "pending"
        done = await advance_once(repo, CHAIN, {}, "worker-b", NOW)
        assert done is not None
        assert done.status == "succeeded"
        assert done.worker_id is None
        assert await advance_once(repo, CHAIN, {}, "worker-c", NOW) is None
    finally:
        await repo.delete_run("run-done")
        await repo.close()


def _repeat_groups() -> Template:
    return Template(
        template_id="repeat.postgres",
        version="1",
        entry="research",
        nodes=[
            NodeSpec(
                node_id="research",
                operator="research_group",
                output_field="research_ref",
                repeat_over="groups",
            )
        ],
    )


async def test_postgres_repeat_step_resumes_with_another_worker() -> None:
    repo = PostgresRepository(os.environ["BOOK_INPUT_DATABASE_URL"])
    await repo.connect()
    await repo.ensure_schema()
    seen: list[int | None] = []

    async def research(ctx: OperatorContext) -> dict:
        seen.append(ctx.index)
        return {"n": ctx.index}

    template = _repeat_groups()
    try:
        await repo.delete_run("run-steps")
        await repo.create_run("run-steps", template, {"groups": ["a", "b", "c"]}, NOW)
        first = await advance_once(repo, template, {"research_group": research}, "worker-a", NOW)
        second = await advance_once(repo, template, {"research_group": research}, "worker-a", NOW)
        assert first is not None and second is not None
        assert len(second.steps["research"]) == 2
        third = await advance_once(repo, template, {"research_group": research}, "worker-b", NOW)
        assert third is not None
        assert third.status == "succeeded"
        assert seen == [0, 1, 2]
    finally:
        await repo.delete_run("run-steps")
        await repo.close()


async def test_postgres_cancel_is_not_claimed() -> None:
    repo = PostgresRepository(os.environ["BOOK_INPUT_DATABASE_URL"])
    await repo.connect()
    await repo.ensure_schema()
    template = _repeat_groups()
    try:
        await repo.delete_run("run-cancel")
        await repo.create_run("run-cancel", template, {"groups": ["a"]}, NOW)
        cancelled = await repo.cancel("run-cancel")
        assert cancelled.status == "cancelled"

        async def research(ctx: OperatorContext) -> dict:
            raise AssertionError("已取消的 Run 不应再执行")

        assert await advance_once(
            repo, template, {"research_group": research}, "worker-a", NOW
        ) is None
    finally:
        await repo.delete_run("run-cancel")
        await repo.close()


async def test_postgres_repository_matches_the_shared_contract() -> None:
    repo = PostgresRepository(os.environ["AUTOMATON_DATABASE_URL"])
    await repo.connect()
    await repo.ensure_schema()
    try:
        await run_repository_contract(repo)
    finally:
        await repo.close()


async def test_postgres_delete_run_removes_artifacts_and_exposes_schema() -> None:
    repo = PostgresRepository(os.environ["AUTOMATON_DATABASE_URL"])
    await repo.connect()
    await repo.ensure_schema()
    try:
        await repo.delete_run("run-schema")
        await repo.create_run("run-schema", CHAIN, INPUT, NOW)
        ref = await repo.put_artifact({"n": 1}, "run-schema")
        assert repo._pool is not None
        async with repo._pool.acquire() as conn:
            version = await conn.fetchval("SELECT max(version) FROM kernel_meta")
            indexes = await conn.fetch(
                "SELECT indexname FROM pg_indexes WHERE tablename = 'kernel_runs'"
            )
        assert version == 1
        assert "idx_kernel_runs_worker" in {row["indexname"] for row in indexes}
        await repo.delete_run("run-schema")
        with pytest.raises(KeyError):
            await repo.get_run("run-schema")
        async with repo._pool.acquire() as conn:
            left = await conn.fetchval(
                "SELECT count(*) FROM kernel_artifacts WHERE artifact_id = $1",
                ref,
            )
        assert left == 0
    finally:
        await repo.close()
