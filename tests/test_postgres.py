import os
from datetime import timedelta

import pytest

from automaton.models import OperatorContext
from automaton.postgres import PostgresRepository
from tests.graphs import CHAIN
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
            ref = await repo.put_artifact({"node": node.node_id})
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
