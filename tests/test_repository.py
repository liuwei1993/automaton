from datetime import timedelta

import pytest

from kernel.repository import MemoryRepository
from tests.graphs import CHAIN
from tests.sample import NOW, INPUT


@pytest.fixture
def repo() -> MemoryRepository:
    return MemoryRepository()


async def test_complete_node_stores_ref_and_advances(repo: MemoryRepository) -> None:
    created = await repo.create_run("run-1", CHAIN, INPUT, NOW)
    assert created.status == "pending"
    assert created.current_node == "plan_query"
    assert created.version == 1

    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    assert claimed.status == "running"
    assert claimed.worker_id == "worker-a"
    assert claimed.version == 2
    assert repo.in_transaction is False

    ref = await repo.put_artifact({"query": "asthma"})
    state = claimed.state.model_copy(update={"ports": {"query_ref": ref}})
    done = await repo.complete_node(
        run_id="run-1",
        version=claimed.version,
        node_id="plan_query",
        output_ref=ref,
        state=state,
        attempt=1,
        now=NOW,
        current_node="search_pubmed",
        finished=False,
        release=True,
    )
    assert done.status == "pending"
    assert done.current_node == "search_pubmed"
    assert done.outputs["plan_query"] == ref
    assert done.state.ports["query_ref"] == ref
    assert done.attempts["plan_query"] == 1
    assert done.worker_id is None
    assert await repo.get_artifact(ref) == {"query": "asthma"}


async def test_version_conflict(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    with pytest.raises(RuntimeError, match="版本冲突"):
        await repo.complete_node(
            run_id="run-1",
            version=claimed.version - 1,
            node_id="plan_query",
            output_ref="ref-1",
            state=claimed.state,
            attempt=1,
            now=NOW,
            current_node="search_pubmed",
            finished=False,
            release=True,
        )


async def test_stale_running_run_can_be_claimed_again(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    await repo.expire_lease("run-1", NOW - timedelta(seconds=31))
    again = await repo.claim_next("worker-b", NOW)
    assert again is not None
    assert again.worker_id == "worker-b"
    assert again.current_node == "plan_query"
    assert again.outputs == {}


async def test_schedule_retry_then_fail_on_third_attempt(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    retry = await repo.schedule_retry(
        run_id="run-1",
        version=claimed.version,
        node_id="plan_query",
        error="down",
        next_run_at=NOW + timedelta(seconds=1),
        attempt=1,
        status="retry_scheduled",
    )
    assert retry.status == "retry_scheduled"
    assert retry.current_node == "plan_query"
    assert retry.last_error == "down"
    assert await repo.claim_next("worker-a", NOW) is None
    claimed = await repo.claim_next("worker-a", NOW + timedelta(seconds=1))
    assert claimed is not None
    failed = await repo.schedule_retry(
        run_id="run-1",
        version=claimed.version,
        node_id="plan_query",
        error="down",
        next_run_at=NOW + timedelta(seconds=2),
        attempt=3,
        status="failed",
    )
    assert failed.status == "failed"
    assert await repo.claim_next("worker-a", NOW + timedelta(hours=1)) is None


async def test_last_node_completion_succeeds_run(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    done = await repo.complete_node(
        run_id="run-1",
        version=claimed.version,
        node_id="draft",
        output_ref="draft-1",
        state=claimed.state.model_copy(update={"ports": {"draft_ref": "draft-1"}}),
        attempt=1,
        now=NOW,
        current_node="draft",
        finished=True,
        release=True,
    )
    assert done.status == "succeeded"
    assert done.current_node == "draft"
    assert await repo.claim_next("worker-a", NOW) is None


async def test_waiting_human_is_not_claimed(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    waiting = await repo.suspend_human("run-1", claimed.version, "plan_query", "请确认")
    assert waiting.status == "waiting_human"
    assert waiting.attempts == {}
    assert await repo.claim_next("worker-b", NOW) is None
    resumed = await repo.resume("run-1", NOW)
    assert resumed.status == "pending"
    again = await repo.claim_next("worker-b", NOW)
    assert again is not None
    assert again.current_node == "plan_query"


async def test_schedule_retry_can_keep_the_lease(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    held = await repo.schedule_retry(
        run_id="run-1",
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
    assert held.attempts["plan_query"] == 1
    assert await repo.claim_next("worker-b", NOW + timedelta(seconds=1)) is None
