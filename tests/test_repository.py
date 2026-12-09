import asyncio
from datetime import timedelta

import pytest

from automaton.errors import InputConflict, LeaseHeld, VersionConflict
from automaton.models import CONTINUE_AT
from automaton.repository import MemoryRepository
from tests.graphs import CHAIN, GATE
from tests.repository_cases import run_repository_contract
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

    ref = await repo.put_artifact({"query": "asthma"}, "run-1")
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
    with pytest.raises(VersionConflict):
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
        now=NOW,
    )
    assert held.status == "running"
    assert held.worker_id == "worker-a"
    assert held.heartbeat_at == NOW
    assert held.attempts["plan_query"] == 1
    assert await repo.claim_next("worker-b", NOW + timedelta(seconds=1)) is None


async def test_unfinished_run_is_claimed_before_a_later_one(repo: MemoryRepository) -> None:
    await repo.create_run("run-old", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    ref = await repo.put_artifact({"query": "asthma"}, "run-old")
    done = await repo.complete_node(
        run_id="run-old",
        version=claimed.version,
        node_id="plan_query",
        output_ref=ref,
        state=claimed.state,
        attempt=1,
        now=NOW,
        current_node="search_pubmed",
        finished=False,
        release=True,
    )
    assert done.next_run_at == CONTINUE_AT
    await repo.create_run("run-new", CHAIN, INPUT, NOW + timedelta(hours=1))
    nxt = await repo.claim_next("worker-b", NOW + timedelta(hours=1))
    assert nxt is not None
    assert nxt.run_id == "run-old"


async def test_create_run_keeps_the_existing_record(repo: MemoryRepository) -> None:
    created = await repo.create_run("run-1", CHAIN, INPUT, NOW)
    repo._runs["run-1"].version = 4
    repo._runs["run-1"].outputs["plan_query"] = "ref"
    again = await repo.create_run("run-1", CHAIN, INPUT, NOW + timedelta(days=1))
    assert again.version == 4
    assert again.outputs["plan_query"] == "ref"
    assert again.run_id == created.run_id
    with pytest.raises(RuntimeError, match="其他模板"):
        await repo.create_run("run-1", GATE, INPUT, NOW)


async def test_create_run_rejects_a_different_input(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    with pytest.raises(InputConflict):
        await repo.create_run("run-1", CHAIN, {"topic": "other"}, NOW)
    stored = await repo.get_run("run-1")
    assert stored.state.input_payload == INPUT
    assert stored.version == 1


async def test_claim_clears_the_previous_error(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    run = repo._runs["run-1"]
    run.status = "retry_scheduled"
    run.last_error = "down"
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    assert claimed.last_error is None
    assert repo._runs["run-1"].last_error is None


async def test_release_worker_makes_the_run_claimable(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    await repo.release_worker("worker-a")
    stored = await repo.get_run("run-1")
    assert stored.status == "pending"
    assert stored.worker_id is None
    assert stored.heartbeat_at is None
    again = await repo.claim_next("worker-b", NOW)
    assert again is not None
    assert again.run_id == "run-1"


async def test_release_worker_rejects_the_old_version(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    await repo.release_worker("worker-a")
    stored = await repo.get_run("run-1")
    assert stored.version == claimed.version + 1
    assert stored.next_run_at == NOW
    with pytest.raises(VersionConflict):
        await repo.complete_node(
            run_id="run-1",
            version=claimed.version,
            node_id="plan_query",
            output_ref="ref-1",
            state=claimed.state,
            attempt=1,
            now=NOW,
            current_node="search_pubmed",
            finished=False,
            release=False,
        )
    after = await repo.get_run("run-1")
    assert after.status == "pending"
    assert after.worker_id is None
    assert after.version == stored.version


async def test_rewind_rejects_an_active_lease(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    with pytest.raises(LeaseHeld):
        await repo.rewind("run-1", CHAIN, [], NOW)
    stored = await repo.get_run("run-1")
    assert stored.status == "running"
    assert stored.version == claimed.version
    assert stored.worker_id == "worker-a"


async def test_rewind_allows_an_expired_running_lease(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    await repo.expire_lease("run-1", NOW - timedelta(seconds=31))
    rewound = await repo.rewind("run-1", CHAIN, [], NOW)
    assert rewound.status == "pending"
    assert rewound.worker_id is None
    assert rewound.version == claimed.version + 1


async def test_concurrent_claim_next_takes_the_run_once(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    first, second = await asyncio.gather(
        repo.claim_next("worker-a", NOW),
        repo.claim_next("worker-b", NOW),
    )
    claimed = [item for item in (first, second) if item is not None]
    assert len(claimed) == 1
    assert claimed[0].run_id == "run-1"
    stored = await repo.get_run("run-1")
    assert stored.worker_id == claimed[0].worker_id


async def test_memory_repository_matches_the_shared_contract(repo: MemoryRepository) -> None:
    await run_repository_contract(repo)


async def test_delete_run_removes_its_artifacts(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    ref = await repo.put_artifact({"query": "asthma"}, "run-1")
    other = await repo.put_artifact({"query": "kept"}, "run-2")
    await repo.delete_run("run-1")
    with pytest.raises(KeyError):
        await repo.get_run("run-1")
    with pytest.raises(KeyError):
        await repo.get_artifact(ref)
    assert await repo.get_artifact(other) == {"query": "kept"}


async def test_heartbeat_reports_ownership(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    assert await repo.heartbeat("run-1", claimed.version, "worker-a", NOW) is True
    assert (await repo.get_run("run-1")).heartbeat_at == NOW
    assert await repo.heartbeat("run-1", claimed.version, "worker-b", NOW) is False
    assert await repo.heartbeat("run-1", claimed.version - 1, "worker-a", NOW) is False


async def test_release_if_owner_matches_version_and_worker(repo: MemoryRepository) -> None:
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    assert await repo.release_if_owner("run-1", claimed.version - 1, "worker-a") is False
    assert await repo.release_if_owner("run-1", claimed.version, "worker-b") is False
    assert (await repo.get_run("run-1")).status == "running"
    assert await repo.release_if_owner("run-1", claimed.version, "worker-a") is True
    released = await repo.get_run("run-1")
    assert released.status == "pending"
    assert released.worker_id is None
    assert released.version == claimed.version + 1
