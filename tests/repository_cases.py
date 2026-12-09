"""两个仓库都要遵守的契约。不覆盖 PostgreSQL 才有的行锁。"""

from datetime import timedelta

import pytest

from automaton.errors import InputConflict, LeaseHeld, VersionConflict
from tests.graphs import CHAIN
from tests.sample import INPUT, NOW


async def run_repository_contract(repo) -> None:
    await _input_conflict(repo)
    await _claim_not_due(repo)
    await _claim_lease_held(repo)
    await _claim_missing(repo)
    await _rewind_active_lease(repo)
    await _version_conflict(repo)
    await _release_if_owner(repo)
    await _delete_run_removes_artifacts(repo)


async def _input_conflict(repo) -> None:
    run_id = "contract-input"
    try:
        await repo.create_run(run_id, CHAIN, INPUT, NOW)
        with pytest.raises(InputConflict):
            await repo.create_run(run_id, CHAIN, {"topic": "other"}, NOW)
        stored = await repo.get_run(run_id)
        assert stored.state.input_payload == INPUT
        assert stored.version == 1
    finally:
        await repo.delete_run(run_id)


async def _claim_not_due(repo) -> None:
    run_id = "contract-not-due"
    try:
        await repo.create_run(run_id, CHAIN, INPUT, NOW + timedelta(seconds=30))
        missed = await repo.claim_run(run_id, "worker-a", NOW)
        assert missed.status == "not_due"
        assert missed.record is not None
        assert missed.record.status == "pending"
    finally:
        await repo.delete_run(run_id)


async def _claim_lease_held(repo) -> None:
    run_id = "contract-lease"
    try:
        await repo.create_run(run_id, CHAIN, INPUT, NOW)
        claimed = await repo.claim_next("worker-a", NOW)
        assert claimed is not None
        missed = await repo.claim_run(run_id, "worker-b", NOW)
        assert missed.status == "lease_held"
        assert missed.record is not None
        assert missed.record.worker_id == "worker-a"
        assert missed.record.version == claimed.version
    finally:
        await repo.delete_run(run_id)


async def _claim_missing(repo) -> None:
    missed = await repo.claim_run("contract-missing", "worker-a", NOW)
    assert missed.status == "missing"
    assert missed.record is None


async def _rewind_active_lease(repo) -> None:
    run_id = "contract-rewind"
    try:
        await repo.create_run(run_id, CHAIN, INPUT, NOW)
        claimed = await repo.claim_next("worker-a", NOW)
        assert claimed is not None
        with pytest.raises(LeaseHeld):
            await repo.rewind(run_id, CHAIN, [], NOW)
        stored = await repo.get_run(run_id)
        assert stored.version == claimed.version
        assert stored.status == "running"
    finally:
        await repo.delete_run(run_id)


async def _version_conflict(repo) -> None:
    run_id = "contract-version"
    try:
        await repo.create_run(run_id, CHAIN, INPUT, NOW)
        claimed = await repo.claim_next("worker-a", NOW)
        assert claimed is not None
        await repo.release_worker("worker-a")
        with pytest.raises(VersionConflict):
            await repo.complete_node(
                run_id=run_id,
                version=claimed.version,
                node_id="plan_query",
                output_ref="ref-1",
                state=claimed.state,
                attempt=1,
                now=NOW,
                current_node="search_pubmed",
                finished=False,
                release=True,
            )
    finally:
        await repo.delete_run(run_id)


async def _release_if_owner(repo) -> None:
    run_id = "contract-release"
    try:
        await repo.create_run(run_id, CHAIN, INPUT, NOW)
        claimed = await repo.claim_next("worker-a", NOW)
        assert claimed is not None
        assert await repo.release_if_owner(run_id, claimed.version, "worker-b") is False
        assert await repo.release_if_owner(run_id, claimed.version, "worker-a") is True
        stored = await repo.get_run(run_id)
        assert stored.status == "pending"
        assert stored.worker_id is None
        assert await repo.release_if_owner(run_id, stored.version, "worker-a") is False
    finally:
        await repo.delete_run(run_id)


async def _delete_run_removes_artifacts(repo) -> None:
    run_id = "contract-delete"
    ref = await repo.put_artifact({"n": 1}, run_id)
    await repo.create_run(run_id, CHAIN, INPUT, NOW)
    try:
        await repo.delete_run(run_id)
        with pytest.raises(KeyError):
            await repo.get_run(run_id)
        with pytest.raises(KeyError):
            await repo.get_artifact(ref)
    finally:
        await repo.delete_run(run_id)
