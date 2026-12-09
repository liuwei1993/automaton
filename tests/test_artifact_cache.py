from automaton.postgres import PostgresRepository


async def test_artifact_reads_hit_the_process_cache() -> None:
    repo = PostgresRepository("postgresql://example")
    calls = {"n": 0}

    async def fetchrow(sql: str, *args: object):
        calls["n"] += 1
        return {"payload": {"items": [{"n": 1}]}, "run_id": "run-1"}

    repo._fetchrow = fetchrow  # type: ignore[method-assign]
    first = await repo.get_artifact("artifact-1")
    second = await repo.get_artifact("artifact-1")
    assert first == {"items": [{"n": 1}]}
    assert second == {"items": [{"n": 1}]}
    assert calls["n"] == 1
    first["items"][0]["n"] = 9
    assert (await repo.get_artifact("artifact-1"))["items"][0]["n"] == 1


async def test_delete_run_drops_cached_artifacts() -> None:
    repo = PostgresRepository("postgresql://example")
    repo._remember_artifact("artifact-1", "run-1", {"n": 1})
    repo._remember_artifact("artifact-2", "run-2", {"n": 2})

    async def write(conn: object) -> None:
        return None

    repo._with_connection = write  # type: ignore[method-assign]
    await repo.delete_run("run-1")
    assert "artifact-1" not in repo._artifact_cache
    assert "artifact-2" in repo._artifact_cache
