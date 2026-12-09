import asyncio
from datetime import timedelta

from automaton.models import OperatorContext
from automaton.repository import MemoryRepository
from automaton.template import NodeSpec, Template
from tests.graphs import CHAIN, PARALLEL_JOIN
from automaton.worker import MAX_ATTEMPTS, advance_once
from tests.sample import NOW, INPUT


def counting_operators() -> tuple[dict, dict[str, int]]:
    calls = {"plan_pubmed_query": 0, "search_pubmed": 0, "draft_section": 0}

    async def plan(ctx: OperatorContext) -> dict:
        calls["plan_pubmed_query"] += 1
        return {"query": "asthma AND child"}

    async def search(ctx: OperatorContext) -> dict:
        calls["search_pubmed"] += 1
        assert ctx.ports["query_ref"]["query"] == "asthma AND child"
        return {"articles": [{"pmid": "1", "title": "t", "abstract": "a", "year": "2024"}]}

    async def draft(ctx: OperatorContext) -> dict:
        calls["draft_section"] += 1
        return {"markdown": "正文"}

    operators = {
        "plan_pubmed_query": plan,
        "search_pubmed": search,
        "draft_section": draft,
    }
    return operators, calls


async def test_advances_in_template_order() -> None:
    repo = MemoryRepository()
    operators, calls = counting_operators()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    outputs: list[str] = []
    for _ in range(3):
        done = await advance_once(repo, CHAIN, operators, "worker-a", NOW)
        assert done is not None
        outputs = list(done.outputs)
    assert outputs == ["plan_query", "search_pubmed", "draft"]
    assert calls == {"plan_pubmed_query": 1, "search_pubmed": 1, "draft_section": 1}
    final = await repo.get_run("run-1")
    assert final.status == "succeeded"
    assert final.state.ports["query_ref"]
    assert final.state.ports["articles_ref"]
    assert final.state.ports["draft_ref"]
    assert await repo.get_artifact(final.state.ports["draft_ref"]) == {"markdown": "正文"}


async def test_restart_does_not_repeat_succeeded_operator() -> None:
    repo = MemoryRepository()
    operators, calls = counting_operators()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    first = await advance_once(repo, CHAIN, operators, "worker-a", NOW)
    assert first is not None
    assert calls["plan_pubmed_query"] == 1
    await advance_once(repo, CHAIN, operators, "worker-b", NOW)
    await advance_once(repo, CHAIN, operators, "worker-b", NOW)
    assert calls["plan_pubmed_query"] == 1
    assert (await repo.get_run("run-1")).status == "succeeded"


async def test_crash_before_checkpoint_reruns_the_whole_node() -> None:
    repo = MemoryRepository()
    calls = {"n": 0}

    async def flaky(ctx: OperatorContext) -> dict:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("worker killed")
        return {"query": "asthma"}

    operators = {
        "plan_pubmed_query": flaky,
        "search_pubmed": flaky,
        "draft_section": flaky,
    }
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    failed = await advance_once(
        repo, CHAIN, operators, "worker-a", NOW, clock=lambda: NOW
    )
    assert failed is not None
    assert failed.status == "retry_scheduled"
    assert calls["n"] == 1
    later = NOW + timedelta(seconds=1)
    second = await advance_once(
        repo, CHAIN, operators, "worker-b", later, clock=lambda: later
    )
    assert second is not None
    assert second.current_node == "search_pubmed"
    assert calls["n"] == 2
    assert second.attempts["plan_query"] == 2


async def test_third_failure_marks_run_failed() -> None:
    repo = MemoryRepository()
    calls = {"n": 0}

    async def always_down(ctx: OperatorContext) -> dict:
        calls["n"] += 1
        raise RuntimeError("down")

    operators = {
        "plan_pubmed_query": always_down,
        "search_pubmed": always_down,
        "draft_section": always_down,
    }
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    moment = NOW
    for _ in range(MAX_ATTEMPTS):
        stepped = await advance_once(repo, CHAIN, operators, "worker-a", moment)
        assert stepped is not None
        moment = stepped.next_run_at
    final = await repo.get_run("run-1")
    assert final.status == "failed"
    assert calls["n"] == MAX_ATTEMPTS
    assert await advance_once(repo, CHAIN, operators, "worker-a", moment) is None


async def test_completed_run_is_marked_succeeded_and_not_reclaimed() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    stored = repo._runs["run-1"]
    for node in CHAIN.nodes:
        stored.outputs[node.node_id] = f"ref-{node.node_id}"

    done = await advance_once(repo, CHAIN, {}, "worker-a", NOW)

    assert done is not None
    assert done.status == "succeeded"
    assert done.worker_id is None
    assert done.heartbeat_at is None
    assert await advance_once(repo, CHAIN, {}, "worker-b", NOW) is None


async def test_missing_operator_fails_without_calling_others() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", PARALLEL_JOIN, INPUT, NOW)
    calls: list[str] = []

    async def right(ctx: OperatorContext) -> dict:
        calls.append("right")
        return {"side": "right"}

    failed = await advance_once(repo, PARALLEL_JOIN, {"right": right}, "worker-a", NOW)

    assert failed is not None
    assert failed.status == "failed"
    assert failed.last_error == "缺少算子 left"
    assert calls == []


async def test_heartbeat_failure_still_persists_the_operator_result(monkeypatch) -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)

    parked = False
    slept: list[float] = []

    async def paced(seconds: float) -> None:
        slept.append(seconds)
        nonlocal parked
        if not parked:
            parked = True
            return None
        await asyncio.Event().wait()

    async def boom(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("heartbeat down")

    monkeypatch.setattr("automaton.worker.asyncio.sleep", paced)
    repo.heartbeat = boom  # type: ignore[method-assign]

    async def plan(ctx: OperatorContext) -> dict:
        return {"query": "asthma"}

    done = await advance_once(
        repo,
        CHAIN,
        {
            "plan_pubmed_query": plan,
            "search_pubmed": plan,
            "draft_section": plan,
        },
        "worker-a",
        NOW,
        heartbeat_interval=4,
    )

    assert slept[0] == 4
    assert done is not None
    assert done.status == "pending"
    assert done.outputs["plan_query"]
    stored = await repo.get_artifact(done.outputs["plan_query"])
    assert stored == {"query": "asthma"}


async def test_transaction_flag_stays_on_the_task() -> None:
    repo = MemoryRepository()
    seen: dict[str, bool] = {}

    async def hold() -> None:
        repo._enter_tx()
        await asyncio.sleep(0)
        seen["hold"] = repo.in_transaction
        repo._exit_tx()

    async def other() -> None:
        await asyncio.sleep(0)
        seen["other"] = repo.in_transaction

    await asyncio.gather(hold(), other())
    assert seen == {"hold": True, "other": False}


async def test_first_failure_can_end_the_run() -> None:
    repo = MemoryRepository()

    async def always_down(ctx: OperatorContext) -> dict:
        raise RuntimeError("down")

    operators = {
        "plan_pubmed_query": always_down,
        "search_pubmed": always_down,
        "draft_section": always_down,
    }
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    failed = await advance_once(
        repo, CHAIN, operators, "worker-a", NOW, max_attempts=1
    )
    assert failed is not None
    assert failed.status == "failed"
    assert failed.attempts["plan_query"] == 1
    assert await advance_once(repo, CHAIN, operators, "worker-a", NOW, max_attempts=1) is None


async def test_operator_does_not_see_a_sibling_port() -> None:
    repo = MemoryRepository()
    template = Template(
        template_id="sibling.ports",
        version="0.1.0",
        entry="left",
        nodes=[
            NodeSpec(node_id="left", operator="left", output_field="left_ref"),
            NodeSpec(node_id="right", operator="right", output_field="right_ref"),
            NodeSpec(
                node_id="mid",
                operator="mid",
                output_field="mid_ref",
                dependencies=["left"],
            ),
            NodeSpec(
                node_id="follow",
                operator="follow",
                output_field="follow_ref",
                dependencies=["mid"],
            ),
        ],
    )
    seen: dict[str, dict] = {}

    async def left(ctx: OperatorContext) -> dict:
        return {"side": "left"}

    async def right(ctx: OperatorContext) -> dict:
        return {"side": "right"}

    async def mid(ctx: OperatorContext) -> dict:
        return {"via": "left"}

    async def follow(ctx: OperatorContext) -> dict:
        seen["ports"] = dict(ctx.ports)
        return {"joined": True}

    operators = {"left": left, "right": right, "mid": mid, "follow": follow}
    await repo.create_run("run-1", template, INPUT, NOW)
    for _ in range(3):
        done = await advance_once(repo, template, operators, "worker-a", NOW)
        assert done is not None
    assert set(done.outputs) == {"left", "right", "mid", "follow"}
    assert set(seen["ports"]) == {"left_ref", "mid_ref"}
    assert seen["ports"]["left_ref"] == {"side": "left"}


async def test_two_runs_advance_together() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    await repo.create_run("run-2", CHAIN, INPUT, NOW)

    async def plan(ctx: OperatorContext) -> dict:
        await asyncio.sleep(0)
        return {"query": "asthma"}

    operators = {
        "plan_pubmed_query": plan,
        "search_pubmed": plan,
        "draft_section": plan,
    }
    first, second = await asyncio.gather(
        advance_once(repo, CHAIN, operators, "worker-a", NOW),
        advance_once(repo, CHAIN, operators, "worker-b", NOW),
    )
    assert first is not None and second is not None
    assert {first.run_id, second.run_id} == {"run-1", "run-2"}
    assert first.outputs["plan_query"]
    assert second.outputs["plan_query"]
