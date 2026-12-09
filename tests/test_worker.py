import asyncio
import inspect
from datetime import timedelta

import pytest

from automaton.errors import (
    HeartbeatIntervalError,
    LeaseLost,
    NotClaimed,
    RunCancelled,
    TerminalFailure,
)
from automaton.models import NodeOutput, OperatorContext
from automaton.repository import MemoryRepository
from automaton.template import NodeSpec, Template
from tests.graphs import CHAIN, PARALLEL_JOIN
from automaton.worker import MAX_ATTEMPTS, RunHooks, advance_once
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
    assert "max_attempts" not in inspect.signature(advance_once).parameters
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

    parked = await advance_once(repo, PARALLEL_JOIN, {"right": right}, "worker-a", NOW)

    assert parked is not None
    assert parked.status == "pending"
    assert parked.last_error == "缺少算子 left"
    assert parked.attempts == {}
    assert calls == []


def _operators_blocking_on_event() -> dict:
    async def plan(ctx: OperatorContext) -> dict:
        await asyncio.Event().wait()
        return {"query": "asthma"}

    return {
        "plan_pubmed_query": plan,
        "search_pubmed": plan,
        "draft_section": plan,
    }


def _patch_first_sleep(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    slept: list[float] = []
    parked = False

    async def paced(seconds: float) -> None:
        nonlocal parked
        slept.append(seconds)
        if not parked:
            parked = True
            return None
        await asyncio.Event().wait()

    monkeypatch.setattr("automaton.worker.asyncio.sleep", paced)
    return slept


async def test_heartbeat_transport_failure_releases_without_persisting(monkeypatch) -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    slept = _patch_first_sleep(monkeypatch)

    async def boom(*_args: object, **_kwargs: object) -> bool:
        raise RuntimeError("heartbeat down")

    repo.heartbeat = boom  # type: ignore[method-assign]
    lost: list[tuple[str, bool]] = []

    class Spy(RunHooks):
        async def on_lease_lost(self, run_id: str, released: bool) -> None:
            lost.append((run_id, released))

    with pytest.raises(LeaseLost) as caught:
        await advance_once(
            repo,
            CHAIN,
            _operators_blocking_on_event(),
            "worker-a",
            NOW,
            heartbeat_interval=4,
            hooks=Spy(),
        )

    assert slept[0] == 4
    assert lost == [("run-1", True)]
    assert caught.value.released is True
    assert caught.value.run_id == "run-1"
    stored = await repo.get_run("run-1")
    assert stored.status == "pending"
    assert stored.worker_id is None
    assert stored.outputs == {}


async def test_stolen_lease_is_not_released(monkeypatch) -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    _patch_first_sleep(monkeypatch)
    seen: dict[str, asyncio.Event] = {}

    async def plan(ctx: OperatorContext) -> dict:
        seen["stop"] = ctx.stop
        await ctx.stop.wait()
        return {"query": "asthma"}

    async def stolen(run_id: str, version: int, worker_id: str, now: object) -> bool:
        run = repo._runs[run_id]
        run.worker_id = "worker-b"
        run.version += 1
        return False

    repo.heartbeat = stolen  # type: ignore[method-assign]
    with pytest.raises(LeaseLost) as caught:
        await advance_once(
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

    assert caught.value.released is False
    assert seen["stop"].is_set() is True
    stored = await repo.get_run("run-1")
    assert stored.status == "running"
    assert stored.worker_id == "worker-b"
    assert stored.outputs == {}


async def test_persist_error_releases_the_lease_and_keeps_earlier_nodes() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", PARALLEL_JOIN, INPUT, NOW)
    calls = {"n": 0}
    original = repo.put_artifact

    async def flaky(payload: dict, run_id: str) -> str:
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("disk full")
        return await original(payload, run_id)

    repo.put_artifact = flaky  # type: ignore[method-assign]

    async def left(ctx: OperatorContext) -> dict:
        return {"side": "left"}

    async def right(ctx: OperatorContext) -> dict:
        return {"side": "right"}

    with pytest.raises(RuntimeError, match="disk full"):
        await advance_once(
            repo,
            PARALLEL_JOIN,
            {"left": left, "right": right},
            "worker-a",
            NOW,
        )

    stored = await repo.get_run("run-1")
    assert stored.status == "pending"
    assert stored.worker_id is None
    assert set(stored.outputs) == {"left"}
    artifact = await repo.get_artifact(stored.outputs["left"])
    assert artifact == {"side": "left"}


async def test_terminal_failure_keeps_the_lease_when_the_clock_moves_past_it() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", PARALLEL_JOIN, INPUT, NOW)
    later = NOW + timedelta(seconds=40)
    stolen: list[object] = []

    class Probe(RunHooks):
        async def on_node_finished(self, record, node_id: str) -> None:
            stolen.append(await repo.claim_next("worker-b", later))

    async def left(ctx: OperatorContext) -> dict:
        return {"side": "left"}

    async def right(ctx: OperatorContext) -> dict:
        raise TerminalFailure("right removed")

    failed = await advance_once(
        repo,
        PARALLEL_JOIN,
        {"left": left, "right": right},
        "worker-a",
        NOW,
        clock=lambda: later,
        hooks=Probe(),
    )
    assert stolen == [None]
    assert failed is not None
    assert failed.status == "failed"
    assert failed.last_error == "right removed"
    assert "left" in failed.outputs
    assert failed.worker_id is None


async def test_failing_finish_hook_releases_the_checkpoint_version() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", PARALLEL_JOIN, INPUT, NOW)

    class Boom(RunHooks):
        async def on_node_finished(self, record, node_id: str) -> None:
            raise RuntimeError("hook down")

    async def left(ctx: OperatorContext) -> dict:
        return {"side": "left"}

    async def right(ctx: OperatorContext) -> dict:
        return {"side": "right"}

    with pytest.raises(RuntimeError, match="hook down"):
        await advance_once(
            repo,
            PARALLEL_JOIN,
            {"left": left, "right": right},
            "worker-a",
            NOW,
            hooks=Boom(),
        )
    stored = await repo.get_run("run-1")
    assert stored.status == "pending"
    assert stored.worker_id is None
    assert "left" in stored.outputs
    assert "right" not in stored.outputs


async def test_hooks_observe_a_finished_node_and_a_persist_error() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", PARALLEL_JOIN, INPUT, NOW)
    calls = {"n": 0}
    original = repo.put_artifact

    class Spy(RunHooks):
        def __init__(self) -> None:
            self.finished: list[str] = []
            self.errors: list[BaseException] = []

        async def on_node_finished(self, record, node_id: str) -> None:
            self.finished.append(node_id)

        async def on_persist_error(self, run_id: str, error: BaseException) -> None:
            self.errors.append(error)

    async def flaky(payload: dict, run_id: str) -> str:
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("disk full")
        return await original(payload, run_id)

    repo.put_artifact = flaky  # type: ignore[method-assign]
    spy = Spy()

    async def left(ctx: OperatorContext) -> dict:
        return {"side": "left"}

    async def right(ctx: OperatorContext) -> dict:
        return {"side": "right"}

    with pytest.raises(RuntimeError, match="disk full"):
        await advance_once(
            repo,
            PARALLEL_JOIN,
            {"left": left, "right": right},
            "worker-a",
            NOW,
            hooks=spy,
        )
    assert spy.finished == ["left"]
    assert len(spy.errors) == 1
    assert str(spy.errors[0]) == "disk full"


async def test_max_parallel_runs_ready_nodes_one_at_a_time() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", PARALLEL_JOIN, INPUT, NOW)
    order: list[str] = []

    async def left(ctx: OperatorContext) -> dict:
        order.append("left-start")
        await asyncio.sleep(0)
        order.append("left-end")
        return {"side": "left"}

    async def right(ctx: OperatorContext) -> dict:
        order.append("right-start")
        order.append("right-end")
        return {"side": "right"}

    done = await advance_once(
        repo,
        PARALLEL_JOIN,
        {"left": left, "right": right},
        "worker-a",
        NOW,
        max_parallel=1,
    )
    assert done is not None
    assert set(done.outputs) == {"left", "right"}
    assert order == ["left-start", "left-end", "right-start", "right-end"]


async def test_heartbeat_uses_the_schedule_clock(monkeypatch) -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    mark = NOW + timedelta(hours=3)
    seen: dict[str, object] = {}
    proceed = asyncio.Event()

    async def paced(seconds: float) -> None:
        if not seen.get("slept"):
            seen["slept"] = True
            return None
        await asyncio.Event().wait()

    async def capture(run_id: str, version: int, worker_id: str, now: object) -> bool:
        seen["now"] = now
        proceed.set()
        return True

    monkeypatch.setattr("automaton.worker.asyncio.sleep", paced)
    repo.heartbeat = capture  # type: ignore[method-assign]

    async def plan(ctx: OperatorContext) -> dict:
        await proceed.wait()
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
        clock=lambda: mark,
        heartbeat_interval=4,
    )
    assert seen["now"] == mark
    assert done is not None
    assert done.outputs["plan_query"]


async def test_heartbeat_interval_must_be_shorter_than_half_the_lease() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    with pytest.raises(HeartbeatIntervalError):
        await advance_once(
            repo,
            CHAIN,
            {},
            "worker-a",
            NOW,
            heartbeat_interval=repo.lease.total_seconds(),
        )
    stored = await repo.get_run("run-1")
    assert stored.status == "pending"
    assert stored.worker_id is None
    assert stored.version == 1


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
    template = CHAIN.model_copy(
        update={
            "nodes": [
                node.model_copy(update={"max_attempts": 1})
                if node.node_id == "plan_query"
                else node
                for node in CHAIN.nodes
            ]
        }
    )
    await repo.create_run("run-1", template, INPUT, NOW)
    failed = await advance_once(repo, template, operators, "worker-a", NOW)
    assert failed is not None
    assert failed.status == "failed"
    assert failed.attempts["plan_query"] == 1
    assert await advance_once(repo, template, operators, "worker-a", NOW) is None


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


def _repeat_template(*nodes: NodeSpec, template_id: str = "repeat.demo") -> Template:
    return Template(
        template_id=template_id,
        version="1",
        entry=nodes[0].node_id,
        nodes=list(nodes),
    )


def _research_node(**overrides: object) -> NodeSpec:
    fields: dict[str, object] = {
        "node_id": "research",
        "operator": "research_group",
        "output_field": "research_ref",
        "repeat_over": "groups",
    }
    fields.update(overrides)
    return NodeSpec(**fields)  # type: ignore[arg-type]


async def test_repeat_resumes_at_the_next_item() -> None:
    repo = MemoryRepository()
    template = _repeat_template(_research_node())
    seen: list[tuple[int | None, object, list]] = []

    async def research(ctx: OperatorContext) -> dict:
        seen.append((ctx.index, ctx.item, [item["n"] for item in ctx.previous]))
        return {"n": ctx.index, "item": ctx.item}

    operators = {"research_group": research}
    await repo.create_run("run-1", template, {"groups": ["a", "b", "c"]}, NOW)
    first = await advance_once(repo, template, operators, "worker-a", NOW)
    second = await advance_once(repo, template, operators, "worker-a", NOW)
    assert first is not None and second is not None
    assert "research" not in second.outputs
    assert len(second.steps["research"]) == 2
    third = await advance_once(repo, template, operators, "worker-b", NOW)
    assert third is not None
    assert [item[0] for item in seen] == [0, 1, 2]
    assert seen[2] == (2, "c", [0, 1])
    assert third.status == "succeeded"
    assert len((await repo.get_artifact(third.outputs["research"]))["items"]) == 3


async def test_repeat_failure_does_not_rerun_finished_items() -> None:
    repo = MemoryRepository()
    template = _repeat_template(_research_node())
    counts = {0: 0, 1: 0}

    async def research(ctx: OperatorContext) -> dict:
        assert ctx.index is not None
        counts[ctx.index] += 1
        if ctx.index == 1 and counts[1] == 1:
            raise RuntimeError("boom")
        return {"n": ctx.index}

    operators = {"research_group": research}
    await repo.create_run("run-1", template, {"groups": ["a", "b"]}, NOW)
    moment = NOW
    stepped = await advance_once(repo, template, operators, "worker-a", moment, clock=lambda: moment)
    assert stepped is not None and stepped.status == "pending"
    failed = await advance_once(
        repo, template, operators, "worker-a", moment, clock=lambda: moment
    )
    assert failed is not None and failed.status == "retry_scheduled"
    assert failed.current_node == "research"
    assert failed.attempts["research#1"] == 1
    moment = failed.next_run_at
    resumed = await advance_once(
        repo, template, operators, "worker-b", moment, clock=lambda: moment
    )
    assert resumed is not None and resumed.status == "succeeded"
    assert counts == {0: 1, 1: 2}


async def test_unlimited_attempts_stay_retryable() -> None:
    repo = MemoryRepository()
    template = _repeat_template(_research_node(max_attempts=None))

    async def research(ctx: OperatorContext) -> dict:
        raise RuntimeError("down")

    await repo.create_run("run-1", template, {"groups": ["a"]}, NOW)
    moment = NOW
    record = None
    for _ in range(4):
        record = await advance_once(
            repo,
            template,
            {"research_group": research},
            "worker-a",
            moment,
            clock=lambda current=moment: current,
        )
        assert record is not None
        assert record.status == "retry_scheduled"
        moment = record.next_run_at
    assert record is not None
    assert record.attempts["research#0"] == 4


async def test_terminal_failure_stops_on_the_first_attempt() -> None:
    repo = MemoryRepository()
    template = _repeat_template(_research_node())

    async def research(ctx: OperatorContext) -> dict:
        raise TerminalFailure("节已删除")

    await repo.create_run("run-1", template, {"groups": ["a"]}, NOW)
    failed = await advance_once(repo, template, {"research_group": research}, "worker-a", NOW)
    assert failed is not None
    assert failed.status == "failed"
    assert failed.last_error == "节已删除"
    assert await advance_once(repo, template, {"research_group": research}, "worker-a", NOW) is None


async def test_cancel_pending_run_is_not_claimed() -> None:
    repo = MemoryRepository()
    template = _repeat_template(_research_node())
    await repo.create_run("run-1", template, {"groups": ["a"]}, NOW)
    cancelled = await repo.cancel("run-1")
    assert cancelled.status == "cancelled"
    again = await repo.cancel("run-1")
    assert again.status == "cancelled"
    assert await advance_once(repo, template, {}, "worker-a", NOW) is None


async def test_cancel_during_step_discards_the_uncommitted_item() -> None:
    repo = MemoryRepository()
    template = _repeat_template(_research_node())

    async def research(ctx: OperatorContext) -> dict:
        await repo.cancel("run-1")
        return {"n": ctx.index}

    await repo.create_run("run-1", template, {"groups": ["a"]}, NOW)
    stopped = await advance_once(
        repo, template, {"research_group": research}, "worker-a", NOW
    )
    assert stopped is not None
    assert stopped.status == "cancelled"
    assert stopped.steps == {}


async def test_succeeded_run_cannot_be_cancelled() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    stored = repo._runs["run-1"]
    stored.status = "succeeded"
    with pytest.raises(RuntimeError, match="不能取消"):
        await repo.cancel("run-1")


async def test_rewind_drops_downstream_steps() -> None:
    repo = MemoryRepository()
    template = _repeat_template(
        _research_node(),
        NodeSpec(
            node_id="write",
            operator="write_unit",
            output_field="write_ref",
            repeat_over="units",
            dependencies=["research"],
        ),
    )

    async def research(ctx: OperatorContext) -> dict:
        return {"n": ctx.index}

    async def write(ctx: OperatorContext) -> dict:
        return {"body": ctx.item}

    operators = {"research_group": research, "write_unit": write}
    await repo.create_run("run-1", template, {"groups": ["g"], "units": ["u0", "u1"]}, NOW)
    await advance_once(repo, template, operators, "worker-a", NOW)
    partial = await advance_once(repo, template, operators, "worker-a", NOW)
    assert partial is not None
    assert "write#0" in partial.attempts
    rewound = await repo.rewind("run-1", template, ["research"], NOW)
    assert "write" not in rewound.steps
    assert "write#0" not in rewound.attempts
    assert rewound.steps["research"]
    assert "research#0" in rewound.attempts


async def test_empty_repeat_completes_without_calling_the_operator() -> None:
    repo = MemoryRepository()
    template = _repeat_template(
        _research_node(),
        NodeSpec(
            node_id="write",
            operator="write_unit",
            output_field="write_ref",
            repeat_over="units",
            dependencies=["research"],
        ),
    )
    called: list[str] = []

    async def research(ctx: OperatorContext) -> dict:
        called.append("research")
        return {}

    async def write(ctx: OperatorContext) -> dict:
        called.append("write")
        return {"body": ctx.item}

    operators = {"research_group": research, "write_unit": write}
    await repo.create_run("run-1", template, {"groups": [], "units": ["u"]}, NOW)
    opened = await advance_once(repo, template, operators, "worker-a", NOW)
    assert opened is not None
    assert "research" in opened.outputs
    assert called == []
    written = await advance_once(repo, template, operators, "worker-a", NOW)
    assert written is not None
    assert written.status == "succeeded"
    assert called == ["write"]


async def test_repeat_field_must_be_a_list() -> None:
    repo = MemoryRepository()
    template = _repeat_template(_research_node())
    await repo.create_run("run-1", template, {"groups": "nope"}, NOW)
    failed = await advance_once(repo, template, {}, "worker-a", NOW)
    assert failed is not None
    assert failed.status == "failed"
    assert "research" in (failed.last_error or "")
    assert "groups" in (failed.last_error or "")


async def test_run_id_claims_only_that_run() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-early", CHAIN, {"who": "early"}, NOW)
    await repo.create_run("run-late", CHAIN, {"who": "late"}, NOW)
    seen: list[str] = []

    async def plan(ctx: OperatorContext) -> dict:
        seen.append(ctx.input_payload["who"])
        return {"query": "asthma"}

    operators = {
        "plan_pubmed_query": plan,
        "search_pubmed": plan,
        "draft_section": plan,
    }
    stepped = await advance_once(
        repo, CHAIN, operators, "worker-a", NOW, run_id="run-late"
    )
    assert stepped is not None
    assert stepped.run_id == "run-late"
    assert seen == ["late"]
    early = await repo.get_run("run-early")
    assert early.status == "pending"
    assert early.outputs == {}


async def test_run_id_waits_until_retry_is_due() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW + timedelta(seconds=30))
    called = {"n": 0}

    async def plan(ctx: OperatorContext) -> dict:
        called["n"] += 1
        return {"query": "asthma"}

    with pytest.raises(NotClaimed) as caught:
        await advance_once(
            repo,
            CHAIN,
            {"plan_pubmed_query": plan, "search_pubmed": plan, "draft_section": plan},
            "worker-a",
            NOW,
            run_id="run-1",
        )
    assert caught.value.status == "not_due"
    assert caught.value.record is not None
    assert caught.value.record.status == "pending"
    assert caught.value.record.outputs == {}
    assert called["n"] == 0


async def test_run_id_reports_a_held_lease() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    claimed = await repo.claim_next("worker-a", NOW)
    assert claimed is not None
    called = {"n": 0}

    async def plan(ctx: OperatorContext) -> dict:
        called["n"] += 1
        return {"query": "asthma"}

    with pytest.raises(NotClaimed) as caught:
        await advance_once(
            repo,
            CHAIN,
            {"plan_pubmed_query": plan, "search_pubmed": plan, "draft_section": plan},
            "worker-b",
            NOW,
            run_id="run-1",
        )
    assert caught.value.status == "lease_held"
    assert caught.value.record is not None
    assert caught.value.record.worker_id == "worker-a"
    assert called["n"] == 0


async def test_run_id_reports_a_missing_run() -> None:
    repo = MemoryRepository()
    with pytest.raises(NotClaimed) as caught:
        await advance_once(repo, CHAIN, {}, "worker-a", NOW, run_id="missing")
    assert caught.value.status == "missing"
    assert caught.value.record is None


async def test_run_id_reports_an_inactive_run() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    await repo.cancel("run-1")
    with pytest.raises(NotClaimed) as caught:
        await advance_once(repo, CHAIN, {}, "worker-a", NOW, run_id="run-1")
    assert caught.value.status == "inactive"
    assert caught.value.record is not None
    assert caught.value.record.status == "cancelled"


async def test_finish_repeat_skips_remaining_items() -> None:
    repo = MemoryRepository()
    template = _repeat_template(_research_node())
    called: list[int] = []

    async def research(ctx: OperatorContext) -> dict:
        assert ctx.index is not None
        called.append(ctx.index)
        return {"n": ctx.index, "finish_repeat": True}

    await repo.create_run("run-1", template, {"groups": ["a", "b", "c"]}, NOW)
    done = await advance_once(repo, template, {"research_group": research}, "worker-a", NOW)
    assert done is not None
    assert done.status == "succeeded"
    assert called == [0]
    items = (await repo.get_artifact(done.outputs["research"]))["items"]
    assert items == [{"n": 0}]


async def test_node_output_finishes_repeat_without_a_control_key() -> None:
    repo = MemoryRepository()
    template = _repeat_template(_research_node())

    async def research(ctx: OperatorContext) -> NodeOutput:
        assert ctx.index is not None
        return NodeOutput(payload={"n": ctx.index}, finish_repeat=True)

    await repo.create_run("run-1", template, {"groups": ["a", "b"]}, NOW)
    done = await advance_once(repo, template, {"research_group": research}, "worker-a", NOW)
    assert done is not None
    assert done.status == "succeeded"
    items = (await repo.get_artifact(done.outputs["research"]))["items"]
    assert items == [{"n": 0}]


async def test_operator_result_must_be_a_dict_or_node_output() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)

    async def plan(ctx: OperatorContext) -> dict:
        return "nope"  # type: ignore[return-value]

    with pytest.raises(TypeError, match="NodeOutput"):
        await advance_once(
            repo,
            CHAIN,
            {"plan_pubmed_query": plan, "search_pubmed": plan, "draft_section": plan},
            "worker-a",
            NOW,
        )
    stored = await repo.get_run("run-1")
    assert stored.status == "pending"
    assert stored.worker_id is None
    assert stored.outputs == {}


async def test_run_cancelled_signal_is_terminal() -> None:
    repo = MemoryRepository()
    template = _repeat_template(_research_node())

    async def research(ctx: OperatorContext) -> dict:
        raise RunCancelled("停止写作")

    await repo.create_run("run-1", template, {"groups": ["a"]}, NOW)
    stopped = await advance_once(repo, template, {"research_group": research}, "worker-a", NOW)
    assert stopped is not None
    assert stopped.status == "cancelled"
    assert await advance_once(repo, template, {"research_group": research}, "worker-a", NOW) is None
