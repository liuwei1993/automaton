from datetime import timedelta

import pytest

from automaton.errors import HumanInterventionRequired, RunCancelled, TerminalFailure
from automaton.models import OperatorContext
from automaton.repository import MemoryRepository
from automaton.template import NodeSpec, Template
from tests.graphs import CHAIN, PARALLEL_JOIN
from automaton.worker import advance_once
from tests.sample import NOW, INPUT


def _parallel_operators(calls: dict[str, int], *, fail_right: bool = False, hitl_right: bool = False) -> dict:
    async def left(ctx: OperatorContext) -> dict:
        calls["left"] += 1
        return {"side": "left"}

    async def right(ctx: OperatorContext) -> dict:
        calls["right"] += 1
        if hitl_right and calls["right"] == 1:
            raise HumanInterventionRequired("请确认右侧")
        if fail_right and calls["right"] == 1:
            raise RuntimeError("right down")
        return {"side": "right"}

    async def join(ctx: OperatorContext) -> dict:
        calls["join"] += 1
        return {"joined": True}

    return {"left": left, "right": right, "join": join}


async def test_parallel_roots_then_join_once() -> None:
    repo = MemoryRepository()
    calls = {"left": 0, "right": 0, "join": 0}
    await repo.create_run("run-1", PARALLEL_JOIN, INPUT, NOW)
    first = await advance_once(repo, PARALLEL_JOIN, _parallel_operators(calls), "worker-a", NOW)
    assert first is not None
    assert set(first.outputs) == {"left", "right"}
    assert calls == {"left": 1, "right": 1, "join": 0}
    second = await advance_once(repo, PARALLEL_JOIN, _parallel_operators(calls), "worker-a", NOW)
    assert second is not None
    assert second.status == "succeeded"
    assert calls["join"] == 1
    assert await advance_once(repo, PARALLEL_JOIN, _parallel_operators(calls), "worker-a", NOW) is None
    assert calls == {"left": 1, "right": 1, "join": 1}


async def test_failed_parallel_node_does_not_rerun_sibling() -> None:
    repo = MemoryRepository()
    calls = {"left": 0, "right": 0, "join": 0}
    operators = _parallel_operators(calls, fail_right=True)
    await repo.create_run("run-1", PARALLEL_JOIN, INPUT, NOW)
    first = await advance_once(
        repo, PARALLEL_JOIN, operators, "worker-a", NOW, clock=lambda: NOW
    )
    assert first is not None
    assert first.status == "retry_scheduled"
    assert "left" in first.outputs
    assert "right" not in first.outputs
    later = NOW + timedelta(seconds=1)
    second = await advance_once(
        repo, PARALLEL_JOIN, operators, "worker-a", later, clock=lambda: later
    )
    assert second is not None
    assert set(second.outputs) == {"left", "right"}
    assert calls["left"] == 1
    assert calls["right"] == 2
    assert calls["join"] == 0


async def test_terminal_failure_keeps_successful_sibling() -> None:
    repo = MemoryRepository()
    calls = {"left": 0, "right": 0, "join": 0}

    async def left(ctx: OperatorContext) -> dict:
        calls["left"] += 1
        return {"side": "left"}

    async def right(ctx: OperatorContext) -> dict:
        calls["right"] += 1
        raise TerminalFailure("right removed")

    async def join(ctx: OperatorContext) -> dict:
        calls["join"] += 1
        return {"joined": True}

    operators = {"left": left, "right": right, "join": join}
    await repo.create_run("run-1", PARALLEL_JOIN, INPUT, NOW)
    failed = await advance_once(repo, PARALLEL_JOIN, operators, "worker-a", NOW)
    assert failed is not None
    assert failed.status == "failed"
    assert failed.last_error == "right removed"
    assert "left" in failed.outputs
    assert "right" not in failed.outputs
    assert await advance_once(repo, PARALLEL_JOIN, operators, "worker-a", NOW) is None
    assert calls == {"left": 1, "right": 1, "join": 0}


async def test_cancel_keeps_successful_sibling() -> None:
    repo = MemoryRepository()
    calls = {"left": 0, "right": 0, "join": 0}

    async def left(ctx: OperatorContext) -> dict:
        calls["left"] += 1
        return {"side": "left"}

    async def right(ctx: OperatorContext) -> dict:
        calls["right"] += 1
        raise RunCancelled("停止")

    async def join(ctx: OperatorContext) -> dict:
        calls["join"] += 1
        return {"joined": True}

    operators = {"left": left, "right": right, "join": join}
    await repo.create_run("run-1", PARALLEL_JOIN, INPUT, NOW)
    stopped = await advance_once(repo, PARALLEL_JOIN, operators, "worker-a", NOW)
    assert stopped is not None
    assert stopped.status == "cancelled"
    assert "left" in stopped.outputs
    assert "right" not in stopped.outputs
    assert await advance_once(repo, PARALLEL_JOIN, operators, "worker-a", NOW) is None
    assert calls["left"] == 1
    assert calls["join"] == 0


async def test_hitl_suspends_until_resume() -> None:
    repo = MemoryRepository()
    calls = {"n": 0}

    async def plan(ctx: OperatorContext) -> dict:
        calls["n"] += 1
        if calls["n"] == 1:
            raise HumanInterventionRequired("请确认检索式")
        return {"query": "asthma"}

    operators = {
        "plan_pubmed_query": plan,
        "search_pubmed": plan,
        "draft_section": plan,
    }
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    waiting = await advance_once(repo, CHAIN, operators, "worker-a", NOW)
    assert waiting is not None
    assert waiting.status == "waiting_human"
    assert waiting.current_node == "plan_query"
    assert "plan_query" not in waiting.attempts
    assert await advance_once(repo, CHAIN, operators, "worker-b", NOW) is None
    await repo.resume("run-1", NOW)
    continued = await advance_once(repo, CHAIN, operators, "worker-a", NOW)
    assert continued is not None
    assert "plan_query" in continued.outputs
    assert calls["n"] == 2


async def test_hitl_keeps_successful_sibling() -> None:
    repo = MemoryRepository()
    calls = {"left": 0, "right": 0, "join": 0}
    operators = _parallel_operators(calls, hitl_right=True)
    await repo.create_run("run-1", PARALLEL_JOIN, INPUT, NOW)
    waiting = await advance_once(repo, PARALLEL_JOIN, operators, "worker-a", NOW)
    assert waiting is not None
    assert waiting.status == "waiting_human"
    assert waiting.current_node == "right"
    assert "left" in waiting.outputs
    assert "right" not in waiting.attempts
    assert await advance_once(repo, PARALLEL_JOIN, operators, "worker-b", NOW) is None
    await repo.resume("run-1", NOW)
    continued = await advance_once(repo, PARALLEL_JOIN, operators, "worker-a", NOW)
    assert continued is not None
    assert set(continued.outputs) == {"left", "right"}
    assert calls["left"] == 1
    assert calls["right"] == 2


async def test_missing_dependency_fails_the_run() -> None:
    repo = MemoryRepository()
    broken = Template(
        template_id="broken.demo",
        version="0.1.0",
        entry="only",
        nodes=[
            NodeSpec(
                node_id="only",
                operator="only",
                output_field="query_ref",
                dependencies=["missing"],
            )
        ],
    )

    async def only(ctx: OperatorContext) -> dict:
        raise AssertionError("依赖不满足时不应调用算子")

    await repo.create_run("run-1", broken, INPUT, NOW)
    with pytest.raises(ValueError, match="不存在的节点"):
        await advance_once(repo, broken, {"only": only}, "worker-a", NOW)
    stored = await repo.get_run("run-1")
    assert stored.status == "pending"
    assert stored.version == 1


async def test_rewind_drops_downstream_without_rerunning_prefix() -> None:
    repo = MemoryRepository()
    calls = {"plan_pubmed_query": 0, "search_pubmed": 0}

    async def plan(ctx: OperatorContext) -> dict:
        calls["plan_pubmed_query"] += 1
        return {"query": "asthma"}

    async def search(ctx: OperatorContext) -> dict:
        calls["search_pubmed"] += 1
        return {"articles": []}

    async def draft(ctx: OperatorContext) -> dict:
        return {"markdown": "正文"}

    operators = {
        "plan_pubmed_query": plan,
        "search_pubmed": search,
        "draft_section": draft,
    }
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    await advance_once(repo, CHAIN, operators, "worker-a", NOW)
    searched = await advance_once(repo, CHAIN, operators, "worker-a", NOW)
    assert searched is not None
    discarded_ref = searched.outputs["search_pubmed"]
    rewound = await repo.rewind("run-1", CHAIN, ["plan_query"], NOW)
    assert set(rewound.outputs) == {"plan_query"}
    assert "articles_ref" not in rewound.state.ports
    assert rewound.state.ports["query_ref"]
    assert rewound.status == "pending"
    assert rewound.revisions[0].kept_nodes == ["plan_query"]
    assert rewound.revisions[0].discarded_outputs["search_pubmed"] == discarded_ref
    assert await repo.get_artifact(discarded_ref) == {"articles": []}
    again = await advance_once(repo, CHAIN, operators, "worker-a", NOW)
    assert again is not None
    assert calls["plan_pubmed_query"] == 1
    assert calls["search_pubmed"] == 2
    assert "search_pubmed" in again.outputs


async def test_rewind_rejects_a_set_that_skips_dependencies() -> None:
    repo = MemoryRepository()

    async def plan(ctx: OperatorContext) -> dict:
        return {"query": "asthma"}

    async def search(ctx: OperatorContext) -> dict:
        return {"articles": []}

    async def draft(ctx: OperatorContext) -> dict:
        return {"markdown": "正文"}

    operators = {
        "plan_pubmed_query": plan,
        "search_pubmed": search,
        "draft_section": draft,
    }
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    for _ in range(3):
        await advance_once(repo, CHAIN, operators, "worker-a", NOW)
    with pytest.raises(ValueError, match="依赖闭包"):
        await repo.rewind("run-1", CHAIN, ["draft"], NOW)
    with pytest.raises(ValueError, match="依赖闭包"):
        await repo.rewind("run-1", CHAIN, ["plan_query", "draft"], NOW)


def _review_template() -> Template:
    return Template(
        template_id="book.section.review",
        version="0.1.0",
        entry="plan_query",
        nodes=[
            NodeSpec(node_id="plan_query", operator="plan_pubmed_query", output_field="query_ref"),
            NodeSpec(
                node_id="search_pubmed",
                operator="search_pubmed",
                output_field="articles_ref",
                dependencies=["plan_query"],
            ),
            NodeSpec(
                node_id="review_gate",
                operator="review_gate",
                output_field="review_ref",
                dependencies=["plan_query"],
            ),
            NodeSpec(
                node_id="draft",
                operator="draft_section",
                output_field="draft_ref",
                dependencies=["search_pubmed", "review_gate"],
            ),
        ],
    )


async def test_hitl_keeps_sibling_failure_attempt() -> None:
    repo = MemoryRepository()
    calls = {"search": 0, "review": 0}
    template = _review_template()

    async def plan(ctx: OperatorContext) -> dict:
        return {"query": "asthma"}

    async def search(ctx: OperatorContext) -> dict:
        calls["search"] += 1
        if calls["search"] == 1:
            raise RuntimeError("pubmed timeout")
        return {"articles": ["1"]}

    async def review(ctx: OperatorContext) -> dict:
        calls["review"] += 1
        if calls["review"] == 1:
            raise HumanInterventionRequired("请确认检索式")
        return {"approved": True}

    async def draft(ctx: OperatorContext) -> dict:
        return {"markdown": "正文"}

    operators = {
        "plan_pubmed_query": plan,
        "search_pubmed": search,
        "review_gate": review,
        "draft_section": draft,
    }
    await repo.create_run("run-1", template, INPUT, NOW)
    await advance_once(repo, template, operators, "worker-a", NOW)
    waiting = await advance_once(repo, template, operators, "worker-a", NOW)
    assert waiting is not None
    assert waiting.status == "waiting_human"
    assert waiting.current_node == "review_gate"
    assert waiting.attempts["search_pubmed"] == 1
    assert "review_gate" not in waiting.attempts
    assert "plan_query" in waiting.outputs
    assert await advance_once(repo, template, operators, "worker-b", NOW) is None
    await repo.resume("run-1", NOW)
    continued = await advance_once(repo, template, operators, "worker-a", NOW)
    assert continued is not None
    assert set(continued.outputs) == {"plan_query", "search_pubmed", "review_gate"}
    assert calls == {"search": 2, "review": 2}


async def test_exhausted_sibling_is_not_hidden_by_hitl() -> None:
    repo = MemoryRepository()
    template = _review_template()

    async def plan(ctx: OperatorContext) -> dict:
        return {"query": "asthma"}

    async def search(ctx: OperatorContext) -> dict:
        raise RuntimeError("pubmed down")

    async def review(ctx: OperatorContext) -> dict:
        raise HumanInterventionRequired("请确认检索式")

    operators = {
        "plan_pubmed_query": plan,
        "search_pubmed": search,
        "review_gate": review,
        "draft_section": plan,
    }
    await repo.create_run("run-1", template, INPUT, NOW)
    await advance_once(repo, template, operators, "worker-a", NOW)
    moment = NOW
    final = None
    for _ in range(6):
        final = await advance_once(repo, template, operators, "worker-a", moment)
        assert final is not None
        if final.status == "failed":
            break
        if final.status == "waiting_human":
            await repo.resume("run-1", moment)
            continue
        moment = final.next_run_at
    assert final is not None
    assert final.status == "failed"
    assert final.attempts["search_pubmed"] == 3
    assert await repo.claim_next("worker-b", moment) is None


async def test_rewind_restores_shared_output_port() -> None:
    repo = MemoryRepository()
    template = _review_template()

    async def plan(ctx: OperatorContext) -> dict:
        return {"query": "asthma"}

    async def search(ctx: OperatorContext) -> dict:
        return {"articles": ["1"]}

    async def review(ctx: OperatorContext) -> dict:
        return {"approved": True}

    async def draft(ctx: OperatorContext) -> dict:
        return {"markdown": "正文"}

    operators = {
        "plan_pubmed_query": plan,
        "search_pubmed": search,
        "review_gate": review,
        "draft_section": draft,
    }
    await repo.create_run("run-1", template, INPUT, NOW)
    for _ in range(3):
        await advance_once(repo, template, operators, "worker-a", NOW)
    done = await repo.get_run("run-1")
    approval = done.outputs["review_gate"]
    prose = done.outputs["draft"]
    rewound = await repo.rewind(
        "run-1",
        template,
        ["plan_query", "search_pubmed", "review_gate"],
        NOW,
    )
    assert rewound.state.ports["review_ref"] == approval
    assert rewound.state.ports["articles_ref"] == rewound.outputs["search_pubmed"]
    assert "draft" not in rewound.outputs
    assert "draft_ref" not in rewound.state.ports
    assert rewound.revisions[-1].discarded_outputs["draft"] == prose
    assert await repo.get_artifact(prose) == {"markdown": "正文"}
    assert await repo.get_artifact(rewound.state.ports["review_ref"]) == {"approved": True}


async def test_open_batch_is_not_claimable_before_suspend() -> None:
    class LeaseSpy(MemoryRepository):
        def __init__(self) -> None:
            super().__init__()
            self.stolen: list[bool] = []

        async def schedule_retry(self, *args, **kwargs):
            record = await super().schedule_retry(*args, **kwargs)
            stolen = await self.claim_next("worker-b", NOW + timedelta(seconds=1))
            self.stolen.append(stolen is not None)
            return record

    repo = LeaseSpy()
    template = _review_template()

    async def plan(ctx: OperatorContext) -> dict:
        return {"query": "asthma"}

    async def search(ctx: OperatorContext) -> dict:
        raise RuntimeError("pubmed timeout")

    async def review(ctx: OperatorContext) -> dict:
        raise HumanInterventionRequired("请确认检索式")

    operators = {
        "plan_pubmed_query": plan,
        "search_pubmed": search,
        "review_gate": review,
        "draft_section": plan,
    }
    await repo.create_run("run-1", template, INPUT, NOW)
    await advance_once(repo, template, operators, "worker-a", NOW)
    waiting = await advance_once(repo, template, operators, "worker-a", NOW)
    assert waiting is not None
    assert waiting.status == "waiting_human"
    assert repo.stolen == [False]
    assert waiting.attempts["search_pubmed"] == 1


async def test_rewind_gives_discarded_node_a_fresh_attempt_budget() -> None:
    repo = MemoryRepository()

    async def plan(ctx: OperatorContext) -> dict:
        return {"query": "asthma"}

    async def search(ctx: OperatorContext) -> dict:
        raise RuntimeError("down")

    operators = {
        "plan_pubmed_query": plan,
        "search_pubmed": search,
        "draft_section": plan,
    }
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    await advance_once(repo, CHAIN, operators, "worker-a", NOW, clock=lambda: NOW)
    moment = NOW
    for _ in range(2):
        moment = moment + timedelta(seconds=1)
        failed = await advance_once(
            repo,
            CHAIN,
            operators,
            "worker-a",
            moment,
            clock=lambda current=moment: current,
        )
        assert failed is not None
        assert failed.status == "retry_scheduled"
    assert failed.attempts["search_pubmed"] == 2
    rewound = await repo.rewind("run-1", CHAIN, ["plan_query"], moment)
    assert set(rewound.attempts) == {"plan_query"}
    moment = moment + timedelta(seconds=1)
    again = await advance_once(
        repo,
        CHAIN,
        operators,
        "worker-a",
        moment,
        clock=lambda current=moment: current,
    )
    assert again is not None
    assert again.status == "retry_scheduled"
    assert again.attempts["search_pubmed"] == 1


async def test_cycle_fails_before_running_a_ready_node() -> None:
    repo = MemoryRepository()
    template = Template(
        template_id="cyclic.demo",
        version="0.1.0",
        entry="free",
        nodes=[
            NodeSpec(node_id="free", operator="free", output_field="query_ref"),
            NodeSpec(
                node_id="left",
                operator="left",
                output_field="articles_ref",
                dependencies=["right"],
            ),
            NodeSpec(
                node_id="right",
                operator="right",
                output_field="draft_ref",
                dependencies=["left"],
            ),
        ],
    )
    called = {"n": 0}

    async def free(ctx: OperatorContext) -> dict:
        called["n"] += 1
        return {"query": "x"}

    await repo.create_run("run-1", template, INPUT, NOW)
    failed = await advance_once(repo, template, {"free": free}, "worker-a", NOW)
    assert failed is not None
    assert failed.status == "failed"
    assert failed.last_error == "模板存在循环依赖: left, right"
    assert called["n"] == 0
    assert failed.outputs == {}


async def test_rewind_points_at_a_ready_node() -> None:
    repo = MemoryRepository()
    template = Template(
        template_id="two.roots",
        version="0.1.0",
        entry="second",
        nodes=[
            NodeSpec(node_id="first", operator="first", output_field="query_ref"),
            NodeSpec(node_id="second", operator="second", output_field="articles_ref"),
        ],
    )
    await repo.create_run("run-1", template, INPUT, NOW)
    rewound = await repo.rewind("run-1", template, [], NOW)
    assert rewound.current_node == "first"
    assert rewound.status == "pending"
