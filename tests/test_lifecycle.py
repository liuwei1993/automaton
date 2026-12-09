from datetime import timedelta

import pytest

from automaton.catalog import TemplateCatalog
from automaton.models import OperatorContext
from automaton.repository import MemoryRepository
from automaton.template import NodeSpec, Template
from tests.graphs import CHAIN, GATE
from automaton.worker import advance_once
from tests.sample import NOW, INPUT


async def test_retry_waits_longer_on_the_next_attempt() -> None:
    repo = MemoryRepository()

    async def down(ctx: OperatorContext) -> dict:
        raise RuntimeError("down")

    operators = {"plan_pubmed_query": down, "search_pubmed": down, "draft_section": down}
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    first = await advance_once(
        repo, CHAIN, operators, "worker-a", NOW, clock=lambda: NOW
    )
    assert first is not None
    assert first.status == "retry_scheduled"
    assert first.next_run_at == NOW + timedelta(seconds=1)
    second = await advance_once(
        repo,
        CHAIN,
        operators,
        "worker-a",
        first.next_run_at,
        clock=lambda: first.next_run_at,
    )
    assert second is not None
    assert second.status == "retry_scheduled"
    assert second.next_run_at == first.next_run_at + timedelta(seconds=2)


async def test_human_gate_confirms_then_rewinds() -> None:
    repo = MemoryRepository()
    catalog = TemplateCatalog()
    catalog.register(
        GATE,
        operators={"plan_pubmed_query", "search_pubmed", "draft_section"},
    )

    async def plan(ctx: OperatorContext) -> dict:
        return {"query": "asthma"}

    async def search(ctx: OperatorContext) -> dict:
        assert ctx.ports["query_ref"]["query"] == "asthma"
        return {"articles": []}

    async def draft(ctx: OperatorContext) -> dict:
        assert "review_ref" in ctx.ports
        return {"markdown": "正文"}

    operators = {
        "plan_pubmed_query": plan,
        "search_pubmed": search,
        "draft_section": draft,
    }
    await repo.create_run("run-1", GATE, INPUT, NOW)
    await advance_once(repo, catalog, operators, "worker-a", NOW)
    await advance_once(repo, catalog, operators, "worker-a", NOW)
    waiting = await advance_once(repo, catalog, operators, "worker-a", NOW)
    assert waiting is not None
    assert waiting.status == "waiting_human"
    assert waiting.current_node == "review"
    assert waiting.approvals == []
    assert await advance_once(repo, catalog, operators, "worker-b", NOW) is None

    resumed = await repo.resume("run-1", NOW, GATE, "allowed")
    assert resumed.status == "pending"
    assert resumed.approvals[-1].outcome == "allowed"
    assert "review" in resumed.outputs
    drafted = await advance_once(repo, catalog, operators, "worker-a", NOW)
    assert drafted is not None
    assert drafted.status == "succeeded"

    rewound = await repo.rewind_from("run-1", GATE, "search_pubmed", NOW)
    assert set(rewound.outputs) == {"plan_query"}
    assert "search_pubmed" in rewound.revisions[-1].discarded_outputs
    assert "draft" in rewound.revisions[-1].discarded_outputs

    await advance_once(repo, catalog, operators, "worker-a", NOW)
    waiting_again = await advance_once(repo, catalog, operators, "worker-a", NOW)
    assert waiting_again is not None
    assert waiting_again.status == "waiting_human"
    self_kept = await repo.resume("run-1", NOW, GATE, "allowed")
    assert "review" in self_kept.outputs
    await advance_once(repo, catalog, operators, "worker-a", NOW)
    only_draft = await repo.rewind_from(
        "run-1",
        GATE,
        "draft",
        NOW,
        affects="self",
    )
    assert "draft" not in only_draft.outputs
    assert "review" in only_draft.outputs
    assert "search_pubmed" in only_draft.outputs


async def test_resume_keeps_the_run_when_the_template_has_no_such_node() -> None:
    repo = MemoryRepository()

    async def plan(ctx: OperatorContext) -> dict:
        return {"query": "asthma"}

    async def search(ctx: OperatorContext) -> dict:
        return {"articles": []}

    operators = {"plan_pubmed_query": plan, "search_pubmed": search, "draft_section": plan}
    await repo.create_run("run-1", GATE, INPUT, NOW)
    await advance_once(repo, GATE, operators, "worker-a", NOW)
    await advance_once(repo, GATE, operators, "worker-a", NOW)
    waiting = await advance_once(repo, GATE, operators, "worker-a", NOW)
    assert waiting is not None
    other = Template(
        template_id="other.demo",
        version="0.1.0",
        entry="only",
        nodes=[NodeSpec(node_id="only", operator="only", output_field="out")],
    )
    with pytest.raises(KeyError):
        await repo.resume("run-1", NOW, other, "allowed")
    kept = await repo.get_run("run-1")
    assert kept.status == "waiting_human"
    assert kept.approvals == []
    assert kept.version == waiting.version


async def test_rejected_approval_fails_the_run() -> None:
    repo = MemoryRepository()

    async def plan(ctx: OperatorContext) -> dict:
        return {"query": "asthma"}

    async def search(ctx: OperatorContext) -> dict:
        return {"articles": []}

    operators = {"plan_pubmed_query": plan, "search_pubmed": search, "draft_section": plan}
    await repo.create_run("run-1", GATE, INPUT, NOW)
    await advance_once(repo, GATE, operators, "worker-a", NOW)
    await advance_once(repo, GATE, operators, "worker-a", NOW)
    waiting = await advance_once(repo, GATE, operators, "worker-a", NOW)
    assert waiting is not None
    rejected = await repo.resume("run-1", NOW, GATE, "rejected")
    assert rejected.status == "failed"
    assert rejected.approvals[-1].outcome == "rejected"
    assert "review" not in rejected.outputs
    assert await advance_once(repo, GATE, operators, "worker-a", NOW) is None
