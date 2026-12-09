import pytest

from automaton.catalog import TemplateCatalog, require_ready
from automaton.repository import MemoryRepository
from automaton.template import NodeSpec, Template
from tests.graphs import CHAIN
from automaton.worker import advance_once
from tests.sample import NOW, INPUT


def test_catalog_rejects_a_missing_operator() -> None:
    catalog = TemplateCatalog()
    with pytest.raises(KeyError, match="search_pubmed"):
        catalog.register(CHAIN, operators={"plan_pubmed_query"})


def test_catalog_rejects_a_second_copy_of_the_same_version() -> None:
    catalog = TemplateCatalog()
    catalog.register(CHAIN, operators={"plan_pubmed_query", "search_pubmed", "draft_section"})
    with pytest.raises(ValueError, match="已有"):
        catalog.register(CHAIN, operators={"plan_pubmed_query", "search_pubmed", "draft_section"})


def test_catalog_rejects_repeat_on_a_human_node() -> None:
    catalog = TemplateCatalog()
    template = Template(
        template_id="human.repeat",
        version="1",
        entry="review",
        nodes=[
            NodeSpec(
                node_id="review",
                kind="human",
                output_field="review_ref",
                repeat_over="groups",
            )
        ],
    )
    with pytest.raises(ValueError, match="不能重复"):
        catalog.register(template)


def test_catalog_rejects_an_empty_port() -> None:
    catalog = TemplateCatalog()
    template = Template(
        template_id="blank",
        version="0.1.0",
        entry="only",
        nodes=[NodeSpec(node_id="only", operator="only", output_field="  ")],
    )
    with pytest.raises(ValueError, match="端口名"):
        catalog.register(template, operators={"only"})


async def test_unknown_version_is_not_claimed_and_blocks_ready() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    other = Template(
        template_id="other.demo",
        version="9.9.9",
        entry="only",
        nodes=[NodeSpec(node_id="only", operator="only", output_field="out")],
    )
    catalog = TemplateCatalog()
    catalog.register(other, operators={"only"})

    async def only(ctx) -> dict:
        return {"ok": True}

    assert await advance_once(repo, catalog, {"only": only}, "worker-a", NOW) is None
    with pytest.raises(RuntimeError, match="未结束"):
        await require_ready(repo, catalog)


async def test_ready_passes_when_every_open_run_is_in_the_catalog() -> None:
    repo = MemoryRepository()
    await repo.create_run("run-1", CHAIN, INPUT, NOW)
    catalog = TemplateCatalog()
    catalog.register(CHAIN, operators={"plan_pubmed_query", "search_pubmed", "draft_section"})
    await require_ready(repo, catalog)
