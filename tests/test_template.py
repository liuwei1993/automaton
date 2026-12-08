from tests.graphs import CHAIN, PARALLEL_JOIN


def test_ordered_ids() -> None:
    assert CHAIN.ordered_ids() == ["plan_query", "search_pubmed", "draft"]


def test_each_node_names_operator_and_output_field() -> None:
    plan = CHAIN.node("plan_query")
    search = CHAIN.node("search_pubmed")
    draft = CHAIN.node("draft")
    assert plan.operator == "plan_pubmed_query"
    assert plan.output_field == "query_ref"
    assert plan.dependencies == []
    assert search.operator == "search_pubmed"
    assert search.output_field == "articles_ref"
    assert search.dependencies == ["plan_query"]
    assert draft.operator == "draft_section"
    assert draft.output_field == "draft_ref"
    assert draft.dependencies == ["search_pubmed"]
    assert CHAIN.template_id == "chain.demo"
    assert CHAIN.version == "0.1.0"


def test_parallel_join_orders_roots_before_the_join() -> None:
    assert PARALLEL_JOIN.ordered_ids() == ["left", "right", "join"]
    assert [node.node_id for node in PARALLEL_JOIN.ready_nodes(set())] == ["left", "right"]
    assert [node.node_id for node in PARALLEL_JOIN.ready_nodes({"left", "right"})] == ["join"]
    assert PARALLEL_JOIN.ready_nodes({"left", "right", "join"}) == []
