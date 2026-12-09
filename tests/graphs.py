"""内核测试用的图。节点名是夹具，不代表某个业务。"""

from automaton.template import NodeSpec, Template

CHAIN = Template(
    template_id="chain.demo",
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
            node_id="draft",
            operator="draft_section",
            output_field="draft_ref",
            dependencies=["search_pubmed"],
        ),
    ],
)

GATE = Template(
    template_id="chain.demo",
    version="0.2.0",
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
            node_id="review",
            kind="human",
            output_field="review_ref",
            dependencies=["search_pubmed"],
        ),
        NodeSpec(
            node_id="draft",
            operator="draft_section",
            output_field="draft_ref",
            dependencies=["review"],
        ),
    ],
)

PARALLEL_JOIN = Template(
    template_id="parallel.join",
    version="0.1.0",
    entry="left",
    nodes=[
        NodeSpec(node_id="left", operator="left", output_field="left_ref"),
        NodeSpec(node_id="right", operator="right", output_field="right_ref"),
        NodeSpec(
            node_id="join",
            operator="join",
            output_field="join_ref",
            dependencies=["left", "right"],
        ),
    ],
)
