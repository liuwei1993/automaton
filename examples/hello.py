"""内存仓库上的两个节点。"""

import asyncio
from datetime import datetime, timezone

from automaton import MemoryRepository, NodeSpec, OperatorContext, Template, advance_once


async def main() -> None:
    template = Template(
        template_id="hello",
        version="0.1.0",
        entry="parse",
        nodes=[
            NodeSpec(node_id="parse", operator="parse", output_field="parsed_ref"),
            NodeSpec(
                node_id="render",
                operator="render",
                output_field="text_ref",
                dependencies=["parse"],
            ),
        ],
    )

    async def parse(ctx: OperatorContext) -> dict:
        return {"name": ctx.input_payload["name"]}

    async def render(ctx: OperatorContext) -> dict:
        name = ctx.ports["parsed_ref"]["name"]
        return {"text": f"hello {name}"}

    repo = MemoryRepository()
    now = datetime.now(timezone.utc)
    await repo.create_run("run-1", template, {"name": "ada"}, now)
    record = None
    while record is None or record.status != "succeeded":
        record = await advance_once(
            repo,
            template,
            {"parse": parse, "render": render},
            "worker-a",
            now,
        )
        if record is None:
            break
    assert record is not None
    text = await repo.get_artifact(record.state.ports["text_ref"])
    print(text["text"])


if __name__ == "__main__":
    asyncio.run(main())
