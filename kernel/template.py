"""模板数据。调度只读这份数据，不读算子源码。"""

from typing import Literal

from pydantic import BaseModel, Field

NodeKind = Literal["compute", "human"]


class NodeSpec(BaseModel):
    node_id: str
    operator: str = ""
    kind: NodeKind = "compute"
    output_field: str
    dependencies: list[str] = Field(default_factory=list)


class Template(BaseModel):
    template_id: str
    version: str
    entry: str
    nodes: list[NodeSpec]

    def node(self, node_id: str) -> NodeSpec:
        for spec in self.nodes:
            if spec.node_id == node_id:
                return spec
        raise KeyError(node_id)

    def ordered_ids(self) -> list[str]:
        remaining = list(self.nodes)
        done: set[str] = set()
        ordered: list[str] = []
        while remaining:
            batch = [
                spec
                for spec in remaining
                if all(dep in done for dep in spec.dependencies)
            ]
            if not batch:
                raise RuntimeError("模板存在循环依赖")
            for spec in batch:
                ordered.append(spec.node_id)
                done.add(spec.node_id)
                remaining.remove(spec)
        return ordered

    def ready_nodes(self, completed: set[str]) -> list[NodeSpec]:
        return [
            spec
            for spec in self.nodes
            if spec.node_id not in completed
            and all(dep in completed for dep in spec.dependencies)
        ]

