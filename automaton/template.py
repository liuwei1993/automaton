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
    repeat_over: str | None = None
    max_attempts: int | None = 3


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
        known = {spec.node_id for spec in self.nodes}
        for spec in self.nodes:
            for dep in spec.dependencies:
                if dep not in known:
                    raise ValueError(f"节点 {spec.node_id} 依赖了不存在的节点 {dep}")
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
                stuck = ", ".join(spec.node_id for spec in remaining)
                raise RuntimeError(f"模板存在循环依赖: {stuck}")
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

    def upstream_output_fields(self, node_id: str) -> set[str]:
        """依赖闭包上的端口名。直接前驱和更早的祖先都算，没有依赖边的兄弟不算。"""
        by_id = {spec.node_id: spec for spec in self.nodes}
        seen: set[str] = set()
        stack = list(by_id[node_id].dependencies)
        while stack:
            current = stack.pop()
            if current in seen or current not in by_id:
                continue
            seen.add(current)
            stack.extend(by_id[current].dependencies)
        return {by_id[item].output_field for item in seen}

