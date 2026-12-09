"""进程内模板目录。图不写入数据库。"""

from automaton.template import Template


class TemplateCatalog:
    def __init__(self) -> None:
        self._templates: dict[tuple[str, str], Template] = {}

    def register(
        self,
        template: Template,
        *,
        operators: set[str] | None = None,
        check_cycle: bool = True,
    ) -> None:
        seen_ids: set[str] = set()
        seen_fields: set[str] = set()
        for node in template.nodes:
            if node.node_id in seen_ids:
                raise ValueError(f"节点 {node.node_id} 重复")
            seen_ids.add(node.node_id)
            if node.output_field in seen_fields:
                raise ValueError(f"端口 {node.output_field} 重复")
            seen_fields.add(node.output_field)
        if template.entry not in seen_ids:
            raise ValueError(f"入口 {template.entry} 不在节点列表中")
        for node in template.nodes:
            for dep in node.dependencies:
                if dep not in seen_ids:
                    raise ValueError(f"节点 {node.node_id} 依赖了不存在的节点 {dep}")
        if check_cycle:
            template.ordered_ids()
        for node in template.nodes:
            if not node.output_field.strip():
                raise ValueError(f"{node.node_id} 的端口名为空")
            if node.kind == "human":
                if node.repeat_over:
                    raise ValueError(f"{node.node_id} 是人工节点，不能重复")
                continue
            if not node.operator:
                raise ValueError(f"{node.node_id} 缺少算子")
            if operators is not None and node.operator not in operators:
                raise KeyError(node.operator)
        key = (template.template_id, template.version)
        if key in self._templates:
            raise ValueError(f"目录里已有 {template.template_id}@{template.version}")
        self._templates[key] = template

    def get(self, template_id: str, version: str) -> Template:
        try:
            return self._templates[(template_id, version)]
        except KeyError as exc:
            raise KeyError(f"目录中没有 {template_id}@{version}") from exc

    def pins(self) -> set[tuple[str, str]]:
        return set(self._templates)


async def require_ready(repo, catalog: TemplateCatalog) -> None:
    count = await repo.unknown_run_count(catalog.pins())
    if count:
        raise RuntimeError(f"有 {count} 条未结束的 Run 钉在目录里没有的版本上")
