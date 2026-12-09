# 参与贡献

需要 Python 3.11 或更高版本，以及 [uv](https://docs.astral.sh/uv/)。

```bash
uv run pytest
```

内存测试不需要数据库。PostgreSQL 集成测试在设置 `AUTOMATON_DATABASE_URL` 之后才会运行，例如：

```bash
AUTOMATON_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/automaton uv run pytest
```
