# automaton

A Python library for durable, version-pinned node runs. Operators are stateless async functions. The interpreter advances a published template under a worker lease. It is not a workflow server.

复杂 AI 应用的自研状态机。长链路的模型调用、检索和人工裁决不再停在一次进程里，而是落成可领取、可续租、可回退的 Run。

## 简要说明

多步 AI 应用会跨过模型、外部检索和人的确认。进程会死，图会改，同一步会重试。automaton 把这条链路收成一台节点状态机：调用方在进程内注册图的一个版本，Run 钉住开工时的版本；Worker 按租约领取，只推进依赖已经满足的节点。

算子无状态。它是一个 `async` 函数，只看见自己的输入、当前节点、重复项和依赖闭包上的端口，看不见 `run_id`，也不决定下一步。控制流留在已发布的模板里。

`0.2.0` 起，公开导入以包的 `__all__` 为准。表名 `kernel_runs`、`kernel_artifacts` 和 `kernel_meta.version = 1` 固定。图仍然不入库。

## 现在的提交边界

- **图不入库。** `TemplateCatalog` 只活在进程内存里。重启后要用同一份 `template_id` 和 `version` 重新 `register`，否则未结束的 Run 不会被这个进程领取。
- **算子在事务外执行。** 产物引用和指针分两次提交。指针没前进，这一步会整段重跑，外部调用会再发生一次。算子必须能安全重放。
- **租约丢了，这一轮就不落盘。** 心跳失败或租约被别人领走时，正在跑的算子会被取消，调用方看到 `LeaseLost`。已经发出的外部调用停不掉，算子要在自己的等待之间看 `ctx.stop`。
- **落盘失败会放开仍持有的租约。** 同一批里已经写入的节点保留。调用方不用等租约超时，也不该把这次异常当成另一轮并行的重试。
- **这是库。** 进程自己循环调用 `advance_once`，退出时对自己仍持有的 Run 调用 `release_worker`。没有内置的服务器、鉴权和指标。应用用 `RunHooks` 自己打点。

## 状态机承担的不变量

- **版本隔离。** Run 记录 `template_id` 与 `template_version`。改图是发布新版本，已经开工的 Run 继续走旧图。
- **租约独占。** 同一条 Run 同时只属于一个 Worker。心跳维持租约，进程退出时释放，旧版本号的写入抛出 `VersionConflict`。租约长度是仓库构造参数 `lease`，默认 30 秒。`heartbeat_interval` 的两倍必须小于租约，默认 10 秒。
- **就绪集并行。** 依赖已满足的节点一起执行，成功的节点先各自落盘，然后再处理致命失败或取消。`max_parallel` 可以限制同时执行的算子数，缺省不限制。未写完的 Run 优先于新建的 Run 被再次领取。
- **重复节点。** 重复次数来自 Run 输入里的列表，不为此发布新模板版本。一次领取只提交下一项。列表走完，或算子返回 `NodeOutput(finish_repeat=True)`，才把已提交的项汇总写入节点产物。字典里的 `finish_repeat` 仍表示结束，但不会留在产物 JSON 里。
- **指定 Run。** `advance_once(..., run_id=)` 只领取这一条。领不到时抛出 `NotClaimed`，`status` 会说明是未到期、租约仍在、模板未注册、Run 不存在、已经结束，或行被锁住。省略 `run_id` 时，没有可领的 Run 就返回 `None`。
- **失败与人工。** 重试次数只写在节点的 `max_attempts` 上，默认 3 次。写成 `None` 时一直重试。失败按次数退避，间隔是尝试次数的秒数。`TerminalFailure` 立刻失败。取消是单独终态，不再领取。人工节点挂起整条 Run，确认后从断点继续。有效租约内不能回退。
- **端口按依赖闭包。** 算子看见直接前驱和更早祖先的产物，看不见没有依赖边的兄弟节点。注册时，节点、端口和入口都必须唯一且存在。
- **进度不重置。** 同一个 Run 标识再次创建时，模板、版本和输入都一致才返回原记录。输入不同抛出 `InputConflict`。

热状态只留指针、尝试次数和产物引用。产物 JSON 单独存放，并记下所属 `run_id`。`delete_run` 会一起删掉这些产物。内存仓库可以在一个进程里给多个任务用；多进程只用 PostgreSQL。PostgreSQL 仓库用 `FOR UPDATE SKIP LOCKED` 领取，需要安装 `automaton[postgres]`。表结构在 `automaton/schema.sql`。

## 快速开始

```bash
uv run python examples/hello.py
```

示例用内存仓库串起 `parse` 和 `render`，循环调用 `advance_once`，直到 Run 成功。

## 目录

| 路径 | 内容 |
|------|------|
| `automaton/template.py` | 节点、依赖和版本 |
| `automaton/catalog.py` | 已发布模板的目录 |
| `automaton/worker.py` | 领取一轮并推进就绪集 |
| `automaton/repository.py` | 内存仓库 |
| `automaton/postgres.py` | PostgreSQL 仓库 |
| `automaton/schema.sql` | `kernel_runs` 与 `kernel_artifacts` |
| `automaton/models.py` | Run、状态和算子上下文 |
| `examples/hello.py` | 两个节点的内存示例 |

## 本地测试

需要 Python 3.11 或更高版本。

```bash
uv run pytest
```

默认只跑内存仓库。设置 `AUTOMATON_DATABASE_URL` 后才会跑 PostgreSQL 集成测试。

## 应用怎么接

应用在进程内注册一份 `Template`，按算子名注册函数，并选定仓库。`create_run` 钉住版本并建立 Run，`advance_once` 把状态机向前推进一个就绪集。进程退出时对本进程仍持有的 Run 调用 `release_worker`。
