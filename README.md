# automaton

A Python library for durable, version-pinned node runs. Operators are stateless async functions. The interpreter advances a published template under a worker lease. It is not a workflow server.

复杂 AI 应用的自研状态机。长链路的模型调用、检索和人工裁决不再停在一次进程里，而是落成可领取、可续租、可回退的 Run。

## 简要说明

多步 AI 应用会跨过模型、外部检索和人的确认。进程会死，图会改，同一步会重试。automaton 把这条链路收成一台节点状态机：调用方在进程内注册图的一个版本，Run 钉住开工时的版本；Worker 按租约领取，只推进依赖已经满足的节点。

算子无状态。它是一个 `async` 函数，只看见自己的输入、当前节点、重复项和依赖闭包上的端口，看不见 `run_id`，也不决定下一步。控制流留在已发布的模板里。

`0.1.0` 的导入名和参数还会变。

## 现在的提交边界

- **图不入库。** `TemplateCatalog` 只活在进程内存里。重启后要用同一份 `template_id` 和 `version` 重新 `register`，否则未结束的 Run 不会被这个进程领取。
- **算子在事务外执行。** 产物引用和指针分两次提交。指针没前进，这一步会整段重跑，外部调用会再发生一次。算子必须能安全重放。
- **这是库。** 进程自己循环调用 `advance_once`，退出时对自己仍持有的 Run 调用 `release_worker`。没有内置的服务器、鉴权和指标。

## 状态机承担的不变量

- **版本隔离。** Run 记录 `template_id` 与 `template_version`。改图是发布新版本，已经开工的 Run 继续走旧图。
- **租约独占。** 同一条 Run 同时只属于一个 Worker。心跳维持租约，进程退出时释放，旧版本号的写入会被拒绝。租约长度是仓库构造参数 `lease`，默认 30 秒。
- **就绪集并行。** 依赖已满足的节点一起执行，各自落盘。未写完的 Run 优先于新建的 Run 被再次领取。
- **重复节点。** 重复次数来自 Run 输入里的列表，不为此发布新模板版本。一次领取只提交下一项；列表走完，或这一项的产物带 `finish_repeat: true`，才把已提交的项汇总写入节点产物。
- **指定 Run。** `advance_once(..., run_id=)` 只领取这一条。未到重试时刻、或租约仍被别人持有时，返回当前记录，不执行算子。省略 `run_id` 时仍按到期时间领取任意一条。
- **失败与人工。** `advance_once(..., max_attempts=3, heartbeat_interval=10)`。失败按次数退避，间隔是尝试次数的秒数；超过调用级次数后终止。节点把 `max_attempts` 写成 `None` 时一直重试。`TerminalFailure` 立刻失败。取消是单独终态，不再领取。心跳间隔和次数都可以按次调用改掉。人工节点挂起整条 Run，确认后从断点继续，也可以退回到更早的节点。
- **端口按依赖闭包。** 算子看见直接前驱和更早祖先的产物，看不见没有依赖边的兄弟节点。
- **进度不重置。** 同一个 Run 标识再次创建时，模板和版本一致则返回原记录。

热状态只留指针、尝试次数和产物引用。产物 JSON 单独存放。内存仓库供测试和单进程演示；PostgreSQL 仓库用 `FOR UPDATE SKIP LOCKED` 领取，需要安装 `automaton[postgres]`。表结构在 `automaton/schema.sql`。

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
