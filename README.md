# automaton

复杂 AI 应用的自研状态机。长链路的模型调用、检索和人工裁决不再停在一次进程里，而是落成可领取、可续租、可回退的 Run。

## 简要说明

多步 AI 应用会跨过模型、外部检索和人的确认。进程会死，图会改，同一步会重试，已经做好的一步不能再打一遍外部接口。automaton 把这条链路收成一台节点状态机：图以版本发布，Run 钉住开工时的版本；Worker 按租约领取，只推进依赖已经满足的节点。节点成功，是产物引用写入并且同一次提交把指针往前移。指针没动，这一步整步重做。

算子无状态。它是一个 `async` 函数，只看见自己的输入，看不见 `run_id`，也不决定下一步。控制流留在已发布的模板里，解释器按依赖推进。这样模型、检索和业务规则可以替换，状态机本身保持不变。

## 状态机承担的不变量

- **版本隔离。** Run 记录 `template_id` 与 `template_version`。改图是发布新版本，已经开工的 Run 继续走旧图。
- **一次提交，一次前进。** 产物与指针分两次落盘。执行中途进程消失，只重做未提交的节点。
- **租约独占。** 同一条 Run 同时只属于一个 Worker。心跳维持租约，进程退出时释放，旧版本号的写入会被拒绝。
- **就绪集并行。** 依赖已满足的节点一起执行，各自落盘。未写完的 Run 优先于新建的 Run 被再次领取。
- **失败与人工。** 失败按次数退避，超过次数后终止。人工节点挂起整条 Run，确认后从断点继续，也可以退回到更早的节点。
- **进度不重置。** 同一个 Run 标识再次创建时，模板和版本一致则返回原记录。

热状态只留指针、尝试次数和产物引用。产物 JSON 单独存放。内存仓库供测试和单进程演示；PostgreSQL 仓库用 `FOR UPDATE SKIP LOCKED` 领取，表结构在 `kernel/schema.sql`。

## 目录

| 路径 | 内容 |
|------|------|
| `kernel/template.py` | 节点、依赖和版本 |
| `kernel/catalog.py` | 已发布模板的目录 |
| `kernel/worker.py` | 领取一轮并推进就绪集 |
| `kernel/repository.py` | 内存仓库 |
| `kernel/postgres.py` | PostgreSQL 仓库 |
| `kernel/schema.sql` | `kernel_runs` 与 `kernel_artifacts` |
| `kernel/models.py` | Run、状态和算子上下文 |

## 本地测试

需要 Python 3.11 或更高版本。

```bash
uv run pytest
```

默认只跑内存仓库。设置 `BOOK_INPUT_DATABASE_URL` 后才会跑 PostgreSQL 集成测试。

## 应用怎么接

应用发布一份 `Template`，按算子名注册函数，并选定仓库。`create_run` 钉住版本并建立 Run，`advance_once` 把状态机向前推进一步。进程退出时对本进程仍持有的 Run 调用 `release_worker`。
