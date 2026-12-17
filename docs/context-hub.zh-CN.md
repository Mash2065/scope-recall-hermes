# 多 harness 历史、用量与共享记忆

`scope-recall context` 将宿主已经暴露的历史记录汇总到独立 SQLite 事件库，提供增量回填、用量报表、带来源的历史检索，以及跨主机 JSONL 导入导出。共享记忆沿用 Scope Recall 的共享库、MCP 和宿主 hooks。

Web 管理页新增“旧会话”视图，按 harness、主机和会话分类，支持搜索和分页。选择会话可逐页查看完整的原始记录与解析事件字段。默认读取所选记忆库数据目录下的 `context.sqlite3`，也可在启动 `scope-recall ui` 时用 `--context-db` 指定事件库。该页面只浏览已有的事件库，不会自动扫描或导入宿主日志。

## 两层数据流

```mermaid
flowchart LR
    A[本机和远程宿主日志] --> B[历史适配器]
    B --> C[context.sqlite3]
    C --> D[统计与历史检索]
    C --> E[JSONL 导出和汇总]
    F[宿主 hooks 和 MCP] --> G[Scope Recall 共享记忆库]
    G --> H[项目事实、决策和任务交接]
```

事件库保留原始行和解析结果。记忆库通过已有宿主入口管理来源、身份、项目范围和记忆沉淀。检索到的历史可由当前会话按需参考，适合持久化的事实通过当前宿主已有的记忆工具和捕获流程写入共享记忆。

## 字段覆盖

| 来源 | 输入格式与发现路径 | 消息与上下文 | 工具与用量 |
|---|---|---|---|
| Codex | `<root>/sessions/*/*/*/rollout-*.jsonl` | 从 `session_meta` 继承会话、工作目录，从 `turn_context` 继承模型，保留每条原始记录 | 识别 function/custom tool 调用和输出，从 `event_msg.token_count.info.total_token_usage` 计算增量 |
| Claude Code | `<root>/projects/**/*.jsonl` | 读取 sessionId、cwd 和 message.model，保留嵌套 content | 识别 `tool_use`、`tool_result`，解析 message.usage，同一 request ID 的分段用量按增量计数 |
| WorkBuddy | `<root>/projects/**/*.jsonl` | 读取 sessionId、毫秒或 ISO 时间、input_text/output_text，保留 providerData | 识别 function_call/function_call_result，提取 providerData.usage/error |
| dsh | 显式 JSONL 导出目录或文件 | 接受 role、content/text、session_id/sessionId、timestamp/time，也接受插件的 `record` 数组 | 接受显式工具类型与 usage 字段，压缩原生日志需要先导出 |

所有来源都有 harness、host_id、session_id、event_type、role、content、时间、项目、模型、源路径和字节偏移字段。工具事件另有 tool_name、call_id 和已知失败状态。缺失字段保留 `null`。缺少会话 ID 时使用文件名，缺少时区的时间保留为未知。

每条 JSON 对象生成一个 `source` 记录，完整 JSON 内容可用 `get` 取回。系统提示、宿主通知、推理和未知字段在宿主提供时随原始行保存。`message` 事件复用项目已有的 Codex、Claude Code 和 WorkBuddy 可见消息解析器，归属规则见宿主集成说明。dsh 插件数组中的消息另有解析事件，其来源偏移指向包含该数组的实际行。[宿主捕获规则](host-integration.md)

## 安装和本地回填

使用 Python 3.11 或更高版本。在当前源码目录创建隔离环境并安装后，通过该环境执行命令。

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e .
.\.venv\Scripts\scope-recall.exe context --help

.\.venv\Scripts\scope-recall.exe context discover --harness codex --root C:/Users/me/.codex
.\.venv\Scripts\scope-recall.exe context ingest --db D:/scope-data/context.sqlite3 --harness codex --root C:/Users/me/.codex --host-id laptop
.\.venv\Scripts\scope-recall.exe context ingest --db D:/scope-data/context.sqlite3 --harness claude-code --root C:/Users/me/.claude --host-id laptop
.\.venv\Scripts\scope-recall.exe context ingest --db D:/scope-data/context.sqlite3 --harness workbuddy --root C:/Users/me/.workbuddy --host-id laptop
.\.venv\Scripts\scope-recall.exe context ingest --db D:/scope-data/context.sqlite3 --harness dsh --file D:/exports/dsh-history.jsonl --host-id linux-server
```

将示例根目录替换为宿主实际数据目录。`discover` 只列路径，`ingest` 读取指定文件内容。`--file` 可以重复。每台主机使用稳定且唯一的 `--host-id`，本机和远程主机中的同名会话由 harness、host_id、session_id 共同区分。

以下是一行 dsh 消息导出。时间可以使用带时区 ISO 字符串或 epoch 毫秒。

```json
{"id":"message-1","session_id":"session-1","role":"assistant","text":"构建通过","timestamp":"2026-12-01T12:00:00Z","project":"/repo","model":"example-model","usage":{"input_tokens":100,"output_tokens":20,"total_tokens":120,"cost":0.001,"currency":"USD"}}
```

插件 payload 导出可以使用下面的结构，每行一个 payload。

```json
{"session_id":"session-1","record":[{"id":"message-1","role":"user","text":"检查构建","time":1796126400000},{"id":"message-2","role":"assistant","text":"构建通过","time":1796126401000}]}
```

## 增量、去重与恢复

游标按 harness、主机和绝对源路径存储，同时保存宿主解析状态。每页读取约 16 MiB，单行上限 64 MiB。游标与事件在同一事务中提交，数据库写锁覆盖游标读取和源文件页解析，并发导入会串行提交。

重复执行同一命令会继续读取追加内容。游标前的文件头、游标附近摘要、大小和修改时间用于识别截断或重写，检测到变化后从头扫描。事件 ID 根据原生 ID、内容、来源身份和解析结果生成，重复扫描通过主键去重。文件重写前已经观察到的内容会继续保留，报表体现保留的历史观察。

存在原生事件 ID 的复制日志可以在同一 harness、主机和会话内去重。缺少原生 ID 的事件使用源路径和偏移确定位置，将这类日志搬到不同路径重新导入会形成新的观察。文件校验针对追加式日志和常见轮转，不能识别所有任意中段原地编辑。

没有换行的完整 JSON 可以导入。半写入尾行保留位置，下一次导入继续读取。无效的完整行保留十六进制原文并记录解析错误。超长行会明确报错，当前页事务回滚，可将记录导出为较小的合法行后再次导入。

## 用量报表

```text
scope-recall context stats --db D:/scope-data/context.sqlite3 --group-by harness
scope-recall context stats --db D:/scope-data/context.sqlite3 --group-by host
scope-recall context stats --db D:/scope-data/context.sqlite3 --group-by project
scope-recall context stats --db D:/scope-data/context.sqlite3 --group-by model
scope-recall context stats --db D:/scope-data/context.sqlite3 --group-by day --since 2026-12-01T00:00:00Z --until 2027-01-01T00:00:00Z
```

`--harness`、`--host-id`、`--project`、`--model`、`--session-id` 可以组合过滤。时间范围含起始、不含结束，按 UTC 统计，未知时间记录计入总表，在指定时间范围时排除。

| 返回字段 | 含义 |
|---|---|
| observations / source_records / events | 全部观察数、原始记录数、解析事件数 |
| sessions / messages | 联合身份区分的会话数、可见消息数 |
| input_tokens / output_tokens / total_tokens | 宿主报告的增量用量，缺少 total 且 input/output 都已知时相加推导 |
| `*_known_events` / usage_events | 各 token 字段有值的用量事件数、用量事件总数，用于检查覆盖 |
| text_tokens_estimate | 对可见消息文本使用现有估算器计算的 token，单独统计 |
| cached_input_tokens / reasoning_output_tokens | 缓存输入与推理输出子集，避免重复加进 total |
| reported_costs | 按宿主提供的货币分组的费用及有值事件数，货币未知时分组值为 null |
| tool_calls / tool_results | 调用事件数、结果事件数，call_id 可用于追溯关联 |
| known_tool_results / failed_tool_results / tool_result_failure_rate | 有明确成功或失败状态的结果数、其中失败数及占比 |
| error_events / error_event_ratio | 显式错误事件数，以及它在解析事件中的占比 |
| unknown_time_events | 没有可解析时间的全部观察数 |

文本估算只覆盖记录中的可见消息内容。宿主未提供的系统输入、缓存计费、推理和工具开销会影响真实消耗，因此用量报表分别返回宿主报告值和文本估算值。没有可用值的 token 汇总为 `null`。费用只使用宿主提供的数值，按货币分别汇总。

Codex 优先使用会话累计 token 快照，重复快照贡献零增量，累计计数下降作为计数重置处理。只有 last_token_usage 且带明确 request_id/turn_id 的记录可以按请求计数。一旦观察到会话累计值，后续只采用累计值。只有 last_token_usage 且缺请求身份的记录保留原文，用量保持未知。

Claude 的 input_tokens 加上 cache_read_input_tokens 和 cache_creation_input_tokens 得到完整输入数。OpenAI 格式中的 cached_tokens 已包含于 input_tokens。Claude 同一 message.id 的分段 usage 视为该请求的更新快照。格式识别覆盖上述字段，宿主版本变化时仍可检查原始行补充适配。

## 历史检索和证据

```text
scope-recall context pack --db D:/scope-data/context.sqlite3 "构建 失败" --project D:/repo --limit 12 --max-chars 12000
scope-recall context pack --db D:/scope-data/context.sqlite3 "system-reminder" --include-source
scope-recall context get --db D:/scope-data/context.sqlite3 <event_id>
```

检索按空格拆词，任一词命中即可，使用 Unicode casefold 和字面子串匹配。默认搜索解析事件，`--include-source` 同时检索原始记录。每条结果包含事件 ID、主机、会话、项目、模型、时间、源路径与字节偏移。解析事件的 metadata.source_event_id 可以继续取回对应原始记录。

`--max-chars` 限制返回的内容字符总量，被截断的片段标明 content_truncated 和 original_content_chars，完整内容可通过 `get` 读取。pack 返回 untrusted_history 标记，调用方应将历史作为带来源的数据使用。

## 跨主机汇总

每台主机本地采集，用 JSONL 交换事件。传输沿用你自己的 SSH、文件同步或备份渠道。在目标机导入时保留原主机、源路径和事件 ID。

```text
scope-recall context export --db /srv/scope/context.sqlite3 --output /srv/exports/server-events.jsonl --host-id linux-server
scope-recall context import --db D:/scope-data/central-context.sqlite3 --file D:/received/server-events.jsonl
scope-recall context stats --db D:/scope-data/central-context.sqlite3 --group-by host
```

交换格式每行包含 schema_version 和 event。重复导入按事件 ID 去重，格式、ID 或内容校验失败会回滚整次交换文件导入。导出文件采用独占创建，目标已存在时会报错。可组合项目和时间条件生成增量交换文件。

## 共享记忆接入与验证

本地宿主分别作为 entry 连接同一共享记忆库，远程宿主通过已有 remote entry 服务和 MCP 接入。entry grants、项目范围和 capture scope 决定它们的读写范围。[共享库配置](shared-store.md) · [远程接入](remote-entries.md)

接入后，可以在测试项目中通过宿主 A 记录一条可识别的事实，在宿主 B 新会话召回并检查来源，再在无授权项目验证范围隔离。任务交接使用已有 handoff 功能。开发测试使用合成数据验证这些路径，实际部署还需要各宿主启动后的验证。[Codex](install/codex.md) · [Claude Code](install/claude-code.md) · [WorkBuddy](install/workbuddy.md) · [dsh](install/dsh.md)

历史侧车由本机操作系统账户管理，项目过滤属于查询条件。它包含原始日志内容，包括日志里存在的私密片段与宿主指令，保存和交换时按完整会话档案处理。当前提供本机 CLI 和文件交换，自动定时采集可由系统计划任务重复执行 ingest。事件历史查询通过 context CLI 使用，记忆检索通过已有 MCP 使用。

宿主未记录或未开放的系统提示、隐藏运行上下文和工具轨迹无法补齐。dsh 压缩原生日志需要可用的 JSONL 导出。本功能验证覆盖合成格式与已有共享记忆回归，实际安装版本的字段覆盖以本机日志为准。
