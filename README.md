# Flink MCP Server

这个 MCP 服务通过 Flink JobManager REST API 只读查询 Flink 集群，适合让 agent 在 DolphinScheduler 提交 Flink 工作流后自动判断作业是否提交成功、是否运行、是否结束、失败原因是什么。

## 功能

- `check_flink_connection`: 检查 Flink REST API 是否可访问。
- `list_flink_jobs`: 列出作业，可按状态和名称过滤。
- `find_flink_job`: 按 job id 或名称查找最近的作业。
- `get_flink_job_status`: 查询单个作业状态并给出 `success/running/failed/terminal` 判断。
- `get_flink_job_exceptions`: 获取作业异常和堆栈。
- `diagnose_flink_job`: 汇总作业详情、失败 vertex、异常和 checkpoint 失败信息。
- `get_flink_job_execution_result`: 查询 Flink 1.19 的作业执行结果接口。
- `get_flink_jobmanager_log_url`: 查询作业关联的 JobManager 日志 URL。
- `wait_for_flink_job`: 轮询直到作业进入目标状态或终态。
- `flink_rest_get`: 受限 GET 透传，用于查询其它 Flink REST 端点。

当前按 Flink `1.19.2` 使用的 REST API 设计。异常优先解析 `exceptionHistory.entries`，同时兼容旧字段 `root-exception` 和 `all-exceptions`。

## 配置

默认连接 `http://localhost:8081`。常用环境变量：

```powershell
$env:FLINK_REST_URL = "http://your-jobmanager:8081"
$env:FLINK_REST_TIMEOUT_SECONDS = "10"
```

也可以配置多个 JobManager 地址，服务会按顺序尝试：

```powershell
$env:FLINK_REST_URLS = "http://jm-1:8081,http://jm-2:8081"
```

认证可选：

```powershell
$env:FLINK_REST_BEARER_TOKEN = "token"
# 或
$env:FLINK_REST_USERNAME = "user"
$env:FLINK_REST_PASSWORD = "password"
```

额外 header：

```powershell
$env:FLINK_REST_HEADERS_JSON = '{"X-Env":"prod"}'
```

## 启动

在当前目录直接启动：

```powershell
python .\run_flink_mcp.py
```

作为 MCP stdio server 配到客户端，例如：

```json
{
  "mcpServers": {
    "flink": {
      "command": "D:\\Environment\\Python\\Python314\\python.exe",
      "args": ["D:\\workspace\\flink-mcp\\run_flink_mcp.py"],
      "cwd": "D:\\workspace\\flink-mcp",
      "env": {
        "FLINK_REST_URL": "http://your-jobmanager:8081"
      }
    }
  }
}
```

如果必须通过 `.cmd` 启动，在 Windows 客户端里建议走 `cmd /c`：

```json
{
  "mcpServers": {
    "flink": {
      "command": "cmd",
      "args": ["/c", "D:\\workspace\\flink-mcp\\run_flink_mcp.cmd"],
      "env": {
        "FLINK_REST_URL": "http://your-jobmanager:8081"
      }
    }
  }
}
```

连接失败时先在项目目录验证：

```powershell
python .\scripts\smoke_list_tools.py
```

如果这里成功，但 opencode 或 Claude Code 失败，通常是客户端没有继承同一个 `python`、`PATH` 或环境变量。此时建议把 `command` 改成 `python.exe` 的绝对路径。

## 推荐 agent 流程

1. DolphinScheduler 提交 Flink 工作流后，调用 `find_flink_job` 用作业名称或 job id 定位 Flink job。
2. 调用 `wait_for_flink_job` 等待 `RUNNING`、`FINISHED` 或失败终态。
3. 如果失败，调用 `diagnose_flink_job` 或 `get_flink_job_exceptions` 获取 `exceptionHistory`、root exception 和 stacktrace。
4. agent 根据异常修改 Flink SQL 后重新提交。
