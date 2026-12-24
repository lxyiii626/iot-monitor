# 云边协同环境监测系统（iot-monitor）

> 基于 MQTT 的云边协同物联网环境监测 Demo：边缘采集 → 消息中间件 → 云端汇聚 → 实时大屏，并集成 **边缘端本地 LLM 推理** 与 **云端 AI 对话助手**。

Cloud-edge IoT environmental monitoring system built with Python: MQTT telemetry, on-device LLM inference, Flask + SQLite cloud service, real-time SSE dashboard and an AI chat assistant.

## 功能特性

- **边缘网关**（`edge_gateway.py`）：模拟 3 类传感器（温度 `DEV-T01` / 湿度 `DEV-H01` / 光照 `DEV-L01`）和 1 个执行器（风机 `DEV-F01`）；采样周期 1s、批量上报窗口 5s、心跳周期 15s；温度超过 30℃ 触发异常告警（带滞回 + 30s 冷却防抖）；支持边缘本地 LLM 推理。
- **轻量 MQTT Broker**（`broker.py`）：纯 Python `asyncio` 实现的 MQTT 3.1.1 Broker（QoS 0），支持 CONNECT / SUBSCRIBE / UNSUBSCRIBE / PUBLISH / PING，无需 Mosquitto。
- **云端服务**（`cloud_services.py`）：Flask REST API + SSE 实时推送；SQLite 时序存储；设备/边缘离线清扫；跨边缘分析（`cloud_llm.py`）并向边缘下发模型与配置。
- **实时大屏**（`dashboard.html`）：ECharts 温/湿/光曲线、实时事件流、设备在线状态、远程指令下发、AI 对话助手。
- **AI 对话助手**：接入 OpenAI 兼容的 `/v1/chat/completions` 接口（DeepSeek / Ollama 等在线或本地模型）；系统提示词 + 实时数据快照 + 最近 10 轮上下文；未配置模型时自动降级为本地规则回答。
- **编排与自愈**（`run_system.py`）：依赖检查/安装、端口仲裁、按序拉起 broker/cloud/edge、健康门禁、自愈重启；`Ctrl+C` 优雅退出并清理子进程。
- **测试**：`pytest` 覆盖复合键隔离、聚合分页、模型下发、离线清扫、阈值热更新等（4 个测试文件，15 个用例）。

## 界面截图

![实时监控大屏与 AI 对话助手](docs/dashboard.png)

> 实时温/湿/光曲线、事件流、远程指令下发与 AI 对话助手（示例：向 `DEV-F01` 下发风机指令，并向助手询问当前温度）。

## 架构

```
┌───────────────────────┐  MQTT(1883)  ┌───────────────────┐  MQTT   ┌──────────────────────────┐  HTTP/SSE  ┌────────────────────┐
│  edge_gateway.py       │ ───────────▶ │  broker.py         │ ──────▶ │  cloud_services.py        │ ─────────▶ │  dashboard.html     │
│  传感器模拟 / 异常检测   │              │  asyncio MQTT3.1.1 │         │  Flask + SQLite + SSE     │            │  ECharts 实时大屏    │
│  本地 LLM 推理 / 执行器  │ ◀─────────── │  QoS 0（演示用）    │ ◀────── │  cloud_llm.py 跨边缘分析   │            │  AI 对话助手         │
└───────────────────────┘  指令/模型/配置  └───────────────────┘  模型/配置 └──────────────────────────┘            └────────────────────┘
                                     ▲
                                     │ 启动 / 健康检查 / 自愈
                           ┌──────────────────────┐
                           │  run_system.py 编排    │
                           └──────────────────────┘
```

## 技术栈

| 层 | 技术 |
|---|---|
| 语言 | Python 3.10+（开发环境 3.13） |
| 通信 | MQTT 3.1.1（自研 asyncio Broker + paho-mqtt 客户端） |
| 云端 | Flask、SSE（Server-Sent Events）、SQLite |
| 前端 | 原生 HTML/CSS/JS + ECharts |
| AI | OpenAI 兼容 `chat/completions` 接口（DeepSeek / Ollama） |
| 测试 | pytest |

## 目录结构

```
iot-monitor/
├─ run_system.py        # 一键编排：依赖检查 → 启动 → 健康检查 → 自愈
├─ config.py            # 全局配置（自动加载 .env，环境变量优先）
├─ broker.py            # 自研 asyncio MQTT 3.1.1 Broker（QoS 0）
├─ edge_gateway.py      # 边缘网关：传感器模拟 / 本地推理 / 异常检测 / 指令执行
├─ cloud_services.py    # 云端：SQLite、REST API、SSE、AI 对话助手
├─ cloud_llm.py         # 云端跨边缘分析与模型推送
├─ dashboard.html       # 实时大屏 + AI 对话
├─ static/echarts.min.js
├─ tests/               # pytest（15 个用例）
├─ _verify.py           # 冒烟验证脚本（遥测贯通 + 指令回执 + health）
├─ requirements.txt
└─ .env.example         # 配置模板（复制为 .env 使用）
```

## 快速开始

### 1. 安装依赖

```bash
pip install -r requirements.txt
```

### 2. 启动

```bash
python run_system.py
```

编排器会自动完成：

1. 检查组件与依赖（缺失的依赖会尝试自动安装）；
2. 仲裁空闲端口（broker 1883 / web 5080，被占用则顺延）；
3. 依次启动 `broker.py` → `cloud_services.py` → `edge_gateway.py`；
4. 健康门禁通过后进入自愈监控循环（`Ctrl+C` 优雅退出）。

### 3. 打开大屏

浏览器访问：<http://127.0.0.1:5080>

### 4. 冒烟验证（可选）

```bash
python _verify.py
```

### 5. 运行测试

```bash
pytest -q
```

> **移植提示**：`run_system.py` 顶部的 `VENV_PY` / `LOG_FILE` 与 `config.py` 的 `DATA_DIR` 目前写的是作者本机绝对路径，换机器运行时请先改成自己的路径（数据库位置也可用 `DB_PATH` 环境变量覆盖）。

## 配置说明

所有配置均可通过环境变量或项目根目录 `.env` 覆盖。项目内置标准库实现的 `.env` 加载（无需 python-dotenv），环境变量优先级高于 `.env`。可参考 `.env.example`。

| 变量 | 默认值 | 说明 |
|---|---|---|
| `BROKER_HOST` / `BROKER_PORT` | `127.0.0.1` / `1883` | MQTT Broker 监听地址 |
| `WEB_HOST` / `WEB_PORT` | `127.0.0.1` / `5080` | 云端 Web 服务地址 |
| `PROJECT` | `env` | MQTT 主题命名空间 |
| `EDGE_ID` | `EGW-001` | 边缘节点 ID |
| `EDGE_IDS` | 同 `EDGE_ID` | 多边缘启动列表（逗号分隔，`run_system.py` 使用），如 `EGW-001,EGW-002` |
| `TELEMETRY_INTERVAL` | `1.0` | 每设备采样/发布周期（秒） |
| `BATCH_WINDOW` | `5.0` | 边缘批量上报窗口（秒） |
| `HEARTBEAT_INTERVAL` | `15.0` | 心跳周期（秒） |
| `TEMP_ALERT_THRESHOLD` | `30.0` | 温度告警阈值（℃） |
| `DB_PATH` | 见 `config.py` / `.env.example` | SQLite 数据库文件路径 |

### AI 模型配置（可选）

**对话助手（云端）** — 任意 OpenAI 兼容服务，例如：

```ini
# DeepSeek 在线 API
LLM_BASE_URL=https://api.deepseek.com/v1
LLM_API_KEY=sk-你的Key
LLM_MODEL=deepseek-chat
```

```ini
# 本地 Ollama
LLM_BASE_URL=http://127.0.0.1:11434/v1
LLM_API_KEY=
LLM_MODEL=qwen2.5:3b
```

三项都留空时，对话助手自动降级为**本地规则回答**（基于实时读数），无需模型也能演示。

**边缘端推理（可选）**：

```ini
EDGE_LLM_BASE_URL=http://127.0.0.1:11434
EDGE_LLM_MODEL=qwen2.5:3b
```

留空时边缘使用内置启发式推理。

## MQTT 主题

| 方向 | 主题 | 说明 |
|---|---|---|
| Edge → Cloud | `env/edge/{edge_id}/batch/telemetry` | 批量遥测 |
| Edge → Cloud | `env/edge/{edge_id}/heartbeat` | 心跳 |
| Edge → Cloud | `env/edge/{edge_id}/alert/anomaly` | 异常告警 |
| Edge → Cloud | `env/edge/{edge_id}/llm/result` | 边缘本地推理结果 |
| Edge → Cloud | `env/edge/{edge_id}/model/request` | 重连后请求当前模型 |
| Cloud → Edge | `env/cloud/cmd/{edge_id}/{device_id}/{action}` | 控制指令（如 `fan_control`） |
| Edge → Cloud | `env/edge/{edge_id}/device/{device_id}/cmdack/{command_id}` | 指令回执 |
| Cloud → Edge | `env/cloud/config/{edge_id}` | 配置热更新 |
| Cloud → Edge | `env/cloud/model/{edge_id}` | 模型推送 |

## 主要 REST 接口

| 接口 | 说明 |
|---|---|
| `GET /api/devices` | 设备列表与在线状态 |
| `GET /api/telemetry` | 遥测查询（支持 `agg=avg/min/max`、`bucket` 分桶与分页） |
| `GET /api/latest` | 最新读数 |
| `GET /api/edges` | 边缘节点列表 |
| `GET/POST /api/commands`、`GET /api/commands/<id>` | 指令下发与状态查询 |
| `POST /api/chat` | AI 对话助手（请求体 `{"question": "..."}`） |
| `GET /api/health` | 健康检查 |
| `GET /stream` | SSE 实时事件流 |

## 已知限制

- 本项目为**本地演示原型**：Broker 未启用认证/ACL/TLS；SQLite 为单文件时序存储；仅适合 localhost 演示与学习。
- 传感器数据为模拟生成，尚未接入真实硬件。
- 对话历史保存在进程内存中，服务重启或页面刷新后清空。
- 生产部署建议：使用 EMQX / Mosquitto（开启认证与 ACL、TLS）、时序数据库（InfluxDB / TDengine）、独立消息队列与多实例部署。
