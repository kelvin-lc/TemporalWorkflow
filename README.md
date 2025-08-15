# Temporal + Haystack 2 集成项目 🚀

> 一个基于 Temporal 工作流引擎和 Haystack 2 框架的智能文档处理系统，使用 FastAPI 构建 RESTful API，支持文档上传、处理、嵌入生成和摘要提取。

[![Python](https://img.shields.io/badge/Python-3.12+-blue.svg)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.100+-green.svg)](https://fastapi.tiangolo.com/)
[![Haystack](https://img.shields.io/badge/Haystack-2.0+-purple.svg)](https://haystack.deepset.ai/)
[![Temporal](https://img.shields.io/badge/Temporal-1.15.0+-blue.svg)](https://temporal.io/)
[![uv](https://img.shields.io/badge/uv-package%20manager-yellow.svg)](https://github.com/astral-sh/uv)

## 📋 项目概述

Temporal WorkFlow 是一个现代化的文档处理工作流管理平台，集成了 AI 文档处理能力，包括文档解析、嵌入生成、摘要提取等功能。

### Workflow对比其他工具

| 工具                       | 类别                    | 是否支持长任务 | 是否有状态 | 特点                            |
| ------------------------ | --------------------- | ------- | ----- | ----------------------------- |
| **Temporal**             | 工作流平台                 | ✅       | ✅     | 工业级最佳实践，分布式服务编排、长事务、幂等重试      |
| **Airflow**              | DAG 调度器               | ❌       | ❌     | 数据工程首选，ETL 批任务调度              |
| **Argo Workflows**       | Kubernetes-native     | ✅       | ❌     | 更偏向容器任务编排，依赖 K8s 生态           |
| **Prefect**              | 更现代的 Airflow 替代       | 部分      | 部分    | 主打易用，轻量化 DAG 编排               |
| **Haystack**             | AI/RAG 流水线框架          | ❌       | ❌     | 面向 LLM/RAG 的推理流水线编排，丰富 NLP 组件 |


### ✨ 核心特性

- 🔄 **工作流编排** - 使用 Temporal 管理复杂的文档处理流程
- 📄 **文档处理** - 集成 Haystack 2 处理 PDF 和文本文档
- 🔍 **文档嵌入** - 生成文档向量嵌入用于语义搜索
- 📋 **自动摘要** - 智能生成文档摘要
- 🏷️ **关键词提取** - 自动提取文档关键词
- 📦 **批量处理** - 支持多文件批量处理
- 🔄 **状态跟踪** - 实时查询处理状态和进度
- 🚨 **通知系统** - 处理完成自动通知
- 💪 **高可用性** - 基于 Temporal 的可靠性保证
- 🛡️ **类型安全** - 基于 Pydantic 的数据验证
- 📱 **交互友好** - 自动生成 Swagger 文档

## 🏗️ 系统架构

```
┌─────────────┐    ┌──────────────┐    ┌─────────────┐
│   Client    │───▶│  FastAPI App │───▶│  Temporal   │
│             │    │              │    │  Client     │
└─────────────┘    └──────────────┘    └─────────────┘
                            │                   │
                            ▼                   ▼
                   ┌──────────────┐    ┌─────────────┐
                   │   File       │    │  Temporal   │
                   │   Upload     │    │  Worker     │
                   └──────────────┘    └─────────────┘
                                              │
                                              ▼
                                    ┌─────────────┐
                                    │  Haystack 2 │
                                    │  Pipeline   │
                                    └─────────────┘
```

## 📁 项目结构

### 重新组织后的目录结构

```
TemporalWorkflow/
├── src/                           # 所有 Python 源代码
│   ├── __init__.py
│   ├── config/                    # 配置管理
│   │   ├── __init__.py
│   │   └── settings.py           # 项目设置
│   ├── models/                    # 数据模型
│   │   ├── __init__.py
│   │   └── data_models.py        # Pydantic 数据模型
│   ├── activities/                # Temporal 活动
│   │   ├── __init__.py
│   │   ├── file_activities.py    # 文件处理活动
│   │   ├── haystack_activities.py # Haystack 文档处理活动
│   │   └── notification_activities.py # 通知活动
│   ├── workflows/                 # Temporal 工作流
│   │   ├── __init__.py
│   │   └── document_processing_workflow.py # 文档处理工作流
│   ├── utils/                     # 工具函数
│   │   ├── __init__.py
│   │   └── helpers.py            # 辅助工具
│   ├── app.py                    # FastAPI Web 应用
│   ├── client.py                 # Temporal 客户端
│   └── worker.py                 # Temporal Worker
├── main.py                       # 主入口脚本
├── run_app.py                    # Web 应用启动脚本
├── run_worker.py                 # Worker 启动脚本
├── run_client.py                 # 客户端示例脚本
├── pyproject.toml                # 项目配置和依赖
├── docker/
│   └── docker-compose.yml       # Docker 配置
└── tests/                        # 测试目录
```

### 🏢 架构组件说明

- **src/config/** - 配置管理模块，包含环境变量和设置管理
- **src/models/** - 数据模型定义，使用 Pydantic 进行数据验证
- **src/activities/** - Temporal 活动定义，包含文件处理、文档处理和通知功能
- **src/workflows/** - Temporal 工作流定义，编排活动执行顺序
- **src/utils/** - 通用工具函数和辅助模块
- **src/app.py** - FastAPI Web 应用主文件
- **src/client.py** - Temporal 客户端封装
- **src/worker.py** - Temporal Worker 实现

## 🚀 快速开始

### 🔧 环境要求

- 🐍 **Python**: 3.12+
- 📦 **包管理器**: [uv](https://github.com/astral-sh/uv)
- 🔄 **Temporal**: 本地或远程 Temporal 服务

### 📦 安装步骤

#### 1. 克隆项目
```bash
git clone https://github.com/your-org/TemporalWorkflow
cd TemporalWorkflow
```

#### 2. 安装依赖
```bash
# 安装uv (如果未安装)
curl -LsSf https://astral.sh/uv/install.sh | sh

# 同步依赖
uv sync
```

#### 3. 启动依赖服务

使用 Docker Compose 启动 Temporal 和相关服务：

```bash
cd docker
docker-compose up -d
```

#### 4. 配置环境变量

创建 `.env` 文件：

```bash
# Temporal 配置
TEMPORAL_HOST=localhost:7233
TEMPORAL_NAMESPACE=default
TEMPORAL_TASK_QUEUE=document-processing-queue

# 可选服务配置
ELASTICSEARCH_HOST=localhost:9200
REDIS_HOST=localhost:6379

# AI 服务配置（可选）
OPENAI_API_KEY=your_openai_api_key
HUGGINGFACE_TOKEN=your_hf_token

# 文件存储配置
UPLOAD_DIR=./uploads
PROCESSED_DIR=./processed
```

### 🚀 启动服务

#### 方式一：使用主入口脚本（推荐）

```bash
# 启动 FastAPI Web 服务
python main.py app

# 启动 Temporal Worker
python main.py worker

# 运行客户端示例
python main.py client

# 显示帮助信息
python main.py help
```

#### 方式二：直接运行启动脚本

```bash
# 启动 Web 服务
python run_app.py

# 启动 Worker
python run_worker.py

# 运行客户端示例
python run_client.py
```

#### 方式三：开发模式启动

```bash
# 开发模式 (热重载)
uv run uvicorn src.app:app --reload --host 0.0.0.0 --port 8000
```

#### 🌐 服务访问地址

- **API服务**: http://localhost:8000
- **交互文档**: http://localhost:8000/docs
- **健康检查**: http://localhost:8000/health
- **Temporal UI**: http://localhost:8233

## 📖 API 使用指南

### 🔍 核心接口

#### 处理单个文档

```bash
curl -X POST "http://localhost:8000/process/document" \
     -F "file=@example.pdf" \
     -F 'options={"store_embeddings": true, "cleanup_temp_files": true}'
```

#### 批量处理文档

```bash
curl -X POST "http://localhost:8000/process/batch" \
     -F "files=@doc1.pdf" \
     -F "files=@doc2.txt" \
     -F 'options={"max_concurrent": 2}'
```

#### 查询处理状态

```bash
curl "http://localhost:8000/status/{workflow_id}"
```

#### 取消处理

```bash
curl -X DELETE "http://localhost:8000/cancel/{workflow_id}"
```

#### 列出工作流

```bash
curl "http://localhost:8000/workflows?status=running"
```

### 📊 响应格式

#### 处理响应

```json
{
  "workflow_id": "doc_processing_abc123",
  "status": "started",
  "message": "文档处理已启动"
}
```

#### 状态响应

```json
{
  "workflow_id": "doc_processing_abc123",
  "status": "running",
  "progress": 0.6,
  "current_step": "processing_with_haystack",
  "file_id": "abc123_document.pdf",
  "processing_result": {
    "file_id": "abc123_document.pdf",
    "status": "success",
    "extracted_text": "文档内容...",
    "summary": "文档摘要...",
    "keywords": ["关键词1", "关键词2"],
    "processing_time": 15.3
  }
}
```

## 🧪 开发和测试

### 🔍 代码风格

```bash
# 代码格式化
uv run black src/
uv run isort src/

# 类型检查
uv run mypy src/

# 代码质量检查
uv run flake8 src/
```

### 🧪 运行测试

```bash
# 运行所有测试
uv run pytest

# 运行特定测试
uv run pytest tests/test_api.py

# 生成覆盖率报告
uv run pytest --cov=src --cov-report=html
```

### 🛠️ 开发指南

#### 添加新的 Activity

1. 在 `src/activities/` 目录下创建新的 activity 文件
2. 使用 `@activity.defn` 装饰器定义 activity
3. 在 `src/worker.py` 中注册新的 activity

#### 扩展工作流

1. 在 `src/workflows/` 目录下修改或创建工作流
2. 使用 `@workflow.defn` 装饰器定义工作流
3. 在 `src/worker.py` 中注册新的工作流

#### 自定义 Haystack Pipeline

修改 `src/activities/haystack_activities.py` 中的 pipeline 创建函数来自定义处理逻辑。

## 🐳 部署

### Docker 部署

```bash
# 构建镜像
docker build -t temporal-haystack-app .

# 运行容器
docker run -p 8000:8000 temporal-haystack-app
```

## 📈 开发路线图

### ✅ 已完成功能

- [x] 基础 Temporal + Haystack 2 集成
- [x] 文档处理工作流（PDF、文本）
- [x] 文档嵌入生成和存储
- [x] 自动摘要和关键词提取
- [x] 批量文档处理
- [x] FastAPI REST API 接口
- [x] 实时状态跟踪
- [x] 错误处理和重试机制
- [x] Docker 支持

### 🚧 进行中

- [ ] 更多文档格式支持（Word、Excel 等）
- [ ] 高级 RAG 功能集成
- [ ] 用户认证和权限管理

### 📋 计划功能

- [ ] 工作流可视化编辑器
- [ ] 实时执行状态监控Dashboard
- [ ] 分布式 Worker 集群
- [ ] 可观测性体系集成
  - [ ] OpenTelemetry 链路追踪
  - [ ] Prometheus 指标监控
  - [ ] Grafana 可视化仪表盘
- [ ] 自动化测试覆盖
- [ ] CI/CD 流水线

## 🔍 监控和日志

- **Temporal UI**: http://localhost:8233
- **API 文档**: http://localhost:8000/docs
- **健康检查**: http://localhost:8000/health

## 🤝 贡献指南

我们欢迎任何形式的贡献！

### 🔧 开发流程

1. Fork 本项目
2. 创建功能分支: `git checkout -b feature/amazing-feature`
3. 提交更改: `git commit -m 'Add amazing feature'`
4. 推送分支: `git push origin feature/amazing-feature`
5. 提交 Pull Request

### 📝 代码规范

- 遵循 PEP 8 代码规范
- 使用类型注解
- 编写完善的文档字符串
- 确保测试覆盖率 > 80%

## 📄 许可证

本项目采用 [MIT License](LICENSE) 许可证。

## 📧 联系我们

- **Issues**: [GitHub Issues](https://github.com/your-org/TemporalWorkflow/issues)
- **Discussions**: [GitHub Discussions](https://github.com/your-org/TemporalWorkflow/discussions)
- **Email**: your-email@example.com

---

⭐ 如果这个项目对你有帮助，请给我们一个 Star！