
# Workflow 引擎技术对比与架构设计

## 1. Workflow 底层引擎对比

主要是应用场景不一样，由于目前考虑场景不只是AI流水线作业，还有其他场景，所以需要一个支持长任务，有状态，分布式，幂等重试的引擎。Temporal 是最佳选择。

### 1.1 应用场景对比

| 工具                       | 类别                    | 是否支持长任务 | 是否有状态 | 特点                            |
| ------------------------ | --------------------- | ------- | ----- | ----------------------------- |
| **Temporal**             | 工作流平台                 | ✅       | ✅     | 工业级最佳实践，分布式服务编排、长事务、幂等重试      |
| **Airflow**              | DAG 调度器               | ❌       | ❌     | 数据工程首选，ETL 批任务调度              |
| **Argo Workflows**       | Kubernetes-native     | ✅       | ❌     | 更偏向容器任务编排，依赖 K8s 生态           |
| **Prefect**              | 更现代的 Airflow 替代       | 部分      | 部分    | 主打易用，轻量化 DAG 编排               |
| **Haystack**             | AI/RAG 流水线框架          | ❌       | ❌     | 面向 LLM/RAG 的推理流水线编排，丰富 NLP 组件 |

### 1.2 从调度器维度对比

#### Temporal 架构
```mermaid
graph LR
    Client[Client] --> Server[Temporal Server<br/>Scheduler]
    Server --> Worker[Worker]
    Server --> DB[(Database<br/>State Store)]
```

**特点：**
- 统一协调：所有工作流执行都由中心服务器协调
- 状态管理：集中存储所有工作流状态和历史
- 任务分发：决定哪个Worker执行哪个任务
- 时间管理：处理定时器、延迟执行等
- 监控视图：提供统一的监控和可视化界面

#### Haystack 架构
```mermaid
graph LR
    A[Component A<br/>本地执行] --> B[Component B<br/>本地执行]
    B --> C[Component C<br/>本地执行]
    C --> D[Component D<br/>本地执行]
```

**特点：**
- 去中心化：没有中央调度器，组件间直接连接
- 数据流驱动：数据在组件间流动，触发下游处理
- 本地执行：每个组件在当前进程中直接执行
- 同步处理：整个pipeline在单次调用中完成

## 2. 基于 Temporal 的 Workflow 架构

### 2.1 核心概念

- **Temporal Server**：负责 workflow 的调度、重试、状态持久化（可部署在本地 quickstart 或 Temporal Cloud）
- **Temporal Worker (Python)**：注册 workflow + activity。Activity 内部要么直接调用 Haystack（import haystack，在同一进程中执行 workflow），要么通过 HTTP 调用独立部署的 Haystack 服务
- **Haystack Service（可选独立 FastAPI）**：把 Haystack pipeline 封装成 REST API，便于横向扩缩容与语言无关调用
- **其他服务**：OCR、向量 DB、通知/邮件、缓存等，都作为独立 activity 或外部微服务由 activity 调用
- **观测体系**：OpenTelemetry + Jaeger（或 Tempo）采集 traces；Temporal 自带可视化（Temporal Web）

### 2.2 基本架构图

```mermaid
graph TB
    Client[Client] --> Server[Temporal Server]
    Server --> Worker1[Worker 1]
    Server --> Worker2[Worker 2]
    Server --> WorkerN[Worker N]
    Server --> DB[(Database)]
    
    subgraph "Worker Process"
        Worker1 --> Workflow1[Workflow]
        Worker1 --> Activity1[Activities]
    end
```

### 2.3 Temporal 与 Haystack 结合

Temporal在这个项目中扮演着核心的工作流编排引擎角色，而Haystack则作为AI pipeline的执行器，是可替换的。

```python
# 利用两者的优势
@workflow.defn
class DocumentProcessingWorkflow:
    async def run(self, file_data, filename, mime_type):
        # Temporal负责：
        # - 长期状态管理
        # - 错误重试
        # - 分布式协调
        
        # 步骤1：文件处理（可能失败，需要重试）
        request = await workflow.execute_activity(
            upload_file_activity,
            retry_policy=RetryPolicy(maximum_attempts=3)
        )
        
        # 步骤2：调用Haystack处理
        result = await workflow.execute_activity(
            process_with_haystack_activity,  # 这里封装Haystack
            start_to_close_timeout=timedelta(minutes=15)
        )
        
        # 步骤3：后续处理
        await workflow.execute_activity(notify_activity)

@activity.defn
async def process_with_haystack_activity(request):
    # Haystack负责：
    # - 高效的文档处理
    # - ML模型推理
    # - 数据转换pipeline
    
    pipeline = create_processing_pipeline()
    # 快速、同步的处理
    result = pipeline.run({"converter": {"sources": [file_path]}})
    return result
```

### 2.4 详细架构图

```mermaid
graph TB
    subgraph "Client Application"
        Client[Client]
        Client --> |"1. start_workflow()"| Server
        Client --> |"7. query status"| Server
    end
    
    subgraph "Temporal Server (调度中心)"
        Server[Temporal Server]
        TaskQueue[Task Queues]
        DB[(PostgreSQL/MySQL)]
        
        Server --> TaskQueue
        Server --> DB
        DB --> |"workflow history"| Server
    end
    
    subgraph "Worker Process 1"
        Worker1[Worker Process]
        WF1[Workflow Executor]
        ACT1[Activity Executors]
        
        Worker1 --> |"2. poll tasks"| TaskQueue
        TaskQueue --> |"workflow tasks"| WF1
        TaskQueue --> |"activity tasks"| ACT1
        
        subgraph "Activities in Worker 1"
            Act1A[upload_file_activity]
            Act1B[validate_file_activity]
        end
        
        ACT1 --> Act1A
        ACT1 --> Act1B
    end
    
    subgraph "Worker Process 2"
        Worker2[Worker Process]
        WF2[Workflow Executor]
        ACT2[Activity Executors]
        
        Worker2 --> |"2. poll tasks"| TaskQueue
        
        subgraph "Activities in Worker 2"
            Act2A[haystack_activity]
            Act2B[notification_activity]
        end
        
        ACT2 --> Act2A
        ACT2 --> Act2B
    end
    
    subgraph "Worker Process N"
        WorkerN[Worker Process N]
        WFN[Workflow Executor]
        ACTN[Activity Executors]
        
        WorkerN --> |"2. poll tasks"| TaskQueue
    end
    
    WF1 --> |"3. schedule activity"| Server
    WF2 --> |"3. schedule activity"| Server
    ACT1 --> |"6. complete activity"| Server
    ACT2 --> |"6. complete activity"| Server
    
    Server --> |"4. dispatch activity task"| TaskQueue
    TaskQueue --> |"5. execute activity"| ACT1
    TaskQueue --> |"5. execute activity"| ACT2
```

### 2.5 任务分发机制

```mermaid
graph LR
    subgraph "Task Queues"
        WFQ[Workflow Tasks]
        ATQ[Activity Tasks]
    end
    
    subgraph "Worker 1"
        W1[Worker Process]
        W1WF[Workflow Executor]
        W1AT[Activity Executor]
        
        W1 --> W1WF
        W1 --> W1AT
    end
    
    subgraph "Worker 2"
        W2[Worker Process]
        W2WF[Workflow Executor]
        W2AT[Activity Executor]
        
        W2 --> W2WF
        W2 --> W2AT
    end
    
    WFQ --> W1WF
    WFQ --> W2WF
    ATQ --> W1AT
    ATQ --> W2AT
```

### 2.6 执行时序图

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Temporal Server
    participant W1 as Worker 1
    participant W2 as Worker 2
    
    C->>S: start_workflow()
    S->>S: 创建工作流实例
    
    S->>W1: workflow task
    W1->>W1: 执行工作流逻辑
    W1->>W1: workflow.execute_activity()
    W1->>S: 请求执行Activity
    
    S->>S: 创建Activity Task
    S->>W2: activity task (upload_file)
    W2->>W2: 执行upload_file_activity()
    W2->>S: Activity完成
    
    S->>W1: Activity结果
    W1->>W1: 继续工作流逻辑
    W1->>S: 请求下一个Activity
    
    S->>W1: activity task (process_haystack)
    W1->>W1: 执行process_haystack_activity()
    W1->>S: Activity完成
    
    S->>W1: 工作流完成
    W1->>S: 工作流结果
    S->>C: 返回最终结果
```

### 2.7 Worker 内部结构

```mermaid
graph TB
    subgraph Worker["Worker Process"]
        subgraph WF["Workflow Executor"]
            WF_CODE["@workflow.defn<br/>class MyWorkflow:<br/>    async def run(self):<br/>        # 工作流逻辑<br/>        result = await<br/>            workflow.execute_<br/>            activity(...)"]
        end
        
        subgraph ACT["Activity Executors"]
            ACT1["@activity.defn<br/>async def upload_file():<br/>    # 具体业务逻辑"]
            ACT2["@activity.defn<br/>async def process_doc():<br/>    # 调用Haystack"]
        end
    end
```

## 3. 现有基于 Haystack2 的方案改良

### 3.1 整体架构

```mermaid
graph TB
    %% 用户交互层
    subgraph "客户端层"
        UI[Web UI<br/>Swagger Docs]
        CLI[命令行工具<br/>curl/HTTPie]
        SDK[Python SDK<br/>第三方集成]
    end

    %% API网关层
    subgraph "API服务层"
        API[FastAPI Server<br/>端口: 8001]
        AUTH[认证中间件<br/>JWT/Token]
        CORS[CORS中间件<br/>跨域支持]
        LOG[日志中间件<br/>请求追踪]
    end

    %% 业务逻辑层
    subgraph "核心业务层"
        WF_DEF[AI Workflow 定义<br/>CRUD API]
        WF_JOB[AI Workflow 任务<br/>CRUD API]
        DEBUG[调试接口<br/>数据库管理]
    end

    %% 数据访问层
    subgraph "数据访问层"
        CRUD_DEF[Workflow Def<br/>CRUD操作]
        CRUD_JOB[Workflow Job<br/>CRUD操作]
        BASE[Base CRUD<br/>通用操作]
    end

    %% 数据存储层
    subgraph "数据存储层"
        DB[(SQLite/MySQL<br/>MatrixOne)]
        SCHEMA[数据模型<br/>SQLModel]
    end

    %% 未来扩展 - 分布式处理
    subgraph "未来规划 - 分布式处理"
        MQ[消息队列<br/>RabbitMQ/Redis]
        
        subgraph "并发执行集群"
            WORKER1[Workflow Worker 1<br/>Haystack2执行器]
            WORKER2[Workflow Worker 2<br/>Haystack2执行器]
        end
    end
    
    %% 未来扩展 - 监控体系
    subgraph "未来规划 - 可观测性"
        OTEL[OpenTelemetry<br/>链路追踪]
        PROMETHEUS[Prometheus<br/>指标收集]
        GRAFANA[Grafana<br/>可视化监控]
        JAEGER[Jaeger<br/>分布式追踪]
        ALERT[AlertManager<br/>告警系统]
    end

    %% 连接关系
    UI --> API
    CLI --> API
    SDK --> API
    
    API --> AUTH
    API --> CORS
    API --> LOG
    
    AUTH --> WF_DEF
    AUTH --> WF_JOB
    AUTH --> DEBUG
    
    WF_DEF --> CRUD_DEF
    WF_JOB --> CRUD_JOB
    DEBUG --> BASE
    
    CRUD_DEF --> SCHEMA
    CRUD_JOB --> SCHEMA
    BASE --> SCHEMA
    
    SCHEMA --> DB
    
    %% 未来连接（虚线）
    WF_JOB -.-> MQ
    MQ -.-> WORKER1
    MQ -.-> WORKER2
    
    %% 监控连接
    API -.-> OTEL
    WORKER1 -.-> OTEL
    WORKER2 -.-> OTEL
    OTEL -.-> JAEGER
    OTEL -.-> PROMETHEUS
    PROMETHEUS -.-> GRAFANA
    PROMETHEUS -.-> ALERT

    %% 样式
    classDef primary fill:#e1f5fe,stroke:#01579b,stroke-width:2px
    classDef secondary fill:#f3e5f5,stroke:#4a148c,stroke-width:2px
    classDef storage fill:#e8f5e8,stroke:#1b5e20,stroke-width:2px
    classDef future fill:#fff3e0,stroke:#e65100,stroke-width:2px,stroke-dasharray: 5 5
    classDef monitor fill:#fce4ec,stroke:#880e4f,stroke-width:2px,stroke-dasharray: 5 5

    class UI,CLI,SDK primary
    class API,AUTH,CORS,LOG secondary
    class WF_DEF,WF_JOB,DEBUG,CRUD_DEF,CRUD_JOB,BASE secondary
    class DB,SCHEMA storage
    class MQ,WORKER1,WORKER2 future
    class OTEL,PROMETHEUS,GRAFANA,JAEGER,ALERT monitor
```

### 3.2 核心概念

- **ai_workflow_def**: 定义AI pipeline，相当于Class。进一步的优化，把该workflow_def拉起来，暴露为独立API，方便用户直接调用
- **ai_workflow_job**: 执行AI pipeline，相当于用户输入 + Instance

### 3.3 解决的问题

- workflow的运行模块独立出来
- 所有的任务都通过workflow_job来执行，比如上传文件，合并等
- 提供了统一的API接口和数据模型

### 3.4 存在的局限性

- 没有真正的调度，只是按照定义的顺序执行
- 缺乏分布式任务执行能力
- 没有真正的状态管理和容错机制
- 只是把workflow_def拉起来，暴露为独立API，方便用户直接调用

## 4. 总结与对比

### 4.1 架构演进路径

1. **当前 Haystack2 方案**: 简单的API化封装，适合快速原型和单机部署
2. **目标 Temporal 方案**: 企业级分布式工作流引擎，支持复杂的长期任务和状态管理

### 4.2 技术选型建议

| 场景 | 推荐方案 | 理由 |
|------|----------|------|
| 快速原型、简单流水线 | Haystack2 方案 | 部署简单，开发快速 |
| 企业级、长期运行、分布式 | Temporal 方案 | 可靠性高，扩展性强 |
| 混合部署 | 逐步迁移 | 先用 Haystack2，后升级到 Temporal |

### 4.3 迁移路径

```mermaid
graph LR
    A[Haystack2 单体] --> B[Haystack2 + 消息队列]
    B --> C[Temporal + Haystack Activities]
    C --> D[完整 Temporal 生态]
```

这样的演进路径可以确保业务连续性，同时逐步获得 Temporal 的强大能力。