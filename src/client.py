import asyncio
import uuid
from temporalio.client import Client
from .config.settings import settings
from .workflows.document_processing_workflow import (
    DocumentProcessingWorkflow,
    BatchDocumentProcessingWorkflow,
)
from .models.data_models import ProcessingResult
from typing import Optional
import json
from datetime import timedelta


class TemporalClient:
    """Temporal客户端封装类"""

    def __init__(self):
        self.client: Optional[Client] = None

    async def connect(self):
        """连接到Temporal服务"""
        if not self.client:
            self.client = await Client.connect(settings.temporal_host)

    async def process_document(
        self, file_data: bytes, filename: str, mime_type: str, options: dict = None
    ) -> tuple[str, ProcessingResult]:
        """处理单个文档"""
        await self.connect()

        workflow_id = f"doc_processing_{uuid.uuid4().hex}"

        # 启动工作流
        handle = await self.client.start_workflow(
            DocumentProcessingWorkflow.run,
            args=[file_data, filename, mime_type, options or {}],
            id=workflow_id,
            task_queue=settings.temporal_task_queue,
            execution_timeout=timedelta(minutes=30),
        )

        # 等待结果
        result = await handle.result()

        return workflow_id, result

    async def process_documents_batch(
        self, file_batch: list, options: dict = None
    ) -> tuple[str, dict]:
        """批量处理文档"""
        await self.connect()

        workflow_id = f"batch_processing_{uuid.uuid4().hex}"

        # 启动批量处理工作流
        handle = await self.client.start_workflow(
            BatchDocumentProcessingWorkflow.run,
            args=[file_batch, options or {}],
            id=workflow_id,
            task_queue=settings.temporal_task_queue,
            execution_timeout=timedelta(hours=2),
        )

        # 等待结果
        result = await handle.result()

        return workflow_id, result

    async def get_workflow_status(self, workflow_id: str) -> dict:
        """获取工作流状态"""
        await self.connect()

        try:
            handle = self.client.get_workflow_handle(workflow_id)
            status = await handle.query(DocumentProcessingWorkflow.get_status)
            return status
        except Exception as e:
            return {"error": str(e), "status": "not_found"}

    async def cancel_workflow(self, workflow_id: str) -> bool:
        """取消工作流"""
        await self.connect()

        try:
            handle = self.client.get_workflow_handle(workflow_id)
            await handle.signal(DocumentProcessingWorkflow.cancel_processing)
            await handle.cancel()
            return True
        except Exception as e:
            print(f"取消工作流失败: {e}")
            return False

    async def list_workflows(self, status_filter: str = None) -> list:
        """列出工作流"""
        await self.connect()

        # 构建查询条件
        query = "WorkflowType = 'DocumentProcessingWorkflow'"
        if status_filter:
            query += f" AND ExecutionStatus = '{status_filter}'"

        workflows = []
        async for workflow in self.client.list_workflows(query):
            workflows.append(
                {
                    "id": workflow.id,
                    "type": workflow.workflow_type,
                    "status": workflow.status,
                    "start_time": workflow.start_time,
                    "execution_time": workflow.execution_time,
                }
            )

        return workflows


# 全局客户端实例
temporal_client = TemporalClient()


async def example_usage():
    """使用示例"""

    # 处理单个文档
    with open("example.pdf", "rb") as f:
        file_data = f.read()

    workflow_id, result = await temporal_client.process_document(
        file_data=file_data,
        filename="example.pdf",
        mime_type="application/pdf",
        options={"store_embeddings": True, "cleanup_temp_files": True},
    )

    print(f"工作流ID: {workflow_id}")
    print(f"处理结果: {result}")

    # 查询状态
    status = await temporal_client.get_workflow_status(workflow_id)
    print(f"工作流状态: {status}")


if __name__ == "__main__":
    asyncio.run(example_usage())
