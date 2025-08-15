import asyncio
import logging
from temporalio import Worker
from temporalio.client import Client
from .config.settings import settings

# 导入所有活动和工作流
from .activities.file_activities import (
    upload_file_activity,
    validate_file_activity,
    cleanup_temp_files_activity,
)
from .activities.haystack_activities import (
    process_document_with_haystack,
    store_document_embeddings,
)
from .activities.notification_activities import (
    send_completion_notification,
    update_workflow_status,
)
from .workflows.document_processing_workflow import (
    DocumentProcessingWorkflow,
    BatchDocumentProcessingWorkflow,
)

# 配置日志
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def main():
    """启动Temporal Worker"""
    # 连接到Temporal服务
    client = await Client.connect(settings.temporal_host)

    # 创建Worker
    worker = Worker(
        client,
        task_queue=settings.temporal_task_queue,
        workflows=[DocumentProcessingWorkflow, BatchDocumentProcessingWorkflow],
        activities=[
            upload_file_activity,
            validate_file_activity,
            cleanup_temp_files_activity,
            process_document_with_haystack,
            store_document_embeddings,
            send_completion_notification,
            update_workflow_status,
        ],
        max_concurrent_activities=10,
        max_concurrent_workflows=5,
    )

    logger.info(f"启动Worker，监听任务队列: {settings.temporal_task_queue}")

    # 运行Worker
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
