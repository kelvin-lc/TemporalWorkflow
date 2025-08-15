from temporalio import workflow
from datetime import timedelta
from typing import Optional
from ..models.data_models import ProcessingRequest, ProcessingResult, WorkflowStatus
from ..activities.file_activities import (
    upload_file_activity,
    validate_file_activity,
    cleanup_temp_files_activity,
)
from ..activities.haystack_activities import (
    process_document_with_haystack,
    store_document_embeddings,
)
from ..activities.notification_activities import (
    send_completion_notification,
    update_workflow_status,
)


@workflow.defn
class DocumentProcessingWorkflow:
    """文档处理工作流"""

    def __init__(self):
        self.status = "initialized"
        self.current_step = "starting"
        self.progress = 0.0
        self.processing_request: Optional[ProcessingRequest] = None
        self.processing_result: Optional[ProcessingResult] = None

    @workflow.run
    async def run(
        self, file_data: bytes, filename: str, mime_type: str, options: dict = None
    ) -> ProcessingResult:
        """运行文档处理工作流"""
        workflow_id = workflow.info().workflow_id
        options = options or {}

        try:
            # 步骤1: 文件上传
            await self._update_status(workflow_id, "running", 0.1, "uploading_file")
            self.processing_request = await workflow.execute_activity(
                upload_file_activity,
                args=[file_data, filename, mime_type],
                start_to_close_timeout=timedelta(minutes=5),
                retry_policy=workflow.RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    maximum_interval=timedelta(minutes=1),
                    maximum_attempts=3,
                ),
            )

            # 步骤2: 文件验证
            await self._update_status(workflow_id, "running", 0.2, "validating_file")
            await workflow.execute_activity(
                validate_file_activity,
                args=[self.processing_request],
                start_to_close_timeout=timedelta(minutes=2),
                retry_policy=workflow.RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    maximum_interval=timedelta(seconds=30),
                    maximum_attempts=3,
                ),
            )

            # 步骤3: Haystack文档处理
            await self._update_status(
                workflow_id, "running", 0.3, "processing_with_haystack"
            )
            self.processing_result = await workflow.execute_activity(
                process_document_with_haystack,
                args=[self.processing_request],
                start_to_close_timeout=timedelta(
                    minutes=15
                ),  # Haystack处理可能需要更长时间
                retry_policy=workflow.RetryPolicy(
                    initial_interval=timedelta(seconds=5),
                    maximum_interval=timedelta(minutes=2),
                    maximum_attempts=2,
                ),
            )

            # 检查Haystack处理结果
            if self.processing_result.status != "success":
                await self._handle_processing_failure(workflow_id)
                return self.processing_result

            # 步骤4: 存储文档嵌入（可选）
            if options.get("store_embeddings", True):
                await self._update_status(
                    workflow_id, "running", 0.8, "storing_embeddings"
                )
                await workflow.execute_activity(
                    store_document_embeddings,
                    args=[self.processing_result],
                    start_to_close_timeout=timedelta(minutes=5),
                    retry_policy=workflow.RetryPolicy(
                        initial_interval=timedelta(seconds=1),
                        maximum_interval=timedelta(minutes=1),
                        maximum_attempts=2,
                    ),
                )

            # 步骤5: 发送完成通知
            await self._update_status(
                workflow_id, "running", 0.9, "sending_notification"
            )
            await workflow.execute_activity(
                send_completion_notification,
                args=[self.processing_result],
                start_to_close_timeout=timedelta(minutes=2),
            )

            # 步骤6: 清理临时文件（可选）
            if options.get("cleanup_temp_files", True):
                try:
                    await workflow.execute_activity(
                        cleanup_temp_files_activity,
                        args=[self.processing_request.file_id],
                        start_to_close_timeout=timedelta(minutes=2),
                    )
                except Exception:
                    pass  # 忽略清理错误

            # 最终状态更新
            await self._update_status(workflow_id, "completed", 1.0, "finished")
            self.status = "completed"

            return self.processing_result

        except Exception as e:
            # 处理失败
            await self._handle_processing_failure(workflow_id, str(e))
            if self.processing_result is None:
                self.processing_result = ProcessingResult(
                    file_id=(
                        self.processing_request.file_id
                        if self.processing_request
                        else "unknown"
                    ),
                    status="failed",
                    error_message=str(e),
                    processing_time=0.0,
                )
            return self.processing_result

    async def _update_status(
        self, workflow_id: str, status: str, progress: float, step: str
    ):
        """更新工作流状态"""
        self.status = status
        self.progress = progress
        self.current_step = step

        try:
            await workflow.execute_activity(
                update_workflow_status,
                args=[workflow_id, status, progress, step],
                start_to_close_timeout=timedelta(seconds=30),
            )
        except Exception:
            pass  # 忽略状态更新错误

    async def _handle_processing_failure(
        self, workflow_id: str, error_message: str = None
    ):
        """处理失败情况"""
        self.status = "failed"
        await self._update_status(
            workflow_id,
            "failed",
            self.progress,
            f"error: {error_message or 'processing_failed'}",
        )

    @workflow.query
    def get_status(self) -> dict:
        """查询工作流状态"""
        return {
            "status": self.status,
            "progress": self.progress,
            "current_step": self.current_step,
            "file_id": (
                self.processing_request.file_id if self.processing_request else None
            ),
            "processing_result": (
                self.processing_result.dict() if self.processing_result else None
            ),
        }

    @workflow.signal
    def cancel_processing(self):
        """取消处理信号"""
        self.status = "cancelled"
        # 可以添加具体的取消逻辑


@workflow.defn
class BatchDocumentProcessingWorkflow:
    """批量文档处理工作流"""

    def __init__(self):
        self.processed_files = []
        self.failed_files = []
        self.total_files = 0
        self.completed_files = 0

    @workflow.run
    async def run(self, file_batch: list, options: dict = None) -> dict:
        """运行批量文档处理"""
        workflow_id = workflow.info().workflow_id
        self.total_files = len(file_batch)
        options = options or {}

        # 并行处理多个文件（控制并发数）
        max_concurrent = options.get("max_concurrent", 3)
        semaphore = workflow.Semaphore(max_concurrent)

        async def process_single_file(file_info):
            async with semaphore:
                try:
                    # 启动子工作流处理单个文件
                    child_workflow_id = f"{workflow_id}_file_{file_info['filename']}"
                    result = await workflow.execute_child_workflow(
                        DocumentProcessingWorkflow.run,
                        args=[
                            file_info["data"],
                            file_info["filename"],
                            file_info["mime_type"],
                            options,
                        ],
                        id=child_workflow_id,
                        execution_timeout=timedelta(minutes=30),
                    )

                    self.processed_files.append(
                        {
                            "filename": file_info["filename"],
                            "result": result,
                            "status": "success",
                        }
                    )

                except Exception as e:
                    self.failed_files.append(
                        {
                            "filename": file_info["filename"],
                            "error": str(e),
                            "status": "failed",
                        }
                    )

                self.completed_files += 1

        # 创建处理任务
        tasks = [process_single_file(file_info) for file_info in file_batch]

        # 等待所有任务完成
        await workflow.asyncio.gather(*tasks)

        return {
            "total_files": self.total_files,
            "successful_files": len(self.processed_files),
            "failed_files": len(self.failed_files),
            "processed_files": self.processed_files,
            "failed_files": self.failed_files,
        }

    @workflow.query
    def get_batch_status(self) -> dict:
        """查询批量处理状态"""
        progress = (
            self.completed_files / self.total_files if self.total_files > 0 else 0
        )
        return {
            "total_files": self.total_files,
            "completed_files": self.completed_files,
            "progress": progress,
            "successful_files": len(self.processed_files),
            "failed_files": len(self.failed_files),
        }
