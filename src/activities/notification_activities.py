from temporalio import activity
from ..models.data_models import ProcessingResult, WorkflowStatus
import asyncio
import json
from datetime import datetime


@activity.defn
async def send_completion_notification(processing_result: ProcessingResult) -> bool:
    """发送处理完成通知"""
    activity.logger.info(f"发送完成通知: {processing_result.file_id}")

    # 这里可以集成实际的通知服务（邮件、短信、Webhook等）
    notification_data = {
        "type": "processing_completed",
        "file_id": processing_result.file_id,
        "status": processing_result.status,
        "processing_time": processing_result.processing_time,
        "timestamp": datetime.now().isoformat(),
    }

    # 模拟发送通知
    await asyncio.sleep(0.1)
    print(f"通知已发送: {json.dumps(notification_data, indent=2)}")

    return True


@activity.defn
async def update_workflow_status(
    workflow_id: str, status: str, progress: float, step: str
) -> bool:
    """更新工作流状态"""
    activity.logger.info(f"更新工作流状态: {workflow_id} - {status} ({progress:.1%})")

    # 这里可以集成实际的状态存储服务（Redis、数据库等）
    status_data = {
        "workflow_id": workflow_id,
        "status": status,
        "progress": progress,
        "current_step": step,
        "updated_at": datetime.now().isoformat(),
    }

    # 模拟状态更新
    print(f"状态更新: {json.dumps(status_data, indent=2)}")

    return True
