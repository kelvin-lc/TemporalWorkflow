import aiofiles
import hashlib
import os
from temporalio import activity
from typing import Dict, Any
from ..models.data_models import DocumentMetadata, ProcessingRequest
from ..config.settings import settings
import shutil
from datetime import datetime


@activity.defn
async def upload_file_activity(
    file_data: bytes, filename: str, mime_type: str
) -> ProcessingRequest:
    """上传文件到存储系统"""
    activity.logger.info(f"开始上传文件: {filename}")

    # 创建上传目录
    os.makedirs(settings.upload_dir, exist_ok=True)

    # 生成文件ID和路径
    file_hash = hashlib.md5(file_data).hexdigest()
    file_id = f"{file_hash}_{filename}"
    file_path = os.path.join(settings.upload_dir, file_id)

    # 保存文件
    async with aiofiles.open(file_path, "wb") as f:
        await f.write(file_data)

    # 创建元数据
    metadata = DocumentMetadata(
        filename=filename,
        file_size=len(file_data),
        mime_type=mime_type,
        upload_time=datetime.now(),
        checksum=file_hash,
    )

    processing_request = ProcessingRequest(file_id=file_id, metadata=metadata)

    activity.logger.info(f"文件上传完成: {file_id}")
    return processing_request


@activity.defn
async def validate_file_activity(processing_request: ProcessingRequest) -> bool:
    """验证文件完整性和格式"""
    activity.logger.info(f"验证文件: {processing_request.file_id}")

    file_path = os.path.join(settings.upload_dir, processing_request.file_id)

    # 检查文件是否存在
    if not os.path.exists(file_path):
        raise ValueError(f"文件不存在: {processing_request.file_id}")

    # 验证文件大小
    actual_size = os.path.getsize(file_path)
    if actual_size != processing_request.metadata.file_size:
        raise ValueError("文件大小不匹配")

    # 验证文件校验和
    with open(file_path, "rb") as f:
        content = f.read()
        actual_checksum = hashlib.md5(content).hexdigest()

    if actual_checksum != processing_request.metadata.checksum:
        raise ValueError("文件校验和不匹配")

    # 验证文件格式（简单检查）
    supported_types = ["application/pdf", "text/plain", "text/markdown"]
    if processing_request.metadata.mime_type not in supported_types:
        raise ValueError(f"不支持的文件类型: {processing_request.metadata.mime_type}")

    activity.logger.info(f"文件验证成功: {processing_request.file_id}")
    return True


@activity.defn
async def cleanup_temp_files_activity(file_id: str) -> bool:
    """清理临时文件"""
    activity.logger.info(f"清理临时文件: {file_id}")

    temp_path = os.path.join(settings.upload_dir, file_id)
    if os.path.exists(temp_path):
        os.remove(temp_path)

    return True
