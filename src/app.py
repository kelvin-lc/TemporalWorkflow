from fastapi import FastAPI, UploadFile, File, HTTPException, BackgroundTasks
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from typing import List, Optional
import uuid
from datetime import datetime, timedelta
from .client import temporal_client
from .config.settings import settings
import os

app = FastAPI(
    title="Temporal + Haystack 文档处理服务",
    description="基于Temporal和Haystack 2的文档处理微服务",
    version="1.0.0",
)


# 请求/响应模型
class ProcessingOptions(BaseModel):
    store_embeddings: bool = True
    cleanup_temp_files: bool = True
    max_concurrent: int = 3


class ProcessingResponse(BaseModel):
    workflow_id: str
    status: str
    message: str


class StatusResponse(BaseModel):
    workflow_id: str
    status: str
    progress: float
    current_step: str
    file_id: Optional[str] = None
    processing_result: Optional[dict] = None


# 全局变量存储处理任务
processing_tasks = {}


@app.on_event("startup")
async def startup_event():
    """应用启动事件"""
    # 创建必要的目录
    os.makedirs(settings.upload_dir, exist_ok=True)
    os.makedirs(settings.processed_dir, exist_ok=True)

    # 连接到Temporal
    await temporal_client.connect()

    print("文档处理服务已启动")


@app.get("/")
async def root():
    """根路径"""
    return {
        "service": "Temporal + Haystack 文档处理服务",
        "version": "1.0.0",
        "status": "running",
        "temporal_connected": temporal_client.client is not None,
    }


@app.post("/process/document", response_model=ProcessingResponse)
async def process_document(
    background_tasks: BackgroundTasks,
    file: UploadFile = File(...),
    options: Optional[ProcessingOptions] = None,
):
    """处理单个文档"""

    # 验证文件类型
    allowed_types = ["application/pdf", "text/plain", "text/markdown"]
    if file.content_type not in allowed_types:
        raise HTTPException(
            status_code=400, detail=f"不支持的文件类型: {file.content_type}"
        )

    # 读取文件数据
    try:
        file_data = await file.read()
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"文件读取失败: {str(e)}")

    # 启动后台处理任务
    options_dict = options.dict() if options else {}

    try:
        workflow_id, _ = await temporal_client.process_document(
            file_data=file_data,
            filename=file.filename,
            mime_type=file.content_type,
            options=options_dict,
        )

        processing_tasks[workflow_id] = {
            "filename": file.filename,
            "start_time": datetime.now(),
            "status": "processing",
        }

        return ProcessingResponse(
            workflow_id=workflow_id, status="started", message="文档处理已启动"
        )

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"启动处理失败: {str(e)}")


@app.post("/process/batch", response_model=ProcessingResponse)
async def process_documents_batch(
    files: List[UploadFile] = File(...), options: Optional[ProcessingOptions] = None
):
    """批量处理文档"""

    if len(files) > 10:
        raise HTTPException(status_code=400, detail="单次最多处理10个文件")

    # 准备文件批次
    file_batch = []
    for file in files:
        # 验证文件类型
        allowed_types = ["application/pdf", "text/plain", "text/markdown"]
        if file.content_type not in allowed_types:
            raise HTTPException(
                status_code=400,
                detail=f"文件 {file.filename} 类型不支持: {file.content_type}",
            )

        # 读取文件数据
        try:
            file_data = await file.read()
            file_batch.append(
                {
                    "filename": file.filename,
                    "mime_type": file.content_type,
                    "data": file_data,
                }
            )
        except Exception as e:
            raise HTTPException(
                status_code=400, detail=f"文件 {file.filename} 读取失败: {str(e)}"
            )

    # 启动批量处理
    options_dict = options.dict() if options else {}

    try:
        workflow_id, _ = await temporal_client.process_documents_batch(
            file_batch=file_batch, options=options_dict
        )

        processing_tasks[workflow_id] = {
            "filenames": [f["filename"] for f in file_batch],
            "start_time": datetime.now(),
            "status": "processing",
            "type": "batch",
        }

        return ProcessingResponse(
            workflow_id=workflow_id,
            status="started",
            message=f"批量处理已启动，共{len(file_batch)}个文件",
        )

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"启动批量处理失败: {str(e)}")


@app.get("/status/{workflow_id}", response_model=StatusResponse)
async def get_processing_status(workflow_id: str):
    """获取处理状态"""

    try:
        status = await temporal_client.get_workflow_status(workflow_id)

        if "error" in status:
            raise HTTPException(status_code=404, detail="工作流未找到")

        return StatusResponse(
            workflow_id=workflow_id,
            status=status.get("status", "unknown"),
            progress=status.get("progress", 0.0),
            current_step=status.get("current_step", "unknown"),
            file_id=status.get("file_id"),
            processing_result=status.get("processing_result"),
        )

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"状态查询失败: {str(e)}")


@app.delete("/cancel/{workflow_id}")
async def cancel_processing(workflow_id: str):
    """取消处理"""

    try:
        success = await temporal_client.cancel_workflow(workflow_id)

        if success:
            if workflow_id in processing_tasks:
                processing_tasks[workflow_id]["status"] = "cancelled"

            return {
                "workflow_id": workflow_id,
                "status": "cancelled",
                "message": "处理已取消",
            }
        else:
            raise HTTPException(status_code=400, detail="取消失败")

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"取消处理失败: {str(e)}")


@app.get("/workflows")
async def list_workflows(status: Optional[str] = None):
    """列出工作流"""

    try:
        workflows = await temporal_client.list_workflows(status_filter=status)
        return {"workflows": workflows}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"查询工作流失败: {str(e)}")


@app.get("/health")
async def health_check():
    """健康检查"""

    # 检查Temporal连接
    temporal_healthy = temporal_client.client is not None

    # 检查依赖服务（这里可以添加更多检查）
    checks = {
        "temporal": temporal_healthy,
        "upload_dir": os.path.exists(settings.upload_dir),
        "processed_dir": os.path.exists(settings.processed_dir),
    }

    all_healthy = all(checks.values())

    return {
        "status": "healthy" if all_healthy else "unhealthy",
        "checks": checks,
        "timestamp": datetime.now().isoformat(),
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)
