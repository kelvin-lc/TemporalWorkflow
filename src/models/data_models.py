from pydantic import BaseModel
from typing import List, Dict, Any, Optional
from datetime import datetime


class DocumentMetadata(BaseModel):
    filename: str
    file_size: int
    mime_type: str
    upload_time: datetime
    checksum: str


class ProcessingRequest(BaseModel):
    file_id: str
    metadata: DocumentMetadata
    processing_options: Dict[str, Any] = {}


class ProcessingResult(BaseModel):
    file_id: str
    status: str
    extracted_text: Optional[str] = None
    embeddings: Optional[List[float]] = None
    summary: Optional[str] = None
    keywords: Optional[List[str]] = None
    error_message: Optional[str] = None
    processing_time: float


class WorkflowStatus(BaseModel):
    workflow_id: str
    status: str
    current_step: str
    progress: float
    start_time: datetime
    end_time: Optional[datetime] = None
    results: Optional[ProcessingResult] = None
