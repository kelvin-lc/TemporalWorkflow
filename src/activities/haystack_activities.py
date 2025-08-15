from temporalio import activity
from haystack import Pipeline, Document
from haystack.components.readers import ExtractiveReader
from haystack.components.retrievers import InMemoryBM25Retriever
from haystack.components.builders import DynamicPromptBuilder
from haystack.components.generators import OpenAIGenerator
from haystack.components.embedders import (
    SentenceTransformersTextEmbedder,
    SentenceTransformersDocumentEmbedder,
)
from haystack.document_stores.in_memory import InMemoryDocumentStore
from haystack.components.preprocessors import DocumentCleaner, DocumentSplitter
from haystack.components.converters import PyPDFToDocument, TextFileToDocument
from ..models.data_models import ProcessingRequest, ProcessingResult
from ..config.settings import settings
import time
import os
from typing import List, Dict, Any

# 全局变量存储pipeline实例（实际项目中可以使用单例模式或依赖注入）
_pipelines: Dict[str, Pipeline] = {}
_document_store = None


def get_document_store():
    """获取文档存储实例"""
    global _document_store
    if _document_store is None:
        _document_store = InMemoryDocumentStore()
    return _document_store


def get_or_create_pipeline(pipeline_type: str) -> Pipeline:
    """获取或创建指定类型的pipeline"""
    global _pipelines

    if pipeline_type not in _pipelines:
        if pipeline_type == "text_processing":
            _pipelines[pipeline_type] = create_text_processing_pipeline()
        elif pipeline_type == "rag":
            _pipelines[pipeline_type] = create_rag_pipeline()
        elif pipeline_type == "summarization":
            _pipelines[pipeline_type] = create_summarization_pipeline()
        else:
            raise ValueError(f"未知的pipeline类型: {pipeline_type}")

    return _pipelines[pipeline_type]


def create_text_processing_pipeline() -> Pipeline:
    """创建文本处理pipeline"""
    # 文档转换器
    pdf_converter = PyPDFToDocument()
    text_converter = TextFileToDocument()

    # 文档清理和分割
    cleaner = DocumentCleaner()
    splitter = DocumentSplitter(split_by="sentence", split_length=3)

    # 嵌入器
    doc_embedder = SentenceTransformersDocumentEmbedder(
        model="sentence-transformers/all-MiniLM-L6-v2"
    )

    # 创建pipeline
    pipeline = Pipeline()
    pipeline.add_component("pdf_converter", pdf_converter)
    pipeline.add_component("text_converter", text_converter)
    pipeline.add_component("cleaner", cleaner)
    pipeline.add_component("splitter", splitter)
    pipeline.add_component("embedder", doc_embedder)

    # 连接组件
    pipeline.connect("pdf_converter", "cleaner")
    pipeline.connect("text_converter", "cleaner")
    pipeline.connect("cleaner", "splitter")
    pipeline.connect("splitter", "embedder")

    return pipeline


def create_rag_pipeline() -> Pipeline:
    """创建RAG pipeline"""
    document_store = get_document_store()

    # 检索器
    retriever = InMemoryBM25Retriever(document_store=document_store)

    # 提示构建器
    prompt_builder = DynamicPromptBuilder()

    # 生成器（如果有OpenAI API Key）
    if settings.openai_api_key:
        generator = OpenAIGenerator(api_key=settings.openai_api_key)
    else:
        # 使用本地模型或模拟生成器
        generator = MockGenerator()

    # 创建pipeline
    pipeline = Pipeline()
    pipeline.add_component("retriever", retriever)
    pipeline.add_component("prompt_builder", prompt_builder)
    pipeline.add_component("generator", generator)

    # 连接组件
    pipeline.connect("retriever", "prompt_builder.documents")
    pipeline.connect("prompt_builder", "generator")

    return pipeline


def create_summarization_pipeline() -> Pipeline:
    """创建摘要pipeline"""
    # 提示构建器
    prompt_template = """
    请为以下文档生成一个简洁的摘要：
    
    文档内容：
    {{ document_content }}
    
    摘要：
    """
    prompt_builder = DynamicPromptBuilder(template=prompt_template)

    # 生成器
    if settings.openai_api_key:
        generator = OpenAIGenerator(api_key=settings.openai_api_key)
    else:
        generator = MockGenerator()

    # 创建pipeline
    pipeline = Pipeline()
    pipeline.add_component("prompt_builder", prompt_builder)
    pipeline.add_component("generator", generator)

    # 连接组件
    pipeline.connect("prompt_builder", "generator")

    return pipeline


class MockGenerator:
    """模拟生成器，用于没有OpenAI API Key的情况"""

    def run(self, prompt: str):
        return {"replies": [f"模拟回复：基于提示 '{prompt[:50]}...' 的处理结果"]}


@activity.defn
async def process_document_with_haystack(
    processing_request: ProcessingRequest,
) -> ProcessingResult:
    """使用Haystack处理文档"""
    activity.logger.info(f"开始Haystack文档处理: {processing_request.file_id}")
    start_time = time.time()

    try:
        file_path = os.path.join(settings.upload_dir, processing_request.file_id)

        # 根据文件类型选择处理方式
        mime_type = processing_request.metadata.mime_type

        if mime_type == "application/pdf":
            result = await process_pdf_document(file_path, processing_request)
        elif mime_type in ["text/plain", "text/markdown"]:
            result = await process_text_document(file_path, processing_request)
        else:
            raise ValueError(f"不支持的文件类型: {mime_type}")

        processing_time = time.time() - start_time

        processing_result = ProcessingResult(
            file_id=processing_request.file_id,
            status="success",
            extracted_text=result.get("text", ""),
            embeddings=result.get("embeddings", []),
            summary=result.get("summary", ""),
            keywords=result.get("keywords", []),
            processing_time=processing_time,
        )

        activity.logger.info(f"Haystack处理完成: {processing_request.file_id}")
        return processing_result

    except Exception as e:
        processing_time = time.time() - start_time
        activity.logger.error(
            f"Haystack处理失败: {processing_request.file_id}, 错误: {str(e)}"
        )

        return ProcessingResult(
            file_id=processing_request.file_id,
            status="failed",
            error_message=str(e),
            processing_time=processing_time,
        )


async def process_pdf_document(
    file_path: str, processing_request: ProcessingRequest
) -> Dict[str, Any]:
    """处理PDF文档"""
    pipeline = get_or_create_pipeline("text_processing")

    # 运行pipeline
    result = pipeline.run({"pdf_converter": {"sources": [file_path]}})

    # 提取结果
    documents = result.get("embedder", {}).get("documents", [])

    if documents:
        # 合并所有文档内容
        text_content = "\n".join([doc.content for doc in documents])

        # 获取嵌入向量（使用第一个文档的嵌入）
        embeddings = documents[0].embedding if documents[0].embedding else []

        # 生成摘要
        summary = await generate_summary(text_content)

        # 提取关键词（简单实现）
        keywords = extract_keywords(text_content)

        return {
            "text": text_content,
            "embeddings": embeddings,
            "summary": summary,
            "keywords": keywords,
        }

    return {"text": "", "embeddings": [], "summary": "", "keywords": []}


async def process_text_document(
    file_path: str, processing_request: ProcessingRequest
) -> Dict[str, Any]:
    """处理文本文档"""
    pipeline = get_or_create_pipeline("text_processing")

    # 运行pipeline
    result = pipeline.run({"text_converter": {"sources": [file_path]}})

    # 提取结果
    documents = result.get("embedder", {}).get("documents", [])

    if documents:
        # 合并所有文档内容
        text_content = "\n".join([doc.content for doc in documents])

        # 获取嵌入向量
        embeddings = documents[0].embedding if documents[0].embedding else []

        # 生成摘要
        summary = await generate_summary(text_content)

        # 提取关键词
        keywords = extract_keywords(text_content)

        return {
            "text": text_content,
            "embeddings": embeddings,
            "summary": summary,
            "keywords": keywords,
        }

    return {"text": "", "embeddings": [], "summary": "", "keywords": []}


async def generate_summary(text_content: str) -> str:
    """生成文档摘要"""
    if len(text_content) < 100:
        return text_content

    try:
        pipeline = get_or_create_pipeline("summarization")
        result = pipeline.run(
            {"prompt_builder": {"document_content": text_content[:2000]}}
        )

        replies = result.get("generator", {}).get("replies", [])
        return replies[0] if replies else "无法生成摘要"

    except Exception as e:
        return f"摘要生成失败: {str(e)}"


def extract_keywords(text_content: str) -> List[str]:
    """提取关键词（简单实现）"""
    # 简单的关键词提取逻辑
    words = text_content.lower().split()
    word_freq = {}

    # 过滤停用词
    stop_words = set(
        [
            "the",
            "a",
            "an",
            "and",
            "or",
            "but",
            "in",
            "on",
            "at",
            "to",
            "for",
            "of",
            "with",
            "by",
        ]
    )

    for word in words:
        word = word.strip('.,!?;:"()[]{}')
        if len(word) > 3 and word not in stop_words:
            word_freq[word] = word_freq.get(word, 0) + 1

    # 返回前10个最频繁的词
    sorted_words = sorted(word_freq.items(), key=lambda x: x[1], reverse=True)
    return [word for word, freq in sorted_words[:10]]


@activity.defn
async def store_document_embeddings(processing_result: ProcessingResult) -> bool:
    """将文档嵌入存储到文档存储中"""
    activity.logger.info(f"存储文档嵌入: {processing_result.file_id}")

    if processing_result.status != "success" or not processing_result.extracted_text:
        return False

    try:
        document_store = get_document_store()

        # 创建文档对象
        doc = Document(
            content=processing_result.extracted_text,
            meta={
                "file_id": processing_result.file_id,
                "summary": processing_result.summary,
                "keywords": processing_result.keywords,
            },
            embedding=processing_result.embeddings,
        )

        # 存储文档
        document_store.write_documents([doc])

        activity.logger.info(f"文档嵌入存储成功: {processing_result.file_id}")
        return True

    except Exception as e:
        activity.logger.error(
            f"文档嵌入存储失败: {processing_result.file_id}, 错误: {str(e)}"
        )
        return False
