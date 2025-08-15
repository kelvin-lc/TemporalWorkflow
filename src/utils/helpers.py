import hashlib
import mimetypes
from typing import Optional
import aiofiles
import os


async def calculate_file_checksum(file_path: str) -> str:
    """计算文件校验和"""
    hash_md5 = hashlib.md5()
    async with aiofiles.open(file_path, "rb") as f:
        async for chunk in f:
            hash_md5.update(chunk)
    return hash_md5.hexdigest()


def get_file_mime_type(filename: str) -> Optional[str]:
    """获取文件MIME类型"""
    mime_type, _ = mimetypes.guess_type(filename)
    return mime_type


def format_file_size(size_bytes: int) -> str:
    """格式化文件大小"""
    if size_bytes == 0:
        return "0B"

    size_names = ["B", "KB", "MB", "GB", "TB"]
    import math

    i = int(math.floor(math.log(size_bytes, 1024)))
    p = math.pow(1024, i)
    s = round(size_bytes / p, 2)

    return f"{s} {size_names[i]}"


async def ensure_directory_exists(directory: str):
    """确保目录存在"""
    if not os.path.exists(directory):
        os.makedirs(directory, exist_ok=True)
