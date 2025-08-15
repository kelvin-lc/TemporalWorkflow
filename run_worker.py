#!/usr/bin/env python3
"""
Temporal Worker 启动脚本
"""
import asyncio
from src.worker import main

if __name__ == "__main__":
    asyncio.run(main())
