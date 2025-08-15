#!/usr/bin/env python3
"""
Temporal + Haystack 2 集成项目主入口
"""
import sys
import asyncio


def show_help():
    """显示帮助信息"""
    print(
        """
Temporal + Haystack 2 集成项目

使用方法:
    python main.py app      # 启动 FastAPI Web 服务
    python main.py worker   # 启动 Temporal Worker
    python main.py client   # 运行客户端示例
    python main.py help     # 显示此帮助信息

或者直接运行对应的脚本:
    python run_app.py       # 启动 Web 服务
    python run_worker.py    # 启动 Worker
    python run_client.py    # 运行客户端示例
"""
    )


async def run_app():
    """启动 FastAPI 应用"""
    import uvicorn
    from src.app import app

    uvicorn.run(app, host="0.0.0.0", port=8000, reload=True)


async def run_worker():
    """启动 Temporal Worker"""
    from src.worker import main

    await main()


async def run_client():
    """运行客户端示例"""
    from src.client import example_usage

    await example_usage()


def main():
    """主函数"""
    if len(sys.argv) < 2:
        show_help()
        return

    command = sys.argv[1].lower()

    if command == "app":
        asyncio.run(run_app())
    elif command == "worker":
        asyncio.run(run_worker())
    elif command == "client":
        asyncio.run(run_client())
    elif command in ["help", "-h", "--help"]:
        show_help()
    else:
        print(f"未知命令: {command}")
        show_help()


if __name__ == "__main__":
    main()
