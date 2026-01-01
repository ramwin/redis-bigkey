#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# Xiang Wang <ramwin@qq.com>

"""
工具函数模块
"""

from typing import Optional


def format_bytes(bytes_val: int) -> str:
    """格式化字节大小

    :param bytes_val: 字节数
    :return: 格式化字符串
    """
    if bytes_val >= 1024 * 1024 * 1024:
        return f"{bytes_val / (1024 ** 3):.2f} GB"
    elif bytes_val >= 1024 * 1024:
        return f"{bytes_val / (1024 ** 2):.2f} MB"
    elif bytes_val >= 1024:
        return f"{bytes_val / 1024:.2f} KB"
    else:
        return f"{bytes_val} B"


def format_duration(seconds: float) -> str:
    """格式化持续时间

    :param seconds: 秒数
    :return: 格式化字符串
    """
    hours: int = int(seconds // 3600)
    minutes: int = int((seconds % 3600) // 60)
    secs: float = seconds % 60

    if hours > 0:
        return f"{hours}h {minutes}m {secs:.1f}s"
    elif minutes > 0:
        return f"{minutes}m {secs:.1f}s"
    else:
        return f"{secs:.1f}s"


class Timer:
    """简单计时器"""

    def __init__(self) -> None:
        self.start_time: Optional[float] = None
        self.end_time: Optional[float] = None

    def start(self) -> None:
        """开始计时"""
        self.start_time = __import__("time").time()
        self.end_time = None

    def stop(self) -> None:
        """停止计时"""
        self.end_time = __import__("time").time()

    @property
    def elapsed(self) -> Optional[float]:
        """获取已用时间

        :return: 已用秒数或None
        """
        if self.start_time is None:
            return None
        if self.end_time is None:
            return __import__("time").time() - self.start_time
        return self.end_time - self.start_time
