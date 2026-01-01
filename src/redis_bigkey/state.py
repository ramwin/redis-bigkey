#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# Xiang Wang <ramwin@qq.com>

"""
状态管理模块 - 支持断点续传
"""

import json
import os
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

from .exceptions import StateFileError


class ScanState(Enum):
    """扫描状态枚举"""

    RUNNING = "running"
    COMPLETED = "completed"
    TIMEOUT = "timeout"
    INTERRUPTED = "interrupted"


@dataclass
class NodeProgress:
    """单个节点扫描进度"""

    host: str
    port: int
    cursor: int = 0
    scanned: int = 0
    last_key: str = ""
    start_time: Optional[float] = None

    def to_dict(self) -> Dict[str, Any]:
        """转换为字典

        :return: 字典表示
        """
        return {
            "host": self.host,
            "port": self.port,
            "cursor": self.cursor,
            "scanned": self.scanned,
            "last_key": self.last_key,
            "start_time": self.start_time,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "NodeProgress":
        """从字典创建实例

        :param data: 字典数据
        :return: NodeProgress实例
        """
        return cls(**data)


@dataclass
class ScanStateData:
    """整体扫描状态"""

    version: str = "1.0"
    timestamp: str = ""
    max_time: Optional[int] = None
    top_n: int = 100
    sample_ratio: float = 1.0
    nodes: Optional[Dict[str, NodeProgress]] = None
    top_keys: Optional[List[Tuple[str, int, str, str]]] = None
    status: str = ScanState.RUNNING.value

    def __post_init__(self) -> None:
        """后初始化处理"""
        if self.nodes is None:
            self.nodes = {}
        if self.top_keys is None:
            self.top_keys = []
        if not self.timestamp:
            self.timestamp = datetime.now().isoformat()

    def to_dict(self) -> Dict[str, Any]:
        """转换为字典

        :return: 字典表示
        """
        return {
            "version": self.version,
            "timestamp": self.timestamp,
            "max_time": self.max_time,
            "top_n": self.top_n,
            "sample_ratio": self.sample_ratio,
            "nodes": {k: v.to_dict() for k, v in self.nodes.items()},
            "top_keys": [[k[0], k[1], k[2], k[3]] for k in self.top_keys],
            "status": self.status,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ScanStateData":
        """从字典创建实例

        :param data: 字典数据
        :return: ScanStateData实例
        """
        state = cls(
            version=data.get("version", "1.0"),
            timestamp=data["timestamp"],
            max_time=data.get("max_time"),
            top_n=data.get("top_n", 100),
            sample_ratio=data.get("sample_ratio", 1.0),
            status=data.get("status", ScanState.RUNNING.value),
        )

        # 恢复节点进度
        for node_id, node_data in data.get("nodes", {}).items():
            state.nodes[node_id] = NodeProgress.from_dict(node_data)

        # 恢复top keys
        for key_data in data.get("top_keys", []):
            state.top_keys.append(tuple(key_data))  # type: ignore

        return state


def parse_nodes(node_str: str) -> List[Dict[str, str]]:
    """解析节点字符串

    :param node_str: 节点字符串，格式: host1:port1,host2:port2
    :return: 节点列表
    """
    nodes: List[Dict[str, str]] = []
    for node in node_str.split(","):
        if ":" in node:
            host, port = node.split(":")
            nodes.append({"host": host, "port": port})
    return nodes


class StateManager:
    """状态管理器"""

    def __init__(self, state_file: str) -> None:
        """初始化状态管理器

        :param state_file: 状态文件路径
        """
        self.state_file: str = state_file

    def save(self, state: ScanStateData, status: ScanState = ScanState.RUNNING) -> bool:
        """保存状态

        :param state: 扫描状态
        :param status: 扫描状态
        :return: 是否成功保存
        """
        state.status = status.value
        state.timestamp = datetime.now().isoformat()

        try:
            with open(self.state_file, "w", encoding="utf-8") as f:
                json.dump(state.to_dict(), f, indent=2)
            return True
        except Exception as e:
            raise StateFileError(f"保存状态失败: {e}")

    def load(self) -> Optional[ScanStateData]:
        """加载状态

        :return: 扫描状态数据或None
        """
        if os.path.exists(self.state_file):
            try:
                with open(self.state_file, "r", encoding="utf-8") as f:
                    data: Dict[str, Any] = json.load(f)
                    return ScanStateData.from_dict(data)
            except Exception as e:
                raise StateFileError(f"加载状态失败: {e}")
        return None
