# SPDX-FileCopyrightText: 2026-present Xiang Wang <ramwin@qq.com>
#
# SPDX-License-Identifier: MIT
"""
Redis Cluster BigKey Scanner

A high-performance tool for scanning Redis clusters to find big keys,
supporting resume capability, time limits, and sampling.
"""

__version__ = "1.0.0"
__author__ = "Kimi AI Assistant"
__email__ = "dev@kimi.com"

from .scanner import RedisClusterBigKeyScanner
from .state import ScanState, NodeProgress, ScanStateData, parse_nodes
from .exceptions import (
    RedisBigKeyError,
    ClusterConnectionError,
    NodeScanError,
    StateFileError,
    ConfigurationError,
)

__all__ = [
    "RedisClusterBigKeyScanner",
    "ScanState",
    "NodeProgress",
    "ScanStateData",
    "parse_nodes",
    "RedisBigKeyError",
    "ClusterConnectionError",
    "NodeScanError",
    "StateFileError",
    "ConfigurationError",
    "__version__",
]
