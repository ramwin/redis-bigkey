#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# Xiang Wang <ramwin@qq.com>

"""
自定义异常模块
"""


class RedisBigKeyError(Exception):
    """基类异常"""

    pass


class ClusterConnectionError(RedisBigKeyError):
    """集群连接失败"""

    pass


class NodeScanError(RedisBigKeyError):
    """节点扫描失败"""

    pass


class StateFileError(RedisBigKeyError):
    """状态文件操作失败"""

    pass


class ConfigurationError(RedisBigKeyError):
    """配置错误"""

    pass
