#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# Xiang Wang <ramwin@qq.com>

"""
核心扫描器模块
支持Redis集群大Key检测，具备断点续传、时间限制和采样功能
"""

import json
import os
import signal
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from queue import Empty, Queue
from typing import Any, Dict, List, Optional, Tuple

import redis
from redis.cluster import RedisCluster

from .exceptions import ClusterConnectionError, NodeScanError, StateFileError
from .state import NodeProgress, ScanState, ScanStateData, parse_nodes
from .utils import format_bytes, Timer


class RedisClusterBigKeyScanner:
    """Redis集群大Key扫描器（支持断点续传）"""

    def __init__(
        self,
        startup_nodes: List[Dict[str, str]],
        password: Optional[str] = None,
        top_n: int = 100,
        batch_size: int = 1000,
        use_slave: bool = True,
        max_time: Optional[int] = None,
        sample_ratio: float = 1.0,
        state_file: Optional[str] = None,
        resume: bool = False,
    ) -> None:
        """
        初始化扫描器

        :param startup_nodes: 集群节点列表
        :param password: Redis密码
        :param top_n: TOP N大key数量
        :param batch_size: 每批扫描的key数量
        :param use_slave: 是否优先使用从节点
        :param max_time: 最大运行时间（秒）
        :param sample_ratio: 采样比例（0.1=扫描10%）
        :param state_file: 状态保存文件
        :param resume: 是否从上次状态继续
        :raises ClusterConnectionError: 集群连接失败时抛出
        """
        self.startup_nodes: List[Dict[str, str]] = startup_nodes
        self.password: Optional[str] = password
        self.top_n: int = top_n
        self.batch_size: int = batch_size
        self.use_slave: bool = use_slave
        self.max_time: Optional[int] = max_time
        self.sample_ratio: float = sample_ratio
        self.state_file: str = state_file or f"redis_scan_state_{int(time.time())}.json"
        self.resume: bool = resume

        # 连接集群
        self.cluster: RedisCluster = self._connect_cluster()

        # 存储结果
        self.big_keys: List[Tuple[str, int, str, str]] = []  # (key, memory, type, node)
        self.stop_event: threading.Event = threading.Event()
        self.start_time: float = time.time()

        # 初始化或加载扫描状态
        self.state: ScanStateData = self._load_state() if resume else ScanStateData(
            top_n=self.top_n, max_time=self.max_time, sample_ratio=self.sample_ratio
        )

    def _connect_cluster(self) -> RedisCluster:
        """连接Redis集群

        :return: RedisCluster实例
        :raises ClusterConnectionError: 连接失败时抛出
        """
        try:
            cluster_config: Dict[str, Any] = {
                "startup_nodes": self.startup_nodes,
                "decode_responses": True,
                "skip_full_coverage_check": True,
                "read_from_replicas": self.use_slave,
            }

            if self.password:
                cluster_config["password"] = self.password

            return RedisCluster(**cluster_config)
        except Exception as e:
            raise ClusterConnectionError(f"连接集群失败: {e}")

    def _load_state(self) -> ScanStateData:
        """加载之前的扫描状态

        :return: 扫描状态数据
        """
        if os.path.exists(self.state_file):
            try:
                with open(self.state_file, "r", encoding="utf-8") as f:
                    data: Dict[str, Any] = json.load(f)
                    print(f"📂 从 {self.state_file} 加载扫描状态")
                    return ScanStateData.from_dict(data)
            except Exception as e:
                print(f"⚠️  加载状态文件失败: {e}，重新开始扫描")
                return ScanStateData(top_n=self.top_n, max_time=self.max_time)
        else:
            print(f"⚠️  状态文件 {self.state_file} 不存在，重新开始扫描")
            return ScanStateData(top_n=self.top_n, max_time=self.max_time)

    def _save_state(self, status: ScanState = ScanState.RUNNING) -> bool:
        """保存扫描状态

        :param status: 扫描状态
        :return: 是否成功保存
        """
        try:
            self.state.status = status.value
            self.state.timestamp = datetime.now().isoformat()
            self.state.top_keys = self.big_keys

            with open(self.state_file, "w", encoding="utf-8") as f:
                json.dump(self.state.to_dict(), f, indent=2)

            elapsed: float = time.time() - self.start_time
            print(f"💾 状态已保存到 {self.state_file} (运行时间: {elapsed:.1f}s)")
            return True
        except Exception as e:
            print(f"⚠️  保存状态失败: {e}")
            return False

    def _check_timeout(self) -> bool:
        """检查是否超时

        :return: 是否超时
        """
        if self.max_time is None:
            return False

        elapsed: float = time.time() - self.start_time
        if elapsed >= self.max_time:
            print(f"\n⏰ 达到最大运行时间: {self.max_time}秒")
            return True

        return False

    def get_cluster_nodes(self) -> List[Tuple[str, int, str]]:
        """获取集群所有节点信息

        :return: 节点列表 (host, port, node_type)
        """
        try:
            nodes_info: Dict[str, Dict[str, Any]] = self.cluster.cluster_nodes()
            node_list: List[Tuple[str, int, str]] = []

            for node_id, info in nodes_info.items():
                host: Optional[str] = info.get("host")
                port: Optional[int] = info.get("port")
                flags: str = info.get("flags", "")

                if host and port:
                    node_type: str = "master" if "master" in flags else "slave"
                    node_list.append((host, port, node_type))

            return node_list
        except Exception as e:
            print(f"❌ 获取集群节点失败: {e}")
            return []

    def scan_node_keys(self, host: str, port: int, node_type: str, queue: "Queue[Tuple[str, int, str, str]]") -> None:
        """扫描单个节点的key（支持断点续传）

        :param host: 节点host
        :param port: 节点port
        :param node_type: 节点类型 master/slave
        :param queue: 结果队列
        """
        node_id: str = f"{host}:{port}"

        try:
            # 恢复进度
            if node_id in self.state.nodes:
                progress: NodeProgress = self.state.nodes[node_id]
                cursor: int = progress.cursor
                scanned: int = progress.scanned
                print(f"📌 节点 {node_id} 从游标 {cursor}, 已扫描 {scanned} keys 处继续")
            else:
                progress = NodeProgress(host=host, port=port)
                self.state.nodes[node_id] = progress
                cursor = 0
                scanned = 0

            # 创建单独连接
            node_conn: redis.Redis = redis.StrictRedis(
                host=host, port=port, password=self.password, decode_responses=True
            )

            if not node_conn.ping():
                print(f"⚠️  节点 {node_id} 无法连接")
                return

            print(f"🔍 开始扫描节点: {node_id} ({node_type})")
            progress.start_time = time.time()

            # 采样：只扫描部分数据
            scan_count: int = int(self.batch_size * self.sample_ratio)

            while not self.stop_event.is_set():
                # 检查超时
                if self._check_timeout():
                    self.stop_event.set()
                    break

                cursor, keys = node_conn.scan(cursor=cursor, count=scan_count)

                if not keys:
                    if cursor == 0:
                        progress.cursor = 0
                        break
                    continue

                scanned += len(keys)
                progress.scanned = scanned
                progress.cursor = cursor

                self._process_key_batch(node_conn, keys, host, port, queue)

                # 定期保存状态和显示进度
                if scanned % (self.batch_size * 10) == 0:
                    elapsed: float = time.time() - progress.start_time
                    print(
                        f"   📊 节点 {node_id} 已扫描: {scanned} keys, "
                        f"游标: {cursor}, 耗时: {elapsed:.1f}s"
                    )
                    self._save_state()

                if cursor == 0:
                    progress.cursor = 0
                    break

            elapsed = time.time() - progress.start_time
            print(f"✅ 节点 {node_id} 扫描完成, 总计: {scanned} keys, 耗时: {elapsed:.1f}s")

        except Exception as e:
            print(f"❌ 扫描节点 {node_id} 失败: {e}")

    def _process_key_batch(
        self, conn: redis.Redis, keys: List[str], host: str, port: int, queue: "Queue[Tuple[str, int, str, str]]"
    ) -> None:
        """批量处理key，使用pipeline

        :param conn: Redis连接
        :param keys: key列表
        :param host: 节点host
        :param port: 节点port
        :param queue: 结果队列
        """
        try:
            pipeline: redis.client.Pipeline = conn.pipeline()
            for key in keys:
                pipeline.memory_usage(key)
                pipeline.type(key)

            results: List[Any] = pipeline.execute()

            for i in range(0, len(results), 2):
                memory: Optional[int] = results[i]
                key_type: str = results[i + 1]

                if memory and memory > 0:
                    key: str = keys[i // 2]
                    queue.put((key, memory, key_type, f"{host}:{port}"))

        except Exception as e:
            # 回退到单次查询
            for key in keys:
                try:
                    memory: Optional[int] = conn.memory_usage(key)
                    key_type: str = conn.type(key)

                    if memory and memory > 0:
                        queue.put((key, memory, key_type, f"{host}:{port}"))
                except Exception:
                    pass

    def collect_big_keys(self, queue: "Queue[Tuple[str, int, str, str]]") -> None:
        """收集大key结果

        :param queue: 结果队列
        """
        while not self.stop_event.is_set():
            try:
                key_info: Tuple[str, int, str, str] = queue.get(timeout=1)
                # 更新到状态
                self._insert_sorted(key_info)
                self.state.top_keys = self.big_keys
            except Empty:
                continue

    def _insert_sorted(self, key_info: Tuple[str, int, str, str]) -> None:
        """插入排序，保持top N

        :param key_info: (key, memory, type, node)
        """
        key: str
        memory: int
        key_type: str
        node: str
        key, memory, key_type, node = key_info

        if len(self.big_keys) >= self.top_n and memory <= self.big_keys[-1][1]:
            return

        # 插入排序
        inserted: bool = False
        for i, existing in enumerate(self.big_keys):
            if memory > existing[1]:
                self.big_keys.insert(i, key_info)
                inserted = True
                break

        if not inserted:
            self.big_keys.append(key_info)

        if len(self.big_keys) > self.top_n:
            self.big_keys = self.big_keys[:self.top_n]

    def scan_cluster(self) -> List[Tuple[str, int, str, str]]:
        """扫描整个集群

        :return: TOP N大key列表
        """
        print("🚀 开始Redis集群大Key扫描...")
        print(f"📊 TOP N: {self.top_n}")
        print(f"📦 批处理大小: {self.batch_size}")
        print(f"🎯 采样比例: {self.sample_ratio * 100}%")
        if self.max_time:
            print(f"⏱️  最大运行时间: {self.max_time}秒")
        else:
            print("⏱️  最大运行时间: 无限制")
        print(f"💾 状态文件: {self.state_file}")
        print(f"📌 续传模式: {'是' if self.resume else '否'}")
        print("=" * 60)

        nodes: List[Tuple[str, int, str]] = self.get_cluster_nodes()
        if not nodes:
            print("❌ 未找到可用节点")
            return []

        print(f"📝 发现 {len(nodes)} 个节点:")
        for host, port, node_type in nodes:
            print(f"   - {host}:{port} ({node_type})")
        print("=" * 60)

        # 恢复之前的top keys
        self.big_keys = self.state.top_keys.copy()
        print(f"📂 已恢复 {len(self.big_keys)} 个大Key")

        result_queue: "Queue[Tuple[str, int, str, str]]" = Queue(maxsize=10000)

        # 计算需要扫描的节点
        nodes_to_scan: List[Tuple[str, int, str]] = []
        for host, port, node_type in nodes:
            node_id: str = f"{host}:{port}"

            if self.use_slave and node_type == "master":
                has_slave: bool = any(n[2] == "slave" for n in nodes)
                if has_slave:
                    print(f"⏭️  跳过主节点 {node_id} (将从从节点读取)")
                    continue

            # 检查该节点是否已完成
            if node_id in self.state.nodes and self.state.nodes[node_id].cursor == 0:
                progress: NodeProgress = self.state.nodes[node_id]
                print(f"✅ 节点 {node_id} 已完成（上次扫描 {progress.scanned} keys)")
                continue

            nodes_to_scan.append((host, port, node_type))

        if not nodes_to_scan:
            print("🎉 所有节点均已扫描完成！")
            return self.big_keys

        print(f"📌 本次将扫描 {len(nodes_to_scan)} 个节点")

        # 启动扫描线程
        scan_threads: List[threading.Thread] = []
        for host, port, node_type in nodes_to_scan:
            thread: threading.Thread = threading.Thread(
                target=self.scan_node_keys, args=(host, port, node_type, result_queue)
            )
            thread.daemon = True
            thread.start()
            scan_threads.append(thread)

        # 启动收集线程
        collector_thread: threading.Thread = threading.Thread(
            target=self.collect_big_keys, args=(result_queue,)
        )
        collector_thread.daemon = True
        collector_thread.start()

        # 定期保存状态
        def periodic_save() -> None:
            while not self.stop_event.is_set():
                time.sleep(30)  # 每30秒保存一次
                if not self.stop_event.is_set():
                    self._save_state()

        saver_thread: threading.Thread = threading.Thread(target=periodic_save)
        saver_thread.daemon = True
        saver_thread.start()

        # 等待扫描完成
        try:
            for thread in scan_threads:
                thread.join()

            time.sleep(2)
            self.stop_event.set()

            collector_thread.join(timeout=5)
            saver_thread.join(timeout=1)

        except KeyboardInterrupt:
            print("\n⚠️  检测到Ctrl+C，正在停止...")
            self.stop_event.set()

        # 最终保存
        final_status: ScanState = ScanState.COMPLETED if not self._check_timeout() else ScanState.TIMEOUT
        self._save_state(status=final_status)

        print("=" * 60)
        print(f"✅ 扫描完成！发现大Key数量: {len(self.big_keys)}")

        return self.big_keys

    def format_output(self, big_keys: List[Tuple[str, int, str, str]]) -> None:
        """格式化输出结果

        :param big_keys: 大key列表
        """
        if not big_keys:
            print("🔍 未发现大Key")
            return

        print("\n" + "=" * 80)
        print(f"🏆 TOP {len(big_keys)} 大Key")
        print("=" * 80)

        # 表头
        print(f"{'排名':<4} {'内存占用':<10} {'类型':<8} {'节点':<18} {'Key名称'}")
        print("-" * 80)

        for idx, (key, memory, key_type, node) in enumerate(big_keys, 1):
            # 格式化内存大小
            memory_str: str = format_bytes(memory)

            # 截断长key名
            key_display: str = key[:50] + "..." if len(key) > 50 else key

            print(f"{idx:<4} {memory_str:<10} {key_type:<8} {node:<18} {key_display}")

        print("=" * 80)

        # 统计信息
        total_memory: int = sum(k[1] for k in big_keys)
        avg_memory: float = total_memory / len(big_keys)

        print(f"\n📊 统计信息:")
        print(f"   - 总计Key数: {len(big_keys)}")
        print(f"   - 总内存占用: {format_bytes(total_memory)}")
        print(f"   - 平均内存占用: {format_bytes(int(avg_memory))}")

        # 按类型统计
        type_stats: Dict[str, Dict[str, int]] = {}
        for _, memory, key_type, _ in big_keys:
            if key_type not in type_stats:
                type_stats[key_type] = {"count": 0, "memory": 0}
            type_stats[key_type]["count"] += 1
            type_stats[key_type]["memory"] += memory

        print(f"\n📈 按类型统计:")
        for key_type, stats in sorted(type_stats.items(), key=lambda x: x[1]["memory"], reverse=True):
            print(
                f"   - {key_type}: {stats['count']}个, {format_bytes(stats['memory'])}"
            )

        # 显示状态文件信息
        print(f"\n💾 扫描状态已保存到: {self.state_file}")
        print(f"   下次运行时使用: --resume 参数继续扫描")


class OptimizedScanner(RedisClusterBigKeyScanner):
    """优化后的扫描器（支持断点续传和时间限制）"""

    pass  # 所有功能已在基类实现
