#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# Xiang Wang <ramwin@qq.com>

"""
命令行接口模块
"""

import argparse
import signal
import sys
from typing import Any

from .scanner import RedisClusterBigKeyScanner
from .state import parse_nodes


def create_parser() -> argparse.ArgumentParser:
    """创建命令行解析器

    :return: ArgumentParser实例
    """
    parser = argparse.ArgumentParser(
        prog="redis-bigkey-scan",
        description="""
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃  Redis Cluster BigKey Scanner - 高性能大Key检测工具  ┃
┃  支持：集群模式、断点续传、时间限制、采样扫描        ┃
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛
        """,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  # 基础扫描
  redis-bigkey-scan -n 127.0.0.1:7000 -p mypassword

  # 续传上次扫描（10分钟限制）
  redis-bigkey-scan -n 127.0.0.1:7000 --resume --max-time 600

  # 快速采样（只扫描10%的Key）
  redis-bigkey-scan -n 127.0.0.1:7000 --sample-ratio 0.1 --top-n 50

  # 生产环境推荐配置
  redis-bigkey-scan -n 127.0.0.1:7000 -p mypassword \\
    --use-slave --max-time 1800 --state-file /var/lib/redis-scanner/state.json
        """,
    )

    # 连接参数
    conn_group = parser.add_argument_group("连接配置")
    conn_group.add_argument("-n", "--nodes", required=True, help="集群节点，格式: host1:port1,host2:port2")
    conn_group.add_argument("-p", "--password", help="Redis密码")
    conn_group.add_argument("--use-slave", action="store_true", help="优先从从节点读取（推荐）")

    # 扫描参数
    scan_group = parser.add_argument_group("扫描配置")
    scan_group.add_argument("--top-n", type=int, default=100, help="TOP N大Key数量 (默认: 100)")
    scan_group.add_argument("--batch-size", type=int, default=1000, help="每批扫描的key数量 (默认: 1000)")
    scan_group.add_argument(
        "--sample-ratio", type=float, default=1.0, help="采样比例 0.0-1.0 (默认: 1.0，扫描全部)"
    )

    # 控制参数
    ctrl_group = parser.add_argument_group("控制选项")
    ctrl_group.add_argument("--max-time", type=int, help="最大运行时间(秒)，超时自动保存退出")
    ctrl_group.add_argument("--resume", action="store_true", help="从上次保存的状态继续扫描")
    ctrl_group.add_argument("--state-file", help="状态文件路径 (默认: redis_scan_state_<timestamp>.json)")

    # 输出参数
    out_group = parser.add_argument_group("输出选项")
    out_group.add_argument("-o", "--output", help="结果输出文件 (JSON格式)")
    out_group.add_argument("--quiet", action="store_true", help="静默模式，只输出结果")

    return parser


def setup_signal_handler(scanner: RedisClusterBigKeyScanner) -> None:
    """设置信号处理

    :param scanner: 扫描器实例
    """

    def handler(sig: int, frame: Any) -> None:
        print("\n⚠️  收到中断信号，正在保存状态并退出...")
        scanner.stop_event.set()
        sys.exit(0)

    signal.signal(signal.SIGINT, handler)
    signal.signal(signal.SIGTERM, handler)


def main() -> None:
    """CLI入口"""
    parser = create_parser()
    args = parser.parse_args()

    # 解析节点
    startup_nodes = parse_nodes(args.nodes)
    if not startup_nodes:
        print("❌ 错误: 无效的节点格式", file=sys.stderr)
        sys.exit(1)

    # 创建扫描器
    scanner = RedisClusterBigKeyScanner(
        startup_nodes=startup_nodes,
        password=args.password,
        top_n=args.top_n,
        batch_size=args.batch_size,
        use_slave=args.use_slave,
        max_time=args.max_time,
        sample_ratio=args.sample_ratio,
        state_file=args.state_file,
        resume=args.resume,
    )

    # 设置信号处理
    setup_signal_handler(scanner)

    # 执行扫描
    try:
        big_keys = scanner.scan_cluster()

        # 输出结果
        if not args.quiet:
            scanner.format_output(big_keys)

        # 保存到文件
        if args.output:
            import json

            output_data: Dict[str, Any] = {
                "timestamp": datetime.now().isoformat(),
                "total_keys": len(big_keys),
                "top_keys": [
                    {
                        "key": k[0],
                        "memory_bytes": k[1],
                        "memory_mb": round(k[1] / (1024 * 1024), 2),
                        "type": k[2],
                        "node": k[3],
                    }
                    for k in big_keys
                ],
            }
            with open(args.output, "w", encoding="utf-8") as f:
                json.dump(output_data, f, indent=2)
            print(f"\n💾 结果已保存到: {args.output}")

    except Exception as e:
        print(f"❌ 扫描失败: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
