#!/bin/bash
# Xiang Wang(ramwin@qq.com)

#!/bin/bash
set -e

# Redis Cluster BigKey Scanner 安装脚本 (Hatch版)

RED="\033[0;31m"
GREEN="\033[0;32m"
YELLOW="\033[1;33m"
NC="\033[0m"

echo -e "${GREEN}🚀 开始安装 Redis Cluster BigKey Scanner (Hatch版)${NC}"

# 检查Python版本
if ! command -v python3 &> /dev/null; then
    echo -e "${RED}❌ Python3 未安装${NC}"
    exit 1
fi

if ! python3 -c "import sys; exit(0 if sys.version_info >= (3, 8) else 1)"; then
    echo -e "${RED}❌ Python版本过低 (需要 >= 3.8)${NC}"
    exit 1
fi

# 安装Hatch
echo -e "${YELLOW}📦 安装Hatch构建工具...${NC}"
pip3 install hatch

# 创建系统用户
echo -e "${YELLOW}👤 创建系统用户...${NC}"
if ! id -u redis-scanner &> /dev/null; then
    sudo useradd -r -s /bin/false redis-scanner
fi

# 创建目录
echo -e "${YELLOW}📁 创建目录结构...${NC}"
sudo mkdir -p /opt/redis-bigkey-scanner
sudo mkdir -p /etc/redis-bigkey-scanner
sudo mkdir -p /var/log/redis-scanner
sudo mkdir -p /var/lib/redis-scanner

# 构建并安装包
echo -e "${YELLOW}🔨 构建并安装包...${NC}"
hatch build
WHEEL_FILE=$(ls dist/*.whl | tail -1)
pip3 install "$WHEEL_FILE"

# 复制配置文件
echo -e "${YELLOW}⚙️  配置环境...${NC}"
if [ ! -f /etc/redis-bigkey-scanner/config.toml ]; then
    sudo cp examples/config.toml /etc/redis-bigkey-scanner/
    sudo chmod 640 /etc/redis-bigkey-scanner/config.toml
    echo -e "${YELLOW}⚠️  请编辑配置文件: /etc/redis-bigkey-scanner/config.toml${NC}"
fi

# 设置权限
sudo chown -R redis-scanner:redis-scanner /var/log/redis-scanner
sudo chown -R redis-scanner:redis-scanner /var/lib/redis-scanner

# 安装systemd服务（可选）
if command -v systemctl &> /dev/null; then
    echo -e "${YELLOW}🔄 安装Systemd服务...${NC}"
    sudo cp examples/systemd/*.service /etc/systemd/system/
    sudo cp examples/systemd/*.timer /etc/systemd/system/
    sudo systemctl daemon-reload
    echo -e "${GREEN}✅ Systemd服务已安装${NC}"
    echo -e "${YELLOW}   启用定时器: sudo systemctl enable --now redis-scanner.timer${NC}"
fi

echo -e "${GREEN}✅ 安装完成！${NC}"
echo -e "${GREEN}🎉 使用命令: redis-bigkey-scan --help${NC}"
echo -e "${GREEN}   开发环境: hatch shell${NC}"
