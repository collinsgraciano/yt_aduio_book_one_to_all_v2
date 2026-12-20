# VPS 中继调度器 Dockerfile
# 与当前项目同一 VPS 部署，连接同一个 PostgreSQL

FROM python:3.11-slim

# 系统依赖（ffmpeg 用于封面处理等）
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg curl && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# 安装 Python 依赖
# 构建上下文为仓库根目录（见 docker-compose.yml 的 context: .）
COPY hf_workers/vps_relay/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 复制应用代码
COPY hf_workers/vps_relay/app.py .
COPY hf_workers/vps_relay/shared.py .
# 配置类型注册表：与后端/Worker 共用同一份定义
COPY pipeline/config_registry.py .
# YouTube 排期共享算法：与后端/Worker 共用同一份实现
COPY pipeline/youtube_schedule.py .

# 数据卷（relay_config.json + oauth_tokens）
RUN mkdir -p /data
VOLUME ["/data"]

ENV WEB_PORT=38080
ENV PYTHONUNBUFFERED=1

EXPOSE 38080

HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
    CMD curl -f http://localhost:38080/health || exit 1

CMD ["python", "app.py"]
