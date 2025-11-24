# 使用Python 3.11官方镜像
FROM python:3.11-slim

# 设置工作目录
WORKDIR /app

# 设置环境变量
ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1

# 关闭 pip 的进度条（避免开线程），并安装运行时依赖
ENV PIP_PROGRESS_BAR=off
ENV PIP_NO_CACHE_DIR=1

RUN python -m pip install --upgrade pip \
    && python -m pip install \
        "grpcio==1.70.0" \
        "protobuf==5.29.0" \
        "typing_extensions>=4.12"

# 复制源代码
COPY . .

# 确保日志目录存在
RUN mkdir -p /app/logs

# 暴露端口
EXPOSE 50050 50051 50052 50053 50054

# 设置启动命令
CMD ["python", "api_gateway.py"]
