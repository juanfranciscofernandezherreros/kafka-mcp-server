FROM python:3.11-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && groupadd --system mcp && useradd --system --gid mcp --no-create-home mcp
COPY server.py kafka_utils.py kafka_search.py kafka.docker.properties ./
USER mcp
EXPOSE 8888
CMD ["python", "server.py"]
