FROM python:3.11-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
ARG PIP_TRUSTED_HOST=
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py kafka_utils.py kafka_search.py kafka.docker.properties rest_server.py rest_features.py ./
USER 10001:10001
EXPOSE 8888
CMD ["python", "server.py"]
