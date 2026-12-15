FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app:/app/app/generated

WORKDIR /app

COPY app-a/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY contracts/inventory.proto ./proto/inventory.proto
COPY app-a/app ./app

RUN mkdir -p /app/app/generated /data \
    && python -m grpc_tools.protoc \
        -I./proto \
        --python_out=./app/generated \
        --grpc_python_out=./app/generated \
        ./proto/inventory.proto

EXPOSE 8001

HEALTHCHECK --interval=10s --timeout=5s --retries=5 --start-period=15s \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8001/health', timeout=3)" || exit 1

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8001"]
