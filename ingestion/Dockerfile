FROM python:3.12-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN pip install --no-cache-dir --only-binary=:all: httpx==0.28.1 confluent-kafka==2.12.2 \
    && install -d -o 10001 -g 10001 /data
COPY *.py .
USER 10001:10001
CMD ["python", "collector.py"]
