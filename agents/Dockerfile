FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN python -m pip install --no-cache-dir --only-binary=:all: --timeout 60 \
    "confluent-kafka==2.8.2" "psycopg[binary]==3.2.9" "pyarrow==20.0.0"
RUN python -m pip install --no-cache-dir --only-binary=:all: --timeout 60 "scikit-learn==1.6.1"
RUN python -m pip install --no-cache-dir --only-binary=:all: --timeout 60 prometheus-client==0.23.1
COPY *.py /app/

USER 10001
ENTRYPOINT ["python", "/app/worker.py"]
