FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    JAVA_HOME=/usr/lib/jvm/default-java \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt requirements-spark.txt ./
RUN pip install --no-cache-dir -r requirements.txt -r requirements-spark.txt

COPY . .

RUN mkdir -p /app/data /app/logs

CMD ["python", "main.py", "run", "--source", "sample_data/historical_orders.csv"]
